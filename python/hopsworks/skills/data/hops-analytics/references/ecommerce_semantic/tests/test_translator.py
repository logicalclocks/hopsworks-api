"""The chatbot's translator, without a cluster or an LLM: python -m pytest tests in the system's directory."""

from __future__ import annotations

import importlib.util
import json
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest


_spec = importlib.util.spec_from_file_location(
    "translator", Path(__file__).resolve().parents[1] / "app" / "translator.py"
)
tr = importlib.util.module_from_spec(_spec)
# Its dataclass resolves annotations through sys.modules.
sys.modules["translator"] = tr
_spec.loader.exec_module(tr)

TODAY = date(2026, 11, 14)
YOY = (
    "AGG(revenue) / NULLIF(SUM(AGG(revenue)) OVER (PARTITION BY EXCLUDING ordered_date "
    "ORDER BY ordered_date RANGE BETWEEN INTERVAL '1' YEAR PRECEDING AND INTERVAL '1' YEAR PRECEDING), 0) - 1"
)
# The semantic project's catalog, as SemanticProject.catalog returns it.
SERVED = {
    "tables": [
        {
            "name": "order_items",
            "type": "dataset",
            "label": "Order lines",
            "fields": [
                {"name": "order_item_id", "kind": "column", "datatype": "BIGINT"},
                {"name": "ordered_at", "kind": "column", "datatype": "TIMESTAMP"},
                {"name": "status", "kind": "column", "datatype": "VARCHAR"},
                {"name": "quantity", "kind": "column", "datatype": "BIGINT"},
                {
                    "name": "ordered_date",
                    "kind": "calculation",
                    "datatype": "DATE",
                    "label": "Order date",
                    "description": "The day the order was placed.",
                },
                {
                    "name": "revenue",
                    "kind": "metric",
                    "label": "Net revenue",
                    "description": "In USD.",
                    "expr": "SUM(net_amount) FILTER (WHERE status = 'completed')",
                },
                {
                    "name": "gross_margin",
                    "kind": "metric",
                    "label": "Gross margin",
                    "description": "A share from 0 to 1.",
                    "expr": "AGG(gross_profit) / NULLIF(AGG(revenue), 0)",
                },
                {
                    "name": "revenue_growth_yoy",
                    "kind": "metric",
                    "label": "Growth",
                    "expr": YOY,
                },
                {
                    "name": "customer",
                    "kind": "relationship",
                    "label": "Customer",
                    "target": "customers",
                },
            ],
        },
        {
            "name": "customers",
            "type": "dataset",
            "fields": [
                {"name": "customer_id", "kind": "column", "datatype": "BIGINT"},
                {"name": "region", "kind": "column", "datatype": "VARCHAR"},
                {"name": "segment", "kind": "column", "datatype": "VARCHAR"},
                {"name": "city", "kind": "column", "datatype": "VARCHAR"},
                {"name": "signup_ts", "kind": "column", "datatype": "TIMESTAMP"},
                {"name": "new_customers", "kind": "metric", "expr": "COUNT(*)"},
            ],
        },
        {
            "name": "sales",
            "type": "constellation",
            "fields": [
                {"name": "ordered_at", "kind": "role", "datatype": "TIMESTAMP"},
                {"name": "customer", "kind": "role", "target": "customers"},
                {"name": "channel", "kind": "role", "datatype": "VARCHAR"},
                {"name": "revenue", "kind": "metric", "label": "Net revenue"},
                {
                    "name": "return_rate",
                    "kind": "metric",
                    "label": "Return rate",
                    "description": "A share from 0 to 1.",
                },
            ],
        },
        {
            "name": "products",
            "type": "dataset",
            "fields": [{"name": "product_id", "kind": "column", "datatype": "BIGINT"}],
        },
    ]
}
VALUES = {
    ("order_items", "status"): ["completed", "returned", "cancelled"],
    ("customers", "region"): ["Europe", "Asia Pacific", "North America", "Latin America"],
    ("customers", "segment"): ["Consumer", "Enterprise", "Small Business"],
    ("customers", "city"): [f"City {i}" for i in range(tr.LISTED_VALUES + 1)],
    ("sales", "channel"): ["Web", "Mobile app", "Marketplace"],
}


class Project:
    """A semantic project as the translator calls it, recording each statement it is sent."""

    def __init__(self, rows=None, refuse=None, fail=None, build=None):
        self.sent = []
        self.rows = rows or []
        self.refuse = refuse
        self.fail = fail
        self.build = build

    def execute(self, statement, dataframe_type="default"):
        return SimpleNamespace(rows=self.query(statement, dataframe_type), build_id=self.build)

    def sql(self, statement):
        self.sent.append(("sql", statement))
        if self.refuse:
            raise self.refuse
        return f"-- compiled\n{statement}"

    def query(self, statement, dataframe_type="default"):
        self.sent.append(("query", statement))
        assert dataframe_type == "python"
        if statement.startswith("SELECT DISTINCT"):
            name, table = statement.split()[2], statement.split()[4]
            return [{name: v} for v in VALUES.get((table, name), [])]
        if self.fail:
            raise self.fail
        return self.rows


@pytest.fixture(scope="module")
def catalog():
    return tr.catalog_from(SERVED, Project(), ["Revenue by month"])


def test_the_catalog_lists_tables_with_metrics_and_their_fields_one_hop_deep(catalog):
    assert set(catalog.tables) == {"order_items", "customers", "sales"}
    items = catalog.tables["order_items"]
    assert items.label == "Order lines"
    assert set(items.metrics) == {"revenue", "gross_margin", "revenue_growth_yoy"}
    assert items.metrics["revenue_growth_yoy"]["window_key"] == "ordered_date"
    assert items.metrics["revenue"]["window_key"] is None
    assert items.fields["ordered_at"]["kind"] == "time"
    assert items.fields["ordered_date"] == {
        "label": "Order date",
        "description": "The day the order was placed.",
        "kind": "date",
    }
    assert items.fields["customer.region"]["label"] == "Customer: region"
    assert items.fields["customer.region"]["values"] == sorted(
        VALUES[("customers", "region")]
    )
    # A field with more values than are listed is offered without them.
    assert "values" not in items.fields["customer.city"]
    # A role that references a table leads to its fields; one that does not is a field itself.
    assert {"channel", "customer.segment", "ordered_at"} <= set(
        catalog.tables["sales"].fields
    )
    assert "customer" not in catalog.tables["sales"].fields


def test_the_values_of_a_field_are_read_once():
    project = Project()
    tr.catalog_from(SERVED, project)
    distinct = [s for kind, s in project.sent if s.startswith("SELECT DISTINCT")]
    assert len(distinct) == len(set(distinct))
    assert "SELECT DISTINCT region FROM customers ORDER BY 1 LIMIT 61" in distinct


def test_values_another_build_answered_with_are_neither_listed_nor_kept():
    values = {}
    served = {**SERVED, "buildId": 13}

    catalog = tr.catalog_from(served, Project(build=12), values=values)

    assert "values" not in catalog.tables["order_items"].fields["customer.region"]
    assert values == {}
    catalog = tr.catalog_from(served, Project(build=13), values=values)
    region = sorted(VALUES[("customers", "region")])
    assert catalog.tables["order_items"].fields["customer.region"]["values"] == region
    assert values[("customers", "region")] == region


def test_a_valid_query_is_normalized(catalog):
    query, problems = tr.check(
        {
            "table": "order_items",
            "metrics": ["revenue"],
            "group_by": ["DATE_TRUNC('month', ordered_at)", "customer.region"],
            "filters": [
                {"field": "customer.segment", "op": "in", "value": ["enterprise"]}
            ],
            "time_range": {"start": "2026-01-01", "end": "2026-06-30T00:00:00"},
            "order_by": ["-revenue"],
            "limit": 5000,
        },
        catalog,
    )
    assert problems == []
    assert query["filters"] == [
        {"field": "customer.segment", "op": "IN", "value": ["Enterprise"]}
    ]
    # Without a field, the range bounds the time the query groups by.
    assert query["time_range"] == {
        "field": "ordered_at",
        "start": "2026-01-01",
        "end": "2026-06-30",
    }
    assert query["limit"] == tr.MAX_LIMIT
    assert query["chart"] == "line"


def test_a_query_without_a_table_reads_the_one_table_with_its_metrics(catalog):
    query, problems = tr.check({"metrics": ["gross_margin"]}, catalog)
    assert problems == [] and query["table"] == "order_items"
    _, problems = tr.check({"metrics": ["revenue"]}, catalog)
    assert problems == ["name the table: order_items, sales all have these metrics"]


@pytest.mark.parametrize(
    ("query", "problem"),
    [
        ({"metrics": []}, "non-empty"),
        ({"table": "orders", "metrics": ["revenue"]}, "unknown table 'orders'"),
        ({"table": "sales", "metrics": ["profit"]}, "sales has no metric 'profit'"),
        (
            {"table": "sales", "metrics": ["revenue"], "group_by": ["product.category"]},
            "sales has no field 'product.category'",
        ),
        (
            {"table": "order_items", "metrics": ["revenue"], "group_by": ["ordered_at"]},
            "group by a grain, such as DATE_TRUNC('month', ordered_at)",
        ),
        (
            {
                "table": "order_items",
                "metrics": ["revenue"],
                "group_by": ["DATE_TRUNC('month', status)"],
            },
            "status is not a date or timestamp and takes no grain",
        ),
        (
            {
                "table": "order_items",
                "metrics": ["revenue"],
                "group_by": ["DATE_TRUNC('fortnight', ordered_at)"],
            },
            "has no grain 'fortnight'",
        ),
        (
            {
                "table": "order_items",
                "metrics": ["revenue_growth_yoy"],
                "group_by": ["DATE_TRUNC('month', ordered_at)"],
            },
            "revenue_growth_yoy must be grouped by ordered_date",
        ),
        (
            {
                "table": "order_items",
                "metrics": ["revenue"],
                "filters": [{"field": "customer.region", "op": "=", "value": "Mars"}],
            },
            "no value 'Mars'",
        ),
        (
            {
                "table": "order_items",
                "metrics": ["revenue"],
                "filters": [{"field": "customer.region", "op": "~", "value": "x"}],
            },
            "is not one of",
        ),
        (
            {
                "table": "order_items",
                "metrics": ["revenue"],
                "filters": [
                    {"field": "customer.region", "op": "=", "value": ["Europe"]}
                ],
            },
            "takes one value",
        ),
        (
            {
                "table": "order_items",
                "metrics": ["revenue"],
                "filters": [{"field": "quantity", "op": ">", "value": "1; DROP"}],
            },
            "quantity takes a number",
        ),
        (
            {
                "table": "order_items",
                "metrics": ["revenue"],
                "filters": [{"field": "quantity", "op": ">", "value": "1e999"}],
            },
            "quantity takes a number",
        ),
        (
            {
                "table": "order_items",
                "metrics": ["revenue"],
                "time_range": {"start": "2026-06-01", "end": "2026-01-01"},
            },
            "after its end",
        ),
        (
            {
                "table": "order_items",
                "metrics": ["revenue"],
                "time_range": {"start": "last year"},
            },
            "not a YYYY-MM-DD date",
        ),
        (
            {
                "table": "order_items",
                "metrics": ["revenue"],
                "time_range": {"field": "status", "start": "2026-01-01"},
            },
            "time_range needs a date or timestamp field of order_items",
        ),
        (
            {"table": "order_items", "metrics": ["revenue"], "order_by": ["-orders"]},
            "is not a metric or group-by",
        ),
    ],
)
def test_an_invalid_query_is_refused(catalog, query, problem):
    _, problems = tr.check(query, catalog)
    assert any(problem in p for p in problems), problems


def _statement(catalog, query):
    checked, problems = tr.check(query, catalog)
    assert problems == []
    return tr.statement(checked, catalog)


def test_the_statement_is_metricflow_sql_over_the_catalogs_names(catalog):
    assert _statement(
        catalog,
        {
            "table": "order_items",
            "metrics": ["revenue", "gross_margin"],
            "group_by": ["DATE_TRUNC('month', ordered_at)", "customer.region"],
            "filters": [
                {"field": "customer.segment", "op": "IN", "value": ["Enterprise"]},
                {"field": "status", "op": "!=", "value": "cancelled"},
                {"field": "quantity", "op": ">=", "value": "2"},
            ],
            "time_range": {"start": "2026-01-01", "end": "2026-06-30"},
            "order_by": ["-revenue", "DATE_TRUNC('month', ordered_at)"],
            "limit": 10,
        },
    ) == (
        "SELECT DATE_TRUNC('month', ordered_at) AS ordered_at_month, "
        "customer.region AS customer_region, AGG(revenue) AS revenue, "
        "AGG(gross_margin) AS gross_margin FROM order_items "
        "WHERE customer.segment IN ('Enterprise') AND status <> 'cancelled' AND quantity >= 2 "
        "AND ordered_at >= TIMESTAMP '2026-01-01 00:00:00' "
        "AND ordered_at < TIMESTAMP '2026-07-01 00:00:00' "
        "GROUP BY 1, 2 ORDER BY revenue DESC, ordered_at_month LIMIT 10"
    )


def test_a_value_is_a_literal_and_never_sql(catalog):
    sql = _statement(
        catalog,
        {
            "table": "order_items",
            "metrics": ["revenue"],
            "filters": [
                {"field": "customer.city", "op": "LIKE", "value": "%'; DROP TABLE x; --"}
            ],
        },
    )
    assert "customer.city LIKE '%''; DROP TABLE x; --'" in sql


def test_a_window_metric_is_bounded_after_it_reads_the_periods_before(catalog):
    assert _statement(
        catalog,
        {
            "table": "order_items",
            "metrics": ["revenue_growth_yoy"],
            "group_by": ["DATE_TRUNC('month', ordered_date)"],
            "time_range": {"start": "2026-01-15", "end": "2026-06-30"},
        },
    ) == (
        "SELECT ordered_date_month, revenue_growth_yoy FROM ("
        "SELECT DATE_TRUNC('month', ordered_date) AS ordered_date_month, "
        "AGG(revenue_growth_yoy) AS revenue_growth_yoy FROM order_items GROUP BY 1) AS answer "
        "WHERE ordered_date_month >= DATE '2026-01-01' AND ordered_date_month <= DATE '2026-06-30' "
        f"LIMIT {tr.DEFAULT_LIMIT}"
    )


def test_a_query_is_compiled_before_it_runs(catalog):
    project = Project(rows=[{"customer_region": "Europe", "revenue": 12.5}])
    query, _ = tr.check(
        {"table": "sales", "metrics": ["revenue"], "group_by": ["customer.region"]},
        catalog,
    )

    result = tr.run(query, catalog, project)

    statement = (
        "SELECT customer.region AS customer_region, AGG(revenue) AS revenue "
        f"FROM sales GROUP BY 1 LIMIT {tr.DEFAULT_LIMIT}"
    )
    assert project.sent == [("sql", statement), ("query", statement)]
    assert result == {
        "columns": ["customer.region", "revenue"],
        "rows": [["Europe", 12.5]],
        "statement": statement,
        "sql": f"-- compiled\n{statement}",
    }


def test_the_prompt_holds_the_catalog_and_today(catalog):
    prompt = tr.system_prompt(catalog, TODAY)
    assert "Today is 2026-11-14" in prompt
    for table in catalog.tables.values():
        assert f"## {table.name}: {table.label}." in prompt
        for name in [*table.metrics, *table.fields]:
            assert f"- {name}" in prompt
    assert (
        "- customer.region. Values: Asia Pacific, Europe, Latin America, North America."
        in prompt
    )
    assert "- revenue_growth_yoy: Growth. Must be grouped by ordered_date." in prompt
    assert "- ordered_date: The day the order was placed. A date." in prompt
    assert "metric_time" not in prompt


def test_the_reply_may_wrap_its_json():
    assert tr.parse('Here it is:\n```json\n{"metrics": ["revenue"]}\n```') == {
        "metrics": ["revenue"]
    }
    with pytest.raises(ValueError):
        tr.parse("I cannot help with that.")


class Script:
    """An LLM that answers with the given replies in turn and records what it was sent."""

    def __init__(self, *replies):
        self.replies = list(replies)
        self.sent = []

    def __call__(self, messages):
        self.sent.append([dict(m) for m in messages])
        return self.replies.pop(0)


class Refusal(Exception):
    def __init__(self, text, error_code, error_msg=None):
        super().__init__(text)
        self.error_code = error_code
        self.error_msg = error_msg


def test_a_refused_plan_goes_back_to_the_model_once(catalog):
    llm = Script(
        json.dumps(
            {"table": "order_items", "metrics": ["revenue"], "group_by": ["country"]}
        ),
        json.dumps(
            {
                "table": "order_items",
                "metrics": ["revenue"],
                "group_by": ["customer.region"],
                "explanation": "By region.",
            }
        ),
    )
    project = Project(rows=[{"customer_region": "Europe", "revenue": 1.0}])

    outcome = tr.translate(llm, catalog, "revenue by country", [], project, TODAY)

    assert outcome["attempts"] == 2
    assert outcome["result"]["rows"] == [["Europe", 1.0]]
    assert [kind for kind, _ in project.sent] == ["sql", "query"]
    assert "order_items has no field 'country'" in llm.sent[1][-1]["content"]


def test_a_statement_the_compiler_refuses_goes_back_with_the_compilers_reason(
    catalog,
):
    llm = Script(*[json.dumps({"table": "sales", "metrics": ["revenue"]})] * 2)
    refusal = Refusal(
        "HTTP 400 ...",
        "SEMANTIC_LAYER_INVALID_QUERY",
        "Fact orders does not provide role product",
    )
    project = Project(refuse=refusal)

    outcome = tr.translate(llm, catalog, "revenue", [], project, TODAY)

    assert llm.sent[1][-1]["content"] == (
        "The semantic layer refused the query: Fact orders does not provide role product."
        " Reply with a corrected JSON query."
    )
    # Nothing ran.
    assert [kind for kind, _ in project.sent] == ["sql", "sql"]
    assert outcome == {
        "error": "The semantic layer refused the query: HTTP 400 ...",
        "attempts": tr.ATTEMPTS,
    }


def test_a_query_the_engine_fails_goes_back_with_its_code_alone(catalog):
    llm = Script(
        json.dumps({"table": "sales", "metrics": ["revenue"]}),
        json.dumps({"table": "sales", "metrics": ["revenue"], "limit": 10}),
    )
    project = Project(
        fail=Refusal("line 3: 'alice@example.com' is not a date", "SEMANTIC_LAYER_QUERY_FAILED")
    )

    outcome = tr.translate(llm, catalog, "revenue", [], project, TODAY)

    assert llm.sent[1][-1]["content"] == (
        "The query failed to run (SEMANTIC_LAYER_QUERY_FAILED)."
        " Reply with a corrected JSON query."
    )
    # The person asking reads the engine's reason.
    assert outcome == {
        "error": "The query failed to run: line 3: 'alice@example.com' is not a date",
        "attempts": tr.ATTEMPTS,
    }


@pytest.mark.parametrize("step", ["refuse", "fail"])
def test_a_refused_member_token_is_raised_and_not_sent_to_the_model(catalog, step):
    expired = Refusal("the token has expired", "SEMANTIC_LAYER_UNAUTHENTICATED")
    expired.status_code = 401
    llm = Script(json.dumps({"table": "sales", "metrics": ["revenue"]}))

    with pytest.raises(Refusal):
        tr.translate(llm, catalog, "revenue", [], Project(**{step: expired}), TODAY)

    assert len(llm.sent) == 1


def test_two_refusals_end_in_an_error(catalog):
    llm = Script("no json here", json.dumps({"table": "sales", "metrics": ["profit"]}))
    outcome = tr.translate(llm, catalog, "profit?", [], Project(), TODAY)
    assert outcome == {
        "error": "The query is invalid: sales has no metric 'profit'.",
        "attempts": tr.ATTEMPTS,
    }


def test_a_question_without_a_metric_is_answered_with_a_clarification(catalog):
    llm = Script(json.dumps({"clarify": "I can answer about revenue and returns."}))
    project = Project()
    outcome = tr.translate(llm, catalog, "what is the weather", [], project, TODAY)
    assert outcome == {
        "clarify": "I can answer about revenue and returns.",
        "attempts": 1,
    }
    assert project.sent == []


def test_a_follow_up_sees_the_earlier_queries(catalog):
    earlier = {
        "table": "order_items",
        "metrics": ["revenue"],
        "group_by": ["customer.region"],
    }
    llm = Script(
        json.dumps(
            {
                "table": "order_items",
                "metrics": ["revenue"],
                "group_by": ["customer.segment"],
            }
        )
    )
    tr.translate(
        llm,
        catalog,
        "by segment instead",
        [{"question": "revenue by region", "query": earlier}],
        Project(),
        TODAY,
    )
    roles = [m["role"] for m in llm.sent[0]]
    assert roles == ["system", "user", "assistant", "user"]
    assert json.loads(llm.sent[0][2]["content"]) == earlier
