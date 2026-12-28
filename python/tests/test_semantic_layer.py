#
#   Copyright 2026 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#

import pytest
from hopsworks_common import semantic_layer
from hopsworks_common.semantic_layer import (
    SemanticBuild,
    SemanticExport,
    SemanticFile,
    SemanticIssue,
    SemanticProject,
    _metrics,
    _statement,
)


class TestStatement:
    def test_a_statement_is_sent_as_sql(self):
        assert _statement("SELECT AGG(revenue) FROM orders", None) == {
            "sql": "SELECT AGG(revenue) FROM orders"
        }

    def test_a_saved_query_is_sent_by_name(self):
        assert _statement(None, "revenue_by_country") == {
            "savedQuery": "revenue_by_country"
        }

    @pytest.mark.parametrize(
        ("sql", "saved_query"),
        [(None, None), ("SELECT AGG(revenue) FROM orders", "revenue_by_country")],
    )
    def test_exactly_one_of_the_two(self, sql, saved_query):
        with pytest.raises(ValueError, match="exactly one"):
            _statement(sql, saved_query)


CATALOG = {
    "buildId": 12,
    "stale": False,
    "tables": [
        {
            "name": "orders",
            "type": "dataset",
            "fields": [
                {"name": "order_id", "kind": "column", "datatype": "bigint"},
                {
                    "name": "revenue",
                    "kind": "metric",
                    "label": "Revenue",
                    "description": "What customers were charged.",
                    "datatype": "double",
                    "expr": "SUM(amount)",
                    "tags": {"owner": "finance", "certified": True},
                },
                {
                    "name": "avg_order_value",
                    "kind": "metric",
                    "expr": "AGG(revenue) / AGG(order_count)",
                },
                {"name": "customer", "kind": "relationship", "target": "customers"},
            ],
        },
        {
            "name": "sales",
            "type": "constellation",
            "fields": [
                {
                    "name": "paid",
                    "kind": "metric",
                    "expr": "SUM(payments.paid)",
                    "tags": {"owner": "finance"},
                }
            ],
        },
        {"name": "revenue_by_country", "type": "saved_query"},
    ],
}


class TestMetrics:
    def test_the_metric_fields_of_every_table(self):
        assert _metrics(CATALOG, None) == [
            {
                "name": "orders.revenue",
                "table": "orders",
                "field": "revenue",
                "label": "Revenue",
                "description": "What customers were charged.",
                "datatype": "double",
                "expr": "SUM(amount)",
                "tags": {"owner": "finance", "certified": True},
                "group_by": [],
            },
            {
                "name": "orders.avg_order_value",
                "table": "orders",
                "field": "avg_order_value",
                "label": None,
                "description": None,
                "datatype": None,
                "expr": "AGG(revenue) / AGG(order_count)",
                "tags": {},
                "group_by": [],
            },
            {
                "name": "sales.paid",
                "table": "sales",
                "field": "paid",
                "label": None,
                "description": None,
                "datatype": None,
                "expr": "SUM(payments.paid)",
                "tags": {"owner": "finance"},
                "group_by": [],
            },
        ]

    def test_a_window_metric_says_what_it_is_grouped_by(self):
        field = {"name": "running", "kind": "metric", "groupBy": ["ordered_day"]}
        catalog = {"tables": [{"name": "orders", "fields": [field]}]}
        assert _metrics(catalog, None)[0]["group_by"] == ["ordered_day"]

    def test_tags_keep_the_metrics_that_carry_every_one(self):
        assert [m["name"] for m in _metrics(CATALOG, ["owner"])] == [
            "orders.revenue",
            "sales.paid",
        ]
        assert [m["name"] for m in _metrics(CATALOG, ["owner", "certified"])] == [
            "orders.revenue"
        ]
        assert _metrics(CATALOG, ["missing"]) == []

    def test_an_empty_catalog_has_no_metrics(self):
        assert _metrics({}, None) == []
        assert _metrics({"tables": None}, ["owner"]) == []


class TestModels:
    def test_project_round_trip(self):
        sp = SemanticProject.from_response_json(
            {
                "id": 7,
                "projectId": 119,
                "name": "sales",
                "rootPath": "/Projects/demo/semantic",
                "deploymentMode": "FOLLOW",
                "currentBuildId": None,
                "latestBuild": {"id": 1, "status": "COMPILING", "gitCommit": "a1b2c3d"},
                "someNewField": "ignored",
            }
        )

        assert sp.latest_build == SemanticBuild(
            id=1, status="COMPILING", git_commit="a1b2c3d"
        )
        assert sp.to_dict()["latest_build"]["git_commit"] == "a1b2c3d"
        assert list(sp.to_dict()) == [
            "id",
            "project_id",
            "name",
            "root_path",
            "git_repository_id",
            "deployment_mode",
            "current_build_id",
            "latest_build",
            "creator",
            "owner",
            "created",
            "missing_mandatory_tags",
        ]
        assert sp.current_build_id is None
        assert sp.missing_mandatory_tags == []
        assert SemanticProject.from_response_json(None) is None

    def test_project_reads_its_owner_and_keeps_its_creator(self):
        sp = SemanticProject.from_response_json(
            {"id": 7, "name": "sales", "creator": "meb10000", "owner": "meb10001"}
        )

        assert (sp.creator, sp.owner) == ("meb10000", "meb10001")
        assert sp.to_dict()["owner"] == "meb10001"
        assert sp.to_dict()["creator"] == "meb10000"

    def test_a_project_without_an_owner(self):
        sp = SemanticProject.from_response_json(
            {"id": 7, "name": "sales", "creator": "meb10000", "owner": None}
        )

        assert sp.owner is None
        assert sp.to_dict()["owner"] is None

    def test_missing_mandatory_tags_are_their_names(self):
        sp = SemanticProject.from_response_json(
            {"id": 7, "name": "sales", "missingMandatoryTags": [{"name": "owner"}]}
        )

        assert sp.missing_mandatory_tags == ["owner"]
        assert sp.to_dict()["missing_mandatory_tags"] == ["owner"]

    def test_build_with_issues(self):
        build = SemanticBuild.from_response_json(
            {
                "id": 12,
                "semanticProjectId": 7,
                "status": "INVALID",
                "errorCount": 1,
                "warningCount": 0,
                "issues": [
                    {
                        "level": "ERROR",
                        "rule": "UNIQUE_NAMES",
                        "message": "dup",
                        "file": "a.yml",
                        "line": 3,
                        "element": "calculation:orders.revenue",
                    }
                ],
            }
        )

        assert build.semantic_project_id == 7
        assert build.issues == [
            SemanticIssue(
                level="ERROR",
                rule="UNIQUE_NAMES",
                message="dup",
                file="a.yml",
                line=3,
                element="calculation:orders.revenue",
            )
        ]
        assert (
            str(build.issues[0])
            == "ERROR UNIQUE_NAMES a.yml:3 calculation:orders.revenue: dup"
        )
        assert (
            SemanticBuild.from_response_json(build.to_dict() | {"issues": None}).id
            == 12
        )

    @pytest.mark.parametrize(
        "path", ["models/orders.yml", "models/saved/revenue_by_country.sql"]
    )
    def test_file_round_trip(self, path):
        listed = {"path": path, "size": 42, "etag": "ab12"}

        file = SemanticFile.from_response_json({**listed, "newField": 1})

        assert file.to_dict() == {**listed, "content": None}
        assert SemanticFile.from_response_json(None) is None


class TestExport:
    JSON = {
        "name": "revenue_by_country",
        "savedQuery": "revenue_by_country",
        "featureGroup": "revenue_by_country",
        "featureGroupId": 501,
        "version": 1,
        "primaryKey": ["country"],
        "eventTime": "day",
        "schedule": "0 0 2 * * ?",
        "lookback": "7 days",
        "enabled": True,
        "jobName": "semantic_export_sales_revenue_by_country",
        "lastStatus": "SUCCEEDED",
        "lastRun": "2026-11-07T02:00:05Z",
        "rows": 123,
        "lastMessage": "Replaced the rows from 2026-10-31T00:00:00Z on.",
        "generation": 3,
    }

    def test_from_the_control_plane_answer(self):
        export = SemanticExport.from_response_json(self.JSON)

        assert export == SemanticExport(
            name="revenue_by_country",
            saved_query="revenue_by_country",
            feature_group="revenue_by_country",
            feature_group_id=501,
            version=1,
            primary_key=["country"],
            event_time="day",
            schedule="0 0 2 * * ?",
            lookback="7 days",
            enabled=True,
            job_name="semantic_export_sales_revenue_by_country",
            last_status="SUCCEEDED",
            last_run="2026-11-07T02:00:05Z",
            last_rows=123,
            last_message="Replaced the rows from 2026-10-31T00:00:00Z on.",
        )
        assert SemanticExport.from_response_json(export.to_dict()) == export

    def test_an_export_that_never_ran_is_named_after_its_saved_query(self):
        export = SemanticExport.from_response_json(
            {"name": "e", "lastStatus": "NEVER_RUN", "featureGroupId": None}
        )

        assert export.saved_query == "e"
        assert export.primary_key == []
        assert export.feature_group_id is None
        assert export.last_rows is None
        assert export.last_status == "NEVER_RUN"
        assert SemanticExport.from_response_json(None) is None


def test_polars_conversion_of_a_json_result():
    pl = pytest.importorskip("polars")

    frame = semantic_layer._to_dataframe(
        {"columns": [{"name": "a"}, {"name": "b"}], "rows": [[1, "x"], [2, None]]},
        "polars",
    )

    assert isinstance(frame, pl.DataFrame)
    assert frame.columns == ["a", "b"]
    assert frame["a"].to_list() == [1, 2]
