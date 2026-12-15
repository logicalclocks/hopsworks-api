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
"""Tests for ``hops semantic init``: the scaffold it writes, and its folder, new repository and existing repository modes."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.commands import fg as fg_cmd
from hopsworks.cli.commands import git as git_cmd
from hopsworks.cli.commands import semantic
from hopsworks.cli.main import cli
from hopsworks_common.client.exceptions import GitException, SemanticBuildException
from hopsworks_common.semantic_layer import SemanticBuild, SemanticIssue


yaml = pytest.importorskip("yaml")


def _feature(name, type, description=None):
    return SimpleNamespace(name=name, type=type, description=description)


def _fg(name, version, features, primary_key, event_time=None, **extra):
    return SimpleNamespace(
        name=name,
        version=version,
        features=[_feature(*f) for f in features],
        primary_key=primary_key,
        event_time=event_time,
        description=extra.get("description"),
        feature_store_name=extra.get("feature_store_name", "demo_featurestore"),
    )


ORDERS = _fg(
    "orders",
    1,
    [
        ("order_id", "bigint"),
        ("customer_id", "bigint"),
        ("order_ts", "timestamp"),
        ("status", "string", "Where the order is"),
        ("amount", "decimal(10,2)"),
        ("quantity", "int"),
    ],
    ["order_id"],
    "order_ts",
    description="One row per order.",
)
CUSTOMERS = _fg(
    "customers",
    2,
    [("customer_id", "bigint"), ("country", "string")],
    ["customer_id"],
    feature_store_name="crm_featurestore",
)


def _semantic(files):
    return yaml.safe_load(files["models/semantic.yml"])


def _uncommented_metrics(files):
    text = files["models/semantic.yml"]
    block = text[text.index("# metrics:") :]
    return yaml.safe_load(
        "\n".join(line[2:] for line in block.splitlines() if line.startswith("# "))
    )["metrics"]


def _by_name(items):
    return {item["name"]: item for item in items}


class TestScaffold:
    def test_dbt_project_is_named_after_the_semantic_project(self):
        files = semantic._scaffold("sales", [ORDERS], "demo_featurestore")

        assert set(files) == {"dbt_project.yml", "models/semantic.yml"}
        project = yaml.safe_load(files["dbt_project.yml"])
        assert project["name"] == "sales"
        assert project["model-paths"] == ["models"]

    def test_a_feature_group_becomes_a_semantic_model_pinned_to_its_version(self):
        model = _semantic(semantic._scaffold("sales", [ORDERS], "demo_featurestore"))[
            "semantic_models"
        ][0]

        assert model["name"] == "orders"
        assert model["description"] == "One row per order."
        assert model["model"] == "ref('orders')"
        assert model["config"]["meta"]["hopsworks"] == {
            "feature_group": "orders",
            "version": 1,
        }
        assert model["defaults"] == {"agg_time_dimension": "order_ts"}
        assert model["entities"] == [
            {"name": "order", "type": "primary", "expr": "order_id"}
        ]
        dimensions = _by_name(model["dimensions"])
        assert dimensions["order_ts"]["type"] == "time"
        assert dimensions["order_ts"]["type_params"] == {"time_granularity": "day"}
        assert dimensions["status"] == {
            "name": "status",
            "type": "categorical",
            "expr": "status",
            "description": "Where the order is",
        }
        assert set(dimensions) == {"order_ts", "status"}
        measures = _by_name(model["measures"])
        assert measures["orders_count"]["agg"] == "count"
        assert measures["orders_count"]["expr"] == "order_id"
        assert {name: m["agg"] for name, m in measures.items()} == {
            "orders_count": "count",
            "customer_id": "sum",
            "amount": "sum",
            "quantity": "sum",
        }

    def test_metrics_are_commented_out_one_per_measure(self):
        files = semantic._scaffold("sales", [ORDERS], "demo_featurestore")

        assert "metrics" not in _semantic(files)
        metrics = _uncommented_metrics(files)
        assert [m["name"] for m in metrics] == [
            "orders_count",
            "customer_id",
            "amount",
            "quantity",
        ]
        assert metrics[0] == {
            "name": "orders_count",
            "label": "Orders count",
            "type": "simple",
            "type_params": {"measure": "orders_count"},
        }
        assert "hops semantic compile sales --wait" in files["models/semantic.yml"]

    def test_a_column_named_like_another_models_key_is_a_foreign_entity(self):
        models = _by_name(
            _semantic(
                semantic._scaffold("sales", [ORDERS, CUSTOMERS], "demo_featurestore")
            )["semantic_models"]
        )

        assert models["orders"]["entities"][1] == {
            "name": "customer",
            "type": "foreign",
            "expr": "customer_id",
        }
        # A key is not a measure.
        assert "customer_id" not in _by_name(models["orders"]["measures"])
        assert models["customers"]["entities"] == [
            {"name": "customer", "type": "primary", "expr": "customer_id"}
        ]

    def test_a_shared_feature_group_is_named_with_its_feature_store(self):
        models = _by_name(
            _semantic(
                semantic._scaffold("sales", [ORDERS, CUSTOMERS], "demo_featurestore")
            )["semantic_models"]
        )

        assert "feature_store" not in models["orders"]["config"]["meta"]["hopsworks"]
        assert models["customers"]["config"]["meta"]["hopsworks"] == {
            "feature_group": "customers",
            "version": 2,
            "feature_store": "crm_featurestore",
        }

    def test_without_an_event_time_a_model_has_dimensions_but_no_measures(self):
        files = semantic._scaffold("sales", [CUSTOMERS], "crm_featurestore")
        model = _semantic(files)["semantic_models"][0]

        assert "measures" not in model and "defaults" not in model
        assert _by_name(model["dimensions"])["country"]["type"] == "categorical"
        assert "the feature group has no event time" in files["models/semantic.yml"]
        assert "A measure added here has no time" in files["models/semantic.yml"]
        assert "# metrics:" not in files["models/semantic.yml"]

    def test_an_event_time_that_is_not_a_time_gives_no_measures(self):
        fg = _fg("clicks", 1, [("id", "bigint"), ("ts", "bigint")], ["id"], "ts")

        files = semantic._scaffold("web", [fg])

        assert "measures" not in _semantic(files)["semantic_models"][0]
        assert (
            "event time ts is not a timestamp or date" in files["models/semantic.yml"]
        )
        # The compiler refuses a measure without agg_time_dimension over such an event time.
        assert "needs agg_time_dimension" in files["models/semantic.yml"]
        assert "has no time" not in files["models/semantic.yml"]

    def test_a_composite_or_missing_key_makes_the_model_its_own_primary_entity(self):
        lines = _fg(
            "order_lines",
            1,
            [
                ("order_id", "bigint"),
                ("line_no", "int"),
                ("sku", "string"),
                ("price", "double"),
                ("line_date", "date"),
            ],
            ["order_id", "line_no"],
            "line_date",
        )
        events = _fg("events", 3, [("ts", "timestamp"), ("kind", "string")], [], "ts")

        models = _by_name(
            _semantic(semantic._scaffold("sales", [ORDERS, lines, events]))[
                "semantic_models"
            ]
        )

        assert models["order_lines"]["primary_entity"] == "order_lines"
        # order_id is the orders model's key, so it joins there.
        assert models["order_lines"]["entities"] == [
            {"name": "order", "type": "foreign", "expr": "order_id"}
        ]
        assert set(_by_name(models["order_lines"]["measures"])) == {
            "order_lines_count",
            "price",
        }
        assert set(_by_name(models["order_lines"]["dimensions"])) == {
            "line_date",
            "sku",
        }
        assert models["events"]["primary_entity"] == "events"
        assert "entities" not in models["events"]
        assert _by_name(models["events"]["measures"])["events_count"]["expr"] == "ts"

    def test_features_named_like_sql_keywords_are_quoted(self):
        fg = _fg(
            "readings",
            1,
            [("id", "bigint"), ("date", "date"), ("value", "double")],
            ["id"],
            "date",
        )

        model = _semantic(semantic._scaffold("iot", [fg]))["semantic_models"][0]

        assert model["defaults"] == {"agg_time_dimension": "date"}
        assert _by_name(model["dimensions"])["date"]["expr"] == '"date"'
        assert _by_name(model["measures"])["value"]["expr"] == '"value"'
        assert model["entities"][0] == {
            "name": "readings",
            "type": "primary",
            "expr": "id",
        }

    def test_names_stay_unique_across_models_and_versions(self):
        orders_v2 = _fg(
            "orders",
            2,
            [("order_id", "bigint"), ("order_ts", "timestamp"), ("amount", "double")],
            ["order_id"],
            "order_ts",
        )

        files = semantic._scaffold("sales", [ORDERS, orders_v2])
        models = _semantic(files)["semantic_models"]

        assert [m["name"] for m in models] == ["orders", "orders_v2"]
        measures = [m["name"] for model in models for m in model["measures"]]
        assert len(measures) == len(set(measures))
        assert "orders_v2_amount" in measures

    def test_no_feature_groups_writes_an_empty_project(self):
        files = semantic._scaffold("blank", [])

        assert _semantic(files) == {"version": 2}
        assert "hops-semantic skill" in files["models/semantic.yml"]


# hopsworks-semantic validate/Validator.java: NAME, RESERVED_NAMES, TimeGranularity and SQL_KEYWORDS.
_VALID_NAME = re.compile(r"^[a-z]((?!__)[a-z0-9_])*[a-z0-9]$")
_RESERVED = {
    "metric_time",
    "mf_internal_uuid",
    "nanosecond",
    "microsecond",
    "millisecond",
    "second",
    "minute",
    "hour",
    "day",
    "week",
    "month",
    "quarter",
    "year",
}
_KEYWORDS = set(
    """
    and as create distinct for from full having in inner into is join left like
    natural not null on or right select union using where with
    """.split()  # noqa: SIM905
)


def _assert_compilable_names(files):
    """Every name in the scaffold passes the compiler's name rules."""
    models = _semantic(files)["semantic_models"]
    kinds = {}
    measure_owner = {}
    pairs = {}
    for model in models:
        assert _VALID_NAME.match(model["name"]) and model["name"] not in _RESERVED
        elements = [(e["name"], "entity") for e in model.get("entities", [])]
        elements += [(d["name"], d["type"]) for d in model.get("dimensions", [])]
        elements += [(m["name"], "measure") for m in model.get("measures", [])]
        names = [name for name, _ in elements]
        assert len(names) == len(set(names)), names
        for name, kind in elements:
            assert _VALID_NAME.match(name), name
            assert name not in _RESERVED, name
            assert name not in _KEYWORDS, name
            # ELEMENT_CONSISTENCY and DIMENSION_CONSISTENCY across models.
            assert kinds.setdefault(name, kind) == kind, name
        for name, kind in elements:
            if kind == "measure":
                assert measure_owner.setdefault(name, model["name"]) == model["name"]
        primary = model.get("primary_entity") or next(
            e["name"] for e in model["entities"] if e["type"] == "primary"
        )
        for name, kind in elements:
            if kind in ("time", "categorical"):
                assert pairs.setdefault((primary, name), model["name"]) == model["name"]
    if "# metrics:" in files["models/semantic.yml"]:
        for metric in _uncommented_metrics(files):
            assert _VALID_NAME.match(metric["name"]) and metric["name"] not in _RESERVED


class TestScaffoldNames:
    @pytest.mark.parametrize(
        ("raw", "name"),
        [
            ("amount", "amount"),
            ("Order Total", "order_total"),
            ("a__b", "a_b"),
            ("amount_", "amount"),
            ("1st_visit", "f_1st_visit"),
            ("x", "x_value"),
            ("_", "f_value"),
            ("day", "day_value"),
            ("week", "week_value"),
            ("month", "month_value"),
            ("quarter", "quarter_value"),
            ("year", "year_value"),
            ("hour", "hour_value"),
            ("metric_time", "metric_time_value"),
            ("mf_internal_uuid", "mf_internal_uuid_value"),
            ("select", "select_value"),
            ("FROM", "from_value"),
            ("date", "date"),
        ],
    )
    def test_element_names_pass_the_compiler(self, raw, name):
        assert semantic._element_name(raw) == name

    @pytest.mark.parametrize(
        ("column", "entity"),
        [
            ("customer_id", "customer"),
            ("id", "readings"),
            ("x_id", "x_id"),
            ("day_id", "day_id"),
            ("in_id", "in_id"),
            ("month", "month_value"),
        ],
    )
    def test_an_entity_keeps_the_key_column_when_its_stem_is_refused(
        self, column, entity
    ):
        assert semantic._entity_name(column, "readings") == entity

    def test_reserved_and_short_features_get_a_value_suffix(self):
        fg = _fg(
            "d",
            1,
            [
                ("id", "bigint"),
                ("day", "date"),
                ("x", "string"),
                ("year", "string"),
                ("select", "string"),
                ("metric_time", "string"),
                ("q", "double"),
                ("week", "int"),
            ],
            ["id"],
            "day",
        )

        files = semantic._scaffold("calendar", [fg])
        model = _semantic(files)["semantic_models"][0]

        assert model["name"] == "d_value"
        assert model["entities"] == [
            {"name": "d_value", "type": "primary", "expr": "id"}
        ]
        assert model["defaults"] == {"agg_time_dimension": "day_value"}
        assert {d["name"]: d["expr"] for d in model["dimensions"]} == {
            "day_value": '"day"',
            "x_value": "x",
            "year_value": '"year"',
            "select_value": '"select"',
            "metric_time_value": "metric_time",
        }
        assert {m["name"]: m["expr"] for m in model["measures"]} == {
            "d_value_count": "id",
            "q_value": "q",
            "week_value": "week",
        }
        assert [m["name"] for m in _uncommented_metrics(files)] == [
            "d_value_count",
            "q_value",
            "week_value",
        ]
        _assert_compilable_names(files)

    def test_a_suffixed_name_that_is_taken_gets_the_model_prefix(self):
        fg = _fg(
            "events",
            1,
            [
                ("id", "bigint"),
                ("ts", "timestamp"),
                ("x", "string"),
                ("x_value", "string"),
            ],
            ["id"],
            "ts",
        )

        model = _semantic(semantic._scaffold("web", [fg]))["semantic_models"][0]

        assert {d["name"]: d["expr"] for d in model["dimensions"]} == {
            "ts": "ts",
            "x_value": "x",
            "events_x_value": "x_value",
        }

    def test_a_name_is_one_kind_of_element_across_models(self):
        # customer is the customers model's entity, so the visits model's string
        # feature customer, written first, cannot be a dimension of that name.
        visits = _fg(
            "visits",
            1,
            [
                ("visit_id", "bigint"),
                ("ts", "timestamp"),
                ("customer", "string"),
                ("amount", "string"),
            ],
            ["visit_id"],
            "ts",
        )
        customers = _fg(
            "customers",
            1,
            [("customer_id", "bigint"), ("since", "date"), ("amount", "double")],
            ["customer_id"],
            "since",
        )

        files = semantic._scaffold("crm", [visits, customers])
        models = _by_name(_semantic(files)["semantic_models"])

        assert "visits_customer" in _by_name(models["visits"]["dimensions"])
        assert models["customers"]["entities"] == [
            {"name": "customer", "type": "primary", "expr": "customer_id"}
        ]
        assert "amount" in _by_name(models["visits"]["dimensions"])
        assert "customers_amount" in _by_name(models["customers"]["measures"])
        _assert_compilable_names(files)

    def test_models_with_one_primary_entity_do_not_share_a_dimension_name(self):
        orders_v2 = _fg(
            "orders",
            2,
            [("order_id", "bigint"), ("order_ts", "timestamp"), ("status", "string")],
            ["order_id"],
            "order_ts",
        )

        files = semantic._scaffold("sales", [ORDERS, orders_v2])
        models = _by_name(_semantic(files)["semantic_models"])

        assert models["orders_v2"]["entities"][0]["name"] == "order"
        assert models["orders_v2"]["defaults"] == {
            "agg_time_dimension": "orders_v2_order_ts"
        }
        assert set(_by_name(models["orders_v2"]["dimensions"])) == {
            "orders_v2_order_ts",
            "orders_v2_status",
        }
        _assert_compilable_names(files)

    def test_the_scaffold_is_the_same_on_every_run(self):
        feature_groups = [ORDERS, CUSTOMERS]

        assert semantic._scaffold("sales", feature_groups) == semantic._scaffold(
            "sales", feature_groups
        )

    @pytest.mark.parametrize(
        "feature_groups",
        [[ORDERS], [ORDERS, CUSTOMERS], [CUSTOMERS, ORDERS]],
    )
    def test_the_existing_scaffolds_pass_the_name_rules(self, feature_groups):
        _assert_compilable_names(semantic._scaffold("sales", feature_groups))


@pytest.fixture
def sl(mock_project):
    api = mock.MagicMock(name="SemanticLayerApi")
    api.get_project.return_value = None
    api._mandatory_tags.return_value = set()
    api._absolute_path.side_effect = lambda path: (
        path if path.startswith("/") else f"/Projects/demo/{path}"
    )
    mock_project.get_semantic_layer_api.return_value = api
    sp = mock.MagicMock(name="SemanticProject")
    sp.name = "sales"
    sp.root_path = "/Projects/demo/Resources/semantic/sales"
    sp.to_dict.return_value = {"name": "sales"}
    sp.compile.return_value = SemanticBuild(id=1, status="VALID", warning_count=0)
    api.create_project.return_value = sp
    return api


@pytest.fixture
def datasets(mock_project):
    """HopsFS with /Projects/demo/Resources and nothing under it; uploads are read while their files exist."""
    api = mock.MagicMock(name="DatasetApi")
    existing = {"/Projects/demo/Resources"}
    uploaded = {}

    def upload(local_path, upload_path):
        root = Path(local_path)
        uploaded["parent"] = upload_path
        uploaded["name"] = root.name
        uploaded["files"] = {
            f.relative_to(root).as_posix(): f.read_text()
            for f in root.rglob("*")
            if f.is_file()
        }

    api.exists.side_effect = lambda path: path in existing
    api.mkdir.side_effect = existing.add
    api.upload.side_effect = upload
    api.uploaded = uploaded
    api.existing = existing
    mock_project.get_dataset_api.return_value = api
    return api


@pytest.fixture
def feature_groups(mocker):
    by_name = {"orders": ORDERS, "customers": CUSTOMERS}
    return mocker.patch.object(
        fg_cmd, "_get_fg", side_effect=lambda ctx, name, version: by_name[name]
    )


def _run(*args, **kwargs):
    return CliRunner().invoke(cli, ["semantic", "init", *args], **kwargs)


class TestInitInAFolder:
    def test_writes_the_scaffold_registers_and_compiles_it(
        self, sl, datasets, feature_groups
    ):
        result = _run("sales", "--from-fg", "orders", "--from-fg", "customers:2")

        assert result.exit_code == 0, result.output
        feature_groups.assert_has_calls(
            [
                mock.call(mock.ANY, "orders", None),
                mock.call(mock.ANY, "customers", 2),
            ]
        )
        datasets.mkdir.assert_called_once_with("/Projects/demo/Resources/semantic")
        assert datasets.uploaded["parent"] == "/Projects/demo/Resources/semantic"
        assert datasets.uploaded["name"] == "sales"
        assert set(datasets.uploaded["files"]) == {
            "dbt_project.yml",
            "models/semantic.yml",
        }
        sl.create_project.assert_called_once_with(
            "sales",
            "/Projects/demo/Resources/semantic/sales",
            git_repository_id=None,
            format="DBT",
            deployment_mode="FOLLOW",
        )
        sl.create_project.return_value.compile.assert_called_once_with(wait=True)
        assert "Build 1: VALID" in result.output
        assert "Uncomment the metrics" in result.output

    def test_a_missing_mandatory_tag_is_refused_before_anything_is_written(
        self, sl, datasets, feature_groups
    ):
        sl._mandatory_tags.return_value = {"owner", "domain"}

        result = _run("sales", "--from-fg", "orders", "--tag", "domain=sales")

        assert result.exit_code == 1
        assert "owner" in result.output
        assert "--tag NAME=VALUE" in result.output
        datasets.mkdir.assert_not_called()
        assert datasets.uploaded == {}
        sl.create_project.assert_not_called()

    def test_a_refused_registration_says_how_to_register_the_files(
        self, sl, datasets, feature_groups
    ):
        sl.create_project.side_effect = RuntimeError("the backend refused it")

        result = _run("sales", "--from-fg", "orders", "--tag", 'quality={"tier": 1}')

        assert result.exit_code == 1
        assert "the backend refused it" in result.output
        assert (
            "hops semantic create sales --path /Projects/demo/Resources/semantic/sales"
            " --format DBT --tag 'quality={\"tier\": 1}'"
        ) in result.output.replace("\n", " ")

    def test_path_mode_and_tags_reach_the_registration(
        self, sl, datasets, feature_groups
    ):
        result = _run(
            "sales",
            "--from-fg",
            "orders",
            "--path",
            "Resources/metrics/sales",
            "--mode",
            "pinned",
            "--tag",
            "domain=sales",
        )

        assert result.exit_code == 0, result.output
        assert datasets.uploaded["parent"] == "/Projects/demo/Resources/metrics"
        args, kwargs = sl.create_project.call_args
        assert args == ("sales", "/Projects/demo/Resources/metrics/sales")
        assert kwargs["deployment_mode"] == "PINNED"
        assert kwargs["tags"] == {"domain": "sales"}

    def test_a_trailing_slash_names_the_same_directory(
        self, sl, datasets, feature_groups
    ):
        result = _run(
            "sales", "--from-fg", "orders", "--path", "/Projects/demo/Resources/x/"
        )

        assert result.exit_code == 0, result.output
        assert (datasets.uploaded["parent"], datasets.uploaded["name"]) == (
            "/Projects/demo/Resources",
            "x",
        )
        assert sl.create_project.call_args.args[1] == "/Projects/demo/Resources/x"

    @pytest.mark.parametrize("path", ["Resources/..", ".", "/Projects/demo/x/../.."])
    def test_a_path_that_names_no_directory_of_its_own_is_refused(
        self, sl, datasets, feature_groups, path
    ):
        result = _run("sales", "--from-fg", "orders", "--path", path)

        assert result.exit_code == 1
        assert "names no directory" in result.output
        datasets.upload.assert_not_called()
        sl.create_project.assert_not_called()

    def test_an_existing_directory_is_never_overwritten(
        self, sl, datasets, feature_groups
    ):
        datasets.existing.add("/Projects/demo/Resources/semantic/sales")

        result = _run("sales", "--from-fg", "orders")

        assert result.exit_code == 1
        assert "already exists" in result.output
        datasets.upload.assert_not_called()
        sl.create_project.assert_not_called()

    def test_an_existing_semantic_project_is_refused_first(
        self, sl, datasets, feature_groups
    ):
        sl.get_project.return_value = mock.MagicMock()

        result = _run("sales", "--from-fg", "orders")

        assert result.exit_code == 1
        assert "already exists" in result.output
        feature_groups.assert_not_called()
        datasets.upload.assert_not_called()

    def test_without_feature_groups_nothing_is_compiled(self, sl, datasets):
        result = _run("--json", "sales")

        assert result.exit_code == 0, result.output
        sl.create_project.return_value.compile.assert_not_called()
        assert json.loads(result.output)["build"] is None
        assert (
            "semantic_models"
            not in datasets.uploaded["files"]["models/semantic.yml"].split("#", 1)[0]
        )

    def test_an_invalid_build_shows_its_issues_and_exits_one(
        self, sl, datasets, feature_groups
    ):
        build = SemanticBuild(
            id=1,
            status="INVALID",
            error_count=1,
            issues=[
                SemanticIssue(
                    level="ERROR",
                    rule="EXPR",
                    message="unknown column",
                    file="models/semantic.yml",
                    line=9,
                )
            ],
        )
        sl.create_project.return_value.compile.side_effect = SemanticBuildException(
            "sales", build
        )

        result = _run("sales", "--from-fg", "orders")

        assert result.exit_code == 1
        assert "unknown column" in result.output

    def test_a_spine_group_is_refused(self, sl, datasets, mocker):
        spine = mock.MagicMock(name="SpineGroup")
        spine.__class__ = type("SpineGroup", (), {})
        spine.name, spine.version = "dates", 1
        mocker.patch.object(fg_cmd, "_get_fg", return_value=spine)

        result = _run("sales", "--from-fg", "dates")

        assert result.exit_code == 1
        assert "dates version 1" in result.output
        assert "spine group" in result.output
        datasets.upload.assert_not_called()
        sl.create_project.assert_not_called()

    @staticmethod
    def _external(**source):
        accounts = _fg(
            "crm_accounts",
            1,
            [("account_id", "bigint"), ("opened_at", "timestamp")],
            ["account_id"],
            "opened_at",
        )
        data_source = SimpleNamespace(
            storage_connector=SimpleNamespace(name="crm_pg"),
            **{
                "query": None,
                "path": None,
                "database": "crm",
                "table": None,
                **source,
            },
        )
        return type("ExternalFeatureGroup", (SimpleNamespace,), {})(
            **vars(accounts), data_source=data_source
        )

    def test_an_external_feature_group_over_a_table_is_scaffolded(
        self, sl, datasets, mocker
    ):
        # The compile resolves it through a Trino catalog of its data source (HWORKS-3875).
        mocker.patch.object(
            fg_cmd, "_get_fg", return_value=self._external(table="accounts")
        )

        result = _run("sales", "--from-fg", "crm_accounts")

        assert result.exit_code == 0, result.output
        assert (
            "ref('crm_accounts')" in datasets.uploaded["files"]["models/semantic.yml"]
        )
        sl.create_project.assert_called_once()

    @pytest.mark.parametrize(
        "source",
        [
            {"query": "SELECT * FROM accounts", "table": None},
            {"query": "SELECT * FROM accounts", "table": "accounts"},
            {"path": "s3://crm/accounts/", "table": None},
        ],
        ids=["query", "query-and-table", "path"],
    )
    def test_an_external_feature_group_over_a_query_or_path_is_refused(
        self, sl, datasets, mocker, source
    ):
        mocker.patch.object(fg_cmd, "_get_fg", return_value=self._external(**source))

        result = _run("sales", "--from-fg", "crm_accounts")

        assert result.exit_code == 1
        assert "crm_accounts version 1" in result.output
        assert "SQL query or a path" in result.output
        datasets.upload.assert_not_called()
        sl.create_project.assert_not_called()

    def test_an_unresolved_external_feature_group_names_its_catalog(
        self, sl, datasets, mocker
    ):
        mocker.patch.object(
            fg_cmd, "_get_fg", return_value=self._external(table="accounts")
        )
        build = SemanticBuild(
            id=1,
            status="INVALID",
            error_count=1,
            issues=[
                SemanticIssue(
                    level="ERROR",
                    rule="RELATION",
                    message="no feature group in demo_featurestore matches crm_accounts",
                    file="models/semantic.yml",
                    line=3,
                )
            ],
        )
        sl.create_project.return_value.compile.side_effect = SemanticBuildException(
            "sales", build
        )

        result = _run("sales", "--from-fg", "crm_accounts")

        assert result.exit_code == 1
        assert "crm_accounts version 1" in result.output
        assert "create_trino_catalog()" in result.output

    def test_an_invalid_build_without_a_relation_issue_has_no_catalog_hint(
        self, sl, datasets, mocker
    ):
        mocker.patch.object(
            fg_cmd, "_get_fg", return_value=self._external(table="accounts")
        )
        build = SemanticBuild(
            id=1,
            status="INVALID",
            error_count=1,
            issues=[
                SemanticIssue(
                    level="ERROR",
                    rule="EXPR",
                    message="unknown column",
                    file="models/semantic.yml",
                    line=9,
                )
            ],
        )
        sl.create_project.return_value.compile.side_effect = SemanticBuildException(
            "sales", build
        )

        result = _run("sales", "--from-fg", "crm_accounts")

        assert result.exit_code == 1
        assert "create_trino_catalog()" not in result.output

    def test_a_bad_version_is_a_usage_error(self, sl, datasets, feature_groups):
        result = _run("sales", "--from-fg", "orders:latest")

        assert result.exit_code == 2
        assert "FG:VERSION" in result.output


class TestInitFromAnExistingRepository:
    @pytest.fixture
    def git_api(self, mock_project, datasets):
        api = mock.MagicMock(name="GitApi")
        api._clone.return_value = SimpleNamespace(
            path="/Projects/demo/Resources/semantic/metrics", id=31
        )
        mock_project.get_git_api.return_value = api
        return api

    def test_clones_into_resources_semantic_and_registers_the_clone(
        self, sl, git_api, datasets
    ):
        result = _run("sales", "--repo", "https://github.com/acme/metrics.git")

        assert result.exit_code == 0, result.output
        git_api._clone.assert_called_once_with(
            "https://github.com/acme/metrics.git",
            "/Projects/demo/Resources/semantic",
            provider="GitHub",
            timeout=semantic._CLONE_TIMEOUT_SECONDS,
        )
        sl.create_project.assert_called_once_with(
            "sales",
            "/Projects/demo/Resources/semantic/metrics",
            git_repository_id=31,
            format="AUTO",
            deployment_mode="FOLLOW",
        )
        datasets.upload.assert_not_called()
        sl.create_project.return_value.compile.assert_called_once_with(wait=True)

    def test_an_unknown_host_leaves_the_provider_to_the_default(self, sl, git_api):
        result = _run("sales", "--repo", "https://git.acme.internal/metrics.git")

        assert result.exit_code == 0, result.output
        assert git_api._clone.call_args.kwargs["provider"] is None

    @pytest.mark.parametrize(
        ("extra", "message"),
        [(["--from-fg", "orders"], "--from-fg"), (["--path", "x"], "--path")],
    )
    def test_scaffold_options_are_refused(self, sl, git_api, extra, message):
        result = _run("sales", "--repo", "https://github.com/acme/metrics.git", *extra)

        assert result.exit_code == 2
        assert message in result.output
        git_api._clone.assert_not_called()

    def test_a_failed_clone_registers_nothing(self, sl, git_api):
        git_api._clone.side_effect = GitException("authentication required")

        result = _run("sales", "--repo", "https://github.com/acme/metrics.git")

        assert result.exit_code == 1
        assert "authentication required" in result.output
        sl.create_project.assert_not_called()

    @pytest.mark.parametrize(
        "url",
        [
            "https://user:token@github.com/acme/metrics.git",
            "https://token@github.com/acme/metrics.git",
        ],
    )
    def test_a_url_with_a_login_is_refused_before_any_request(self, sl, git_api, url):
        result = _run("sales", "--repo", url)

        assert result.exit_code == 2
        assert "hops git provider set" in result.output
        assert "token@" not in result.output
        sl.get_project.assert_not_called()
        git_api._clone.assert_not_called()

    def test_a_failed_clone_prints_urls_without_their_login(self, sl, git_api):
        git_api._clone.side_effect = GitException(
            "fatal: unable to access 'https://user:token@github.com/acme/metrics.git/'"
        )

        result = _run("sales", "--repo", "https://github.com/acme/metrics.git")

        assert result.exit_code == 1
        assert "'https://github.com/acme/metrics.git/'" in result.output
        assert "user:token" not in result.output


class FakeShell:
    """Answers the gh and git commands init runs, recording each with its environment and the files in its working directory."""

    def __init__(
        self,
        taken=(),
        logged_in=True,
        email=False,
        push_fails=False,
        arrived=False,
        push_url=None,
        fetch_url=None,
    ):
        self.calls = []
        # The environment each command was given, None for the caller's own.
        self.envs = []
        self.taken = set(taken)
        self.logged_in = logged_in
        self.email = email
        self.push_fails = push_fails
        # Whether the remote has the commit after a push that reported a failure; None when it does not say, "branch" or "main" when it holds something else.
        self.arrived = arrived
        # Where git would really push, the remote's own URL unless a rule rewrites it.
        self.push_url = push_url
        # Where git reads the remote's refs from, the remote's own URL unless a rule or a mirror says otherwise.
        self.fetch_url = fetch_url
        self.remote = None
        self.pushed_files = None

    def __call__(self, args, cwd=None, timeout=120, env=None):
        self.calls.append(list(args))
        self.envs.append(env)
        if args[:3] == ["gh", "auth", "token"]:
            # The login gh has of its own.
            assert args[3:] == ["--hostname", "github.com"]
            if self.logged_in:
                return self._done(args, 0, out="gho_secret\n")
            return self._done(args, 1, err="no oauth token found for github.com")
        if args[:3] == ["gh", "repo", "view"]:
            return self._done(args, 0 if args[3] in self.taken else 1)
        if args[:3] == ["git", "config", "user.email"]:
            return self._done(args, 0 if self.email else 1)
        if args[:3] == ["git", "remote", "add"]:
            self.remote = args[4]
        if args[:3] == ["git", "remote", "get-url"]:
            return self._done(args, 0, out=f"{self.push_url or self.remote}\n")
        if args[:2] == ["git", "rev-parse"]:
            return self._done(args, 0, out="c0ffee\n")
        if args[:3] == ["git", "ls-remote", "--get-url"]:
            return self._done(args, 0, out=f"{self.fetch_url or self.remote}\n")
        if args[:2] == ["git", "ls-remote"]:
            if self.arrived is None:
                return self._done(args, 128, err="fatal: unable to access")
            assert args[2:] == ["origin"]
            out = {
                True: "c0ffee\tHEAD\nc0ffee\trefs/heads/main\n",
                False: "",
                # Something else pushed: a branch of its own, or another commit on main.
                "branch": "beef\trefs/heads/bootstrap\n",
                "main": "beef\tHEAD\nbeef\trefs/heads/main\n",
            }[self.arrived]
            return self._done(args, 0, out=out)
        if args[:2] == ["git", "push"]:
            if self.push_fails:
                return self._done(args, 128, err="fatal: the remote end hung up")
            root = Path(cwd)
            self.pushed_files = sorted(
                f.relative_to(root).as_posix()
                for f in root.rglob("*")
                if f.is_file() and ".git" not in f.relative_to(root).parts
            )
        return self._done(args, 0)

    @staticmethod
    def _done(args, code, out="", err=""):
        return subprocess.CompletedProcess(args, code, out, err)

    def ran(self, *prefix):
        return [c for c in self.calls if c[: len(prefix)] == list(prefix)]

    def env_of(self, *prefix):
        """The environment of the first command that starts with ``prefix``."""
        return next(
            e
            for c, e in zip(self.calls, self.envs, strict=True)
            if c[: len(prefix)] == list(prefix)
        )


class TestInitInANewRepository:
    @pytest.fixture
    def git_api(self, mock_project, datasets):
        api = mock.MagicMock(name="GitApi")
        api._clone.return_value = SimpleNamespace(
            path="/Projects/demo/Resources/semantic/hops-semantic-sales-2", id=44
        )
        mock_project.get_git_api.return_value = api
        return api

    @pytest.fixture
    def providers(self, mocker):
        find = mocker.patch.object(git_cmd, "find_provider", return_value=None)

        # The only way init saves a provider: never over one the account has.
        def saved(username, token, host):
            # What was registered is the account's provider from then on.
            find.return_value = SimpleNamespace(username=username)
            return True

        register = mocker.patch.object(
            git_cmd, "register_provider_if_absent", side_effect=saved
        )
        replace = mocker.patch.object(git_cmd, "register_provider")
        return SimpleNamespace(
            find=find, register=register, replace=replace, saved=saved
        )

    @pytest.fixture(autouse=True)
    def account(self, mocker):
        """The GitHub credential held here, none unless a test sets one, and what GitHub says of each token."""
        held = SimpleNamespace(
            mounted=True,
            credential=None,
            stored=None,
            # The GitHub CLI's login, as FakeShell gives its token: octo's, and unable to delete repositories.
            checks={"gho_secret": ("ok", "octo", {"repo", "read:org", "gist"})},
        )
        mocker.patch.object(
            semantic.github_host,
            "account_credential",
            lambda host: (held.mounted, held.credential),
        )
        mocker.patch.object(
            semantic.github_host, "stored_credential", lambda host: held.stored
        )
        mocker.patch.object(
            semantic.github_host,
            "token_check",
            lambda host, token: held.checks.get(token, ("rejected", None, None)),
        )
        mocker.patch.object(
            semantic.github_host, "sends_authorization", return_value=False
        )
        # A clock that only a wait moves: no test waits for real.
        clock = SimpleNamespace(now=0.0)

        def sleep(seconds):
            clock.now += seconds

        held.sleep = mocker.patch.object(semantic.time, "sleep", side_effect=sleep)
        mocker.patch.object(semantic.time, "monotonic", side_effect=lambda: clock.now)
        return held

    def test_creates_pushes_registers_the_token_clones_and_registers(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        shell = FakeShell(taken={"github.com/octo/hops-semantic-sales"})
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", input="y\ny\n")

        assert result.exit_code == 0, result.output
        assert "octo/hops-semantic-sales-2" in result.output
        providers.register.assert_called_once_with("octo", "gho_secret", "github.com")
        providers.replace.assert_not_called()
        assert "gho_secret" not in result.output
        create = shell.ran("gh", "repo", "create")
        assert create == [
            [
                "gh",
                "repo",
                "create",
                "github.com/octo/hops-semantic-sales-2",
                "--private",
            ]
        ]
        assert shell.pushed_files is not None
        assert {"dbt_project.yml", "models/semantic.yml"} <= set(shell.pushed_files)
        commit = next(c for c in shell.calls if "commit" in c)
        assert "user.email=octo@users.noreply.github.com" in commit
        git_api._clone.assert_called_once_with(
            "https://github.com/octo/hops-semantic-sales-2.git",
            "/Projects/demo/Resources/semantic",
            provider="GitHub",
            timeout=semantic._CLONE_TIMEOUT_SECONDS,
        )
        sl.create_project.assert_called_once_with(
            "sales",
            "/Projects/demo/Resources/semantic/hops-semantic-sales-2",
            git_repository_id=44,
            format="DBT",
            deployment_mode="FOLLOW",
        )
        datasets.upload.assert_not_called()

    def test_the_token_is_registered_before_the_repository_exists(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)
        order = []
        providers.register.side_effect = lambda *a: (
            order.append("register") or providers.saved(*a)
        )
        original = shell.__call__

        def recording(args, cwd=None, timeout=120, env=None):
            if args[:3] == ["gh", "repo", "create"]:
                order.append("create")
            return original(args, cwd=cwd, timeout=timeout, env=env)

        mocker.patch.object(semantic, "_sh", recording)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        assert order == ["register", "create"]

    def test_declining_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", input="n\n")

        assert result.exit_code == 1
        assert not shell.ran("gh", "repo", "create")
        # Asked once, for whether gh has a login: nothing is registered with it.
        assert len(shell.ran("gh", "auth", "token")) == 1
        providers.register.assert_not_called()
        git_api._clone.assert_not_called()
        sl.create_project.assert_not_called()

    def test_declining_the_token_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", input="y\nn\n")

        assert result.exit_code == 1
        assert not shell.ran("gh", "repo", "create")
        providers.register.assert_not_called()

    def test_yes_skips_both_questions(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        mocker.patch.object(semantic, "_sh", FakeShell())
        confirm = mocker.patch("click.confirm")

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        confirm.assert_not_called()
        providers.register.assert_called_once()

    def test_no_save_login_never_registers_and_creates_nothing_without_a_provider(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        # What a caller that did not ask its user passes: --yes alone would register for every project.
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run(
            "sales", "--from-fg", "orders", "--repo", "new", "--yes", "--no-save-login"
        )

        assert result.exit_code == 1
        assert "--no-save-login" in result.output
        assert "hops git provider login" in result.output
        providers.register.assert_not_called()
        assert not shell.ran("gh", "repo", "create")
        sl.create_project.assert_not_called()

    def test_no_save_login_changes_nothing_when_the_account_has_its_provider(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        providers.find.return_value = SimpleNamespace(username="octo")
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run(
            "sales", "--from-fg", "orders", "--repo", "new", "--yes", "--no-save-login"
        )

        assert result.exit_code == 0, result.output
        providers.register.assert_not_called()
        assert shell.ran("gh", "repo", "create")

    def test_save_login_is_the_consent_and_is_not_asked_again(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        mocker.patch.object(semantic, "_sh", FakeShell())
        confirm = mocker.patch("click.confirm")

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--save-login")

        assert result.exit_code == 0, result.output
        # The repository is still asked about.
        assert confirm.call_count == 1
        assert "Create the private GitHub repository" in confirm.call_args.args[0]
        providers.register.assert_called_once()

    def test_save_login_does_not_save_a_login_that_can_delete_repositories(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.checks["gho_secret"] = ("ok", "octo", {"repo", "delete_repo"})
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run(
            "sales", "--from-fg", "orders", "--repo", "new", "--yes", "--save-login"
        )

        assert result.exit_code == 1
        assert "hops git provider login" in result.output
        providers.register.assert_not_called()
        assert not shell.ran("gh", "repo", "create")

    def test_save_login_is_for_a_new_repository(self, sl, datasets, feature_groups):
        result = _run("sales", "--from-fg", "orders", "--no-save-login")

        assert result.exit_code == 2
        assert "--repo new" in result.output

    def test_another_accounts_provider_saved_while_a_name_was_looked_for_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        # None when the login was chosen; mona's by the time the name is free.
        providers.find.side_effect = [None, SimpleNamespace(username="mona")]
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert (
            "registered in your Hopsworks account meanwhile, as mona" in result.output
        )
        providers.register.assert_not_called()
        assert not shell.ran("gh", "repo", "create")
        sl.create_project.assert_not_called()

    def test_the_same_accounts_provider_saved_while_a_name_was_looked_for_is_used(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        octo = SimpleNamespace(username="OCTO")
        providers.find.side_effect = [None, octo, octo]
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        providers.register.assert_not_called()
        assert shell.ran("gh", "repo", "create")

    def test_json_mode_without_yes_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("--json", "sales", "--from-fg", "orders", "--repo", "new")

        assert result.exit_code == 1
        assert "--yes" in result.output
        assert not shell.ran("gh", "repo", "create")
        # Asked once, for whether gh has a login: nothing is registered with it.
        assert len(shell.ran("gh", "auth", "token")) == 1
        providers.register.assert_not_called()
        git_api._clone.assert_not_called()

    def test_a_registered_provider_is_kept_and_not_asked_about(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        providers.find.return_value = SimpleNamespace(username="octo")
        shell = FakeShell(email=True)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--repo", "new", input="y\n")

        assert result.exit_code == 0, result.output
        providers.register.assert_not_called()
        # Asked once, for whether gh has a login: nothing is registered with it.
        assert len(shell.ran("gh", "auth", "token")) == 1
        commit = next(c for c in shell.calls if "commit" in c)
        assert not any(arg.startswith("user.email=") for arg in commit)
        # An empty project has nothing to compile.
        sl.create_project.return_value.compile.assert_not_called()

    def test_a_name_taken_in_hopsfs_is_skipped_too(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        datasets.existing.add("/Projects/demo/Resources/semantic/hops-semantic-sales")
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        assert shell.ran("gh", "repo", "create")[0][3] == (
            "github.com/octo/hops-semantic-sales-2"
        )

    def test_without_a_github_login_nothing_happens(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "gh auth login" in result.output
        assert "Account settings > Git providers" in result.output
        assert shell.calls == [["gh", "auth", "token", "--hostname", "github.com"]]
        providers.register.assert_not_called()
        sl.create_project.assert_not_called()

    def test_every_gh_command_is_pinned_to_the_host_and_takes_no_token_from_the_shell(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)
        mocker.patch.dict(
            "os.environ",
            {"GH_TOKEN": "exported", "GITHUB_TOKEN": "exported", "GH_HOST": ""},
        )

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        gh = [
            (c, e) for c, e in zip(shell.calls, shell.envs, strict=True) if c[0] == "gh"
        ]
        assert len(gh) == 3
        for cmd, env in gh:
            assert env["GH_HOST"] == "github.com"
            tokens = {k: env[k] for k in semantic.github_host.GH_TOKEN_VARS if k in env}
            # gh is asked for its own login with none given, and then acts with the token that was checked:
            # a `gh auth switch` meanwhile does not change the account.
            expected = (
                {} if cmd[:3] == ["gh", "auth", "token"] else {"GH_TOKEN": "gho_secret"}
            )
            assert tokens == expected
        assert shell.env_of("git", "push")["GH_TOKEN"] == "gho_secret"
        assert shell.ran("gh", "repo", "view")[0][3] == (
            "github.com/octo/hops-semantic-sales"
        )
        assert shell.ran("gh", "repo", "create") == [
            ["gh", "repo", "create", "github.com/octo/hops-semantic-sales", "--private"]
        ]

    def test_the_first_push_is_over_https_with_gh_as_the_only_helper(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)
        mocker.patch.dict("os.environ", {"GIT_CONFIG_COUNT": "1"})

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        assert shell.ran("git", "remote", "add") == [
            [
                "git",
                "remote",
                "add",
                "origin",
                "https://github.com/octo/hops-semantic-sales.git",
            ]
        ]
        assert shell.ran("git", "push") == [["git", "push", "-u", "origin", "main"]]
        env = shell.env_of("git", "push")
        assert env["GIT_TERMINAL_PROMPT"] == "0"
        assert env["GIT_CONFIG_COUNT"] == "3"
        assert env["GIT_CONFIG_KEY_1"] == "credential.https://github.com.helper"
        assert env["GIT_CONFIG_VALUE_1"] == ""
        assert env["GIT_CONFIG_KEY_2"] == "credential.https://github.com.helper"
        assert env["GIT_CONFIG_VALUE_2"] == "!gh auth git-credential"

    def test_a_failed_push_says_the_repository_was_created_empty(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        mocker.patch.object(semantic, "_sh", FakeShell(push_fails=True))

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "https://github.com/octo/hops-semantic-sales.git" in result.output
        assert "the remote end hung up" in result.output
        assert "has no branch or tag: delete it" in result.output
        git_api._clone.assert_not_called()
        sl.create_project.assert_not_called()

    def test_without_a_gh_login_the_accounts_token_creates_and_pushes(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.credential = ("octo", "ghp_saved")
        account.checks["ghp_saved"] = ("ok", "Octo", None)
        providers.find.return_value = SimpleNamespace(username="octo")
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)
        mocker.patch.dict("os.environ", {"GH_ENTERPRISE_TOKEN": "exported"})

        result = _run(
            "sales",
            "--from-fg",
            "orders",
            "--repo",
            "new",
            "--yes",
            "--account",
            "OCTO",
        )

        assert result.exit_code == 0, result.output
        assert "ghp_saved" not in result.output
        assert "token saved in your Hopsworks account (Octo)" in result.output
        assert shell.ran("gh", "repo", "create")[0][3] == (
            "github.com/Octo/hops-semantic-sales"
        )
        # The account's token is the provider already: nothing is registered.
        providers.register.assert_not_called()
        sl.create_project.assert_called_once()
        for prefix in (
            ("gh", "repo", "view"),
            ("gh", "repo", "create"),
            ("git", "push"),
        ):
            env = shell.env_of(*prefix)
            assert env["GH_HOST"] == "github.com"
            assert env["GH_TOKEN"] == "ghp_saved"
            # github.com reads GH_TOKEN alone: no other kind of host is sent the token.
            assert "GH_ENTERPRISE_TOKEN" not in env
            assert "GITHUB_TOKEN" not in env

    def test_an_enterprise_server_is_given_the_token_in_its_own_variable(self):
        env = semantic._gh_env("github.example.com", "ghp_saved")

        assert env["GH_HOST"] == "github.example.com"
        assert env["GH_ENTERPRISE_TOKEN"] == "ghp_saved"
        assert "GH_TOKEN" not in env
        assert semantic._gh_env("octo.ghe.com", "t")["GH_TOKEN"] == "t"

    def test_a_token_of_another_account_than_the_provider_is_saved_as_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # Saved as jim, and GitHub says the token is octo's: the dialog showed jim.
        account.credential = ("jim", "ghp_saved")
        account.checks["ghp_saved"] = ("ok", "octo", None)
        providers.find.return_value = SimpleNamespace(username="jim")
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "is octo's" in result.output
        assert "saved as jim" in result.output
        assert not shell.ran("gh", "repo")
        sl.create_project.assert_not_called()

    def test_a_token_of_another_account_than_the_one_shown_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.credential = ("octo", "ghp_saved")
        account.checks["ghp_saved"] = ("ok", "octo", None)
        providers.find.return_value = SimpleNamespace(username="octo")
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run(
            "sales", "--from-fg", "orders", "--repo", "new", "--yes", "--account", "jim"
        )

        assert result.exit_code == 1
        assert "is octo's, not jim's" in result.output
        assert not shell.ran("gh", "repo")
        sl.create_project.assert_not_called()

    def test_a_gh_login_of_another_account_than_the_one_shown_is_not_used(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # gh is logged in as octo; the dialog showed the account's provider, jim.
        account.credential = ("jim", "ghp_jim")
        account.checks["ghp_jim"] = ("ok", "jim", None)
        providers.find.return_value = SimpleNamespace(username="jim")
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run(
            "sales", "--from-fg", "orders", "--repo", "new", "--yes", "--account", "jim"
        )

        assert result.exit_code == 0, result.output
        assert "logged in as octo, not jim" in result.output
        assert shell.ran("gh", "repo", "create")[0][3] == (
            "github.com/jim/hops-semantic-sales"
        )
        assert shell.env_of("gh", "repo", "create")["GH_TOKEN"] == "ghp_jim"

    def test_a_gh_login_github_no_longer_accepts_gives_way_to_the_accounts_token(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.checks["gho_secret"] = ("rejected", None, None)
        account.credential = ("jim", "ghp_jim")
        account.checks["ghp_jim"] = ("ok", "jim", None)
        providers.find.return_value = SimpleNamespace(username="jim")
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        assert "no longer accepts the GitHub CLI's login" in result.output
        assert shell.env_of("gh", "repo", "create")["GH_TOKEN"] == "ghp_jim"

    def test_an_unreachable_host_is_not_taken_for_an_expired_login(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.checks["gho_secret"] = ("unreachable", None, None)
        account.credential = ("jim", "ghp_jim")
        account.checks["ghp_jim"] = ("ok", "jim", None)
        providers.find.return_value = SimpleNamespace(username="jim")
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "could not be reached" in result.output
        providers.find.assert_not_called()
        assert not shell.ran("gh", "repo")

    @pytest.mark.parametrize(
        ("scopes", "why"),
        [
            ({"repo", "delete_repo"}, "can delete repositories"),
            (None, "does not list what the token may do"),
        ],
        ids=["delete_repo", "unverifiable"],
    )
    def test_a_gh_login_that_may_not_be_saved_account_wide_is_not_registered(
        self,
        sl,
        datasets,
        feature_groups,
        git_api,
        providers,
        account,
        mocker,
        scopes,
        why,
    ):
        account.checks["gho_secret"] = ("ok", "octo", scopes)
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert why in result.output
        assert "hops git provider login" in result.output
        providers.register.assert_not_called()
        assert not shell.ran("gh", "repo", "create")
        sl.create_project.assert_not_called()

    def test_a_provider_registered_meanwhile_is_kept(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        providers.register.side_effect = None
        providers.register.return_value = False
        # None while init looks, then the provider another request saved, for the same account.
        octo = SimpleNamespace(username="Octo")
        providers.find.side_effect = [None, None, octo, octo]
        mocker.patch.object(semantic, "_sh", FakeShell())

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        assert "registered meanwhile" in result.output
        providers.replace.assert_not_called()

    def test_another_accounts_provider_registered_meanwhile_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        # Hopsworks would clone octo's private repository as mona.
        providers.register.return_value = False
        providers.find.side_effect = [None, None, SimpleNamespace(username="mona")]
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert (
            "registered in your Hopsworks account meanwhile, as mona" in result.output
        )
        assert not shell.ran("gh", "repo", "create")
        sl.create_project.assert_not_called()

    def test_a_gh_login_of_another_account_than_the_provider_is_not_used(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # gh is octo, the account's provider is jim: Hopsworks clones as jim, so jim creates.
        providers.find.return_value = SimpleNamespace(username="jim")
        account.credential = ("jim", "ghp_jim")
        account.checks["ghp_jim"] = ("ok", "jim", None)
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        assert "clones with your account's GitHub provider, jim" in result.output
        assert shell.ran("gh", "repo", "create")[0][3] == (
            "github.com/jim/hops-semantic-sales"
        )
        assert shell.env_of("gh", "repo", "create")["GH_TOKEN"] == "ghp_jim"
        providers.register.assert_not_called()

    def test_a_token_the_terminal_has_not_followed_yet_is_waited_for(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # Account settings went from alice to bob; the terminal still holds alice's valid token.
        account.credential = ("alice", "ghp_alice")
        account.checks.update(
            ghp_alice=("ok", "alice", None), ghp_bob=("ok", "bob", None)
        )
        providers.find.return_value = SimpleNamespace(username="bob")
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        def follow(seconds):
            account.credential = ("bob", "ghp_bob")

        sleep = account.sleep
        sleep.side_effect = follow

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        sleep.assert_called_once()
        assert shell.ran("gh", "repo", "create")[0][3] == (
            "github.com/bob/hops-semantic-sales"
        )
        assert shell.env_of("gh", "repo", "create")["GH_TOKEN"] == "ghp_bob"

    def test_a_replaced_provider_the_terminal_never_follows_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.credential = ("alice", "ghp_alice")
        account.checks["ghp_alice"] = ("ok", "alice", None)
        providers.find.return_value = SimpleNamespace(username="bob")
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)
        mocker.patch.object(semantic.time, "sleep")
        mocker.patch.object(semantic.time, "monotonic", side_effect=[0, 1, 10_000])

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "username bob" in result.output
        assert "no repository is created" in result.output
        assert not shell.ran("gh", "repo")
        sl.create_project.assert_not_called()

    def test_a_token_replaced_under_the_same_user_name_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # The provider is still saved as alice, with bob's token now; the terminal holds one GitHub says is bob's.
        account.credential = ("alice", "ghp_new")
        account.checks["ghp_new"] = ("ok", "bob", None)
        providers.find.return_value = SimpleNamespace(username="alice")
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "is bob's" in result.output
        assert not shell.ran("gh", "repo")

    def test_a_removed_provider_leaves_the_mounted_token_unused_and_unregistered(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.credential = ("alice", "ghp_alice")
        account.checks["ghp_alice"] = ("ok", "alice", None)
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "has no GitHub token for github.com" in result.output
        assert shell.calls == [["gh", "auth", "token", "--hostname", "github.com"]]
        providers.register.assert_not_called()
        sl.create_project.assert_not_called()

    def test_outside_a_terminal_the_stored_token_is_used(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.mounted = False
        account.stored = ("octo", "ghp_stored")
        account.checks["ghp_stored"] = ("ok", "octo", None)
        providers.find.return_value = SimpleNamespace(username="octo")
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        assert shell.env_of("gh", "repo", "create")["GH_TOKEN"] == "ghp_stored"

    def test_a_gh_login_is_used_before_the_accounts_token(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # Both are octo's: the provider's token is not the one init acts with.
        account.credential = ("octo", "ghp_saved")
        providers.find.return_value = SimpleNamespace(username="octo")
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        assert {(env or {}).get("GH_TOKEN") for env in shell.envs} <= {
            None,
            "gho_secret",
        }
        assert shell.env_of("gh", "repo", "create")["GH_TOKEN"] == "gho_secret"

    def test_an_accounts_token_github_does_not_accept_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.credential = ("jim", "ghp_saved")
        providers.find.return_value = SimpleNamespace(username="jim")
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "did not accept the GitHub token saved in your Hopsworks account" in (
            result.output
        )
        assert "ghp_saved" not in result.output
        assert not shell.ran("gh", "repo")
        sl.create_project.assert_not_called()

    def test_the_provider_removed_while_the_question_stood_open_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # There when the login was chosen and when the name was free; gone by the time the user answered.
        account.credential = ("jim", "ghp_saved")
        account.checks["ghp_saved"] = ("ok", "jim", None)
        jim = SimpleNamespace(username="jim")
        providers.find.side_effect = [jim, jim, None]
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", input="y\n")

        assert result.exit_code == 1
        assert "was removed from your Hopsworks account meanwhile" in result.output
        assert not shell.ran("gh", "repo", "create")
        sl.create_project.assert_not_called()

    def test_the_provider_replaced_while_the_question_stood_open_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        # The GitHub CLI's login, octo's, with octo's provider until the user answered.
        octo = SimpleNamespace(username="octo")
        providers.find.side_effect = [octo, octo, SimpleNamespace(username="mona")]
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", input="y\n")

        assert result.exit_code == 1
        assert "as mona" in result.output
        assert not shell.ran("gh", "repo", "create")

    def test_the_accounts_token_replaced_while_the_question_stood_open_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # Same user name throughout; by the answer the account's token is another one.
        account.credential = ("jim", "ghp_first")
        account.checks["ghp_first"] = ("ok", "jim", None)
        first = SimpleNamespace(username="jim", _token="ghp_first")
        providers.find.side_effect = [
            first,
            first,
            SimpleNamespace(username="jim", _token="ghp_second"),
        ]
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", input="y\n")

        assert result.exit_code == 1
        assert "was replaced meanwhile" in result.output
        assert "ghp_" not in result.output
        assert not shell.ran("gh", "repo", "create")

    @pytest.mark.parametrize(
        ("check", "says"),
        [
            (("rejected", None, None), "does not accept the GitHub token saved"),
            (("unreachable", None, None), "could not be reached"),
            (("ok", "mona", None), "as mona"),
        ],
    )
    def test_a_cli_login_does_not_create_what_the_accounts_token_cannot_clone(
        self,
        sl,
        datasets,
        feature_groups,
        git_api,
        providers,
        account,
        mocker,
        check,
        says,
    ):
        # The GitHub CLI's login is octo's and valid; the account's provider is saved as octo, with a token of its own.
        account.checks["ghp_saved"] = check
        providers.find.return_value = SimpleNamespace(
            username="octo", _token="ghp_saved"
        )
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert says in result.output
        assert "ghp_saved" not in result.output
        assert not shell.ran("gh", "repo", "create")
        sl.create_project.assert_not_called()

    def test_a_cli_login_creates_nothing_the_accounts_token_may_not_clone(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # The owner's token, and GitHub accepts it: for public repositories only.
        account.checks["ghp_saved"] = ("ok", "octo", {"public_repo", "read:org"})
        providers.find.return_value = SimpleNamespace(
            username="octo", _token="ghp_saved"
        )
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "cannot read private repositories" in result.output
        assert "public_repo, read:org" in result.output
        assert "ghp_saved" not in result.output
        assert not shell.ran("gh", "repo", "create")
        sl.create_project.assert_not_called()

    @pytest.mark.parametrize("scopes", [{"repo"}, None])
    def test_a_cli_login_creates_with_an_accounts_token_that_may_or_does_not_say(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker, scopes
    ):
        account.checks["ghp_saved"] = ("ok", "octo", scopes)
        providers.find.return_value = SimpleNamespace(
            username="octo", _token="ghp_saved"
        )
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        assert shell.ran("gh", "repo", "create")

    def test_the_accounts_user_name_in_another_case_is_the_same_account(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # Saved as Octo in Account settings, octo in the credential file: one token, one account.
        account.credential = ("octo", "ghp_same")
        account.checks["ghp_same"] = ("ok", "octo", None)
        providers.find.return_value = SimpleNamespace(
            username="Octo", _token="ghp_same"
        )
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        assert shell.ran("gh", "repo", "create")

    def test_a_cli_login_creates_when_the_accounts_token_is_the_owners(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.checks["ghp_saved"] = ("ok", "Octo", None)
        providers.find.return_value = SimpleNamespace(
            username="octo", _token="ghp_saved"
        )
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        assert shell.ran("gh", "repo", "create")
        providers.register.assert_not_called()

    def test_a_token_replaced_by_another_of_the_same_account_is_waited_for(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # GitHub accepts both, as jim: only the account's token says which one the terminal should hold.
        account.credential = ("jim", "ghp_read_only")
        account.checks["ghp_read_only"] = ("ok", "jim", None)
        account.checks["ghp_new"] = ("ok", "jim", None)
        providers.find.return_value = SimpleNamespace(username="jim", _token="ghp_new")
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        def follow(seconds):
            account.credential = ("jim", "ghp_new")

        account.sleep.side_effect = follow

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        account.sleep.assert_called_once()
        assert shell.env_of("gh", "repo", "create")["GH_TOKEN"] == "ghp_new"
        assert "ghp_new" not in result.output

    def test_a_token_replaced_again_during_the_wait_is_the_one_waited_for(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.credential = ("jim", "ghp_first")
        for token in ("ghp_first", "ghp_second", "ghp_third"):
            account.checks[token] = ("ok", "jim", None)
        providers.find.return_value = SimpleNamespace(
            username="jim", _token="ghp_second"
        )
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        def follow(seconds):
            # Replaced once more while init waits: the terminal receives the latest.
            providers.find.return_value = SimpleNamespace(
                username="jim", _token="ghp_third"
            )
            account.credential = ("jim", "ghp_third")

        account.sleep.side_effect = follow

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        account.sleep.assert_called_once()
        assert shell.env_of("gh", "repo", "create")["GH_TOKEN"] == "ghp_third"
        assert "ghp_" not in result.output

    def test_a_public_only_cli_login_gives_way_to_the_accounts_token(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.checks["gho_secret"] = ("ok", "octo", {"public_repo"})
        account.credential = ("octo", "ghp_saved")
        account.checks["ghp_saved"] = ("ok", "octo", {"repo"})
        providers.find.return_value = SimpleNamespace(
            username="octo", _token="ghp_saved"
        )
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        assert "cannot create private repositories" in result.output
        assert shell.env_of("gh", "repo", "create")["GH_TOKEN"] == "ghp_saved"
        providers.register.assert_not_called()

    def test_a_public_only_cli_login_is_not_registered_in_the_account(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.checks["gho_secret"] = ("ok", "octo", {"public_repo"})
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "cannot create private repositories (it has public_repo, not repo)" in (
            result.output
        )
        providers.register.assert_not_called()
        assert not shell.ran("gh", "repo", "create")

    def test_an_account_that_returns_to_the_token_held_here_is_not_waited_out(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # The terminal holds the first token, the account the second: then the first is saved again.
        account.credential = ("jim", "ghp_first")
        account.checks["ghp_first"] = ("ok", "jim", None)
        providers.find.return_value = SimpleNamespace(
            username="jim", _token="ghp_second"
        )
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        def restore(seconds):
            providers.find.return_value = SimpleNamespace(
                username="jim", _token="ghp_first"
            )

        account.sleep.side_effect = restore

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        account.sleep.assert_called_once()
        assert shell.env_of("gh", "repo", "create")["GH_TOKEN"] == "ghp_first"

    def test_a_public_only_account_token_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # The GitHub CLI is logged out; the account's token is the owner's, for public repositories only.
        account.credential = ("jim", "ghp_public")
        account.checks["ghp_public"] = ("ok", "jim", {"public_repo"})
        providers.find.return_value = SimpleNamespace(
            username="jim", _token="ghp_public"
        )
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "cannot create private repositories (it has public_repo, not repo)" in (
            result.output
        )
        assert "hops git provider set --force" in result.output
        assert "ghp_" not in result.output
        assert not shell.ran("gh", "repo", "create")

    def test_a_replaced_token_the_terminal_never_follows_is_not_used(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.credential = ("jim", "ghp_read_only")
        account.checks["ghp_read_only"] = ("ok", "jim", None)
        providers.find.return_value = SimpleNamespace(username="jim", _token="ghp_new")
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "does not hold the GitHub token your Hopsworks account has now" in (
            result.output
        )
        assert "ghp_" not in result.output
        assert not shell.ran("gh", "repo")

    def test_a_token_rotated_under_the_same_user_name_is_waited_for(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # The terminal still holds the revoked token; the replacement is saved under the same user name.
        account.credential = ("jim", "ghp_revoked")
        account.checks["ghp_new"] = ("ok", "jim", None)
        providers.find.return_value = SimpleNamespace(username="jim")
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        def follow(seconds):
            account.credential = ("jim", "ghp_new")

        account.sleep.side_effect = follow

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        account.sleep.assert_called_once()
        assert shell.env_of("gh", "repo", "create")["GH_TOKEN"] == "ghp_new"

    def test_a_rejected_token_is_not_waited_for_outside_a_terminal(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # ~/.git-credentials is written by nobody but the user: nothing will replace it.
        account.mounted = False
        account.stored = ("jim", "ghp_revoked")
        providers.find.return_value = SimpleNamespace(username="jim")
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "did not accept the GitHub token" in result.output
        account.sleep.assert_not_called()

    def test_the_accounts_provider_removed_while_a_name_was_looked_for_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        # Init acts with the account's token, whose provider is gone by the time the name is free.
        account.credential = ("jim", "ghp_saved")
        account.checks["ghp_saved"] = ("ok", "jim", None)
        providers.find.side_effect = [SimpleNamespace(username="jim"), None]
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run(
            "sales", "--from-fg", "orders", "--repo", "new", "--yes", "--no-save-login"
        )

        assert result.exit_code == 1
        assert "was removed from your Hopsworks account meanwhile" in result.output
        assert not shell.ran("gh", "repo", "create")
        providers.register.assert_not_called()
        sl.create_project.assert_not_called()

    def test_the_accounts_provider_replaced_while_a_name_was_looked_for_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, account, mocker
    ):
        account.credential = ("jim", "ghp_saved")
        account.checks["ghp_saved"] = ("ok", "jim", None)
        providers.find.side_effect = [
            SimpleNamespace(username="jim"),
            SimpleNamespace(username="mona"),
        ]
        shell = FakeShell(logged_in=False)
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "as mona" in result.output
        assert not shell.ran("gh", "repo", "create")

    def test_a_push_git_would_rewrite_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        # A pushInsteadOf rule turns the HTTPS remote into SSH.
        shell = FakeShell(push_url="git@github.com:octo/hops-semantic-sales.git")
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "git@github.com:octo/hops-semantic-sales.git" in result.output
        assert not shell.ran("gh", "repo", "create")
        assert not shell.ran("git", "push")

    def test_a_header_of_gits_own_creates_nothing(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        semantic.github_host.sends_authorization.return_value = True
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "http.extraHeader" in result.output
        assert not shell.ran("gh", "repo", "create")

    def test_a_failed_push_whose_commit_arrived_carries_on(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        mocker.patch.object(semantic, "_sh", FakeShell(push_fails=True, arrived=True))

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        assert "has the scaffold: carrying on" in result.output
        git_api._clone.assert_called_once()
        sl.create_project.assert_called_once()

    def test_a_failed_push_that_cannot_be_checked_does_not_say_to_delete(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        mocker.patch.object(semantic, "_sh", FakeShell(push_fails=True, arrived=None))

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "could not be checked" in result.output
        assert "delete it on GitHub" not in result.output
        assert "--repo https://github.com/octo/hops-semantic-sales.git" in result.output

    @pytest.mark.parametrize("holds", ["branch", "main"])
    def test_a_failed_push_to_a_repository_that_is_not_empty_does_not_say_to_delete(
        self, sl, datasets, feature_groups, git_api, providers, mocker, holds
    ):
        mocker.patch.object(semantic, "_sh", FakeShell(push_fails=True, arrived=holds))

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "is not empty" in result.output
        assert "look at it before deleting it" in result.output
        assert "delete it on GitHub" not in result.output
        git_api._clone.assert_not_called()

    def test_a_failed_push_is_not_judged_by_the_refs_of_another_repository(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        # The push went to the repository; git reads refs from a mirror, which has none.
        shell = FakeShell(
            push_fails=True,
            arrived=False,
            fetch_url="https://mirror.example.com/octo/hops-semantic-sales.git",
        )
        mocker.patch.object(semantic, "_sh", shell)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert "could not be checked" in result.output
        assert "delete it on GitHub" not in result.output
        # The mirror is not even asked.
        assert shell.ran("git", "ls-remote") == [
            ["git", "ls-remote", "--get-url", "origin"]
        ]

    def test_gits_own_header_is_looked_for_where_the_push_runs(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        shell = FakeShell()
        mocker.patch.object(semantic, "_sh", shell)
        pushed_from = []
        original = shell.__call__

        def recording(args, cwd=None, timeout=120, env=None):
            if args[:2] == ["git", "push"]:
                pushed_from.append(cwd)
            return original(args, cwd=cwd, timeout=timeout, env=env)

        mocker.patch.object(semantic, "_sh", recording)

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 0, result.output
        (call,) = semantic.github_host.sends_authorization.call_args_list
        assert call.kwargs["cwd"] == pushed_from[0]
        assert call.kwargs["env"] == shell.env_of("git", "push")

    def test_a_failed_clone_says_how_to_register_the_repository(
        self, sl, datasets, feature_groups, git_api, providers, mocker
    ):
        mocker.patch.object(semantic, "_sh", FakeShell())
        git_api._clone.side_effect = GitException("clone timed out")

        result = _run("sales", "--from-fg", "orders", "--repo", "new", "--yes")

        assert result.exit_code == 1
        assert (
            "hops semantic init sales --repo https://github.com/octo/hops-semantic-sales.git"
            in result.output
        )
        sl.create_project.assert_not_called()


class TestShell:
    def test_a_missing_program_exits_127(self):
        result = semantic._sh(["hops-no-such-program-xyz"])

        assert result.returncode == 127
        assert "not found" in result.stderr

    @pytest.mark.skipif(sys.platform == "win32", reason="POSIX file modes")
    def test_a_program_that_is_not_executable_exits_126(self, tmp_path, monkeypatch):
        (tmp_path / "gh").write_text("#!/bin/sh\n")
        (tmp_path / "gh").chmod(0o644)
        monkeypatch.setenv("PATH", str(tmp_path))

        result = semantic._sh(["gh", "auth", "status"])

        assert result.returncode == 126
        assert result.stderr == "gh: permission denied"

    def test_a_timeout_exits_124(self, mocker):
        mocker.patch("subprocess.run", side_effect=subprocess.TimeoutExpired(["gh"], 1))

        result = semantic._sh(["gh", "repo", "create"], timeout=1)

        assert result.returncode == 124
        assert "timed out" in result.stderr
