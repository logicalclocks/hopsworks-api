"""What ``hops factory system delete`` does with each kind of asset, and with the system's repository and code."""

from __future__ import annotations

import subprocess
from unittest import mock

import click
import hopsworks  # noqa: F401 - loads hsml in the order its modules need
import pytest
import requests
from hopsworks.cli import teardown
from hopsworks.cli.commands import git as git_cmd
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.core import rest
from hsfs import feature_store

from tests.cli.helpers import completed, rest_error, set_outcome


NOT_FOUND = rest_error(404, {"errorMsg": "failed"})
BROKEN = rest_error(500, {"errorMsg": "failed"})


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (NOT_FOUND, True),
        (RuntimeError("Feature view Not Found"), True),
        (BROKEN, False),
    ],
)
def test_what_counts_as_already_gone(exc, expected):
    assert teardown._missing(exc) is expected


# region inventory


@pytest.mark.parametrize("kind", ["bronze", "gold"])
def test_a_table_version_another_layer_cannot_state_stops_the_delete(kind):
    """A hand-edited peer must not be read as owning nothing, and must not end in a traceback."""
    table = {"name": "orders", "version": None}
    if kind == "gold":
        doc = {"layer": {"kind": "gold"}, "marts": [{"slug": "m", "tables": [table]}]}
    else:
        doc = {"layer": {"kind": "bronze"}, "outputs": {"tables": [table]}}
    with pytest.raises(click.ClickException) as refused:
        teardown.claims({"orders-bronze": doc})
    assert refused.value.message == (
        "Cannot verify the assets of orders-bronze: "
        "Table orders records version None, which is not a whole number of at least 1."
    )


def test_the_inventory_names_each_asset_once_and_reads_models_named_with_a_version():
    doc = {
        "training": {
            "model": "churn_model v2",
            "pipeline": {"job": "train"},
            "evaluation": {"model": "the best one"},
        },
        "inference": {"batch": {"job": "train"}},
    }
    assert [str(a) for a in teardown.inventory(doc, "churn")] == [
        "job train",
        "jobs churn-* (any not named above)",
        "model churn_model v2",
        "environments churn-*-env (any not named above)",
        "directory Resources/churn",
    ]


def test_a_layer_references_only_sources_given_as_mappings():
    doc = {
        "layer": {"kind": "silver"},
        "sources": ["raw_orders v1", {"name": "orders", "version": 2}],
    }
    assert teardown.Asset("feature group", "orders", 2) in teardown._references(doc)


@pytest.mark.parametrize(
    "peer",
    [
        {"ingestion": {"sources": [{"name": "crm", "reused": True}]}},
        {"data": {"connector": {"name": "crm", "created": False}}},
        {"requirements": {"data_sources": [{"name": "leads", "connector": "crm"}]}},
        {"features": {"pipelines": [{"reads": [{"data_source": "crm"}]}]}},
    ],
    ids=["reused-ingestion-source", "connector", "chosen-connector", "pipeline-input"],
)
def test_a_data_source_another_system_reads_is_kept(peer):
    doc = {"ingestion": {"sources": [{"name": "crm", "reused": False}]}}
    planned, kept = teardown.plan(doc, "sales", {"reporting": peer})
    assert "data source crm" not in [str(a) for a in planned]
    assert "kept data source crm: reporting names it too" in kept


def test_a_system_whose_system_yaml_cannot_be_read_keeps_what_it_may_use():
    doc = {
        "app": {"name": "sales-app"},
        "data": {"feature_group": "sales_orders", "version": 1},
        "ingestion": {"sources": [{"name": "crm", "reused": False}]},
    }
    planned, kept = teardown.plan(doc, "sales", {"reporting": None, "billing": {}})
    assert [str(a) for a in planned] == [
        "app sales-app",
        "jobs sales-* (any not named above)",
        "environments sales-*-env (any not named above)",
        "directory Resources/sales",
    ]
    assert kept == [
        f"kept {asset}: cannot read the system.yaml of reporting, which may use it"
        for asset in [
            "feature group sales_orders v1",
            "feature group sales_orders (every other version sales made)",
            "data source crm",
        ]
    ]


def _pipeline(reads, writes):
    return {"features": {"pipelines": [{"reads": reads, "writes": writes}]}}


def test_pipeline_teardown_deletes_only_written_versions_and_export_paths(project):
    doc = _pipeline(
        [
            {"feature_group": "orders_daily", "version": 1},
            {"path": "Resources/landing/orders"},
        ],
        [
            {"feature_group": "orders_daily", "version": 2},
            {"path": "Resources/exports/orders_daily"},
        ],
    )
    plan, kept = teardown.plan(doc, "orders", {})
    assert not kept
    deleter = teardown.Deleter(project)
    for asset in plan:
        if asset.kind in {"feature group", "directory"}:
            deleter.delete(asset)
    fs = project.get_feature_store.return_value
    fs.get_feature_group.assert_called_once_with("orders_daily", 2)
    fs.get_feature_group.return_value.delete.assert_called_once()
    fs.get_feature_groups.assert_not_called()
    paths = [
        call.args[0]
        for call in project.get_dataset_api.return_value.remove.call_args_list
    ]
    assert set(paths) == {"Resources/orders", "Resources/exports/orders_daily"}


@pytest.mark.parametrize(
    "peer_path",
    [
        "Resources/exports",
        "Resources/exports/orders_daily",
        "Resources/exports/orders_daily/part",
    ],
)
def test_a_shared_export_path_survives_teardown(peer_path):
    export = "Resources/exports/orders_daily"
    doc = _pipeline([], [{"path": export}])
    for peers in (
        {"consumer": _pipeline([{"path": peer_path}], [])},
        {"unreadable": None},
    ):
        plan, kept = teardown.plan(doc, "orders", peers)
        assert all(asset.name != export for asset in plan)
        assert any(export in reason for reason in kept)


def test_partial_cleanup_refuses_a_pipeline_input_even_if_its_name_matches_the_system():
    from hopsworks.cli.commands import mlsystem

    doc = _pipeline(
        [{"feature_group": "orders_daily", "version": 1}],
        [{"feature_group": "orders_daily", "version": 2}],
    )
    check = mlsystem._owned_check(doc, "orders", {})
    with pytest.raises(click.ClickException, match="not recorded"):
        check("feature group", "orders_daily", version=1)
    check("feature group", "orders_daily", version=2)


def test_an_export_cannot_remove_a_pipeline_input_or_its_parent():
    doc = _pipeline(
        [{"path": "Resources/exports/results/raw"}],
        [{"path": "Resources/exports/results"}],
    )
    plan, kept = teardown.plan(doc, "orders", {})
    assert "Resources/exports/results" not in [asset.name for asset in plan]
    assert "kept directory Resources/exports/results: overlaps a pipeline input" in kept


def test_a_versionless_pipeline_output_or_unsafe_path_is_not_an_owned_asset():
    doc = _pipeline(
        [{"feature_group": "orders_daily", "version": 1}],
        [
            {"feature_group": "orders_daily"},
            {"path": "Resources/../Logs"},
            {"path": "Resources"},
        ],
    )
    plan, _ = teardown.plan(doc, "orders", {})
    assert [a.name for a in plan] == ["orders-*", "orders-*-env", "Resources/orders"]


RAG_OUTPUTS = [
    {"kind": "job", "name": "rag-papers-register-embedder"},
    {"kind": "model", "name": "rag_papers_embedder", "version": 1},
    {"kind": "feature_group", "name": "rag_papers_chunks", "version": 1},
    {"kind": "deployment", "name": "ragpapers"},
    {"kind": "app", "name": "rag-papers-app"},
    {"kind": "environment", "name": "rag-papers-jobs-env"},
    {"kind": "environment", "name": "python-agent-pipeline"},
    {"kind": "dashboard", "name": "Answers by week", "id": 7},
    {"kind": "notebook", "name": "scratch"},
    {"kind": "model"},
]


def _kinds(assets):
    return [(a.kind, a.name, a.version, a.id) for a in assets]


def test_the_inventory_reads_what_a_build_recorded_as_outputs():
    """A factory's build records what it created as a list of entries, each with its kind."""
    found = teardown.inventory({"outputs": RAG_OUTPUTS}, "rag-papers")

    assert _kinds(found) == [
        ("app", "rag-papers-app", None, None),
        ("dashboard", "Answers by week", None, 7),
        ("deployment", "ragpapers", None, None),
        ("job", "rag-papers-register-embedder", None, None),
        ("job", "rag-papers-*", None, None),
        ("model", "rag_papers_embedder", 1, None),
        ("feature group", "rag_papers_chunks", 1, None),
        # A shared base environment keeps its own name, so only the system's clone goes.
        ("environment", "rag-papers-jobs-env", None, None),
        ("environment", "rag-papers-*-env", None, None),
        ("directory", "Resources/rag-papers", None, None),
    ]


def test_the_inventory_reads_outputs_recorded_by_kind():
    """The other shape builds write: each kind with its entries, a name or a mapping."""
    doc = {
        "outputs": {
            "jobs": [{"name": "tpch-pipeline"}, "tpch-dashboard"],
            "feature_groups": [{"name": "tpch_share", "version": 1}],
            "dashboards": [{"name": "TPC-H Q8", "id": 1}, {"name": "No id"}],
        }
    }

    assert _kinds(teardown.inventory(doc, "tpch")) == [
        ("dashboard", "TPC-H Q8", None, 1),
        ("job", "tpch-pipeline", None, None),
        ("job", "tpch-dashboard", None, None),
        ("job", "tpch-*", None, None),
        ("feature group", "tpch_share", 1, None),
        ("environment", "tpch-*-env", None, None),
        ("directory", "Resources/tpch", None, None),
    ]


def test_a_dashboard_keeps_the_tables_it_reads_and_deletes_what_it_made():
    """The Dashboard factory's system.yaml: reads under data.reads, its app, Superset dashboard and blueprint data under outputs."""
    doc = {
        "requirements": {"system_type": "dashboard"},
        "data": {
            "reads": [{"feature_group": "orders", "version": 1}],
            "queries": ["orders"],
            "metrics": ["net_revenue"],
        },
        "dashboard": {"kind": "superset", "dashboards": [{"name": "Sales", "id": 7}]},
        "app": {"name": "sales-overview"},
        "outputs": {
            "apps": [{"name": "sales-overview", "id": 31}],
            "dashboards": [{"name": "Sales", "id": 7}],
            "feature_groups": [
                {"name": "sales_overview_order_lines", "version": 1, "id": 41}
            ],
            "jobs": [{"name": "sales-overview-generate", "id": "51"}],
        },
    }

    # Exactly what outputs records, in deletion order: nothing by name alone, since a
    # `sales-overview-...` job or Resources/sales-overview may be someone else's.
    assert _kinds(teardown.inventory(doc, "sales-overview")) == [
        ("app", "sales-overview", None, 31),
        ("dashboard", "Sales", None, 7),
        ("job", "sales-overview-generate", None, 51),
        ("feature group", "sales_overview_order_lines", 1, 41),
    ]


@pytest.mark.parametrize(
    "marker",
    [
        {"requirements": {"system_type": "dashboard"}},
        {"factory": {"name": "analytics-dashboard"}},
    ],
)
def test_a_dashboard_deletes_no_app_its_outputs_do_not_record(marker):
    """A partial build named its app in the structural block only: an app of that name may be one the dashboard never created."""
    doc = {**marker, "app": {"name": "sales"}, "outputs": {}}

    planned, kept = teardown.plan(doc, "sales", {})

    assert (planned, kept) == ([], [])


def test_a_dashboard_owns_nothing_named_outside_its_outputs():
    doc = {
        "requirements": {"system_type": "dashboard"},
        "app": {"name": "sales", "environment": "sales-app-env"},
        "data": {
            "sources": [{"feature_group": "orders", "version": 2}],
            "job": "sales-refresh",
        },
        "inference": {"deployment": "sales"},
        "features": {
            "pipelines": {
                "writes": [
                    {"feature_group": "sales_fg", "version": 1},
                    {"path": "Resources/sales/out"},
                ]
            }
        },
        "training": {"model": {"name": "sales_model", "version": 1}},
        "outputs": {"apps": [{"name": "sales"}]},
    }

    assert _kinds(teardown.inventory(doc, "sales")) == [("app", "sales", None, None)]


def test_another_systems_structural_app_is_still_its_own():
    found = _kinds(
        teardown.inventory({"app": {"name": "sales"}, "outputs": {}}, "sales")
    )

    assert ("app", "sales", None, None) in found
    assert ("job", "sales-*", None, None) in found


def test_a_dashboard_never_deletes_a_job_it_did_not_record():
    doc = {
        "requirements": {"system_type": "dashboard"},
        "dashboard": {"kind": "superset", "dashboards": [{"name": "Sales", "id": 7}]},
        "outputs": {"dashboards": [{"name": "Sales", "id": 7}]},
    }

    planned, _ = teardown.plan(doc, "sales", {})

    assert not [a for a in planned if a.kind in ("job", "environment", "directory")]


def test_an_output_whose_name_does_not_carry_the_slug_goes_only_if_the_system_made_it():
    planned, kept = teardown.plan(
        {"outputs": [{"kind": "model", "name": "embedder"}]}, "rag-papers", {}
    )

    assert kept == []
    assert [str(a) for a in planned if a.kind == "model"] == [
        "model embedder (if rag-papers made it)"
    ]


def test_an_output_another_system_records_too_is_kept():
    other = {
        "outputs": [
            {"kind": "feature_group", "name": "rag_papers_chunks", "version": 1}
        ]
    }

    planned, kept = teardown.plan(
        {"outputs": RAG_OUTPUTS}, "rag-papers", {"search": other}
    )

    assert "kept feature group rag_papers_chunks v1: search names it too" in kept
    assert not [a for a in planned if a.kind == "feature group"]


def test_a_semantic_project_a_dashboard_reads_is_kept():
    ontology = {
        "requirements": {"system_type": "ontology"},
        "semantic_project": {"name": "shop", "id": 4, "root": "shop/semantic"},
    }
    dashboard = {"data": {"reads": [{"semantic_project": "shop"}]}}

    planned, kept = teardown.plan(ontology, "shop", {"shop-board": dashboard})

    assert any(k.startswith("kept semantic project shop") for k in kept), kept
    assert not [a for a in planned if a.kind == "semantic project"]


def test_a_layers_outputs_are_not_read_as_a_builds():
    """An analytics layer records tables and jobs under `outputs` in its own form, which its own delete reads."""
    doc = {"layer": {"kind": "bronze"}, "outputs": {"jobs": [{"name": "other-job"}]}}

    assert "other-job" not in [a.name for a in teardown.inventory(doc, "orders")]


# endregion

# region deleter


@pytest.fixture
def project():
    project = mock.Mock(name="Project")
    project.get_feature_store.return_value = mock.Mock(spec=feature_store.FeatureStore)
    return project


def _fs(project):
    return project.get_feature_store.return_value


def _item(description=""):
    item = mock.Mock()
    item.description = description
    return item


def test_a_deployment_is_deleted_by_force(project):
    deployment = _item()
    project.get_model_serving.return_value.get_deployment.return_value = deployment
    assert teardown.Deleter(project).delete(teardown.Asset("deployment", "d")) == (
        "deleted"
    )
    deployment.delete.assert_called_once_with(force=True)


FACTORY = teardown.Asset("factory", "churn-models")


def test_the_inventory_names_the_factory_a_build_published():
    doc = {"outputs": {"factories": [{"name": "churn-models", "version": 1}]}}

    assert FACTORY in teardown.inventory(doc, "churn-models")


@pytest.mark.parametrize(
    ("found", "owned_by", "outcome", "deleted"),
    [
        ({"systems": 0}, None, "deleted", True),
        (
            {"systems": 2},
            None,
            "kept factory churn-models: 2 systems built with it are left",
            False,
        ),
        ({"builtin": True}, None, "kept factory churn-models: it is built in", False),
        (
            {"systems": 0, "description": "Made by churn-kit."},
            "churn-kit",
            "deleted",
            True,
        ),
        (
            {"systems": 0, "description": "Another team's."},
            "churn-kit",
            "kept factory churn-models (if churn-kit made it): not created by churn-kit",
            False,
        ),
    ],
)
def test_a_published_factory_goes_once_no_system_is_built_with_it(
    project, monkeypatch, found, owned_by, outcome, deleted
):
    from hopsworks_common.core import factory_api

    gone = []
    monkeypatch.setattr(factory_api, "_get", lambda name: {"name": name, **found})
    monkeypatch.setattr(factory_api, "_delete", gone.append)

    asset = teardown.Asset("factory", "churn-models", owned_by=owned_by)
    assert teardown.Deleter(project).delete(asset) == outcome
    assert gone == (["churn-models"] if deleted else [])


def test_a_published_factory_already_gone_is_gone(project, monkeypatch):
    from hopsworks_common.core import factory_api

    def missing(name):
        raise NOT_FOUND

    monkeypatch.setattr(factory_api, "_get", missing)
    assert teardown.Deleter(project).delete(FACTORY) == "gone"


DASHBOARD = teardown.Asset("dashboard", "Sales", id=7)


# What a dashboard program names the datasets it creates for the dashboard titled Sales.
MADE_FOR_SALES = teardown._dashboard_datasets("Sales")


def _superset(project, title="Sales", charts=(), datasets=None):
    """A Superset with the dashboard 7 titled `title`; `charts` maps a chart id to the dashboard ids it is on, `datasets` a dataset id to its name and the charts left on it."""
    api = project.get_superset_api.return_value
    api.get_dashboard.return_value = {"result": {"id": 7, "dashboard_title": title}}
    charts, datasets = dict(charts), datasets or {}
    api.get_chart.side_effect = lambda chart_id: {
        "result": {"dashboards": [{"id": d} for d in charts[chart_id]]}
    }

    def request(method, path):
        if path == "/api/v1/dashboard/7/charts":
            return {"result": [{"id": chart_id} for chart_id in charts]}
        if path.startswith("/api/v1/dataset/?q="):
            listed = [{"id": i, "table_name": n} for i, (n, _) in datasets.items()]
            page = int(path.split("page:")[1].split(",")[0])
            return {"result": listed[page * 100 : (page + 1) * 100]}
        return {"charts": {"count": datasets[int(path.split("/")[4])][1]}}

    api._request.side_effect = request
    return api


def test_a_dashboard_goes_last_with_the_charts_only_it_shows_and_the_datasets_made_for_it(
    project,
):
    api = _superset(
        project,
        charts={1: [7], 2: [7, 9], 3: [7]},
        datasets={
            11: (MADE_FOR_SALES + "revenue", 0),
            12: (MADE_FOR_SALES + "orders", 1),
            # The member's own: of their semantic connection, and of a feature group.
            13: ("sales_metrics", 0),
            14: ("customers_1", 0),
            **{100 + i: (f"other_{i}", 0) for i in range(100)},
            215: (MADE_FOR_SALES + "margin", 0),
        },
    )

    assert teardown.Deleter(project).delete(DASHBOARD) == "deleted"

    deletes = [c for c in api.method_calls if c[0].startswith("delete_")]
    # Chart 2 is on another dashboard too, and dataset 12 still has a chart on it.
    assert deletes == [
        mock.call.delete_chart(1),
        mock.call.delete_chart(3),
        mock.call.delete_dataset(11),
        mock.call.delete_dataset(215),
        mock.call.delete_dashboard(7),
    ]


def test_the_datasets_made_for_a_dashboard_are_named_as_its_program_names_them():
    import importlib.util

    from hopsworks.cli.commands import analytics

    path = analytics.REFERENCES / "clickstream_bronze" / "clickstream_dashboard.py"
    spec = importlib.util.spec_from_file_location("clickstream_dashboard", path)
    program = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(program)

    for title in ("Sales", "L: traffic, conversion and sales"):
        named = program.metric_dataset_name(title, {"name": "revenue_daily"})
        assert named == teardown._dashboard_datasets(title) + "revenue_daily"


def test_a_dashboard_whose_chart_cannot_be_deleted_stays_for_the_next_run(project):
    api = _superset(project, charts={1: [7], 2: [7]})
    api.delete_chart.side_effect = [None, BROKEN]

    with pytest.raises(RestAPIError):
        teardown.Deleter(project).delete(DASHBOARD)

    api.delete_dashboard.assert_not_called()


def test_a_dashboard_retitled_since_it_was_recorded_is_kept(project):
    api = _superset(project, title="Finance")

    outcome = teardown.Deleter(project).delete(DASHBOARD)

    assert outcome == (
        "kept dashboard Sales (id 7, with the charts only it shows and the datasets made for it): "
        "the dashboard with that id is now titled 'Finance'"
    )
    api.delete_dashboard.assert_not_called()
    api.delete_chart.assert_not_called()


def test_a_dashboard_already_gone_is_gone(project):
    project.get_superset_api.return_value.get_dashboard.side_effect = NOT_FOUND

    assert teardown.Deleter(project).delete(DASHBOARD) == "gone"


def test_a_superset_that_cannot_be_read_stops_the_delete(project):
    """A step that returns counts as done, and the code and registry entry that record the dashboard's id go after it."""
    api = project.get_superset_api.return_value
    api.get_dashboard.side_effect = requests.ConnectionError("no route to superset")
    outcomes = []

    failed = teardown.run(
        [
            ("dashboard", lambda: teardown.Deleter(project).delete(DASHBOARD)),
            ("registry entry", lambda: "deleted"),
        ],
        lambda label, outcome: outcomes.append((label, outcome)),
    )

    assert failed == "dashboard"
    assert outcomes == [("dashboard", "failed: no route to superset")]


def _dashboard_doc(**outputs):
    return {"requirements": {"system_type": "dashboard"}, "outputs": outputs}


def _with_id(ident, description="", job_id=False):
    """An item of the id `ident`; an app keeps its job's id, as the Apps API answers it."""
    item = _item(description)
    if job_id:
        item._job_id = ident
    else:
        item.id = ident
    return item


SALES_GROUP = {"name": "sales_order_lines", "version": 1, "id": 41}


def test_a_feature_group_recorded_by_id_is_kept_once_another_has_its_name(project):
    """Group 41 was deleted by hand and finance made group 42 under its name."""
    planned, kept = teardown.plan(
        _dashboard_doc(feature_groups=[SALES_GROUP]), "sales", {}
    )
    assert (_kinds(planned), kept) == (
        [("feature group", "sales_order_lines", 1, 41)],
        [],
    )
    finance = _with_id(42, "Owned by finance.")
    _fs(project).get_feature_group.return_value = finance

    outcome = teardown.Deleter(project).delete(planned[0])

    assert outcome == (
        "kept feature group sales_order_lines v1 (id 41): "
        "the feature group of that name is now id 42, not the recorded 41"
    )
    finance.delete.assert_not_called()


def test_an_app_recorded_by_id_is_neither_stopped_nor_deleted_once_another_has_its_name(
    project,
):
    planned, _ = teardown.plan(
        _dashboard_doc(apps=[{"name": "sales", "id": 41}]), "sales", {}
    )
    replacement = _with_id(42, job_id=True)
    project.get_app_api.return_value.get_app.return_value = replacement

    outcome = teardown.Deleter(project).delete(planned[0])

    assert outcome == (
        "kept app sales (id 41): the app of that name is now id 42, not the recorded 41"
    )
    replacement.stop.assert_not_called()
    replacement.delete.assert_not_called()


def test_a_job_recorded_by_id_is_kept_once_another_has_its_name(project):
    replacement = _with_id(52)
    project.get_job_api.return_value.get_job.return_value = replacement

    outcome = teardown.Deleter(project).delete(
        teardown.Asset("job", "sales-generate", id=51)
    )

    assert outcome == (
        "kept job sales-generate (id 51): "
        "the job of that name is now id 52, not the recorded 51"
    )
    replacement.delete.assert_not_called()


def test_a_retried_teardown_keeps_what_was_created_under_a_name_it_already_deleted(
    project,
):
    """The first run deletes app 41 and stops at the job; before the retry a member creates another app named sales."""
    doc = _dashboard_doc(
        apps=[{"name": "sales", "id": 41}],
        jobs=[{"name": "sales-generate", "id": 51}],
        feature_groups=[{**SALES_GROUP, "id": 61}],
    )
    planned, kept = teardown.plan(doc, "sales", {})
    assert kept == []
    apps = project.get_app_api.return_value
    first, job, group = _with_id(41, job_id=True), _with_id(51), _with_id(61)
    apps.get_app.return_value = first
    project.get_job_api.return_value.get_job.side_effect = [BROKEN, job]
    _fs(project).get_feature_group.return_value = group

    def delete():
        deleter, outcomes = teardown.Deleter(project), []
        failed = teardown.run(
            [(str(a), lambda a=a: deleter.delete(a)) for a in planned],
            lambda label, outcome: outcomes.append((label, outcome)),
        )
        return failed, outcomes

    failed, _ = delete()

    assert failed == "job sales-generate (id 51)"
    first.stop.assert_called_once()
    first.delete.assert_called_once()
    group.delete.assert_not_called()

    replacement = _with_id(42, job_id=True)
    apps.get_app.return_value = replacement

    assert delete() == (
        None,
        [
            (
                "app sales (id 41)",
                "kept app sales (id 41): the app of that name is now id 42, not the recorded 41",
            ),
            ("job sales-generate (id 51)", "deleted"),
            ("feature group sales_order_lines v1 (id 61)", "deleted"),
        ],
    )
    replacement.stop.assert_not_called()
    replacement.delete.assert_not_called()
    job.delete.assert_called_once()
    group.delete.assert_called_once()


def test_a_dashboards_output_recorded_without_its_id_is_kept():
    """Only the id tells a dashboard's app, job or group from one created under its name since."""
    doc = _dashboard_doc(
        apps=[{"name": "sales"}],
        jobs=["sales-generate"],
        feature_groups=[{"name": "sales_order_lines", "version": 1}],
        dashboards=[{"name": "Sales", "id": 7}],
    )

    planned, kept = teardown.plan(doc, "sales", {})

    assert _kinds(planned) == [("dashboard", "Sales", None, 7)]
    assert kept == [
        f"kept {asset}: outputs records no id for it, so it cannot be told from another "
        f"{kind} of that name; if it is this system's, record the ID `{command}` shows "
        "as `id` beside its name before deleting, or delete it yourself"
        for asset, kind, command in [
            ("app sales", "app", "hops app info sales"),
            ("job sales-generate", "job", "hops job info sales-generate"),
            (
                "feature group sales_order_lines v1",
                "feature group",
                "hops fg info sales_order_lines --version 1",
            ),
        ]
    ]


def test_a_recorded_id_stands_for_the_same_asset_named_without_one():
    """Another factory's app and written group, named in its system.yaml too, go by the id outputs records; a model's id is not a number to compare."""
    doc = {
        "app": {"name": "sales-app"},
        "data": {"feature_group": "sales_orders", "version": 1},
        "outputs": [
            {"kind": "app", "name": "sales-app", "id": 41},
            {"kind": "feature_group", "name": "sales_orders", "version": 1, "id": 61},
            {"kind": "job", "name": "sales-train", "id": "51"},
            {"kind": "model", "name": "sales_model", "version": 1, "id": 7},
        ],
    }

    assert _kinds(teardown.inventory(doc, "sales")) == [
        ("app", "sales-app", None, 41),
        ("job", "sales-train", None, 51),
        ("job", "sales-*", None, None),
        ("model", "sales_model", 1, None),
        ("feature group", "sales_orders", 1, 61),
        ("feature group", "sales_orders", None, None),
        ("environment", "sales-*-env", None, None),
        ("directory", "Resources/sales", None, None),
    ]


@pytest.mark.parametrize(
    ("models", "outcome"), [([_item()], "deleted"), (None, "gone")]
)
def test_every_version_of_a_model_is_deleted(project, models, outcome):
    project.get_model_registry.return_value.get_models.return_value = models
    assert teardown.Deleter(project).delete(teardown.Asset("model", "m")) == outcome


@pytest.mark.parametrize(
    ("kind", "lookup"),
    [
        ("job", lambda p: p.get_job_api.return_value.get_job),
        ("feature view", lambda p: _fs(p).get_feature_views),
        ("feature group", lambda p: _fs(p).get_feature_group),
    ],
)
def test_a_lookup_that_finds_nothing_is_gone_and_one_that_fails_raises(
    project, kind, lookup
):
    asset = teardown.Asset(kind, "a", 1 if kind == "feature group" else None)
    lookup(project).side_effect = NOT_FOUND
    assert teardown.Deleter(project).delete(asset) == "gone"
    lookup(project).side_effect = BROKEN
    with pytest.raises(RestAPIError):
        teardown.Deleter(project).delete(asset)


@pytest.mark.parametrize(
    "doc",
    [
        {
            "outputs": [
                {"kind": "model", "name": "churn_model", "version": 2},
                {"kind": "feature_view", "name": "churn_fv", "version": 2},
            ]
        },
        {
            "outputs": {
                "models": [{"name": "churn_model", "version": 2}],
                "feature_views": [{"name": "churn_fv", "version": 2}],
            }
        },
        {
            "training": {
                "feature_view": {"name": "churn_fv", "version": 2},
                "model": {"name": "churn_model", "version": 2},
            }
        },
        # Free text that names another version records nothing.
        {
            "description": "Compare against churn_model v1 and churn_fv v1, "
            "the baseline another team owns.",
            "outputs": [
                {"kind": "model", "name": "churn_model", "version": 2},
                {"kind": "feature_view", "name": "churn_fv", "version": 2},
            ],
        },
        {
            "training": {"model": "churn_model v2"},
            "outputs": {"feature_views": ["churn_fv v2"]},
        },
        # A YAML loader reads a quoted version as a string.
        {
            "outputs": {
                "models": [{"name": "churn_model", "version": "2"}],
                "feature_views": [{"name": "churn_fv", "version": " 2 "}],
            }
        },
        {
            "training": {
                "feature_view": {"name": "churn_fv", "version": "2"},
                "model": {"name": "churn_model", "version": "2"},
            }
        },
    ],
    ids=[
        "outputs",
        "outputs-by-kind",
        "training",
        "described",
        "named-with-a-version",
        "quoted-outputs",
        "quoted-training",
    ],
)
def test_only_the_recorded_version_of_a_model_or_feature_view_is_deleted(project, doc):
    models = {1: _item(), 2: _item()}
    views = {1: _item(), 2: _item()}
    registry = project.get_model_registry.return_value
    registry.get_models.return_value = list(models.values())
    registry.get_model.side_effect = lambda name, version: models[version]
    _fs(project).get_feature_views.return_value = list(views.values())
    _fs(project).get_feature_view.side_effect = lambda name, version: views[version]

    planned, kept = teardown.plan(doc, "churn", {})
    deleter = teardown.Deleter(project)
    for asset in planned:
        if asset.kind in ("model", "feature view"):
            assert deleter.delete(asset) == "deleted"

    for versions in (models, views):
        versions[1].delete.assert_not_called()
        versions[2].delete.assert_called_once_with()
    registry.get_model.assert_called_once_with("churn_model", 2)
    _fs(project).get_feature_view.assert_called_once_with("churn_fv", 2)
    assert kept == []
    assert [str(a) for a in planned if a.kind in ("model", "feature view")] == [
        "model churn_model v2",
        "feature view churn_fv v2",
    ]


# Each record shape a model, feature view or created feature group takes its version from.
VERSIONED_RECORDS = {
    "training.model": lambda v: {
        "training": {"model": {"name": "churn_model", "version": v}}
    },
    "training.runs.model": lambda v: {
        "training": {"runs": [{"model": {"name": "churn_research", "version": v}}]}
    },
    "training.feature_views": lambda v: {
        "training": {"feature_views": [{"name": "churn_fv", "version": v}]}
    },
    "outputs.models": lambda v: {
        "outputs": {"models": [{"name": "churn_model", "version": v}]}
    },
    "outputs": lambda v: {
        "outputs": [{"kind": "feature_view", "name": "churn_fv", "version": v}]
    },
    "outputs.feature_groups": lambda v: {
        "outputs": {"feature_groups": [{"name": "churn_scores", "version": v}]}
    },
    "data.events.writes": lambda v: {
        "data": {"events": {"writes": {"feature_group": "churn_events", "version": v}}}
    },
}
RECORDED_AS = {
    "training.model": "Model churn_model",
    "training.runs.model": "Model churn_research",
    "training.feature_views": "Feature view churn_fv",
    "outputs.models": "Model churn_model",
    "outputs": "Feature view churn_fv",
    "outputs.feature_groups": "Feature group churn_scores",
    "data.events.writes": "Feature group churn_events",
}


@pytest.mark.parametrize("value", [2.5, "v2", "latest", [2], True, 0, -1, None])
@pytest.mark.parametrize("where", list(VERSIONED_RECORDS))
def test_a_version_that_is_not_a_whole_number_stops_the_plan(where, value):
    """Read as no version, it would delete every version."""
    with pytest.raises(click.ClickException) as refused:
        teardown.plan(VERSIONED_RECORDS[where](value), "churn", {})

    assert refused.value.message == (
        f"{RECORDED_AS[where]} at {where} in system.yaml records version {value!r}, "
        "which is not a whole number of at least 1."
    )


@pytest.mark.parametrize(
    ("training", "message"),
    [
        (
            {"model": "churn_model v0"},
            "Model churn_model at training.model in system.yaml records version '0', "
            "which is not a whole number of at least 1.",
        ),
        (
            {"model": "churn_model v2.5"},
            "Model churn_model at training.model in system.yaml records version '2.5', "
            "which is not a whole number of at least 1.",
        ),
        (
            {"history": [{"feature_view": "churn_daily"}]},
            "Feature view 'churn_daily' at training.history in system.yaml "
            "is not written <name> v<N>.",
        ),
        (
            {"history": [{"model": {"name": "churn_model", "version": 1}}]},
            "Model {'name': 'churn_model', 'version': 1} at training.history in "
            "system.yaml is not written <name> v<N>.",
        ),
    ],
    ids=["v0", "decimal", "history-without-a-version", "history-mapping"],
)
def test_a_record_written_with_a_name_and_version_that_does_not_parse_stops_the_plan(
    training, message
):
    with pytest.raises(click.ClickException) as refused:
        teardown.plan({"training": training}, "churn", {})

    assert refused.value.message == message


RENAMED = {
    "training": {
        "feature_view": {"name": "churn_weekly", "version": 1},
        "history": [{"feature_view": "churn_daily v1"}, {"model": "churn_model v1"}],
        "model": {"name": "churn_model", "version": 2},
    }
}


def test_a_view_or_model_the_history_records_goes_by_its_own_name_and_version():
    planned, kept = teardown.plan(RENAMED, "churn", {})

    assert kept == []
    assert [str(a) for a in planned if a.kind in ("model", "feature view")] == [
        "model churn_model v2",
        "model churn_model v1",
        "feature view churn_weekly v1",
        "feature view churn_daily v1",
    ]


def test_a_history_entry_names_only_what_its_apply_replaced():
    training = {
        "model": {"name": "churn_model", "version": 2},
        "history": [{"feature_view": None, "model": "churn_model v1"}],
    }

    planned, _ = teardown.plan({"training": training}, "churn", {})

    assert [str(a) for a in planned if a.kind in ("model", "feature view")] == [
        "model churn_model v2",
        "model churn_model v1",
    ]


def test_a_view_the_history_records_and_another_system_reads_is_kept():
    reporting = {"inference": {"batch": {"reads": {"feature_view": "churn_daily"}}}}

    planned, kept = teardown.plan(RENAMED, "churn", {"reporting": reporting})

    assert "kept feature view churn_daily v1: reporting names it too" in kept
    assert "churn_daily" not in [a.name for a in planned]


def test_a_model_or_view_another_system_records_with_its_version_in_the_name_is_kept():
    doc = {
        "outputs": {
            "models": [{"name": "churn_model", "version": 2}],
            "feature_views": [{"name": "churn_fv", "version": 2}],
        }
    }
    reporting = {
        "outputs": [
            {"kind": "model", "name": "churn_model v2"},
            {"kind": "feature_view", "name": "churn_fv v2"},
        ]
    }

    planned, kept = teardown.plan(doc, "churn", {"reporting": reporting})

    assert kept == [
        "kept model churn_model v2: reporting names it too",
        "kept feature view churn_fv v2: reporting names it too",
    ]
    assert not [a for a in planned if a.kind in ("model", "feature view")]


def _reads_its_own_group(writes, version):
    return {
        "features": {"pipelines": [{"writes": {"derived": writes}}]},
        "inference": {
            "batch": {"reads": {"feature_group": "churn_daily", "version": version}}
        },
    }


@pytest.mark.parametrize("version", [1, "1"], ids=["number", "quoted"])
def test_a_version_of_a_written_group_the_system_only_reads_is_kept(project, version):
    doc = _reads_its_own_group({"feature_group": "churn_daily", "version": 2}, version)
    planned, _ = teardown.plan(doc, "churn", {})
    groups = [a for a in planned if a.kind == "feature group"]
    assert [str(a) for a in groups] == [
        "feature group churn_daily v2",
        "feature group churn_daily (every other version churn made)",
    ]

    read, written = _item("Daily activity, created by the data team."), _item()
    _fs(project).get_feature_group.return_value = written
    _fs(project).get_feature_groups.return_value = [read]
    deleter = teardown.Deleter(project)
    done = [deleter.delete(asset) for asset in groups]

    _fs(project).get_feature_group.assert_called_once_with("churn_daily", 2)
    written.delete.assert_called_once_with()
    read.delete.assert_not_called()
    assert done == ["deleted", "gone"]


@pytest.mark.parametrize("version", [1, "1"], ids=["number", "quoted"])
def test_a_group_written_without_a_version_and_read_at_one_goes_only_where_the_system_made_it(
    version,
):
    doc = _reads_its_own_group({"feature_group": "churn_daily"}, version)

    planned, _ = teardown.plan(doc, "churn", {})

    assert [str(a) for a in planned if a.kind == "feature group"] == [
        "feature group churn_daily (every other version churn made)"
    ]


def test_feature_views_and_a_versioned_group_are_deleted(project):
    view, group = _item(), _item()
    _fs(project).get_feature_views.return_value = [view]
    _fs(project).get_feature_group.return_value = group
    deleter = teardown.Deleter(project)
    assert deleter.delete(teardown.Asset("feature view", "v")) == "deleted"
    assert deleter.delete(teardown.Asset("feature group", "g", 3)) == "deleted"
    _fs(project).get_feature_group.assert_called_once_with("g", 3)
    view.delete.assert_called_once_with()
    group.delete.assert_called_once_with()


LOGGING_JOB = "fraud_fv_1_log_1_offline_fg_materialization"


def _logging_job(project, view) -> mock.Mock:
    """A feature logging job whose feature view lookup answers `view`, a view or an error."""
    job = _item()
    project.get_job_api.return_value.get_job.return_value = job
    set_outcome(_fs(project).get_feature_view, view)
    return job


@pytest.mark.parametrize(
    "view", [NOT_FOUND, _item("built by churn")], ids=["view-gone", "own-view"]
)
def test_a_logging_job_goes_with_its_own_or_a_missing_view(project, view):
    job = _logging_job(project, view)
    asset = teardown.Asset("job", LOGGING_JOB, owned_by="churn")
    assert teardown.Deleter(project).delete(asset).startswith("deleted")
    assert job.delete.called


def test_a_logging_job_of_another_systems_view_is_kept(project):
    job = _logging_job(project, _item("built by others"))
    asset = teardown.Asset("job", LOGGING_JOB, owned_by="churn")
    assert teardown.Deleter(project).delete(asset).startswith("kept job")
    job.delete.assert_not_called()


def test_a_logging_job_whose_view_cannot_be_read_is_kept(project):
    project.get_job_api.return_value.get_job.return_value = _item()
    _fs(project).get_feature_view.side_effect = BROKEN
    with pytest.raises(RestAPIError):
        teardown.Deleter(project).delete(
            teardown.Asset("job", LOGGING_JOB, owned_by="churn")
        )


MONITORING_JOB = "orders_1_run_fm_drift"


def test_a_monitoring_job_without_a_readable_configuration_is_deleted_itself(project):
    job = _item()
    project.get_job_api.return_value.get_job.return_value = job
    _fs(project).get_feature_view.side_effect = NOT_FOUND
    group = _fs(project).get_feature_group.return_value
    group.get_feature_monitoring_configs.side_effect = NOT_FOUND
    assert teardown.Deleter(project).delete(teardown.Asset("job", MONITORING_JOB)) == (
        "deleted"
    )
    job.delete.assert_called_once_with()


@pytest.mark.parametrize("failing", ["owner", "configs"])
def test_a_monitoring_lookup_that_fails_stops_the_delete(project, failing):
    project.get_job_api.return_value.get_job.return_value = _item()
    view = _fs(project).get_feature_view
    if failing == "owner":
        view.side_effect = BROKEN
    else:
        view.return_value.get_feature_monitoring_configs.side_effect = BROKEN
    with pytest.raises(RestAPIError):
        teardown.Deleter(project).delete(teardown.Asset("job", MONITORING_JOB))


@pytest.fixture
def storage_connectors(monkeypatch):
    """The backend with data source s3 of id 5 and no feature group on it: its answers by method and last path part in `answers`."""
    send = mock.Mock()
    send.answers = {
        ("GET", "s3"): {"id": 5, "name": "s3"},
        ("GET", "featuregroups"): [],
        ("DELETE", "s3"): None,
    }

    def answer(method, path, **_):
        outcome = send.answers[(method, path[-1])]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    send.side_effect = answer
    monkeypatch.setattr(rest, "_send_request", send)
    monkeypatch.setattr(rest, "_project_path", lambda *tail: ["project", 119, *tail])
    return send


S3 = ["project", 119, "featurestores", 67, "storageconnectors", "s3"]
GROUPS = ["project", 119, "featurestores", 67, "featuregroups"]


def _group(name, connector):
    return {"name": name, "version": 1, "dataSource": {"storageConnector": connector}}


def _sent(send):
    return [(call.args[0], call.args[1]) for call in send.call_args_list]


def test_a_created_data_source_is_deleted(project, storage_connectors):
    _fs(project).id = 67
    # A feature group on another data source, and one on none.
    storage_connectors.answers["GET", "featuregroups"] = [
        _group("other", {"id": 6}),
        _group("plain", None),
    ]
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "deleted"
    )
    assert _sent(storage_connectors) == [("GET", S3), ("GET", GROUPS), ("DELETE", S3)]


def test_a_data_source_with_an_owner_to_prove_is_kept(project, storage_connectors):
    asset = teardown.Asset("data source", "s3", owned_by="churn")
    assert teardown.Deleter(project).delete(asset).startswith("kept data source s3")
    storage_connectors.assert_not_called()


@pytest.mark.parametrize("items", [False, True], ids=["list", "items"])
def test_a_data_source_feature_groups_still_use_is_kept(
    project, storage_connectors, items
):
    """Hopsworks deletes every feature group made from a data source with it."""
    _fs(project).id = 67
    groups = [
        _group("orders", {"id": 5}),
        _group("other", {"id": 6}),
        _group("visits", {"id": 5}),
    ]
    storage_connectors.answers["GET", "featuregroups"] = (
        {"items": groups} if items else groups
    )
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "kept data source s3: orders v1, visits v1 use it"
    )
    storage_connectors.answers["GET", "featuregroups"] = groups[:2]
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "kept data source s3: orders v1 uses it"
    )
    assert ("DELETE", S3) not in _sent(storage_connectors)


def test_a_data_source_whose_feature_groups_cannot_be_listed_is_kept(
    project, storage_connectors
):
    _fs(project).id = 67
    storage_connectors.answers["GET", "featuregroups"] = BROKEN
    outcome = teardown.Deleter(project).delete(teardown.Asset("data source", "s3"))
    assert outcome.startswith(
        "kept data source s3: could not list the feature groups made from it: "
    )
    assert ("DELETE", S3) not in _sent(storage_connectors)


@pytest.mark.parametrize(
    "group",
    [
        {"name": "orders", "version": 1},
        {"name": "orders", "version": 1, "dataSource": None},
        _group("orders", {"name": "s3"}),
        _group("orders", {"id": "5"}),
        _group("orders", "s3"),
    ],
    ids=["no-source", "null-source", "no-id", "text-id", "text-connector"],
)
def test_a_feature_group_whose_data_source_cannot_be_read_keeps_the_data_source(
    project, storage_connectors, group
):
    """A feature group the answer does not place is not read as one on another data source."""
    _fs(project).id = 67
    storage_connectors.answers["GET", "featuregroups"] = [
        _group("other", {"id": 6}),
        group,
    ]
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "kept data source s3: could not read the data source of orders v1"
    )
    assert ("DELETE", S3) not in _sent(storage_connectors)


def test_a_counted_answer_without_its_feature_groups_keeps_the_data_source(
    project, storage_connectors
):
    _fs(project).id = 67
    storage_connectors.answers["GET", "featuregroups"] = {"count": 2}
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "kept data source s3: could not read the feature store's 2 feature groups"
    )
    assert ("DELETE", S3) not in _sent(storage_connectors)
    storage_connectors.answers["GET", "featuregroups"] = {"count": 0}
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "deleted"
    )


def test_a_data_source_whose_own_id_cannot_be_read_is_kept(project, storage_connectors):
    _fs(project).id = 67
    storage_connectors.answers["GET", "s3"] = {"name": "s3"}
    storage_connectors.answers["GET", "featuregroups"] = [_group("other", {"id": 6})]
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "kept data source s3: could not read the data source of other v1"
    )
    assert ("DELETE", S3) not in _sent(storage_connectors)


def test_a_data_source_that_is_gone_is_not_deleted_again(project, storage_connectors):
    _fs(project).id = 67
    storage_connectors.answers["GET", "s3"] = NOT_FOUND
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "gone"
    )
    assert _sent(storage_connectors) == [("GET", S3)]


def test_a_data_source_read_or_delete_that_fails_raises_unless_it_is_gone(
    project, storage_connectors
):
    asset = teardown.Asset("data source", "s3")
    storage_connectors.answers["DELETE", "s3"] = NOT_FOUND
    assert teardown.Deleter(project).delete(asset) == "gone"
    storage_connectors.answers["DELETE", "s3"] = BROKEN
    with pytest.raises(RestAPIError):
        teardown.Deleter(project).delete(asset)
    storage_connectors.answers["GET", "s3"] = BROKEN
    with pytest.raises(RestAPIError):
        teardown.Deleter(project).delete(asset)


@pytest.mark.parametrize("present", [True, False])
def test_environments_and_directories_are_deleted_when_present(project, present):
    env_api = project.get_environment_api.return_value
    env_api.get_environment.return_value = _item() if present else None
    project.get_dataset_api.return_value.exists.return_value = present
    deleter = teardown.Deleter(project)
    expected = "deleted" if present else "gone"
    assert deleter.delete(teardown.Asset("environment", "churn-env")) == expected
    assert deleter.delete(teardown.Asset("directory", "Resources/churn")) == expected
    assert project.get_dataset_api.return_value.remove.called is present


def test_the_inventory_reads_a_pretrained_model_and_the_environments_named_after_the_system():
    doc = {
        "training": {
            "required": False,
            "pretrained": {"repo": "o/r", "revision": "abc", "name": "detector"},
        },
        # a build may record an environment as a plain name, or not at all
        "inference": {"environment": "gis-app-env"},
    }
    assert [str(a) for a in teardown.inventory(doc, "gis")] == [
        "jobs gis-* (any not named above)",
        "model detector",
        "environments gis-*-env (any not named above)",
        "directory Resources/gis",
    ]
    assets, _ = teardown.plan(doc, "gis", {})
    # Its name does not carry the slug, so its description must name the system.
    assert "model detector (if gis made it)" in [str(a) for a in assets]


def _named(name, description=""):
    item = mock.Mock()
    item.name = name
    item.description = description
    return item


# A build records the environment of a phase as a plain name, or in the command it ran.
RECS = {
    "training": {"environment": "recs-jobs-env"},
    "inference": {
        "environment": "recs-agent-env",
        "deploy": "hops app create recs --environment recs-app-env --start",
    },
}


def _environments(project, *envs):
    """A project with these environments, where the deployment helpdeskagent runs in recs-agent-env and no job or app runs."""
    by_name = {env.name: env for env in envs}
    env_api = project.get_environment_api.return_value
    env_api.get_environments.return_value = list(envs)
    env_api.get_environment.side_effect = by_name.get
    project.get_job_api.return_value.get_jobs.return_value = []
    project.get_app_api.return_value.get_apps.return_value = []
    kept = _named("helpdeskagent")
    kept.predictor.environment = "recs-agent-env"
    project.get_model_serving.return_value.get_deployments.return_value = [kept]
    return by_name


def _pattern(doc, slug, others, kind="environment"):
    """The `*` asset of `kind` as the plan of the system's delete gives it to the deleter."""
    assets, _ = teardown.plan(doc, slug, others)
    return next(a for a in assets if a.kind == kind and "*" in a.name)


def test_environments_named_after_the_system_go_only_when_shown_to_be_its_own(project):
    envs = _environments(
        project,
        _named("recs-jobs-env"),
        _named("recs-app-env"),
        _named("recs-inference-env", "recs: the deployment's libraries"),
        # A deployment the delete kept still runs in it.
        _named("recs-agent-env"),
        # A member's, for a job that is not the system's: nothing says recs made it.
        _named("recs-scratch-env", "Notebook libraries"),
        _named("recs-v2-jobs-env", "the system recs-v2's"),
        _named("recs-pipeline"),
        _named("python-feature-pipeline"),
    )
    others = {"recs-v2": {}}
    deleter = teardown.Deleter(project, others)

    outcome = deleter.delete(_pattern(RECS, "recs", others))

    assert outcome == (
        "kept environment recs-scratch-env: system.yaml does not name it, and its "
        "description does not name recs; "
        "kept environment recs-agent-env: deployment helpdeskagent runs in it"
    )
    assert [name for name, env in envs.items() if env.delete.called] == [
        "recs-jobs-env",
        "recs-app-env",
        "recs-inference-env",
    ]
    project.get_environment_api.return_value.get_environments.return_value = []
    assert deleter.delete(_pattern(RECS, "recs", others)) == "gone"


def test_an_environment_pattern_without_a_system_deletes_nothing(project):
    envs = _environments(project, _named("recs-jobs-env", "recs: jobs"))

    outcome = teardown.Deleter(project).delete(
        teardown.Asset("environment", "recs-*-env")
    )

    assert outcome == (
        "kept environment recs-jobs-env: system.yaml does not name it, and its "
        "description does not name a system"
    )
    envs["recs-jobs-env"].delete.assert_not_called()


def test_a_pattern_has_no_match_that_has_a_step_of_its_own():
    doc = {
        "training": {
            "pipeline": {"job": "recs-train"},
            "environment": {"name": "recs-train-env"},
        }
    }

    assets, _ = teardown.plan(doc, "recs", {"other": {"job": "recs-shared"}})

    excluded = {a.kind: a.excluded for a in assets if "*" in a.name}
    assert excluded == {
        "job": frozenset({"recs-train", "recs-shared"}),
        "environment": frozenset({"recs-train-env"}),
    }


def test_the_plan_reads_the_matches_of_a_pattern_and_the_delete_takes_only_those(
    project,
):
    envs = _environments(project, _named("recs-jobs-env"), _named("recs-scratch-env"))
    train, features = _named("recs-train"), _named("recs-features")
    project.get_job_api.return_value.get_jobs.return_value = [train, features]
    deleter = teardown.Deleter(project)
    jobs = _pattern(RECS, "recs", {}, "job")
    environments = _pattern(RECS, "recs", {})

    assert deleter.matched(jobs) == (["recs-train", "recs-features"], [])
    assert deleter.matched(environments) == (
        ["recs-jobs-env"],
        [
            "kept environment recs-scratch-env: system.yaml does not name it, and "
            "its description does not name recs"
        ],
    )

    # Created while the member read the plan, so never confirmed.
    late_job, late_env = _named("recs-late"), _named("recs-late-env", "recs")
    project.get_job_api.return_value.get_jobs.return_value = [train, late_job]
    envs["recs-late-env"] = late_env
    # Deleted since, and replaced by a job of the same name, which has another id.
    features.delete.side_effect = NOT_FOUND

    assert deleter.delete(jobs) == "deleted"
    assert deleter.delete(environments).startswith("kept environment recs-scratch-env")
    train.delete.assert_called_once_with()
    # A schedule is removed by job name, so the replacement's would be the one to go.
    features.unschedule.assert_not_called()
    late_job.delete.assert_not_called()
    envs["recs-jobs-env"].delete.assert_called_once_with()
    late_env.delete.assert_not_called()


def test_a_job_of_a_pattern_that_cannot_be_deleted_stops_the_delete(project):
    train = _named("recs-train")
    train.delete.side_effect = BROKEN
    project.get_job_api.return_value.get_jobs.return_value = [train]

    with pytest.raises(RestAPIError):
        teardown.Deleter(project).delete(teardown.Asset("job", "recs-*"))


# endregion

# region repository


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://[broken/o/r", None),
        ("https://github.com/o/r/extra", None),
        ("https://github.com/o/..", None),
        ("ssh://git@-host/o/r", None),
        ("ssh://us%20er@host/o/r", None),
        ("https://ghe.example:8443/o/r.git", ("ghe.example:8443", "o", "r")),
        (
            "https://ghe.example/Eng/Hops-Forecast.git",
            ("ghe.example", "Eng", "Hops-Forecast"),
        ),
        ("ssh://git@ghe.example:2222/o/r", ("ssh://ghe.example:2222", "o", "r")),
    ],
)
def test_repository_identity(monkeypatch, url, expected):
    monkeypatch.setattr(teardown.shutil, "which", lambda name: None)
    assert teardown.git_repository(url) == expected


def test_an_ssh_configuration_that_cannot_be_read_stops_the_delete(monkeypatch):
    monkeypatch.setattr(teardown.shutil, "which", lambda name: "/bin/ssh")
    monkeypatch.setattr(
        teardown.subprocess,
        "run",
        mock.Mock(side_effect=subprocess.CalledProcessError(255, "ssh")),
    )
    with pytest.raises(click.ClickException, match="Cannot resolve the SSH"):
        teardown.git_repository("git@work:o/r.git")


@pytest.fixture
def github(monkeypatch, tmp_path):
    """No gh, no token in the environment and no git credential, unless a test adds one."""
    monkeypatch.delenv("GH_TOKEN", raising=False)
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    monkeypatch.delenv("GH_HOST", raising=False)
    monkeypatch.setenv("GH_CONFIG_DIR", str(tmp_path))
    monkeypatch.setattr(git_cmd, "find_provider", lambda provider, host: None)
    monkeypatch.setattr(teardown.shutil, "which", lambda name: None)
    run = mock.Mock(return_value=completed())
    monkeypatch.setattr(teardown.subprocess, "run", run)
    response = mock.Mock(spec=requests.Response)
    response.status_code, response.content = 204, b""
    send = mock.Mock(return_value=response)
    monkeypatch.setattr(requests, "request", send)
    return run, send


@pytest.mark.parametrize(
    ("stdout", "expected"),
    [
        # gh's CRLF header lines, as text mode reads them.
        ("HTTP/2.0 204 No Content\nX: y\n\n", (204, None)),
        ('HTTP/2.0 200 OK\n\n{"full_name": "o/r"}', (200, {"full_name": "o/r"})),
    ],
)
def test_github_through_gh(github, monkeypatch, stdout, expected):
    run, send = github
    monkeypatch.setattr(teardown.shutil, "which", lambda name: "/bin/gh")
    run.return_value = completed(stdout=stdout)
    assert teardown._github("github.com", "DELETE", "repos/o/r") == expected
    assert run.call_args.args[0][:3] == ["gh", "api", "--hostname"]
    send.assert_not_called()


def test_github_with_a_token_when_gh_is_not_logged_in(github, monkeypatch):
    run, send = github
    monkeypatch.setattr(teardown.shutil, "which", lambda name: "/bin/gh")
    run.return_value = completed(stdout="")
    monkeypatch.setenv("GH_TOKEN", "fixture-token")
    assert teardown._github("github.com", "DELETE", "repos/o/r") == (204, None)
    assert send.call_args.args == ("DELETE", "https://api.github.com/repos/o/r")
    assert send.call_args.kwargs["headers"]["Authorization"] == "Bearer fixture-token"


@pytest.mark.parametrize("configured_by", ["GH_HOST", "gh login", "Account Settings"])
def test_github_enterprise_with_the_git_credential(
    github, monkeypatch, tmp_path, configured_by
):
    run, send = github
    host = "ghe.example:8443"
    if configured_by == "GH_HOST":
        monkeypatch.setenv("GH_HOST", host.upper())
    elif configured_by == "gh login":
        (tmp_path / "hosts.yml").write_text(f"{host}:\n  user: fixture\n")
    else:
        monkeypatch.setattr(
            git_cmd,
            "find_provider",
            lambda provider, h: provider == "GitHub" and h == host,
        )
    run.return_value = completed(stdout=f"protocol=https\nhost={host}\npassword=cred\n")
    send.return_value.status_code, send.return_value.content = 200, b"{}"
    send.return_value.json.return_value = {"ok": True}
    assert teardown._github(host, "GET", "repos/o/r") == (200, {"ok": True})
    assert send.call_args.args[1] == f"https://{host}/api/v3/repos/o/r"
    assert run.call_args.args[0] == ["git", "credential", "fill"]
    assert run.call_args.kwargs["input"] == f"protocol=https\nhost={host}\n\n"


@pytest.mark.parametrize(
    ("host", "credential"),
    [
        ("other.example", "gh"),
        ("github.com.example", "GH_TOKEN"),
        ("ghe.example:8443", "GITHUB_TOKEN"),
        ("other.example", "git credential"),
    ],
)
def test_unconfigured_hosts_are_refused_before_any_github_credentials_are_used(
    github, monkeypatch, host, credential
):
    run, send = github
    monkeypatch.setenv("GH_HOST", "ghe.example")
    if credential == "gh":
        monkeypatch.setattr(teardown.shutil, "which", lambda name: "/bin/gh")
    elif credential == "git credential":
        run.return_value = completed(stdout="password=fixture-token\n")
    else:
        monkeypatch.setenv(credential, "fixture-token")
    with pytest.raises(RuntimeError, match="configured GitHub host"):
        teardown._github(host, "GET", "repos/o/r")
    run.assert_not_called()
    send.assert_not_called()


def test_git_installs_the_gh_helper_only_for_configured_hosts(github, monkeypatch):
    run, _ = github
    monkeypatch.setenv("GH_HOST", "ghe.example")
    monkeypatch.setattr(teardown.shutil, "which", lambda name: "/bin/gh")
    for host in ("other.example", "ghe.example", "github.com"):
        teardown._git(None, "ls-remote", f"https://{host}/o/r", host=host)
        assert ("-c" in run.call_args.args[0]) == (host != "other.example")


def test_github_without_any_access_says_how_to_get_it(github):
    with pytest.raises(RuntimeError, match="gh auth login"):
        teardown._github("github.com", "DELETE", "repos/o/r")


ALONE = {
    "system": {
        "repo": {"url": "https://github.com/o/hops-churn", "branch": "hops/churn"}
    }
}


@pytest.fixture
def remote(monkeypatch):
    git = mock.Mock(return_value=completed())
    monkeypatch.setattr(teardown, "_git", git)
    return git


def test_a_repository_that_is_not_found_is_gone(remote):
    remote.return_value = completed(
        returncode=128, stderr="ERROR: Repository not found."
    )
    assert teardown.delete_repo(ALONE, "churn", "p") == "gone"


def test_a_repository_that_cannot_be_listed_stops_the_delete(remote):
    remote.return_value = completed(returncode=128, stderr="Permission denied")
    with pytest.raises(RuntimeError, match="could not read o/hops-churn"):
        teardown.delete_repo(ALONE, "churn", "p")


def test_a_branch_that_cannot_be_deleted_stops_the_delete(remote):
    remote.side_effect = [
        completed(stdout="a\trefs/heads/hops/churn\nb\trefs/heads/hops/other\n"),
        completed(returncode=1, stderr="protected branch"),
    ]
    with pytest.raises(RuntimeError, match="could not delete hops/churn: protected"):
        teardown.delete_repo(ALONE, "churn", "p")


def test_an_unrelated_peer_does_not_keep_the_repository(remote, monkeypatch):
    monkeypatch.setattr(teardown, "_github", lambda *args: (204, None))
    peers = [("https://github.com/o/elsewhere", {"system": {}})]
    assert teardown.delete_repo(ALONE, "churn", "p", peers=peers) == "deleted"


def test_a_repository_github_no_longer_has_is_gone(remote, monkeypatch):
    monkeypatch.setattr(teardown, "_github", lambda *args: (404, None))
    assert teardown.delete_repo(ALONE, "churn", "p") == "gone"


@pytest.mark.parametrize(
    ("status", "message"), [(403, "delete_repo scope"), (500, "HTTP 500")]
)
def test_github_refusing_a_repository_delete_stops_it(
    remote, monkeypatch, status, message
):
    monkeypatch.setattr(teardown, "_github", lambda *args: (status, None))
    with pytest.raises(RuntimeError, match=message):
        teardown.delete_repo(ALONE, "churn", "p")


def test_a_repository_on_a_custom_ssh_port_is_not_deleted_through_the_api(
    remote, monkeypatch
):
    monkeypatch.setattr(teardown.shutil, "which", lambda name: None)
    doc = {"system": {"repo": {"url": "ssh://git@github.com:2222/o/hops-churn"}}}
    with pytest.raises(RuntimeError, match="nonstandard SSH port"):
        teardown.delete_repo(doc, "churn", "p")
    assert remote.call_args.args[-1] == "ssh://git@github.com:2222/o/hops-churn"


def test_a_repository_with_a_differently_capitalized_name_is_kept(remote, monkeypatch):
    github = mock.Mock(return_value=(204, None))
    monkeypatch.setattr(teardown, "_github", github)
    remote.return_value = completed(stdout="a\trefs/heads/main\n")
    doc = {"system": {"repo": {"url": "https://github.com/o/Hops-Demo"}}}

    teardown.delete_repo(doc, "demo", "p")

    github.assert_not_called()


def test_a_repository_named_after_a_project_with_capitals_is_deleted(
    remote, monkeypatch
):
    calls = []

    def github(host, method, route):
        calls.append((method, route))
        return 204, None

    monkeypatch.setattr(teardown, "_github", github)
    doc = {"system": {"repo": {"url": "https://github.com/Robin/hops-churn-MyProj"}}}
    assert teardown.delete_repo(doc, "churn", "MyProj") == "deleted"
    assert calls == [("DELETE", "repos/Robin/hops-churn-MyProj")]


@pytest.mark.parametrize("port", ["443", "22"])
def test_github_ssh_over_https_port_is_github(monkeypatch, port):
    """GitHub documents `Hostname ssh.github.com` and `Port 443` for networks that block port 22."""
    monkeypatch.setattr(teardown.shutil, "which", lambda name: "/bin/ssh")
    resolved = completed(stdout=f"user git\nhostname ssh.github.com\nport {port}\n")
    monkeypatch.setattr(teardown.subprocess, "run", mock.Mock(return_value=resolved))
    assert teardown.git_repository("git@github.com:Owner/Repo.git") == (
        "github.com",
        "Owner",
        "Repo",
    )


def test_a_peer_whose_remote_differs_in_case_keeps_the_repository(monkeypatch):
    # GitHub Enterprise Server ignores the case of owner and repository names.
    monkeypatch.setattr(teardown.shutil, "which", lambda name: None)
    url = "https://ghe.example/Team/hops-costs.git"
    doc = {"system": {"repo": {"url": url, "branch": "hops/costs"}}}
    peers = [("https://ghe.example/team/hops-costs.git", None)]

    outcome = teardown.delete_repo(doc, "costs", "demo", peers=peers)

    assert outcome.startswith("kept Team/hops-costs; another registered system")


def test_no_code_directory_is_already_gone():
    assert teardown.delete_code(None) == "gone"


def test_a_failed_code_delete_that_kept_the_record_raises(tmp_path, monkeypatch):
    (tmp_path / "system.yaml").write_text("system: {}\n")
    (tmp_path / ".git").mkdir()
    monkeypatch.setattr(
        teardown.shutil, "rmtree", mock.Mock(side_effect=PermissionError("busy"))
    )
    with pytest.raises(PermissionError):
        teardown.delete_code(tmp_path)
    assert (tmp_path / "system.yaml").read_text() == "system: {}\n"


def test_a_code_delete_that_fails_part_way_keeps_the_checkout(tmp_path, monkeypatch):
    (tmp_path / "system.yaml").write_text("system: {}\n")
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "config").write_text('[remote "origin"]\n')
    (tmp_path / "pipelines").mkdir()
    (tmp_path / "README.md").write_text("churn\n")
    rmtree = teardown.shutil.rmtree

    def refuse_pipelines(path, *args, **kwargs):
        if path.name == "pipelines":
            raise PermissionError("busy")
        rmtree(path, *args, **kwargs)

    monkeypatch.setattr(teardown.shutil, "rmtree", refuse_pipelines)
    with pytest.raises(PermissionError):
        teardown.delete_code(tmp_path)
    assert (tmp_path / ".git" / "config").is_file()
    assert (tmp_path / "system.yaml").is_file()
    monkeypatch.setattr(teardown.shutil, "rmtree", rmtree)
    assert teardown.delete_code(tmp_path) == "deleted"
    assert not tmp_path.exists()


def test_no_build_starts_while_the_code_is_deleted(tmp_path, monkeypatch):
    """The build lease goes last, so no build writes into the directory while it is deleted."""
    from hopsworks.cli import system_doc

    (tmp_path / "system.yaml").write_text("system: {}\n")
    (tmp_path / ".git").mkdir()
    (tmp_path / "pipelines").mkdir()
    rmtree = teardown.shutil.rmtree
    builds = []

    def start_a_build_then_remove(path, *args, **kwargs):
        try:
            system_doc.acquire(tmp_path, token="")
            builds.append(f"started during {path.name}")
        except system_doc.LeaseHeld:
            builds.append(f"refused during {path.name}")
        rmtree(path, *args, **kwargs)

    monkeypatch.setattr(teardown.shutil, "rmtree", start_a_build_then_remove)
    with system_doc.holding(tmp_path):
        assert teardown.delete_code(tmp_path) == "deleted"
    assert sorted(builds) == ["refused during .git", "refused during pipelines"]


def test_a_file_written_during_the_delete_keeps_the_checkout_for_a_retry(
    tmp_path, monkeypatch
):
    (tmp_path / "system.yaml").write_text("system: {}\n")
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "config").write_text('[remote "origin"]\n')
    (tmp_path / "pipeline.py").write_text("x")
    remove = teardown._remove

    def remove_then_log(path):
        remove(path)
        if path.name == "pipeline.py":
            (tmp_path / "build.log").write_text("late")

    monkeypatch.setattr(teardown, "_remove", remove_then_log)
    with pytest.raises(OSError, match="holds build.log, written while it was deleted"):
        teardown.delete_code(tmp_path)
    assert (tmp_path / ".git" / "config").is_file()
    assert (tmp_path / "system.yaml").is_file()
    monkeypatch.setattr(teardown, "_remove", remove)
    assert teardown.delete_code(tmp_path) == "deleted"
    assert not tmp_path.exists()


# endregion
