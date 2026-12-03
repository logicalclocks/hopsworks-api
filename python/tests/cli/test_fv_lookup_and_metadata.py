"""`hops fv`: online lookups against a real feature view, listing, creation, deployment and metadata commands."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hopsworks_common import client
from hsfs import engine
from hsfs.constructor.query import Query
from hsfs.engine.python import Engine
from hsfs.feature import Feature
from hsfs.feature_group import FeatureGroup
from hsfs.feature_view import FeatureView
from hsfs.serving_key import ServingKey
from hsfs.training_dataset_feature import TrainingDatasetFeature


def invoke(*args, input=None):
    return CliRunner().invoke(cli, list(args), input=input)


@pytest.fixture
def python_engine(monkeypatch):
    monkeypatch.setattr(engine, "_get_type", lambda: "python")
    instance = Engine()
    monkeypatch.setattr(engine, "_get_instance", lambda: instance)
    return instance


def _group(features, group_id=7, name="events"):
    return FeatureGroup(name, 1, 67, id=group_id, features=features)


_SCHEMA = [
    Feature("id", type="bigint"),
    Feature("score", type="double"),
    Feature("flag", type="boolean"),
    Feature("region", type="string"),
]


@pytest.fixture
def lookup_view(mock_project, python_engine, monkeypatch):
    """A real feature view keyed by every feature of `_SCHEMA`, with the online read faked."""
    group = _group(list(_SCHEMA))
    view = FeatureView(
        "view", Query(group, group.columns, "store", 67), featurestore_id=67, version=1
    )
    view.serving_keys = [ServingKey(f.name, 0, feature_group=group) for f in _SCHEMA]
    lookups = []

    def get_feature_vector(serving_keys, return_type):
        lookups.append(serving_keys)
        return [1, 2.5]

    monkeypatch.setattr(view, "get_feature_vector", get_feature_vector)
    mock_project.get_feature_store.return_value.get_feature_view.return_value = view
    view.lookups = lookups
    return view


@pytest.mark.parametrize(
    ("entry", "expected"),
    [
        ("score=1.5", {"score": 1.5}),
        ("flag= TRUE ", {"flag": True}),
        ("flag=false", {"flag": False}),
        (
            '{"score": 2.25, "flag": "true", "id": 3}',
            {"score": 2.25, "flag": True, "id": 3},
        ),
        ('{"region": "eu,west"}', {"region": "eu,west"}),
    ],
)
def test_entry_values_take_the_declared_type_of_their_serving_key(
    lookup_view, entry, expected
):
    result = invoke("fv", "get", "view", "--entry", entry, "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"entry": expected, "vector": [1, 2.5]}
    assert lookup_view.lookups == [expected]


@pytest.mark.parametrize(
    ("entry", "message"),
    [
        ("id=abc", "id requires a bigint value"),
        ("score=x", "score requires a double value"),
        ("score=nan", "score requires a double value"),
        ("score=inf", "score requires a double value"),
        ("flag=yes", "flag requires a boolean value"),
        ("id", "Expected key=value, got 'id'"),
        ("id=1,id=2", "Empty or duplicate key 'id'"),
        ("=1", "Empty or duplicate key ''"),
        ('{"id": [1]}', "id requires a scalar key"),
        ('{"id": null}', "id requires a scalar key"),
        ('{"id": ', "Invalid JSON object"),
    ],
)
def test_an_entry_that_does_not_fit_its_serving_key_is_rejected_before_the_lookup(
    lookup_view, entry, message
):
    result = invoke("fv", "get", "view", "--entry", entry)
    assert result.exit_code == 2
    assert message in result.output
    assert lookup_view.lookups == []


def test_a_failed_online_lookup_is_a_clean_error(lookup_view, monkeypatch):
    def unreachable(**kwargs):
        raise RuntimeError("online store down")

    monkeypatch.setattr(lookup_view, "get_feature_vector", unreachable)
    result = invoke("fv", "get", "view", "--entry", "id=1")
    assert result.exit_code == 1
    assert "Lookup failed: online store down" in result.output


def test_the_vector_is_printed_without_json(lookup_view):
    result = invoke("fv", "get", "view", "--entry", "id=1")
    assert result.exit_code == 0, result.output
    assert "[1, 2.5]" in result.stderr


def test_keys_resolve_through_the_query_and_the_serving_key_group(
    mock_project, python_engine, monkeypatch
):
    """The query's group lacks `code`, so its type comes from the serving key's own group.

    A key without a group, a key of a group outside the query that lacks the feature,
    and an optional key that joins on nothing stay untyped.
    """
    queried = _group([Feature("id", type="bigint")])
    key_group = _group([Feature("id", type="bigint"), Feature("code", type="int")])
    outside = _group([Feature("id", type="bigint")], group_id=99, name="other")
    view = FeatureView(
        "view",
        Query(queried, queried.columns, "store", 67),
        featurestore_id=67,
        version=1,
    )
    view.serving_keys = [
        ServingKey("code", 0, feature_group=key_group),
        ServingKey("loose", 0, feature_group=None),
        ServingKey("ghost", 0, feature_group=outside),
        ServingKey("id", 0, feature_group=queried, required=False, join_on=None),
    ]
    monkeypatch.setattr(view, "get_feature_vector", lambda **kw: [])
    mock_project.get_feature_store.return_value.get_feature_view.return_value = view
    result = invoke(
        "fv", "get", "view", "--entry", "code=5,loose=6,ghost=7,id=8", "--json"
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["entry"] == {
        "code": 5,
        "loose": "6",
        "ghost": "7",
        "id": "8",
    }


def test_a_view_without_a_query_passes_json_values_unchanged(
    mock_project, python_engine, monkeypatch
):
    group = _group([Feature("id", type="bigint")])
    view = FeatureView(
        "view", Query(group, group.columns, "store", 67), featurestore_id=67, version=1
    )
    view.query = None
    monkeypatch.setattr(view, "get_feature_vector", lambda **kw: None)
    mock_project.get_feature_store.return_value.get_feature_view.return_value = view
    result = invoke("fv", "get", "view", "--entry", '{"id": 8, "on": true}', "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"entry": {"id": 8, "on": True}, "vector": []}


# region Resolution, listing and info


@pytest.mark.parametrize(
    ("lookup", "message"),
    [
        (
            mock.Mock(side_effect=RuntimeError("boom")),
            "Feature view 'v' not found: boom",
        ),
        (mock.Mock(return_value=None), "Feature view 'v' not found."),
    ],
)
def test_a_missing_feature_view_is_a_clean_error(mock_project, lookup, message):
    mock_project.get_feature_store.return_value.get_feature_view = lookup
    result = invoke("fv", "info", "v", "--version", "2")
    assert result.exit_code == 1
    assert message in result.output


def _transport(monkeypatch, send):
    monkeypatch.setattr(
        client,
        "_get_instance",
        lambda: SimpleNamespace(_project_id=119, _send_request=send),
    )


@pytest.mark.parametrize("wrapped", [True, False])
def test_fv_list_reads_the_expanded_rest_listing(mock_project, monkeypatch, wrapped):
    items = [
        {
            "id": 3,
            "name": "churn",
            "version": 2,
            "description": "Churn view\nmore",
            "features": [{"name": "label", "label": True}, {"name": "x"}],
        },
        {"id": 4, "name": "plain", "version": 1},
    ]
    send = mock.Mock(return_value={"items": items} if wrapped else items)
    _transport(monkeypatch, send)
    result = invoke("fv", "list", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [
        {
            "ID": 3,
            "NAME": "churn",
            "VERSION": 2,
            "LABELS": "label",
            "DESCRIPTION": "Churn view",
        },
        {"ID": 4, "NAME": "plain", "VERSION": 1, "LABELS": "-", "DESCRIPTION": ""},
    ]
    method, path = send.call_args.args
    assert (method, path) == (
        "GET",
        ["project", 119, "featurestores", 67, "featureview"],
    )
    assert send.call_args.kwargs["query_params"] == {"expand": ["features"]}


def test_fv_list_failure_is_a_clean_error(mock_project, monkeypatch):
    _transport(monkeypatch, mock.Mock(side_effect=RuntimeError("503")))
    result = invoke("fv", "list")
    assert result.exit_code == 1
    assert "Could not list feature views: 503" in result.output


def test_fv_list_of_a_store_without_id_is_empty(mock_project):
    mock_project.get_feature_store.return_value.id = None
    result = invoke("fv", "list", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == []


def test_fv_info_lists_the_source_schema(mock_project, python_engine):
    group = _group([Feature("id", type="bigint"), Feature("churned", type="boolean")])
    view = FeatureView(
        "view",
        Query(group, group.columns, "store", 67),
        featurestore_id=67,
        version=1,
        labels=["churned"],
    )
    view.schema = [
        TrainingDatasetFeature("id", "bigint"),
        TrainingDatasetFeature("churned", "boolean", label=True),
    ]
    mock_project.get_feature_store.return_value.get_feature_view.return_value = view
    with mock.patch.object(FeatureView, "get_tags", return_value={}):
        result = invoke("fv", "info", "view")
    assert result.exit_code == 0, result.output
    assert "Features (source schema):" in result.stderr
    schema = result.stdout.split("NAME")[1].splitlines()
    assert any(line.split() == ["churned", "boolean", "yes"] for line in schema)
    assert any(line.split() == ["id", "bigint"] for line in schema)


# region Create


def _fs_groups(mock_project, groups):
    fs = mock_project.get_feature_store.return_value
    fs.get_feature_group.side_effect = lambda name, version=None: groups.get(name)
    return fs


def test_fv_create_joins_resolve_each_group_and_attach_transforms(mock_project):
    base, other = mock.MagicMock(name="base"), mock.MagicMock(name="other")
    fs = _fs_groups(mock_project, {"txn": base, "users": other})
    scaler = mock.Mock(return_value="scaler(amount)")
    fs.get_transformation_function.return_value = scaler
    fs.create_feature_view.return_value = SimpleNamespace(name="v", version=3)
    result = invoke(
        "fv", "create", "v",
        "--feature-group", "txn:2",
        "--join", "users LEFT uid=user_id u_",
        "--transform", "min_max_scaler: amount ",
        "--labels", "fraud, ,",
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    assert "Created feature view v v3" in result.stderr
    fs.get_feature_group.assert_any_call("txn", version=2)
    base.select_all.return_value.join.assert_called_once_with(
        other.select_all.return_value,
        on=None,
        left_on=["uid"],
        right_on=["user_id"],
        join_type="left",
        prefix="u_",
    )
    fs.get_transformation_function.assert_called_once_with(name="min_max_scaler")
    scaler.assert_called_once_with("amount")
    kwargs = fs.create_feature_view.call_args.kwargs
    assert kwargs["labels"] == ["fraud"]
    assert kwargs["transformation_functions"] == ["scaler(amount)"]


def test_a_transformation_that_takes_no_column_is_attached_as_is(mock_project):
    fs = _fs_groups(mock_project, {"txn": mock.MagicMock()})
    fn = mock.Mock(side_effect=TypeError("not callable with a column"))
    fs.get_transformation_function.return_value = fn
    result = invoke(
        "fv", "create", "v", "--feature-group", "txn:1", "--transform", "f:c"
    )
    assert result.exit_code == 0, result.output
    assert fs.create_feature_view.call_args.kwargs["transformation_functions"] == [fn]


@pytest.mark.parametrize(
    ("args", "code", "message"),
    [
        (["--feature-group", "txn:x"], 2, "Invalid version in 'txn:x'"),
        (["--feature-group", "nope:1"], 1, "Base FG 'nope:1' not found."),
        (["--feature-group", "boom:1"], 1, "Base FG 'boom:1' not found: down"),
        (["--feature-group", "txn", "--join", "users SIDEWAYS id"], 2, "--join"),
        (["--feature-group", "txn", "--join", "nope INNER id"], 1, "Joined FG 'nope' not found."),
        (["--feature-group", "txn", "--join", "boom:1 INNER id"], 1, "Joined FG 'boom' not found: down"),
        (["--feature-group", "txn", "--transform", "nocolon"], 2, "must be 'function:column'"),
        (["--feature-group", "txn", "--transform", "gone:c"], 1, "Transformation 'gone' not found: missing"),
    ],
)  # fmt: skip
def test_fv_create_refuses_what_it_cannot_resolve(mock_project, args, code, message):
    fs = mock_project.get_feature_store.return_value

    def get_group(name, version=None):
        if name == "boom":
            raise RuntimeError("down")
        return mock.MagicMock() if name == "txn" else None

    fs.get_feature_group.side_effect = get_group
    fs.get_transformation_function.side_effect = RuntimeError("missing")
    result = invoke("fv", "create", "v", *args)
    assert result.exit_code == code, result.output
    assert message in result.output
    fs.create_feature_view.assert_not_called()


def test_fv_create_failure_is_a_clean_error(mock_project):
    fs = _fs_groups(mock_project, {"txn": mock.MagicMock()})
    fs.create_feature_view.side_effect = RuntimeError("conflict")
    result = invoke("fv", "create", "v", "--feature-group", "txn:1")
    assert result.exit_code == 1
    assert "Could not create feature view: conflict" in result.output


# region Deploy


def _deployable(mock_project, deployment):
    serving = mock_project.get_model_serving.return_value
    serving.create_feature_view_predictor.return_value.deploy.return_value = deployment
    return serving


def test_fv_deploy_reports_the_schema_and_its_unresolved_types(mock_project):
    schema = SimpleNamespace(schema_id=12, columns=["a", "b"], unresolved=["b"])
    _deployable(mock_project, SimpleNamespace(name="dep", schema=schema, schema_id=12))
    result = invoke("fv", "deploy", "view")
    assert result.exit_code == 0, result.output
    assert "as dep" in result.stderr
    assert "Deployment schema 12 with 2 field(s); unresolved types: b" in result.stderr
    assert result.stdout == ""


def test_fv_deploy_json_without_a_schema(mock_project):
    _deployable(mock_project, SimpleNamespace(name="dep", schema=None, schema_id=None))
    result = invoke("fv", "deploy", "view", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "name": "dep",
        "schema_id": None,
        "unresolved": [],
    }


def test_fv_deploy_failure_is_a_clean_error(mock_project):
    serving = mock_project.get_model_serving.return_value
    serving.create_feature_view_predictor.side_effect = RuntimeError("quota")
    result = invoke("fv", "deploy", "view")
    assert result.exit_code == 1
    assert "Deployment creation failed: quota" in result.output


# region Read and delete


def test_fv_read_failure_is_a_clean_error(mock_project):
    view = mock_project.get_feature_store.return_value.get_feature_view.return_value
    view.init_batch_scoring.side_effect = RuntimeError("no training dataset")
    result = invoke("fv", "read", "view")
    assert result.exit_code == 1
    assert "Batch read failed: no training dataset" in result.output


@pytest.fixture
def spec_view(mock_project):
    """A feature view whose methods keep the SDK's signatures."""
    view = mock.create_autospec(FeatureView, instance=True)
    view.name, view.version = "view", 2
    mock_project.get_feature_store.return_value.get_feature_view.return_value = view
    return view


@pytest.mark.parametrize(("answer", "code"), [("y\n", 0), ("n\n", 1)])
def test_fv_delete_asks_before_deleting(spec_view, answer, code):
    result = invoke("fv", "delete", "view", input=answer)
    assert result.exit_code == code, result.output
    assert "Delete feature view 'view' v2?" in result.output
    assert spec_view.delete.called is (code == 0)


def test_fv_delete_failure_is_a_clean_error(spec_view):
    spec_view.delete.side_effect = RuntimeError("in use")
    result = invoke("fv", "delete", "view", "--yes", "--force")
    assert result.exit_code == 1
    assert "Delete failed: in use" in result.output
    spec_view.delete.assert_called_once_with(force=True)


# region Tags and keywords


def test_fv_tags_render_name_value_and_added(spec_view):
    spec_view.get_tags_metadata.return_value = {
        "owner": SimpleNamespace(value={"team": "risk"}, created_on=None)
    }
    result = invoke("fv", "tags", "view", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "owner": {"value": {"team": "risk"}, "added": None}
    }


def test_fv_tag_writes_parse_json_values(spec_view):
    assert (
        invoke("fv", "add-tag", "view", "owner", "--value", '{"a": 1}').exit_code == 0
    )
    spec_view.add_tag.assert_called_once_with(name="owner", value={"a": 1})
    assert invoke("fv", "remove-tag", "view", "owner").exit_code == 0
    spec_view.delete_tag.assert_called_once_with("owner")


def test_fv_keywords_table_and_json(spec_view):
    from datetime import datetime

    spec_view.get_keywords_metadata.return_value = {
        "pii": datetime(2026, 1, 2, 3, 4, 5)
    }
    table = invoke("fv", "keywords", "view")
    assert table.exit_code == 0, table.output
    assert table.stdout.splitlines()[2].split() == ["pii", "2026-01-02", "03:04:05"]
    as_json = invoke("fv", "keywords", "view", "--json")
    assert json.loads(as_json.stdout) == {"pii": "2026-01-02 03:04:05"}


def test_fv_keyword_writes(spec_view):
    assert invoke("fv", "add-keyword", "view", "pii").exit_code == 0
    spec_view.add_keywords.assert_called_once_with(["pii"])
    assert invoke("fv", "remove-keyword", "view", "pii").exit_code == 0
    spec_view.delete_keyword.assert_called_once_with("pii")


@pytest.mark.parametrize(
    ("args", "method", "message"),
    [
        (["tags", "view"], "get_tags_metadata", "Could not read tags"),
        (["add-tag", "view", "t", "--value", "x"], "add_tag", "Could not add tag"),
        (["remove-tag", "view", "t"], "delete_tag", "Could not remove tag"),
        (["keywords", "view"], "get_keywords_metadata", "Could not read keywords"),
        (["add-keyword", "view", "k"], "add_keywords", "Could not add keyword"),
        (["remove-keyword", "view", "k"], "delete_keyword", "Could not remove keyword"),
    ],
)
def test_fv_metadata_failures_are_clean_errors(spec_view, args, method, message):
    getattr(spec_view, method).side_effect = RuntimeError("denied")
    result = invoke("fv", *args)
    assert result.exit_code == 1
    assert f"{message}: denied" in result.output


def test_fv_info_json_carries_schema_and_transformations(mock_project, python_engine):
    group = _group([Feature("amount", type="double")])
    view = FeatureView(
        "view", Query(group, group.columns, "store", 67), featurestore_id=67, version=1
    )
    view.schema = [TrainingDatasetFeature("amount", "double")]
    mock_project.get_feature_store.return_value.get_feature_view.return_value = view
    with mock.patch.object(FeatureView, "get_tags", return_value={"owner": "risk"}):
        result = invoke("fv", "info", "view", "--json")
    assert result.exit_code == 0, result.output
    info = json.loads(result.stdout)
    assert info["tags"] == {"owner": "risk"}
    assert info["features"] == [{"name": "amount", "type": "double", "label": False}]
    assert info["transformations"] == []


def test_deleting_without_a_version_refuses_when_several_exist(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.get_feature_views.side_effect = lambda name: [
        SimpleNamespace(version=1),
        SimpleNamespace(version=2),
    ]
    result = invoke("fv", "delete", "view", "--yes")
    assert result.exit_code == 1
    assert "has versions 1, 2; pass --version" in result.output
