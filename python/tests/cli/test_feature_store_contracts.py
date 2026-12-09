"""CLI contracts across feature-store discovery, writes and data rendering."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest import mock

import pandas as pd
import pyarrow as pa
import pytest
from click.testing import CliRunner
from hopsworks.cli.commands import context, fg
from hopsworks.cli.main import cli
from hsfs import engine
from hsfs.core.delta_engine import DeltaEngine
from hsfs.core.feature_store_api import FeatureStoreApi
from hsfs.engine import python as python_engine
from hsfs.feature import Feature
from hsfs.feature_group import FeatureGroup


def test_fg_list_includes_shared_stores(mock_project, monkeypatch):
    own = mock_project.get_feature_store.return_value
    own.get_feature_groups.return_value = []
    shared = mock.Mock(id=2)
    shared.name = "shared_featurestore"
    shared.get_feature_groups.return_value = [
        SimpleNamespace(id=9, name="orders", version=1, online_enabled=False)
    ]
    monkeypatch.setattr(FeatureStoreApi, "_get_all", lambda self: [own, shared])
    result = CliRunner().invoke(cli, ["--json", "fg", "list"])
    assert result.exit_code == 0, result.output
    assert [(row["NAME"], row["STORE"]) for row in json.loads(result.stdout)] == [
        ("orders", "shared_featurestore")
    ]


def _insert_online(monkeypatch, online_enabled: bool):
    """Run `hops fg insert --online` with the Kafka and Delta writers faked.

    Returns the result, the Kafka writer mock and the Delta engine mock.
    """
    group = FeatureGroup(
        name="events",
        version=1,
        featurestore_id=8,
        featurestore_name="demo",
        id=7,
        features=[Feature("id", "bigint", primary=True)],
        online_enabled=online_enabled,
    )
    monkeypatch.setattr(fg, "_get_fg", lambda *args: group)
    executor = python_engine.Engine()
    monkeypatch.setattr(engine, "_get_instance", lambda: executor)
    monkeypatch.setattr(
        group._great_expectation_engine, "_validate", lambda **kwargs: None
    )
    delta = mock.create_autospec(DeltaEngine, instance=True)
    monkeypatch.setattr(
        python_engine.delta_engine, "DeltaEngine", lambda **kwargs: delta
    )

    def write_to_kafka(*args, **kwargs):
        print("Writing batch")

    online_write = mock.Mock(side_effect=write_to_kafka)
    monkeypatch.setattr(executor, "_write_dataframe_kafka", online_write)
    result = CliRunner().invoke(
        cli,
        ["--json", "fg", "insert", "events", "--version", "1", "--online"],
        input='[{"id":7}]',
    )
    return result, online_write, delta


def test_online_insert_writes_only_the_online_store(monkeypatch):
    result, online_write, delta = _insert_online(monkeypatch, online_enabled=True)
    assert result.exit_code == 0, result.output
    online_write.assert_called_once()
    delta._save_delta_fg.assert_not_called()
    assert json.loads(result.stdout)["rows"] == 1
    assert "Writing batch" in result.stderr


def test_online_insert_into_an_offline_group_writes_nothing(monkeypatch):
    result, online_write, delta = _insert_online(monkeypatch, online_enabled=False)
    assert result.exit_code == 1, result.output
    online_write.assert_not_called()
    delta._save_delta_fg.assert_not_called()


def test_fg_preview_preserves_vectors_and_missing_numbers(monkeypatch):
    table = pa.table({"value": [1.0, None], "embedding": [[1.0, 3.0], [5.0, 7.0]]})
    group = mock.Mock()
    group.select_all.return_value.show.return_value = table.to_pandas()
    monkeypatch.setattr(fg, "_get_fg", lambda *args: group)
    result = CliRunner().invoke(cli, ["--json", "fg", "preview", "events"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == table.to_pylist()


def _fraud_view(monkeypatch) -> dict:
    """Make the store hold one feature view, fraud, whose feature metadata marks is_fraud a label."""
    view = {
        "name": "fraud",
        "version": 1,
        "features": [
            {"name": "amount", "label": False},
            {"name": "is_fraud", "label": True},
        ],
    }
    monkeypatch.setattr(context.fv_cmd, "_list_feature_views", lambda store: [view])
    monkeypatch.setattr(context.model_cmd, "_list_models", lambda project: [])
    return view


def test_context_reports_labels_from_feature_metadata(mock_project, monkeypatch):
    view = _fraud_view(monkeypatch)
    result = CliRunner().invoke(cli, ["context"])
    assert result.exit_code == 0, result.output
    assert "Labels: is_fraud" in result.stdout
    assert "labels" not in view


def test_context_reports_labels_from_feature_metadata_as_json(
    mock_project, monkeypatch
):
    view = _fraud_view(monkeypatch)
    result = CliRunner().invoke(cli, ["--json", "context"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["feature_views"][0]["labels"] == ["is_fraud"]
    assert "labels" not in view


ROOT_VALUE = "import math\n\n@udf(float)\ndef root_value(x):\n    return math.sqrt(x)\n"


def _assert_the_registered_source_runs(fs) -> None:
    """Run the registered source in a fresh namespace, as a worker acquiring it would."""
    udf = fs.create_transformation_function.call_args.kwargs["transformation_function"]
    assert udf.function_name == "root_value"
    namespace = {"udf": lambda *args: lambda f: f}
    exec(udf.to_dict()["sourceCode"], namespace)
    assert namespace["root_value"](9) == 3.0
    fs.create_transformation_function.return_value.save.assert_called_once_with()


def test_inline_transformation_captures_its_source(fs):
    result = CliRunner().invoke(cli, ["transformation", "create", "--code", ROOT_VALUE])
    assert result.exit_code == 0, result.output
    _assert_the_registered_source_runs(fs)


def test_transformation_from_a_file_captures_its_source(fs, tmp_path):
    path = tmp_path / "transform.py"
    path.write_text(ROOT_VALUE)
    result = CliRunner().invoke(cli, ["transformation", "create", "--file", str(path)])
    assert result.exit_code == 0, result.output
    _assert_the_registered_source_runs(fs)


LARGE_IDS = [2**53, 2**53 + 1]


def _preview_large_ids(monkeypatch, *options: str):
    """Run `hops fg preview` on a group whose ids exceed a double's exact range, and which prints progress."""
    group = mock.Mock()

    def show(n, online=False):
        print("Reading feature group")
        return pd.DataFrame({"id": LARGE_IDS, "score": [0.2, 0.3]})

    group.select_all.return_value.show.side_effect = show
    monkeypatch.setattr(fg, "_get_fg", lambda *args: group)
    return CliRunner().invoke(cli, [*options, "fg", "preview", "events"])


def test_fg_preview_preserves_large_ids(monkeypatch):
    result = _preview_large_ids(monkeypatch)
    assert result.exit_code == 0, result.output
    assert str(LARGE_IDS[1]) in result.stdout


def test_fg_preview_as_json_preserves_large_ids_and_separates_progress(monkeypatch):
    result = _preview_large_ids(monkeypatch, "--json")
    assert result.exit_code == 0, result.output
    assert [row["id"] for row in json.loads(result.stdout)] == LARGE_IDS
    assert "Reading feature group" in result.stderr


def _preview_rows(monkeypatch, n: str):
    """Run `hops --json fg preview events --n <n>`, and return the result and the group."""
    group = mock.Mock()
    group.features = [SimpleNamespace(name="id")]
    monkeypatch.setattr(fg, "_get_fg", lambda *args: group)
    result = CliRunner().invoke(cli, ["--json", "fg", "preview", "events", "--n", n])
    return result, group


def test_an_empty_fg_preview_never_reads_data(monkeypatch):
    result, group = _preview_rows(monkeypatch, "0")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == []
    group.select_all.return_value.show.assert_not_called()


def test_an_invalid_fg_preview_never_reads_data(monkeypatch):
    result, group = _preview_rows(monkeypatch, "-1")
    assert result.exit_code == 2, result.output
    group.select_all.return_value.show.assert_not_called()


@pytest.mark.parametrize(
    "order", [[0, 1], [1, 0]], ids=["sales-first", "billing-first"]
)
def test_ambiguous_shared_feature_group_writes_require_a_store(
    mock_project, monkeypatch, order
):
    own = mock_project.get_feature_store.return_value
    own.get_feature_group.return_value = None
    stores = [mock.Mock(id=n) for n in (71, 72)]
    for store, name in zip(stores, ("sales_store", "billing_store"), strict=True):
        store.name = name
        store.get_feature_group.return_value = mock.Mock(version=1)
        store._get_feature_group_in_store.return_value = (
            store.get_feature_group.return_value
        )
        store.get_feature_groups.return_value = [store.get_feature_group.return_value]
    monkeypatch.setattr(
        FeatureStoreApi, "_get_all", lambda self: [stores[i] for i in order]
    )
    command = ["delete", "orders", "--version", "1", "--yes"]
    runner = CliRunner()
    result = runner.invoke(cli, ["fg", *command])
    assert result.exit_code == 1
    assert "billing_store, sales_store" in result.output
    for store in stores:
        store.get_feature_group.return_value.delete.assert_not_called()

    result = runner.invoke(cli, ["fg", "--featurestore", "sales_store", *command])
    assert result.exit_code == 0, result.output
    stores[0].get_feature_group.return_value.delete.assert_called_once()
    stores[1].get_feature_group.return_value.delete.assert_not_called()
