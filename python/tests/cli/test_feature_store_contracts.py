"""CLI contracts across feature-store discovery, writes and data rendering."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.commands import context, fg
from hopsworks.cli.main import cli
from hsfs.core.feature_store_api import FeatureStoreApi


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


@pytest.mark.parametrize("online_enabled", [True, False])
def test_online_insert_never_writes_delta(monkeypatch, online_enabled):
    from hsfs import engine
    from hsfs.core.delta_engine import DeltaEngine
    from hsfs.engine import python as python_engine
    from hsfs.feature import Feature
    from hsfs.feature_group import FeatureGroup

    group = FeatureGroup(
        "events",
        1,
        8,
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
    online_write = mock.Mock(side_effect=lambda *args, **kwargs: print("Writing batch"))
    monkeypatch.setattr(executor, "_write_dataframe_kafka", online_write)
    result = CliRunner().invoke(
        cli,
        ["--json", "fg", "insert", "events", "--version", "1", "--online"],
        input='[{"id":7}]',
    )
    assert result.exit_code == (0 if online_enabled else 1), result.output
    assert online_write.call_count == int(online_enabled)
    delta._save_delta_fg.assert_not_called()
    if online_enabled:
        assert json.loads(result.stdout)["rows"] == 1
        assert "Writing batch" in result.stderr


def test_fg_preview_preserves_vectors_and_missing_numbers(monkeypatch):
    import pyarrow as pa

    table = pa.table({"value": [1.0, None], "embedding": [[1.0, 3.0], [5.0, 7.0]]})
    group = mock.Mock()
    group.select_all.return_value.show.return_value = table.to_pandas()
    monkeypatch.setattr(fg, "_get_fg", lambda *args: group)
    result = CliRunner().invoke(cli, ["--json", "fg", "preview", "events"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == table.to_pylist()


@pytest.mark.parametrize("options", [[], ["--json"]])
def test_context_reports_labels_from_feature_metadata(
    mock_project, monkeypatch, options
):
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
    result = CliRunner().invoke(cli, [*options, "context"])
    assert result.exit_code == 0, result.output
    if options:
        assert json.loads(result.stdout)["feature_views"][0]["labels"] == ["is_fraud"]
    else:
        assert "Labels: is_fraud" in result.stdout
    assert "labels" not in view


@pytest.mark.parametrize("use_file", [False, True])
def test_inline_transformation_can_capture_its_source(mock_project, tmp_path, use_file):
    fs = mock_project.get_feature_store.return_value
    source = "import math\n\n@udf(float)\ndef root_value(x):\n    return math.sqrt(x)\n"
    if use_file:
        path = tmp_path / "transform.py"
        path.write_text(source)
        args = ["--file", str(path)]
    else:
        args = ["--code", source]
    result = CliRunner().invoke(cli, ["transformation", "create", *args])
    assert result.exit_code == 0, result.output
    udf = fs.create_transformation_function.call_args.kwargs["transformation_function"]
    assert udf.function_name == "root_value"
    # Run the registered source in a fresh namespace, as a worker acquiring it would.
    namespace = {"udf": lambda *args: lambda f: f}
    exec(udf.to_dict()["sourceCode"], namespace)
    assert namespace["root_value"](9) == 3.0
    fs.create_transformation_function.return_value.save.assert_called_once_with()


@pytest.mark.parametrize("options", [[], ["--json"]])
def test_fg_preview_preserves_large_ids_and_separates_progress(monkeypatch, options):
    import pandas as pd

    ids = [2**53, 2**53 + 1]
    group = mock.Mock()

    def show(n, online=False):
        print("Reading feature group")
        return pd.DataFrame({"id": ids, "score": [0.2, 0.3]})

    group.select_all.return_value.show.side_effect = show
    monkeypatch.setattr(fg, "_get_fg", lambda *args: group)
    result = CliRunner().invoke(cli, [*options, "fg", "preview", "events"])
    assert result.exit_code == 0, result.output
    if options:
        assert [row["id"] for row in json.loads(result.stdout)] == ids
        assert "Reading feature group" in result.stderr
    else:
        assert str(ids[1]) in result.stdout


@pytest.mark.parametrize("n", ["0", "-1"])
def test_empty_or_invalid_fg_preview_never_reads_data(monkeypatch, n):
    group = mock.Mock()
    group.features = [SimpleNamespace(name="id")]
    monkeypatch.setattr(fg, "_get_fg", lambda *args: group)
    result = CliRunner().invoke(cli, ["--json", "fg", "preview", "events", "--n", n])
    if n == "0":
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout) == []
    else:
        assert result.exit_code == 2, result.output
    group.select_all.return_value.show.assert_not_called()


@pytest.mark.parametrize("reverse", [False, True])
def test_ambiguous_shared_feature_group_writes_require_a_store(
    mock_project, monkeypatch, reverse
):
    own = mock_project.get_feature_store.return_value
    own.get_feature_group.return_value = None
    stores = [mock.Mock(id=n) for n in (71, 72)]
    for store, name in zip(stores, ("sales_store", "billing_store"), strict=True):
        store.name = name
        store.get_feature_group.return_value = mock.Mock(version=1)
        store.get_feature_groups.return_value = [store.get_feature_group.return_value]
    monkeypatch.setattr(
        FeatureStoreApi,
        "_get_all",
        lambda self: list(reversed(stores)) if reverse else stores,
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
