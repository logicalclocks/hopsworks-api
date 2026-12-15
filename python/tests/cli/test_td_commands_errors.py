"""`hops td`: listing, split parsing, deletion, keywords and the errors of each command."""

from __future__ import annotations

import json
from datetime import datetime
from types import SimpleNamespace
from unittest import mock

import pandas as pd
import pytest
from hsfs.feature_view import FeatureView
from hsfs.training_dataset_split import TrainingDatasetSplit

from tests.cli.helpers import invoke


@pytest.fixture
def view(mock_project):
    """A feature view whose methods keep the SDK's signatures."""
    fv = mock.create_autospec(FeatureView, instance=True)
    fv.name, fv.version = "view", 1
    mock_project.get_feature_store.return_value.get_feature_view.return_value = fv
    return fv


@pytest.mark.parametrize(
    ("unit", "int96"), [("ms", False), ("us", False), ("ns", False), ("ns", True)]
)
def test_parquet_export_preserves_timestamp_maps_from_materialized_data(
    view, tmp_path, unit, int96
):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from hsfs.engine.python import Engine

    tick = {"ms": 1773730800123, "us": 1773730800123456, "ns": 1773730800123456789}[
        unit
    ]
    dtype = pa.map_(pa.string(), pa.timestamp(unit))
    values = pa.array([[("visited", tick)], [], None], dtype)
    source = tmp_path / "input.parquet"
    destination = tmp_path / "output.parquet"
    pq.write_table(
        pa.table({"clocks": values}), source, use_deprecated_int96_timestamps=int96
    )

    def read(**kwargs):
        return Engine._read_pandas(None, "parquet", source), None

    view.get_training_data.side_effect = read
    view.get_training_dataset_schema.return_value = [
        SimpleNamespace(name="clocks", type="map<string,timestamp>")
    ]
    result = invoke(
        "td", "read", "view", "1", "--td-version", "1", "--output", str(destination)
    )
    assert result.exit_code == 0, result.output
    assert pq.read_table(destination).column("clocks").combine_chunks().equals(values)
    assert len(pd.read_parquet(destination)) == 3
    pd.testing.assert_frame_equal(read()[0], pd.read_parquet(source))


def test_split_parquet_export_keeps_flight_map_units_and_pandas_label_dtype(
    view, tmp_path
):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from hsfs.core.arrow_flight_client import ArrowFlightClient

    client = mock.Mock()
    client._get_flight_info.return_value.endpoints = [SimpleNamespace(ticket=b"test")]
    dtype = pa.map_(pa.string(), pa.timestamp("ns"))
    table = pa.table({"clocks": pa.array([None, []], dtype)})
    client._connection.do_get.return_value = table.to_reader()
    labels = pd.DataFrame({"label": pd.Series([1, None], dtype="Int64")})

    def read(*args, **kwargs):
        features = ArrowFlightClient._get_dataset(client, "test", timeout=1, headers=[])
        return features, labels

    view._get_training_data_split.side_effect = read
    view.get_training_dataset_schema.return_value = [
        SimpleNamespace(name="clocks", type="map<string,timestamp>")
    ]
    destination = tmp_path / "split.parquet"
    result = invoke(
        "td",
        "read",
        "view",
        "1",
        "--td-version",
        "1",
        "--split",
        "train",
        "--output",
        str(destination),
    )
    assert result.exit_code == 0, result.output
    assert pq.read_table(destination).column("clocks").equals(table.column("clocks"))
    pd.testing.assert_series_equal(
        pd.read_parquet(destination)["label"], labels["label"]
    )


def test_td_list_shows_each_split_with_its_share(view):
    view.get_training_datasets.return_value = [
        SimpleNamespace(
            version=1,
            data_format="parquet",
            coalesce=False,
            splits=[
                TrainingDatasetSplit("train", "RANDOM_SPLIT", percentage=0.8),
                TrainingDatasetSplit("test", "RANDOM_SPLIT", percentage=0.2),
                SimpleNamespace(name="holdout"),
            ],
        ),
        SimpleNamespace(version=2, data_format="csv", coalesce=True, splits=[]),
    ]
    result = invoke("td", "list", "view", "--json")
    assert result.exit_code == 0, result.output
    assert [row["SPLITS"] for row in json.loads(result.stdout)] == [
        "train:0.8/test:0.2/holdout",
        "-",
    ]


@pytest.mark.parametrize(
    ("lookup", "message"),
    [
        (
            mock.Mock(side_effect=RuntimeError("boom")),
            "Feature view 'view' not found: boom",
        ),
        (mock.Mock(return_value=None), "Feature view 'view' not found."),
    ],
)
@pytest.mark.parametrize(
    "command",
    [
        ["list", "view", "1"],
        ["read", "view", "1", "--td-version", "1"],
        ["keywords", "view", "1", "--fv-version", "1"],
    ],
)
def test_a_missing_feature_view_is_a_clean_error(
    mock_project, lookup, message, command
):
    mock_project.get_feature_store.return_value.get_feature_view = lookup
    result = invoke("td", *command)
    assert result.exit_code == 1
    assert message in result.output


def test_removing_a_keyword_without_a_feature_view_version_refuses_when_several_exist(
    mock_project,
):
    fs = mock_project.get_feature_store.return_value
    fs.get_feature_views.side_effect = lambda name: [
        SimpleNamespace(version=1),
        SimpleNamespace(version=2),
    ]
    result = invoke("td", "remove-keyword", "view", "1", "pii")
    assert result.exit_code == 1
    assert "has versions 1, 2; pass --version" in result.output


@pytest.mark.parametrize(
    ("args", "method", "message"),
    [
        (["list", "view"], "get_training_datasets", "Could not list training datasets"),
        (["compute", "view", "1"], "create_training_data", "Could not materialize training data"),
        (["read", "view", "1", "--td-version", "1"], "get_training_data", "Could not read training data"),
        (["delete", "view", "1", "--yes"], "delete_all_training_datasets", "Delete failed"),
        (["keywords", "view", "1"], "get_training_dataset_keywords_metadata", "Could not read keywords"),
        (["add-keyword", "view", "1", "pii"], "add_training_dataset_keywords", "Could not add keyword"),
        (["remove-keyword", "view", "1", "pii"], "delete_training_dataset_keyword", "Could not remove keyword"),
    ],
)  # fmt: skip
def test_sdk_failures_are_clean_errors(view, args, method, message):
    getattr(view, method).side_effect = RuntimeError("denied")
    result = invoke("td", *args)
    assert result.exit_code == 1
    assert f"{message}: denied" in result.output


@pytest.mark.parametrize(
    ("args", "target", "deleted"),
    [
        ([], "ALL versions", "delete_all_training_datasets"),
        (["--td-version", "3"], "v3", "delete_training_dataset"),
    ],
)
def test_td_delete_names_what_it_deletes_before_asking(view, args, target, deleted):
    result = invoke("td", "delete", "view", "1", *args, input="y\n")
    assert result.exit_code == 0, result.output
    assert f"Delete training dataset {target} for view v1?" in result.output
    assert getattr(view, deleted).called
    if args:
        view.delete_training_dataset.assert_called_once_with(training_dataset_version=3)


@pytest.mark.parametrize("flag", ["--yes", "--json"])
def test_td_delete_refuses_version_0_which_the_sdk_reads_as_every_version(view, flag):
    args = ["td", "delete", "view", "1", "--td-version", "0"]
    result = invoke(*(["--json", *args] if flag == "--json" else [*args, flag]))
    assert result.exit_code == 2
    assert "--td-version" in result.output
    view.delete_training_dataset.assert_not_called()
    view.delete_all_training_datasets.assert_not_called()


def test_td_delete_declined_deletes_nothing(view):
    result = invoke("td", "delete", "view", "1", input="n\n")
    assert result.exit_code == 1
    view.delete_all_training_datasets.assert_not_called()


def test_td_keywords_table_and_json(view):
    view.get_training_dataset_keywords_metadata.return_value = {
        "pii": datetime(2026, 1, 2, 3, 4, 5)
    }
    table = invoke("td", "keywords", "view", "4")
    assert table.exit_code == 0, table.output
    assert table.stdout.splitlines()[2].split() == ["pii", "2026-01-02", "03:04:05"]
    view.get_training_dataset_keywords_metadata.assert_called_with(4)
    as_json = invoke("td", "keywords", "view", "4", "--json")
    assert json.loads(as_json.stdout) == {"pii": "2026-01-02 03:04:05"}


def test_td_keyword_writes(view):
    added = invoke("td", "add-keyword", "view", "4", "pii")
    assert added.exit_code == 0, added.output
    assert "Added keyword 'pii' to view td v4" in added.stderr
    view.add_training_dataset_keywords.assert_called_once_with(4, ["pii"])
    removed = invoke("td", "remove-keyword", "view", "4", "pii", "--fv-version", "1")
    assert removed.exit_code == 0, removed.output
    view.delete_training_dataset_keyword.assert_called_once_with(4, "pii")


def test_td_read_of_a_split_surfaces_an_unrelated_value_error(view):
    view._get_training_data_split.side_effect = ValueError("corrupt split")
    result = invoke("td", "read", "view", "1", "--td-version", "1", "--split", "test")
    assert result.exit_code == 1
    assert "Could not read training data: corrupt split" in result.output
    view.get_train_validation_test_split.assert_not_called()


def test_td_read_without_labels_shows_the_features_only(view):
    view.get_training_data.return_value = (pd.DataFrame({"x": [1, 2]}), None)
    result = invoke(
        "td", "read", "view", "1", "--td-version", "1", "--n", "1", "--json"
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [{"x": 1}]


@pytest.mark.parametrize("limit", [0, 2])
def test_td_preview_limits_aligned_features_and_labels_but_export_keeps_all_rows(
    view, tmp_path, limit
):
    index = [91, 4, 17]
    features = pd.DataFrame({"value": [7, 9, 3]}, index=index)
    labels = pd.DataFrame(
        {"label": pd.array([None, 2**53 + 1, 5], dtype="Int64")}, index=index
    )
    view.get_training_data.return_value = features, labels
    args = ("td", "read", "v", "1", "--td-version", "2", "--n", str(limit))
    rows = [
        {"value": 7, "label": None},
        {"value": 9, "label": 2**53 + 1},
        {"value": 3, "label": 5},
    ]
    preview = invoke(*args, "--json")
    assert preview.exit_code == 0, preview.output
    assert json.loads(preview.stdout) == rows[:limit]

    path = tmp_path / "training.json"
    exported = invoke(*args, "--output", str(path))
    assert exported.exit_code == 0, exported.output
    assert json.loads(path.read_text()) == rows


@pytest.mark.parametrize(
    ("split", "message"),
    [
        ("train:0.8,holdout:0.2", "Invalid or duplicate split 'holdout'"),
        ("train:0.5,train:0.5", "Invalid or duplicate split 'train'"),
        ("train:abc", "Invalid split ratio 'abc'"),
        ("train:1.2", "with positive ratios totaling 1"),
        ("validation:0.2", "with positive ratios totaling 1"),
        ("train:0.5,test:0.3", "with positive ratios totaling 1"),
    ],
)
def test_an_invalid_split_is_rejected_before_resolving_the_view(view, split, message):
    result = invoke("td", "compute", "view", "1", "--split", split)
    assert result.exit_code == 2
    assert message in result.output
    view.create_train_test_split.assert_not_called()


@pytest.mark.parametrize(
    ("split", "expected"),
    [
        ("train:0.75", {"train": 0.75, "test": 0.25}),
        ("test:0.25", {"test": 0.25, "train": 0.75}),
    ],
)
def test_a_split_fills_in_its_missing_side(view, split, expected):
    view.create_train_test_split.return_value = (5, None)
    result = invoke("td", "compute", "view", "1", "--split", split, "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["splits"] == pytest.approx(expected)
    view.create_train_test_split.assert_called_once_with(
        test_size=pytest.approx(0.25), description="", data_format="parquet"
    )


def test_td_preview_aligns_labels_when_their_index_order_differs(view):
    features = pd.DataFrame({"x": [1, 2, 3]}, index=[4, 9, 8])
    labels = pd.DataFrame({"y": [10, 20, 30]}, index=[8, 4, 9])
    view.get_training_data.return_value = features, labels
    result = invoke("td", "read", "v", "1", "--td-version", "2", "--n", "1", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [{"x": 1, "y": 20}]


def test_td_preview_keeps_datetime_order_when_only_the_first_index_matches(view):
    features = pd.DataFrame(
        {"x": [30, 10]}, index=pd.to_datetime(["2025-03-01", "2025-01-01"])
    )
    labels = pd.DataFrame(
        {"y": [3, 2]}, index=pd.to_datetime(["2025-03-01", "2025-02-01"])
    )
    view.get_training_data.return_value = features, labels
    result = invoke("td", "read", "v", "1", "--td-version", "2", "--n", "1", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [{"x": 10, "y": None}]
