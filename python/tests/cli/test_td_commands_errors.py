"""`hops td`: listing, split parsing, deletion, keywords and the errors of each command."""

from __future__ import annotations

import json
from datetime import datetime
from types import SimpleNamespace
from unittest import mock

import pandas as pd
import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hsfs.feature_view import FeatureView
from hsfs.training_dataset_split import TrainingDatasetSplit


def invoke(*args, input=None):
    return CliRunner().invoke(cli, list(args), input=input)


@pytest.fixture
def view(mock_project):
    """A feature view whose methods keep the SDK's signatures."""
    fv = mock.create_autospec(FeatureView, instance=True)
    fv.name, fv.version = "view", 1
    mock_project.get_feature_store.return_value.get_feature_view.return_value = fv
    return fv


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


def test_deleting_without_a_feature_view_version_refuses_when_several_exist(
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
    view.get_train_test_split.side_effect = ValueError("corrupt split")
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
