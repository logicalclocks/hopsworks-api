"""CliRunner tests for Phase 2 mutation commands.

We patch the SDK via the shared ``mock_project`` fixture, then reach into the
mock to configure per-command behavior. The aim is coverage of the happy path
plus the most common error branches — not a Hopsworks cluster integration
test.
"""

from __future__ import annotations

import inspect
import json
from datetime import datetime
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hsfs.feature_view import FeatureView
from hsfs.serving_key import ServingKey


# --- fg delete ------------------------------------------------------------


def test_fg_delete_confirms_and_calls_sdk(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fg.name, fg.version = "txn", 1
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["fg", "delete", "txn", "--yes"])
    assert result.exit_code == 0, result.output
    fg.delete.assert_called_once_with(
        force=False, delete_feature_views=False, delete_data=True
    )


def test_fg_delete_force_leaves_feature_views(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fg.name, fg.version = "txn", 1
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["fg", "delete", "txn", "--yes", "--force"])
    assert result.exit_code == 0, result.output
    fg.delete.assert_called_once_with(
        force=True, delete_feature_views=False, delete_data=True
    )


def test_fg_delete_cascades_feature_views(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fg.name, fg.version = "txn", 1
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(
        cli, ["fg", "delete", "txn", "--yes", "--delete-feature-views"]
    )
    assert result.exit_code == 0, result.output
    fg.delete.assert_called_once_with(
        force=False, delete_feature_views=True, delete_data=True
    )


def test_fg_delete_keeps_data(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fg.name, fg.version = "txn", 1
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["fg", "delete", "txn", "--yes", "--keep-data"])
    assert result.exit_code == 0, result.output
    fg.delete.assert_called_once_with(
        force=False, delete_feature_views=False, delete_data=False
    )


def test_fg_delete_aborts_without_yes(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fg.name, fg.version = "txn", 1
    fs.get_feature_group.return_value = fg
    # Simulate the user answering "n" to the confirmation prompt.
    result = CliRunner().invoke(cli, ["fg", "delete", "txn"], input="n\n")
    assert result.exit_code != 0
    fg.delete.assert_not_called()


# --- fg append-features ---------------------------------------------------


def test_fg_append_features_parses_and_calls_sdk(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fg.name, fg.version = "txn", 1
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(
        cli,
        [
            "fg",
            "append-features",
            "txn",
            "--features",
            "score:double:Risk score,tier:string,extra:int:",
        ],
    )
    assert result.exit_code == 0, result.output
    fg.append_features.assert_called_once()
    appended = fg.append_features.call_args.args[0]
    assert [f.name for f in appended] == ["score", "tier", "extra"]
    assert [f.type for f in appended] == ["double", "string", "int"]
    # Optional per-column description: parsed when given, None when omitted
    # (no third field) or empty (a trailing colon).
    assert [f.description for f in appended] == ["Risk score", None, None]


def test_fg_append_features_rejects_bad_spec(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fg.name, fg.version = "txn", 1
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(
        cli, ["fg", "append-features", "txn", "--features", "noType"]
    )
    assert result.exit_code != 0
    fg.append_features.assert_not_called()


# --- fg keywords / add / remove -------------------------------------------


def test_fg_keywords_table(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fg.get_keywords_metadata.return_value = {"prod": datetime(2026, 3, 4, 5, 6, 7)}
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["fg", "keywords", "txn"])
    assert result.exit_code == 0, result.output
    assert "prod" in result.output
    assert "2026-03-04" in result.output
    # The semantics notice has to be visible, which is why it goes to stderr
    # rather than through the warnings module.
    assert "moved to 'hops fg tags/add-tag/remove-tag'" in result.output


def test_fg_add_keyword(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["fg", "add-keyword", "txn", "prod"])
    assert result.exit_code == 0, result.output
    fg.add_keywords.assert_called_with(["prod"])
    fg.add_tag.assert_not_called()


def test_fg_add_keyword_value_is_retired(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(
        cli, ["fg", "add-keyword", "txn", "prod", "--value", "true"]
    )
    assert result.exit_code != 0
    assert "hops fg add-tag txn prod" in result.output
    fg.add_keywords.assert_not_called()
    fg.add_tag.assert_not_called()


def test_fg_remove_keyword(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["fg", "remove-keyword", "txn", "prod"])
    assert result.exit_code == 0, result.output
    fg.delete_keyword.assert_called_with("prod")
    fg.delete_tag.assert_not_called()


# --- fg tags / add-tag / remove-tag ---------------------------------------


def test_fg_tags_table(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fg.get_tags_metadata.return_value = {
        "owner": {"value": {"team": "risk"}, "createdOn": datetime(2026, 3, 4)}
    }
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["fg", "tags", "txn"])
    assert result.exit_code == 0, result.output
    assert "owner" in result.output


def test_fg_add_tag_parses_json_value(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(
        cli, ["fg", "add-tag", "txn", "owner", "--value", '{"team": "risk"}']
    )
    assert result.exit_code == 0, result.output
    fg.add_tag.assert_called_with(name="owner", value={"team": "risk"})


def test_fg_remove_tag(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["fg", "remove-tag", "txn", "owner"])
    assert result.exit_code == 0, result.output
    fg.delete_tag.assert_called_with("owner")


# --- fg stats --------------------------------------------------------------


def test_fg_stats_compute(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["fg", "stats", "txn", "--compute"])
    assert result.exit_code == 0, result.output
    fg.compute_statistics.assert_called_once()


# --- fg search -------------------------------------------------------------


def test_fg_search_passes_vector_and_k(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fg.find_neighbors.return_value = [(0.99, [1, 2.0]), (0.80, [3, 4.0])]
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(
        cli, ["fg", "search", "docs", "--vector", "0.1,0.2,0.3", "--k", "2"]
    )
    assert result.exit_code == 0, result.output
    fg.find_neighbors.assert_called_with(embedding=[0.1, 0.2, 0.3], col=None, k=2)


def test_fg_search_rejects_bad_vector(mock_project):
    result = CliRunner().invoke(
        cli, ["fg", "search", "docs", "--vector", "not-a-number"]
    )
    assert result.exit_code != 0
    assert "vector" in result.output.lower()


# --- fg insert (synthetic) -------------------------------------------------


def test_fg_insert_generate_calls_sdk(mock_project):
    fs = mock_project.get_feature_store.return_value
    feat = mock.MagicMock()
    feat.name, feat.type = "id", "bigint"
    fg = mock.MagicMock()
    fg.name, fg.version = "txn", 1
    fg.features = [feat]
    fg.insert.return_value = (None, None)
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["fg", "insert", "txn", "--generate", "3"])
    assert result.exit_code == 0, result.output
    assert fg.insert.called
    df = fg.insert.call_args[0][0]
    assert len(df) == 3
    assert list(df.columns) == ["id"]


# --- fv create -------------------------------------------------------------


def test_fv_create_parses_joins(mock_project):
    fs = mock_project.get_feature_store.return_value
    base = mock.MagicMock()
    other = mock.MagicMock()
    query = mock.MagicMock()
    base.select_all.return_value = query
    query.join.return_value = query
    fs.get_feature_group.side_effect = lambda name, version=None: (
        base if name == "transactions" else other
    )
    created = mock.MagicMock()
    created.name, created.version = "enriched", 1
    fs.create_feature_view.return_value = created
    result = CliRunner().invoke(
        cli,
        [
            "fv",
            "create",
            "enriched",
            "--feature-group",
            "transactions",
            "--join",
            "products LEFT product_id=id p_",
        ],
    )
    assert result.exit_code == 0, result.output
    fs.create_feature_view.assert_called_once()


# --- fv get ----------------------------------------------------------------


def test_fv_get_parses_entry(mock_project):
    fs = mock_project.get_feature_store.return_value
    fv = mock.MagicMock()
    fg = mock.Mock(id=1)
    fg.get_feature.side_effect = lambda name: mock.Mock(
        type={"id": "bigint", "region": "string"}[name]
    )
    fv.query.featuregroups = [fg]
    fv.serving_keys = [
        ServingKey(name, 0, feature_group=fg) for name in ("id", "region")
    ]
    fv.get_feature_vector.return_value = [1, 2, 3]
    fs.get_feature_view.return_value = fv
    result = CliRunner().invoke(
        cli, ["--json", "fv", "get", "enriched", "--entry", "id=42,region=eu"]
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload["entry"] == {"id": 42, "region": "eu"}
    assert payload["vector"] == [1, 2, 3]


# --- fv delete -------------------------------------------------------------


def test_fv_delete_force(mock_project):
    fs = mock_project.get_feature_store.return_value
    fv = mock.MagicMock()
    fv.version = 1
    fs.get_feature_view.return_value = fv
    result = CliRunner().invoke(cli, ["fv", "delete", "enriched", "--yes", "--force"])
    assert result.exit_code == 0, result.output
    fv.delete.assert_called_with(force=True)


# --- td --------------------------------------------------------------------


def test_td_compute_without_split(mock_project):
    fs = mock_project.get_feature_store.return_value
    fv = mock.MagicMock()
    fv.create_training_data.return_value = (5, mock.MagicMock())
    fs.get_feature_view.return_value = fv
    result = CliRunner().invoke(cli, ["td", "compute", "enriched", "1"])
    assert result.exit_code == 0, result.output
    fv.create_training_data.assert_called_once()


def test_td_compute_with_split(mock_project):
    fs = mock_project.get_feature_store.return_value
    fv = mock.MagicMock()
    fv.create_train_test_split.return_value = (7, mock.MagicMock())
    fs.get_feature_view.return_value = fv
    result = CliRunner().invoke(
        cli, ["td", "compute", "enriched", "1", "--split", "train:0.8,test:0.2"]
    )
    assert result.exit_code == 0, result.output
    fv.create_train_test_split.assert_called_once()
    # The method raises on a keyword it does not declare.
    declared = inspect.signature(FeatureView.create_train_test_split).parameters
    assert set(fv.create_train_test_split.call_args.kwargs) <= set(declared) - {
        "kwargs"
    }


def test_td_compute_with_split_refuses_a_time_window(mock_project):
    fs = mock_project.get_feature_store.return_value
    fv = mock.MagicMock()
    fs.get_feature_view.return_value = fv
    result = CliRunner().invoke(
        cli,
        [
            "td",
            "compute",
            "enriched",
            "1",
            "--split",
            "train:0.8,test:0.2",
            "--start-time",
            "2024-01-01",
        ],
    )
    assert result.exit_code == 2, result.output
    assert "cannot be used with --split" in result.output
    fv.create_train_test_split.assert_not_called()


# --- model register --------------------------------------------------------


def test_model_register_uses_framework_section(mock_project, tmp_path):
    # Stage a fake artifact.
    artifact = tmp_path / "model.pkl"
    artifact.write_bytes(b"\x00")
    mr = mock.MagicMock()
    model = mock.MagicMock()
    model.name, model.version = "fraud", 1
    mr.sklearn.create_model.return_value = model
    mock_project.get_model_registry.return_value = mr
    result = CliRunner().invoke(
        cli,
        [
            "model",
            "register",
            "fraud",
            str(artifact),
            "--framework",
            "sklearn",
            "--metrics",
            "accuracy=0.95",
        ],
    )
    assert result.exit_code == 0, result.output
    mr.sklearn.create_model.assert_called_once()
    kwargs = mr.sklearn.create_model.call_args.kwargs
    assert kwargs["name"] == "fraud"
    assert kwargs["metrics"] == {"accuracy": 0.95}
    model.save.assert_called_with(str(artifact))


def test_model_register_rejects_unknown_framework(mock_project, tmp_path):
    artifact = tmp_path / "m.pkl"
    artifact.write_bytes(b"\x00")
    result = CliRunner().invoke(
        cli, ["model", "register", "x", str(artifact), "--framework", "zebra"]
    )
    assert result.exit_code != 0


# --- model download / delete ----------------------------------------------


def test_model_download(mock_project):
    mr = mock.MagicMock()
    model = mock.MagicMock()
    model.download.return_value = "/tmp/fraud_v1"
    mr.get_model.return_value = model
    mock_project.get_model_registry.return_value = mr
    result = CliRunner().invoke(
        cli, ["model", "download", "fraud", "--version", "1", "--output", "/tmp/out"]
    )
    assert result.exit_code == 0, result.output
    model.download.assert_called_with(local_path="/tmp/out")


def test_model_delete_requires_version(mock_project):
    result = CliRunner().invoke(cli, ["model", "delete", "fraud"])
    assert result.exit_code != 0


# --- transformation list ---------------------------------------------------


def test_transformation_list(mock_project):
    from hsfs.builtin_transformations import min_max_scaler
    from hsfs.transformation_function import TransformationFunction

    fs = mock_project.get_feature_store.return_value
    fs.get_transformation_functions.return_value = [
        TransformationFunction(
            featurestore_id=67, hopsworks_udf=min_max_scaler, version=2, id=1
        )
    ]
    result = CliRunner().invoke(cli, ["transformation", "list"])
    assert result.exit_code == 0, result.output
    assert "min_max_scaler" in result.output
    assert "double" in result.output


# --- transformation create (file parsing) ----------------------------------


def test_transformation_create_from_file(mock_project, tmp_path):
    src = tmp_path / "scaler.py"
    src.write_text(
        "from hsfs.hopsworks_udf import udf\n\n"
        "@udf(float)\n"
        "def double_it(x):\n"
        "    return x * 2\n"
    )
    fs = mock_project.get_feature_store.return_value
    created_tf = mock.MagicMock()
    created_tf.version = 1
    fs.create_transformation_function.return_value = created_tf
    # Patch the @udf decorator so it returns a callable without hitting hsfs
    # decorator internals that require a live connection.
    with mock.patch("hsfs.hopsworks_udf.udf", return_value=lambda fn: fn):
        result = CliRunner().invoke(
            cli, ["transformation", "create", "--file", str(src)]
        )
    assert result.exit_code == 0, result.output
    fs.create_transformation_function.assert_called_once()


def test_transformation_create_rejects_no_source(mock_project):
    result = CliRunner().invoke(cli, ["transformation", "create"])
    assert result.exit_code != 0


@pytest.mark.parametrize(
    "src",
    [
        "def no_decorator(x): return x",
        "from hsfs.hopsworks_udf import udf\n\n@udf(float)\ndef a(x): return x\n@udf(float)\ndef b(x): return x\n",
    ],
)
def test_transformation_create_validates_single_udf(mock_project, tmp_path, src):
    f = tmp_path / "bad.py"
    f.write_text(src)
    result = CliRunner().invoke(cli, ["transformation", "create", "--file", str(f)])
    assert result.exit_code != 0
