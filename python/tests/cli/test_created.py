"""CliRunner tests: list and info carry when each asset was created (HABLE key in the PR).

The objects are parsed from the JSON Hopsworks returns (shapes read on a live cluster), so the
SDK's own parsing runs; only the session is faked, as elsewhere in tests/cli.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli import output
from hopsworks.cli.commands.job import _ts_label, _ts_or_none
from hopsworks.cli.main import cli
from hsfs.feature_group import FeatureGroup, SpineGroup
from hsfs.feature_view import FeatureView
from hsfs.training_dataset import TrainingDataset
from hsml.model import Model


FG_CREATED = "2026-11-24T21:12:48.000Z"
FV_CREATED = "2026-11-24T21:12:38.000Z"
TD_CREATED = "2026-11-24T21:12:39.000Z"
MODEL_CREATED_MS = 1795554733000
DEPLOYMENT_CREATED = "2026-11-24T21:12:28.000Z"


@pytest.fixture(autouse=True)
def _table_mode(monkeypatch):
    # --json sets a module flag; monkeypatch puts it back after each test.
    monkeypatch.setattr(output, "JSON_MODE", False)


@pytest.mark.parametrize(
    "value, label",
    [
        (FG_CREATED, "2026-11-24T21:12:48Z"),
        ("2026-11-24T22:12:48+01:00", "2026-11-24T21:12:48Z"),
        (MODEL_CREATED_MS, "2026-11-24T21:12:13Z"),
        (1795554733, "2026-11-24T21:12:13Z"),
        ("2026-11-24 21:12:48", "2026-11-24 21:12:48"),
        ("not a time", "not a time"),
        (None, "-"),
    ],
)
def test_a_time_is_shown_in_utc_or_as_sent(value, label):
    assert _ts_label(value) == label
    assert _ts_or_none(value) == (None if label == "-" else label)


def _fg():
    return FeatureGroup.from_response_json(
        {
            "type": "cachedFeaturegroupDTO",
            "id": 17,
            "name": "orders",
            "version": 1,
            "featurestoreId": 67,
            "featurestoreName": "demo_featurestore",
            "created": FG_CREATED,
            "onlineEnabled": False,
            "timeTravelFormat": "DELTA",
            "location": "hopsfs://x/orders_1",
        }
    )


def test_the_sdk_keeps_created_on_every_asset():
    assert _fg().created == FG_CREATED
    spine = SpineGroup.from_response_json(
        {"type": "spineFeaturegroupDTO", "id": 3, "name": "s", "version": 1, "featurestoreId": 67, "created": FG_CREATED}
    )
    assert spine.created == FG_CREATED
    assert _fv().created == FV_CREATED
    assert _tds()[0].created == TD_CREATED


def test_fg_list_and_info_show_created(mock_project):
    fs = mock.MagicMock(name="FeatureStore")
    fs.name = "demo_featurestore"
    fs.get_feature_groups.return_value = [_fg()]
    with mock.patch("hopsworks.cli.session.get_accessible_feature_stores", return_value=[fs]):
        table = CliRunner().invoke(cli, ["fg", "list"])
        listed = CliRunner().invoke(cli, ["--json", "fg", "list"])
    assert table.exit_code == 0, table.output
    assert re.search(r"CREATED", table.output) and "2026-11-24T21:12:48Z" in table.output
    assert listed.exit_code == 0, listed.output
    assert json.loads(listed.output)[0]["CREATED"] == "2026-11-24T21:12:48Z"

    with mock.patch("hopsworks.cli.commands.fg._get_fg", return_value=_fg()):
        table = CliRunner().invoke(cli, ["fg", "info", "orders"])
        info = CliRunner().invoke(cli, ["--json", "fg", "info", "orders"])
    assert table.exit_code == 0, table.output
    assert re.search(r"Created\s+2026-11-24T21:12:48Z", table.output)
    assert info.exit_code == 0, info.output
    assert json.loads(info.output)["created"] == "2026-11-24T21:12:48Z"


def _fv():
    fixtures = json.loads((Path(__file__).parents[1] / "fixtures" / "feature_view_fixtures.json").read_text())
    # Building the view's query reads the session's execution engine.
    with mock.patch("hsfs.engine._get_type", return_value="python"):
        return FeatureView.from_response_json({**fixtures["get_basic_info"]["response"], "created": FV_CREATED})


def test_fv_list_and_info_show_created(mock_project):
    item = {"id": 5, "name": "deal_win_fv", "version": 1, "created": FV_CREATED, "features": []}
    with mock.patch("hopsworks.cli.commands.fv._list_feature_views", return_value=[item]):
        table = CliRunner().invoke(cli, ["fv", "list"])
        listed = CliRunner().invoke(cli, ["--json", "fv", "list"])
    assert table.exit_code == 0, table.output
    assert "2026-11-24T21:12:38Z" in table.output
    assert json.loads(listed.output)[0]["CREATED"] == "2026-11-24T21:12:38Z"

    with mock.patch("hopsworks.cli.commands.fv._get_fv", return_value=_fv()):
        table = CliRunner().invoke(cli, ["fv", "info", "deal_win_fv"])
        info = CliRunner().invoke(cli, ["--json", "fv", "info", "deal_win_fv"])
    assert table.exit_code == 0, table.output
    assert re.search(r"Created\s+2026-11-24T21:12:38Z", table.output)
    assert json.loads(info.output)["created"] == "2026-11-24T21:12:38Z"


def _tds():
    # Parsing reads the signed-in client's project names for its location rewrite.
    with mock.patch("hsfs.training_dataset.client._get_instance"):
        return _parse_tds()


def _parse_tds():
    return TrainingDataset.from_response_json(
        {
            "count": 1,
            "items": [
                {
                    "type": "trainingDatasetDTO",
                    "id": 9,
                    "name": "deal_win_fv_1",
                    "version": 1,
                    "featurestoreId": 67,
                    "dataFormat": "parquet",
                    "trainingDatasetType": "HOPSFS_TRAINING_DATASET",
                    "created": TD_CREATED,
                    "splits": [],
                    "statisticsConfig": {"enabled": True, "correlations": False, "histograms": False, "exactUniqueness": False, "columns": []},
                }
            ],
        }
    )


def test_td_list_shows_created(mock_project):
    fv = mock.MagicMock(name="FeatureView")
    fv.get_training_datasets.return_value = _tds()
    with mock.patch("hopsworks.cli.versions.feature_view", return_value=fv):
        table = CliRunner().invoke(cli, ["td", "list", "deal_win_fv"])
        listed = CliRunner().invoke(cli, ["--json", "td", "list", "deal_win_fv"])
    assert table.exit_code == 0, table.output
    assert "2026-11-24T21:12:39Z" in table.output
    assert json.loads(listed.output)[0]["CREATED"] == "2026-11-24T21:12:39Z"


def test_model_list_and_info_show_created_in_utc(mock_project):
    item = {"name": "churn", "version": 1, "framework": "PYTHON", "created": MODEL_CREATED_MS}
    with mock.patch("hopsworks.cli.commands.model._list_models", return_value=[item]):
        listed = CliRunner().invoke(cli, ["--json", "model", "list"])
    assert listed.exit_code == 0, listed.output
    assert json.loads(listed.output)[0]["CREATED"] == "2026-11-24T21:12:13Z"

    model = Model(id=1, name="churn", version=1, created=MODEL_CREATED_MS)
    with mock.patch("hopsworks.cli.versions.model", return_value=model):
        info = CliRunner().invoke(cli, ["--json", "model", "info", "churn"])
    assert info.exit_code == 0, info.output
    assert json.loads(info.output)["created"] == "2026-11-24T21:12:13Z"


def test_deployment_list_and_info_show_created(mock_project):
    d = mock.MagicMock(name="Deployment")
    d.id, d.name, d.model_name, d.model_version = 1, "whisper", "whisper", 1
    d.serving_tool, d.model_server, d.schema_id = "KSERVE", "PYTHON", None
    d.created_at = DEPLOYMENT_CREATED
    serving = mock_project.get_model_serving.return_value
    serving.get_deployments.return_value = [d]
    serving.get_deployment.return_value = d
    with mock.patch("hopsworks.cli.commands.deployment._deployment_status_live", return_value="Running"):
        listed = CliRunner().invoke(cli, ["--json", "deployment", "list"])
        table = CliRunner().invoke(cli, ["deployment", "info", "whisper"])
        info = CliRunner().invoke(cli, ["--json", "deployment", "info", "whisper"])
    assert listed.exit_code == 0, listed.output
    assert json.loads(listed.output)[0]["CREATED"] == "2026-11-24T21:12:28Z"
    assert table.exit_code == 0, table.output
    assert re.search(r"Created\s+2026-11-24T21:12:28Z", table.output)
    assert json.loads(info.output)["created"] == "2026-11-24T21:12:28Z"
