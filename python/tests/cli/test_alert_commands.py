"""CliRunner tests for ``hops alert`` paths beyond test_alerts, with real SDK alert objects."""

from __future__ import annotations

import json
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hopsworks_common.alert import (
    FeatureGroupAlert,
    FeatureViewAlert,
    JobAlert,
    ProjectAlert,
)
from hopsworks_common.alert_receiver import AlertReceiver
from hopsworks_common.core.alerts_api import AlertsApi
from hopsworks_common.triggered_alert import TriggeredAlert


@pytest.fixture
def aa(mock_project):
    api = mock.Mock(spec=AlertsApi)
    mock_project.get_alerts_api.return_value = api
    return api


@pytest.fixture
def fs(mock_project):
    return mock_project.get_feature_store.return_value


def _project_alert(id=1, **kwargs):
    fields = {
        "status": "job_failed",
        "severity": "warning",
        "receiver": "ops",
        "service": "Jobs",
    }
    return ProjectAlert(id=id, **{**fields, **kwargs})


def _invoke(*args, stdin=None):
    return CliRunner().invoke(cli, list(args), input=stdin)


# region Failures of the SDK call


@pytest.mark.parametrize(
    ("args", "method", "message"),
    [
        (["alert", "list"], "get_alerts", "Could not list alerts: down"),
        (["alert", "get", "3"], "get_alert", "Could not get alert 3: down"),
        (
            ["alert", "create", "--receiver", "ops", "--status", "job_failed"]
            + ["--severity", "info", "--service", "Jobs"],
            "create_project_alert",
            "Could not create alert: down",
        ),
        (
            ["alert", "delete", "3", "--yes"],
            "delete_alert",
            "Could not delete alert 3: down",
        ),
        (
            ["alert", "triggered"],
            "get_triggered_alerts",
            "Could not list triggered alerts: down",
        ),
        (
            ["alert", "trigger", "--receiver", "ops", "--title", "t", "--summary"]
            + ["s", "--description", "d", "--severity", "info", "--status", "x"]
            + ["--name", "n"],
            "trigger_alert",
            "Could not trigger alert: down",
        ),
        (
            ["alert", "receiver", "list"],
            "get_alert_receivers",
            "Could not list receivers: down",
        ),
        (
            ["alert", "receiver", "get", "ops"],
            "get_alert_receiver",
            "Could not get receiver 'ops': down",
        ),
        (
            ["alert", "receiver", "create", "ops", "--email", "a@b.c"],
            "create_alert_receiver",
            "Could not create receiver: down",
        ),
        (
            ["alert", "job", "list", "etl"],
            "get_job_alerts",
            "Could not list alerts for job 'etl': down",
        ),
        (
            ["alert", "job", "get", "etl", "3"],
            "get_job_alert",
            "Could not get alert 3: down",
        ),
        (
            ["alert", "job", "create", "etl", "--receiver", "ops"]
            + ["--status", "failed", "--severity", "info"],
            "create_job_alert",
            "Could not create job alert: down",
        ),
        (
            ["alert", "fg", "list", "txn"],
            "get_feature_group_alerts",
            "Could not list alerts for feature group 'txn': down",
        ),
        (
            ["alert", "fg", "create", "txn", "--receiver", "ops"]
            + ["--status", "feature_validation_failure", "--severity", "info"],
            "create_feature_group_alert",
            "Could not create feature group alert: down",
        ),
        (
            ["alert", "fv", "list", "fv1"],
            "get_feature_view_alerts",
            "Could not list alerts for feature view 'fv1': down",
        ),
        (
            ["alert", "fv", "create", "fv1", "--receiver", "ops"]
            + ["--status", "monitoring_shift_detected", "--severity", "info"],
            "create_feature_view_alert",
            "Could not create feature view alert: down",
        ),
    ],
)
def test_sdk_failures_are_reported(aa, args, method, message):
    getattr(aa, method).side_effect = RuntimeError("down")
    result = _invoke(*args)
    assert result.exit_code == 1, result.output
    assert message in result.output


# region Project alerts


def test_list_unions_columns_with_id_first_and_created_last(aa, mock_project):
    without_created = mock.Mock(spec=ProjectAlert)
    without_created.to_dict.return_value = {"status": "job_killed", "id": 2}
    aa.get_alerts.return_value = [
        _project_alert(1, created="2026-01-01", threshold=None),
        without_created,
    ]
    result = _invoke("alert", "list")
    assert result.exit_code == 0, result.output
    header = result.output.splitlines()[0].split()
    assert header[0] == "ID" and header[-1] == "CREATED"
    assert "job_killed" in result.output


def test_list_without_a_created_column_omits_it(aa):
    alert = mock.Mock(spec=ProjectAlert)
    alert.to_dict.return_value = {"id": 4, "status": "job_failed"}
    aa.get_alerts.return_value = [alert]
    result = _invoke("alert", "list")
    assert result.exit_code == 0, result.output
    assert result.output.splitlines()[0].split() == ["ID", "STATUS"]


@pytest.mark.parametrize("alerts", [[], None])
def test_list_of_no_alerts_says_so(aa, alerts):
    aa.get_alerts.return_value = alerts
    result = _invoke("alert", "list")
    assert result.exit_code == 0, result.output
    assert "No alerts." in result.output


def test_get_renders_fields_with_a_dash_for_unset(aa):
    aa.get_alert.return_value = _project_alert(3)
    result = _invoke("alert", "get", "3")
    assert result.exit_code == 0, result.output
    assert "RECEIVER" in result.output and "ops" in result.output
    created_row = next(line for line in result.output.splitlines() if "CREATED" in line)
    assert created_row.split()[-1] == "-"


def test_get_json_prints_the_alert(aa):
    aa.get_alert.return_value = _project_alert(3)
    result = _invoke("--json", "alert", "get", "3")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["id"] == 3


@pytest.mark.parametrize(
    ("json_args", "expected"),
    [([], "Created alert 5 (Jobs/job_failed)"), (["--json"], '"id": 5')],
)
def test_create_reports_the_alert(aa, json_args, expected):
    aa.create_project_alert.return_value = _project_alert(5)
    result = _invoke(
        *json_args,
        "alert",
        "create",
        "--receiver",
        "ops",
        "--status",
        "job_failed",
        "--severity",
        "warning",
        "--service",
        "Jobs",
        "--threshold",
        "2",
    )
    assert result.exit_code == 0, result.output
    aa.create_project_alert.assert_called_once_with(
        "ops", "job_failed", "warning", "Jobs", 2
    )
    assert expected in result.output


def test_delete_in_json_mode_skips_the_prompt(aa):
    result = _invoke("--json", "alert", "delete", "3")
    assert result.exit_code == 0, result.output
    aa.delete_alert.assert_called_once_with(3)


def test_delete_of_a_missing_alert_fails_and_deletes_nothing(aa):
    aa.get_alert.return_value = None
    result = _invoke("alert", "delete", "3", "--yes")
    assert result.exit_code == 1
    assert "Alert 3 not found." in result.output
    aa.delete_alert.assert_not_called()


# region Triggered alerts


def _triggered(labels, starts_at="2026-12-01T10:00", ends_at=None):
    return TriggeredAlert.from_response_json(
        {
            "labels": labels,
            "startsAt": starts_at,
            "endsAt": ends_at,
            "status": {"state": "active"},
        }
    )


def test_triggered_renders_labels_from_a_list_or_a_map(aa):
    aa.get_triggered_alerts.return_value = [
        _triggered([{"key": "alertname", "value": "fg_late"}, "junk"]),
        _triggered({"severity": "critical"}, ends_at="2026-12-01T11:00"),
        _triggered(None, starts_at=None),
    ]
    result = _invoke("alert", "triggered", "--no-active", "--silenced", "--inhibited")
    assert result.exit_code == 0, result.output
    aa.get_triggered_alerts.assert_called_once_with(
        active=False, silenced=True, inhibited=True
    )
    assert "alertname=fg_late" in result.output
    assert "severity=critical" in result.output
    assert "2026-12-01T11:00" in result.output


def test_triggered_json_prints_the_alerts(aa):
    aa.get_triggered_alerts.return_value = [_triggered({"a": "b"})]
    result = _invoke("--json", "alert", "triggered")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)[0]["labels"] == {"a": "b"}


def test_triggered_without_alerts_says_so(aa):
    aa.get_triggered_alerts.return_value = None
    result = _invoke("alert", "triggered")
    assert result.exit_code == 0, result.output
    assert "No triggered alerts." in result.output


def test_trigger_fires_the_alert(aa):
    result = _invoke(
        "alert",
        "trigger",
        "--receiver",
        "ops",
        "--title",
        "t",
        "--summary",
        "s",
        "--description",
        "d",
        "--severity",
        "critical",
        "--status",
        "Failed",
        "--name",
        "etl_down",
        "--generator-url",
        "https://g",
        "--expire-after-sec",
        "60",
    )
    assert result.exit_code == 0, result.output
    aa.trigger_alert.assert_called_once_with(
        receiver_name="ops",
        title="t",
        summary="s",
        description="d",
        severity="critical",
        status="Failed",
        name="etl_down",
        generator_url="https://g",
        expire_after_sec=60,
    )
    assert "Triggered alert etl_down via ops" in result.output


# region Receivers


def _receiver():
    return AlertReceiver.from_response_json(
        {
            "name": "demo__ops",
            "emailConfigs": [{"to": "a@b.c"}, {"to": "d@e.f"}],
            "slackConfigs": [{"channel": "#ops"}],
            "pagerDutyConfigs": [{"serviceKey": "s", "routingKey": "r"}],
            "webhookConfigs": [{"url": "https://hook"}],
        }
    )


def test_receiver_list_summarizes_every_channel(aa):
    aa.get_alert_receivers.return_value = [_receiver(), AlertReceiver(name="bare")]
    result = _invoke("alert", "receiver", "list")
    assert result.exit_code == 0, result.output
    assert (
        "email:a@b.c,d@e.f; slack:#ops; pagerduty; webhook:https://hook"
        in result.output
    )
    bare_row = next(line for line in result.output.splitlines() if "bare" in line)
    assert bare_row.split()[-1] == "-"


def test_receiver_list_json(aa):
    aa.get_alert_receivers.return_value = [AlertReceiver(name="ops")]
    result = _invoke("--json", "alert", "receiver", "list")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [{"name": "ops"}]


def test_receiver_list_without_receivers_says_so(aa):
    aa.get_alert_receivers.return_value = []
    result = _invoke("alert", "receiver", "list")
    assert result.exit_code == 0, result.output
    assert "No alert receivers." in result.output


@pytest.mark.parametrize(
    ("json_args", "expected"),
    [([], "slack:#ops"), (["--json"], '"name": "demo__ops"')],
)
def test_receiver_get_shows_the_receiver(aa, json_args, expected):
    aa.get_alert_receiver.return_value = _receiver()
    result = _invoke(*json_args, "alert", "receiver", "get", "ops")
    assert result.exit_code == 0, result.output
    assert expected in result.output


def test_receiver_get_of_a_missing_receiver_fails(aa):
    aa.get_alert_receiver.return_value = None
    result = _invoke("alert", "receiver", "get", "ops")
    assert result.exit_code == 1
    assert "Receiver 'ops' not found." in result.output


def test_receiver_create_builds_every_channel_config(aa):
    aa.create_alert_receiver.return_value = AlertReceiver(name="demo__ops")
    result = _invoke(
        "alert",
        "receiver",
        "create",
        "ops",
        "--slack",
        "#ops",
        "--webhook",
        "https://hook",
        "--pagerduty",
        " svc : route ",
        "--send-resolved",
    )
    assert result.exit_code == 0, result.output
    aa.create_alert_receiver.assert_called_once_with(
        name="ops",
        email_configs=None,
        slack_configs=[{"channel": "#ops", "send_resolved": True}],
        pagerduty_configs=[
            {"service_key": "svc", "routing_key": "route", "send_resolved": True}
        ],
        webhook_configs=[{"url": "https://hook", "send_resolved": True}],
    )
    assert "Created receiver demo__ops" in result.output


def test_receiver_create_json_prints_the_receiver(aa):
    aa.create_alert_receiver.return_value = AlertReceiver(name="demo__ops")
    result = _invoke("--json", "alert", "receiver", "create", "ops", "--email", "a@b")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"name": "demo__ops"}


# region Job alerts


def test_job_get_renders_the_alert(aa):
    aa.get_job_alert.return_value = JobAlert(id=8, job_name="etl", status="failed")
    result = _invoke("alert", "job", "get", "etl", "8")
    assert result.exit_code == 0, result.output
    aa.get_job_alert.assert_called_once_with("etl", 8)
    assert "etl" in result.output and "JOB_NAME" in result.output


def test_job_get_json_prints_the_alert(aa):
    alert = JobAlert(id=8, job_name="etl", status="failed")
    aa.get_job_alert.return_value = alert
    result = _invoke("--json", "alert", "job", "get", "etl", "8")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == json.loads(json.dumps(alert.to_dict()))


def test_job_get_of_a_missing_alert_fails(aa):
    aa.get_job_alert.return_value = None
    result = _invoke("alert", "job", "get", "etl", "8")
    assert result.exit_code == 1
    assert "Alert 8 not found for job 'etl'." in result.output


def test_job_create_json_prints_the_alert(aa):
    aa.create_job_alert.return_value = JobAlert(id=8, job_name="etl")
    result = _invoke(
        "--json",
        "alert",
        "job",
        "create",
        "etl",
        "--receiver",
        "ops",
        "--status",
        "failed",
        "--severity",
        "info",
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["job_name"] == "etl"


# region Feature group and feature view alerts


def _versioned(id, version, name):
    obj = mock.Mock(spec=["id", "version", "name"])
    obj.id, obj.version, obj.name = id, version, name
    return obj


def test_fg_list_resolves_the_requested_version(aa, fs):
    fs.get_feature_group.return_value = _versioned(5, 2, "txn")
    aa.get_feature_group_alerts.return_value = [
        FeatureGroupAlert(id=1, feature_group_name="txn", status="ok")
    ]
    result = _invoke("alert", "fg", "list", "txn", "--version", "2")
    assert result.exit_code == 0, result.output
    fs.get_feature_group.assert_called_once_with("txn", version=2)
    aa.get_feature_group_alerts.assert_called_once_with(67, 5)
    assert "FEATURE_GROUP_NAME" in result.output


def test_fg_create_json_prints_the_alert(aa, fs):
    fs.get_feature_group.return_value = _versioned(5, 1, "txn")
    aa.create_feature_group_alert.return_value = FeatureGroupAlert(id=9)
    result = _invoke(
        "--json",
        "alert",
        "fg",
        "create",
        "txn",
        "--receiver",
        "ops",
        "--status",
        "feature_validation_failure",
        "--severity",
        "info",
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["id"] == 9


def test_fv_list_resolves_the_latest_version(aa, fs):
    fs.get_feature_view.return_value = _versioned(1, 3, "fv1")
    aa.get_feature_view_alerts.return_value = []
    result = _invoke("alert", "fv", "list", "fv1")
    assert result.exit_code == 0, result.output
    aa.get_feature_view_alerts.assert_called_once_with(67, "fv1", 3)
    assert "No alerts." in result.output


@pytest.mark.parametrize(
    ("json_args", "expected"),
    [([], "Created alert 4 on feature view fv1"), (["--json"], '"id": 4')],
)
def test_fv_create_reports_the_alert(aa, fs, json_args, expected):
    fs.get_feature_view.return_value = _versioned(1, 2, "fv1")
    aa.create_feature_view_alert.return_value = FeatureViewAlert(id=4)
    result = _invoke(
        *json_args,
        "alert",
        "fv",
        "create",
        "fv1",
        "--receiver",
        "ops",
        "--status",
        "monitoring_shift_detected",
        "--severity",
        "critical",
        "--version",
        "2",
    )
    assert result.exit_code == 0, result.output
    aa.create_feature_view_alert.assert_called_once_with(
        67, "fv1", 2, "ops", "monitoring_shift_detected", "critical"
    )
    assert expected in result.output


@pytest.mark.parametrize("group", ["fg", "fv"])
@pytest.mark.parametrize(
    ("found", "message"),
    [
        (None, "not found."),
        (RuntimeError("no such entity"), "not found: no such entity"),
    ],
)
def test_an_unknown_feature_group_or_view_fails(aa, fs, group, found, message):
    getter = fs.get_feature_group if group == "fg" else fs.get_feature_view
    if isinstance(found, Exception):
        getter.side_effect = found
    else:
        getter.return_value = found
    result = _invoke("alert", group, "list", "missing")
    assert result.exit_code == 1
    assert message in result.output
    aa.get_feature_group_alerts.assert_not_called()
    aa.get_feature_view_alerts.assert_not_called()
