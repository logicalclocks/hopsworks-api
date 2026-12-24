"""``hops workload``: every member's Jupyter, terminals, Ray sessions and DAGs, for the project owner."""

from __future__ import annotations

from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.commands import workload


class _Refused(Exception):
    def __init__(self, code):
        super().__init__(f"error {code}")
        self.error_code = code


WORKLOADS = {
    "jupyter": [{"username": "ana", "draining": False}, {"username": "bo", "draining": True}],
    "terminals": [{"username": "ana"}],
    "ray": [{"applicationId": "raysubmit_1"}],
    "dags": [{"dagId": "daily", "paused": False, "activeRuns": 1}, {"dagId": "weekly", "paused": True, "activeRuns": 0}],
    "dagsAvailable": True,
}


@pytest.fixture
def backend():
    rest = mock.MagicMock()
    project = mock.MagicMock(id=7)
    with (
        mock.patch("hopsworks_common.client._get_instance", return_value=rest),
        mock.patch("hopsworks.cli.session.get_project", return_value=project),
    ):
        yield rest


def _run(*args):
    return CliRunner().invoke(workload.workload_group, list(args), obj={})


def test_list_shows_every_kind_with_the_ref_stop_takes(backend):
    backend._send_request.return_value = WORKLOADS
    result = _run("list")
    assert result.exit_code == 0, result.output
    backend._send_request.assert_called_once_with("GET", ["project", 7, "workloads"])
    for cell in ("jupyter", "ana", "draining", "terminal", "ray", "raysubmit_1", "daily", "active, 1 run going", "weekly", "paused"):
        assert cell in result.output


def test_list_says_when_nothing_runs(backend):
    backend._send_request.return_value = {"dagsAvailable": True}
    result = _run("list")
    assert result.exit_code == 0
    assert "Nothing runs" in result.output


def test_list_warns_when_airflow_did_not_answer(backend):
    backend._send_request.return_value = {"jupyter": [{"username": "ana"}], "dagsAvailable": False}
    result = _run("list")
    assert "Airflow did not answer" in result.output


@pytest.mark.parametrize("kind,ref", [("jupyter", "ana"), ("terminal", "ana"), ("ray", "raysubmit_1"), ("dag", "daily")])
def test_stop_posts_the_kind_and_ref(backend, kind, ref):
    result = _run("stop", kind, ref)
    assert result.exit_code == 0, result.output
    backend._send_request.assert_called_once_with("POST", ["project", 7, "workloads", kind, ref, "stop"])
    assert ("Paused" if kind == "dag" else "Stopped") in result.output


def test_resume_unpauses_a_dag(backend):
    result = _run("resume", "dag", "daily")
    assert result.exit_code == 0, result.output
    backend._send_request.assert_called_once_with("POST", ["project", 7, "workloads", "dag", "daily", "resume"])


def test_a_member_who_is_not_the_owner_is_told_who_can(backend):
    backend._send_request.side_effect = _Refused(150139)
    result = _run("stop", "jupyter", "ana")
    assert result.exit_code != 0
    assert "Only the project's owner" in result.output


def test_a_ref_outside_the_project_points_to_list(backend):
    backend._send_request.side_effect = _Refused(150140)
    result = _run("stop", "ray", "elsewhere")
    assert result.exit_code != 0
    assert "hops workload list" in result.output


def test_an_unknown_kind_is_refused_before_any_call(backend):
    result = _run("stop", "job", "x")
    assert result.exit_code != 0
    backend._send_request.assert_not_called()
