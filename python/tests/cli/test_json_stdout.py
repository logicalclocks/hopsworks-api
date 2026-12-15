"""In JSON mode stdout carries the command's JSON alone, whatever the SDK prints on the way."""

from __future__ import annotations

import builtins
import json
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hopsworks_common.core.job_api import JobApi
from hopsworks_common.execution import Execution
from hopsworks_common.job import Job


@pytest.fixture
def job(mock_project):
    """A job whose run prints as the SDK's does."""
    api = mock.create_autospec(JobApi, instance=True)
    mock_project.get_job_api.return_value = api
    job = Job(1, "ingest", 0, {"type": "pythonJobConfiguration"}, "PYTHON", {})
    execution = Execution(id=7, state="SUBMITTED", final_status="UNDEFINED")

    def run(**_kwargs):
        print("Launching job: ingest")
        return execution

    job.run = mock.Mock(side_effect=run)
    api.get_job.return_value = job
    return job


@pytest.mark.parametrize(
    "args",
    [["--json", "job", "run", "ingest"], ["job", "run", "ingest", "--json"]],
    ids=["root", "subcommand"],
)
def test_sdk_prints_go_to_stderr_in_json_mode(job, args):
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["id"] == 7
    assert "Launching job: ingest" in result.stderr


def test_sdk_prints_stay_on_stdout_without_json(job):
    result = CliRunner().invoke(cli, ["job", "run", "ingest"])
    assert result.exit_code == 0, result.output
    assert "Launching job: ingest" in result.stdout


def test_print_is_restored_after_the_command(job):
    real_print = builtins.print
    CliRunner().invoke(cli, ["--json", "job", "run", "ingest"])
    assert builtins.print is real_print
