"""`hops job schedule-pause|schedule-resume`: only `enabled` changes; the rest of the schedule is kept."""

from __future__ import annotations

import json

import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli


def _scheduled_job(mock_project, mocker, enabled=True):
    from hopsworks_common.job import Job
    from hopsworks_common.job_schedule import JobSchedule

    job = Job(
        id=1,
        name="nightly",
        creation_time=None,
        config={},
        job_type="PYTHON",
        creator=None,
    )
    job._job_schedule = JobSchedule(
        start_date_time=1796385600000,
        enabled=enabled,
        cron_expression="0 0 4 * * ? *",
        id=7,
        catchup=True,
        max_active_runs=2,
        max_catchup_runs=4,
    )
    stored = mocker.patch.object(
        job._job_api,
        "create_or_update_schedule_job",
        side_effect=lambda name, config: JobSchedule.from_response_json(config),
    )
    mock_project.get_job_api.return_value.get_job.return_value = job
    return job, stored


@pytest.mark.parametrize(
    ("verb", "before", "after"), [("pause", True, False), ("resume", False, True)]
)
def test_schedule_pause_and_resume_change_only_enabled(
    mock_project, mocker, verb, before, after
):
    job, stored = _scheduled_job(mock_project, mocker, enabled=before)
    kept = job.job_schedule.to_dict()
    result = CliRunner().invoke(cli, ["job", f"schedule-{verb}", "nightly"])
    assert result.exit_code == 0, result.output
    assert f"schedule of nightly (0 0 4 * * ? *, enabled: {after})" in result.output
    assert stored.call_args.args == ("nightly", {**kept, "enabled": after})


def test_schedule_pause_prints_the_stored_schedule_as_json(mock_project, mocker):
    _scheduled_job(mock_project, mocker)
    result = CliRunner().invoke(cli, ["--json", "job", "schedule-pause", "nightly"])
    assert result.exit_code == 0, result.output
    printed = json.loads(result.output[result.output.index("{") :])
    assert printed["enabled"] is False
    assert printed["cronExpression"] == "0 0 4 * * ? *"
    assert printed["catchup"] is True and printed["maxActiveRuns"] == 2


@pytest.mark.parametrize("verb", ["pause", "resume"])
def test_schedule_pause_and_resume_refuse_a_job_without_a_schedule(
    mock_project, mocker, verb
):
    job, stored = _scheduled_job(mock_project, mocker)
    job._job_schedule = None
    result = CliRunner().invoke(cli, ["job", f"schedule-{verb}", "nightly"])
    assert result.exit_code == 1
    assert "No schedule attached to nightly." in result.output
    stored.assert_not_called()
