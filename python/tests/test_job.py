#
#   Copyright 2026 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#

from __future__ import annotations

import pytest
from hopsworks_common.client.exceptions import JobException
from hopsworks_common.job import Job
from hopsworks_common.job_schedule import JobSchedule


class TestJobSchedulePauseResume:
    """`enabled` is what the backend acts on: true runs the schedule, false holds it."""

    def _job(self, mocker, schedule):
        job = Job(
            id=1,
            name="a_job",
            creation_time=None,
            config={},
            job_type="PYTHON",
            creator=None,
        )
        job._job_schedule = schedule
        stored = mocker.patch.object(
            job._job_api,
            "create_or_update_schedule_job",
            side_effect=lambda name, config: JobSchedule.from_response_json(config),
        )
        return job, stored

    def _schedule(self, enabled):
        return JobSchedule(
            start_date_time=1796385600000,
            end_date_time=1798977600000,
            enabled=enabled,
            cron_expression="0 0 * * * ? *",
            id=7,
            catchup=True,
            max_active_runs=3,
            start_time_offset_seconds=60,
            end_time_offset_seconds=120,
            skip_to_date=1796389200000,
            max_catchup_runs=5,
        )

    def test_pause_disables_and_resume_enables(self, mocker):
        job, stored = self._job(mocker, self._schedule(True))
        assert job.pause_schedule().enabled is False
        assert stored.call_args.args[1]["enabled"] is False

        job, stored = self._job(mocker, self._schedule(False))
        assert job.resume_schedule().enabled is True
        assert stored.call_args.args[1]["enabled"] is True

    def test_pause_and_resume_keep_every_other_setting(self, mocker):
        for method, enabled in (("pause_schedule", True), ("resume_schedule", False)):
            schedule = self._schedule(enabled)
            job, stored = self._job(mocker, schedule)
            getattr(job, method)()
            name, sent = stored.call_args.args
            assert name == "a_job"
            assert sent == {**schedule.to_dict(), "enabled": not enabled}
            assert job.job_schedule.to_dict() == sent

    def test_neither_works_without_a_schedule(self, mocker):
        job, stored = self._job(mocker, None)
        with pytest.raises(JobException, match="No schedule found"):
            job.pause_schedule()
        with pytest.raises(JobException, match="No schedule found"):
            job.resume_schedule()
        stored.assert_not_called()
