"""`hops factory system status`: the facts of a system's health and the page that shows them."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from hopsworks.cli import health


SPEC = {
    "system": {"name": "Churn next month"},
    "requirements": {"system_type": "batch"},
    "features": {"pipelines": [{"job": {"name": "churn-example-features"}}]},
    "inference": {"realtime": {"deployment": "churnpredictor"}},
    "app": {"name": "churn-example-app"},
}


downloads: list = []


def _project(tmp_path):
    now = datetime.now(timezone.utc)
    log = tmp_path / "stderr.log"
    log.write_text("\n".join(f"line {i}" for i in range(100)) + "\nMemoryError\n")

    def execution(i, status, hours_ago):
        return SimpleNamespace(
            id=i,
            state="FINISHED" if status == "SUCCEEDED" else "FAILED",
            final_status=status,
            submission_time=(now - timedelta(hours=hours_ago)).isoformat(),
            duration=90_000,
            download_logs=lambda path=None: downloads.append(path) or (None, str(log)),
        )

    job = SimpleNamespace(
        job_type="PYTHON",
        job_schedule=SimpleNamespace(enabled=True),
        get_executions=lambda: [
            execution(1, "SUCCEEDED", 30),  # outside the window
            execution(2, "SUCCEEDED", 5),
            execution(3, "FAILED", 1),
        ],
    )
    deployment = SimpleNamespace(get_state=lambda: SimpleNamespace(status="Running"))
    return SimpleNamespace(
        name="churnfresh",
        get_job_api=lambda: SimpleNamespace(get_job=lambda name: job),
        get_model_serving=lambda: SimpleNamespace(
            get_deployment=lambda name: deployment
        ),
        get_app_api=lambda: SimpleNamespace(
            get_app=lambda name: SimpleNamespace(state="RUNNING", app_url="/app")
        ),
    )


def test_the_facts_hold_the_last_day_of_runs_and_the_pods(tmp_path, monkeypatch):
    pods = {
        "items": [
            {
                "metadata": {"name": "churnpredictor-predictor-00001-abc"},
                "spec": {
                    "containers": [
                        {"resources": {"limits": {"cpu": "2", "memory": "1Gi"}}}
                    ]
                },
                "status": {
                    "phase": "Running",
                    "containerStatuses": [
                        {
                            "name": "kserve-container",
                            "ready": True,
                            "restartCount": 2,
                            "lastState": {
                                "terminated": {"reason": "OOMKilled", "exitCode": 137}
                            },
                        }
                    ],
                },
            },
            {"metadata": {"name": "someone-else"}, "spec": {}, "status": {}},
        ]
    }

    def kubectl(*args):
        if args[:2] == ("get", "pods"):
            return json.dumps(pods)
        return "churnpredictor-predictor-00001-abc kserve-container 250m 900Mi\n"

    monkeypatch.setattr(health, "_kubectl", kubectl)
    downloads.clear()
    facts = health.collect(_project(tmp_path), SPEC, "churn-example", hours=24)
    # The report runs in the system's git work tree, so the failed run's logs
    # are read through a temporary directory that is gone afterwards.
    assert downloads and all(
        p and p != os.getcwd() and not os.path.exists(p) for p in downloads
    )
    [job] = facts["jobs"]
    assert [r["id"] for r in job["runs"]] == [3, 2]
    assert job["runs"][0]["log_tail"].endswith("MemoryError")
    assert len(job["runs"][0]["log_tail"].splitlines()) == health.LOG_TAIL_LINES
    deployment = next(s for s in facts["services"] if s["kind"] == "deployment")
    [pod] = deployment["pods"]
    assert pod["cpu_m"] == 250 and pod["memory_mib"] == 900
    assert pod["cpu_limit_m"] == 2000 and pod["memory_limit_mib"] == 1024
    assert pod["last_terminations"][0]["reason"] == "OOMKilled"
    assert facts["overall"] == "failing"
    assert facts["counts"] == {
        "jobs": 1,
        "runs": 2,
        "failed_runs": 1,
        "broken_jobs": 0,
        "services": 2,
        "unhealthy_services": 1,
        "pipelines": 0,
        "pipeline_problems": 0,
    }


def test_a_deleted_job_is_not_healthy(tmp_path, monkeypatch):
    monkeypatch.setattr(health, "_kubectl", lambda *a: "")
    project = _project(tmp_path)
    project.get_job_api = lambda: SimpleNamespace(get_job=lambda name: None)
    facts = health.collect(project, SPEC, "churn-example")
    assert facts["jobs"][0]["missing"]
    assert facts["counts"]["broken_jobs"] == 1
    assert facts["overall"] != "healthy"


def test_the_page_carries_the_facts_and_cannot_be_broken_out_of(tmp_path, monkeypatch):
    monkeypatch.setattr(health, "_kubectl", lambda *a: "")
    facts = health.collect(_project(tmp_path), SPEC, "churn-example")
    facts["jobs"][0]["runs"][0]["log_tail"] = "</script><script>alert(1)</script>"
    page = health.render(facts, "<p>One run failed.</p>")
    assert "<title>Churn next month status</title>" in page
    # The UI styles only a report that declares the token contract.
    assert '<meta name="hopsworks-design-tokens" content="1">' in page
    assert "</script><script>alert(1)" not in page
    assert '"failed_runs": 1' in page and "One run failed." in page


def test_the_summary_keeps_only_the_tags_it_asked_for(monkeypatch):
    monkeypatch.setattr(health.shutil, "which", lambda name: "/usr/bin/claude")
    reply = "```html\n<p>All <strong>good</strong>.</p><script>x()</script><img src=x onerror=y>\n```"
    monkeypatch.setattr(
        health.subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(returncode=0, stdout=reply),
    )
    summary = health.summarize({"counts": {}})
    assert summary.startswith("<p>All <strong>good</strong>.</p>")
    assert "<script>" not in summary and "<img" not in summary


def test_silver_freshness_uses_the_last_data_changing_commit(tmp_path):
    from datetime import datetime, timezone

    from hopsworks.cli import silver_status

    log = tmp_path / "_delta_log"
    log.mkdir()

    def commit(number, actions):
        (log / f"{number:020d}.json").write_text(
            "".join(json.dumps(action) + "\n" for action in actions)
        )

    commit(0, [{"add": {"dataChange": True}}, {"commitInfo": {"timestamp": 1000}}])
    commit(1, [{"commitInfo": {"timestamp": 2000}}, {"add": {"dataChange": False}}])
    for version in range(2, 8):
        commit(
            version, [{"commitInfo": {"timestamp": version * 1000}}, {"metaData": {}}]
        )
    assert silver_status._last_delta_commit(tmp_path) == datetime.fromtimestamp(
        1, timezone.utc
    )
    commit(8, [{"commitInfo": {"timestamp": 8000}}, {"remove": {"dataChange": True}}])
    assert silver_status._last_delta_commit(tmp_path) == datetime.fromtimestamp(
        8, timezone.utc
    )


def test_data_commit_without_writer_timestamp_uses_the_log_time(tmp_path):
    import os
    from datetime import datetime, timezone

    from hopsworks.cli import silver_status

    log = tmp_path / "_delta_log"
    log.mkdir()
    path = log / "00000000000000000002.json"
    path.write_text('{"add":{"dataChange":true}}\n')
    os.utime(path, (100, 100))
    assert silver_status._last_delta_commit(tmp_path) == datetime.fromtimestamp(
        100, timezone.utc
    )

    path.write_text(
        '{"commitInfo":{"timestamp":100000,"inCommitTimestamp":101000}}\n{"remove":{"dataChange":true}}\n'
    )
    assert silver_status._last_delta_commit(tmp_path) == datetime.fromtimestamp(
        101, timezone.utc
    )


@pytest.mark.parametrize("data_changed", [True, False])
def test_semantic_freshness_requires_a_recent_data_commit(
    tmp_path, monkeypatch, data_changed
):
    from hopsworks.cli import silver_status

    table = tmp_path / "featurestore" / "demo_featurestore.db" / "orders_1"
    log = table / "_delta_log"
    log.mkdir(parents=True)
    (log / "00000000000000000002.json").write_text(
        json.dumps({"commitInfo": {"timestamp": 1000}})
        + "\n"
        + json.dumps({"add": {"dataChange": data_changed}})
        + "\n"
    )
    monkeypatch.setenv("HOPSFS_MOUNT", str(tmp_path))
    monkeypatch.setattr(silver_status, "_layout", lambda table: None)
    doc = {"freshness": {"max_age_hours": {"daily": 26}}}
    fact = silver_status._table(
        SimpleNamespace(name="demo"),
        None,
        {"name": "orders", "version": 1, "kind": "semantic", "cadence": "daily"},
        doc,
        datetime.fromtimestamp(48 * 3600, timezone.utc),
    )
    assert fact["max_age_hours"] == 26
    assert fact["problems"][0].startswith(
        "stale:" if data_changed else "freshness unknown:"
    )
    assert (fact["last_write"] is not None) == data_changed
