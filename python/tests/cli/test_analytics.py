"""Analytics layers: `hops factory run analytics-silver|analytics-gold`, and the layer commands of `hops factory system`."""

from __future__ import annotations

import base64
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import click
import pytest
import yaml
from click.testing import CliRunner
from hopsworks.cli import session, teardown
from hopsworks.cli.commands import analytics, mlsystem
from hopsworks.cli.main import cli
from hopsworks_common.core import factory_api

from tests.cli.helpers import without_git


def _builtin(name: str) -> dict:
    """A factory whose only question is the slug, so every answer reaches the built-in build `name`."""
    text = f"""\
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: {name}
title: {name}
form:
  sections:
    - id: layer
      title: Layer
      fields:
        - {{id: slug, type: slug, label: Name, required: true}}
phases:
  - {{key: build, label: Build}}
build:
  builtin: {name}
"""
    return {
        "name": name,
        "version": 1,
        "enabled": True,
        "definition": text,
        "spec": yaml.safe_load(text),
    }


def _create(monkeypatch, layer: str, path, *args: str):
    """`hops factory run analytics-<layer> --answers <path>`, without a cluster."""
    monkeypatch.setattr(factory_api, "_get", lambda name, version=None: _builtin(name))
    monkeypatch.setattr(session, "get_project", lambda ctx: SimpleNamespace(name="p"))
    return CliRunner().invoke(
        cli, ["factory", "run", f"analytics-{layer}", "--answers", str(path), *args]
    )


ANSWERS = {
    "slug": "customers-silver",
    "name": "Customers silver",
    "description": "Clean customers and orders",
    "sources": [
        {"name": "crm_customers", "version": 1},
        {"name": "shop_orders", "cadence": "daily"},
    ],
    "tasks": ["deduplicate", "cast_types", "mask_pii"],
    "extra_tasks": "anonymize the email column of crm_customers",
    "engine": "dbt_trino",
    "cadence": "hourly",
    "lifecycle": "dev",
}


def _silver(tmp_path, monkeypatch, answers, registered):
    path = tmp_path / "answers.json"
    path.write_text(json.dumps(answers), encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        mlsystem,
        "register",
        lambda ctx, target, name=None, factory=None: (
            registered.append((target, name)) or {}
        ),
    )
    return _create(monkeypatch, "silver", path, "--no-launch")


def test_silver_records_the_layer_from_the_answers_and_registers_it(
    tmp_path, monkeypatch
):
    registered = []
    done = _silver(tmp_path, monkeypatch, ANSWERS, registered)
    assert done.exit_code == 0, done.output
    target = tmp_path / "hops-customers" / "customers-silver"
    doc = yaml.safe_load((target / "system.yaml").read_text(encoding="utf-8"))
    assert (
        doc["layer"]["kind"] == "silver" and doc["layer"]["name"] == "Customers silver"
    )
    # A source without a cadence takes the layer's default.
    assert doc["sources"] == [
        {
            "name": "crm_customers",
            "version": 1,
            "cadence": "hourly",
            "arrival_column": None,
        },
        {
            "name": "shop_orders",
            "version": 1,
            "cadence": "daily",
            "arrival_column": None,
        },
    ]
    assert doc["tasks"] == ["deduplicate", "cast_types", "mask_pii"]
    assert doc["extra_tasks"].startswith("anonymize")
    # One job per cadence the sources use, each with its own cron and catch-up.
    assert doc["schedule"] == {
        "cadence": "hourly",
        "catchup": True,
        "cadences": {
            "hourly": {"cron": "0 0 * * * ?", "max_catchup_runs": 48},
            "daily": {"cron": "0 0 1 * * ?", "max_catchup_runs": 14},
        },
    }
    assert doc["phases"]["profile"] == {"status": "pending"}
    # Nothing built yet, so the whole spec is a change to apply.
    assert doc["outputs"]["applied_spec"] == {}
    assert "Logs/factory/<slug>/" in (target / "AGENTS.md").read_text(encoding="utf-8")
    assert "logs-*/" in (target / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert registered == [(target, "Customers silver")]
    assert "hops factory launch -- '/hops-silver customers-silver'" in done.output


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        ({"slug": "Bad Slug"}, "Name must be"),
        ({"sources": []}, "at least one bronze feature group"),
        ({"tasks": ["teleport"]}, "unknown task 'teleport'"),
        ({"engine": "spark"}, "engine must be one of"),
        ({"cadence": "monthly"}, "cadence must be one of"),
    ],
)
def test_silver_refuses_answers_it_cannot_build(tmp_path, monkeypatch, change, problem):
    done = _silver(tmp_path, monkeypatch, {**ANSWERS, **change}, [])
    assert done.exit_code != 0 and problem in done.output
    assert not (tmp_path / ANSWERS["slug"] / "system.yaml").exists()


def test_silver_does_not_overwrite_an_existing_layer(tmp_path, monkeypatch):
    assert _silver(tmp_path, monkeypatch, ANSWERS, []).exit_code == 0
    again = _silver(tmp_path, monkeypatch, ANSWERS, [])
    assert again.exit_code != 0 and "already holds a system.yaml" in again.output


@pytest.mark.parametrize("git", [True, False], ids=["git", "no-git"])
def test_delete_with_assets_removes_the_job_tables_directory_then_the_entry(
    tmp_path, monkeypatch, git
):
    if not git:
        without_git(monkeypatch, tmp_path)
    target = tmp_path / "customers-silver"
    target.mkdir()
    (target / "system.yaml").write_text(
        yaml.safe_dump(
            {
                "layer": {"kind": "silver"},
                "outputs": {
                    "tables": [{"name": "customers", "version": 1}],
                    "rejects": [{"name": "customers_rejects", "version": 1}],
                    "job": {"name": "customers-silver-silver"},
                },
            }
        ),
        encoding="utf-8",
    )
    events = []
    job = SimpleNamespace(delete=lambda: events.append("job"))
    fs = SimpleNamespace(
        get_feature_group=lambda name, version: SimpleNamespace(
            name=name,
            version=version,
            get_tags=lambda: {"analytics_table": {"layer": "silver"}},
            delete=lambda: events.append(f"fg {name} v{version}"),
        )
    )
    project = SimpleNamespace(
        get_job_api=lambda: SimpleNamespace(get_job=lambda name: job),
        get_feature_store=lambda: fs,
    )
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    from hopsworks_common.core import ml_system_api

    entry = {"id": 7, "name": "Customers silver", "pathToCode": "x"}
    monkeypatch.setattr(ml_system_api, "_list", lambda: [entry])
    monkeypatch.setattr(ml_system_api, "_remove", lambda i: events.append(f"entry {i}"))
    monkeypatch.setattr(mlsystem, "_local_dir", lambda e: target)
    monkeypatch.setattr(teardown, "require_data_owner", lambda project: None)

    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "Customers silver", "--assets", "--yes"]
    )
    assert done.exit_code == 0, done.output
    assert events == [
        "job",
        "fg customers v1",
        "fg customers_rejects v1",
        "entry 7",
    ]
    assert not target.exists()


def test_tasks_offered_by_the_factory_are_the_ones_the_skill_documents():
    tasks = analytics.TEMPLATE.parents[1] / "SKILL.md"
    text = tasks.read_text(encoding="utf-8")
    for task in analytics.TASKS:
        assert f"| `{task}` |" in text, task


def test_silver_records_the_settings_with_their_defaults(tmp_path, monkeypatch):
    answers = {
        **ANSWERS,
        "history": "full",
        "deletes": "propagate",
        "lookback": "7d",
        "max_reject_pct": 2,
    }
    assert _silver(tmp_path, monkeypatch, answers, []).exit_code == 0
    doc = yaml.safe_load(
        (tmp_path / "hops-customers" / "customers-silver" / "system.yaml").read_text(
            encoding="utf-8"
        )
    )
    assert doc["history"] == "full" and doc["deletes"] == "propagate"
    assert doc["schema_changes"] == "fail"
    assert doc["late_data"] == {"lookback": "7d"}
    assert doc["quality"] == {"max_reject_pct": 2, "alert_on_failure": True}
    # Stale after a missed run plus slack, per cadence.
    assert doc["freshness"] == {"max_age_hours": {"hourly": 2, "daily": 26}}
    assert doc["schedule"]["catchup"] is True


def _files(layer):
    return {p.relative_to(layer).as_posix() for p in layer.rglob("*") if p.is_file()}


def test_a_dbt_silver_layer_starts_with_a_runner_that_passes_its_tests(
    tmp_path, monkeypatch
):
    # The layer's own tests run here, and its runner keeps microsecond timestamps, which pandas 1 cannot hold.
    pytest.importorskip("pandas", minversion="2")
    assert _silver(tmp_path, monkeypatch, ANSWERS, []).exit_code == 0
    layer = tmp_path / "hops-customers" / "customers-silver"
    assert _files(layer) >= {
        "run_layer.py",
        "deploy.sh",
        "dbt/dbt_project.yml",
        "dbt/profiles.yml",
        "dbt/macros/hopsworks.sql",
        "dbt/macros/analytics.sql",
        "tests/conftest.py",
        "tests/test_runner.py",
    }
    assert os.access(layer / "deploy.sh", os.X_OK)
    done = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-c", os.devnull, "--rootdir", "."]
        + ["-p", "no:cacheprovider", "tests/test_runner.py"],
        cwd=layer,
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stdout + done.stderr


def test_a_pyspark_silver_layer_has_no_dbt_files(tmp_path, monkeypatch):
    answers = {**ANSWERS, "engine": "pyspark"}
    assert _silver(tmp_path, monkeypatch, answers, []).exit_code == 0
    layer = tmp_path / "hops-customers" / "customers-silver"
    assert _files(layer) == {"system.yaml", "AGENTS.md", ".gitignore"}


def _deploying(tmp_path, layer):
    """The layer's deploy.sh uploading under tmp_path, with a hops that records its calls."""
    uploads = tmp_path / "resources"
    script = layer / "deploy.sh"
    text = script.read_text(encoding="utf-8")
    script.write_text(text.replace("/hopsfs/Resources", str(uploads)), encoding="utf-8")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    hops = bin_dir / "hops"
    hops.write_text(f'#!/bin/bash\necho "$@" >> {tmp_path}/calls\n')
    hops.chmod(0o755)
    # The script's python3 needs PyYAML, as the Terminal's has.
    # A symlink to the interpreter would run it outside its virtual environment, without the packages.
    python3 = bin_dir / "python3"
    python3.write_text(f'#!/bin/bash\nexec "{sys.executable}" "$@"\n')
    python3.chmod(0o755)
    return uploads, script, {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"}


def test_a_gold_layer_starts_with_the_runner_and_its_first_marts_dbt_project(
    tmp_path, monkeypatch
):
    # The layer's own tests run here, and its runner keeps microsecond timestamps, which pandas 1 cannot hold.
    pytest.importorskip("pandas", minversion="2")
    _created(tmp_path, monkeypatch, "gold", GOLD_ANSWERS)
    layer = tmp_path / "hops-sales" / "sales-gold"
    mart = _doc(layer)["marts"][0]["slug"]
    assert _files(layer) >= {
        "run_layer.py",
        "deploy.sh",
        "tests/conftest.py",
        "tests/test_runner.py",
        f"marts/{mart}/dbt_project.yml",
        f"marts/{mart}/profiles.yml",
        f"marts/{mart}/macros/analytics.sql",
    }
    assert not (layer / "dbt").exists()
    done = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-c", os.devnull, "--rootdir", "."]
        + ["-p", "no:cacheprovider", "tests/test_runner.py"],
        cwd=layer,
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stdout + done.stderr


@pytest.mark.skipif(sys.platform == "win32", reason="deploy.sh is a bash script")
def test_the_gold_deploy_script_deploys_each_marts_jobs(tmp_path):
    layer = tmp_path / "shop-gold"
    shutil.copytree(analytics.DBT_LAYER, layer)
    shutil.move(layer / "dbt", layer / "marts" / "sales")
    (layer / "marts" / "returns").mkdir()
    marts = [
        {
            "slug": "sales",
            "jobs": [{"name": "shop-gold-sales-daily", "cadence": "daily"}],
        },
        {
            "slug": "returns",
            "jobs": [{"name": "shop-gold-returns-weekly", "cadence": "weekly"}],
        },
    ]
    spec = {"layer": {"kind": "gold"}, "marts": marts}
    (layer / "system.yaml").write_text(yaml.safe_dump(spec))
    uploads, script, env = _deploying(tmp_path, layer)

    subprocess.run([str(script), "returns"], env=env, check=True)
    calls = (tmp_path / "calls").read_text().splitlines()
    assert [c.split()[2] for c in calls] == ["shop-gold-returns-weekly"]
    assert "--args --mart returns --cadence weekly --code-dir" in calls[0]
    uploaded = _files(uploads / "shop-gold")
    assert {
        "run_layer.py",
        "system.yaml",
        "marts/sales/macros/analytics.sql",
    } <= uploaded


@pytest.mark.skipif(sys.platform == "win32", reason="deploy.sh is a bash script")
def test_the_silver_deploy_script_deploys_the_jobs_the_record_lists(tmp_path):
    layer = tmp_path / "shop-silver"
    shutil.copytree(analytics.DBT_LAYER, layer)
    jobs = [
        {"name": "shop-silver-hourly", "cadence": "hourly", "tables": ["a"]},
        {"name": "shop-silver-daily", "cadence": "daily", "tables": ["b"]},
    ]
    spec = {"layer": {"kind": "silver"}, "outputs": {"jobs": jobs}}
    (layer / "system.yaml").write_text(yaml.safe_dump(spec))
    (layer / "dbt" / "target").mkdir()
    uploads, script, env = _deploying(tmp_path, layer)

    subprocess.run([str(script)], env=env, check=True)
    calls = (tmp_path / "calls").read_text().splitlines()
    assert [c.split()[2] for c in calls] == ["shop-silver-hourly", "shop-silver-daily"]
    assert f"--args --cadence hourly --code-dir {uploads}/shop-silver" in calls[0]
    uploaded = _files(uploads / "shop-silver")
    assert {"run_layer.py", "system.yaml", "dbt/macros/analytics.sql"} <= uploaded
    assert not (uploads / "shop-silver" / "dbt" / "target").exists()

    (tmp_path / "calls").unlink()
    subprocess.run([str(script), "daily"], env=env, check=True)
    assert (tmp_path / "calls").read_text().split()[2] == "shop-silver-daily"


def test_silver_settings_not_answered_are_the_factory_forms_defaults(
    tmp_path, monkeypatch
):
    assert _silver(tmp_path, monkeypatch, ANSWERS, []).exit_code == 0
    written = tmp_path / "hops-customers" / "customers-silver" / "system.yaml"
    doc = yaml.safe_load(written.read_text(encoding="utf-8"))
    template = yaml.safe_load(
        (analytics.TEMPLATE / "system.yaml").read_text(encoding="utf-8")
    )
    assert doc["history"] == template["history"] == "full"
    assert doc["late_data"] == template["late_data"] == {"lookback": "interval"}


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        ({"history": "scd9"}, "history must be one of"),
        ({"lookback": "3h"}, "lookback must be one of"),
        ({"max_reject_pct": 120}, "max_reject_pct must be"),
        ({"freshness_hours": 0}, "freshness_hours must be"),
    ],
)
def test_silver_refuses_settings_it_cannot_build(
    tmp_path, monkeypatch, change, problem
):
    done = _silver(tmp_path, monkeypatch, {**ANSWERS, **change}, [])
    assert done.exit_code != 0 and problem in done.output


def test_delete_stops_on_a_feature_group_error_other_than_missing(
    tmp_path, monkeypatch
):
    target = tmp_path / "customers-silver"
    target.mkdir()
    (target / "system.yaml").write_text(
        yaml.safe_dump(
            {"outputs": {"tables": [{"name": "gone"}, {"name": "customers"}]}}
        ),
        encoding="utf-8",
    )
    events = []

    def get_feature_group(name, version):
        if name == "gone":
            return
        raise RuntimeError("403 Forbidden")

    project = SimpleNamespace(
        get_job_api=lambda: SimpleNamespace(get_job=lambda name: None),
        get_feature_store=lambda: SimpleNamespace(get_feature_group=get_feature_group),
    )
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    from hopsworks_common.core import ml_system_api

    monkeypatch.setattr(
        ml_system_api, "_list", lambda: [{"id": 7, "name": "L", "pathToCode": "x"}]
    )
    monkeypatch.setattr(ml_system_api, "_remove", lambda i: events.append(i))
    monkeypatch.setattr(mlsystem, "_local_dir", lambda e: target)
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "L", "--assets", "--yes"]
    )
    assert done.exit_code != 0
    # The layer stays listed and its directory kept, to be deleted again.
    assert events == [] and target.exists()


def _delta_table(path, rows, days, commit_ms):
    """A Delta table of `rows` rows spread over `days`, its commit dated `commit_ms`."""
    from datetime import datetime, timedelta, timezone

    write_deltalake = pytest.importorskip("deltalake").write_deltalake
    pa = pytest.importorskip("pyarrow")

    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    # A pyarrow table, which deltalake takes with every pandas the matrix installs.
    write_deltalake(
        str(path),
        pa.table(
            {
                "id": list(range(rows)),
                "ts": [start + timedelta(days=days * i / rows) for i in range(rows)],
            }
        ),
    )
    # Back-date the commit, as an old write would be.
    log = path / "_delta_log" / "00000000000000000000.json"
    actions = [json.loads(line) for line in log.read_text().splitlines() if line]
    for action in actions:
        if "commitInfo" in action:
            action["commitInfo"]["timestamp"] = commit_ms
    log.write_text("".join(json.dumps(a) + "\n" for a in actions))


def test_status_reports_freshness_rejects_and_layout(tmp_path, monkeypatch):
    from datetime import datetime, timedelta, timezone

    from hopsworks.cli import health, silver_status

    db = tmp_path / "featurestore" / "demo_featurestore.db"
    old = int((datetime.now(timezone.utc) - timedelta(hours=40)).timestamp() * 1000)
    fresh = int(datetime.now(timezone.utc).timestamp() * 1000)
    _delta_table(db / "orders_1", 90, 10, old)
    _delta_table(db / "orders_rejects_1", 10, 10, fresh)
    monkeypatch.setenv("HOPSFS_MOUNT", str(tmp_path))

    class Cursor:
        def execute(self, sql):
            self.n = 90 if '"orders_1"' in sql else 10

        def fetchone(self):
            return (self.n,)

    conn = SimpleNamespace(cursor=Cursor, close=lambda: None)
    project = SimpleNamespace(
        name="Demo",
        get_trino_api=lambda: SimpleNamespace(connect=lambda **kw: conn),
        get_job_api=lambda: SimpleNamespace(get_job=lambda name: None),
    )
    doc = {
        "layer": {"name": "Orders silver", "kind": "silver"},
        "freshness": {"max_age_hours": 26},
        "quality": {"max_reject_pct": 5},
        "outputs": {
            "tables": [{"name": "orders", "version": 1}],
            "rejects": [{"name": "orders_rejects", "version": 1}],
            "job": {"name": "orders-silver"},
        },
    }
    facts = silver_status.collect(project, doc, "orders-silver")
    orders = facts["tables"][0]
    assert orders["rows"] == 90 and orders["reject_pct"] == 10.0
    assert orders["layout"]["active_files"] == 1
    assert any(p.startswith("stale:") for p in orders["problems"])
    assert any(p.startswith("rejects: 10.0%") for p in orders["problems"])
    # A missing job counts as a failure, with the table problems: failing.
    assert facts["overall"] == "failing" and facts["counts"]["broken_jobs"] == 1
    assert facts["counts"]["table_problems"] == 1
    # The job is gone, which the report shows as missing.
    assert facts["jobs"][0]["missing"] is True
    page = health.render(facts, None)
    assert "tablesSection" in page and '"tables": [' in page


def test_partition_advisor_partitions_only_large_tables(tmp_path):
    advisor = _load_advisor()
    _delta_table(tmp_path / "small_1", 1000, 30, 0)
    facts = advisor.evidence(tmp_path / "small_1", "ts")
    assert facts["rows"] == 1000 and facts["files"] == 1
    assert 29 * 86_400 < facts["span_seconds"] <= 30 * 86_400
    assert advisor.recommend(facts)["decision"] == "none"

    gib = advisor.GIB
    big = {"total_bytes": 400 * gib, "rows": 10**10, "span_seconds": 365 * 86_400}
    # 400 GiB over a year: about 47 MiB an hour, 1.1 GiB a day.
    assert advisor.recommend(big)["granularity"] == "day"
    huge = {**big, "total_bytes": 4000 * gib}
    assert advisor.recommend(huge)["granularity"] == "hour"
    sparse = {**big, "total_bytes": 20 * gib}
    assert advisor.recommend(sparse)["granularity"] == "week"
    tiny_rate = {**big, "total_bytes": 2 * gib}
    assert advisor.recommend(tiny_rate)["decision"] == "none"


def test_partition_advisor_reads_only_the_current_delta_snapshot(tmp_path):
    from datetime import datetime, timezone

    write_deltalake = pytest.importorskip("deltalake").write_deltalake
    pa = pytest.importorskip("pyarrow")
    advisor = _load_advisor()
    _delta_table(tmp_path / "t_1", 1000, 30, 0)
    # An overwrite leaves the first file on disk until vacuum.
    write_deltalake(
        str(tmp_path / "t_1"),
        pa.table({"id": [1, 2], "ts": [datetime(2026, 1, 1, tzinfo=timezone.utc)] * 2}),
        mode="overwrite",
    )
    assert len(list((tmp_path / "t_1").glob("*.parquet"))) == 2
    facts = advisor.evidence(tmp_path / "t_1", "ts")
    assert facts["files"] == 1 and facts["rows"] == 2
    from deltalake import DeltaTable

    DeltaTable(str(tmp_path / "t_1")).create_checkpoint()
    for commit in (tmp_path / "t_1" / "_delta_log").glob("*.json"):
        commit.unlink()
    assert advisor.evidence(tmp_path / "t_1", "ts")["rows"] == 2


def _load_advisor():
    import importlib.util

    path = (
        analytics.TEMPLATE.parents[2]
        / "hops-partitioning"
        / "scripts"
        / "partition_advisor.py"
    )
    spec = importlib.util.spec_from_file_location("partition_advisor", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _layer_dir(tmp_path, doc):
    target = tmp_path / "customers-silver"
    target.mkdir()
    (target / "system.yaml").write_text(yaml.safe_dump(doc), encoding="utf-8")
    return target


def _run(monkeypatch, target, tags, argv, versions=(1,), superset=None):
    """Run `hops factory system <argv>` on the layer at `target`, recording what is deleted."""
    from hopsworks_common.core import ml_system_api

    events = []

    def feature_group(name, version):
        return SimpleNamespace(
            name=name,
            version=version,
            get_tags=lambda: tags.get(name, {}),
            delete=lambda: events.append(f"fg {name}"),
        )

    fs = SimpleNamespace(
        get_feature_group=feature_group,
        get_feature_groups=lambda name: [feature_group(name, v) for v in versions],
    )
    monkeypatch.setattr(
        session,
        "get_project",
        lambda ctx: SimpleNamespace(
            get_job_api=lambda: SimpleNamespace(
                get_job=lambda name: SimpleNamespace(
                    delete=lambda: events.append(f"job {name}")
                )
            ),
            get_feature_store=lambda: fs,
            get_superset_api=lambda: superset,
        ),
    )
    monkeypatch.setattr(
        ml_system_api,
        "_list",
        lambda: [
            {
                "id": 7,
                "name": "L",
                "pathToCode": f"/Projects/demo/Resources/{target.name}",
            }
        ],
    )
    monkeypatch.setattr(ml_system_api, "_remove", lambda i: events.append("entry"))
    monkeypatch.setattr(mlsystem, "_local_dir", lambda e: target)
    monkeypatch.setattr(teardown, "require_data_owner", lambda project: None)
    done = CliRunner().invoke(cli, ["factory", "system", *argv])
    return done, events


def _delete(monkeypatch, target, tags, args, **given):
    return _run(monkeypatch, target, tags, ["delete", "L", *args, "--yes"], **given)


def _doc(target):
    return yaml.safe_load((target / "system.yaml").read_text(encoding="utf-8"))


SILVER = {
    "layer": {"kind": "silver"},
    "sources": [
        {"name": "crm", "version": 1, "cadence": "daily"},
        {"name": "clicks", "version": 1, "cadence": "hourly"},
    ],
    "schedule": {
        "cadence": "daily",
        "cadences": {
            "daily": {"cron": "0 0 1 * * ?", "max_catchup_runs": 14},
            "hourly": {"cron": "0 0 * * * ?", "max_catchup_runs": 48},
        },
    },
    "freshness": {"max_age_hours": {"daily": 26, "hourly": 2}},
    "outputs": {
        "tables": [
            {"name": "customers", "cadence": "daily"},
            {"name": "sessions", "cadence": "hourly"},
        ],
        "rejects": [{"name": "sessions_rejects"}],
        "jobs": [
            {"name": "l-silver-daily", "cadence": "daily", "tables": ["customers"]},
            {"name": "l-silver-hourly", "cadence": "hourly", "tables": ["sessions"]},
        ],
        "applied_spec": {
            "sources": [
                {"name": "crm", "version": 1, "cadence": "daily"},
                {"name": "clicks", "version": 1, "cadence": "hourly"},
            ]
        },
    },
}

GOLD = {
    "layer": {"kind": "gold", "slug": "sales-gold"},
    "sources": [{"name": "customers", "version": 1}],
    "marts": [
        {
            "slug": "sales",
            "tables": [
                {"name": "fct_orders", "kind": "fact"},
                {"name": "dim_customer", "kind": "dimension"},
            ],
            "jobs": [
                {"name": "g-sales-daily", "tables": ["fct_orders", "dim_customer"]}
            ],
        },
        {
            "slug": "churn",
            "tables": [
                {"name": "fct_churn", "kind": "fact"},
                {"name": "dim_customer", "kind": "dimension", "shared": True},
            ],
            "jobs": [
                {"name": "g-churn-weekly", "tables": ["fct_churn"]},
                {"name": "g-churn-hourly", "tables": ["fct_churn"]},
            ],
        },
    ],
}


def test_delete_silver_with_assets_removes_the_entry_last(tmp_path, monkeypatch):
    target = _layer_dir(tmp_path, SILVER)
    done, events = _delete(monkeypatch, target, {}, ["--assets"])
    assert done.exit_code == 0, done.output
    assert events == [
        "job l-silver-daily",
        "job l-silver-hourly",
        "fg customers",
        "fg sessions",
        "fg sessions_rejects",
        "entry",
    ]
    assert not target.exists()


def test_delete_gold_deletes_every_mart_and_a_shared_dimension_once(
    tmp_path, monkeypatch
):
    target = _layer_dir(tmp_path, GOLD)
    done, events = _delete(monkeypatch, target, {}, ["--assets"])
    assert done.exit_code == 0, done.output
    assert sorted(e for e in events if e.startswith("fg")) == [
        "fg dim_customer",
        "fg fct_churn",
        "fg fct_orders",
    ]
    assert events[-1] == "entry"


def test_delete_gold_deletes_the_dashboards_its_marts_record(tmp_path, monkeypatch):
    recorded = [{"name": "Orders", "id": 4, "url": "https://h/4"}, {"name": "No id"}]
    doc = {**GOLD, "marts": [{**GOLD["marts"][0], "dashboards": recorded}]}
    target = _layer_dir(tmp_path, doc)
    asked = []
    monkeypatch.setattr(
        teardown.Deleter,
        "_dashboard",
        lambda self, asset: asked.append((asset.name, asset.id)) or "deleted",
    )

    done, events = _delete(monkeypatch, target, {}, ["--assets"])

    assert done.exit_code == 0, done.output
    # By the recorded id alone; a dashboard without one is never guessed at.
    assert asked == [("Orders", 4)]
    assert events[-1] == "entry"


def test_delete_bronze_deletes_the_dashboard_it_records(tmp_path, monkeypatch):
    bronze = {
        "layer": {"kind": "bronze"},
        "outputs": {
            "tables": [{"name": "clicks", "cadence": "hourly"}],
            "jobs": [{"name": "l-hourly", "cadence": "hourly"}],
            "dashboards": [{"name": "L: traffic, conversion and sales", "id": 6}],
        },
    }
    target = _layer_dir(tmp_path, bronze)
    asked = []
    monkeypatch.setattr(
        teardown.Deleter,
        "_dashboard",
        lambda self, asset: asked.append((asset.name, asset.id)) or "deleted",
    )

    done, events = _delete(monkeypatch, target, {}, ["--assets"])

    assert done.exit_code == 0, done.output
    assert asked == [("L: traffic, conversion and sales", 6)]
    assert events == ["job l-hourly", "fg clicks", "entry"]


def test_a_refused_gold_delete_keeps_its_dashboards(tmp_path, monkeypatch):
    doc = {
        **GOLD,
        "marts": [{**GOLD["marts"][0], "dashboards": [{"name": "Orders", "id": 4}]}],
    }
    target = _layer_dir(tmp_path, doc)
    monkeypatch.setattr(
        teardown.Deleter, "_dashboard", lambda self, asset: pytest.fail("deleted")
    )

    done, events = _delete(
        monkeypatch,
        target,
        {"fct_orders": {"analytics_table": '{"layer": "silver"}'}},
        ["--assets"],
    )

    assert done.exit_code != 0 and events == []


def test_a_superset_that_cannot_be_read_keeps_the_layer_that_records_its_dashboard(
    tmp_path, monkeypatch
):
    doc = {
        **GOLD,
        "marts": [{**GOLD["marts"][0], "dashboards": [{"name": "Orders", "id": 4}]}],
    }
    from unittest.mock import Mock

    target = _layer_dir(tmp_path, doc)
    superset = Mock()
    superset.get_dashboard.side_effect = ConnectionError("no route to superset")

    done, events = _delete(monkeypatch, target, {}, ["--assets"], superset=superset)

    assert done.exit_code != 0 and events == []
    assert "Could not delete dashboard Orders (id 4)" in done.output
    assert "no route to superset" in done.output
    assert _doc(target)["marts"][0]["dashboards"] == [{"name": "Orders", "id": 4}]


def test_a_service_with_another_id_stops_the_delete_before_the_dashboards(monkeypatch):
    """The refusal says that nothing was deleted, so the dashboards must still be there."""
    from unittest.mock import Mock

    project = Mock()
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    replaced = SimpleNamespace(id=10)
    project.get_semantic_layer_api.return_value.get_project.return_value = replaced
    monkeypatch.setattr(
        teardown.Deleter, "_dashboard", lambda self, asset: pytest.fail("deleted")
    )
    doc = {
        "layer": {"kind": "bronze"},
        "outputs": {
            "semantic_project": {"name": "sales", "id": 9, "created": True},
            "dashboards": [{"name": "Sales", "id": 4}],
        },
    }

    with pytest.raises(click.ClickException) as refused:
        analytics.delete_assets(None, doc, [], [], whole_layer=True)

    assert refused.value.message == (
        "semantic project sales has id 10. The layer recorded 9. Nothing was deleted."
    )


def test_delete_without_assets_only_forgets_the_entry(tmp_path, monkeypatch):
    target = _layer_dir(tmp_path, GOLD)
    done, events = _delete(monkeypatch, target, {}, [])
    assert done.exit_code == 0, done.output
    assert events == ["entry"] and target.exists()


@pytest.mark.parametrize(
    ("doc", "tags", "why"),
    [
        # A source listed among the outputs by mistake.
        (
            {**SILVER, "outputs": {"tables": [{"name": "crm"}]}},
            {},
            "a source of this system",
        ),
        (SILVER, {"customers": {"analytics_table": '{"layer": "bronze"}'}}, "bronze"),
        # Gold never deletes silver.
        (GOLD, {"fct_orders": {"analytics_table": '{"layer": "silver"}'}}, "silver"),
    ],
)
def test_delete_never_deletes_a_lower_layer(tmp_path, monkeypatch, doc, tags, why):
    target = _layer_dir(tmp_path, doc)
    done, events = _delete(monkeypatch, target, tags, ["--assets"])
    assert done.exit_code != 0 and why in done.output
    # Refused before anything was deleted.
    assert events == [] and target.exists()


def _answers_file(tmp_path, answers):
    path = tmp_path / "answers.json"
    path.write_text(json.dumps(answers), encoding="utf-8")
    return str(path)


MART = {
    "slug": "returns",
    "name": "Returns",
    "cadence": "weekly",
    "requirements": {
        "analysts": "merchandising",
        "example_queries": "returns in March 2024 are about 4% of orders",
        "grain": {"represents": "one returned article", "type": "transaction"},
        "on_check_failure": "quarantine",
    },
}


GOLD_ANSWERS = {
    "slug": "sales-gold",
    "name": "Sales gold",
    "queries": "revenue by week and region",
    "modeling": "snowflake",
    "sources": [{"name": "customers"}, {"name": "orders", "version": 2}],
    "standards": {"naming": "our naming"},
    "mart": MART,
}


def test_gold_records_the_layer_and_its_first_mart(tmp_path, monkeypatch):
    registered = []
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        mlsystem,
        "register",
        lambda ctx, target, name=None, factory=None: (
            registered.append((target, name)) or {}
        ),
    )
    path = _answers_file(tmp_path, GOLD_ANSWERS)
    done = _create(monkeypatch, "gold", path, "--no-launch")
    assert done.exit_code == 0, done.output
    target = tmp_path / "hops-sales" / "sales-gold"
    doc = _doc(target)
    assert doc["layer"]["kind"] == "gold" and doc["layer"]["modeling"] == "snowflake"
    assert doc["sources"] == [
        {"name": "customers", "version": 1},
        {"name": "orders", "version": 2},
    ]
    # The user's standard is kept, the rest proposed.
    assert doc["standards"]["naming"] == "our naming"
    assert doc["standards"]["quality"] == analytics.DEFAULT_STANDARDS["quality"]
    assert [m["slug"] for m in doc["marts"]] == ["returns"]
    assert "Data marts" in (target / "AGENTS.md").read_text(encoding="utf-8")
    assert registered == [(target, "Sales gold")]
    assert "hops factory launch -- '/hops-gold sales-gold'" in done.output


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        ({"sources": []}, "at least one silver feature group"),
        ({"modeling": "galaxy"}, "modeling must be one of"),
        ({"mart": "returns"}, "needs a data mart"),
        ({"standards": {"style": "x"}}, "standards takes"),
    ],
)
def test_gold_refuses_bad_answers(tmp_path, monkeypatch, change, problem):
    monkeypatch.chdir(tmp_path)
    path = _answers_file(tmp_path, {**GOLD_ANSWERS, **change})
    done = _create(monkeypatch, "gold", path)
    assert done.exit_code != 0 and problem in done.output
    assert not (tmp_path / "hops-sales" / "sales-gold").exists()


def test_silver_refuses_an_unknown_source_cadence(tmp_path, monkeypatch):
    answers = {**ANSWERS, "sources": [{"name": "crm", "cadence": "monthly"}]}
    done = _silver(tmp_path, monkeypatch, answers, [])
    assert done.exit_code != 0 and "source crm: cadence must be one of" in done.output


def test_status_reads_every_job_and_each_tables_cadence_target(tmp_path, monkeypatch):
    from datetime import datetime, timedelta, timezone

    from hopsworks.cli import silver_status

    db = tmp_path / "featurestore" / "demo_featurestore.db"
    old = int((datetime.now(timezone.utc) - timedelta(hours=5)).timestamp() * 1000)
    _delta_table(db / "clicks_1", 10, 1, old)
    _delta_table(db / "products_1", 10, 1, old)
    monkeypatch.setenv("HOPSFS_MOUNT", str(tmp_path))
    project = SimpleNamespace(
        name="Demo",
        get_trino_api=lambda: (_ for _ in ()).throw(RuntimeError("no trino")),
        get_job_api=lambda: SimpleNamespace(get_job=lambda name: None),
    )
    doc = {
        "freshness": {"max_age_hours": {"hourly": 2, "daily": 26}},
        "outputs": {
            "tables": [
                {"name": "clicks", "cadence": "hourly"},
                {"name": "products", "cadence": "daily"},
            ],
            "jobs": [
                {"name": "l-silver-hourly", "cadence": "hourly"},
                {"name": "l-silver-daily", "cadence": "daily"},
            ],
        },
    }
    facts = silver_status.collect(project, doc, "l")
    assert [j["name"] for j in facts["jobs"]] == ["l-silver-hourly", "l-silver-daily"]
    clicks, products = facts["tables"]
    # Five hours old: stale for an hourly table, fresh for a daily one.
    assert clicks["max_age_hours"] == 2 and clicks["problems"]
    assert products["max_age_hours"] == 26 and not products["problems"]


def test_status_reads_gold_tables_with_their_marts_freshness():
    from hopsworks.cli import silver_status

    doc = {**GOLD, "marts": [{**GOLD["marts"][0], "freshness_hours": 30}]}
    tables = analytics.layer_tables(doc)
    assert [(t["name"], t["kind"], t["mart"]) for t in tables] == [
        ("fct_orders", "gold", "sales"),
        ("dim_customer", "gold", "sales"),
    ]
    assert silver_status._freshness(doc, tables[0]) == 30
    assert [j["mart"] for j in analytics.layer_jobs(GOLD)] == [
        "sales",
        "churn",
        "churn",
    ]


def _created(tmp_path, monkeypatch, kind, answers):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        mlsystem, "register", lambda ctx, target, name=None, factory=None: {}
    )
    done = _create(monkeypatch, kind, _answers_file(tmp_path, answers), "--no-launch")
    assert done.exit_code == 0, done.output
    return done


def test_silver_and_gold_share_one_analytics_repository(tmp_path, monkeypatch):
    _created(tmp_path, monkeypatch, "silver", {**ANSWERS, "slug": "shop-silver"})
    repo = tmp_path / "hops-shop"
    silver = _doc(repo / "shop-silver")
    assert silver["layer"]["repo"] == {"name": "hops-shop"}
    # The silver layer builds orders, which the gold layer reads.
    silver["outputs"]["tables"] = [{"name": "orders", "version": 1}]
    (repo / "shop-silver" / "system.yaml").write_text(
        yaml.safe_dump(silver), encoding="utf-8"
    )
    gold = {
        **GOLD_ANSWERS,
        "slug": "sales-gold",
        "sources": [{"name": "orders"}],
    }
    _created(tmp_path, monkeypatch, "gold", gold)
    # Its slug names another analytics, but it joins the silver layer's.
    assert (repo / "sales-gold" / "system.yaml").is_file()
    assert _doc(repo / "sales-gold")["layer"]["repo"] == {"name": "hops-shop"}
    assert not (tmp_path / "hops-sales").exists()
    assert (repo / ".git").is_dir() and not (repo / "sales-gold" / ".git").exists()
    found = CliRunner().invoke(cli, ["factory", "system", "dir", "sales-gold"])
    assert found.exit_code == 0 and found.output.strip() == str(repo / "sales-gold")


def test_a_layer_can_name_its_repository(tmp_path, monkeypatch):
    _created(tmp_path, monkeypatch, "gold", {**GOLD_ANSWERS, "repo": "hops-retail"})
    assert (tmp_path / "hops-retail" / "sales-gold" / "system.yaml").is_file()
    bad = _answers_file(tmp_path, {**GOLD_ANSWERS, "repo": "../escape"})
    done = _create(monkeypatch, "gold", bad)
    assert done.exit_code != 0 and "repo must be hops-" in done.output


def test_a_layer_can_store_its_code_in_an_existing_repository(tmp_path, monkeypatch):
    url = "git@bitbucket.org:acme/retail.git"
    answers = {**GOLD_ANSWERS, "repo": {"create": False, "url": url}}
    _created(tmp_path, monkeypatch, "gold", answers)
    doc = _doc(tmp_path / "hops-sales" / "sales-gold")
    assert doc["layer"]["repo"] == {
        "name": "hops-sales",
        "url": url,
        "provider": "bitbucket",
    }
    bad = _answers_file(tmp_path, {**GOLD_ANSWERS, "repo": {"create": False}})
    done = _create(monkeypatch, "gold", bad)
    assert done.exit_code != 0 and "give the URL" in done.output


def test_delete_assets_deletes_jobs_then_tables_and_keeps_the_system(
    tmp_path, monkeypatch
):
    target = _layer_dir(tmp_path, GOLD)
    done, events = _run(
        monkeypatch,
        target,
        {},
        ["delete-assets", "L", "--job", "g-churn-weekly", "--table", "fct_churn:1"],
    )
    assert done.exit_code == 0, done.output
    assert events == ["job g-churn-weekly", "fg fct_churn"]
    assert target.exists()


@pytest.mark.parametrize(
    ("table", "tags", "why"),
    [
        ("customers", {}, "a source of this system"),
        ("orders", {"orders": {"analytics_table": '{"layer": "silver"}'}}, "silver"),
    ],
)
def test_delete_assets_never_deletes_what_the_system_reads(
    tmp_path, monkeypatch, table, tags, why
):
    target = _layer_dir(tmp_path, GOLD)
    done, events = _run(
        monkeypatch,
        target,
        tags,
        ["delete-assets", "L", "--job", "g-sales-daily", "--table", table],
    )
    assert done.exit_code != 0 and why in done.output
    # Refused before the job went too.
    assert events == []


def test_an_ml_system_never_deletes_a_analytics_table(tmp_path, monkeypatch):
    target = _layer_dir(tmp_path, {"requirements": {"data_sources": []}})
    done, events = _run(
        monkeypatch,
        target,
        {"orders": {"analytics_table": '{"layer": "gold"}'}},
        ["delete-assets", "L", "--table", "orders"],
    )
    assert done.exit_code != 0 and "gold" in done.output
    assert events == []


def test_an_ingestion_system_deletes_only_the_bronze_tables_it_loads(
    tmp_path, monkeypatch
):
    ingested = {"feature_group": "shop_customers", "version": 1}
    doc = {
        "requirements": {"data_sources": []},
        "ingestion": {"sources": [{"tables": [{"ingested": ingested}]}]},
    }
    bronze = '{"layer": "bronze"}'
    tags = {
        "shop_customers": {"analytics_table": bronze},
        "orders": {"analytics_table": bronze},
    }
    target = _layer_dir(tmp_path, doc)
    done, events = _run(
        monkeypatch, target, tags, ["delete-assets", "L", "--table", "orders"]
    )
    assert done.exit_code != 0 and "bronze" in done.output
    assert events == []
    done, events = _run(
        monkeypatch, target, tags, ["delete-assets", "L", "--table", "shop_customers"]
    )
    assert done.exit_code == 0, done.output
    assert events == ["fg shop_customers"]


def test_the_system_commands_are_the_same_for_every_factory():
    from hopsworks.cli.commands.factory import factory_group

    system = factory_group.get_command(None, "system")
    assert sorted(system.list_commands(None)) == [
        "delete",
        "delete-assets",
        "dir",
        "lease",
        "list",
        "register",
        "remove",
        "status",
        "write-doc",
    ]
    for name in ("analytics", "mlsystem"):
        assert factory_group.get_command(None, name) is None


def test_a_mart_asks_for_dashboards_and_builds_them_last(tmp_path, monkeypatch):
    mart = {
        **GOLD_ANSWERS["mart"],
        "requirements": {
            **GOLD_ANSWERS["mart"]["requirements"],
            "dashboards": "Weekly returns by product group for merchandising",
        },
    }
    _created(tmp_path, monkeypatch, "gold", {**GOLD_ANSWERS, "mart": mart})
    [built] = _doc(tmp_path / "hops-sales" / "sales-gold")["marts"]
    assert built["requirements"]["dashboards"].startswith("Weekly returns")
    assert list(built["phases"])[-1] == "dashboards"


BRONZE_ANSWERS = {
    "slug": "clickstream-bronze",
    "name": "Synthetic clickstream",
    "lifecycle": "dev",
    "reference_code": "clickstream_bronze",
}


def test_bronze_copies_the_generator_and_records_its_tables_and_jobs(
    tmp_path, monkeypatch
):
    done = _created(tmp_path, monkeypatch, "bronze", BRONZE_ANSWERS)
    target = tmp_path / "hops-clickstream" / "clickstream-bronze"
    doc = _doc(target)
    assert (
        doc["layer"]["kind"] == "bronze"
        and doc["layer"]["name"] == "Synthetic clickstream"
    )
    assert doc["layer"]["repo"] == {"name": "hops-clickstream"}
    assert doc["generator"] == {
        "reference": "clickstream_bronze",
        "program": "clickstream.py",
        "environment": "python-feature-pipeline",
        "backfill": {"args": "--mode backfill"},
    }
    assert [t["name"] for t in doc["tables"]] == [
        "clickstream_customers",
        "clickstream_products",
        "clickstream_orders",
        "clickstream_clicks",
        "clickstream_fct_sessions",
        "clickstream_fct_product_activity",
        "clickstream_fct_order_lines",
    ]
    assert {c: v["args"] for c, v in doc["schedule"]["cadences"].items()} == {
        "hourly": "--mode clicks",
        "daily": "--mode daily",
    }
    assert doc["freshness"] == {"max_age_hours": {"hourly": 2, "daily": 26}}
    # The program and its tests are the layer's code; bronze.yaml lives on in system.yaml.
    assert (target / "clickstream.py").is_file()
    assert (target / "tests" / "test_clickstream.py").is_file()
    assert not (target / "bronze.yaml").exists()
    assert "hops factory launch -- '/hops-bronze clickstream-bronze'" in done.output


def test_bronze_records_the_metrics_and_the_dashboard_its_generator_has(
    tmp_path, monkeypatch
):
    _created(tmp_path, monkeypatch, "bronze", BRONZE_ANSWERS)
    target = tmp_path / "hops-clickstream" / "clickstream-bronze"
    doc = _doc(target)
    assert doc["semantic_project"] == {
        "name": "clickstream_bronze",
        "path": "semantic",
    }
    definitions = target / "semantic" / "models"
    assert (definitions / "clickstream.yml").is_file()
    assert (definitions / "saved" / "daily_overview.sql").is_file()
    assert doc["dashboard"] == {"program": "clickstream_dashboard.py"}
    assert set(doc["reconcile"]) >= {"order_lines.revenue", "sessions.sessions"}
    # Both are built from the tables the backfill writes, before the jobs are scheduled.
    assert list(doc["phases"]) == [
        "code",
        "backfill",
        "semantic",
        "dashboard",
        "schedule",
        "verify",
    ]
    assert (target / "clickstream_dashboard.py").is_file()
    # The layer's own tests read its system.yaml, which has no bronze.yaml beside it.
    done = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-c", os.devnull, "--rootdir", "."]
        + ["-p", "no:cacheprovider", "tests/test_semantic.py", "-k", "not shop"],
        cwd=target,
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stdout + done.stderr


def test_bronze_without_metrics_has_only_its_own_phases(tmp_path, monkeypatch):
    plain = tmp_path / "plain_bronze"
    shutil.copytree(analytics.REFERENCES / "clickstream_bronze", plain)
    blueprint = yaml.safe_load((plain / "bronze.yaml").read_text(encoding="utf-8"))
    for key in ("semantic", "dashboard", "reconcile"):
        blueprint.pop(key)
    (plain / "bronze.yaml").write_text(yaml.safe_dump(blueprint), encoding="utf-8")
    monkeypatch.setattr(analytics, "REFERENCES", tmp_path)
    _created(
        tmp_path,
        monkeypatch,
        "bronze",
        {**BRONZE_ANSWERS, "reference_code": "plain_bronze"},
    )
    doc = _doc(tmp_path / "hops-clickstream" / "clickstream-bronze")
    assert list(doc["phases"]) == ["code", "backfill", "schedule", "verify"]
    assert not doc["semantic_project"] and not doc["dashboard"]


def test_bronze_refuses_a_generator_the_references_do_not_hold(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for generator in ("silver_template", "../clickstream_bronze", "missing_bronze"):
        path = _answers_file(tmp_path, {**BRONZE_ANSWERS, "reference_code": generator})
        done = _create(monkeypatch, "bronze", path, "--no-launch")
        assert done.exit_code != 0 and "clickstream_bronze" in done.output
    assert not (tmp_path / "hops-clickstream").exists()


SEMANTIC_ANSWERS = {
    "slug": "shop-semantic",
    "description": "An online shop's sales",
    "lifecycle": "dev",
    "reference_code": "ecommerce_semantic",
}


def test_semantic_copies_the_blueprint_and_records_its_parts(tmp_path, monkeypatch):
    done = _created(tmp_path, monkeypatch, "semantic", SEMANTIC_ANSWERS)
    target = tmp_path / "hops-shop" / "shop-semantic"
    doc = _doc(target)
    assert doc["layer"]["kind"] == "semantic"
    assert doc["layer"]["repo"] == {"name": "hops-shop"}
    assert doc["generator"] == {
        "reference": "ecommerce_semantic",
        "program": "ecommerce.py",
        "environment": "python-feature-pipeline",
        "backfill": {"args": "--mode backfill"},
    }
    assert [t["name"] for t in doc["tables"]] == [
        "ecommerce_customers",
        "ecommerce_products",
        "ecommerce_orders",
        "ecommerce_order_items",
    ]
    assert {c: v["args"] for c, v in doc["schedule"]["cadences"].items()} == {
        "daily": "--mode daily"
    }
    assert doc["semantic_project"] == {
        "name": "shop_semantic",
        "path": "semantic",
    }
    assert doc["app"] == {
        "name": "shop-semantic-chat",
        "path": "app",
        "environment": "python-agent-pipeline",
    }
    assert "order_items.revenue" in doc["reconcile"]
    assert list(doc["phases"]) == [
        "code",
        "backfill",
        "semantic",
        "verify",
        "app",
        "schedule",
    ]
    # The app answers from the semantic project the build registers.
    app = json.loads((target / "app" / "app.json").read_text())
    assert app["semantic_project"] == "shop_semantic" and app["examples"]
    for path in (
        "ecommerce.py",
        "semantic/models/ecommerce.yml",
        "semantic/models/saved/revenue_by_region_monthly.sql",
        "app/app.py",
        "app/translator.py",
        "app/static/app.js",
        "tests/test_translator.py",
        "AGENTS.md",
        ".gitignore",
    ):
        assert (target / path).is_file(), path
    assert not (target / "semantic.yaml").exists()
    assert "hops factory launch -- '/hops-semantic-layer shop-semantic'" in done.output


@pytest.mark.parametrize(
    "pick", [{"source": "DEFAULT"}, {"source": "EXTERNAL", "id": "openai/gpt-5.4"}]
)
def test_semantic_records_the_chat_apps_model_on_the_llm_gateway(
    tmp_path, monkeypatch, pick
):
    _created(tmp_path, monkeypatch, "semantic", {**SEMANTIC_ANSWERS, "llm": pick})

    assert _doc(tmp_path / "hops-shop" / "shop-semantic")["app"]["llm"] == pick


def test_semantic_refuses_an_llm_that_is_no_pick(tmp_path, monkeypatch):
    path = _answers_file(tmp_path, {**SEMANTIC_ANSWERS, "llm": "gpt-5.4"})

    done = _create(monkeypatch, "semantic", path, "--no-launch")

    assert done.exit_code != 0 and "llm" in done.output
    assert not (tmp_path / "hops-shop").exists()


def test_the_semantic_chat_app_asks_for_no_endpoint_or_key():
    from hopsworks.cli import commands

    references = (
        Path(commands.__file__).parents[2]
        / "skills"
        / "data"
        / "hops-analytics"
        / "references"
    )
    template = (
        Path(commands.__file__).parents[1] / "templates" / "hops-semantic-layer.md"
    )
    for path in (
        references / "ecommerce_semantic" / "app" / "app.py",
        references / "ecommerce_semantic" / "app" / "static" / "app.js",
        references / "semantic_template" / "AGENTS.md",
        template,
    ):
        text = path.read_text(encoding="utf-8")
        for variable in ("LLM_URL", "LLM_MODEL", "LLM_API_KEY"):
            assert variable not in text.replace("HOPSWORKS_LLM_MODEL", ""), path.name
    app = (references / "ecommerce_semantic" / "app" / "app.py").read_text("utf-8")
    assert "get_workload_llm_client(" in app
    guide = template.read_text(encoding="utf-8")
    assert (
        "`--llm <source>:<id>` when `app.llm` names a model other than the default"
        in guide
    )
    assert "never ask for an endpoint or an API key" in guide
    # A Terminal's own server listens on 8080.
    assert "APP_PORT=18080" in guide and "localhost:8080" not in guide


def test_the_semantic_chat_app_is_created_to_query_as_each_member():
    from hopsworks.cli import commands

    guide = (
        Path(commands.__file__).parents[1] / "templates" / "hops-semantic-layer.md"
    ).read_text(encoding="utf-8")

    [create] = re.findall(r"`(hops app create <app\.name> [^`]*)`", guide)
    assert "--semantic-access" in create
    # Each option is one the command takes.
    # The command groups load on first use.
    context = click.Context(cli)
    command = cli.get_command(context, "app").get_command(context, "create")
    options = {o for param in command.params for o in param.opts}
    assert set(re.findall(r"--[a-z-]+", create)) - options == set()


def test_semantic_refuses_a_blueprint_the_references_do_not_hold(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for blueprint in (
        "clickstream_bronze",
        "../ecommerce_semantic",
        "missing_semantic",
    ):
        path = _answers_file(
            tmp_path, {**SEMANTIC_ANSWERS, "reference_code": blueprint}
        )
        done = _create(monkeypatch, "semantic", path, "--no-launch")
        assert done.exit_code != 0 and "ecommerce_semantic" in done.output
    assert not (tmp_path / "hops-shop").exists()


def test_silver_joins_the_repository_of_the_bronze_layer_it_reads(
    tmp_path, monkeypatch
):
    _created(tmp_path, monkeypatch, "bronze", BRONZE_ANSWERS)
    repo = tmp_path / "hops-clickstream"
    bronze = _doc(repo / "clickstream-bronze")
    bronze["outputs"]["tables"] = [{"name": "clickstream_clicks", "version": 1}]
    (repo / "clickstream-bronze" / "system.yaml").write_text(
        yaml.safe_dump(bronze), encoding="utf-8"
    )
    silver = {
        **ANSWERS,
        "slug": "web-silver",
        "sources": [{"name": "clickstream_clicks"}],
    }
    _created(tmp_path, monkeypatch, "silver", silver)
    assert _doc(repo / "web-silver")["layer"]["repo"] == {"name": "hops-clickstream"}
    assert not (tmp_path / "hops-web").exists()


def test_delete_bronze_deletes_the_bronze_tables_it_wrote(tmp_path, monkeypatch):
    doc = {
        "layer": {"kind": "bronze"},
        "outputs": {
            "tables": [{"name": "clickstream_clicks", "cadence": "hourly"}],
            "jobs": [
                {"name": "c-backfill"},
                {"name": "c-hourly", "cadence": "hourly"},
            ],
        },
    }
    target = _layer_dir(tmp_path, doc)
    tags = {"clickstream_clicks": {"analytics_table": '{"layer": "bronze"}'}}
    done, events = _delete(monkeypatch, target, tags, ["--assets"])
    assert done.exit_code == 0, done.output
    assert events == [
        "job c-backfill",
        "job c-hourly",
        "fg clickstream_clicks",
        "entry",
    ]


def test_gold_names_its_first_mart_after_the_layer_when_the_form_does_not(
    tmp_path, monkeypatch
):
    answers = {
        **GOLD_ANSWERS,
        "description": "Sales for the regional managers",
        "mart": {"cadence": "hourly", "requirements": {"grain": {"type": "aggregate"}}},
    }
    _created(tmp_path, monkeypatch, "gold", answers)
    mart = _doc(tmp_path / "hops-sales" / "sales-gold")["marts"][0]
    assert (mart["slug"], mart["name"]) == ("sales", "Sales gold")
    assert mart["description"] == "Sales for the regional managers"
    assert mart["cadence"] == "hourly"
    # Requirements left blank are drafted by the build, not refused here.
    assert "example_queries" not in mart["requirements"]


def test_delete_assets_refuses_a_job_that_is_not_this_systems(tmp_path, monkeypatch):
    target = _layer_dir(tmp_path, GOLD)
    done, events = _run(
        monkeypatch, target, {}, ["delete-assets", "L", "--job", "nightly-export"]
    )
    assert done.exit_code != 0 and "not in sales-gold's system.yaml" in done.output
    assert events == []


def test_delete_assets_refuses_what_another_system_names(tmp_path, monkeypatch):
    target = _layer_dir(tmp_path, GOLD)
    monkeypatch.setattr(
        mlsystem,
        "_other_docs",
        lambda entry, directory, **kwargs: {
            "fraud": {"features": {"job": "g-churn-weekly"}}
        },
    )
    done, events = _run(
        monkeypatch, target, {}, ["delete-assets", "L", "--job", "g-churn-weekly"]
    )
    assert done.exit_code != 0 and "named by the system fraud" in done.output
    assert events == []


def test_delete_assets_takes_a_job_carrying_the_slug(tmp_path, monkeypatch):
    target = _layer_dir(tmp_path, GOLD)
    done, events = _run(
        monkeypatch,
        target,
        {},
        ["delete-assets", "L", "--job", "sales-gold-backfill"],
    )
    assert done.exit_code == 0, done.output
    assert events == ["job sales-gold-backfill"]


def test_delete_assets_needs_a_table_version_when_several_exist(tmp_path, monkeypatch):
    target = _layer_dir(tmp_path, GOLD)
    argv = ["delete-assets", "L", "--table", "fct_churn"]
    one, events = _run(monkeypatch, target, {}, argv)
    assert one.exit_code == 0, one.output
    assert events == ["fg fct_churn"]
    two, events = _run(monkeypatch, target, {}, argv, versions=(1, 2))
    assert two.exit_code != 0
    assert "has versions 1, 2; pass --table fct_churn:VERSION" in two.output
    assert events == []


@pytest.mark.parametrize(
    "doc",
    [
        {
            "layer": {"kind": "gold"},
            "marts": [{"tables": [{"name": "customers_silver_sales", "version": 1}]}],
        },
        {"writes": {"feature_group": "customers_silver_sales", "version": 1}},
    ],
    ids=["gold", "ml"],
)
def test_partial_cleanup_respects_the_recorded_table_version(
    tmp_path, monkeypatch, doc
):
    table = "customers_silver_sales"
    target = _layer_dir(tmp_path, doc)
    args = ["delete-assets", "L", "--job", "customers-silver-refresh", "--table"]

    refused, events = _run(
        monkeypatch, target, {}, [*args, f"{table}:2"], versions=(1, 2)
    )
    assert refused.exit_code == 1, refused.output
    assert f"{table} v2" in refused.output
    assert events == []

    deleted, events = _run(monkeypatch, target, {}, [*args, f"{table}:1"])
    assert deleted.exit_code == 0, deleted.output
    assert events == ["job customers-silver-refresh", f"fg {table}"]


def test_partial_cleanup_accepts_a_legacy_unversioned_output(tmp_path, monkeypatch):
    target = _layer_dir(tmp_path, {"writes": {"feature_group": "orders"}})
    done, events = _run(
        monkeypatch,
        target,
        {},
        ["delete-assets", "L", "--table", "orders"],
        versions=(3,),
    )
    assert done.exit_code == 0, done.output
    assert "orders v3" in done.output
    assert events == ["fg orders"]


@pytest.mark.parametrize("table", ["fct_churn:0", "fct_churn:abc", "fct_churn:", ":2"])
def test_partial_cleanup_rejects_an_invalid_table_version(tmp_path, monkeypatch, table):
    target = _layer_dir(tmp_path, GOLD)
    done, events = _run(
        monkeypatch,
        target,
        {},
        ["delete-assets", "L", "--job", "g-churn-weekly", "--table", table],
    )
    assert done.exit_code == 2
    assert "--table" in done.output
    assert events == []


@pytest.mark.parametrize(
    ("recorded", "expected"), [(None, 1), (3, 3), (2.0, 2), ("2", 2)]
)
def test_a_table_version_is_the_whole_number_the_layer_records(recorded, expected):
    table = (
        {"name": "orders"}
        if recorded is None
        else {"name": "orders", "version": recorded}
    )
    assert analytics.table_version(table) == expected


@pytest.mark.parametrize("recorded", [1.9, True, 0, -1, 0.0, "1.9", "", None])
def test_a_table_version_that_is_not_a_whole_number_of_at_least_1_is_refused(recorded):
    with pytest.raises(click.ClickException) as refused:
        analytics.table_version({"name": "orders", "version": recorded})
    assert refused.value.message == (
        f"Table orders records version {recorded!r}, "
        "which is not a whole number of at least 1."
    )


def test_a_layer_takes_the_repository_of_the_layer_sharing_its_work_tree(tmp_path):
    repo = tmp_path / "hops-sales"
    (repo / "sales-silver").mkdir(parents=True)
    (repo / "sales-silver" / "system.yaml").write_text(
        yaml.safe_dump(
            {
                "layer": {
                    "repo": {"name": "hops-sales", "url": "local", "provider": "local"}
                }
            }
        )
    )
    assert analytics._layer_repo(repo, {"slug": "sales-gold"}) == {
        "name": "hops-sales",
        "url": "local",
        "provider": "local",
    }
    # An answer of its own wins: a new repository records only the name.
    assert analytics._layer_repo(
        repo, {"slug": "sales-gold", "repo": {"create": True}}
    ) == {"name": "hops-sales"}


def test_shared_only_gold_dimension_survives_full_and_partial_delete(
    tmp_path, monkeypatch
):
    doc = {
        "layer": {"kind": "gold"},
        "marts": [
            {
                "tables": [{"name": "calendar", "version": 2, "shared": True}],
                "jobs": [{"name": "sales-daily"}],
            }
        ],
    }
    target = _layer_dir(tmp_path, doc)
    partial, events = _run(
        monkeypatch,
        target,
        {},
        ["delete-assets", "L", "--job", "sales-daily", "--table", "calendar:2"],
    )
    assert partial.exit_code != 0
    assert "source" in partial.output
    assert not events
    whole, events = _delete(monkeypatch, target, {}, ["--assets"])
    assert whole.exit_code == 0, whole.output
    assert events == ["job sales-daily", "entry"]


def test_directory_cleanup_failure_preserves_registry_and_can_be_retried(
    tmp_path, monkeypatch
):
    target = _layer_dir(tmp_path, {"layer": {"kind": "silver"}})
    with monkeypatch.context() as patch:

        def refuse(path):
            # The record is gone by the last step, which removes the directory itself.
            assert not (path / "system.yaml").exists()
            raise PermissionError("directory busy")

        patch.setattr(type(target), "rmdir", refuse)
        failed, events = _delete(patch, target, {}, ["--assets"])
    assert failed.exit_code != 0
    assert "directory busy" in failed.output
    assert not events
    assert (target / "system.yaml").exists()
    retried, events = _delete(monkeypatch, target, {}, ["--assets"])
    assert retried.exit_code == 0
    assert events == ["entry"]
    assert not target.exists()


@pytest.mark.parametrize(
    ("kind", "answers", "filename"),
    [
        ("bronze", BRONZE_ANSWERS, "clickstream.py"),
        ("semantic", SEMANTIC_ANSWERS, "app/translator.py"),
    ],
)
def test_blueprint_collision_preserves_local_work_before_copying(
    tmp_path, monkeypatch, kind, answers, filename
):
    monkeypatch.chdir(tmp_path)
    prefix = answers["slug"].rsplit("-", 1)[0]
    target = tmp_path / f"hops-{prefix}" / answers["slug"]
    edited = target / filename
    edited.parent.mkdir(parents=True)
    edited.write_bytes(b"local uncommitted changes\n")
    done = _create(monkeypatch, kind, _answers_file(tmp_path, answers), "--no-launch")
    assert done.exit_code != 0
    assert str(edited) in done.output
    assert edited.read_bytes() == b"local uncommitted changes\n"
    assert not (target / "AGENTS.md").exists()
    assert not (target / "system.yaml").exists()


@pytest.mark.parametrize(
    "record",
    [
        {"name": "sales", "id": 9, "created": True},
        {"name": "sales", "build": 31, "created": True},
    ],
    ids=["recorded-id", "legacy-name"],
)
def test_semantic_teardown_deletes_the_app_and_can_be_retried(
    tmp_path, monkeypatch, record
):
    from hopsworks_common import client
    from hopsworks_common.core import ml_system_api
    from hopsworks_common.core.app_api import AppApi
    from hopsworks_common.core.semantic_layer_api import SemanticLayerApi

    target = _layer_dir(
        tmp_path,
        {
            "layer": {"kind": "semantic"},
            "app": {"name": "draft-chat"},
            "semantic_project": {"name": "draft_sales"},
            "tables": [{"name": "draft_table"}],
            "outputs": {
                "app": {"name": "sales-chat", "id": 17, "created": True},
                "semantic_project": record,
                "jobs": [{"name": "refresh-sales"}],
                "tables": [{"name": "sales_items", "version": 2}],
            },
        },
    )
    events = []
    remaining = {"app", "semantic", "job", "table", "registry"}
    failing = {"semantic"}

    def delete(asset):
        remaining.remove(asset)
        events.append(asset)

    def send(method, path, **kwargs):
        assert path[:2] == ["project", 7]
        if method == "GET" and path[2:] == ["apps", "sales-chat"]:
            return {"name": "sales-chat", "jobId": 17} if "app" in remaining else None
        if method == "GET" and path[2:] == ["semantic", "projects"]:
            return {
                "items": [{"id": 9, "name": "sales"}] if "semantic" in remaining else []
            }
        if method == "GET" and path[2:] == ["semantic", "projects", 9, "builds"]:
            return {"items": [{"id": 31, "semanticProjectId": 9}]}
        if method == "DELETE" and path[2:] == ["semantic", "projects", 9]:
            if "semantic" in failing:
                raise RuntimeError("export cleanup failed")
            return delete("semantic")
        if method == "DELETE" and path[2:] == ["jobs", "sales-chat"]:
            # By the id the layer recorded, so an app that took the name since is kept.
            assert kwargs["query_params"] == {"jobId": 17}
            return delete("app")
        pytest.fail(f"unexpected {method} {path}")

    project = SimpleNamespace(id=7, name="demo")
    project.get_app_api = AppApi
    project.get_semantic_layer_api = lambda: SemanticLayerApi(project)
    project.get_job_api = lambda: SimpleNamespace(
        get_job=lambda name: (
            SimpleNamespace(delete=lambda: delete("job"))
            if name == "refresh-sales"
            else None
        )
    )
    table = SimpleNamespace(
        name="sales_items",
        version=2,
        get_tags=lambda: {"analytics_table": {"layer": "gold"}},
        delete=lambda: delete("table"),
    )
    project.get_feature_store = lambda: SimpleNamespace(
        get_feature_group=lambda name, version: (
            table if (name, version) == ("sales_items", 2) else None
        )
    )
    monkeypatch.setattr(
        client,
        "_get_instance",
        lambda: SimpleNamespace(_project_id=7, _send_request=send),
    )
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    monkeypatch.setattr(teardown, "require_data_owner", lambda project: None)
    monkeypatch.setattr(
        ml_system_api,
        "_list",
        lambda: [{"id": 3, "name": "L", "pathToCode": "/Projects/demo/sales"}],
    )
    monkeypatch.setattr(ml_system_api, "_remove", lambda ident: delete("registry"))
    monkeypatch.setattr(mlsystem, "_local_dir", lambda entry: target)
    args = ["factory", "system", "delete", "L", "--assets", "--yes"]
    failed = CliRunner().invoke(cli, args)
    assert failed.exit_code != 0
    assert "export cleanup failed" in failed.output
    assert events == ["app"]
    assert (target / "system.yaml").is_file()
    failing.clear()
    done = CliRunner().invoke(cli, args)
    assert done.exit_code == 0, done.output
    assert events == ["app", "semantic", "job", "table", "registry"]
    assert not target.exists()


def test_semantic_outputs_protect_other_versions_and_source_layers(
    tmp_path, monkeypatch
):
    doc = {
        "layer": {"kind": "semantic"},
        "outputs": {"tables": [{"name": "customers_silver_orders", "version": 1}]},
    }
    target = _layer_dir(tmp_path, doc)
    for version, layer in [(2, "gold"), (1, "silver")]:
        result, events = _run(
            monkeypatch,
            target,
            {"customers_silver_orders": {"analytics_table": {"layer": layer}}},
            ["delete-assets", "L", "--table", f"customers_silver_orders:{version}"],
        )
        assert result.exit_code != 0
        assert f"a {layer} table" in result.output
        assert events == []


def test_semantic_project_recreated_under_same_name_stops_before_app_delete(
    monkeypatch,
):
    from unittest.mock import Mock

    import click

    project = Mock()
    project.get_semantic_layer_api.return_value.get_project.return_value = (
        SimpleNamespace(id=12)
    )
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    doc = {
        "layer": {"kind": "semantic"},
        "outputs": {
            "semantic_project": {"name": "revenue", "id": 9, "created": True},
            "app": {"name": "sales-chat", "created": True},
        },
    }
    with pytest.raises(click.ClickException, match="has id 12"):
        analytics.delete_assets(None, doc, [], [], whole_layer=True)
    project.get_app_api.return_value.get_app.return_value.delete.assert_not_called()


def test_full_semantic_teardown_stops_before_removing_a_consumers_table(
    tmp_path, monkeypatch
):
    doc = {
        "layer": {"kind": "semantic"},
        "outputs": {
            "tables": [{"name": "sales", "version": 2}],
            "jobs": [{"name": "refresh-sales"}],
            "app": {"name": "sales-chat"},
            "semantic_project": {"name": "sales", "id": 9},
        },
    }
    target = _layer_dir(tmp_path, doc)
    consumer = {"layer": {"kind": "gold"}, "sources": [{"name": "sales", "version": 2}]}
    monkeypatch.setattr(
        mlsystem,
        "_other_systems",
        lambda entry, directory, **kwargs: {"reports": ("reports.git", consumer)},
    )
    done, events = _delete(
        monkeypatch,
        target,
        {"sales": {"analytics_table": {"layer": "gold"}}},
        ["--assets"],
    )
    assert done.exit_code != 0
    assert "named by the system reports" in done.output
    assert not events
    assert (target / "system.yaml").exists()


@pytest.mark.parametrize(
    "record",
    [
        {
            "name": "sales-chat",
            "url": "https://example.test/sales-chat",
            "created": True,
        },
        {"name": "sales-chat", "id": 42, "created": True},
    ],
    ids=["no-id", "other-id"],
)
def test_semantic_cleanup_preserves_a_replacement_app(monkeypatch, record):
    from unittest.mock import Mock

    import click
    from hopsworks_common.app import App

    app = App(job_id=43, name="sales-chat")
    app.delete = Mock()
    project = Mock()
    project.get_app_api.return_value.get_app.return_value = app
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    doc = {"layer": {"kind": "semantic"}, "outputs": {"app": record}}
    with pytest.raises(click.ClickException, match="app sales-chat"):
        analytics.delete_assets(None, doc, [], [], whole_layer=True)
    app.delete.assert_not_called()


def test_an_app_the_layer_reused_is_kept(monkeypatch, capsys):
    """The build records an app it found and the user chose to reuse, with its id but not as created."""
    from unittest.mock import Mock

    from hopsworks_common.app import App

    app = App(job_id=42, name="sales-chat")
    app.delete = Mock()
    project = Mock()
    project.get_app_api.return_value.get_app.return_value = app
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    record = {"name": "sales-chat", "id": 42}
    doc = {"layer": {"kind": "semantic"}, "outputs": {"app": record}}
    analytics.delete_assets(None, doc, [], [], whole_layer=True)
    app.delete.assert_not_called()
    assert "kept app sales-chat" in capsys.readouterr().err


@pytest.mark.parametrize("created", [False, True], ids=["reused", "already-removed"])
@pytest.mark.parametrize("whole_layer", [False, True], ids=["partial", "whole-layer"])
def test_semantic_cleanup_never_deletes_the_recorded_app_name_as_a_job(
    monkeypatch, created, whole_layer
):
    from unittest.mock import Mock

    project = Mock()
    project.get_app_api.return_value.get_app.return_value = None
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    record = {"name": "sales-chat", "id": 17, "created": created}
    doc = {"layer": {"kind": "semantic"}, "outputs": {"app": record}}
    # A same-name job found after the app lookup could be a replacement app.
    analytics.delete_assets(None, doc, ["sales-chat"], [], whole_layer=whole_layer)
    project.get_job_api.assert_not_called()


def test_deleting_the_job_of_a_recorded_app_says_what_happened(monkeypatch, capsys):
    """A build that names an app's job learns that the job stays with the app, or went with it."""
    from unittest.mock import Mock

    project = Mock()
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    doc = {
        "layer": {"kind": "semantic"},
        "outputs": {"app": {"name": "sales-chat", "id": 17}},
    }
    with pytest.raises(click.ClickException) as refused:
        analytics.delete_assets(None, doc, ["nightly", "sales-chat"], [])
    assert "Kept job sales-chat" in refused.value.message
    assert "hops app delete sales-chat" in refused.value.message
    project.get_job_api.assert_not_called()

    project.get_app_api.return_value.get_app.return_value = None
    analytics.delete_assets(None, doc, ["sales-chat"], [])
    assert "job sales-chat: gone with the app" in capsys.readouterr().err
    project.get_job_api.assert_not_called()


@pytest.mark.parametrize(
    ("kind", "answers"), [("bronze", BRONZE_ANSWERS), ("semantic", SEMANTIC_ANSWERS)]
)
def test_retry_after_manifest_failure_reuses_generated_files(
    tmp_path, monkeypatch, kind, answers
):
    monkeypatch.chdir(tmp_path)
    answers_file = _answers_file(tmp_path, answers)
    args = (kind, answers_file, "--no-launch")

    def fail(*_):
        raise OSError("disk full")

    with monkeypatch.context() as patched:
        patched.setattr(analytics, "_write", fail)
        failed = _create(patched, *args)
    assert failed.exit_code != 0
    target = next(tmp_path.glob("hops-*/*/.gitignore")).parent
    assert not (target / "system.yaml").exists()
    existing = {
        path: path.stat().st_mtime_ns for path in target.rglob("*") if path.is_file()
    }
    done = _create(monkeypatch, *args)
    assert done.exit_code == 0, done.output
    assert (target / "system.yaml").exists()
    for path, modified in existing.items():
        assert path.stat().st_mtime_ns == modified, path


@pytest.mark.parametrize("consumer", [{"shared": True}, {}])
def test_partial_gold_cleanup_preserves_dimension_used_by_another_mart(
    tmp_path, monkeypatch, consumer
):
    doc = {
        "layer": {"kind": "gold"},
        "marts": [
            {"slug": "sales", "tables": [{"name": "dim_customer", "version": 2}]},
            {
                "slug": "churn",
                "tables": [{"name": "dim_customer", "version": 2, **consumer}],
            },
        ],
    }
    target = _layer_dir(tmp_path, doc)
    partial, events = _run(
        monkeypatch, target, {}, ["delete-assets", "L", "--table", "dim_customer:2"]
    )
    assert partial.exit_code != 0
    assert "a source" in partial.output
    assert events == []
    done, events = _delete(monkeypatch, target, {}, ["--assets"])
    assert done.exit_code == 0, done.output
    assert events.count("fg dim_customer") == 1


SALES_PROJECT = {"semantic_project": {"name": "sales", "id": 9, "created": True}}
CHURN_PROJECT = {"semantic_project": {"name": "churn", "id": 12, "created": True}}


@pytest.mark.parametrize(
    ("recorded", "deleted"),
    [
        ({"layer": {"kind": "silver"}, "outputs": SALES_PROJECT}, [9]),
        (
            {
                "layer": {"kind": "gold"},
                "marts": [SALES_PROJECT, CHURN_PROJECT, SALES_PROJECT],
            },
            [9, 12],
        ),
        ({"layer": {"kind": "bronze"}, "outputs": SALES_PROJECT}, [9]),
    ],
    ids=["silver", "gold", "bronze"],
)
def test_full_cleanup_deletes_each_recorded_semantic_project(
    monkeypatch, recorded, deleted
):
    from unittest.mock import Mock

    project = Mock()
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    api = project.get_semantic_layer_api.return_value
    ids = {"sales": 9, "churn": 12}
    api.get_project.side_effect = lambda name: SimpleNamespace(id=ids[name])
    doc = {**recorded, "semantic_project": {"name": "draft"}}
    analytics.delete_assets(None, doc, [], [], whole_layer=True)
    assert [call.args[0] for call in api._delete_by_id.call_args_list] == deleted


@pytest.mark.parametrize(
    "record",
    [{"name": "sales_orders", "id": 5}, {"name": "sales_orders", "build": 77}],
    ids=["id", "build"],
)
def test_a_semantic_project_the_layer_reused_is_kept(monkeypatch, capsys, record):
    from unittest.mock import Mock

    project = Mock()
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    doc = {
        "layer": {"kind": "gold"},
        "marts": [{"name": "orders", "semantic_project": record}],
    }
    analytics.delete_assets(None, doc, [], [], whole_layer=True)
    project.get_semantic_layer_api.return_value._delete_by_id.assert_not_called()
    assert "kept semantic project sales_orders" in capsys.readouterr().err


@pytest.fixture
def shop_app(monkeypatch):
    """The ecommerce blueprint's chat app, loaded as its own process would, with a project that serves an LLM."""
    pytest.importorskip("fastapi")
    import importlib.util
    import sys

    directory = analytics.REFERENCES / "ecommerce_semantic" / "app"
    monkeypatch.syspath_prepend(str(directory))
    spec = importlib.util.spec_from_file_location("shop_app", directory / "app.py")
    module = importlib.util.module_from_spec(spec)
    # Its request models name their types as text, which pydantic resolves in the module by name.
    monkeypatch.setitem(sys.modules, "shop_app", module)
    spec.loader.exec_module(module)
    sys.modules.pop("translator", None)
    project = SimpleNamespace(serving=SimpleNamespace(asked=[], reply="ok", fail=None))

    def client_for(**kwargs):
        serving = project.serving
        serving.asked.append(("client", kwargs))
        if isinstance(serving.fail, Exception):
            raise serving.fail

        def create(**request):
            serving.asked.append(("chat", request))
            if serving.reply is None:
                raise RuntimeError("provider said: key sk-secret is over quota")
            message = SimpleNamespace(content=serving.reply)
            return SimpleNamespace(choices=[SimpleNamespace(message=message)])

        completions = SimpleNamespace(create=create)
        return SimpleNamespace(chat=SimpleNamespace(completions=completions)), "default"

    project.serving.get_workload_llm_client = client_for
    project.get_model_serving = lambda: project.serving
    monkeypatch.setattr(module, "_project", lambda: project)
    module.project = project
    return module


def test_the_shop_app_asks_the_model_hopsworks_gave_it(shop_app):
    said = shop_app._chat([{"role": "user", "content": "revenue by month"}])

    assert said == "ok"
    asked = shop_app.project.serving.asked
    assert asked[0] == ("client", {"timeout": shop_app.LLM_TIMEOUT_S})
    # The project default may be a model that sets its own sampling.
    assert asked[1] == (
        "chat",
        {
            "model": "default",
            "messages": [{"role": "user", "content": "revenue by month"}],
        },
    )
    # Looked up once, then kept for LLM_SECONDS.
    shop_app._chat([{"role": "user", "content": "again"}])
    assert [kind for kind, _ in asked] == ["client", "chat", "chat"]
    assert shop_app._temperature("openai/gpt-4.1") == {"temperature": 0}


def test_the_shop_app_without_a_usable_model_says_why_and_takes_no_question(shop_app):
    from fastapi import HTTPException
    from hsml.client.exceptions import ModelServingException

    shop_app.project.serving.fail = ModelServingException(
        "No LLM is configured for this project."
    )

    assert shop_app._llm() == (None, None, "No LLM is configured for this project.")
    with pytest.raises(HTTPException) as refused:
        shop_app.ask(shop_app.Ask(question="revenue by month"), visitor=None)
    assert refused.value.status_code == 503
    assert "No LLM is configured for this project." in refused.value.detail
    assert "Queries edited by hand still run." in refused.value.detail


def test_the_shop_app_keeps_a_failed_lookups_text_in_its_log(shop_app):
    shop_app.project.serving.fail = RuntimeError("backend said: token abc")

    client, model, problem = shop_app._llm()

    assert client is None and model is None
    assert "abc" not in problem and "log" in problem


def test_the_shop_app_keeps_the_llms_error_text_in_its_log(shop_app):
    from fastapi import HTTPException

    shop_app.project.serving.reply = None

    with pytest.raises(HTTPException) as failed:
        shop_app._chat([{"role": "user", "content": "revenue"}])

    assert failed.value.status_code == 502
    assert "sk-secret" not in failed.value.detail
    assert (
        failed.value.detail == "The LLM did not answer; the app's log has the detail."
    )


def _member_token(member: str, minted: int = 1) -> str:
    """A token as the proxy mints one per request: the same member's differ."""
    claims = json.dumps({"sub": member, "iat": minted}).encode()
    return f"h.{base64.urlsafe_b64encode(claims).decode().rstrip('=')}.s"


class _MembersProject:
    """The semantic project behind the gateway: each member reads the regions and the revenue of their own."""

    REGIONS = {"alice": ["Europe"], "bob": ["Asia Pacific"]}
    REVENUE = {"alice": 1.0, "bob": 2.0}
    CATALOG = {
        "tables": [
            {
                "name": "orders",
                "type": "dataset",
                "fields": [
                    {"name": "region", "kind": "column", "datatype": "VARCHAR"},
                    {"name": "revenue", "kind": "metric", "description": "In USD."},
                ],
            }
        ]
    }

    def __init__(self):
        self.calls = []
        self.accepted = set()
        # The build the catalog and the queries answer from, which a promotion moves on.
        self.catalog_build = self.query_build = 12

    def _member(self, what, token):
        self.calls.append((what, token))
        if token not in self.accepted:
            err = RuntimeError("Semantic layer request failed (HTTP 401)")
            err.status_code = 401
            raise err
        payload = token.split(".")[1]
        return json.loads(base64.urlsafe_b64decode(payload + "=="))["sub"]

    def for_member(self, token):
        from hopsworks_common.semantic_layer import SemanticProject

        return SemanticProject.for_member(self, token)

    def catalog(self, table=None, as_member=None):
        self._member("catalog", as_member)
        return {**self.CATALOG, "buildId": self.catalog_build}

    def sql(self, statement=None, *, saved_query=None, as_member=None):
        self._member("sql", as_member)
        return f"-- compiled\n{statement}"

    def query(
        self,
        statement=None,
        *,
        saved_query=None,
        cache=True,
        dataframe_type="default",
        as_member=None,
        max_rows=None,
    ):
        member = self._member("query", as_member)
        if statement.startswith("SELECT DISTINCT region"):
            return [{"region": r} for r in self.REGIONS[member]]
        return [{"revenue": self.REVENUE[member]}]

    def execute(self, statement=None, *, as_member=None, **options):
        rows = self.query(statement, as_member=as_member, **options)
        return SimpleNamespace(rows=rows, build_id=self.query_build)

    def sampled(self, token):
        return self.calls.count(("query", token))


@pytest.fixture
def visited(shop_app, monkeypatch):
    """The blueprint's app served over HTTP, and the semantic project it asks."""
    from fastapi.testclient import TestClient

    semantic = _MembersProject()
    monkeypatch.setattr(shop_app, "_semantic_project", lambda: semantic)
    return SimpleNamespace(
        module=shop_app, http=TestClient(shop_app.app), semantic=semantic
    )


def _as(token: str | None) -> dict:
    return {} if token is None else {"X-Hopsworks-User-Token": token}


REVENUE = {"query": {"table": "orders", "metrics": ["revenue"]}}


@pytest.mark.parametrize("token", [None, ""])
def test_the_shop_app_answers_401_without_a_member_token_and_reads_nothing(
    visited, token
):
    answers = [
        visited.http.get("/api/catalog", headers=_as(token)),
        visited.http.post("/api/ask", json={"question": "revenue"}, headers=_as(token)),
        visited.http.post("/api/run", json=REVENUE, headers=_as(token)),
    ]

    for answer in answers:
        assert answer.status_code == 401
        assert "only project members" in answer.json()["detail"]
    assert visited.semantic.calls == []
    assert visited.module.project.serving.asked == []
    # The page itself and the readiness probe hold no data.
    assert visited.http.get("/health").status_code == 200
    assert visited.http.get("/").status_code == 200


def test_two_members_of_the_shop_app_share_no_sampled_value_and_no_result(visited):
    alice, bob = _member_token("alice"), _member_token("bob")
    visited.semantic.accepted = {alice, bob}

    def regions(token):
        answer = visited.http.get("/api/catalog", headers=_as(token))
        assert answer.headers["cache-control"] == "no-store"
        [table] = answer.json()["tables"]
        return next(f["values"] for f in table["fields"] if f["name"] == "region")

    for _ in range(2):
        assert regions(alice) == ["Europe"]
        assert regions(bob) == ["Asia Pacific"]
    # Sampled once each, and kept apart.
    assert (visited.semantic.sampled(alice), visited.semantic.sampled(bob)) == (1, 1)

    rows = [
        visited.http.post("/api/run", json=REVENUE, headers=_as(token)).json()["rows"]
        for token in (alice, bob)
    ]
    assert rows == [[[1.0]], [[2.0]]]
    # A value only the other member reads is unknown, as any other is.
    refused = visited.http.post(
        "/api/run",
        json={
            "query": {
                **REVENUE["query"],
                "filters": [{"field": "region", "op": "=", "value": "Asia Pacific"}],
            }
        },
        headers=_as(alice),
    )
    assert refused.status_code == 400
    assert refused.json()["detail"].endswith("it takes Europe")


def test_the_shop_app_asks_the_model_with_the_members_values_alone(visited):
    alice, bob = _member_token("alice"), _member_token("bob")
    visited.semantic.accepted = {alice, bob}
    visited.module.project.serving.reply = json.dumps(REVENUE["query"])
    visited.http.get("/api/catalog", headers=_as(bob))

    answer = visited.http.post(
        "/api/ask", json={"question": "revenue"}, headers=_as(alice)
    )

    assert answer.json()["rows"] == [[1.0]]
    [prompt] = [
        request["messages"][0]["content"]
        for kind, request in visited.module.project.serving.asked
        if kind == "chat"
    ]
    assert "Europe" in prompt and "Asia Pacific" not in prompt
    assert {token for what, token in visited.semantic.calls[-2:]} == {alice}


def test_the_shop_app_reuses_a_members_values_only_with_a_token_the_gateway_accepts(
    visited,
):
    first, second = _member_token("alice", 1), _member_token("alice", 2)
    forged = _member_token("alice", 3)
    visited.semantic.accepted = {first, second}
    visited.http.get("/api/catalog", headers=_as(first))

    assert visited.http.get("/api/catalog", headers=_as(second)).status_code == 200
    refused = visited.http.get("/api/catalog", headers=_as(forged))

    assert visited.semantic.sampled(second) == 0
    assert refused.status_code == 401
    assert "Europe" not in refused.text and forged not in refused.text
    assert list(visited.module._sampled) == [("alice", 12)]
    # The values are dropped once a token of that time would have expired.
    visited.module._sampled[("alice", 12)]["until"] = 0
    visited.http.get("/api/catalog", headers=_as(second))
    assert visited.semantic.sampled(second) == 1


def test_the_shop_app_samples_a_members_values_again_from_a_new_build(visited):
    alice = _member_token("alice")
    visited.semantic.accepted = {alice}

    def regions():
        [table] = visited.http.get("/api/catalog", headers=_as(alice)).json()["tables"]
        return next(f for f in table["fields"] if f["name"] == "region").get("values")

    assert regions() == ["Europe"]
    # A promotion that reached the catalog before the replica the sampling query asks.
    visited.semantic.catalog_build = 13
    assert regions() is None
    assert visited.module._sampled[("alice", 13)]["values"] == {}
    visited.semantic.query_build = 13
    assert regions() == ["Europe"]
    assert visited.semantic.sampled(alice) == 3


def test_the_shop_app_neither_keeps_nor_logs_a_token(visited, caplog):
    token = _member_token("alice")
    visited.semantic.accepted = {token}
    visited.module.project.serving.reply = None

    with caplog.at_level("DEBUG"):
        visited.http.get("/api/catalog", headers=_as(token))
        failed = visited.http.post(
            "/api/ask", json={"question": "revenue"}, headers=_as(token)
        )
        visited.semantic.accepted = set()
        visited.http.get("/api/catalog", headers=_as(token))

    assert failed.status_code == 502
    assert token not in caplog.text
    assert token not in repr(visited.module._sampled)


@pytest.mark.parametrize("layer", ["bronze", "silver", "gold", "semantic"])
def test_a_layers_repository_ignores_its_lease_and_what_the_cli_writes_beside_it(layer):
    ignored = (
        (analytics.REFERENCES / f"{layer}_template" / "gitignore")
        .read_text(encoding="utf-8")
        .splitlines()
    )
    # The lease holds its token; the edit files and the status report are rewritten by the CLI.
    for name in (".hops.lock", ".system.yaml.*", "status/"):
        assert name in ignored, name
