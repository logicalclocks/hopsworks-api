"""`hops factory system`: the project's ML systems registry."""

from __future__ import annotations

import copy
import json
import shlex
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import click
import pytest
from click.testing import CliRunner
from hopsworks.cli import session
from hopsworks.cli.commands import mlsystem
from hopsworks.cli.main import cli
from hopsworks_common.core import ml_system_api

from tests.cli.helpers import run_git, without_git


SYSTEMS = [
    {
        "id": 7,
        "name": "Churn next month",
        "owner": "meb10000",
        "ownerName": "Admin Admin",
        "pathToCode": "/Projects/churndemo/Users/meb10000/churn-example",
        "accessible": True,
        "lastUpdated": 1790582400000,
    },
    {
        "id": 8,
        "name": "Recs",
        "owner": "other",
        "ownerName": "Other User",
        "pathToCode": "https://github.com/o/recs",
        "accessible": None,
        "lastUpdated": 1790496000000,
    },
]


@pytest.fixture
def logged_in(monkeypatch):
    from hopsworks.cli import teardown

    monkeypatch.setattr(session, "get_project", lambda ctx: mock.Mock(name="churndemo"))
    monkeypatch.setattr(teardown, "require_data_owner", lambda project: None)


def test_list_shows_each_system_with_its_code_access(monkeypatch, logged_in):
    monkeypatch.setattr(ml_system_api, "_list", lambda factory=None: SYSTEMS)
    done = CliRunner().invoke(cli, ["factory", "system", "list"])
    assert done.exit_code == 0, done.output
    assert "Churn next month" in done.output and "Admin Admin" in done.output
    assert "yes" in done.output and "repository" in done.output
    assert "2026-09-28" in done.output


def test_remove_finds_a_system_by_name_or_id(monkeypatch, logged_in):
    removed = []
    monkeypatch.setattr(ml_system_api, "_list", lambda factory=None: SYSTEMS)
    monkeypatch.setattr(ml_system_api, "_remove", removed.append)
    assert (
        CliRunner().invoke(cli, ["factory", "system", "remove", "Recs"]).exit_code == 0
    )
    assert CliRunner().invoke(cli, ["factory", "system", "remove", "7"]).exit_code == 0
    assert removed == [8, 7]
    missing = CliRunner().invoke(cli, ["factory", "system", "remove", "nope"])
    assert missing.exit_code != 0 and "no system" in missing.output


def test_register_sends_the_path_and_the_name(monkeypatch):
    client = mock.Mock(_project_id=127)
    client._send_request.return_value = {"id": 7, "name": "Churn", "pathToCode": "/p"}
    monkeypatch.setattr(ml_system_api.client, "_get_instance", lambda: client)
    ml_system_api._register("/Projects/churndemo/Users/u/churn", "Churn")
    method, path = client._send_request.call_args.args
    assert method == "POST" and path == ["project", 127, "mlsystems"]
    body = json.loads(client._send_request.call_args.kwargs["data"])
    assert body == {"pathToCode": "/Projects/churndemo/Users/u/churn", "name": "Churn"}


SPEC = {
    "system": {
        "repo": {
            "url": "https://github.com/o/churn-example",
            "host": "github.com",
            "branch": "hops/churn-example",
        }
    },
    "data": {
        "billing": {
            "connector": {"name": "acme_snowflake", "created": "2026-09-22"},
            "mounted_as": {"feature_group": "billing", "version": 1},
        },
        "shared": {"connector": {"name": "team_s3"}},
        "events": {
            "environment": {"name": "python-feature-pipeline"},
            "writes": {"feature_group": "events", "version": 1},
            "live": {"job": "churn-example-events"},
        },
    },
    "features": {
        "pipelines": [
            {
                "reads": {"feature_group": "telco_customers", "version": 1},
                "writes": {"labels": {"feature_group": "labels", "version": 2}},
                "job": {"name": "churn-example-features"},
            }
        ]
    },
    "training": {
        "environment": {
            "name": "churn-example-train-env",
            "base": "pandas-training-pipeline",
        },
        "feature_view": {"name": "churn_fv", "version": 2},
        "history": [{"feature_view": "churn_fv v1 (root events v1, joined labels v1)"}],
        "runs": [{"model": {"name": "churn_research", "version": 1}}],
        "model": {"name": "churn_model", "version": 1},
    },
    "inference": {
        "realtime": {"deployment": "churnpredictor"},
        "batch": {"writes": {"feature_group": "predictions", "version": 1}},
    },
    "app": {"name": "churn-example-app"},
}


def test_the_inventory_takes_what_the_system_created_downstream_first():
    from hopsworks.cli import teardown

    plan = [str(a) for a in teardown.inventory(SPEC, "churn-example")]
    assert plan == [
        "app churn-example-app",
        "deployment churnpredictor",
        "job churn-example-events",
        "job churn-example-features",
        "jobs churn-example-* (any not named above)",
        "model churn_model",
        "model churn_research",
        "feature view churn_fv",
        "feature group predictions v1",
        "feature group predictions (every other version churn-example made)",
        "feature group labels v2",
        "feature group labels v1",
        "feature group labels (every other version churn-example made)",
        "feature group events v1",
        "feature group events (every other version churn-example made)",
        "feature group billing v1",
        "feature group billing (every other version churn-example made)",
        "data source acme_snowflake",
        "environment churn-example-train-env",
        "directory Resources/churn-example",
    ]
    # Read, shared or pre-existing: never deleted.
    assert not {"telco_customers", "team_s3", "python-feature-pipeline"} & {
        a.name for a in teardown.inventory(SPEC, "churn-example")
    }


INGESTION = {
    "requirements": {"credentials": ["CRM_PASSWORD"]},
    "ingestion": {
        "sources": [
            {
                "name": "crm",
                "kind": "sql",
                "reused": False,
                "credentials": ["CRM_PASSWORD"],
                "tables": [
                    {
                        "source": "public.customers",
                        "ingested": {"feature_group": "crm_customers", "version": 1},
                    }
                ],
            },
            {
                "name": "warehouse",
                "kind": "snowflake",
                "reused": True,
                "tables": [
                    {
                        "source": "sales.orders",
                        "ingested": {"feature_group": "warehouse_orders", "version": 2},
                    }
                ],
            },
        ],
        "environment": {"name": "dlthub-ingestion-pipeline", "cloned": False},
        "job": {"name": "crm-ingestion-ingest", "type": "ingestion"},
    },
}


def test_the_inventory_of_a_recommender_takes_its_views_models_and_embeddings():
    from hopsworks.cli import teardown

    recs = {
        "training": {
            "models": [
                {
                    "name": "query_model",
                    "writes": {"feature_group": "candidate_embeddings", "version": 1},
                },
                {"name": "ranking_model"},
            ],
            "feature_views": [
                {"name": "retrieval", "version": 1},
                {"name": "customers", "version": 1},
            ],
        }
    }
    plan = [str(a) for a in teardown.inventory(recs, "recs-example")]
    assert plan.index("feature view retrieval") < plan.index(
        "feature group candidate_embeddings v1"
    )
    assert {
        "model query_model",
        "model ranking_model",
        "feature view customers",
    } <= set(plan)


def test_the_inventory_of_an_ingestion_keeps_the_data_sources_it_reused():
    from hopsworks.cli import teardown

    plan = [str(a) for a in teardown.inventory(INGESTION, "crm-ingestion")]
    assert plan == [
        "job crm-ingestion-ingest",
        "jobs crm-ingestion-* (any not named above)",
        "feature group warehouse_orders v2",
        "feature group warehouse_orders (every other version crm-ingestion made)",
        "feature group crm_customers v1",
        "feature group crm_customers (every other version crm-ingestion made)",
        "data source crm",
        "directory Resources/crm-ingestion",
    ]


@pytest.fixture
def system_dir(tmp_path, monkeypatch):
    import yaml

    home = tmp_path / "Users" / "meb10000"
    (home / "churn-example").mkdir(parents=True)
    (home / "churn-example" / "system.yaml").write_text(yaml.safe_dump(SPEC))
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(home))
    monkeypatch.setattr(ml_system_api, "_list", lambda factory=None: SYSTEMS)
    return home / "churn-example"


def test_a_failed_delete_keeps_the_system_registered_and_a_rerun_finishes(
    monkeypatch, logged_in, system_dir
):
    from hopsworks.cli import teardown

    deleted, removed = [], []
    broken = {"feature group labels v2 (if churn-example made it)"}

    def delete(self, asset):
        if str(asset) in broken:
            raise RuntimeError("HTTP 500")
        if str(asset) in deleted:
            return "gone"
        deleted.append(str(asset))
        return "deleted"

    monkeypatch.setattr(teardown.Deleter, "delete", delete)
    monkeypatch.setattr(ml_system_api, "_list", lambda factory=None: SYSTEMS[:1])
    monkeypatch.setattr(ml_system_api, "_remove", removed.append)
    args = ["factory", "system", "delete", "7", "--assets", "--yes"]
    first = CliRunner().invoke(cli, args)
    assert first.exit_code != 0 and "still registered" in first.output
    assert "feature group labels v1" not in deleted and removed == []
    broken.clear()
    again = CliRunner().invoke(cli, args)
    assert again.exit_code == 0, again.output
    assert "gone  app churn-example-app" in again.output
    assert deleted[-1] == "directory Resources/churn-example" and removed == [7]


def test_metadata_only_needs_no_system_yaml(monkeypatch, logged_in):
    removed = []
    monkeypatch.setattr(ml_system_api, "_list", lambda factory=None: SYSTEMS)
    monkeypatch.setattr(ml_system_api, "_remove", removed.append)
    done = CliRunner().invoke(cli, ["factory", "system", "delete", "Recs", "--yes"])
    assert done.exit_code == 0, done.output
    assert removed == [8]


def test_the_repository_goes_only_when_it_is_this_systems_alone(monkeypatch):
    from hopsworks.cli import teardown

    heads = ["main", "hops/churn-example", "hops/churn-example/20260929-fix"]
    calls = []

    def git(directory, *args, host=None):
        assert host == "github.com"
        calls.append(args)
        if args[0] == "ls-remote":
            out = "".join(f"abc\trefs/heads/{h}\n" for h in heads)
            return SimpleNamespace(returncode=0, stdout=out, stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(teardown, "_git", git)
    monkeypatch.setattr(teardown, "_github", lambda host, method, route: (204, None))
    # Only a repository named hops-<slug> is deleted whole.
    prefixed = copy.deepcopy(SPEC)
    prefixed["system"]["repo"]["url"] = "https://github.com/o/hops-churn-example"
    assert teardown.delete_repo(prefixed, "churn-example", "churndemo") == "deleted"
    assert not any(a[0] == "push" for a in calls)
    # A <slug> repository from before the prefix keeps everything but the build's branches.
    assert "kept o/churn-example, which is not named hops-churn-example" in (
        teardown.delete_repo(SPEC, "churn-example", "churndemo")
    )

    # Another build's branch: only this system's branches go, the repository stays.
    heads.append("hops/churn-example-churnfresh")
    outcome = teardown.delete_repo(prefixed, "churn-example", "churndemo")
    assert calls[-1] == (
        "push",
        "https://github.com/o/hops-churn-example.git",
        "--delete",
        "hops/churn-example",
        "hops/churn-example/20260929-fix",
    )
    assert "kept o/hops-churn-example, which holds other builds" in outcome

    # A repository not named after the system is never deleted either.
    shared = {
        "system": {
            "repo": {"url": "https://github.com/o/ml-systems", "branch": "hops/x"}
        }
    }
    heads[:] = ["main", "hops/x"]
    assert "is not named hops-churn-example" in teardown.delete_repo(
        shared, "churn-example", "p"
    )
    # A system on the default branch never deletes that branch.
    calls.clear()
    on_main = {
        "system": {"repo": {"url": "https://github.com/o/ml-systems", "branch": "main"}}
    }
    assert "not one the build made" in teardown.delete_repo(
        on_main, "churn-example", "p"
    )
    assert not any(a[0] == "push" for a in calls)
    assert teardown.delete_repo({}, "churn-example", "churndemo") == "gone"


def test_remote_git_signs_in_through_gh_when_it_is_there(monkeypatch):
    from hopsworks.cli import teardown

    ran = []
    monkeypatch.setattr(
        teardown.subprocess,
        "run",
        lambda cmd, **kw: ran.append(cmd) or SimpleNamespace(),
    )
    monkeypatch.setattr(teardown.shutil, "which", lambda name: "/usr/bin/gh")
    teardown._git(
        None, "ls-remote", "--heads", "https://github.com/o/r.git", host="github.com"
    )
    teardown._git(None, "status")
    assert ran[0][:3] == [
        "git",
        "-c",
        "credential.https://github.com.helper=!gh auth git-credential",
    ]
    assert ran[1] == ["git", "status"]
    monkeypatch.setattr(teardown.shutil, "which", lambda name: None)
    teardown._git(None, "ls-remote", "x", host="github.com")
    assert ran[2] == ["git", "ls-remote", "x"]


def test_only_the_versions_the_system_made_are_deleted():
    from hopsworks.cli import teardown

    deleted = []

    def group(version, description):
        return SimpleNamespace(
            version=version,
            description=description,
            delete=lambda: deleted.append(version),
        )

    fs = SimpleNamespace(
        get_feature_groups=lambda name: [
            group(1, "written by churn-example's synthetic data job"),
            group(2, "written by churn-example-v2's synthetic data job"),
            group(3, "shared customers table"),
        ]
    )
    deleter = teardown.Deleter(SimpleNamespace(get_feature_store=lambda: fs))
    asset = teardown.Asset("feature group", "customers", owned_by="churn-example")
    assert deleter.delete(asset) == "deleted"
    assert deleted == [1]


def test_prefixed_jobs_leave_a_longer_slug_alone():
    from hopsworks.cli import teardown

    deleted = []
    jobs = [
        SimpleNamespace(
            name=n, unschedule=lambda: None, delete=lambda n=n: deleted.append(n)
        )
        for n in ("churn-example-eda", "churn-example-v2-train", "other-job")
    ]
    project = SimpleNamespace(
        get_job_api=lambda: SimpleNamespace(get_jobs=lambda: jobs)
    )
    deleter = teardown.Deleter(project, other_slugs=("churn-example-v2",))
    assert deleter.delete(teardown.Asset("job", "churn-example-*")) == "deleted"
    assert deleted == ["churn-example-eda"]


def test_a_monitoring_job_goes_with_its_configuration():
    from hopsworks.cli import teardown

    deleted = []
    config = SimpleNamespace(
        name="calls_30d_drift",
        job_name="churn_example_fv_1_run_fm_calls_30d_drift",
        delete=lambda: deleted.append("config"),
    )

    def view(name, version):
        assert (name, version) == ("churn_example_fv", 1)
        return SimpleNamespace(
            get_feature_monitoring_configs=lambda name: (
                config if name == "calls_30d_drift" else None
            )
        )

    def get_job(name):
        if name != config.job_name:
            return None
        return SimpleNamespace(
            unschedule=lambda: None,
            delete=lambda: pytest.fail("a monitoring job is never deleted directly"),
        )

    fs = SimpleNamespace(get_feature_view=view, get_feature_group=view)
    project = SimpleNamespace(
        get_feature_store=lambda: fs,
        get_job_api=lambda: SimpleNamespace(get_job=get_job),
    )
    deleter = teardown.Deleter(project)
    job = teardown.Asset("job", "churn_example_fv_1_run_fm_calls_30d_drift")
    assert deleter.delete(job) == "deleted"
    assert deleted == ["config"]
    other = teardown.Asset("job", "churn_example_fv_1_run_fm_gone_drift")
    assert deleter.delete(other) == "gone"


def test_a_job_named_like_a_monitoring_job_but_without_its_configuration_is_deleted():
    from hopsworks.cli import teardown

    deleted = []
    job = SimpleNamespace(unschedule=lambda: None, delete=lambda: deleted.append("job"))
    # A configuration named `check` whose job is another one does not claim this job.
    config = SimpleNamespace(
        name="check", job_name="demo_1_check_job", delete=pytest.fail
    )
    views = {}
    fs = SimpleNamespace(
        get_feature_view=lambda name, version: views.get((name, version)),
        get_feature_group=lambda name, version: None,
    )
    project = SimpleNamespace(
        get_feature_store=lambda: fs,
        get_job_api=lambda: SimpleNamespace(get_job=lambda name: job),
    )
    deleter = teardown.Deleter(project)
    asset = teardown.Asset("job", "demo_1_run_fm_check")
    # No feature view or group demo v1.
    assert deleter.delete(asset) == "deleted"
    views[("demo", 1)] = SimpleNamespace(
        get_feature_monitoring_configs=lambda name: config
    )
    assert deleter.delete(asset) == "deleted"
    assert deleted == ["job", "job"]


def test_a_feature_groups_monitoring_job_goes_with_its_configuration():
    from hopsworks.cli import teardown

    deleted = []
    config = SimpleNamespace(
        name="amount_psi_hourly",
        job_name="credit_card_transactions_1_run_fm_amount_psi_hourly",
        delete=lambda: deleted.append("config"),
    )
    group = SimpleNamespace(get_feature_monitoring_configs=lambda name: config)
    # The feature view lookup of a group's name finds nothing and returns None.
    fs = SimpleNamespace(
        get_feature_view=lambda name, version: None,
        get_feature_group=lambda name, version: group,
    )
    job = SimpleNamespace(unschedule=lambda: None, delete=pytest.fail)
    deleter = teardown.Deleter(
        SimpleNamespace(
            get_feature_store=lambda: fs,
            get_job_api=lambda: SimpleNamespace(get_job=lambda name: job),
        )
    )
    job = teardown.Asset("job", "credit_card_transactions_1_run_fm_amount_psi_hourly")
    assert deleter.delete(job) == "deleted"
    assert deleted == ["config"]


def test_delete_removes_the_code_last_and_a_retry_after_it_finishes(
    monkeypatch, logged_in, system_dir
):
    from hopsworks.cli import teardown

    # No other system whose system.yaml cannot be read, which would keep the code and the entry.
    monkeypatch.setattr(ml_system_api, "_list", lambda factory=None: SYSTEMS[:1])

    monkeypatch.setattr(teardown.Deleter, "delete", lambda self, asset: "gone")
    removed = []
    monkeypatch.setattr(ml_system_api, "_remove", removed.append)
    args = ["factory", "system", "delete", "7", "--assets", "--yes"]
    done = CliRunner().invoke(cli, args)
    assert done.exit_code == 0, done.output
    assert not system_dir.exists() and removed == [7]
    assert "is kept" not in done.output

    # The entry could not be removed the first time: the retry skips the assets.
    again = CliRunner().invoke(cli, args)
    assert again.exit_code == 0, again.output
    assert "is gone" in again.output and removed == [7, 7]


def test_the_inventory_takes_a_rag_system_from_the_helpdesk_example(tmp_path):
    import yaml
    from hopsworks.cli import teardown

    reqs = (
        Path(teardown.__file__).resolve().parents[1]
        / "skills"
        / "ml"
        / "hops-reqs"
        / "references"
    )
    doc = yaml.safe_load((reqs / "example-systems.yaml").read_text())[
        "helpdesk-example"
    ]
    plan = {str(a) for a in teardown.inventory(doc, "helpdesk-example")}
    assert {
        "app helpdesk-example-app",
        "deployment helpdeskagent",
        "job helpdesk-example-ingest-docs",
        "job helpdesk-example-register-embedder",
        "model helpdesk_embedder",
        "feature group helpdesk_doc_chunks v1",
        "feature group user_events v1",
        "directory Resources/helpdesk-example",
    } <= plan
    # The user's uploaded documents are theirs, not an asset the build created.
    assert not any("helpdesk-docs" in p for p in plan)


def test_a_group_another_system_only_reads_is_kept():
    from hopsworks.cli import teardown

    reader = {
        "requirements": {
            "data_sources": [{"name": "billing", "kind": "feature_group"}]
        },
        "features": {"pipelines": [{"reads": ["events"]}]},
        "batch": {"reads": {"feature_view": "churn_fv"}},
    }
    assets, kept = teardown.plan(SPEC, "churn-example", {"reader": reader})
    names = {(a.kind, a.name) for a in assets}
    for key in [
        ("feature group", "billing"),
        ("feature group", "events"),
        ("feature view", "churn_fv"),
    ]:
        assert key not in names
    assert any("billing" in line and "reader" in line for line in kept)


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        (None, ("telco", 3, "abc")),
        ("telco", ("telco", 3, "abc")),
        ("other", ("other", None, None)),
    ],
)
def test_register_keeps_the_recorded_factory_unless_another_is_named(
    monkeypatch, logged_in, tmp_path, given, expected
):
    from hopsworks.cli.commands import mlsystem

    (tmp_path / "system.yaml").write_text(
        "factory: {name: telco, version: 3, digest: abc}\n"
    )
    monkeypatch.setattr(
        mlsystem, "code_location", lambda path, project: "/Projects/p/Users/u/telco"
    )
    sent = mock.Mock(return_value={})
    monkeypatch.setattr(ml_system_api, "_register", sent)
    mlsystem.register(mock.Mock(), tmp_path, "Telco", given)
    args, kwargs = sent.call_args
    assert (args[2], kwargs["factory_version"], kwargs["factory_digest"]) == expected


@pytest.mark.parametrize(
    ("role", "allowed"), [("Data owner", True), ("Data scientist", False)]
)
def test_only_a_data_owner_may_delete_a_systems_assets(monkeypatch, role, allowed):
    from hopsworks.cli import teardown
    from hopsworks_common.core import project_api

    monkeypatch.setattr(
        project_api.ProjectApi,
        "_get_project_teams",
        lambda self: [
            {"project": {"id": 3, "name": "other"}, "teamRole": "Data owner"},
            {"project": {"id": 5, "name": "churndemo"}, "teamRole": role},
        ],
    )
    project = mock.Mock(id=5)
    project.name = "churndemo"
    if allowed:
        teardown.require_data_owner(project)
    else:
        with pytest.raises(click.ClickException, match="ask a data owner"):
            teardown.require_data_owner(project)


def test_a_data_scientist_is_refused_before_anything_is_deleted(
    monkeypatch, system_dir
):
    from hopsworks.cli import teardown

    monkeypatch.setattr(session, "get_project", lambda ctx: mock.Mock(name="churndemo"))

    def refuse(project):
        raise click.ClickException("only a Data owner can delete")

    monkeypatch.setattr(teardown, "require_data_owner", refuse)
    deleted = []
    monkeypatch.setattr(teardown.Deleter, "delete", lambda self, a: deleted.append(a))
    monkeypatch.setattr(ml_system_api, "_remove", deleted.append)
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "7", "--assets", "--yes"]
    )
    assert done.exit_code != 0 and "Data owner" in done.output
    assert deleted == [] and system_dir.exists()


@pytest.mark.parametrize("command", ["delete", "delete-assets"])
def test_a_path_that_is_not_the_systems_directory_is_refused(
    monkeypatch, logged_in, system_dir, command
):
    other = system_dir.parent / "recs-example"
    other.mkdir()
    (other / "system.yaml").write_text("system: {name: Recs}\n")
    removed = []
    monkeypatch.setattr(ml_system_api, "_remove", removed.append)
    done = CliRunner().invoke(
        cli,
        ["factory", "system", command, "7", "--path", str(other), "--yes"]
        if command == "delete"
        else ["factory", "system", command, "7", "--path", str(other)],
    )
    assert done.exit_code != 0 and "not the directory of" in done.output
    assert removed == [] and other.exists()


def test_a_logging_job_goes_with_its_feature_view():
    from hopsworks.cli import teardown

    deleted = []
    job = SimpleNamespace(unschedule=lambda: None, delete=lambda: deleted.append("job"))
    views = {}
    fs = SimpleNamespace(
        get_feature_view=lambda name, version: views.get((name, version))
    )
    project = SimpleNamespace(
        get_feature_store=lambda: fs,
        get_job_api=lambda: SimpleNamespace(get_job=lambda name: job),
    )
    deleter = teardown.Deleter(project)
    asset = teardown.Asset(
        "job",
        "cc_fraud_fv_1_log_1_offline_fg_materialization",
        owned_by="fraud-example",
    )
    views[("cc_fraud_fv", 1)] = SimpleNamespace(description="the card fraud features")
    assert deleter.delete(asset).startswith("kept")
    views[("cc_fraud_fv", 1)] = SimpleNamespace(
        description="fraud-example: card features"
    )
    assert deleter.delete(asset) == "deleted"
    # Its feature view is gone, so the job is nobody's.
    views.clear()
    assert deleter.delete(asset) == "deleted"
    assert deleted == ["job", "job"]


@pytest.fixture
def retail(tmp_path, monkeypatch, logged_in):
    """A git repository with a silver and a gold layer, each registered by its directory.

    Silver is registered twice, so its entry, 1, was refreshed rather than duplicated; gold is entry 2.
    The registry is faked in memory, keyed by each entry's location.
    """
    import yaml

    repo = tmp_path / "retail"
    silver, gold = repo / "layers" / "silver", repo / "layers" / "gold"
    origin = "git@github.com:example/retail.git"
    monkeypatch.delenv("HOPSFS_USER_HOME_DIR", raising=False)
    silver.mkdir(parents=True)
    gold.mkdir()
    run_git(repo, "init", "-q")
    run_git(repo, "remote", "add", "origin", origin)
    (silver / "system.yaml").write_text(
        yaml.safe_dump({"layer": {"kind": "silver"}, "sources": []})
    )
    (gold / "system.yaml").write_text(
        yaml.safe_dump({"layer": {"kind": "gold"}, "sources": [{"name": "sales"}]})
    )
    registry = {}

    def register(location, name, factory, **kwargs):
        ident = registry.get(location, {}).get("id", len(registry) + 1)
        row = {"id": ident, "name": name, "factory": factory, "pathToCode": location}
        registry[location] = row
        return row

    def send(method, path, **kwargs):
        assert path[:3] == ["project", 7, "mlsystems"]
        if method == "POST":
            body = json.loads(kwargs["data"])
            return register(body["pathToCode"], body["name"], body.get("factory"))
        if len(path) == 3:
            assert method == "GET"
            return {"count": len(registry), "items": list(registry.values())}
        row = next(row for row in registry.values() if row["id"] == path[3])
        if method == "DELETE":
            del registry[row["pathToCode"]]
            return None
        assert method == "GET"
        return row

    backend = SimpleNamespace(_project_id=7, _send_request=send)
    monkeypatch.setattr(ml_system_api.client, "_get_instance", lambda: backend)
    for path in [silver, gold, silver]:
        name = f"Retail {path.name}"
        done = CliRunner().invoke(
            cli, ["factory", "system", "register", str(path), "--name", name]
        )
        assert done.exit_code == 0, done.output
    return SimpleNamespace(
        origin=origin, silver=silver, gold=gold, registry=registry, register=register
    )


def test_registering_a_directory_again_refreshes_its_entry(retail):
    from hopsworks.cli.commands import mlsystem

    assert len(retail.registry) == 2
    assert mlsystem._find("silver")["id"] == 1
    assert mlsystem._find("gold")["id"] == 2
    others = mlsystem._other_docs(mlsystem._find("silver"), retail.silver)
    assert others["gold"]["sources"] == [{"name": "sales"}]


@pytest.mark.parametrize(
    ("command", "options"),
    [
        ("delete", ["--assets", "--yes"]),
        ("delete-assets", ["--table", "sales:1"]),
        ("status", ["--no-summary"]),
    ],
)
@pytest.mark.parametrize(
    ("entry", "layer"),
    [("1", "gold"), ("2", "silver")],
    ids=["silver-entry", "gold-entry"],
)
def test_an_entry_refuses_a_path_to_another_directory(
    retail, command, options, entry, layer
):
    directory = getattr(retail, layer)
    refused = CliRunner().invoke(
        cli,
        ["factory", "system", command, entry, "--path", str(directory), *options],
    )
    assert refused.exit_code != 0
    assert "not the directory" in refused.output


def test_a_repository_entry_cannot_delete_a_directory_in_it(retail):
    legacy = retail.register(retail.origin, "Retail gold", "analytics-gold")
    args = [
        "delete",
        str(legacy["id"]),
        "--assets",
        "--yes",
        "--path",
        str(retail.gold),
    ]
    refused = CliRunner().invoke(cli, ["factory", "system", *args])
    assert refused.exit_code != 0
    assert "identifies only the repository" in refused.output
    assert f"hops factory system remove {legacy['id']}" in refused.output
    register = f"hops factory system register {shlex.quote(str(retail.gold))}"
    assert f"{register} --name 'Retail gold'" in (" ".join(refused.output.split()))
    assert len(retail.registry) == 3
    assert retail.gold.exists()
    assert retail.silver.exists()


def test_deleting_an_entry_removes_only_its_directory(retail):
    args = ["delete", "2", "--assets", "--yes", "--path", str(retail.gold)]
    done = CliRunner().invoke(cli, ["factory", "system", *args])
    assert done.exit_code == 0, done.output
    assert {row["id"] for row in retail.registry.values()} == {1}
    assert retail.silver.exists()
    assert not retail.gold.exists()


def test_ingestion_teardown_keeps_table_read_by_an_analytics_layer():
    from hopsworks.cli import teardown

    doc = {
        "ingestion": {
            "sources": [
                {
                    "tables": [
                        {"ingested": {"feature_group": "crm_orders", "version": 1}}
                    ]
                }
            ]
        }
    }
    other = {
        "layer": {"kind": "silver"},
        "sources": [{"name": "crm_orders", "version": 1}],
    }
    independent, _ = teardown.plan(doc, "crm", {})
    assert any(
        a.kind == "feature group" and a.name == "crm_orders" for a in independent
    )
    planned, kept = teardown.plan(doc, "crm", {"silver": other})
    assert all(a.name != "crm_orders" for a in planned)
    assert any("crm_orders" in reason and "silver" in reason for reason in kept)


@pytest.mark.parametrize("storage", ["git", "git-ssh", "hopsfs"])
def test_parent_teardown_preserves_a_registered_child(
    tmp_path, monkeypatch, logged_in, storage
):
    from hopsworks.cli import teardown
    from hopsworks.cli.commands import mlsystem

    project = SimpleNamespace(name="demo")
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    home = tmp_path / "Users" / "tester"
    parent = home / "pipeline"
    child = parent / "nested" / "reports"
    child.mkdir(parents=True)
    if storage != "hopsfs":
        monkeypatch.delenv("HOPSFS_USER_HOME_DIR", raising=False)
        run_git(parent, "init", "-q")
        run_git(
            parent,
            "remote",
            "add",
            "origin",
            "https://example.invalid/team/pipeline.git",
        )
    else:
        monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(home))
    rows = []
    for number, directory in enumerate([parent, child], start=1):
        (directory / "system.yaml").write_text("system: {}\n")
        rows.append(
            {
                "id": number,
                "name": directory.name,
                "pathToCode": mlsystem.code_location(directory, project.name),
            }
        )
    if storage == "git-ssh":
        rows[1]["pathToCode"] = rows[1]["pathToCode"].replace(
            "https://example.invalid/", "ssh://git@example.invalid/"
        )
    monkeypatch.setattr(ml_system_api, "_list", lambda: rows)
    deleted = []
    monkeypatch.setattr(ml_system_api, "_remove", deleted.append)

    def delete(self, asset):
        deleted.append(str(asset))
        return "deleted"

    monkeypatch.setattr(teardown.Deleter, "delete", delete)
    args = ["factory", "system", "delete", "pipeline", "--assets", "--yes"]
    if storage != "hopsfs":
        args += ["--path", str(parent)]
    refused = CliRunner().invoke(cli, args)
    assert refused.exit_code != 0, refused.output
    assert "reports" in refused.output, refused.output
    assert not deleted
    assert (child / "system.yaml").is_file()
    rows.pop()
    done = CliRunner().invoke(cli, args)
    assert done.exit_code == 0, done.output
    assert deleted[-1] == 1
    assert not parent.exists()


def test_job_prefix_sweep_keeps_a_job_registered_by_another_layer(
    monkeypatch, logged_in, system_dir
):
    import yaml

    peer = system_dir.parent / "reports"
    peer.mkdir()
    shared = "churn-example-refresh"
    (peer / "system.yaml").write_text(
        yaml.safe_dump(
            {"layer": {"kind": "silver"}, "outputs": {"jobs": [{"name": shared}]}}
        )
    )
    (system_dir / "system.yaml").write_text("system: {}\n")
    rows = [
        SYSTEMS[0],
        {
            "id": 80,
            "name": "reports",
            "pathToCode": "/Projects/churndemo/Users/meb10000/reports",
        },
    ]
    monkeypatch.setattr(ml_system_api, "_list", lambda: rows)
    monkeypatch.setattr(ml_system_api, "_remove", lambda ident: None)
    deleted = []
    jobs = [
        SimpleNamespace(
            name=name,
            unschedule=lambda: None,
            delete=lambda name=name: deleted.append(name),
        )
        for name in [shared, "churn-example-eda"]
    ]
    project = mock.Mock()
    project.get_job_api.return_value.get_jobs.return_value = jobs
    project.get_dataset_api.return_value.exists.return_value = False
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "Churn next month", "--assets", "--yes"]
    )
    assert done.exit_code == 0, done.output
    assert deleted == ["churn-example-eda"]


# The remote of the repository the shared-teardown tests build.
CRM_REMOTE = "https://github.com/example/hops-crm.git"


@pytest.mark.parametrize(
    ("branch", "pushed"),
    [
        ("hops/crm", []),
        ("main", [("push", CRM_REMOTE, "--delete", "hops/crm")]),
        (None, []),
    ],
    ids=["same-branch", "own-branch", "no-branch"],
)
def test_shared_repository_teardown_only_removes_branches_exclusive_to_the_selected_system(
    tmp_path, monkeypatch, logged_in, branch, pushed
):
    import yaml
    from hopsworks.cli import teardown
    from hopsworks.cli.commands import mlsystem

    monkeypatch.setattr(
        session, "get_project", lambda ctx: SimpleNamespace(name="demo")
    )
    repo = tmp_path / "worktree"
    selected, peer = repo / "crm", repo / "reports"
    selected.mkdir(parents=True)
    peer.mkdir()
    run_git(repo, "init", "-q")
    run_git(repo, "remote", "add", "origin", CRM_REMOTE)
    monkeypatch.delenv("HOPSFS_USER_HOME_DIR", raising=False)
    rows = []
    for ordinal, path, head in [(1, selected, "hops/crm"), (2, peer, branch)]:
        rows.append(
            {
                "id": ordinal,
                "name": path.name,
                "pathToCode": mlsystem.code_location(path),
            }
        )
        if head:
            (path / "system.yaml").write_text(
                yaml.safe_dump(
                    {"system": {"repo": {"url": CRM_REMOTE, "branch": head}}}
                )
            )
    monkeypatch.setattr(ml_system_api, "_list", lambda: rows)
    monkeypatch.setattr(ml_system_api, "_remove", lambda ident: None)
    monkeypatch.setattr(teardown.Deleter, "delete", lambda self, asset: "gone")
    writes = []

    def git(directory, *args, **kwargs):
        if args[0] == "remote":
            # A renamed local origin must not redirect deletion of the recorded branch.
            value = "https://github.com/example/scratch.git"
        elif args[0] == "ls-remote":
            assert args[-1] == CRM_REMOTE
            value = "a\trefs/heads/main\nb\trefs/heads/hops/crm\n"
        else:
            assert args[0] == "push"
            writes.append(args)
            value = ""
        return SimpleNamespace(returncode=0, stdout=value, stderr="")

    def github(*args):
        writes.append(args)
        return 204, None

    monkeypatch.setattr(teardown, "_git", git)
    monkeypatch.setattr(teardown, "_github", github)
    done = CliRunner().invoke(
        cli,
        [
            "factory",
            "system",
            "delete",
            "crm",
            "--repo",
            "--yes",
            "--path",
            str(selected),
        ],
    )
    assert done.exit_code == 0, done.output
    assert writes == pushed
    assert peer.is_dir()
    assert not selected.exists()


def test_ml_code_in_its_resources_directory_is_deleted_once(
    tmp_path, monkeypatch, logged_in
):
    from hopsworks.cli import teardown

    directory = tmp_path / "Resources" / "orders"
    directory.mkdir(parents=True)
    manifest = directory / "system.yaml"
    manifest.write_text("writes: {}\n")
    entry = {"id": 7, "name": "orders", "pathToCode": "/Projects/demo/Resources/orders"}
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path / "Users" / "owner"))
    monkeypatch.setattr(
        session, "get_project", lambda ctx: SimpleNamespace(name="demo")
    )
    monkeypatch.setattr(ml_system_api, "_list", lambda: [entry])
    removed = []
    monkeypatch.setattr(ml_system_api, "_remove", removed.append)

    def delete_asset(self, asset):
        if asset.kind == "directory":
            # HopsFS can still show the directory after the API removes its contents.
            manifest.unlink()
        return "deleted"

    monkeypatch.setattr(teardown.Deleter, "delete", delete_asset)
    result = CliRunner().invoke(
        cli, ["factory", "system", "delete", "orders", "--assets", "--yes"]
    )
    assert result.exit_code == 0, result.output
    assert not directory.exists()
    assert removed == [7]


def test_failed_ml_directory_cleanup_keeps_its_record_for_the_same_delete(
    monkeypatch, logged_in, system_dir
):
    from hopsworks.cli import teardown

    # No other system whose system.yaml cannot be read, which would keep the code and the entry.
    monkeypatch.setattr(ml_system_api, "_list", lambda factory=None: SYSTEMS[:1])

    spec = system_dir / "system.yaml"
    original = spec.read_bytes()
    removed = []
    monkeypatch.setattr(ml_system_api, "_remove", removed.append)
    monkeypatch.setattr(teardown.Deleter, "delete", lambda self, asset: "gone")
    args = ["factory", "system", "delete", "Churn next month", "--assets", "--yes"]
    with monkeypatch.context() as patch:

        def partly_remove(path):
            spec.unlink()
            raise PermissionError("directory busy")

        patch.setattr(teardown.shutil, "rmtree", partly_remove)
        failed = CliRunner().invoke(cli, args)
    assert failed.exit_code != 0
    assert "directory busy" in failed.output
    assert not removed
    assert spec.read_bytes() == original
    done = CliRunner().invoke(cli, args)
    assert done.exit_code == 0
    assert removed == [7]
    assert not system_dir.exists()


@pytest.mark.parametrize(
    "origin",
    [
        "https://github.com/Org/Hops-Churn.git",
        "https://user@github.com/org/hops-churn.git",
        "ssh://git@github.com:22/org/hops-churn.git",
    ],
)
def test_equivalent_peer_repositories_are_kept_before_git_operations(
    monkeypatch, origin
):
    from hopsworks.cli import teardown

    doc = {
        "system": {
            "repo": {"url": "https://github.com/org/hops-churn", "branch": "hops/churn"}
        }
    }
    remote = mock.Mock()
    monkeypatch.setattr(teardown, "_git", remote)
    message = teardown.delete_repo(doc, "churn", "p", peers=[(origin, {})])
    assert "another registered system shares the repository" in message
    remote.assert_not_called()


def test_ssh_alias_preserves_checkout_transport_and_nondefault_port(
    monkeypatch, tmp_path
):
    from hopsworks.cli import teardown

    monkeypatch.setattr(teardown.shutil, "which", lambda name: "/usr/bin/ssh")
    config = mock.Mock(
        return_value=SimpleNamespace(
            returncode=0, stdout="hostname github.com\nport 22\n"
        )
    )
    monkeypatch.setattr(teardown.subprocess, "run", config)
    alias = "git@work-account:Team/Shared.git"
    https = "https://github.com/team/shared"
    assert teardown.git_repository(alias) == teardown.git_repository(https)
    assert teardown.git_repository(
        "ssh://git@work-account:2222/Team/Shared"
    ) != teardown.git_repository(https)
    git = mock.Mock(
        side_effect=[
            SimpleNamespace(stdout=alias),
            SimpleNamespace(stdout="", stderr="", returncode=0),
        ]
    )
    monkeypatch.setattr(teardown, "_git", git)
    doc = {"system": {"repo": {"url": https, "branch": "hops/churn"}}}
    assert teardown.delete_repo(doc, "churn", "p", tmp_path) == "gone"
    assert git.call_args.args[-1] == alias


@pytest.mark.parametrize(
    ("origin", "used"),
    [
        ("git://github.com/team/shared.git", "git://github.com/team/shared.git"),
        ("/srv/git/shared.git", "/srv/git/shared.git"),
        ("https://github.com/fork/shared.git", "https://github.com/team/shared.git"),
        ("", "https://github.com/team/shared.git"),
    ],
)
def test_branch_cleanup_replaces_only_an_origin_of_another_repository(
    monkeypatch, tmp_path, origin, used
):
    from hopsworks.cli import teardown

    git = mock.Mock(
        side_effect=[
            SimpleNamespace(stdout=origin),
            SimpleNamespace(stdout="", stderr="", returncode=0),
        ]
    )
    monkeypatch.setattr(teardown, "_git", git)
    doc = {
        "system": {
            "repo": {"url": "https://github.com/team/shared", "branch": "hops/x"}
        }
    }
    assert teardown.delete_repo(doc, "churn", "p", tmp_path) == "gone"
    assert git.call_args.args[-1] == used


@pytest.mark.parametrize(
    ("on_github", "outcome"),
    [
        (["hops/churn"], "deleted"),
        (
            ["hops/churn", "hops/other-build"],
            "deleted hops/churn; kept org/hops-churn, which holds other builds",
        ),
    ],
)
def test_a_mirror_origin_does_not_decide_that_the_repository_holds_one_build(
    monkeypatch, tmp_path, on_github, outcome
):
    from hopsworks.cli import teardown

    mirror, recorded = "/srv/mirrors/churn.git", "https://github.com/org/hops-churn.git"
    heads = {mirror: ["hops/churn"], recorded: on_github}
    calls = []

    def git(directory, *args, host=None):
        calls.append(args)
        if args[:2] == ("remote", "get-url"):
            return SimpleNamespace(stdout=mirror, stderr="", returncode=0)
        if args[0] == "ls-remote":
            listed = "".join(f"0\trefs/heads/{b}\n" for b in heads[args[-1]])
            return SimpleNamespace(stdout=listed, stderr="", returncode=0)
        return SimpleNamespace(stdout="", stderr="", returncode=0)

    monkeypatch.setattr(teardown, "_git", git)
    github = mock.Mock(return_value=(204, None))
    monkeypatch.setattr(teardown, "_github", github)
    doc = {"system": {"repo": {"url": recorded, "branch": "hops/churn"}}}
    assert teardown.delete_repo(doc, "churn", "p", tmp_path) == outcome
    if outcome == "deleted":
        github.assert_called_once_with("github.com", "DELETE", "repos/org/hops-churn")
    else:
        github.assert_not_called()
        assert calls[-1] == ("push", recorded, "--delete", "hops/churn")


def test_nested_registration_refuses_ambiguous_legacy_entry_and_reuses_matching_directory(
    monkeypatch,
):
    from hopsworks.cli.commands import mlsystem

    requested = "git@github.com:org/demo.git#hopsworks-path=/layers/churn"
    remote = "https://github.com/org/demo"
    legacy = {"id": 13, "name": "Churn", "pathToCode": remote}
    other = {
        "id": 21,
        "name": "Other",
        "pathToCode": remote + "#hopsworks-path=/layers/other",
    }
    entries = [other, legacy]
    monkeypatch.setattr(ml_system_api, "_list", lambda: entries)
    with pytest.raises(click.ClickException, match="Registry entry 13") as refused:
        mlsystem._registered_git_location(requested, "Churn")
    assert "`hops factory system remove 13` and retry" in refused.value.message
    registered = remote + "#hopsworks-path=/layers/churn"
    entries.append({"id": 16, "name": "Churn", "pathToCode": registered})
    assert mlsystem._registered_git_location(requested, "Churn") == registered
    monkeypatch.setattr(mlsystem, "code_location", lambda *args: requested)
    mlsystem._check_path(
        Path("layers/churn"), entries[-1], SimpleNamespace(name="demo")
    )
    with pytest.raises(click.ClickException, match="not the directory"):
        mlsystem._check_path(Path("layers/churn"), other, SimpleNamespace(name="demo"))


# A silver layer that reads version 1 of sales, which a gold mart writes version 2 of.
READER = {"layer": {"kind": "silver"}, "sources": [{"name": "sales", "version": 1}]}
SALES_MART = {
    "layer": {"kind": "gold"},
    "marts": [{"tables": [{"name": "sales", "version": 2}]}],
}


@pytest.mark.parametrize("version", [1, None], ids=["read-version", "all-versions"])
def test_a_peer_protects_the_versions_it_reads(version):
    from hopsworks.cli.commands import mlsystem

    check = mlsystem._owned_check(SALES_MART, "mart", {"reader": READER})
    with pytest.raises(click.ClickException, match="reader"):
        check("feature group", "sales", version)


def test_a_peer_leaves_other_versions_to_their_owner():
    from hopsworks.cli import teardown
    from hopsworks.cli.commands import mlsystem

    check = mlsystem._owned_check(SALES_MART, "mart", {"reader": READER})
    check("feature group", "sales", 2)
    writes = {"writes": {"feature_group": "sales", "version": 2}}
    assets, _ = teardown.plan(writes, "sales", {"reader": READER})
    groups = [a for a in assets if a.name == "sales" and a.kind == "feature group"]
    assert [group.version for group in groups] == [2]


@pytest.mark.parametrize("contents", ["layer: [", "[]"])
def test_invalid_peer_manifest_names_peer_and_preserves_registry(
    tmp_path, monkeypatch, logged_in, contents
):
    from hopsworks.cli.commands import mlsystem

    selected, peer = tmp_path / "selected", tmp_path / "peer"
    selected.mkdir()
    peer.mkdir()
    (selected / "system.yaml").write_text("layer: {kind: gold}")
    (peer / "system.yaml").write_text(contents)
    entries = [
        {"id": n, "name": name, "pathToCode": "/Projects/demo/" + name}
        for n, name in [(1, "selected"), (2, "peer")]
    ]
    monkeypatch.setattr(ml_system_api, "_list", lambda: entries)
    monkeypatch.setattr(mlsystem, "_local_dir", lambda e: tmp_path / e["name"])
    remove = mock.Mock()
    monkeypatch.setattr(ml_system_api, "_remove", remove)
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete-assets", "selected", "--job", "example"]
    )
    assert done.exit_code == 1
    assert "peer (id 2)" in done.output
    assert str(peer / "system.yaml") in done.output
    remove.assert_not_called()


def test_full_teardown_refuses_another_builds_lease_before_deleting(
    tmp_path, monkeypatch, logged_in
):
    from hopsworks.cli import system_doc
    from hopsworks.cli.commands import mlsystem

    target = tmp_path / "sales"
    target.mkdir()
    (target / "system.yaml").write_text("layer: {kind: gold}")
    system_doc.acquire(target, token="other-build")
    monkeypatch.setattr(mlsystem, "_local_dir", lambda e: target)
    monkeypatch.setattr(
        ml_system_api,
        "_list",
        lambda: [{"id": 3, "name": "sales", "pathToCode": "/Projects/demo/sales"}],
    )
    remove = mock.Mock()
    monkeypatch.setattr(ml_system_api, "_remove", remove)
    result = CliRunner().invoke(
        cli, ["factory", "system", "delete", "sales", "--assets", "--yes"]
    )
    assert result.exit_code == 4, result.output
    assert target.exists()
    remove.assert_not_called()


def test_full_teardown_holds_lease_until_failure_and_releases_it_for_retry(
    tmp_path, monkeypatch, logged_in
):
    from hopsworks.cli import system_doc
    from hopsworks.cli.commands import analytics, mlsystem

    (tmp_path / "system.yaml").write_text("layer: {kind: gold}")
    entry = {"id": 3, "name": "sales", "pathToCode": "/Projects/demo/sales"}
    monkeypatch.setattr(mlsystem, "_local_dir", lambda e: tmp_path)
    monkeypatch.setattr(ml_system_api, "_list", lambda: [entry])

    def fail_cleanup(*args):
        assert system_doc.lease(tmp_path) is not None
        with pytest.raises(system_doc.LeaseHeld):
            system_doc.acquire(tmp_path)
        raise RuntimeError("job service unavailable")

    monkeypatch.setattr(analytics, "delete_layer", fail_cleanup)
    result = CliRunner().invoke(
        cli, ["factory", "system", "delete", "sales", "--assets", "--yes"]
    )
    assert result.exit_code == 1
    assert "job service unavailable" in result.output
    assert system_doc.lease(tmp_path) is None


def test_without_git_code_outside_hopsfs_has_no_location(tmp_path, monkeypatch):
    without_git(monkeypatch, tmp_path)
    monkeypatch.setattr(mlsystem, "hopsfs_mount", lambda: None)
    with pytest.raises(click.ClickException, match="nor in a Git repository"):
        mlsystem.code_location(tmp_path)
