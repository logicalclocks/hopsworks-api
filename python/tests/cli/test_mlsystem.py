"""`hops factory system`: the project's ML systems registry."""

from __future__ import annotations

import contextlib
import copy
import json
import shlex
import shutil
import subprocess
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


def _nothing_listed() -> dict:
    """The job and environment listings of a project with neither, which a delete's plan reads for the system's name patterns."""
    return {
        "get_job_api": lambda: SimpleNamespace(get_jobs=list),
        "get_environment_api": lambda: SimpleNamespace(get_environments=list),
    }


@pytest.fixture
def logged_in(monkeypatch):
    from hopsworks.cli import teardown

    project = mock.Mock(name="churndemo", **_nothing_listed())
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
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
        "model churn_model v1",
        "model churn_research v1",
        "feature view churn_fv v2",
        # Its earlier round, which the training history records in prose.
        "feature view churn_fv v1",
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
        "environments churn-example-*-env (any not named above)",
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
    assert plan.index("feature view retrieval v1") < plan.index(
        "feature group candidate_embeddings v1"
    )
    assert {
        "model query_model",
        "model ranking_model",
        "feature view customers v1",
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
        "environments crm-ingestion-*-env (any not named above)",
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


def test_a_version_that_is_not_a_whole_number_stops_the_delete_before_anything_goes(
    monkeypatch, logged_in, system_dir
):
    import yaml
    from hopsworks.cli import teardown

    training = {**SPEC["training"], "model": {"name": "churn_model", "version": "v1"}}
    (system_dir / "system.yaml").write_text(
        yaml.safe_dump({**SPEC, "training": training})
    )
    deleted, removed = [], []
    monkeypatch.setattr(teardown.Deleter, "delete", lambda self, a: deleted.append(a))
    monkeypatch.setattr(ml_system_api, "_list", lambda factory=None: SYSTEMS[:1])
    monkeypatch.setattr(ml_system_api, "_remove", removed.append)

    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "7", "--assets", "--yes"]
    )

    assert done.exit_code != 0
    assert (
        "Model churn_model at training.model in system.yaml records version 'v1', "
        "which is not a whole number of at least 1." in done.output
    )
    assert deleted == [] and removed == []
    assert (system_dir / "system.yaml").is_file()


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


def test_remote_git_that_does_not_finish_fails_as_git_does(monkeypatch):
    """A remote that never answers is an error each caller reports, not a traceback."""
    from hopsworks.cli import teardown

    def hang(cmd, **kw):
        raise subprocess.TimeoutExpired(cmd, kw["timeout"])

    monkeypatch.setattr(teardown.subprocess, "run", hang)
    result = teardown._git(None, "ls-remote", "origin")
    assert result.returncode != 0
    assert result.stderr == "git did not finish within 120 seconds"


@pytest.mark.parametrize(
    ("stderr", "reason"),
    [
        (
            "fatal: could not read Username for 'https://github.com': terminal prompts disabled\n",
            "fatal: could not read Username for 'https://github.com': terminal prompts disabled",
        ),
        ("", "git exited with 128"),
    ],
)
def test_peer_check_reports_why_origin_cannot_be_read(
    monkeypatch, tmp_path, stderr, reason
):
    from hopsworks.cli import teardown

    calls = []

    def git(directory, *args, host=None):
        calls.append((args, host))
        if args[:2] == ("remote", "get-url"):
            return SimpleNamespace(
                returncode=0, stdout="https://github.com/o/r.git\n", stderr=""
            )
        return SimpleNamespace(returncode=128, stdout="", stderr=stderr)

    monkeypatch.setattr(teardown, "_git", git)
    with pytest.raises(click.ClickException) as refused:
        mlsystem._PeerCheckout(tmp_path).remote_branches  # noqa: B018
    assert f"Cannot verify the peer manifests on origin: {reason}." in (
        refused.value.message
    )
    assert "without --assets" in refused.value.message
    # Signed in through gh, as cleanup's other remote operations are.
    assert calls[-1] == (
        ("ls-remote", "--symref", "origin", "HEAD", "refs/heads/hops/*"),
        "github.com",
    )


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


def _feature_store(groups: list, deleted: list):
    """A feature store holding `groups`, given as (name, version, description); a deleted group leaves it."""
    held = []

    def group(name, version, description):
        fg = SimpleNamespace(name=name, version=version, description=description)

        def delete():
            held.remove(fg)
            deleted.append((name, version))

        fg.delete = delete
        return fg

    held.extend(group(*g) for g in groups)
    return SimpleNamespace(get_feature_groups=lambda name=None: list(held))


def _of(term: str, system: str) -> str:
    """The description the fork gives an entity resolution group of `system`."""
    return f"Entity aliases of the term {term} of ontology system {system.replace('-', '_')}"


def test_a_feature_group_pattern_deletes_the_groups_it_matches():
    from hopsworks.cli import teardown

    deleted = []
    fs = _feature_store(
        [
            (
                "sales_ontology_customer_1a2b3c4d_entity_alias",
                1,
                _of("Customer", "sales-ontology"),
            ),
            (
                "sales_ontology_customer_1a2b3c4d_entity_alias",
                2,
                _of("Customer", "sales-ontology"),
            ),
            (
                "sales_ontology_supplier_5e6f7a8b_entity_alias",
                1,
                _of("Supplier", "sales-ontology"),
            ),
            (
                "hr_ontology_customer_9c0d1e2f_entity_alias",
                1,
                _of("Customer", "hr-ontology"),
            ),
            (
                "sales_ontology_semantic",
                1,
                "Semantic rows of ontology system sales_ontology",
            ),
        ],
        deleted,
    )
    deleter = teardown.Deleter(SimpleNamespace(get_feature_store=lambda: fs))
    asset = teardown.Asset(
        "feature group", "sales_ontology_*_entity_alias", 1, owned_by="sales-ontology"
    )

    assert deleter.delete(asset) == "deleted"
    assert deleted == [
        ("sales_ontology_customer_1a2b3c4d_entity_alias", 1),
        ("sales_ontology_supplier_5e6f7a8b_entity_alias", 1),
    ]
    # A pattern without the system that made the groups deletes nothing.
    unowned = teardown.Asset("feature group", "sales_ontology_*_entity_alias")
    assert deleter.delete(unowned).startswith("kept")
    assert len(deleted) == 2


SALES_GROUPS = [
    ("sales_customer_1a2b3c4d_entity_alias", 1, _of("Customer", "sales")),
    ("sales_customer_1a2b3c4d_entity_alias", 2, _of("Customer", "sales")),
    ("sales_customer_1a2b3c4d_entity_vectors", 1, _of("Customer", "sales")),
    ("sales_eu_customer_5e6f7a8b_entity_alias", 1, _of("Customer", "sales-eu")),
    ("sales_eu_customer_5e6f7a8b_entity_vectors", 1, _of("Customer", "sales-eu")),
    # Carries sales-eu's slug, so it is sales-eu's whatever its description says.
    ("sales_eu_supplier_3a4b5c6d_entity_alias", 1, _of("Supplier", "sales")),
    # Matched by sales's pattern, made by nobody's build.
    ("sales_region_entity_alias", 1, "Region spellings, kept by hand"),
]


def _delete_patterns(slug: str, others: dict[str, dict], deleted: list) -> list[str]:
    from hopsworks.cli import teardown

    fs = _feature_store(SALES_GROUPS, deleted)
    deleter = teardown.Deleter(SimpleNamespace(get_feature_store=lambda: fs), others)
    assets, _ = teardown.plan(_ontology(slug), slug, others)
    patterns = [a for a in assets if a.kind == "feature group" and "*" in a.name]
    return [deleter.delete(a) for a in patterns]


@pytest.mark.parametrize("readable", [True, False])
def test_a_pattern_leaves_the_groups_of_a_system_whose_slug_extends_it(readable):
    deleted = []
    # A system.yaml that names nothing leaves only the slug to protect sales-eu's groups.
    others = {"sales-eu": _ontology("sales-eu") if readable else {}}

    outcomes = _delete_patterns("sales", others, deleted)

    assert deleted == [
        ("sales_customer_1a2b3c4d_entity_vectors", 1),
        ("sales_customer_1a2b3c4d_entity_alias", 1),
        ("sales_customer_1a2b3c4d_entity_alias", 2),
    ]
    assert (
        "sales_eu_supplier_3a4b5c6d_entity_alias v1 (sales-eu names it)" in outcomes[2]
    )


def test_the_longer_slug_deletes_its_groups_though_the_shorter_ones_pattern_matches_them():
    deleted = []

    _delete_patterns("sales-eu", {"sales": _ontology("sales")}, deleted)

    # The supplier group's description, written before the maker phrase, names
    # sales, so neither system deletes it.
    assert deleted == [
        ("sales_eu_customer_5e6f7a8b_entity_vectors", 1),
        ("sales_eu_customer_5e6f7a8b_entity_alias", 1),
    ]


def test_a_group_another_system_reads_is_kept_from_a_pattern():
    deleted = []
    reader = {
        "features": {"pipelines": [{"reads": ["sales_customer_1a2b3c4d_entity_alias"]}]}
    }

    outcomes = _delete_patterns("sales", {"reader": reader, "sales-eu": {}}, deleted)

    assert deleted == [("sales_customer_1a2b3c4d_entity_vectors", 1)]
    assert "sales_customer_1a2b3c4d_entity_alias v1 (reader names it)" in outcomes[2]


def test_a_pattern_keeps_only_the_version_another_system_names():
    from hopsworks.cli import teardown

    deleted = []
    name = "sales_customer_1a2b3c4d_entity_alias"
    made = _made("Customer", "sales", "t1")
    fs = _feature_store([(name, 1, made), (name, 2, made)], deleted)
    reader = {"features": {"pipelines": [{"feature_group": name, "version": 1}]}}
    deleter = teardown.Deleter(
        SimpleNamespace(get_feature_store=lambda: fs), {"reader": reader}
    )
    asset = teardown.Asset("feature group", "sales_*_entity_alias", owned_by="sales")

    outcome = deleter.delete(asset)

    assert deleted == [(name, 2)]
    assert f"{name} v1 (reader names it)" in outcome


def test_delete_assets_refuses_a_group_of_the_system_whose_slug_extends_it():
    from hopsworks.cli.commands import mlsystem

    check = mlsystem._owned_check(
        _ontology("sales"), "sales", {"sales-eu": _ontology("sales-eu")}
    )
    with pytest.raises(click.ClickException, match="named by the system sales-eu"):
        check("feature group", "sales_eu_customer_5e6f7a8b_entity_alias")
    check("feature group", "sales_customer_1a2b3c4d_entity_alias")
    # Nor does sales's pattern stop sales-eu deleting its own.
    mlsystem._owned_check(
        _ontology("sales-eu"), "sales-eu", {"sales": _ontology("sales")}
    )("feature group", "sales_eu_customer_5e6f7a8b_entity_alias")


def _made(term: str, system: str, term_id: str) -> str:
    """The description the fork gives an entity resolution group of `system` since it names its maker."""
    return (
        f"Entity aliases of ontology system {system}; term {term_id}: the spellings "
        f"in its sources of the entities of Term {term} ({term_id})"
    )


MADE_GROUPS = [
    # sales's Term "EU Supplier": sales-eu's pattern matches it, and its name
    # starts with sales-eu's stem.
    (
        "sales_eu_supplier_3a4b5c6d_entity_alias",
        1,
        _made("EU Supplier", "sales", "term-eu-supplier"),
    ),
    ("sales_eu_customer_5e6f7a8b_entity_alias", 1, _made("Customer", "sales-eu", "t1")),
    # Named after sales, made by a system that is no longer registered.
    (
        "sales_region_9a8b7c6d_entity_alias",
        1,
        _made("Region", "sales-archive", "t2"),
    ),
    # sales's, under a stem cut to fit Hopsworks' name limit.
    ("sa_0f1e2d3c_store_7b8c9d0e_entity_alias", 1, _made("Store", "sales", "t3")),
    ("hr_store_1c2d3e4f_entity_alias", 1, _made("Store", "hr", "t4")),
]


def test_a_group_whose_description_names_its_maker_is_that_systems_alone():
    from hopsworks.cli import teardown

    def delete_as(slug, other):
        deleted = []
        fs = _feature_store(MADE_GROUPS, deleted)
        others = {other: _ontology(other)}
        deleter = teardown.Deleter(
            SimpleNamespace(get_feature_store=lambda: fs), others
        )
        asset = teardown.Asset(
            "feature group",
            f"{slug.replace('-', '_')}_*_entity_alias",
            1,
            owned_by=slug,
        )
        return deleter.delete(asset), deleted

    outcome, deleted = delete_as("sales", "sales-eu")
    assert deleted == [
        ("sales_eu_supplier_3a4b5c6d_entity_alias", 1),
        ("sa_0f1e2d3c_store_7b8c9d0e_entity_alias", 1),
    ]
    assert "sales_eu_customer_5e6f7a8b_entity_alias v1 (sales-eu made it)" in outcome
    assert "sales_region_9a8b7c6d_entity_alias v1 (sales-archive made it)" in outcome

    outcome, deleted = delete_as("sales-eu", "sales")
    assert deleted == [("sales_eu_customer_5e6f7a8b_entity_alias", 1)]
    assert "sales_eu_supplier_3a4b5c6d_entity_alias v1 (sales made it)" in outcome


def test_a_group_that_names_its_maker_is_kept_while_another_system_reads_it():
    from hopsworks.cli import teardown

    deleted = []
    fs = _feature_store(MADE_GROUPS, deleted)
    reader = {
        "features": {
            "pipelines": [{"reads": ["sales_eu_supplier_3a4b5c6d_entity_alias"]}]
        }
    }
    deleter = teardown.Deleter(
        SimpleNamespace(get_feature_store=lambda: fs), {"reader": reader}
    )
    asset = teardown.Asset("feature group", "sales_*_entity_alias", 1, owned_by="sales")

    outcome = deleter.delete(asset)

    assert deleted == [("sa_0f1e2d3c_store_7b8c9d0e_entity_alias", 1)]
    assert "sales_eu_supplier_3a4b5c6d_entity_alias v1 (reader names it)" in outcome


def test_delete_assets_takes_the_maker_a_groups_description_names():
    from hopsworks.cli.commands import mlsystem

    def check(slug, other):
        return mlsystem._owned_check(_ontology(slug), slug, {other: _ontology(other)})

    supplier = MADE_GROUPS[0]
    check("sales", "sales-eu")("feature group", supplier[0], description=supplier[2])
    with pytest.raises(click.ClickException, match="named by the system sales;"):
        check("sales-eu", "sales")(
            "feature group", supplier[0], description=supplier[2]
        )
    region = MADE_GROUPS[2]
    with pytest.raises(click.ClickException, match="the system sales-archive"):
        check("sales", "sales-eu")("feature group", region[0], description=region[2])
    # Its name does not carry the slug; its description does.
    cut = MADE_GROUPS[3]
    check("sales", "sales-eu")("feature group", cut[0], description=cut[2])
    with pytest.raises(click.ClickException, match="does not carry its name"):
        check("sales", "sales-eu")("feature group", cut[0])


@pytest.mark.parametrize(
    ("description", "maker"),
    [
        (_made("Customer", "sales-eu", "t1"), "sales-eu"),
        ("ontology system sales; term ab12", "sales"),
        (_of("Customer", "sales-eu"), None),
        ("Entity aliases of ontology system sales: the spellings", None),
        ("old ontology system sales; terms", None),
        (None, None),
    ],
)
def test_the_maker_is_the_slug_of_the_phrase_alone(description, maker):
    from hopsworks.cli import teardown

    assert teardown.made_by(description) == maker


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
    deleter = teardown.Deleter(project, {"churn-example-v2": {}})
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


def _ontology(slug: str) -> dict:
    """The system.yaml keys an ontology factory build records (HWORKS-3744 contract, section 4)."""
    pkg = slug.replace("-", "_")
    llm, embedder = (
        "NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8",
        "Nemotron_3_5_Embed_1B_BF16",
    )
    return {
        "factory": {"name": "ontology", "version": 1},
        "app": {"name": slug, "url": f"/hopsworks-api/pythonapp/demo/{slug}/"},
        "features": {
            "pipelines": [
                {
                    "name": "ingest",
                    "job": {"name": f"{slug}-ingest", "schedule": "0 0 2 * * ?"},
                },
                {
                    "name": "compile",
                    "job": {"name": f"{slug}-compile", "schedule": "0 0 3 * * ?"},
                },
                {"name": "embed", "job": {"name": f"{slug}-embed"}},
                {"name": "reset", "job": {"name": f"{slug}-reset"}},
                {"name": "import", "job": {"name": f"{slug}-import"}},
                {"name": "resolve", "job": {"name": f"{slug}-resolve"}},
                {"name": "translate", "job": {"name": f"{slug}-translate"}},
            ],
            "writes": [
                {"feature_group": f"{pkg}_*_entity_alias", "version": 1},
                {"feature_group": f"{pkg}_*_entity_vectors", "version": 1},
            ],
        },
        "embedding_model": {"name": embedder, "version": 1},
        "model": {"name": llm, "version": 1},
        "serving": {
            "deployments": [
                {
                    "deployment": "nemotronllm",
                    "role": "llm",
                    "model": llm,
                    "model_version": 1,
                    "shared": True,
                },
                {
                    "deployment": "nemotronembed",
                    "role": "embed",
                    "model": embedder,
                    "model_version": 1,
                    "shared": True,
                },
            ]
        },
    }


def test_the_inventory_takes_an_ontology_systems_shared_deployments():
    from hopsworks.cli import teardown

    plan = [
        str(a)
        for a in teardown.inventory(_ontology("sales-ontology"), "sales-ontology")
    ]
    assert plan == [
        "app sales-ontology",
        "deployment nemotronllm",
        "deployment nemotronembed",
        "job sales-ontology-ingest",
        "job sales-ontology-compile",
        "job sales-ontology-embed",
        "job sales-ontology-reset",
        "job sales-ontology-import",
        "job sales-ontology-resolve",
        "job sales-ontology-translate",
        "jobs sales-ontology-* (any not named above)",
        "model NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8 v1",
        "model Nemotron_3_5_Embed_1B_BF16 v1",
        "semantic project sales_ontology_* (if sales-ontology made it)",
        "feature group sales_ontology_*_entity_vectors v1 (if sales-ontology made it)",
        "feature group sales_ontology_*_entity_vectors (every other version sales-ontology made)",
        "feature group sales_ontology_*_entity_alias v1 (if sales-ontology made it)",
        "feature group sales_ontology_*_entity_alias (every other version sales-ontology made)",
        "environments sales-ontology-*-env (any not named above)",
        "directory Resources/sales-ontology",
        "directory Resources/ontology/sales-ontology",
    ]
    # Only an ontology system has a project copy of its graph.
    assert not any(
        "Resources/ontology/" in str(a)
        for a in teardown.inventory(SPEC, "churn-example")
    )


def test_an_ontology_systems_documents_groups_are_deleted_by_their_record():
    from hopsworks.cli import teardown

    doc = _ontology("sales-ontology")
    names = [
        "sales_ontology_documents",
        "sales_ontology_passages",
        "sales_ontology_document_pages",
    ]
    # As the documents job records them (ontology-app, SystemRecord.documents_groups).
    doc["documents"] = {
        "status": "met",
        "writes": [{"feature_group": name, "version": 1} for name in names],
    }
    assets, kept = teardown.plan(doc, "sales-ontology", {})
    planned = [str(a) for a in assets if a.kind == "feature group"]
    for name in names:
        assert f"feature group {name} v1" in planned
    assert kept == []

    deleted = []
    held = {
        (name, 1): SimpleNamespace(
            name=name,
            version=1,
            description=f"Documents of ontology system sales-ontology ({name})",
            delete=lambda name=name: deleted.append(held.pop((name, 1)).name),
        )
        for name in names
    }
    fs = SimpleNamespace(
        get_feature_group=lambda name, version: held.get((name, version)),
        get_feature_groups=lambda name=None: [
            g for (n, _), g in held.items() if n == name
        ],
    )
    deleter = teardown.Deleter(SimpleNamespace(get_feature_store=lambda: fs))
    for asset in assets:
        if asset.kind == "feature group" and "*" not in asset.name:
            deleter.delete(asset)
    # The inventory takes written groups in reverse order of system.yaml.
    assert deleted == names[::-1]
    assert held == {}


def test_a_system_named_ontology_deletes_only_its_own_copy_of_the_graph():
    from hopsworks.cli import teardown

    others = {"sales-ontology": _ontology("sales-ontology")}
    assets, _ = teardown.plan(_ontology("ontology"), "ontology", others)
    removed = []
    datasets = SimpleNamespace(exists=lambda path: True, remove=removed.append)
    deleter = teardown.Deleter(
        SimpleNamespace(
            get_dataset_api=lambda: datasets,
            get_semantic_layer_api=lambda: _layer([], []),
        ),
        others,
    )
    for asset in assets:
        if asset.kind == "directory":
            deleter.delete(asset)
    assert removed == ["Resources/ontology/ontology"]

    sales, _ = teardown.plan(
        _ontology("sales-ontology"),
        "sales-ontology",
        {"ontology": _ontology("ontology")},
    )
    assert [a.name for a in sales if a.kind == "directory"] == [
        "Resources/sales-ontology",
        "Resources/ontology/sales-ontology",
    ]


def test_an_ontology_system_recorded_before_the_patterns_still_owns_its_entity_groups():
    from hopsworks.cli import teardown

    doc = _ontology("sales-ontology")
    doc["features"]["writes"] = [
        {"feature_group": "sales_ontology_data_objects", "version": 1},
        {"feature_group": "sales_ontology_semantic", "version": 1},
    ]
    groups = [
        str(a)
        for a in teardown.inventory(doc, "sales-ontology")
        if a.kind == "feature group"
    ]
    assert groups[:2] == [
        "feature group sales_ontology_*_entity_vectors (every other version sales-ontology made)",
        "feature group sales_ontology_*_entity_alias (every other version sales-ontology made)",
    ]


def test_only_the_semantic_projects_defined_in_the_systems_directory_are_deleted():
    from hopsworks.cli import teardown

    def made(id, name, root):
        return SimpleNamespace(id=id, name=name, root_path=root)

    projects = [
        made(
            1,
            "sales_ontology_ontmount",
            "/Projects/p/Users/u/sales-ontology/semantic/sales_ontology_ontmount",
        ),
        made(
            2,
            "sales_ontology_eu_ontmount",
            "/Projects/p/Users/u/sales-ontology-eu/semantic/sales_ontology_eu_ontmount",
        ),
        made(3, "sales_ontology_by_hand", "/Projects/p/Resources/semantic/sales"),
    ]
    deleted = []
    layer = SimpleNamespace(get_projects=lambda: projects, _delete_by_id=deleted.append)
    deleter = teardown.Deleter(SimpleNamespace(get_semantic_layer_api=lambda: layer))
    asset = teardown.Asset(
        "semantic project", "sales_ontology_*", owned_by="sales-ontology"
    )

    assert deleter.delete(asset) == "deleted"
    assert deleted == [1]
    projects[:] = []
    assert deleter.delete(asset) == "gone"


def _recorded(slug: str) -> dict:
    """An ontology system's system.yaml once its jobs recorded what they created (HWORKS-3744 plan D49)."""
    doc = _ontology(slug)
    stem = slug.replace("-", "_")
    doc["env"] = {"status": "met", "name": "ontology-feb80439", "cloned": True}
    doc["time_spine"] = {
        "feature_group": "time_spine_day",
        "version": 1,
        "created": True,
    }
    doc["sources"] = {
        "status": "met",
        "catalogs": [
            {
                "catalog": "demo__sales_mysql",
                "data_source": "sales_mysql",
                "created": True,
            },
            {"catalog": "demo__crm", "data_source": "crm", "created": False},
        ],
        "mounts": [
            {"feature_group": "sales_orders", "version": 1, "id": 17, "created": True},
            {"feature_group": "sales_cities", "version": 1, "id": 16, "created": False},
        ],
    }
    doc["semantic_project"] = {
        "id": 4107,
        "name": stem,
        "root": f"Resources/ontology/{slug}/semantic",
        "created": True,
    }
    return doc


def test_the_inventory_takes_what_an_ontology_systems_jobs_recorded_as_created():
    from hopsworks.cli import teardown

    plan = [str(a) for a in teardown.inventory(_recorded("sales"), "sales")]

    assert (
        "semantic project sales (id 4107, root Resources/ontology/sales/semantic)"
        in plan
    )
    assert not any("sales_*" in line and "semantic" in line for line in plan)
    assert {
        "time spine time_spine_day v1",
        "mount sales_orders v1",
        "catalog demo__sales_mysql",
        "shared environment ontology-feb80439",
    } <= set(plan)
    # What the system found stays.
    assert "mount sales_cities v1" not in plan
    assert "catalog demo__crm" not in plan
    kinds = [a.kind for a in teardown.inventory(_recorded("sales"), "sales")]
    assert kinds.index("semantic project") < kinds.index("time spine")
    assert (
        kinds.index("mount")
        < kinds.index("catalog")
        < kinds.index("shared environment")
    )


def test_a_semantic_project_the_system_found_or_never_recorded_is_handled_apart():
    from hopsworks.cli import teardown

    found = _recorded("sales")
    found["semantic_project"]["created"] = False
    assert not any(
        a.kind == "semantic project" for a in teardown.inventory(found, "sales")
    )
    # A system from before the record falls back to the name pattern.
    assert "semantic project sales_* (if sales made it)" in [
        str(a) for a in teardown.inventory(_ontology("sales"), "sales")
    ]


def test_what_another_system_reads_or_found_is_kept():
    from hopsworks.cli import teardown

    other = _recorded("hr")
    other["sources"]["catalogs"] = [
        {"catalog": "demo__sales_mysql", "data_source": "sales_mysql", "created": False}
    ]
    other["sources"]["mounts"] = [
        {"feature_group": "sales_orders", "version": 1, "created": False}
    ]
    other["time_spine"]["created"] = False

    assets, kept = teardown.plan(_recorded("sales"), "sales", {"hr": other})

    names = {(a.kind, a.name) for a in assets}
    for key in [
        ("catalog", "demo__sales_mysql"),
        ("mount", "sales_orders"),
        ("time spine", "time_spine_day"),
        ("shared environment", "ontology-feb80439"),
    ]:
        assert key not in names
        assert any(line.startswith(f"kept {key[0]} {key[1]}") for line in kept), kept
    # Recorded assets are the system's by its record, not by a description.
    alone, _ = teardown.plan(_recorded("sales"), "sales", {})
    assert all(a.owned_by is None for a in alone if a.kind in {"mount", "catalog"})


def _layer(projects: list, deleted: list):
    return SimpleNamespace(
        get_project=lambda name: next((p for p in projects if p.name == name), None),
        get_projects=lambda: list(projects),
        # A delete by name would look the name up again, and find whichever project has it by then.
        _delete_by_id=deleted.append,
    )


def _paged(tree: dict[str, list[str]]):
    """`DatasetApi.list` over the listings of `tree`, by directory, one page at a time."""
    return lambda path, offset=0, limit=1000: tree[path][offset : offset + limit]


@pytest.mark.parametrize(
    ("found", "outcome"),
    [
        ((4107, "/Projects/demo/Resources/ontology/sales/semantic"), "deleted"),
        ((4107, "hdfs:///Projects/demo/Resources/ontology/sales/semantic/"), "deleted"),
        ((5000, "/Projects/demo/Resources/ontology/sales/semantic"), "now id 5000"),
        ((4107, "/Projects/demo/Resources/semantic/sales"), "its root is now"),
        (None, "gone"),
    ],
)
def test_the_recorded_semantic_project_is_deleted_only_while_it_is_the_recorded_one(
    found, outcome
):
    from hopsworks.cli import teardown

    projects = (
        []
        if found is None
        else [SimpleNamespace(name="sales", id=found[0], root_path=found[1])]
    )
    deleted = []
    deleter = teardown.Deleter(
        SimpleNamespace(get_semantic_layer_api=lambda: _layer(projects, deleted))
    )
    [asset] = [
        a
        for a in teardown.inventory(_recorded("sales"), "sales")
        if a.kind == "semantic project"
    ]

    assert outcome in deleter.delete(asset)
    assert deleted == ([4107] if outcome == "deleted" else [])


def _mount_deleter(group):
    from hopsworks.cli import teardown

    store = SimpleNamespace(get_feature_group=lambda name, version: group)
    return teardown.Deleter(SimpleNamespace(get_feature_store=lambda: store))


@pytest.mark.parametrize(
    ("live_id", "outcome"),
    [
        (17, "deleted"),
        (
            83,
            "kept mount sales_orders v1: it is now feature group 83, not the recorded 17",
        ),
    ],
)
def test_a_recorded_mount_is_deleted_only_while_it_is_the_recorded_group(
    live_id, outcome
):
    from hopsworks.cli import teardown

    deleted = []
    # 83: a member deleted the system's mount and made their own under its name and version.
    group = SimpleNamespace(
        name="sales_orders",
        version=1,
        id=live_id,
        delete=lambda: deleted.append(live_id),
    )
    [asset] = [
        a for a in teardown.inventory(_recorded("sales"), "sales") if a.kind == "mount"
    ]

    assert _mount_deleter(group).delete(asset) == outcome
    assert deleted == ([17] if outcome == "deleted" else [])


def test_a_mount_recorded_without_its_id_is_kept():
    from hopsworks.cli import teardown

    doc = _recorded("sales")
    del doc["sources"]["mounts"][0]["id"]
    deleted = []
    group = SimpleNamespace(
        name="sales_orders", version=1, id=17, delete=lambda: deleted.append(17)
    )
    [asset] = [a for a in teardown.inventory(doc, "sales") if a.kind == "mount"]

    assert _mount_deleter(group).delete(asset) == (
        "kept mount sales_orders v1: system.yaml does not record its feature group id, "
        "so whether the system created this group cannot be told"
    )
    assert deleted == []


def test_the_time_spine_stays_while_another_semantic_project_is_left():
    from hopsworks.cli import teardown

    deleted = []
    spine = SimpleNamespace(
        name="time_spine_day", version=1, delete=lambda: deleted.append(1)
    )
    projects = [SimpleNamespace(name="s1_wwi")]
    project = SimpleNamespace(
        get_semantic_layer_api=lambda: _layer(projects, []),
        get_feature_store=lambda: SimpleNamespace(
            get_feature_group=lambda name, version: spine
        ),
    )
    deleter = teardown.Deleter(project)
    asset = teardown.Asset("time spine", "time_spine_day", 1)

    assert deleter.delete(asset) == (
        "kept time spine time_spine_day v1: the semantic projects s1_wwi may read it"
    )
    projects.clear()
    assert deleter.delete(asset) == "deleted"
    assert deleted == [1]


@pytest.mark.parametrize(
    ("root", "removed", "outcome"),
    [
        (
            "/Projects/demo/Resources/ontology/sales/semantic",
            ["Resources/ontology/sales/graph"],
            "deleted all but Resources/ontology/sales/semantic (semantic project sales)",
        ),
        (
            "hdfs:///Projects/demo/Resources/ontology/sales/semantic/eu",
            [
                "Resources/ontology/sales/graph",
                "Resources/ontology/sales/semantic/models",
            ],
            "deleted all but Resources/ontology/sales/semantic/eu (semantic project sales)",
        ),
        (
            "/Projects/demo/Resources/ontology/sales",
            [],
            "kept directory Resources/ontology/sales: it is the root of semantic project sales",
        ),
        (
            "/Projects/demo/Resources/ontology/sales-eu/semantic",
            ["Resources/ontology/sales"],
            "deleted",
        ),
    ],
)
def test_the_copy_keeps_the_root_of_a_semantic_project_the_teardown_kept(
    root, removed, outcome
):
    from hopsworks.cli import teardown

    # Created again by a member under the recorded root, so it has another id.
    projects = [SimpleNamespace(name="sales", id=5000, root_path=root)]
    layer_deleted = []
    tree = {
        "Resources/ontology/sales": [
            "/Resources/ontology/sales/graph",
            "/Resources/ontology/sales/semantic",
        ],
        "Resources/ontology/sales/semantic": [
            "/Resources/ontology/sales/semantic/eu",
            "/Resources/ontology/sales/semantic/models",
        ],
    }
    gone = []
    datasets = SimpleNamespace(
        exists=lambda path: True, list=_paged(tree), remove=gone.append
    )
    deleter = teardown.Deleter(
        SimpleNamespace(
            get_dataset_api=lambda: datasets,
            get_semantic_layer_api=lambda: _layer(projects, layer_deleted),
        )
    )
    assets, _ = teardown.plan(_recorded("sales"), "sales", {})

    outcomes = {
        a.name: deleter.delete(a)
        for a in assets
        if a.kind in {"semantic project", "directory"} and "ontology" in str(a)
    }

    assert layer_deleted == []
    assert outcomes["Resources/ontology/sales"] == outcome
    assert gone == removed


def test_an_adopted_semantic_project_rooted_in_the_systems_directory_keeps_its_files():
    from hopsworks.cli import teardown

    doc = _recorded("sales")
    doc["semantic_project"] = {
        "id": 3001,
        "name": "wwi_orders",
        "root": "Resources/sales/dbt",
        "created": False,
    }
    projects = [
        SimpleNamespace(
            name="wwi_orders", id=3001, root_path="/Projects/demo/Resources/sales/dbt"
        )
    ]
    layer_deleted = []
    tree = {
        "Resources/sales": ["/Resources/sales/dbt", "/Resources/sales/wwi_notes.md"],
        "Resources/ontology/sales": ["/Resources/ontology/sales/graph"],
    }
    gone = []
    datasets = SimpleNamespace(
        exists=lambda path: True, list=_paged(tree), remove=gone.append
    )
    deleter = teardown.Deleter(
        SimpleNamespace(
            get_dataset_api=lambda: datasets,
            get_semantic_layer_api=lambda: _layer(projects, layer_deleted),
        )
    )
    assets, _ = teardown.plan(doc, "sales", {})

    outcomes = {
        a.name: deleter.delete(a)
        for a in assets
        if a.kind in {"semantic project", "directory"}
    }

    assert layer_deleted == []
    assert outcomes == {
        "Resources/sales": "deleted all but Resources/sales/dbt (semantic project wwi_orders)",
        "Resources/ontology/sales": "deleted",
    }
    assert gone == ["Resources/sales/wwi_notes.md", "Resources/ontology/sales"]


ADOPTED = {"create": False, "name": "wwi_orders", "id": 3001}


def _adopting(doc: dict) -> dict:
    """`doc` once compile recorded the adopted project wwi_orders, rooted in the system's directory."""
    doc["semantic_project"] = {
        "id": 3001,
        "name": "wwi_orders",
        "root": "Resources/sales/dbt",
        "created": False,
    }
    return doc


def _cloned(doc: dict, system_type: str | None = "ontology") -> dict:
    """`doc` as a system of `hops factory clone ontology finance-ontology` records it: the build's answers stay, the factory's name does not."""
    doc = copy.deepcopy(doc)
    doc["factory"] = {"name": "finance-ontology", "version": 1}
    doc["requirements"] = {"system_type": system_type} if system_type else {}
    return doc


@pytest.mark.parametrize(
    "doc",
    [
        _cloned(_adopting(_recorded("sales"))),
        _cloned(_adopting(_recorded("sales")), system_type=None),
        # Before compile recorded it, as the answers of another factory's form.
        {
            "factory": {"name": "wwi-marts"},
            "requirements": {"system_type": "custom", "semantic_project": ADOPTED},
        },
    ],
    ids=["clone", "recorded-project", "answered-project"],
)
def test_a_system_of_another_factory_keeps_the_adopted_root_in_its_directory(doc):
    from hopsworks.cli import teardown

    projects = [
        SimpleNamespace(
            name="wwi_orders", id=3001, root_path="/Projects/demo/Resources/sales/dbt"
        )
    ]
    tree = {
        "Resources/sales": ["/Resources/sales/dbt", "/Resources/sales/wwi_notes.md"]
    }
    gone = []
    datasets = SimpleNamespace(
        exists=lambda path: True, list=_paged(tree), remove=gone.append
    )
    deleter = teardown.Deleter(
        SimpleNamespace(
            get_dataset_api=lambda: datasets,
            get_semantic_layer_api=lambda: _layer(projects, []),
        )
    )
    [directory] = [
        a for a in teardown.plan(doc, "sales", {})[0] if a.name == "Resources/sales"
    ]

    assert (
        deleter.delete(directory)
        == "deleted all but Resources/sales/dbt (semantic project wwi_orders)"
    )
    assert gone == ["Resources/sales/wwi_notes.md"]


def test_a_clone_of_the_ontology_factory_tears_down_as_an_ontology_system():
    from hopsworks.cli import teardown

    assert teardown.inventory(_cloned(_recorded("sales")), "sales") == (
        teardown.inventory(_recorded("sales"), "sales")
    )


@pytest.mark.parametrize(
    ("root", "outcomes", "removed"),
    [
        # A dbt project rooted at Resources: the system's directory is its models directory.
        (
            "/Projects/demo/Resources",
            {
                "Resources/models": "kept directory Resources/models: it is inside "
                "Resources, the root of semantic project wwi_orders",
                "Resources/ontology/models": "kept directory Resources/ontology/models: "
                "it is inside Resources, the root of semantic project wwi_orders",
            },
            [],
        ),
        (
            "hdfs:///Projects/demo/Resources/ontology/",
            {
                "Resources/models": "deleted",
                "Resources/ontology/models": "kept directory Resources/ontology/models: "
                "it is inside Resources/ontology, the root of semantic project wwi_orders",
            },
            ["Resources/models"],
        ),
        # A root that only shares a prefix with a directory does not hold it.
        (
            "/Projects/demo/Resources/model",
            {"Resources/models": "deleted", "Resources/ontology/models": "deleted"},
            ["Resources/models", "Resources/ontology/models"],
        ),
    ],
)
def test_a_directory_inside_the_root_of_a_registered_semantic_project_is_kept(
    root, outcomes, removed
):
    from hopsworks.cli import teardown

    projects = [SimpleNamespace(name="wwi_orders", id=3001, root_path=root)]
    gone = []
    datasets = SimpleNamespace(exists=lambda path: True, remove=gone.append)
    deleter = teardown.Deleter(
        SimpleNamespace(
            get_dataset_api=lambda: datasets,
            get_semantic_layer_api=lambda: _layer(projects, []),
        )
    )
    assets, _ = teardown.plan(_recorded("models"), "models", {})

    assert {
        a.name: deleter.delete(a) for a in assets if a.kind == "directory"
    } == outcomes
    assert gone == removed


@pytest.mark.parametrize(
    ("root", "left", "outcome"),
    [
        # The adopted project below the code directory stays, with the directory leading to it.
        (
            "/Projects/demo/Resources/sales/dbt",
            {"dbt/dbt_project.yml", "dbt/models/wwi_orders.sql"},
            "deleted all but Resources/sales/dbt (semantic project wwi_orders)",
        ),
        # A code directory inside the root of a registered project stays whole.
        (
            "/Projects/demo/Resources",
            {
                "system.yaml",
                ".git/HEAD",
                "pipelines/ingest.py",
                "dbt/dbt_project.yml",
                "dbt/models/wwi_orders.sql",
            },
            "it is inside Resources, the root of semantic project wwi_orders",
        ),
        ("/Projects/demo/Resources/sales-eu/dbt", None, "deleted"),
    ],
)
@pytest.mark.parametrize("clone", [False, True], ids=["ontology", "clone"])
def test_the_code_directory_keeps_the_root_of_a_registered_semantic_project(
    tmp_path, monkeypatch, root, left, outcome, clone
):
    removed = []
    code = _code_directory(tmp_path, monkeypatch, root, removed.append, clone)

    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "sales", "--assets", "--yes"]
    )

    assert done.exit_code == 0, done.output
    assert outcome in done.output
    if left is None:
        assert not code.exists()
    else:
        assert _files(code) == left
    assert removed == [9]


def _mounted(mount: Path):
    """A dataset API over the files under `mount`, which the terminal's HopsFS mount shows too, listing a directory in pages as Hopsworks does."""

    def listing(path: str, offset: int = 0, limit: int = 1000) -> list[str]:
        names = sorted(child.name for child in (mount / path).iterdir())
        return [f"/{path}/{name}" for name in names][offset : offset + limit]

    def remove(path: str) -> None:
        target = mount / path
        if target.is_dir():
            shutil.rmtree(target)
        else:
            target.unlink()

    return SimpleNamespace(
        exists=lambda path: (mount / path).exists(), list=listing, remove=remove
    )


def _code_directory(
    tmp_path, monkeypatch, root, remove, clone=False, where="Resources/sales"
) -> Path:
    """The code directory of the ontology system sales at `where`, which adopted wwi_orders at `root`, set up for `hops factory system delete sales --assets`.

    The directory steps run, through a dataset API over the same files as the mount; every other asset is gone.
    """
    import yaml
    from hopsworks.cli import teardown

    code = tmp_path / where
    for name in (
        ".git/HEAD",
        "pipelines/ingest.py",
        "dbt/dbt_project.yml",
        "dbt/models/wwi_orders.sql",
    ):
        (code / name).parent.mkdir(parents=True, exist_ok=True)
        (code / name).write_text("select 1\n")
    doc = _recorded("sales")
    doc["semantic_project"] = {
        "id": 3001,
        "name": "wwi_orders",
        "root": root,
        "created": False,
    }
    doc["system"] = {"slug": "sales"}
    (code / "system.yaml").write_text(yaml.safe_dump(_cloned(doc) if clone else doc))
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path / "Users" / "meb10000"))
    entry = {"id": 9, "name": "sales", "pathToCode": f"/Projects/demo/{where}"}
    monkeypatch.setattr(ml_system_api, "_list", lambda factory=None: [entry])
    monkeypatch.setattr(ml_system_api, "_remove", remove)
    projects = [SimpleNamespace(name="wwi_orders", id=3001, root_path=root)]
    datasets = _mounted(tmp_path)
    project = SimpleNamespace(
        name="demo",
        get_semantic_layer_api=lambda: _layer(projects, []),
        get_dataset_api=lambda: datasets,
        **_nothing_listed(),
    )
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    monkeypatch.setattr(teardown, "require_data_owner", lambda project: None)
    delete = teardown.Deleter.delete
    monkeypatch.setattr(
        teardown.Deleter,
        "delete",
        lambda self, asset: (
            delete(self, asset) if asset.kind == "directory" else "gone"
        ),
    )
    return code


def _files(directory: Path) -> set[str]:
    return {
        p.relative_to(directory).as_posix() for p in directory.rglob("*") if p.is_file()
    }


def test_a_delete_that_kept_an_adopted_root_in_the_code_directory_can_be_run_again(
    tmp_path, monkeypatch
):
    removed = []
    failures = [RuntimeError("HTTP 503")]

    def remove(system_id):
        if failures:
            raise failures.pop()
        removed.append(system_id)

    code = _code_directory(
        tmp_path, monkeypatch, "/Projects/demo/Resources/sales/dbt", remove
    )
    args = ["factory", "system", "delete", "sales", "--assets", "--yes"]

    first = CliRunner().invoke(cli, args)
    assert first.exit_code != 0 and "still registered" in first.output
    assert _files(code) == {
        "system.yaml",
        "dbt/dbt_project.yml",
        "dbt/models/wwi_orders.sql",
    }

    again = CliRunner().invoke(cli, args)
    assert again.exit_code == 0, again.output
    assert removed == [9]
    assert _files(code) == {"dbt/dbt_project.yml", "dbt/models/wwi_orders.sql"}


def test_a_rerun_after_a_failed_repository_step_deletes_the_repository(
    tmp_path, monkeypatch
):
    import yaml
    from hopsworks.cli import teardown

    removed, repos = [], []
    failures = [RuntimeError("GitHub answered HTTP 502 deleting wwi/hops-sales")]
    # No root below the code directory, which is also the directory Resources/sales.
    code = _code_directory(
        tmp_path, monkeypatch, "/Projects/demo/Resources/sales-eu/dbt", removed.append
    )
    doc = yaml.safe_load((code / "system.yaml").read_text())
    doc["system"] = {
        "repo": {"url": "https://github.com/wwi/hops-sales", "branch": "hops/sales"}
    }
    (code / "system.yaml").write_text(yaml.safe_dump(doc))
    files = _files(code)

    def delete_repo(doc, slug, project, directory, peers=()):
        repos.append(slug)
        if failures:
            raise failures.pop()
        return "deleted"

    monkeypatch.setattr(teardown, "delete_repo", delete_repo)
    args = ["factory", "system", "delete", "sales", "--repo", "--yes"]

    first = CliRunner().invoke(cli, args)
    assert first.exit_code != 0 and "still registered" in first.output
    # The code directory goes only at its own step, after the repository.
    assert _files(code) == files

    again = CliRunner().invoke(cli, args)
    assert again.exit_code == 0, again.output
    assert repos == ["sales", "sales"] and removed == [9]
    assert not code.exists()


def test_a_directory_that_holds_the_code_directory_is_kept_whole(tmp_path, monkeypatch):
    removed = []
    _code_directory(
        tmp_path,
        monkeypatch,
        "/Projects/demo/Resources/sales/app/dbt",
        removed.append,
        where="Resources/sales/app",
    )
    (tmp_path / "Resources" / "sales" / "orders.csv").write_text("id\n")

    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "sales", "--assets", "--yes"]
    )

    assert done.exit_code == 0, done.output
    assert (
        "kept directory Resources/sales: it contains the system's code directory"
        in done.output
    )
    assert _files(tmp_path / "Resources" / "sales") == {
        "orders.csv",
        "app/dbt/dbt_project.yml",
        "app/dbt/models/wwi_orders.sql",
    }
    assert removed == [9]


def test_a_system_yaml_left_after_the_registry_entry_is_deleted_by_hand(
    tmp_path, monkeypatch
):
    from hopsworks.cli import teardown

    removed = []
    _code_directory(
        tmp_path, monkeypatch, "/Projects/demo/Resources/sales/dbt", removed.append
    )

    def refuse(*args):
        raise PermissionError("read-only file system")

    monkeypatch.setattr(teardown, "delete_spec", refuse)

    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "sales", "--assets", "--yes"]
    )

    assert done.exit_code != 0 and "no longer registered" in done.output
    assert removed == [9]


def test_every_page_of_a_directory_is_read_before_the_siblings_of_a_kept_root_go(
    tmp_path,
):
    from hopsworks.cli import teardown

    copied = tmp_path / "Resources" / "ontology" / "sales"
    (copied / "dbt").mkdir(parents=True)
    (copied / "dbt" / "dbt_project.yml").write_text("name: wwi_orders\n")
    # Beside the root, one more sibling than a page of the dataset API holds.
    for i in range(1001):
        (copied / f"graph_{i:04}.json").write_text("{}\n")
    projects = [
        SimpleNamespace(
            name="wwi_orders",
            id=3001,
            root_path="/Projects/demo/Resources/ontology/sales/dbt",
        )
    ]
    datasets = _mounted(tmp_path)
    deleter = teardown.Deleter(
        SimpleNamespace(
            get_dataset_api=lambda: datasets,
            get_semantic_layer_api=lambda: _layer(projects, []),
        )
    )
    [directory] = [
        a
        for a in teardown.plan(_recorded("sales"), "sales", {})[0]
        if a.name == "Resources/ontology/sales"
    ]

    assert deleter.delete(directory) == (
        "deleted all but Resources/ontology/sales/dbt (semantic project wwi_orders)"
    )
    assert _files(copied) == {"dbt/dbt_project.yml"}


def test_a_system_that_is_not_an_ontology_system_deletes_its_directory_whole():
    from hopsworks.cli import teardown

    gone = []
    datasets = SimpleNamespace(exists=lambda path: True, remove=gone.append)
    # No semantic layer: a system of another factory never records or adopts a semantic project.
    deleter = teardown.Deleter(SimpleNamespace(get_dataset_api=lambda: datasets))
    [directory] = [
        a
        for a in teardown.plan({"factory": {"name": "fraud"}}, "fraud", {})[0]
        if a.kind == "directory"
    ]

    assert deleter.delete(directory) == "deleted"
    assert gone == ["Resources/fraud"]


@pytest.mark.parametrize(
    "reader",
    [
        {
            "layer": {"kind": "gold"},
            "sources": [
                {"name": "sales_orders", "version": 1},
                {"name": "time_spine_day", "version": 1},
            ],
        },
        {"features": {"reads": ["sales_orders", "time_spine_day"]}},
        {"training": {"parents": ["sales_orders", "time_spine_day"]}},
        {
            "inputs": [
                {"kind": "feature_group", "name": "sales_orders"},
                {"kind": "feature_group", "name": "time_spine_day"},
            ]
        },
    ],
)
def test_a_mount_or_time_spine_another_system_reads_is_kept(reader):
    from hopsworks.cli import teardown

    assets, kept = teardown.plan(_recorded("sales"), "sales", {"forecast": reader})

    names = {(a.kind, a.name) for a in assets}
    assert ("mount", "sales_orders") not in names
    assert ("time spine", "time_spine_day") not in names
    assert "kept mount sales_orders v1: forecast names it too" in kept
    assert "kept time spine time_spine_day v1: forecast names it too" in kept


def test_a_system_whose_system_yaml_cannot_be_read_keeps_the_recorded_assets_it_may_use():
    from hopsworks.cli import teardown

    others = {"reporting": None}

    assets, kept = teardown.plan(_recorded("sales"), "sales", others)

    names = {(a.kind, a.name) for a in assets}
    held = {
        (a.kind, a.name)
        for a in teardown.held_back(_recorded("sales"), "sales", others)
    }
    for key in [
        ("mount", "sales_orders"),
        ("time spine", "time_spine_day"),
        ("catalog", "demo__sales_mysql"),
        ("shared environment", "ontology-feb80439"),
    ]:
        assert key not in names
        assert key in held
        assert any(
            line.startswith(f"kept {key[0]} {key[1]}")
            and "cannot read the system.yaml of reporting" in line
            for line in kept
        ), kept


@pytest.mark.parametrize("own_secret", [True, False])
def test_a_created_catalog_goes_with_its_secret_when_it_is_the_callers(
    monkeypatch, own_secret
):
    from hopsworks.cli import teardown
    from hopsworks_common.core import secret_api

    removed = []
    secret = SimpleNamespace(delete=lambda: removed.append("secret"))
    monkeypatch.setattr(
        secret_api.SecretsApi,
        "get_secret",
        lambda self, name: (
            secret
            if own_secret and name == "trino_catalog_67_12_connection_password"
            else None
        ),
    )
    trino = _catalogs(removed, lookups_until_gone=0)
    outcome = _catalog_deleter(trino).delete(
        teardown.Asset("catalog", "demo__sales_mysql", record="sales_mysql")
    )

    assert removed[0] == "demo__sales_mysql"
    if own_secret:
        assert removed == ["demo__sales_mysql", "secret"]
        assert outcome == (
            "deleted, with its secret trino_catalog_67_12_connection_password"
        )
    else:
        assert "is meb10000's to delete" in outcome


def _catalogs(removed, lookups_until_gone):
    """A Trino catalog API whose deleted catalog is still found `lookups_until_gone` times, as Hopsworks removes it asynchronously."""
    state = {"deleted": False, "lookups": 0}

    def get_catalog(name):
        if state["deleted"]:
            if state["lookups"] >= lookups_until_gone:
                raise Exception(f"catalog {name} not found")
            state["lookups"] += 1
        return {"name": name, "creator": "meb10000"}

    def delete_catalog(name):
        removed.append(name)
        state["deleted"] = True

    def removed_yet():
        return state["deleted"] and state["lookups"] >= lookups_until_gone

    return SimpleNamespace(
        get_catalog=get_catalog, delete_catalog=delete_catalog, removed_yet=removed_yet
    )


def _secret(removed, trino):
    """A catalog's secret, which Hopsworks refuses to delete while the catalog references it."""

    def delete():
        if not trino.removed_yet():
            raise Exception(
                "Cannot delete secret. Secret is in use by a Trino catalog."
            )
        removed.append("secret")

    return SimpleNamespace(delete=delete)


def _catalog_deleter(trino):
    from hopsworks.cli import teardown

    fs = SimpleNamespace(
        id=67,
        get_data_source=lambda name: SimpleNamespace(
            storage_connector=SimpleNamespace(id=12)
        ),
    )
    return teardown.Deleter(
        SimpleNamespace(
            get_trino_catalog_api=lambda: trino, get_feature_store=lambda: fs
        )
    )


def test_a_catalogs_secret_waits_until_the_catalog_is_removed(monkeypatch):
    from hopsworks.cli import teardown
    from hopsworks_common.core import secret_api

    removed = []
    monkeypatch.setattr(teardown.time, "sleep", lambda seconds: None)
    trino = _catalogs(removed, lookups_until_gone=3)
    monkeypatch.setattr(
        secret_api.SecretsApi, "get_secret", lambda self, name: _secret(removed, trino)
    )
    outcome = _catalog_deleter(trino).delete(
        teardown.Asset("catalog", "demo__sales_mysql", record="sales_mysql")
    )

    assert removed == ["demo__sales_mysql", "secret"]
    assert outcome.startswith("deleted, with its secret")


def test_a_catalog_still_being_removed_keeps_its_secret_for_the_next_run(monkeypatch):
    from hopsworks.cli import teardown
    from hopsworks_common.core import secret_api

    removed = []
    monkeypatch.setattr(teardown, "CATALOG_REMOVAL_SECONDS", 0)
    trino = _catalogs(removed, lookups_until_gone=1000)
    monkeypatch.setattr(
        secret_api.SecretsApi, "get_secret", lambda self, name: _secret(removed, trino)
    )
    with pytest.raises(RuntimeError, match="run the same delete again"):
        _catalog_deleter(trino).delete(
            teardown.Asset("catalog", "demo__sales_mysql", record="sales_mysql")
        )

    assert removed == ["demo__sales_mysql"]

    trino = _catalogs(removed, lookups_until_gone=0)
    trino.delete_catalog("demo__sales_mysql")
    removed.clear()
    monkeypatch.setattr(
        secret_api.SecretsApi, "get_secret", lambda self, name: _secret(removed, trino)
    )
    outcome = _catalog_deleter(trino).delete(
        teardown.Asset("catalog", "demo__sales_mysql", record="sales_mysql")
    )

    assert removed == ["secret"]
    assert outcome == "gone, with its secret trino_catalog_67_12_connection_password"


def test_a_catalog_removed_only_at_trinos_restart_is_not_waited_for(monkeypatch):
    from hopsworks.cli import teardown
    from hopsworks_common.core import secret_api

    removed, slept = [], []
    monkeypatch.setattr(teardown.time, "sleep", slept.append)
    trino = _catalogs(removed, lookups_until_gone=1000)
    trino.get_capabilities = lambda: {
        "dynamicCatalogs": False,
        "nextScheduledRestart": "2026-12-13T02:00:00.000Z",
    }
    monkeypatch.setattr(
        secret_api.SecretsApi, "get_secret", lambda self, name: _secret(removed, trino)
    )
    with pytest.raises(RuntimeError) as stopped:
        _catalog_deleter(trino).delete(
            teardown.Asset("catalog", "demo__sales_mysql", record="sales_mysql")
        )

    assert "only when it restarts, next at 2026-12-13T02:00:00.000Z" in str(
        stopped.value
    )
    assert "run the same delete again" in str(stopped.value)
    assert removed == ["demo__sales_mysql"] and slept == []


def test_the_shared_environment_stays_while_anything_runs_in_it():
    from hopsworks.cli import teardown

    deleted = []
    jobs = [
        SimpleNamespace(
            name="hr-ingest", config={"environmentName": "ontology-feb80439"}
        )
    ]
    env = SimpleNamespace(delete=lambda: deleted.append("env"))
    project = SimpleNamespace(
        get_job_api=lambda: SimpleNamespace(get_jobs=lambda: list(jobs)),
        get_app_api=lambda: SimpleNamespace(get_apps=list),
        get_model_serving=lambda: SimpleNamespace(get_deployments=list),
        get_environment_api=lambda: SimpleNamespace(get_environment=lambda name: env),
    )
    deleter = teardown.Deleter(project)
    asset = teardown.Asset("shared environment", "ontology-feb80439")

    assert deleter.delete(asset) == (
        "kept shared environment ontology-feb80439: job hr-ingest runs in it"
    )
    jobs.clear()
    assert deleter.delete(asset) == "deleted"
    assert deleted == ["env"]


def test_the_definitions_members_wrote_under_the_root_are_listed(monkeypatch):
    from hopsworks.cli import teardown
    from hopsworks_common import client

    files = {
        "files": [
            {"path": "dbt_project.yml"},
            {"path": "models/time_spine.yml"},
            {"path": "models/generated.yml"},
            {"path": "models/drafted/delivered_order_share.yml"},
            {"path": "models/returns.yml"},
            {"path": "models/finance/margin.yml"},
        ]
    }
    asked = []

    def send(method, path):
        asked.append(path)
        return files

    monkeypatch.setattr(
        client,
        "_get_instance",
        lambda: SimpleNamespace(_project_id=119, _send_request=send),
    )
    projects = [
        SimpleNamespace(
            name="sales", id=4107, root_path="Resources/ontology/sales/semantic"
        )
    ]
    project = SimpleNamespace(get_semantic_layer_api=lambda: _layer(projects, []))
    [asset] = [
        a
        for a in teardown.inventory(_recorded("sales"), "sales")
        if a.kind == "semantic project"
    ]

    assert teardown.authored_definitions(project, asset) == [
        "models/finance/margin.yml",
        "models/returns.yml",
    ]
    assert asked == [["project", 119, "semantic", "projects", 4107, "files"]]
    assert (
        teardown.authored_definitions(
            project, teardown.Asset("semantic project", "sales_*", owned_by="sales")
        )
        == []
    )


def test_an_ontology_systems_chat_agent_goes_with_its_chat_apps_folder():
    from hopsworks.cli import teardown

    doc = _ontology("sales-ontology")
    doc["serving"]["deployments"].insert(
        0,
        {
            "deployment": "salesontologyagent",
            "role": "agent",
            "chat_app": "salesontologyagent_chat",
        },
    )

    assets, kept = teardown.plan(
        doc, "sales-ontology", {"hr-ontology": _ontology("hr-ontology")}
    )

    planned = [str(a) for a in assets]
    # Its name carries the slug, so it needs no description to prove whose it is.
    assert "deployment salesontologyagent" in planned
    assert "directory Resources/chat-apps/salesontologyagent_chat" in planned
    assert not any("salesontologyagent" in line for line in kept)


def test_deployments_another_ontology_system_names_are_kept():
    from hopsworks.cli import teardown

    assets, kept = teardown.plan(
        _ontology("sales-ontology"),
        "sales-ontology",
        {"hr-ontology": _ontology("hr-ontology")},
    )
    names = {(a.kind, a.name) for a in assets}
    for asset in [
        teardown.Asset("deployment", "nemotronllm"),
        teardown.Asset("deployment", "nemotronembed"),
        teardown.Asset("model", "NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8", 1),
        teardown.Asset("model", "Nemotron_3_5_Embed_1B_BF16", 1),
    ]:
        assert (asset.kind, asset.name) not in names
        assert f"kept {asset}: hr-ontology names it too" in kept
    assert ("app", "sales-ontology") in names
    assert ("feature group", "sales_ontology_*_entity_alias") in names


def test_the_last_ontology_system_deletes_only_the_deployments_it_created():
    from hopsworks.cli import teardown

    assets, kept = teardown.plan(_ontology("sales-ontology"), "sales-ontology", {})
    assert kept == []
    deployments = [a for a in assets if a.kind == "deployment"]
    # Their names do not carry the slug, so only a description naming it proves whose they are.
    assert {a.owned_by for a in deployments} == {"sales-ontology"}

    deleted = []
    described = {
        "nemotronllm": "Nemotron LLM for ontology systems, created by sales-ontology",
        "nemotronembed": "Nemotron embeddings for ontology systems, created by hr-ontology",
    }
    serving = SimpleNamespace(
        get_deployment=lambda name: SimpleNamespace(
            description=described[name], delete=lambda force: deleted.append(name)
        )
    )
    deleter = teardown.Deleter(SimpleNamespace(get_model_serving=lambda: serving))
    outcomes = [deleter.delete(a) for a in deployments]
    assert deleted == ["nemotronllm"]
    assert outcomes[1] == (
        "kept deployment nemotronembed (if sales-ontology made it): not created by sales-ontology"
    )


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
    origin = str(tmp_path / "retail.git")
    run_git(tmp_path, "init", "--bare", "-q", origin)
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

    project = SimpleNamespace(name="demo", **_nothing_listed())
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
    project.get_environment_api.return_value.get_environments.return_value = []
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
        session,
        "get_project",
        lambda ctx: SimpleNamespace(name="demo", **_nothing_listed()),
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
        elif args[:3] == ("ls-remote", "--symref", "origin"):
            # Both Factory systems in this fixture are still unpublished.
            value = ""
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
        session,
        "get_project",
        lambda ctx: SimpleNamespace(name="demo", **_nothing_listed()),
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


@pytest.mark.parametrize("layer", [False, True], ids=["ml", "analytics"])
def test_delete_preserves_a_file_under_the_code_directory_read_by_a_peer(
    tmp_path, monkeypatch, logged_in, layer
):
    from hopsworks.cli import teardown

    directory = tmp_path / "Resources" / "orders"
    shared = directory / "results" / "daily.csv"
    shared.parent.mkdir(parents=True)
    shared.write_text("orders\n")
    manifest = (
        "layer: {kind: silver, slug: orders}" if layer else "system: {slug: orders}"
    )
    (directory / "system.yaml").write_text(manifest)
    reader = tmp_path / "Users" / "reader"
    reader.mkdir(parents=True)
    (reader / "system.yaml").write_text(
        "features: {pipelines: [{reads: [{path: Resources/orders/results}]}]}"
    )
    entries = [
        {"id": 1, "name": "orders", "pathToCode": "/Projects/demo/Resources/orders"},
        {"id": 2, "name": "reader", "pathToCode": "/Projects/demo/Users/reader"},
    ]
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path / "Users" / "owner"))
    monkeypatch.setattr(ml_system_api, "_list", lambda: entries)
    removed = mock.Mock()
    monkeypatch.setattr(ml_system_api, "_remove", removed)
    monkeypatch.setattr(teardown.Deleter, "delete", removed)
    monkeypatch.setattr(
        session,
        "get_project",
        lambda ctx: SimpleNamespace(name="demo", **_nothing_listed()),
    )
    result = CliRunner().invoke(
        cli, ["factory", "system", "delete", "orders", "--assets", "--yes"]
    )
    assert result.exit_code == 1, result.output
    assert "reader" in result.output and "Resources/orders" in result.output
    assert shared.read_text() == "orders\n"
    removed.assert_not_called()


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

        def refuse(path):
            # The record is gone by the last step, which removes the directory itself.
            assert not spec.exists()
            raise PermissionError("directory busy")

        patch.setattr(type(system_dir), "rmdir", refuse)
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
    assert teardown.same_repository(
        teardown.git_repository(alias), teardown.git_repository(https)
    )
    assert not teardown.same_repository(
        teardown.git_repository("ssh://git@work-account:2222/Team/Shared"),
        teardown.git_repository(https),
    )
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
    monkeypatch.setattr(mlsystem, "_git_location", lambda path: requested)
    mlsystem._check_path(
        Path("layers/churn"), entries[-1], SimpleNamespace(name="demo")
    )
    with pytest.raises(click.ClickException, match="not the directory"):
        mlsystem._check_path(Path("layers/churn"), other, SimpleNamespace(name="demo"))


@pytest.mark.parametrize(
    ("host", "expectation"),
    [
        ("github.com", contextlib.nullcontext()),
        ("git.example", pytest.raises(click.ClickException, match="not the directory")),
    ],
    ids=["github-ignores-case", "another-host-may-not"],
)
def test_a_checkout_of_a_remote_differing_in_case_is_the_system_only_on_github(
    monkeypatch, host, expectation
):
    registered = f"https://{host}/Team/Costs.git#hopsworks-path=/costs"
    checkout = f"https://{host}/team/costs.git#hopsworks-path=/costs"
    monkeypatch.setattr(mlsystem, "_git_location", lambda path: checkout)
    entry = {"id": 7, "name": "Costs", "pathToCode": registered}

    with expectation:
        mlsystem._check_path(Path("costs"), entry, SimpleNamespace(name="demo"))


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
        check("feature group", "sales", version=version)


def test_a_peer_leaves_other_versions_to_their_owner():
    from hopsworks.cli import teardown
    from hopsworks.cli.commands import mlsystem

    check = mlsystem._owned_check(SALES_MART, "mart", {"reader": READER})
    check("feature group", "sales", version=2)
    writes = {"writes": {"feature_group": "sales", "version": 2}}
    assets, _ = teardown.plan(writes, "sales", {"reader": READER})
    groups = [a for a in assets if a.name == "sales" and a.kind == "feature group"]
    assert [group.version for group in groups] == [2]


SHOP = "https://github.com/acme/hops-shop.git"
READS_SALES_TOTAL = (
    "system: {slug: reader}\n"
    "requirements:\n"
    "  data_sources:\n"
    "    - {kind: feature_group, feature_group: sales_total, version: 1}\n"
)


def _commit(repo: Path, message: str) -> None:
    run_git(repo, "add", "-A")
    run_git(
        repo, "-c", "user.name=t", "-c", "user.email=t@example.com",
        "commit", "-qm", message,
    )  # fmt: skip


def _shop(tmp_path: Path, origin: str = SHOP) -> Path:
    """A repository of the systems sales and reader, where reader reads sales_total on its own branch, and sales is checked out."""
    if origin == SHOP:
        bare = tmp_path / "remote.git"
        run_git(tmp_path, "init", "-q", "--bare", str(bare))
        origin = str(bare)
    repo = tmp_path / "shop"
    (repo / "sales").mkdir(parents=True)
    (repo / "reader").mkdir()
    run_git(repo, "init", "-q", "-b", "main")
    run_git(repo, "remote", "add", "origin", origin)
    (repo / "sales" / "system.yaml").write_text(
        "system: {slug: sales}\nfeatures:\n  writes: {feature_group: sales_total, version: 1}\n"
    )
    (repo / "reader" / "system.yaml").write_text("system: {slug: reader}\n")
    _commit(repo, "init")
    run_git(repo, "switch", "-qc", "hops/reader")
    (repo / "reader" / "system.yaml").write_text(READS_SALES_TOTAL)
    _commit(repo, "reader reads sales_total")
    run_git(repo, "switch", "-q", "main")
    run_git(repo, "switch", "-qc", "hops/sales")
    return repo


def _shop_entries(origin: str = SHOP) -> list[dict]:
    return [
        {"id": 1, "name": "sales", "pathToCode": f"{SHOP}#hopsworks-path=/sales"},
        {"id": 2, "name": "reader", "pathToCode": f"{origin}#hopsworks-path=/reader"},
    ]


def _plan_of_sales(
    repo: Path, entries: list[dict], monkeypatch, project: str | None = None
):
    import yaml
    from hopsworks.cli import teardown

    monkeypatch.setattr(ml_system_api, "_list", lambda factory=None: entries)
    peers = mlsystem._other_systems(
        entries[0], repo / "sales", removing_code=True, project=project
    )
    others = mlsystem._docs_of(peers)
    doc = yaml.safe_load((repo / "sales" / "system.yaml").read_text())
    return others, teardown.plan(doc, "sales", others)


@pytest.mark.parametrize("merged", [False, True], ids=["own-branch", "merged"])
def test_a_peer_in_the_same_checkout_is_read_from_its_own_commits(
    tmp_path, monkeypatch, merged
):
    """The work tree holds the copy of the branch it is on, from before the peer read sales_total."""
    repo = _shop(tmp_path)
    if merged:
        run_git(repo, "switch", "-q", "main")
        run_git(repo, "merge", "-q", "--ff-only", "hops/reader")
        run_git(repo, "branch", "-q", "-D", "hops/reader")
        run_git(repo, "switch", "-q", "hops/sales")
    others, (assets, kept) = _plan_of_sales(repo, _shop_entries(), monkeypatch)
    assert others["reader"]["requirements"]["data_sources"]
    assert "feature group sales_total v1" not in [str(a) for a in assets]
    assert "kept feature group sales_total v1: reader names it too" in kept


def test_cleanup_verifies_pushed_peer_claims_before_relying_on_local_refs(
    tmp_path, monkeypatch
):
    remote = tmp_path / "central.git"
    run_git(tmp_path, "init", "--bare", "-q", "-b", "main", str(remote))
    author = _shop(tmp_path, str(remote))
    run_git(author, "push", "-q", "origin", "main")
    checkout = tmp_path / "cleanup"
    run_git(tmp_path, "clone", "-q", str(remote), str(checkout))
    entries = [
        {"id": i, "name": name, "pathToCode": f"{remote}#hopsworks-path=/{name}"}
        for i, name in enumerate(("sales", "reader"), 1)
    ]
    from hopsworks.cli import system_doc

    monkeypatch.setattr(ml_system_api, "_list", lambda: entries)
    directory = checkout / "sales"
    doc, _ = system_doc.read(directory)
    peers = mlsystem._other_systems(entries[0], directory, removing_code=True)
    run_git(author, "push", "-q", "origin", "hops/reader")
    delete = mock.Mock()
    with pytest.raises(click.ClickException, match="fetch"):
        mlsystem._run_as_planned(
            entries[0], directory, doc, peers, [("sales_total", delete)], mock.Mock()
        )
    delete.assert_not_called()
    with pytest.raises(click.ClickException, match="fetch"):
        _plan_of_sales(checkout, entries, monkeypatch)
    run_git(checkout, "fetch", "-q", "origin")
    _, (planned, kept) = _plan_of_sales(checkout, entries, monkeypatch)
    assert "kept feature group sales_total v1: reader names it too" in kept
    assert not any(asset.name == "sales_total" for asset in planned)
    run_git(checkout, "remote", "set-url", "origin", str(tmp_path / "unavailable"))
    with pytest.raises(click.ClickException, match="origin"):
        _plan_of_sales(checkout, entries, monkeypatch)


def test_a_peer_that_may_be_another_repository_is_not_read_from_this_checkout(
    tmp_path, monkeypatch
):
    """A self-hosted Git server may tell owner names apart by their case."""
    origin = "https://git.corp/acme/shop.git"
    repo = _shop(tmp_path, origin)
    entries = _shop_entries("https://git.corp/ACME/shop.git")
    entries[0]["pathToCode"] = f"{origin}#hopsworks-path=/sales"
    others, (_, kept) = _plan_of_sales(repo, entries, monkeypatch)
    assert others["reader"] is None
    assert (
        "kept feature group sales_total v1: cannot read the system.yaml of reader, which may use it"
        in kept
    )


def _reader_of(project: str, reads: bool) -> str:
    """The system.yaml of a reader built in `project`, which reads sales_total if `reads`."""
    doc = f"system: {{slug: reader, target: {{project: {project}}}}}\n"
    return doc + READS_SALES_TOTAL.split("\n", 1)[1] if reads else doc


def test_peer_directories_at_the_same_commit_keep_their_own_asset_claims(
    tmp_path, monkeypatch
):
    repo = _shop(tmp_path)
    run_git(repo, "switch", "-q", "main")
    (repo / "reader" / "system.yaml").write_text(_reader_of("p1", reads=True))
    (repo / "observer").mkdir()
    (repo / "observer" / "system.yaml").write_text(
        "system: {slug: observer, target: {project: p1}}\n"
    )
    _commit(repo, "build reader and observer in p1")
    for peer in ("reader", "observer"):
        run_git(repo, "branch", f"hops/{peer}-p1", "main")
    run_git(repo, "switch", "-q", "hops/sales")
    entries = [
        *_shop_entries(),
        {"id": 3, "name": "observer", "pathToCode": f"{SHOP}#hopsworks-path=/observer"},
    ]
    for peer in ("reader", "observer"):
        run_git(repo, "update-ref", f"refs/remotes/origin/hops/{peer}-p1", "main")
    read_manifests = []
    real_run = subprocess.run

    def record_git_reads(args, **kwargs):
        if args[:4] == ["git", "-C", str(repo), "show"]:
            read_manifests.append(args[4])
        return real_run(args, **kwargs)

    monkeypatch.setattr(subprocess, "run", record_git_reads)
    peers, (assets, kept) = _plan_of_sales(repo, entries, monkeypatch, "p1")
    assert read_manifests
    assert len(read_manifests) == len(set(read_manifests))
    assert set(peers) == {"reader", "observer"}
    assert peers["observer"] == {
        "system": {"slug": "observer", "target": {"project": "p1"}}
    }
    assert "feature group sales_total v1" not in [str(asset) for asset in assets]
    assert "kept feature group sales_total v1: reader names it too" in kept


@pytest.mark.parametrize("built", [True, False], ids=["built-here", "built-elsewhere"])
def test_a_peer_built_in_another_project_on_the_same_branch_is_passed_over(
    tmp_path, monkeypatch, built
):
    """A build in another project took `hops/reader`, so this project's reader is on `hops/reader-p1`, or nowhere in the checkout."""
    repo = _shop(tmp_path)
    run_git(repo, "branch", "-q", "-D", "hops/reader")
    if built:
        run_git(repo, "switch", "-qc", "hops/reader-p1", "main")
        (repo / "reader" / "system.yaml").write_text(_reader_of("p1", reads=True))
        _commit(repo, "p1's reader reads sales_total")
    run_git(repo, "switch", "-qc", "hops/reader", "main")
    (repo / "reader" / "system.yaml").write_text(_reader_of("p0", reads=False))
    _commit(repo, "p0's reader")
    run_git(repo, "switch", "-q", "main")
    run_git(repo, "merge", "-q", "--ff-only", "hops/reader")
    run_git(repo, "switch", "-q", "hops/sales")
    others, (assets, kept) = _plan_of_sales(repo, _shop_entries(), monkeypatch, "p1")
    assert "feature group sales_total v1" not in [str(a) for a in assets]
    if built:
        assert others["reader"]["system"]["target"]["project"] == "p1"
        assert "kept feature group sales_total v1: reader names it too" in kept
    else:
        assert others["reader"] is None
        assert (
            "kept feature group sales_total v1: cannot read the system.yaml of reader, which may use it"
            in kept
        )


def test_a_copy_built_in_the_project_is_read_before_a_newer_one_that_records_none(
    tmp_path, monkeypatch
):
    """A system.yaml on `hops/reader` that records no project may be another project's, so the copy on `hops/reader-p1` that records this one is read."""
    repo = _shop(tmp_path)
    run_git(repo, "branch", "-q", "-D", "hops/reader")
    run_git(repo, "switch", "-qc", "hops/reader-p1", "main")
    (repo / "reader" / "system.yaml").write_text(_reader_of("p1", reads=True))
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-12-01T10:00:00Z")
    _commit(repo, "p1's reader reads sales_total")
    run_git(repo, "switch", "-qc", "hops/reader", "main")
    (repo / "reader" / "system.yaml").write_text(
        "system: {slug: reader, repo: {branch: hops/reader}}\n"
    )
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-12-02T10:00:00Z")
    _commit(repo, "a reader that records no project")
    run_git(repo, "switch", "-q", "hops/sales")
    others, (_, kept) = _plan_of_sales(repo, _shop_entries(), monkeypatch, "p1")
    assert others["reader"]["system"]["target"]["project"] == "p1"
    assert "kept feature group sales_total v1: reader names it too" in kept


@pytest.mark.parametrize("merged", [False, True], ids=["instruction-branch", "merged"])
def test_a_kept_branch_is_passed_over_for_a_newer_copy_of_the_same_build(
    tmp_path, monkeypatch, merged
):
    """GitHub keeps a merged branch, so `hops/reader-p1` may hold a copy that a later instruction changed, and a copy is as new as the commit that wrote it."""
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-11-01T10:00:00Z")
    repo = _shop(tmp_path)
    run_git(repo, "branch", "-q", "-D", "hops/reader")
    run_git(repo, "switch", "-qc", "hops/reader-p1", "main")
    (repo / "reader" / "system.yaml").write_text(_reader_of("p1", reads=False))
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-12-01T10:00:00Z")
    _commit(repo, "p1's reader")
    run_git(repo, "switch", "-q", "main")
    run_git(repo, "merge", "-q", "--ff-only", "hops/reader-p1")
    if not merged:
        run_git(repo, "switch", "-qc", "hops/reader/20261202-read-sales", "main")
    (repo / "reader" / "system.yaml").write_text(_reader_of("p1", reads=True))
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-12-02T10:00:00Z")
    _commit(repo, "p1's reader reads sales_total")
    # The default branch moves on, so its tip is newer than any copy.
    run_git(repo, "switch", "-q", "main")
    (repo / "README.md").write_text("shop\n")
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-12-03T10:00:00Z")
    _commit(repo, "readme")
    run_git(repo, "switch", "-q", "hops/sales")
    _, (assets, kept) = _plan_of_sales(repo, _shop_entries(), monkeypatch, "p1")
    assert "feature group sales_total v1" not in [str(a) for a in assets]
    assert "kept feature group sales_total v1: reader names it too" in kept


def test_a_newer_copy_that_cannot_be_parsed_is_not_passed_over(tmp_path, monkeypatch):
    """It may be the build's newest copy, so the delete stops rather than read an older one."""
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-11-01T10:00:00Z")
    repo = _shop(tmp_path)
    run_git(repo, "branch", "-q", "-D", "hops/reader")
    run_git(repo, "switch", "-qc", "hops/reader-p1", "main")
    (repo / "reader" / "system.yaml").write_text(_reader_of("p1", reads=True))
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-12-01T10:00:00Z")
    _commit(repo, "p1's reader reads sales_total")
    run_git(repo, "switch", "-qc", "hops/reader/20261202-edit", "hops/reader-p1")
    (repo / "reader" / "system.yaml").write_text("system: [unclosed\n")
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-12-02T10:00:00Z")
    _commit(repo, "a broken edit")
    run_git(repo, "switch", "-q", "hops/sales")
    with pytest.raises(
        click.ClickException, match="Cannot verify the assets of reader"
    ):
        _plan_of_sales(repo, _shop_entries(), monkeypatch, "p1")


@pytest.mark.parametrize(
    ("location", "slugs"),
    [
        ("https://github.com/acme/hops-sales-eu-p1.git", ("sales-eu-p1", "sales-eu")),
        ("https://github.com/acme/shop.git#hopsworks-path=/sales-p1", ("sales-p1",)),
        ("/Projects/p1/Users/meb10000/sales-p1", ("sales-p1",)),
    ],
    ids=["repository", "directory-in-a-repository", "hopsfs-directory"],
)
def test_an_unread_peer_protects_every_slug_its_registration_can_name(location, slugs):
    assert mlsystem._registered_slugs({"pathToCode": location}, "p1") == slugs


# A silver layer whose semantic project a gold mart reuses.
SEMANTIC_SILVER = {
    "layer": {"kind": "silver"},
    "outputs": {"semantic_project": {"name": "sales_sem", "id": 9, "created": True}},
}
SEMANTIC_GOLD = {
    "layer": {"kind": "gold"},
    "marts": [{"name": "m", "semantic_project": {"name": "sales_sem", "id": 9}}],
}


@pytest.mark.parametrize(
    ("peer", "reason"),
    [
        (SEMANTIC_GOLD, "named by the system gold"),
        (None, "cannot read the system.yaml of gold"),
    ],
    ids=["readable", "unreadable"],
)
def test_a_peer_protects_a_semantic_project_it_may_reuse(peer, reason):
    from hopsworks.cli import teardown
    from hopsworks.cli.commands import mlsystem

    check = mlsystem._owned_check(SEMANTIC_SILVER, "silver", {"gold": peer})
    with pytest.raises(click.ClickException, match=reason):
        check("semantic project", "sales_sem")
    assets, _ = teardown.plan(SEMANTIC_SILVER, "silver", {"gold": peer})
    assert "semantic project" not in {asset.kind for asset in assets}


@pytest.mark.parametrize(
    "contents", ["layer: [", "[]", "system: {slug: ''}", "system: [broken]"]
)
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
