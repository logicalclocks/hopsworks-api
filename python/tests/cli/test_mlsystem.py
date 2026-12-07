"""`hops factory system`: the project's ML systems registry."""

from __future__ import annotations

import copy
import json
import shutil
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import click
import pytest
from click.testing import CliRunner
from hopsworks.cli import session
from hopsworks.cli.main import cli
from hopsworks_common.core import ml_system_api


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
    # An empty system.yaml is one whose code this terminal cannot read.
    others = {"sales-eu": _ontology("sales-eu") if readable else {}}

    outcomes = _delete_patterns("sales", others, deleted)

    assert deleted == [
        ("sales_customer_1a2b3c4d_entity_vectors", 1),
        ("sales_customer_1a2b3c4d_entity_alias", 1),
        ("sales_customer_1a2b3c4d_entity_alias", 2),
    ]
    assert "sales_eu_supplier_3a4b5c6d_entity_alias (sales-eu names it)" in outcomes[2]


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
    assert "sales_customer_1a2b3c4d_entity_alias (reader names it)" in outcomes[2]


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
    assert "sales_eu_customer_5e6f7a8b_entity_alias (sales-eu made it)" in outcome
    assert "sales_region_9a8b7c6d_entity_alias (sales-archive made it)" in outcome

    outcome, deleted = delete_as("sales-eu", "sales")
    assert deleted == [("sales_eu_customer_5e6f7a8b_entity_alias", 1)]
    assert "sales_eu_supplier_3a4b5c6d_entity_alias (sales made it)" in outcome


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
    assert "sales_eu_supplier_3a4b5c6d_entity_alias (reader names it)" in outcome


def test_delete_assets_takes_the_maker_a_groups_description_names():
    from hopsworks.cli.commands import mlsystem

    def check(slug, other):
        return mlsystem._owned_check(_ontology(slug), slug, {other: _ontology(other)})

    supplier = MADE_GROUPS[0]
    check("sales", "sales-eu")("feature group", supplier[0], supplier[2])
    with pytest.raises(click.ClickException, match="named by the system sales;"):
        check("sales-eu", "sales")("feature group", supplier[0], supplier[2])
    region = MADE_GROUPS[2]
    with pytest.raises(click.ClickException, match="the system sales-archive"):
        check("sales", "sales-eu")("feature group", region[0], region[2])
    # Its name does not carry the slug; its description does.
    cut = MADE_GROUPS[3]
    check("sales", "sales-eu")("feature group", cut[0], cut[2])
    with pytest.raises(click.ClickException, match="does not carry its name"):
        check("sales", "sales-eu")("feature group", cut[0], None)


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
        "model NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8",
        "model Nemotron_3_5_Embed_1B_BF16",
        "semantic project sales_ontology_* (if sales-ontology made it)",
        "feature group sales_ontology_*_entity_vectors v1 (if sales-ontology made it)",
        "feature group sales_ontology_*_entity_vectors (every other version sales-ontology made)",
        "feature group sales_ontology_*_entity_alias v1 (if sales-ontology made it)",
        "feature group sales_ontology_*_entity_alias (every other version sales-ontology made)",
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

    def made(name, root):
        return SimpleNamespace(name=name, root_path=root)

    projects = [
        made(
            "sales_ontology_ontmount",
            "/Projects/p/Users/u/sales-ontology/semantic/sales_ontology_ontmount",
        ),
        made(
            "sales_ontology_eu_ontmount",
            "/Projects/p/Users/u/sales-ontology-eu/semantic/sales_ontology_eu_ontmount",
        ),
        made("sales_ontology_by_hand", "/Projects/p/Resources/semantic/sales"),
    ]
    deleted = []
    layer = SimpleNamespace(
        get_projects=lambda: projects, delete_project=lambda name: deleted.append(name)
    )
    deleter = teardown.Deleter(SimpleNamespace(get_semantic_layer_api=lambda: layer))
    asset = teardown.Asset(
        "semantic project", "sales_ontology_*", owned_by="sales-ontology"
    )

    assert deleter.delete(asset) == "deleted"
    assert deleted == ["sales_ontology_ontmount"]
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
        delete_project=deleted.append,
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
    assert deleted == (["sales"] if outcome == "deleted" else [])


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


def _code_directory(tmp_path, monkeypatch, root, remove, clone=False) -> Path:
    """The code directory of the ontology system sales, which adopted wwi_orders at `root`, set up for `hops factory system delete sales --assets`.

    The directory steps run, through a dataset API over the same files as the mount; every other asset is gone.
    """
    import yaml
    from hopsworks.cli import teardown

    code = tmp_path / "Resources" / "sales"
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
    (code / "system.yaml").write_text(yaml.safe_dump(_cloned(doc) if clone else doc))
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path / "Users" / "meb10000"))
    entry = {"id": 9, "name": "sales", "pathToCode": "/Projects/demo/Resources/sales"}
    monkeypatch.setattr(ml_system_api, "_list", lambda factory=None: [entry])
    monkeypatch.setattr(ml_system_api, "_remove", remove)
    projects = [SimpleNamespace(name="wwi_orders", id=3001, root_path=root)]
    datasets = _mounted(tmp_path)
    project = SimpleNamespace(
        name="demo",
        get_semantic_layer_api=lambda: _layer(projects, []),
        get_dataset_api=lambda: datasets,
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
    # No root below the code directory, so the directory step takes all but the system.yaml.
    code = _code_directory(
        tmp_path, monkeypatch, "/Projects/demo/Resources/sales-eu/dbt", removed.append
    )
    doc = yaml.safe_load((code / "system.yaml").read_text())
    doc["system"] = {
        "repo": {"url": "https://github.com/wwi/hops-sales", "branch": "hops/sales"}
    }
    (code / "system.yaml").write_text(yaml.safe_dump(doc))

    def delete_repo(doc, slug, project, directory):
        repos.append(slug)
        if failures:
            raise failures.pop()
        return "deleted"

    monkeypatch.setattr(teardown, "delete_repo", delete_repo)
    args = ["factory", "system", "delete", "sales", "--repo", "--yes"]

    first = CliRunner().invoke(cli, args)
    assert first.exit_code != 0 and "still registered" in first.output
    assert _files(code) == {"system.yaml"}

    again = CliRunner().invoke(cli, args)
    assert again.exit_code == 0, again.output
    assert repos == ["sales", "sales"] and removed == [9]
    assert not code.exists()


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


def test_deployments_another_ontology_system_names_are_kept():
    from hopsworks.cli import teardown

    assets, kept = teardown.plan(
        _ontology("sales-ontology"),
        "sales-ontology",
        {"hr-ontology": _ontology("hr-ontology")},
    )
    names = {(a.kind, a.name) for a in assets}
    for key in [
        ("deployment", "nemotronllm"),
        ("deployment", "nemotronembed"),
        ("model", "NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8"),
        ("model", "Nemotron_3_5_Embed_1B_BF16"),
    ]:
        assert key not in names
        assert f"kept {key[0]} {key[1]}: hr-ontology names it too" in kept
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
    monkeypatch.setattr(mlsystem, "code_location", lambda path, project: str(path))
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
