"""``hops factory system``: code locations, the registry, delete, status, the system.yaml and lease commands."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from unittest import mock

import click
import pytest
import yaml
from click.testing import CliRunner
from hopsworks.cli import health, session, system_doc, teardown
from hopsworks.cli.commands import mlsystem
from hopsworks.cli.main import cli
from hopsworks_common import client
from hopsworks_common.core import ml_system_api

from tests.cli.helpers import invoke


ORIGIN = "https://github.com/o/r"


@pytest.fixture
def project(monkeypatch):
    project = mock.Mock(name="Project")
    project.name = "churndemo"
    project.get_model_serving.return_value.get_deployment.return_value = None
    # A delete's plan lists these for the system's name patterns.
    project.get_job_api.return_value.get_jobs.return_value = []
    project.get_environment_api.return_value.get_environments.return_value = []
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    monkeypatch.setattr(teardown, "require_data_owner", lambda project: None)
    monkeypatch.setattr(health, "_kubectl", lambda *args: "")
    return project


@pytest.fixture
def home(tmp_path, monkeypatch):
    home = tmp_path / "hopsfs" / "Users" / "meb10000"
    home.mkdir(parents=True)
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(home))
    for name in ("PROJECT_NAME", "HOPSWORKS_PROJECT", system_doc.TOKEN_ENV):
        monkeypatch.delenv(name, raising=False)
    return home


@pytest.fixture
def registry(monkeypatch):
    """The project's registry: its entries, and the ids removed from it."""
    entries: list[dict] = []
    removed: list[int] = []
    monkeypatch.setattr(ml_system_api, "_list", lambda factory=None: entries)
    monkeypatch.setattr(ml_system_api, "_get", mock.Mock(side_effect=KeyError))
    monkeypatch.setattr(ml_system_api, "_remove", removed.append)
    return entries, removed


def _system(home, slug, doc, entries, system_id):
    directory = home / slug
    directory.mkdir()
    (directory / "system.yaml").write_text(yaml.safe_dump(doc))
    entries.append(
        {
            "id": system_id,
            "name": slug,
            "pathToCode": f"/Projects/churndemo/Users/meb10000/{slug}",
        }
    )
    return directory


def _git(path, *args):
    subprocess.run(["git", *args], cwd=path, check=True, capture_output=True)


@pytest.fixture
def repo(tmp_path):
    """A Git work tree with an origin and a `churn` subdirectory, outside HopsFS."""
    repo = tmp_path / "repo"
    (repo / "churn").mkdir(parents=True)
    _git(repo, "init", "-q")
    _git(repo, "remote", "add", "origin", ORIGIN)
    return repo


# region code locations


def test_a_directory_in_the_mount_needs_the_project_name(home):
    with pytest.raises(click.ClickException, match="which project"):
        mlsystem.code_location(home)


def test_a_repository_outside_the_mount_is_registered_by_its_origin(home, repo):
    assert mlsystem.code_location(repo) == ORIGIN


def test_an_origin_without_a_work_tree_is_refused(tmp_path, monkeypatch):
    monkeypatch.delenv("HOPSFS_USER_HOME_DIR", raising=False)
    run = mock.Mock(
        side_effect=[
            subprocess.CompletedProcess([], 0, stdout=ORIGIN + "\n"),
            subprocess.CompletedProcess([], 128, stdout=""),
        ]
    )
    monkeypatch.setattr(mlsystem.subprocess, "run", run)
    with pytest.raises(click.ClickException, match="cannot find the Git work tree"):
        mlsystem.code_location(tmp_path)


def test_a_nested_system_reuses_its_entry_among_other_repositories(registry):
    entries, _ = registry
    stored = ORIGIN + ".git#hopsworks-path=/churn"
    entries.extend(
        [{"pathToCode": "https://github.com/x/other"}, {"pathToCode": stored}]
    )
    assert (
        mlsystem._registered_git_location(ORIGIN + "#hopsworks-path=/churn", "churn")
        == stored
    )


def test_a_root_checkout_reuses_its_entry_when_its_origin_is_spelled_another_way(
    registry,
):
    entries, _ = registry
    entries.append({"pathToCode": ORIGIN + ".git"})
    assert mlsystem._registered_git_location("git@github.com:o/r.git", None) == (
        ORIGIN + ".git"
    )


def test_a_peer_registered_outside_the_work_tree_is_not_read_from_it(registry, repo):
    entries, _ = registry
    entry = {"id": 1, "pathToCode": ORIGIN + "#hopsworks-path=/churn"}
    entries.extend(
        [entry, {"id": 2, "pathToCode": ORIGIN + "#hopsworks-path=/../outside"}]
    )
    assert mlsystem._other_systems(entry, repo / "churn") == {"outside": (ORIGIN, None)}


# endregion

# region list and find


def test_list_as_json(project, registry):
    entries, _ = registry
    entries.append({"id": 7, "name": "Churn"})
    done = CliRunner().invoke(cli, ["--json", "factory", "system", "list"])
    assert done.exit_code == 0, done.output
    assert json.loads(done.stdout) == [{"id": 7, "name": "Churn"}]


def test_list_shows_unavailable_code_and_unknown_times(project, registry):
    entries, _ = registry
    entries.append(
        {"id": 7, "name": "Churn", "available": False, "lastUpdated": "yesterday"}
    )
    done = CliRunner().invoke(cli, ["factory", "system", "list"])
    assert done.exit_code == 0, done.output
    assert "unavailable" in done.output
    assert "yesterday" in done.output


def test_an_ambiguous_name_needs_the_id(project, registry):
    entries, _ = registry
    entries.extend([{"id": 7, "name": "Churn"}, {"id": 8, "name": "Churn"}])
    done = CliRunner().invoke(cli, ["factory", "system", "remove", "Churn"])
    assert done.exit_code == 1
    assert "2 systems are named 'Churn'; use its id" in done.output


@pytest.mark.parametrize("where", ["inside", "above"])
def test_register_finds_the_system_by_its_slug(project, home, monkeypatch, where):
    system = home / "helpdesk-example"
    system.mkdir()
    (system / "system.yaml").write_text("schema_version: 1\n")
    seen = []

    def register(ctx, path, name=None, factory=None):
        seen.append(path.resolve())
        return {"name": "helpdesk-example", "pathToCode": "/Projects/p/x"}

    monkeypatch.setattr(mlsystem, "register", register)
    # A build runs in the system's own directory and names it by slug.
    monkeypatch.chdir(system if where == "inside" else home)
    done = CliRunner().invoke(
        cli, ["factory", "system", "register", "helpdesk-example"]
    )
    assert done.exit_code == 0, done.output
    assert seen == [system.resolve()]


def test_register_refuses_a_slug_it_cannot_find(project, home, monkeypatch):
    monkeypatch.chdir(home)
    done = CliRunner().invoke(cli, ["factory", "system", "register", "nowhere"])
    assert done.exit_code == 1
    assert "no system 'nowhere'" in done.output


# endregion

# region delete


def test_delete_as_json_reports_each_step(project, registry):
    entries, removed = registry
    entries.append({"id": 8, "name": "Recs", "pathToCode": ORIGIN})
    done = CliRunner().invoke(cli, ["--json", "factory", "system", "delete", "8"])
    assert done.exit_code == 0, done.output
    assert json.loads(done.stdout) == {
        "system": 8,
        "steps": [{"step": "registry entry Recs", "outcome": "deleted"}],
        "kept": [],
        "notes": [],
        "failed": None,
    }
    assert removed == [8]


def test_delete_asks_first(project, registry):
    entries, removed = registry
    entries.append({"id": 8, "name": "Recs", "pathToCode": ORIGIN})
    done = CliRunner().invoke(cli, ["factory", "system", "delete", "8"], input="n\n")
    assert done.exit_code == 1
    assert "Aborted" in done.output
    assert removed == []


@pytest.mark.parametrize(
    "command", [["delete", "8", "--assets", "--yes"], ["delete-assets", "8"]]
)
def test_assets_of_a_system_without_a_local_directory_need_its_path(
    project, registry, command
):
    entries, _ = registry
    entries.append({"id": 8, "name": "Recs", "pathToCode": ORIGIN})
    done = CliRunner().invoke(cli, ["factory", "system", *command])
    assert done.exit_code == 1
    assert "pass its directory with --path" in done.output


def test_an_analytics_layer_is_never_deleted_with_its_repository(
    project, registry, home
):
    entries, removed = registry
    _system(home, "orders", {"layer": {"kind": "silver"}}, entries, 7)
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "7", "--repo", "--yes"]
    )
    assert done.exit_code == 1
    assert "delete it without --repo" in done.output
    assert removed == []


def test_assets_another_system_names_are_listed_as_kept(
    project, registry, home, monkeypatch
):
    entries, removed = registry
    doc = {"system": {}, "app": {"name": "churn-app"}}
    _system(home, "churn", doc, entries, 7)
    _system(home, "churn-copy", doc, entries, 9)
    deleted = []

    def delete(self, asset):
        deleted.append(str(asset))
        return "gone"

    monkeypatch.setattr(teardown.Deleter, "delete", delete)
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "7", "--assets", "--yes"]
    )
    assert done.exit_code == 0, done.output
    assert "kept app churn-app: churn-copy names it too" in done.output
    assert "app churn-app" not in deleted
    assert removed == [7]


def test_the_plan_says_when_a_data_source_is_kept(project, registry, home):
    entries, removed = registry
    doc = {"ingestion": {"sources": [{"name": "churn_crm", "reused": False}]}}
    _system(home, "churn", doc, entries, 7)
    asked = CliRunner().invoke(
        cli, ["factory", "system", "delete", "7", "--assets"], input="n\n"
    )
    assert asked.exit_code == 1
    assert "  data source churn_crm\n" in asked.output
    assert "  a data source is kept if other feature groups use it\n" in asked.output
    assert removed == []


def test_a_data_source_stays_with_the_feature_group_the_same_delete_kept(
    project, registry, home, monkeypatch
):
    entries, removed = registry
    doc = {
        "data": {"feature_group": "orders", "version": 1},
        "ingestion": {"sources": [{"name": "churn_crm", "reused": False}]},
    }
    _system(home, "churn", doc, entries, 7)
    group = mock.Mock(description="made by sales", version=1)
    fs = project.get_feature_store.return_value
    fs.id = 67
    fs.get_feature_group.return_value = group
    fs.get_feature_groups.return_value = [group]
    answers = {
        ("GET", "churn_crm"): {"id": 5},
        ("GET", "featuregroups"): [
            {
                "name": "orders",
                "version": 1,
                "dataSource": {"storageConnector": {"id": 5}},
            }
        ],
        ("DELETE", "churn_crm"): None,
    }
    sent = []

    def send(method, path, **_):
        sent.append((method, path[-1]))
        return answers[(method, path[-1])]

    monkeypatch.setattr(
        client,
        "_get_instance",
        lambda: mock.Mock(_project_id=119, _send_request=send),
    )
    delete = teardown.Deleter.delete
    checked = {"feature group", "data source"}
    monkeypatch.setattr(
        teardown.Deleter,
        "delete",
        lambda self, asset: delete(self, asset) if asset.kind in checked else "gone",
    )
    done = CliRunner().invoke(
        cli, ["--json", "factory", "system", "delete", "7", "--assets", "--yes"]
    )
    assert ("DELETE", "churn_crm") not in sent
    group.delete.assert_not_called()
    assert done.exit_code == 0, done.output
    outcomes = {s["step"]: s["outcome"] for s in json.loads(done.stdout)["steps"]}
    assert (
        "not created by churn" in outcomes["feature group orders v1 (if churn made it)"]
    )
    assert outcomes["data source churn_crm"] == (
        "kept data source churn_crm: orders v1 uses it"
    )
    assert removed == [7]


@pytest.mark.parametrize("assets_to_delete", [True, False], ids=["assets", "no-assets"])
def test_a_definition_changed_while_planning_stops_the_delete(
    project, registry, home, monkeypatch, assets_to_delete
):
    entries, removed = registry
    directory = _system(home, "churn", {"system": {}}, entries, 7)
    if not assets_to_delete:
        monkeypatch.setattr(teardown, "plan", lambda doc, slug, others: ([], []))
    acquire = system_doc.acquire

    def acquire_after_an_edit(target):
        (target / "system.yaml").write_text(yaml.safe_dump({"system": {"edited": 1}}))
        return acquire(target)

    monkeypatch.setattr(system_doc, "acquire", acquire_after_an_edit)
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "7", "--assets", "--yes"]
    )
    assert done.exit_code == 1
    assert "changed while planning cleanup" in done.output
    assert directory.is_dir()
    assert removed == []
    assert system_doc.lease(directory) is None


def test_a_lease_adopted_from_the_caller_is_kept_after_a_failed_delete(
    project, registry, home, monkeypatch
):
    entries, removed = registry
    directory = _system(home, "churn", {"system": {}}, entries, 7)
    token = system_doc.acquire(directory)["token"]
    monkeypatch.setenv(system_doc.TOKEN_ENV, token)
    monkeypatch.setattr(
        teardown.Deleter, "delete", mock.Mock(side_effect=RuntimeError("HTTP 500"))
    )
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "7", "--assets", "--yes"]
    )
    assert done.exit_code == 1
    assert "still registered" in done.output
    assert system_doc.lease(directory)["token"] == token


def test_partial_cleanup_waits_for_another_builds_lease(project, registry, home):
    entries, _ = registry
    directory = _system(home, "churn", {"system": {}}, entries, 7)
    other_build = system_doc.acquire(directory)["token"]
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete-assets", "7", "--job", "churn-train"]
    )
    assert done.exit_code == 4, done.output
    assert "being built" in done.output
    project.get_job_api.return_value.get_job.assert_not_called()
    assert system_doc.lease(directory)["token"] == other_build


@pytest.mark.parametrize("adopted", [False, True])
def test_partial_cleanup_holds_the_lease_while_it_deletes(
    project, registry, home, monkeypatch, adopted
):
    entries, _ = registry
    directory = _system(home, "churn", {"system": {}}, entries, 7)
    if adopted:
        token = system_doc.acquire(directory)["token"]
        monkeypatch.setenv(system_doc.TOKEN_ENV, token)
    held = []
    job = project.get_job_api.return_value.get_job.return_value
    job.delete.side_effect = lambda: held.append(system_doc.lease(directory))
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete-assets", "7", "--job", "churn-train"]
    )
    assert done.exit_code == 0, done.output
    assert held[0] is not None
    # A lease adopted from the build that ran this stays the build's.
    assert (system_doc.lease(directory) is not None) is adopted


def test_partial_cleanup_leaves_the_jobs_of_a_more_specific_system(
    project, registry, home
):
    entries, _ = registry
    _system(home, "sales", {"system": {}}, entries, 7)
    _system(home, "sales-eu", {"system": {}}, entries, 9)
    job = project.get_job_api.return_value.get_job.return_value
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete-assets", "7", "--job", "sales-eu-train"]
    )
    assert done.exit_code == 1
    assert "carries the name of the system sales-eu" in done.output
    job.delete.assert_not_called()
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete-assets", "7", "--job", "sales-train"]
    )
    assert done.exit_code == 0, done.output
    job.delete.assert_called_once()


def test_a_registry_removal_failing_after_the_code_is_gone_says_how_to_retry(
    project, registry, home, monkeypatch
):
    entries, _ = registry
    directory = _system(home, "churn", {"system": {}}, entries, 7)
    monkeypatch.setattr(teardown.Deleter, "delete", lambda self, a: "gone")
    monkeypatch.setattr(ml_system_api, "_remove", mock.Mock(side_effect=RuntimeError))
    done = CliRunner().invoke(
        cli,
        ["factory", "system", "delete", "7", "--assets", "--yes"]
        + ["--path", str(directory)],
    )
    assert done.exit_code == 1, done.output
    assert "hops factory system remove 7" in done.output
    assert not directory.exists()


def _checkout(directory, entries, project_name=None):
    directory.mkdir()
    _git(directory, "init", "-q", "-b", "main")
    _git(directory, "remote", "add", "origin", f"{ORIGIN}.git")
    (directory / "system.yaml").write_text("system: {slug: sales}\n")
    entries.append(
        {
            "id": 7,
            "name": "sales",
            "pathToCode": mlsystem.code_location(directory, project_name),
        }
    )


def _delete_logging_after(monkeypatch, directory, removed_part):
    """Delete as a job writing a log once `removed_part` of the directory is gone."""
    monkeypatch.setattr(teardown.Deleter, "delete", lambda self, a: "gone")
    remove = teardown._remove

    def remove_while_a_job_logs(path):
        remove(path)
        if path.name == removed_part:
            (directory / "build.log").write_text("late")

    monkeypatch.setattr(teardown, "_remove", remove_while_a_job_logs)


def test_a_file_written_after_the_git_repository_is_deleted_says_how_to_finish(
    project, registry, tmp_path, monkeypatch
):
    """Without its git remote, a retry cannot tell the directory is the system's."""
    entries, removed = registry
    monkeypatch.delenv("HOPSFS_USER_HOME_DIR", raising=False)
    directory = tmp_path / "hops-sales"
    _checkout(directory, entries)
    _delete_logging_after(monkeypatch, directory, ".git")
    done = CliRunner().invoke(
        cli,
        ["factory", "system", "delete", "7", "--assets", "--yes"]
        + ["--path", str(directory)],
    )
    assert done.exit_code == 1, done.output
    assert f"Delete what is left in {directory}" in done.output
    assert "hops factory system remove 7" in done.output
    assert removed == []


def test_a_git_repository_deleted_in_part_says_how_to_finish(
    project, registry, tmp_path, monkeypatch
):
    """A git repository without its HEAD names no remote, so a retry cannot tell the directory is the system's."""
    entries, removed = registry
    monkeypatch.delenv("HOPSFS_USER_HOME_DIR", raising=False)
    directory = tmp_path / "hops-sales"
    _checkout(directory, entries)
    remove = teardown._remove

    def remove_failing_inside_git(path):
        if path.name != ".git":
            return remove(path)
        (path / "HEAD").unlink()
        raise PermissionError(f"cannot delete {path / 'objects'}")

    monkeypatch.setattr(teardown.Deleter, "delete", lambda self, a: "gone")
    monkeypatch.setattr(teardown, "_remove", remove_failing_inside_git)
    done = CliRunner().invoke(
        cli,
        ["factory", "system", "delete", "7", "--assets", "--yes"]
        + ["--path", str(directory)],
    )
    assert done.exit_code == 1, done.output
    assert f"Delete what is left in {directory}" in done.output
    assert removed == []


def test_a_hopsfs_checkout_whose_git_repository_is_deleted_is_retried_as_before(
    project, registry, home, monkeypatch
):
    """The registry names a HopsFS checkout by its path, which a retry still finds."""
    entries, removed = registry
    directory = home / "sales"
    _checkout(directory, entries, project.name)
    remove = teardown._remove
    _delete_logging_after(monkeypatch, directory, ".git")
    command = ["factory", "system", "delete", "7", "--assets", "--yes"]
    done = CliRunner().invoke(cli, command)
    assert done.exit_code == 1, done.output
    assert "run the same delete again" in done.output
    (directory / "build.log").unlink()
    monkeypatch.setattr(teardown, "_remove", remove)
    done = CliRunner().invoke(cli, command)
    assert done.exit_code == 0, done.output
    assert removed == [7] and not directory.exists()


def test_a_system_registered_inside_it_during_the_prompt_stops_the_delete(
    project, registry, home, monkeypatch
):
    entries, removed = registry
    sales = _system(home, "sales", {"system": {}}, entries, 7)
    monkeypatch.setattr(teardown.Deleter, "delete", lambda self, a: "gone")

    def confirm_while_reports_registers(*args, **kwargs):
        _system(sales, "reports", {"system": {}}, entries, 9)
        entries[-1]["pathToCode"] = "/Projects/churndemo/Users/meb10000/sales/reports"

    monkeypatch.setattr(click, "confirm", confirm_while_reports_registers)
    done = CliRunner().invoke(cli, ["factory", "system", "delete", "7", "--assets"])
    assert done.exit_code == 1
    assert "also holds the registered system reports" in done.output
    assert (sales / "reports" / "system.yaml").is_file()
    assert removed == []


def test_a_checkout_moved_during_the_prompt_stops_the_delete(
    project, registry, home, monkeypatch
):
    entries, removed = registry
    sales = _system(home, "sales", {"system": {}}, entries, 7)
    deleted = []
    monkeypatch.setattr(
        teardown.Deleter, "delete", lambda self, a: deleted.append(a) or "deleted"
    )
    monkeypatch.setattr(
        click, "confirm", lambda *args, **kwargs: sales.rename(home / "moved")
    )
    done = CliRunner().invoke(cli, ["factory", "system", "delete", "7", "--assets"])
    assert done.exit_code == 1
    assert "moved while the delete waited for confirmation" in done.output
    assert deleted == [] and removed == []


def test_a_delete_run_inside_the_system_directory_names_it(
    project, registry, home, monkeypatch
):
    entries, _ = registry
    churn = _system(home, "churn", {"system": {}}, entries, 7)
    monkeypatch.chdir(churn)
    done = CliRunner().invoke(
        cli,
        ["factory", "system", "delete", "7", "--assets", "--path", "."],
        input="n\n",
    )
    assert "directory Resources/churn\n" in done.output
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete-assets", "7", "--path", ".", "--job", "etl"]
    )
    assert done.exit_code == 1
    assert "not in churn's system.yaml and does not carry its name" in done.output


def test_partial_cleanup_needs_the_system_yaml_under_the_lease(
    project, registry, home, monkeypatch
):
    entries, _ = registry
    _system(home, "sales", {"system": {}}, entries, 7)
    acquire = system_doc.acquire

    def acquire_after_the_manifest_went(target):
        (target / "system.yaml").unlink()
        return acquire(target)

    monkeypatch.setattr(system_doc, "acquire", acquire_after_the_manifest_went)
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete-assets", "7", "--table", "sales_input:1"]
    )
    assert done.exit_code == 1
    assert "cannot read the system.yaml of sales" in done.output
    project.get_feature_store.assert_not_called()


def test_a_delete_keeps_the_record_of_what_an_unread_system_may_use(
    project, registry, home, monkeypatch
):
    """A system in another repository cannot be read here, so its feature group is kept, and so are the system.yaml and entry that record it."""
    entries, removed = registry
    doc = {"data": {"feature_group": "sales_orders", "version": 1}}
    sales = _system(home, "sales", doc, entries, 7)
    entries.append({"id": 9, "pathToCode": "https://github.com/acme/hops-churn.git"})
    deleted = []
    monkeypatch.setattr(
        teardown.Deleter, "delete", lambda self, a: deleted.append(str(a)) or "deleted"
    )
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "7", "--assets", "--yes"]
    )
    assert done.exit_code == 1
    assert (
        "kept feature group sales_orders v1: cannot read the system.yaml of churn"
        in done.output
    )
    assert "sales stays registered with its system.yaml" in done.output
    assert deleted == [
        "jobs sales-* (any not named above)",
        "environments sales-*-env (any not named above)",
        "directory Resources/sales",
    ]
    assert (sales / "system.yaml").is_file() and removed == []


def test_a_delete_keeps_the_jobs_of_an_unread_system_whose_repository_names_the_project(
    project, registry, home, monkeypatch
):
    """The Factory names the repository of a second sales-eu build hops-sales-eu-<project>, so sales-eu-train is not sales's."""
    entries, _ = registry
    _system(home, "sales", {"system": {}}, entries, 7)
    entries.append(
        {"id": 9, "pathToCode": "https://github.com/acme/hops-sales-eu-churndemo.git"}
    )
    jobs = [mock.Mock(), mock.Mock()]
    jobs[0].name, jobs[1].name = "sales-train", "sales-eu-train"
    project.get_job_api.return_value.get_jobs.return_value = jobs
    delete = teardown.Deleter.delete
    monkeypatch.setattr(
        teardown.Deleter,
        "delete",
        lambda self, a: delete(self, a) if a.kind == "job" else "deleted",
    )
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "7", "--assets", "--yes"]
    )
    assert "jobs sales-* (any not named above)" in done.output
    jobs[0].delete.assert_called_once()
    jobs[1].delete.assert_not_called()


def _listed(*names, description=""):
    items = [mock.Mock(description=description) for _ in names]
    for item, name in zip(items, names, strict=True):
        item.name = name
    return items


def test_the_plan_names_what_the_name_patterns_match(project, registry, home):
    """A member confirms names, and sees which environment of the system's name is not shown to be its own."""
    entries, removed = registry
    doc = {"training": {"pipeline": {"job": "sales-train"}, "env": "sales-jobs-env"}}
    _system(home, "sales", doc, entries, 7)
    jobs = _listed("sales-train", "sales-features", "sales-backfill", "churn-train")
    project.get_job_api.return_value.get_jobs.return_value = jobs
    envs = _listed("sales-jobs-env", "sales-scratch-env", "python-feature-pipeline")
    project.get_environment_api.return_value.get_environments.return_value = envs

    asked = CliRunner().invoke(
        cli, ["factory", "system", "delete", "7", "--assets"], input="n\n"
    )

    assert asked.exit_code == 1
    assert "  job sales-train\n" in asked.output
    assert (
        "  jobs sales-* (any not named above): sales-features, sales-backfill\n"
        in asked.output
    )
    assert (
        "  environments sales-*-env (any not named above): sales-jobs-env\n"
        in asked.output
    )
    assert (
        "  kept environment sales-scratch-env: system.yaml does not name it, and "
        "its description does not name sales\n" in asked.output
    )
    assert removed == [] and not any(job.delete.called for job in jobs)


def test_a_pattern_whose_matches_cannot_be_listed_stops_the_delete_before_it_starts(
    project, registry, home, monkeypatch
):
    entries, removed = registry
    directory = _system(home, "sales", {"app": {"name": "sales-app"}}, entries, 7)
    project.get_job_api.return_value.get_jobs.side_effect = RuntimeError("HTTP 500")
    deleted = []
    monkeypatch.setattr(
        teardown.Deleter, "delete", lambda self, a: deleted.append(str(a)) or "deleted"
    )

    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "7", "--assets", "--yes"]
    )

    assert done.exit_code == 1
    assert (
        "Could not list what jobs sales-* (any not named above) matches: HTTP 500. "
        "Nothing was deleted." in done.output
    )
    assert deleted == [] and removed == [] and directory.is_dir()


def test_cleanup_accepts_legacy_names_but_refuses_patterns_and_paths():
    entry = {"pathToCode": "/Projects/demo/Resources/Credit_Model.v1"}
    assert mlsystem._cleanup_slug(entry, {}, "demo") == "Credit_Model.v1"
    for slug in ("", "*", "../sales"):
        with pytest.raises(click.ClickException, match="Invalid slug"):
            mlsystem._cleanup_slug(entry, {"system": {"slug": slug}}, "demo")


def test_a_system_in_a_root_directory_has_no_name_to_tell_its_assets_by():
    with pytest.raises(click.ClickException, match="Cannot determine"):
        mlsystem._cleanup_slug({"pathToCode": "/"}, {}, "eu")


@pytest.mark.parametrize(
    ("change", "stops"),
    [
        ({"phases": {"train": "running"}}, False),
        ({"data": {"feature_group": "sales_orders", "version": 1}}, True),
    ],
    ids=["a-build-step", "a-claim"],
)
def test_the_recheck_under_the_lease_stops_only_for_what_the_plan_reads(
    project, registry, home, monkeypatch, change, stops
):
    entries, removed = registry
    _system(home, "sales", {"system": {}}, entries, 7)
    reporting = _system(home, "reporting", {"system": {}}, entries, 9)
    monkeypatch.setattr(teardown.Deleter, "delete", lambda self, a: "deleted")

    def another_system_changes(*args, **kwargs):
        (reporting / "system.yaml").write_text(yaml.safe_dump({"system": {}, **change}))

    monkeypatch.setattr(click, "confirm", another_system_changes)
    done = CliRunner().invoke(cli, ["factory", "system", "delete", "7", "--assets"])
    if stops:
        assert done.exit_code == 1
        assert "The registered systems changed while planning cleanup" in done.output
        assert removed == []
    else:
        assert done.exit_code == 0, done.output
        assert removed == [7]


def test_a_resources_directory_holding_another_system_is_kept(
    project, registry, home, monkeypatch
):
    entries, _ = registry
    _system(home, "orders", {"system": {}}, entries, 7)
    entries.append(
        {"id": 9, "pathToCode": "/Projects/churndemo/Resources/orders/reports"}
    )
    deleted = []
    monkeypatch.setattr(
        teardown.Deleter, "delete", lambda self, a: deleted.append(str(a)) or "deleted"
    )
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete", "7", "--assets", "--yes"]
    )
    assert done.exit_code == 0, done.output
    assert (
        "kept directory Resources/orders: it holds the registered system reports"
        in done.output
    )
    assert "directory Resources/orders" not in deleted


@pytest.mark.parametrize(
    "peer",
    [
        {"directory": "hops-sales-eu", "doc": {"system": {"slug": "sales-eu"}}},
        {"location": "https://github.com/o/hops-sales-eu.git"},
    ],
    ids=["recorded", "repository"],
)
def test_another_system_is_known_by_the_slug_it_names_its_assets_with(
    project, registry, home, peer
):
    entries, _ = registry
    _system(home, "sales", {"system": {}}, entries, 7)
    if "doc" in peer:
        _system(home, peer["directory"], peer["doc"], entries, 9)
    else:
        entries.append({"id": 9, "pathToCode": peer["location"]})
    done = CliRunner().invoke(
        cli, ["factory", "system", "delete-assets", "7", "--job", "sales-eu-train"]
    )
    assert done.exit_code == 1
    assert "carries the name of the system sales-eu" in done.output


def test_partial_cleanup_keeps_a_table_a_system_it_cannot_read_may_use(
    project, registry, home
):
    entries, _ = registry
    _system(home, "sales", {"system": {}}, entries, 7)
    entries.append({"id": 9, "pathToCode": "https://github.com/o/reporting"})
    table = project.get_feature_store.return_value.get_feature_group.return_value
    table.name, table.version, table.description = "sales_orders", 1, None
    table.get_tags.return_value = {}
    done = CliRunner().invoke(
        cli,
        ["factory", "system", "delete-assets", "7", "--job", "sales-train"]
        + ["--table", "sales_orders:1"],
    )
    assert done.exit_code == 1
    assert "cannot read the system.yaml of reporting" in done.output
    table.delete.assert_not_called()
    project.get_job_api.return_value.get_job.return_value.delete.assert_not_called()


def test_a_system_in_hopsfs_is_read_through_the_api_outside_a_terminal(
    project, registry, tmp_path, monkeypatch
):
    from hopsworks_common.core import dataset_api

    entries, _ = registry
    checkout = tmp_path / "sales"
    checkout.mkdir()
    (checkout / "system.yaml").write_text(
        yaml.safe_dump({"data": {"feature_group": "sales_orders", "version": 1}})
    )
    entries.append({"id": 7, "pathToCode": ORIGIN + "#hopsworks-path=/sales"})
    entries.append({"id": 9, "pathToCode": "/Projects/churndemo/Users/u/reporting"})
    peer = yaml.safe_dump(
        {
            "layer": {"kind": "silver"},
            "sources": [{"name": "sales_orders", "version": 1}],
        }
    )
    read = mock.Mock(return_value=mock.Mock(content=peer.encode()))
    monkeypatch.setattr(dataset_api.DatasetApi, "read_content", read)
    monkeypatch.delenv("HOPSFS_USER_HOME_DIR", raising=False)
    peers = mlsystem._other_docs(entries[0], checkout)
    read.assert_called_once_with("/Projects/churndemo/Users/u/reporting/system.yaml")
    doc = yaml.safe_load((checkout / "system.yaml").read_text())
    _, kept = teardown.plan(doc, "sales", peers)
    assert "kept feature group sales_orders v1: reporting names it too" in kept


# endregion

# region status


STATUS_DOC = {
    "system": {"name": "Churn"},
    "inference": {"realtime": {"deployment": "scorer"}},
}


def test_status_of_a_nested_repository_system_writes_the_report(
    project, registry, repo, monkeypatch
):
    monkeypatch.delenv("HOPSFS_USER_HOME_DIR", raising=False)
    entries, _ = registry
    entries.append(
        {"id": 7, "name": "Churn", "pathToCode": ORIGIN + "#hopsworks-path=/churn"}
    )
    (repo / "churn" / "system.yaml").write_text(yaml.safe_dump(STATUS_DOC))
    done = CliRunner().invoke(
        cli,
        ["factory", "system", "status", "7", "--path", str(repo / "churn")]
        + ["--no-summary"],
    )
    assert done.exit_code == 0, done.output
    assert "degraded: 0 of 0 job runs failed in 24 h" in done.output
    assert "1 of 1 deployments, apps and dashboards unhealthy" in done.output
    page = (repo / "churn" / "status" / "report.html").read_text()
    assert '"state": "missing"' in page


def test_status_as_json(project, registry, home):
    entries, _ = registry
    directory = _system(home, "churn", STATUS_DOC, entries, 7)
    done = CliRunner().invoke(cli, ["--json", "factory", "system", "status", "7"])
    assert done.exit_code == 0, done.output
    assert json.loads(done.stdout)["services"][0]["name"] == "scorer"
    assert not (directory / "status").exists()


def test_status_of_a_system_without_a_local_directory_needs_its_path(project, registry):
    entries, _ = registry
    entries.append({"id": 8, "name": "Recs", "pathToCode": ORIGIN})
    done = CliRunner().invoke(cli, ["factory", "system", "status", "8"])
    assert done.exit_code == 1
    assert "pass its directory with --path" in done.output


def test_status_of_an_analytics_layer_reports_its_jobs_and_tables(
    project, registry, home, tmp_path, monkeypatch
):
    monkeypatch.setenv("HOPSFS_MOUNT", str(tmp_path))
    project.get_job_api.return_value.get_job.return_value = None
    entries, _ = registry
    layer = {
        "layer": {"kind": "silver", "name": "Orders"},
        "outputs": {"tables": [{"name": "orders"}], "job": {"name": "orders-silver"}},
    }
    _system(home, "orders", layer, entries, 7)
    report = tmp_path / "report.html"
    done = CliRunner().invoke(
        cli,
        ["factory", "system", "status", "7", "--no-summary", "--out", str(report)],
    )
    assert done.exit_code == 0, done.output
    assert "failing: 0 of 0 job runs failed in 24 h, 1 jobs missing" in done.output
    assert "1 of 1 tables with problems" in done.output
    assert "missing: no table in the feature store" in report.read_text()


# endregion

# region system.yaml and lease commands


@pytest.fixture
def churn(tmp_path, monkeypatch):
    directory = tmp_path / "churn"
    directory.mkdir()
    system_doc.create(directory, {"system": {"name": "Churn"}})
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    return directory


def test_an_unknown_system_directory(churn):
    done = invoke("factory", "system", "dir", "nope")
    assert done.exit_code == 1
    assert "no system 'nope'" in done.output


def test_write_doc_as_json_returns_the_new_digest(churn, tmp_path):
    _, digest = system_doc.read(churn)
    edited = tmp_path / ".system.yaml.edit-1"
    edited.write_text("system:\n  name: Churn v2\n")
    done = invoke(
        "--json",
        "factory",
        "system",
        "write-doc",
        "churn",
        "--expected-sha256",
        digest,
        "--from",
        str(edited),
    )
    assert done.exit_code == 0, done.output
    assert json.loads(done.stdout) == {
        "path": str(Path("churn") / "system.yaml"),
        "sha256": system_doc.read(churn)[1],
    }
    assert not edited.exists()


def test_lease_show_without_a_lease(churn):
    done = invoke("factory", "system", "lease", "show", "churn")
    assert done.exit_code == 1
    assert "no build lease" in done.output


def test_lease_acquire_and_show_as_json_and_text(churn):
    taken = invoke("--json", "factory", "system", "lease", "acquire", "churn")
    assert taken.exit_code == 0, taken.output
    token = json.loads(taken.stdout)["token"]
    shown = invoke("--json", "factory", "system", "lease", "show", "churn")
    assert json.loads(shown.stdout)["token"] == token
    assert json.loads(shown.stdout)["expired"] is False
    text = invoke("factory", "system", "lease", "show", "churn")
    assert f"token: {token}" in text.output
    assert "expired: False" in text.output


def test_lease_renew_needs_a_token(churn):
    done = invoke("factory", "system", "lease", "renew", "churn")
    assert done.exit_code == 2
    assert "no --token and no HOPS_LEASE_TOKEN" in done.output


def test_lease_release_with_another_token_leaves_it(churn):
    system_doc.acquire(churn)
    done = invoke("factory", "system", "lease", "release", "churn", "--token", "x")
    assert done.exit_code == 0
    assert "No lease held with that token" in done.output
    assert system_doc.lease(churn) is not None


# endregion


@pytest.mark.parametrize("command", ["delete", "delete-assets"])
def test_cleanup_respects_the_manifest_slug_in_a_renamed_checkout(
    project, registry, home, command
):
    entries, _ = registry
    _system(home, "clone", {"system": {"slug": "sales"}}, entries, 7)
    jobs = [mock.Mock(), mock.Mock()]
    jobs[0].name, jobs[1].name = "sales-train", "clone-train"
    api = project.get_job_api.return_value
    api.get_jobs.return_value = jobs
    api.get_job.return_value = jobs[0]
    project.get_environment_api.return_value.get_environments.return_value = []
    args = ["--assets", "--yes"] if command == "delete" else ["--job", "sales-train"]
    result = CliRunner().invoke(cli, ["factory", "system", command, "7", *args])
    assert result.exit_code == 0, result.output
    jobs[0].delete.assert_called_once()
    jobs[1].delete.assert_not_called()


@pytest.mark.parametrize("command", ["delete", "delete-assets"])
def test_unread_peer_may_have_a_genuine_project_suffix(
    project, registry, home, command
):
    entries, removed = registry
    _system(home, "sales", {"system": {"slug": "sales"}}, entries, 7)
    entries.append(
        {"id": 9, "pathToCode": "https://github.com/acme/hops-sales-churndemo.git"}
    )
    args = (
        ["--assets", "--yes"]
        if command == "delete"
        else ["--job", "sales-churndemo-train"]
    )
    result = CliRunner().invoke(cli, ["factory", "system", command, "7", *args])
    assert result.exit_code == 1, result.output
    assert "https://github.com/acme/hops-sales-churndemo.git" in result.output
    project.get_job_api.return_value.get_job.return_value.delete.assert_not_called()
    assert not removed


def test_git_registration_identifies_its_subdirectory_inside_the_terminal(
    project, home
):
    _git(home, "init", "-q")
    _git(home, "remote", "add", "origin", ORIGIN)
    directory = home / "sales"
    directory.mkdir()
    entry = {"pathToCode": ORIGIN + "#hopsworks-path=/sales", "name": "sales", "id": 7}
    mlsystem._check_path(directory, entry, project)
    mlsystem._check_path(directory, entry, None)
    with pytest.raises(click.ClickException):
        mlsystem._check_path(home, entry, project)
