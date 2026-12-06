"""Edge cases of analytics layers: answer validation, generated files, recorded services, cleanup and the build launch."""

from __future__ import annotations

import json
import signal
from unittest import mock

import click
import hopsworks
import pytest
import yaml
from hopsworks.cli import output, session, system_doc
from hopsworks.cli.commands import analytics
from hsfs import feature_group

from tests.cli.helpers import run_git


BAD_SLUG = "slug must be lowercase letters"
BAD_LIFECYCLE = "lifecycle must be one of"
MART = {"slug": "sales"}
SOURCES = [{"name": "orders"}]


@pytest.mark.parametrize(
    ("check", "answers", "problem"),
    [
        (
            analytics._problems,
            {"slug": "s", "sources": ["orders"]},
            "source 'orders' needs a name",
        ),
        (analytics._problems, {"slug": "Bad", "sources": SOURCES}, BAD_SLUG),
        (
            analytics._problems,
            {"slug": "s", "sources": SOURCES, "lifecycle": "x"},
            BAD_LIFECYCLE,
        ),
        (
            analytics._gold_problems,
            {"slug": "Bad", "sources": SOURCES, "mart": MART},
            BAD_SLUG,
        ),
        (
            analytics._gold_problems,
            {"slug": "g", "sources": SOURCES, "mart": MART, "lifecycle": "x"},
            BAD_LIFECYCLE,
        ),
        (analytics._bronze_problems, {"slug": "Bad"}, BAD_SLUG),
        (analytics._bronze_problems, {"slug": "b", "lifecycle": "x"}, BAD_LIFECYCLE),
        (analytics._semantic_problems, {"slug": "Bad"}, BAD_SLUG),
        (analytics._semantic_problems, {"slug": "s", "lifecycle": "x"}, BAD_LIFECYCLE),
    ],
)
def test_answers_a_layer_cannot_be_built_from(check, answers, problem):
    assert any(p.startswith(problem) for p in check(answers))


@pytest.mark.parametrize(
    ("mart", "problem"),
    [
        ("sales", "a gold layer needs a data mart"),
        ({"slug": "Sales"}, "the mart's slug must be"),
        ({"slug": "taken"}, "the layer already has a data mart 'taken'"),
        ({"slug": "m", "cadence": "monthly"}, "the mart's cadence must be one of"),
        ({"slug": "m", "freshness_hours": -1}, "freshness_hours must be a positive"),
        ({"slug": "m", "requirements": ["grain"]}, "requirements must be an object"),
        ({"slug": "m", "requirements": {"grain": {"type": "daily"}}}, "grain.type"),
        (
            {"slug": "m", "requirements": {"on_check_failure": "panic"}},
            "on_check_failure must be one of",
        ),
    ],
)
def test_data_marts_a_layer_cannot_build(mart, problem):
    assert any(p.startswith(problem) for p in analytics._mart_problems(mart, {"taken"}))


# region repositories and generated files


def test_a_layer_directly_in_the_working_directory_builds_no_repository(tmp_path):
    (tmp_path / "orders-silver").mkdir()
    (tmp_path / "orders-silver" / "system.yaml").write_text("layer: {kind: silver}\n")
    assert analytics._builder_repo(tmp_path, SOURCES, "silver") is None


def test_an_unreadable_sibling_layer_lends_no_repository_record(tmp_path):
    (tmp_path / "broken").mkdir()
    (tmp_path / "broken" / "system.yaml").write_text("layer: [unclosed\n")
    assert analytics._layer_repo(tmp_path, {}) == {"name": tmp_path.name}


@pytest.fixture
def template(tmp_path):
    template = tmp_path / "silver_template"
    template.mkdir()
    (template / "system.yaml").write_text("layer: {kind: silver}\n")
    (template / "README.md").write_text("readme\n")
    return template


def test_a_generated_file_cannot_replace_a_file_in_its_way(tmp_path, template):
    reference = tmp_path / "reference"
    (reference / "jobs").mkdir(parents=True)
    (reference / "jobs" / "run.py").write_text("print()\n")
    (tmp_path / "repo" / "orders").mkdir(parents=True)
    (tmp_path / "repo" / "orders" / "jobs").write_text("a file\n")
    with pytest.raises(click.ClickException, match="jobs already exists"):
        analytics._copy_template(tmp_path / "repo", "orders", template, reference)


def test_a_generated_file_that_cannot_be_written_is_removed(
    tmp_path, template, monkeypatch
):
    monkeypatch.setattr(analytics.shutil, "which", lambda name: None)
    monkeypatch.setattr(
        analytics.shutil, "copymode", mock.Mock(side_effect=OSError("read-only"))
    )
    with pytest.raises(OSError, match="read-only"):
        analytics._copy_template(tmp_path / "repo", "orders", template)
    assert not (tmp_path / "repo" / "orders" / "README.md").exists()


def test_one_freshness_target_applies_to_every_cadence():
    doc = {
        "sources": [{"cadence": "daily"}, {"cadence": "hourly"}],
        "freshness": {"max_age_hours": 30},
    }
    analytics._sync_cadences(doc)
    assert doc["freshness"] == {"max_age_hours": {"hourly": 30, "daily": 30}}


# endregion

# region recorded tables and services


def test_a_gold_table_without_a_name_is_not_a_table():
    doc = {
        "layer": {"kind": "gold"},
        "marts": [{"slug": "s", "tables": [{"kind": "fact"}]}],
    }
    assert analytics.layer_tables(doc) == []


def _feature_group(name="orders", version=1, tags=None):
    fg = mock.Mock(spec=feature_group.FeatureGroup)
    fg.name, fg.version = name, version
    fg.get_tags.return_value = tags or {}
    return fg


def test_an_unreadable_analytics_tag_protects_nothing():
    fg = _feature_group(tags={"analytics_table": "{not json"})
    assert analytics._protected(fg, set(), "silver") is None


def test_only_recorded_ingestion_outputs_count_as_loaded():
    doc = {
        "ingestion": {
            "sources": [
                "raw",
                {
                    "tables": [
                        "t",
                        {"ingested": "orders"},
                        {"ingested": {"feature_group": "o"}},
                    ]
                },
            ]
        }
    }
    assert analytics._ingested(doc) == {("o", 1)}


@pytest.mark.parametrize("doc", [{"system": {}}, {"layer": {"kind": "bronze"}}])
def test_only_silver_gold_and_semantic_layers_deploy_semantic_services(doc):
    assert analytics.semantic_outputs(doc) == {}


@pytest.mark.parametrize(("second_id", "conflict"), [(9, False), (10, True)])
def test_a_semantic_project_shared_by_marts_must_record_one_id(second_id, conflict):
    doc = {
        "layer": {"kind": "gold"},
        "marts": [
            {"semantic_project": {"name": "sales", "id": 9}},
            {"semantic_project": {"name": "sales", "id": second_id}},
        ],
    }
    if conflict:
        with pytest.raises(click.ClickException, match="Conflicting recorded IDs"):
            analytics.semantic_outputs(doc)
    else:
        assert analytics.semantic_outputs(doc) == {
            ("semantic project", "sales"): {"name": "sales", "id": 9}
        }


def test_a_semantic_project_whose_recorded_build_is_not_its_own_is_kept():
    semantic = mock.Mock(id=9)
    semantic.get_builds.return_value = [
        mock.Mock(id=31, semantic_project_id=8),
        mock.Mock(id=32, semantic_project_id=9),
    ]
    with pytest.raises(click.ClickException, match="recorded no ID"):
        analytics._check_semantic_project_id({"name": "sales", "build": 31}, semantic)


@pytest.mark.parametrize(
    ("kind", "command"),
    [
        ("app", "hops --json app info sales-chat"),
        ("semantic project", "hops semantic show sales-chat"),
    ],
)
def test_a_service_without_a_recorded_id_names_the_command_that_shows_it(kind, command):
    """Layers built before IDs were recorded name their app by name and URL only."""
    with pytest.raises(click.ClickException) as refused:
        analytics._check_service_id(kind, {"name": "sales-chat", "url": "u"}, 7)
    assert f"record the ID `{command}` shows as `id`" in refused.value.message


@pytest.fixture
def project(monkeypatch):
    project = mock.Mock(name="Project")
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    return project


def test_cleanup_skips_what_is_already_gone(project, capsys):
    project.get_semantic_layer_api.return_value.get_project.return_value = None
    project.get_app_api.return_value.get_app.return_value = None
    project.get_job_api.return_value.get_job.return_value = None
    project.get_feature_store.return_value.get_feature_group.return_value = None
    doc = {
        "layer": {"kind": "semantic"},
        "outputs": {"semantic_project": {"name": "sales"}, "app": {"name": "chat"}},
    }
    analytics.delete_assets(None, doc, ["refresh"], [("orders", 2)], whole_layer=True)
    err = capsys.readouterr().err
    assert "job refresh: gone" in err
    assert "feature group orders v2: gone" in err


def test_deleting_a_layer_in_an_analytics_repository_commits_its_removal(
    project, tmp_path
):
    project.get_job_api.return_value.get_job.return_value = None
    repo = tmp_path / "hops-orders"
    layer = repo / "orders-silver"
    layer.mkdir(parents=True)
    (repo / "keep.txt").write_text("other layer\n")
    doc = {"layer": {"kind": "silver"}}
    system_doc.create(layer, doc)

    run_git(repo, "init", "-q")
    run_git(repo, "config", "user.email", "t@example.com")
    run_git(repo, "config", "user.name", "t")
    run_git(repo, "add", "-A")
    run_git(repo, "commit", "-qm", "init")
    assert analytics.delete_layer(None, layer, doc) == "deleted"
    assert not layer.exists()
    assert (
        run_git(repo, "log", "-1", "--format=%s").strip()
        == "[orders-silver] delete layer"
    )
    assert "keep.txt" in run_git(repo, "ls-files")


def test_layer_status_as_json(project, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(output, "JSON_MODE", True)
    monkeypatch.setenv("HOPSFS_MOUNT", str(tmp_path))
    project.get_job_api.return_value.get_job.return_value = None
    doc = {"layer": {"kind": "silver"}, "outputs": {"job": {"name": "orders-silver"}}}
    analytics.layer_status(project, tmp_path / "orders", doc, 24, True)
    facts = json.loads(capsys.readouterr().out)
    assert facts["jobs"] == [{"name": "orders-silver", "missing": True, "runs": []}]
    assert not (tmp_path / "orders" / "status").exists()


# endregion


def test_a_launched_build_replaces_this_process_in_the_layer_directory(
    tmp_path, monkeypatch
):
    target = tmp_path / "orders-silver"
    target.mkdir()
    system_doc.create(target, {"layer": {"kind": "silver"}})
    monkeypatch.delenv("TMUX", raising=False)
    monkeypatch.setattr(output, "WINDOWS", False)
    monkeypatch.setattr(analytics.shutil, "which", lambda name: f"/bin/{name}")
    chdir, execvpe = mock.Mock(), mock.Mock()
    monkeypatch.setattr(analytics.os, "chdir", chdir)
    monkeypatch.setattr(analytics.os, "execvpe", execvpe)
    analytics._launch(target, True)
    chdir.assert_called_once_with(target)
    program, argv, env = execvpe.call_args.args
    assert (program, argv) == ("claude", ["claude", "/hops-silver orders-silver"])
    assert env[system_doc.TOKEN_ENV] == system_doc.lease(target)["token"]
    assert yaml.safe_load((target / "system.yaml").read_text()) == {
        "layer": {"kind": "silver"}
    }


def test_a_launched_build_deletes_the_client_certificates_before_exec(
    tmp_path, monkeypatch
):
    target = tmp_path / "orders-silver"
    target.mkdir()
    system_doc.create(target, {"layer": {"kind": "silver"}})
    monkeypatch.delenv("TMUX", raising=False)
    monkeypatch.setattr(output, "WINDOWS", False)
    monkeypatch.setattr(analytics.shutil, "which", lambda name: f"/bin/{name}")
    monkeypatch.setattr(analytics.os, "chdir", mock.Mock())
    steps = []
    monkeypatch.setattr(hopsworks, "logout", lambda: steps.append("logout"))
    monkeypatch.setattr(analytics.os, "execvpe", lambda *args: steps.append("exec"))
    analytics._launch(target, True)
    assert steps == ["logout", "exec"]


def test_a_launched_build_on_windows_runs_claude_and_exits_with_its_code(
    tmp_path, monkeypatch
):
    target = tmp_path / "orders-silver"
    target.mkdir()
    system_doc.create(target, {"layer": {"kind": "silver"}})
    monkeypatch.delenv("TMUX", raising=False)
    monkeypatch.setattr(output, "WINDOWS", True)
    claude = r"C:\npm\claude.cmd"
    monkeypatch.setattr(analytics.shutil, "which", lambda name: claude)
    chdir, execvpe = mock.Mock(), mock.Mock()
    held = []

    def run(command, env, check):
        held.append(system_doc.lease(target))
        return mock.Mock(returncode=3)

    run = mock.Mock(side_effect=run)
    handle = mock.Mock()
    monkeypatch.setattr(analytics.os, "chdir", chdir)
    monkeypatch.setattr(analytics.os, "execvpe", execvpe)
    monkeypatch.setattr(analytics.subprocess, "run", run)
    monkeypatch.setattr(analytics.signal, "signal", handle)
    with pytest.raises(SystemExit) as exited:
        analytics._launch(target, True)
    assert exited.value.code == 3
    # Ctrl+C reaches both processes on Windows, and is Claude Code's to handle.
    handle.assert_called_once_with(signal.SIGINT, signal.SIG_IGN)
    chdir.assert_called_once_with(target)
    assert run.call_args.args[0] == [claude, "/hops-silver orders-silver"]
    env = run.call_args.kwargs["env"]
    assert env[system_doc.TOKEN_ENV] == held[0]["token"]
    assert system_doc.lease(target) is None
    execvpe.assert_not_called()


def test_a_build_on_windows_leaves_a_lease_adopted_from_its_caller(
    tmp_path, monkeypatch
):
    target = tmp_path / "orders-silver"
    target.mkdir()
    system_doc.create(target, {"layer": {"kind": "silver"}})
    lease = system_doc.acquire(target)
    monkeypatch.setenv(system_doc.TOKEN_ENV, lease["token"])
    monkeypatch.delenv("TMUX", raising=False)
    monkeypatch.setattr(output, "WINDOWS", True)
    monkeypatch.setattr(analytics.shutil, "which", lambda name: r"C:\npm\claude.cmd")
    monkeypatch.setattr(analytics.os, "chdir", mock.Mock())
    monkeypatch.setattr(analytics.signal, "signal", mock.Mock())
    monkeypatch.setattr(
        analytics.subprocess, "run", mock.Mock(return_value=mock.Mock(returncode=1))
    )
    with pytest.raises(SystemExit):
        analytics._launch(target, True)
    assert system_doc.lease(target)["token"] == lease["token"]
