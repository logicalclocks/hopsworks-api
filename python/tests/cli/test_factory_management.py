"""`hops factory list|get|export|import|clone|enable|disable|delete`: managing the project's factories."""

from __future__ import annotations

import json
from unittest import mock

import pytest
import yaml
from click.testing import CliRunner
from hopsworks.cli import session
from hopsworks.cli.main import cli
from hopsworks_common.core import factory_api


# A built-in-backed definition: no description, skills or instructions to review.
CLONE = """\
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: my-batch
form:
  sections:
    - id: basics
      title: Basics
      fields:
        - {id: slug, type: slug, label: Name, required: true}
phases:
  - {key: build, label: Build}
build:
  builtin: mlsystem
"""
DEFINITION = 'title: "My batch"\n' + CLONE


@pytest.fixture
def logged_in(monkeypatch):
    project = mock.Mock()
    project.name = "churndemo"
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    return project


@pytest.fixture
def stored(monkeypatch):
    """The registry's answer for a factory, as factory_api._get returns it."""
    factory = {
        "name": "my-batch",
        "title": "My batch",
        "version": 3,
        "currentVersion": 3,
        "enabled": True,
        "definition": DEFINITION,
        "spec": yaml.safe_load(DEFINITION),
    }
    monkeypatch.setattr(factory_api, "_get", lambda name, version=None: factory)
    return factory


FACTORIES = [
    {
        "name": "ml-batch",
        "title": "Batch ML",
        "builtin": True,
        "currentVersion": 1,
        "systems": 2,
        "enabled": True,
        "definition": "...",
        "spec": {},
    },
    {"name": "my-batch", "title": "My batch", "currentVersion": 3, "enabled": False},
]


def test_list_as_json_leaves_out_the_definitions(monkeypatch, logged_in):
    monkeypatch.setattr(factory_api, "_list", lambda: FACTORIES)
    result = CliRunner().invoke(cli, ["--json", "factory", "list"])
    assert result.exit_code == 0, result.output
    listed = json.loads(result.stdout)
    assert [f["name"] for f in listed] == ["ml-batch", "my-batch"]
    assert all("spec" not in f and "definition" not in f for f in listed)


def test_list_names_the_kind_and_counts_systems(monkeypatch, logged_in):
    monkeypatch.setattr(factory_api, "_list", lambda: FACTORIES)
    result = CliRunner().invoke(cli, ["factory", "list"])
    assert result.exit_code == 0, result.output
    builtin, own = [line.split() for line in result.output.splitlines()[-2:]]
    assert builtin[-3:] == ["1", "2", "yes"]
    assert "built-in" in builtin
    assert own[-3:] == ["3", "0", "no"]
    assert "project" in own


def test_get_prints_the_definition_as_written(logged_in, stored):
    result = CliRunner().invoke(cli, ["factory", "get", "my-batch"])
    assert result.exit_code == 0, result.output
    assert result.output == DEFINITION


def test_get_as_json_carries_the_version(logged_in, stored):
    result = CliRunner().invoke(cli, ["--json", "factory", "get", "my-batch"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["version"] == 3


@pytest.mark.parametrize("out", [None, "exported.yaml"])
def test_export_writes_the_definition_under_a_provenance_header(
    tmp_path, monkeypatch, logged_in, stored, out
):
    monkeypatch.chdir(tmp_path)
    args = ["-o", out] if out else []
    result = CliRunner().invoke(cli, ["factory", "export", "my-batch", *args])
    assert result.exit_code == 0, result.output
    written = (tmp_path / (out or "my-batch.factory.yaml")).read_text()
    assert written == (
        "# Exported from project churndemo, factory my-batch version 3.\n" + DEFINITION
    )


def test_import_refuses_an_invalid_definition_before_any_request(tmp_path, monkeypatch):
    create = mock.Mock()
    monkeypatch.setattr(factory_api, "_create", create)
    path = tmp_path / "bad.yaml"
    path.write_text(DEFINITION.replace("kind: Factory", "kind: Plant"))
    result = CliRunner().invoke(cli, ["factory", "import", str(path), "--yes"])
    assert result.exit_code != 0
    assert "kind must be Factory" in result.output
    create.assert_not_called()


def test_import_with_update_saves_a_new_version_without_review(
    tmp_path, monkeypatch, logged_in
):
    saved = []

    def update(name, text):
        saved.append((name, text))
        return {"name": name, "currentVersion": 4}

    monkeypatch.setattr(factory_api, "_update", update)
    path = tmp_path / "my-batch.yaml"
    path.write_text(DEFINITION)
    result = CliRunner().invoke(
        cli, ["factory", "import", str(path), "--update", "--yes"]
    )
    assert result.exit_code == 0, result.output
    assert saved == [("my-batch", DEFINITION)]
    assert "Factory my-batch version 4 saved" in result.output
    assert "Questions:" not in result.output


def test_the_review_of_a_built_in_clone_names_its_build(
    tmp_path, monkeypatch, logged_in
):
    monkeypatch.setattr(
        factory_api,
        "_create",
        lambda text, name: {"name": name or "my-batch", "currentVersion": 1},
    )
    path = tmp_path / "my-batch.yaml"
    path.write_text(DEFINITION)
    result = CliRunner().invoke(cli, ["factory", "import", str(path)], input="y\n")
    assert result.exit_code == 0, result.output
    assert "My batch (my-batch)" in result.output
    assert "  - Name [slug] (required)" in result.output
    assert "Builds with the built-in mlsystem factory." in result.output
    assert "Skills:" not in result.output
    assert "instructions" not in result.output


def test_clone_of_a_definition_without_a_title_adds_one(monkeypatch, logged_in, stored):
    stored["definition"] = CLONE
    created = []

    def create(text, name):
        created.append(text)
        return {"name": name}

    monkeypatch.setattr(factory_api, "_create", create)
    result = CliRunner().invoke(cli, ["factory", "clone", "my-batch", "team-batch"])
    assert result.exit_code == 0, result.output
    assert created == ['title: "My batch (copy)"\n' + CLONE]
    assert "Cloned my-batch into team-batch" in result.output


@pytest.mark.parametrize(("command", "enabled"), [("enable", True), ("disable", False)])
def test_enable_and_disable_set_the_flag(monkeypatch, logged_in, command, enabled):
    calls = []
    monkeypatch.setattr(
        factory_api, "_set_enabled", lambda name, on: calls.append((name, on))
    )
    result = CliRunner().invoke(cli, ["factory", command, "my-batch"])
    assert result.exit_code == 0, result.output
    assert calls == [("my-batch", enabled)]
    assert f"Factory my-batch {command}d" in result.output


@pytest.mark.parametrize(("typed", "deleted"), [("y\n", True), ("n\n", False)])
def test_delete_asks_first(monkeypatch, logged_in, typed, deleted):
    delete = mock.Mock()
    monkeypatch.setattr(factory_api, "_delete", delete)
    result = CliRunner().invoke(cli, ["factory", "delete", "my-batch"], input=typed)
    assert "Delete factory my-batch?" in result.output
    assert delete.called is deleted
    assert (result.exit_code == 0) is deleted
    assert ("Deleted factory my-batch" in result.output) is deleted
