"""`hops skills list`, `show` and `install` when the skills or the target are not as expected."""

from __future__ import annotations

import json

import pytest
from click.testing import CliRunner
from hopsworks.cli.commands import skills
from hopsworks.cli.main import cli


SKILL = """---
name: hops-{name}
description: The {name} skill.
---

Body of {name}.
"""


@pytest.fixture
def skills_dir(tmp_path, monkeypatch):
    root = tmp_path / "skills"
    for bucket, name in (("data", "demo"), ("ml", "train")):
        path = root / bucket / f"hops-{name}" / "SKILL.md"
        path.parent.mkdir(parents=True)
        path.write_text(SKILL.format(name=name), encoding="utf-8")
    monkeypatch.setenv("HOPS_SKILLS_DIR", str(root))
    return root


@pytest.mark.parametrize("command", [["list"], ["show", "hops-demo"]])
def test_without_a_skills_directory_the_override_is_named(
    tmp_path, monkeypatch, command
):
    monkeypatch.setenv("HOPS_SKILLS_DIR", str(tmp_path / "missing"))
    result = CliRunner().invoke(cli, ["skills", *command])
    assert result.exit_code == 1
    assert "set HOPS_SKILLS_DIR" in result.output


def test_list_keeps_only_the_bucket_asked_for(skills_dir):
    result = CliRunner().invoke(cli, ["skills", "list", "--bucket", "ml"])
    assert result.exit_code == 0, result.output
    assert "hops-train" in result.output
    assert "hops-demo" not in result.output


def test_show_prints_the_skill(skills_dir):
    result = CliRunner().invoke(cli, ["skills", "show", "hops-demo"])
    assert result.exit_code == 0, result.output
    assert "Body of demo." in result.output


def test_show_as_json_carries_the_body(skills_dir):
    result = CliRunner().invoke(cli, ["--json", "skills", "show", "hops-train"])
    assert result.exit_code == 0, result.output
    shown = json.loads(result.stdout)
    assert shown["bucket"] == "ml"
    assert "Body of train." in shown["body"]


def test_show_of_an_unknown_skill_points_at_the_list(skills_dir):
    result = CliRunner().invoke(cli, ["skills", "show", "hops-nope"])
    assert result.exit_code == 1
    assert "hops skills list" in result.output


def test_install_without_shipped_skills_says_to_reinstall(tmp_path, monkeypatch):
    monkeypatch.setattr(skills, "_packaged_skills_dir", lambda: None)
    result = CliRunner().invoke(cli, ["skills", "install", "--dir", str(tmp_path)])
    assert result.exit_code != 0
    assert "ships no skills" in result.output


def test_install_from_an_empty_source_finds_nothing(tmp_path, monkeypatch):
    empty = tmp_path / "empty"
    empty.mkdir()
    monkeypatch.setattr(skills, "_packaged_skills_dir", lambda: empty)
    result = CliRunner().invoke(cli, ["skills", "install", "--dir", str(tmp_path)])
    assert result.exit_code != 0
    assert "No skills found" in result.output


@pytest.mark.parametrize(
    ("config", "message"),
    [("{not json", "Could not parse opencode.json"), ("[]", "must be a JSON object")],
)
def test_install_refuses_an_opencode_config_it_cannot_extend(
    tmp_path, monkeypatch, skills_dir, config, message
):
    monkeypatch.setattr(skills, "_packaged_skills_dir", lambda: skills_dir)
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "opencode.json").write_text(config, encoding="utf-8")
    result = CliRunner().invoke(
        cli, ["skills", "install", "--dir", str(repo), "--agent", "opencode"]
    )
    assert result.exit_code != 0
    assert message in result.output
    assert (repo / "opencode.json").read_text(encoding="utf-8") == config
