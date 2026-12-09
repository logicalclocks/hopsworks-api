"""The scaffolder's manifest and settings edge cases: what it tolerates and what it refuses."""

from __future__ import annotations

import json

import pytest
from hopsworks.cli import scaffold


def test_a_withdrawn_file_the_user_already_deleted_is_forgotten(tmp_path):
    scaffold.scaffold(tmp_path, {"AGENTS.md": "a\n", "old.md": "b\n"})
    (tmp_path / "old.md").unlink()
    result = scaffold.scaffold(tmp_path, {"AGENTS.md": "a\n"})
    assert result.removed == []
    assert result.orphaned == []
    manifest = json.loads((tmp_path / scaffold.MANIFEST_PATH).read_text())
    assert list(manifest["files"]) == ["AGENTS.md"]


@pytest.mark.parametrize(
    "manifest",
    [
        {"version": scaffold.MANIFEST_VERSION + 1, "files": {}},
        {"version": scaffold.MANIFEST_VERSION, "files": ["AGENTS.md"]},
    ],
    ids=["other-version", "files-not-a-mapping"],
)
def test_an_unreadable_manifest_leaves_existing_files_as_the_users(tmp_path, manifest):
    (tmp_path / "AGENTS.md").write_text("mine\n")
    path = tmp_path / scaffold.MANIFEST_PATH
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(manifest))
    result = scaffold.scaffold(tmp_path, {"AGENTS.md": "shipped\n"})
    assert result.kept == ["AGENTS.md"]
    assert (tmp_path / "AGENTS.md").read_text() == "mine\n"


def test_removing_a_withdrawn_file_prunes_every_directory_it_emptied(tmp_path):
    scaffold.scaffold(tmp_path, {"a/b/old.md": "x\n"}, manifest="m.json")
    result = scaffold.scaffold(tmp_path, {}, manifest="m.json")
    assert result.removed == ["a/b/old.md"]
    assert not (tmp_path / "a").exists()


def test_ensure_permission_refuses_settings_that_are_not_an_object(tmp_path):
    settings = tmp_path / ".claude" / "settings.local.json"
    settings.parent.mkdir()
    settings.write_text("[]")
    with pytest.raises(ValueError, match="must be a JSON object"):
        scaffold.ensure_permission(settings)


def test_ensure_permission_creates_missing_settings(tmp_path):
    settings = tmp_path / ".claude" / "settings.local.json"
    assert scaffold.ensure_permission(settings) is True
    assert json.loads(settings.read_text()) == {
        "permissions": {"allow": [scaffold.HOPS_PERMISSION]}
    }
