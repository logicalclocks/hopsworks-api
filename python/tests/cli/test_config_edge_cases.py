"""Edge cases of ``hopsworks.cli.config`` file reading, legacy migration and clearing."""

from __future__ import annotations

import os
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli import config, redact
from hopsworks.cli.main import cli


@pytest.mark.parametrize(
    ("cfg", "expected"),
    [
        (config.HopsConfig(api_key="k"), False),
        (config.HopsConfig(host="https://h.example"), False),
        (config.HopsConfig(host="https://h.example", api_key="k"), True),
        (config.HopsConfig(internal=True), True),
    ],
)
def test_is_authenticated_needs_host_and_key_outside_a_pod(cfg, expected):
    assert cfg.is_authenticated() is expected


def test_rest_endpoint_without_secrets_dir_is_not_internal(tmp_home, monkeypatch):
    monkeypatch.setenv("REST_ENDPOINT", "https://h.example")
    cfg = config.load()
    assert not cfg.internal
    assert cfg.host == "https://h.example"


def test_unreadable_config_file_loads_as_empty(tmp_home, caplog):
    config.CONFIG_PATH.write_text("not = [valid toml")
    assert config.load().host is None
    assert "Could not read" in caplog.text


def test_non_table_profile_is_ignored(tmp_home):
    config.CONFIG_PATH.write_text('default = "h.example"\n')
    assert config.load().host is None


def test_env_api_key_project_and_id_override_the_file(tmp_home, monkeypatch):
    config.save(
        config.HopsConfig(host="https://h.example", api_key="file", project="a")
    )
    monkeypatch.setenv("HOPSWORKS_API_KEY", "env")
    monkeypatch.setenv("PROJECT_NAME", "b")
    monkeypatch.setenv("HOPSWORKS_PROJECT_ID", "12")
    cfg = config.load()
    assert (cfg.api_key, cfg.project, cfg.project_id) == ("env", "b", 12)


def test_legacy_yaml_skips_comments_blank_values_and_malformed_lines(tmp_home):
    config.LEGACY_YAML_PATH.parent.mkdir()
    config.LEGACY_YAML_PATH.write_text(
        "# comment\n\nhost: https://h.example\napi_key: ''\nno colon here\nproject_id: 7\n"
    )
    cfg = config.load()
    assert (cfg.host, cfg.api_key, cfg.project_id) == ("https://h.example", None, 7)


def test_legacy_yaml_without_known_keys_writes_nothing(tmp_home):
    config.LEGACY_YAML_PATH.parent.mkdir()
    config.LEGACY_YAML_PATH.write_text("other: value\n")
    config.load()
    assert not config.CONFIG_PATH.exists()


def test_unreadable_legacy_yaml_is_skipped(tmp_home, caplog):
    config.LEGACY_YAML_PATH.mkdir(parents=True)
    assert config.load().host is None
    assert "Could not migrate" in caplog.text


def test_migration_that_cannot_write_still_loads(tmp_home, monkeypatch, caplog):
    config.LEGACY_YAML_PATH.parent.mkdir()
    config.LEGACY_YAML_PATH.write_text("host: https://h.example\n")
    monkeypatch.setattr(config, "save", mock.Mock(side_effect=OSError("read-only")))
    assert config._migrate_legacy_yaml() == {"host": "https://h.example"}
    assert "Could not write migrated config: read-only" in caplog.text


@pytest.mark.parametrize("profile", ["default", "absent"])
def test_clear_keeps_other_profiles(tmp_home, profile):
    config.save(config.HopsConfig(host="https://a.example", api_key="k"))
    config.save(config.HopsConfig(host="https://b.example", api_key="k"), "work")
    config.clear(profile)
    assert config.load(profile="work").host == "https://b.example"
    assert (config.load().host is None) is (profile == "default")
    if os.name != "nt":  # Windows has no POSIX file modes.
        assert oct(config.CONFIG_PATH.stat().st_mode & 0o777) == "0o600"


def test_logout_of_a_profile_without_host(tmp_home):
    config.save(config.HopsConfig(api_key="k"))
    result = CliRunner().invoke(cli, ["logout"])
    assert result.exit_code == 0, result.output
    assert "Logged out" in result.output
    assert "from" not in result.output
    assert not config.CONFIG_PATH.exists()


@pytest.mark.parametrize("name", [None, 3, ("password",)])
def test_a_non_string_name_is_not_secret(name):
    assert redact.is_secret_name(name) is False


def test_a_config_update_waits_for_the_one_in_progress(tmp_home):
    import threading

    from hopsworks.cli import git_sync

    config.save(config.HopsConfig(host="https://a.example", api_key="k"))
    with config._locked():
        writer = threading.Thread(target=git_sync._save_prefs, kwargs={"answer": "y"})
        writer.start()
        writer.join(0.3)
        assert writer.is_alive()
        config._write_toml(
            {**config._read_toml(config.CONFIG_PATH), "work": {"host": "https://b"}}
        )
    writer.join(5)
    saved = config._read_toml(config.CONFIG_PATH)
    assert saved["default"]["host"] == "https://a.example"
    assert saved["work"] == {"host": "https://b"}
    assert saved["gitsync"] == {"answer": "y"}
    assert sorted(p.name for p in config.CONFIG_PATH.parent.iterdir()) == [".hops.toml"]


def test_a_config_lock_left_by_a_dead_writer_is_taken_over(tmp_home):
    lock = config.CONFIG_PATH.with_name(".hops.toml.lock")
    lock.touch()
    old = lock.stat().st_mtime - config._STALE_LOCK_SECONDS - 1
    os.utime(lock, (old, old))
    config.save(config.HopsConfig(host="https://a.example", api_key="k"))
    assert config.load().host == "https://a.example"
    assert not lock.exists()


def test_a_config_lock_held_too_long_is_reported(tmp_home):
    config.CONFIG_PATH.with_name(".hops.toml.lock").touch()
    with (
        pytest.raises(TimeoutError, match="held by another hops command"),
        config._locked(wait=0.1),
    ):
        pass
