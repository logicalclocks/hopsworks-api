"""Shared fixtures for CLI tests.

The central ``mock_project`` fixture patches ``hopsworks.cli.session`` so no
test ever touches ``hopsworks.login()`` or the real SDK. Individual tests
customise the returned ``Project`` mock to shape the command's output.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from unittest import mock

import pytest
from hopsworks.cli import agents, config, output, system_doc
from hopsworks.cli.commands import factory


def _is_agent(args) -> bool:
    return (
        isinstance(args, (list, tuple))
        and bool(args)
        and Path(str(args[0])).name in agents.AGENTS
    )


@pytest.fixture(autouse=True)
def agents_started(monkeypatch):
    """The agents a test starts, recorded instead of run: no test ever starts a real Claude Code or GitHub Copilot.

    Each is `(argv, env, lease)`, the lease being the one on the directory it
    started in, taken while it ran. One run as a child (a leased start) exits 0
    at once; one exec'd (an unleased start, a draft) ends the command as an exec
    would, with SystemExit(0). A test that patches `subprocess.run` or
    `os.execvpe` itself replaces this, and a capture of `subprocess.run` it makes
    first (to pass other commands through) still records agents.
    """
    started = []
    run = subprocess.run
    # A launch changes into the system's directory before it starts the agent.
    # monkeypatch restores the directory of its first chdir, so that is this one.
    monkeypatch.chdir(os.getcwd())

    def child(args, *rest, **kwargs):
        if not _is_agent(args):
            return run(args, *rest, **kwargs)
        started.append((list(args), kwargs.get("env"), system_doc.lease(Path.cwd())))
        return subprocess.CompletedProcess(args, 0)

    def execvpe(file, args, env):
        if not _is_agent(args):
            raise AssertionError(f"a test exec'd {args}, which would replace pytest")
        started.append((list(args), env, system_doc.lease(Path.cwd())))
        raise SystemExit(0)

    monkeypatch.setattr(subprocess, "run", child)
    monkeypatch.setattr(os, "execvpe", execvpe)
    return started


@pytest.fixture(autouse=True)
def outside_a_terminal(monkeypatch):
    """No test runs as inside a Hopsworks Terminal unless it sets the variable: a build started in one extends the real Terminal session."""
    monkeypatch.delenv("TERMINAL_SHARED_SECRET", raising=False)


@pytest.fixture(autouse=True)
def reset_output_mode(monkeypatch):
    """CliRunner shares one process across commands and tests."""
    monkeypatch.setattr(output, "JSON_MODE", False)


@pytest.fixture(autouse=True)
def factory_enabled(monkeypatch):
    """Run `hops factory` commands as on a cluster with the Factory enabled; test_factory_enabled checks the check."""
    monkeypatch.setattr(factory, "_require_enabled", mock.MagicMock())


@pytest.fixture(autouse=True)
def data_owner_for_semantic_access(monkeypatch):
    """Run `hops factory run` as a Data owner, whom a factory whose app has semantic access needs; test_factory_run_paths checks the check."""
    monkeypatch.setattr(factory, "_check_semantic_access", mock.MagicMock())


@pytest.fixture(autouse=True)
def copilot_signed_in(monkeypatch):
    """Start GitHub Copilot as a signed-in Terminal does, whatever `gh` on this machine says; test_agents checks the check."""
    signed_in = mock.MagicMock(return_value=True)
    monkeypatch.setattr(agents, "copilot_signed_in", signed_in)


@pytest.fixture
def tmp_home(tmp_path, monkeypatch):
    """Redirect HOME and env vars so config operations are hermetic."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(config, "CONFIG_PATH", tmp_path / ".hops.toml")
    monkeypatch.setattr(config, "LEGACY_YAML_PATH", tmp_path / ".hops" / "config")
    for key in (
        "HOPSWORKS_HOST",
        "HOPSWORKS_API_KEY",
        "HOPSWORKS_PROJECT",
        "HOPSWORKS_PROJECT_ID",
        "HOPSWORKS_HOSTNAME_VERIFICATION",
        "HOPSWORKS_PORT",
        "REST_ENDPOINT",
        "PROJECT_NAME",
        "SECRETS_DIR",
    ):
        monkeypatch.delenv(key, raising=False)
    return tmp_path


@pytest.fixture
def authed_config(tmp_home):
    """Persist a valid-looking config so ``session.require_auth`` passes."""
    config.save(
        config.HopsConfig(
            host="https://c.app.hopsworks.ai",
            api_key="AAA.BBB",
            project="demo",
        )
    )
    return config.load()


@pytest.fixture
def mock_project(authed_config, monkeypatch):
    """Return a fake ``Project`` wired into ``session.get_project``.

    Tests can reach into the returned mock to set return values on feature
    store, job api, model registry, and model serving before invoking the
    CLI with ``CliRunner``.
    """
    project = mock.MagicMock(name="Project")
    project.name = "demo"
    project.id = 119

    fs = mock.MagicMock(name="FeatureStore")
    fs.id = 67
    fs.name = "demo_featurestore"
    project.get_feature_store.return_value = fs

    # The CLI resolves an omitted version through the list of a name's versions, so
    # a test that shapes the single-version getter gets the same object, or error,
    # there. A listing without a name keeps the list's own return value.
    def versions_of(getter):
        def listed(name=None, *args, **kwargs):
            if name is None:
                return mock.DEFAULT
            return [item for item in [getter(name)] if item is not None]

        return listed

    fs._get_feature_group_in_store.side_effect = lambda name, version: (
        fs.get_feature_group(name, version=version)
    )
    fs.get_feature_groups.side_effect = versions_of(fs.get_feature_group)
    fs.get_feature_views.side_effect = versions_of(fs.get_feature_view)

    for target, value in {
        "hopsworks.cli.session.get_project": project,
        "hopsworks.cli.session.get_feature_store": fs,
        # A logged-in session has a client; these tests have none, and run as
        # if inside the cluster unless a test says otherwise.
        "hopsworks_common.client._is_external": False,
        # No feature store is shared with the project.
        "hsfs.core.feature_store_api.FeatureStoreApi._get_all": [],
    }.items():
        monkeypatch.setattr(target, mock.MagicMock(return_value=value))
    return project


@pytest.fixture
def fs(mock_project):
    """The feature store of `mock_project`."""
    return mock_project.get_feature_store.return_value
