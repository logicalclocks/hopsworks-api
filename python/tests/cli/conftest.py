"""Shared fixtures for CLI tests.

The central ``mock_project`` fixture patches ``hopsworks.cli.session`` so no
test ever touches ``hopsworks.login()`` or the real SDK. Individual tests
customise the returned ``Project`` mock to shape the command's output.
"""

from __future__ import annotations

from unittest import mock

import pytest
from hopsworks.cli import config, output, session
from hopsworks.cli.commands import factory


@pytest.fixture(autouse=True)
def reset_output_mode(monkeypatch):
    """CliRunner shares one process across commands and tests."""
    monkeypatch.setattr(output, "JSON_MODE", False)


@pytest.fixture(autouse=True)
def factory_enabled():
    """Run `hops factory` commands as on a cluster with the Factory enabled; test_factory_enabled checks the check."""
    with mock.patch.object(factory, "_require_enabled"):
        yield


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
def mock_project(authed_config):
    """Yield a fake ``Project`` wired into ``session.get_project``.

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

    with (
        mock.patch.object(session, "get_project", return_value=project),
        mock.patch.object(session, "get_feature_store", return_value=fs),
        # A logged-in session has a client; these tests have none, and run as
        # if inside the cluster unless a test says otherwise.
        mock.patch("hopsworks_common.client._is_external", return_value=False),
        # No feature store is shared with the project.
        mock.patch(
            "hsfs.core.feature_store_api.FeatureStoreApi._get_all", return_value=[]
        ),
    ):
        yield project


@pytest.fixture
def fs(mock_project):
    """The feature store of `mock_project`."""
    return mock_project.get_feature_store.return_value
