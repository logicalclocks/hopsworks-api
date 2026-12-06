"""The shared session helpers log in once per invocation and cache what they resolve."""

from __future__ import annotations

from unittest import mock

import click
import pytest
from hopsworks.cli import config, session
from hopsworks.project import Project
from hsfs.core.feature_store_api import FeatureStoreApi
from hsfs.feature_store import FeatureStore


def _ctx(obj=None) -> click.Context:
    return click.Context(click.Command("hops"), obj=obj)


def _store(fs_id: int) -> FeatureStore:
    store = mock.Mock(spec=FeatureStore)
    store.id = fs_id
    return store


@pytest.fixture
def logins(authed_config, monkeypatch):
    """Record every SDK login and answer with one project."""
    project = mock.Mock(spec=Project)
    calls = []

    def login(**kwargs):
        calls.append(kwargs)
        return project

    monkeypatch.setattr(session.auth, "login", login)
    return project, calls


def test_get_config_loads_and_caches_the_config_when_the_root_did_not(authed_config):
    ctx = _ctx()
    cfg = session.get_config(ctx)
    assert cfg.host == "https://c.app.hopsworks.ai"
    assert ctx.obj["config"] is cfg
    assert session.get_config(ctx) is cfg


def test_require_auth_refuses_without_credentials(tmp_home):
    with pytest.raises(click.ClickException, match="hops setup"):
        session.require_auth(_ctx())


def test_get_project_logs_in_once_with_the_resolved_config(logins):
    project, calls = logins
    ctx = _ctx()
    assert session.get_project(ctx) is project
    assert session.get_project(ctx) is project
    assert calls == [
        {
            "host": "https://c.app.hopsworks.ai",
            "api_key_value": "AAA.BBB",
            "project": "demo",
            "internal": False,
            "hostname_verification": False,
        }
    ]


def test_get_project_passes_an_empty_host_when_none_is_configured(
    tmp_home, monkeypatch
):
    calls = []
    monkeypatch.setattr(session.auth, "login", lambda **kw: calls.append(kw))
    cfg = config.HopsConfig(api_key="AAA.BBB", internal=True)
    monkeypatch.setattr(cfg, "is_authenticated", lambda: True)
    session.get_project(_ctx({"config": cfg}))
    assert calls[0]["host"] == ""
    assert calls[0]["internal"] is True


def test_get_project_turns_a_login_error_into_a_clean_message(
    authed_config, monkeypatch
):
    def login(**kwargs):
        raise RuntimeError("401 unauthorized")

    monkeypatch.setattr(session.auth, "login", login)
    with pytest.raises(click.ClickException, match="Login failed: 401 unauthorized"):
        session.get_project(_ctx())


def test_get_feature_store_reads_the_store_once(logins):
    project, _ = logins
    own = _store(1)
    project.get_feature_store.return_value = own
    ctx = _ctx()
    assert session.get_feature_store(ctx) is own
    assert session.get_feature_store(ctx) is own
    project.get_feature_store.assert_called_once_with()


def test_accessible_feature_stores_put_the_own_store_first_without_duplicates(
    logins, monkeypatch
):
    project, _ = logins
    own, shared = _store(1), _store(2)
    project.get_feature_store.return_value = own
    listed = []

    def get_all(self):
        listed.append(True)
        return [shared, _store(1)]

    monkeypatch.setattr(FeatureStoreApi, "_get_all", get_all)
    ctx = _ctx()
    assert session.get_accessible_feature_stores(ctx) == [own, shared]
    assert session.get_accessible_feature_stores(ctx) == [own, shared]
    assert listed == [True]


def test_accessible_feature_stores_degrade_to_the_own_store_when_listing_fails(
    logins, monkeypatch
):
    project, _ = logins
    own = _store(1)
    project.get_feature_store.return_value = own

    def fail(self):
        raise RuntimeError("403")

    monkeypatch.setattr(FeatureStoreApi, "_get_all", fail)
    assert session.get_accessible_feature_stores(_ctx()) == [own]
