"""The terminal API reads the session and mints a proxy token through the REST client."""

import pytest
from hopsworks.cli import terminal_api
from hopsworks_common import client


class _Client:
    def __init__(self, reply):
        self.reply = reply
        self.calls = []

    def _send_request(self, method, path, **kwargs):
        self.calls.append((method, path, kwargs))
        return self.reply


@pytest.fixture
def fake_client(monkeypatch):
    def install(reply):
        fake = _Client(reply)
        monkeypatch.setattr(client, "_get_instance", lambda: fake)
        return fake

    return install


def test_proxy_token_is_minted_with_a_post_and_returned_bare(fake_client):
    fake = fake_client({"token": "signed.jwt"})
    assert terminal_api.get_proxy_token(7) == "signed.jwt"
    assert fake.calls == [("POST", ["project", 7, "terminal", "proxy-token"], {})]


@pytest.mark.parametrize("reply", [{"sessionId": "s", "running": True}, None])
def test_get_session_returns_the_descriptor_as_the_backend_sent_it(fake_client, reply):
    fake = fake_client(reply)
    assert terminal_api.get_session(7) == reply
    assert fake.calls == [("GET", ["project", 7, "terminal", "session"], {})]
