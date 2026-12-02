"""``hops project list`` shows every membership, not just the active project.

The previous implementation feature-detected a ``hopsworks.get_project_api``
function that does not exist and fell back to the logged-in project, so the
table always had exactly one row.
"""

from __future__ import annotations

import json
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli import auth, config
from hopsworks.cli.main import cli


TEAMS = [
    {"project": {"id": 124, "name": "linda"}, "teamRole": "Data owner"},
    {"project": {"id": 119, "name": "demo"}, "teamRole": "Data owner"},
    {"project": {"id": 136, "name": "Shared"}, "teamRole": "Data scientist"},
]


def _run_list(teams, *options):
    with mock.patch(
        "hopsworks_common.connection.Connection", autospec=True
    ) as connection:
        api = mock.Mock()
        connection.return_value._project_api = api
        api._get_project_teams.return_value = teams
        result = CliRunner().invoke(cli, [*options, "project", "list"])
        api._get_project_teams.assert_called_once_with()
        api._get_project.assert_not_called()
        connection.return_value._close.assert_called_once_with()
    return result


def test_project_list_shows_every_membership_sorted_with_active_marked(authed_config):
    result = _run_list(TEAMS)

    assert result.exit_code == 0, result.output
    lines = [
        line for line in result.output.splitlines() if line and not line.startswith("-")
    ]
    assert lines[0].split() == ["ID", "NAME", "ROLE", "ACTIVE"]
    assert [line.split()[1] for line in lines[1:]] == ["demo", "linda", "Shared"]
    assert lines[1].split() == ["119", "demo", "Data", "owner", "*"]
    assert lines[2].split() == ["124", "linda", "Data", "owner"]
    assert "Data scientist" in result.output


def test_project_list_json_keeps_name_clean_and_flags_active(authed_config):
    result = _run_list(TEAMS, "--json")

    assert result.exit_code == 0, result.output
    assert '"NAME": "demo"' in result.output
    assert '"NAME": "demo *"' not in result.output
    assert '"ID": 124' in result.output
    assert '"ROLE": "Data scientist"' in result.output
    assert result.output.count('"ACTIVE": "*"') == 1


def test_project_list_with_no_memberships_prints_only_the_header(authed_config):
    result = _run_list([])

    assert result.exit_code == 0, result.output
    assert "ID" in result.output and "demo" not in result.output


def _use_project(send_request):
    """Run `hops project use demo` with the SDK login and REST client mocked out."""
    project = mock.MagicMock()
    project.name = "demo"
    project.id = 119
    fake_client = mock.Mock()
    fake_client._project_id = 119
    fake_client._send_request = send_request
    with (
        mock.patch.object(auth, "login", return_value=project),
        mock.patch("hopsworks_common.client._get_instance", return_value=fake_client),
    ):
        result = CliRunner().invoke(cli, ["project", "use", "demo"])
    return result, project, fake_client


def test_project_use_reads_the_feature_store_id_over_rest(authed_config):
    """Building a FeatureStore imports hsfs (~3s); the id comes from the response."""
    result, project, fake_client = _use_project(
        mock.Mock(return_value={"featurestoreId": 67})
    )

    assert result.exit_code == 0, result.output
    project.get_feature_store.assert_not_called()
    assert fake_client._send_request.call_args.args[0] == "GET"
    assert fake_client._send_request.call_args.args[1] == [
        "project",
        119,
        "featurestores",
        "demo_featurestore",
    ]
    assert config.load().feature_store_id == 67


def test_project_use_survives_a_project_without_a_feature_store(authed_config):
    result, _, _ = _use_project(mock.Mock(side_effect=RuntimeError("no feature store")))

    assert result.exit_code == 0, result.output
    assert config.load().feature_store_id is None
    assert config.load().project == "demo"


@pytest.mark.parametrize("membership_status", [200, 503])
def test_multimembership_list_needs_no_active_project(
    tmp_home, monkeypatch, membership_status
):
    cfg = config.HopsConfig(host="https://cluster.example:8443", api_key="fixture")
    config.save(cfg)
    monkeypatch.setenv("HOPSWORKS_TRUST_STORE_PATH", "/fixture/ca.pem")
    from urllib.parse import urlsplit

    import requests
    from hopsworks_common import client, connection
    from hsfs import engine
    from hsfs.core import arrow_flight_client

    # Connection.close() clears process-wide SDK state. Give this connection
    # its own state so closing it cannot disconnect another test's engine.
    monkeypatch.setattr(client, "_client", None)
    monkeypatch.setattr(connection, "_hsfs_engine_type", None, raising=False)
    monkeypatch.setattr(engine, "_engine", None)
    monkeypatch.setattr(engine, "_engine_type", None)
    monkeypatch.setattr(arrow_flight_client, "_arrow_flight_instance", None)

    sent = []

    def respond(session, prepared, **options):
        assert options["verify"] == "/fixture/ca.pem"
        assert prepared.headers["Authorization"] == "ApiKey fixture"
        url = urlsplit(prepared.url)
        assert url.netloc == "cluster.example:8443"
        sent.append((prepared.method, url.path))
        if url.path.endswith("/variables/versions"):
            body = [{"software": "hopsworks", "version": "5.3.0"}]
        else:
            assert url.path.endswith("/api/project")
            body = (
                TEAMS
                if membership_status == 200
                else {"errorMsg": "membership lookup failed"}
            )
        response = requests.Response()
        response.status_code = (
            membership_status if url.path.endswith("/api/project") else 200
        )
        response._content = json.dumps(body).encode()
        return response

    monkeypatch.setattr(requests.Session, "send", respond)
    result = CliRunner().invoke(
        cli, ["--verify", "--json", "project", "list"], input=""
    )
    if membership_status == 200:
        assert result.exit_code == 0, result.output
        assert [row["NAME"] for row in json.loads(result.stdout)] == [
            "demo",
            "linda",
            "Shared",
        ]
    else:
        assert result.exit_code != 0 and "membership lookup failed" in result.output
    assert sent == [
        ("GET", "/hopsworks-api/api/variables/versions"),
        ("GET", "/hopsworks-api/api/project"),
    ]
    assert client._client is None
    assert config.load().project is None


def test_in_pod_project_override_checks_the_connected_project(tmp_home, monkeypatch):
    monkeypatch.setenv("REST_ENDPOINT", "https://cluster.example/hopsworks-api/api")
    monkeypatch.setenv("SECRETS_DIR", str(tmp_home))
    monkeypatch.setenv("PROJECT_NAME", "mounted")
    connected = mock.Mock()
    connected.name = "mounted"
    monkeypatch.setattr("hopsworks.login", lambda **kwargs: connected)
    result = CliRunner().invoke(cli, ["--project", "requested", "job", "list"])
    assert (
        result.exit_code != 0
        and "requested" in result.output
        and "mounted" in result.output
    )
    connected.get_job_api.assert_not_called()
