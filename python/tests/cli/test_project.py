"""``hops project list`` shows every membership, not just the active project.

The previous implementation feature-detected a ``hopsworks.get_project_api``
function that does not exist and fell back to the logged-in project, so the
table always had exactly one row.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest import mock
from urllib.parse import urlsplit

import pytest
import requests
from click.testing import CliRunner
from hopsworks.cli import auth, config
from hopsworks.cli.main import cli
from hopsworks_common import client, connection
from hsfs import engine
from hsfs.core import arrow_flight_client

from tests.cli.helpers import enter_pod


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


@pytest.fixture
def fake_cluster(tmp_home, monkeypatch):
    """A saved login to a cluster that lists the user's projects by `memberships`, a status and a body.

    The cluster records each request it is sent, as a method and a path.
    """
    config.save(
        config.HopsConfig(host="https://cluster.example:8443", api_key="fixture")
    )
    monkeypatch.setenv("HOPSWORKS_TRUST_STORE_PATH", "/fixture/ca.pem")
    # Connection.close() clears process-wide SDK state.
    # Give this connection its own state so closing it cannot disconnect another test's engine.
    monkeypatch.setattr(client, "_client", None)
    monkeypatch.setattr(connection, "_hsfs_engine_type", None, raising=False)
    monkeypatch.setattr(engine, "_engine", None)
    monkeypatch.setattr(engine, "_engine_type", None)
    monkeypatch.setattr(arrow_flight_client, "_arrow_flight_instance", None)
    cluster = SimpleNamespace(sent=[], memberships=(200, TEAMS))

    def respond(session, prepared, **options):
        assert options["verify"] == "/fixture/ca.pem"
        assert prepared.headers["Authorization"] == "ApiKey fixture"
        url = urlsplit(prepared.url)
        assert url.netloc == "cluster.example:8443"
        cluster.sent.append((prepared.method, url.path))
        if url.path.endswith("/variables/versions"):
            status, body = 200, [{"software": "hopsworks", "version": "5.3.0"}]
        else:
            assert url.path.endswith("/api/project")
            status, body = cluster.memberships
        response = requests.Response()
        response.status_code = status
        response._content = json.dumps(body).encode()
        return response

    monkeypatch.setattr(requests.Session, "send", respond)
    return cluster


def _list_projects():
    return CliRunner().invoke(cli, ["--verify", "--json", "project", "list"], input="")


def _assert_listed_without_a_project(cluster) -> None:
    """Assert the listing asked only for the version and the memberships, and left no client or project behind."""
    assert cluster.sent == [
        ("GET", "/hopsworks-api/api/variables/versions"),
        ("GET", "/hopsworks-api/api/project"),
    ]
    assert client._client is None
    assert config.load().project is None


def test_multimembership_list_needs_no_active_project(fake_cluster):
    result = _list_projects()
    assert result.exit_code == 0, result.output
    names = [row["NAME"] for row in json.loads(result.stdout)]
    assert names == ["demo", "linda", "Shared"]
    _assert_listed_without_a_project(fake_cluster)


def test_a_failed_membership_list_reports_the_cluster_error(fake_cluster):
    fake_cluster.memberships = (503, {"errorMsg": "membership lookup failed"})
    result = _list_projects()
    assert result.exit_code != 0
    assert "membership lookup failed" in result.output
    _assert_listed_without_a_project(fake_cluster)


def test_in_pod_project_override_checks_the_connected_project(tmp_home, monkeypatch):
    endpoint = "https://cluster.example/hopsworks-api/api"
    enter_pod(monkeypatch, tmp_home, endpoint, project="mounted")
    connected = mock.Mock()
    connected.name = "mounted"
    monkeypatch.setattr("hopsworks.login", lambda **kwargs: connected)
    result = CliRunner().invoke(cli, ["--project", "requested", "job", "list"])
    assert result.exit_code != 0
    assert "requested" in result.output
    assert "mounted" in result.output
    connected.get_job_api.assert_not_called()


# GET /project/{id}/quotas as a cluster answered it (minihops, 2026-11-30), with a 10 GiB project
# directory beside 500 GiB of online disk.
STORAGE = {
    "hdfsUsage": 3.25,
    "hdfsQuota": 10.0,
    "featurestoreUsage": 0.0,
    "featurestoreQuota": 10.0,
    "ronDb": {
        "inMemorySizeMB": 1024,
        "diskSpaceSizeGB": 500,
        "quotaSet": True,
        "inMemoryUsageMB": 1.0435791,
        "diskSpaceUsageGB": 499.5,
    },
}


def _run_info(storage):
    from hopsworks_common.core import rest

    def send(method, path):
        assert (method, path) == ("GET", ["quotas"])
        if isinstance(storage, Exception):
            raise storage
        return storage

    fake_client = mock.Mock()
    fake_client._project_id = 119
    fake_client._send_request.return_value = {"featurestoreId": 67}
    with (
        mock.patch.object(auth, "login", return_value=mock.MagicMock(name="Project")),
        mock.patch("hopsworks_common.client._get_instance", return_value=fake_client),
        mock.patch.object(rest, "_send_request", side_effect=send),
        mock.patch.object(rest, "_project_path", side_effect=lambda *p: list(p)),
    ):
        return CliRunner().invoke(cli, ["project", "info"])


def _info_rows(output):
    import re

    cells = (
        re.split(r"\s{2,}", line.strip(), maxsplit=1) for line in output.splitlines()
    )
    return {c[0]: c[1] for c in cells if len(c) == 2}


def test_project_info_shows_the_storage_quotas_and_their_use(authed_config):
    result = _run_info(STORAGE)
    assert result.exit_code == 0, result.output
    rows = _info_rows(result.output)
    assert rows["Project files"] == "3.25 of 10 GiB used"
    assert rows["Feature store files"] == "0 of 10 GiB used"
    assert rows["Online store memory"] == "1.04 of 1024 MiB used"
    assert rows["Online store disk"] == "499.5 of 500 GiB used"


def test_project_info_says_no_quota_for_an_unlimited_directory(authed_config):
    result = _run_info({"hdfsUsage": 2.0, "hdfsQuota": -1.0, "featurestoreQuota": -1.0})
    assert result.exit_code == 0, result.output
    rows = _info_rows(result.output)
    assert rows["Project files"] == "2 GiB used, no quota"
    # Hopsworks sends no usage for a directory with no quota: it is not read as 0.
    assert rows["Feature store files"] == "use unavailable, no quota"
    assert "Online store disk" not in rows


def test_project_info_says_no_quota_for_an_online_size_of_zero(authed_config):
    memory_only = dict(
        STORAGE, ronDb=dict(STORAGE["ronDb"], diskSpaceSizeGB=0, diskSpaceUsageGB=0.0)
    )
    result = _run_info(memory_only)
    assert result.exit_code == 0, result.output
    assert _info_rows(result.output)["Online store disk"] == "0 GiB used, no quota"


def test_project_info_says_unavailable_for_a_storage_value_hopsworks_left_out(
    authed_config,
):
    result = _run_info({"featurestoreUsage": 0.0, "featurestoreQuota": 10.0})
    assert result.exit_code == 0, result.output
    rows = _info_rows(result.output)
    assert rows["Project files"] == "unavailable"
    assert rows["Feature store files"] == "0 of 10 GiB used"


def test_project_info_says_storage_unavailable_when_the_quotas_cannot_be_read(
    authed_config,
):
    result = _run_info(RuntimeError("503"))
    assert result.exit_code == 0, result.output
    rows = _info_rows(result.output)
    assert rows["Storage quota"] == "unavailable"
    assert "Project files" not in rows
    assert rows["Project ID"]


def test_project_info_says_unavailable_for_an_online_value_hopsworks_left_out(
    authed_config,
):
    partial = dict(
        STORAGE,
        ronDb={"inMemorySizeMB": 1024, "diskSpaceUsageGB": 2.5, "quotaSet": True},
    )
    result = _run_info(partial)
    assert result.exit_code == 0, result.output
    rows = _info_rows(result.output)
    assert rows["Online store memory"] == "use unavailable, quota 1024 MiB"
    assert rows["Online store disk"] == "unavailable"


def test_project_info_says_no_quota_for_an_online_store_without_one(authed_config):
    # GET /project/{id}/quotas on minihops 2026-12-21: usage only, quotaSet false.
    unset = dict(
        STORAGE,
        ronDb={"quotaSet": False, "inMemoryUsageMB": 1.81, "diskSpaceUsageGB": 0.01},
    )
    result = _run_info(unset)
    assert result.exit_code == 0, result.output
    rows = _info_rows(result.output)
    assert rows["Online store memory"] == "1.81 MiB used, no quota"
    assert rows["Online store disk"] == "0.01 GiB used, no quota"
