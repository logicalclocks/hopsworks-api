#
#   Copyright 2026 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#

import pytest
from hopsworks_common.client.exceptions import DataSourceException
from hsfs import storage_connector
from hsfs.core import data_source as ds
from hsfs.storage_connector import ConfluenceConnector, ConfluenceSyncJobConfig


READ_RESPONSE = {
    "type": "featurestoreConfluenceConnectorDTO",
    "id": 9,
    "name": "eng wiki",
    "featurestoreId": 67,
    "storageConnectorType": "CONFLUENCE",
    "deployment": "CLOUD",
    "baseUrl": "https://example.atlassian.net",
    "username": "sync@example.com",
    "cloudId": "c0ffee",
    "credentialsSet": True,
}

API = "hsfs.core.storage_connector_api.StorageConnectorApi"


def _connector():
    return storage_connector.StorageConnector.from_response_json(READ_RESPONSE)


def test_a_read_has_no_token():
    sc = _connector()
    assert isinstance(sc, ConfluenceConnector)
    assert (sc.deployment, sc.base_url, sc.username, sc.cloud_id) == (
        "CLOUD",
        "https://example.atlassian.net",
        "sync@example.com",
        "c0ffee",
    )
    assert sc.credentials_set is True
    assert sc._token is None


def test_an_update_sends_the_token_only_when_set_locally():
    sc = _connector()
    payload = sc.to_dict()
    assert payload["type"] == "featurestoreConfluenceConnectorDTO"
    assert (payload["deployment"], payload["baseUrl"], payload["username"]) == (
        "CLOUD",
        "https://example.atlassian.net",
        "sync@example.com",
    )
    assert "token" not in payload
    sc.set_credentials("ATATT-secret")
    assert sc.to_dict()["token"] == "ATATT-secret"
    assert "ATATT" not in repr(sc)


def test_a_service_account_sends_its_client_secret_only_when_set_locally():
    sc = storage_connector.StorageConnector.from_response_json(
        {
            **READ_RESPONSE,
            "username": None,
            "authMethod": "SERVICE_ACCOUNT_OAUTH",
            "clientId": "sa-client",
        }
    )
    assert (sc.auth_method, sc.client_id) == ("SERVICE_ACCOUNT_OAUTH", "sa-client")
    payload = sc.to_dict()
    assert (payload["authMethod"], payload["clientId"]) == (
        "SERVICE_ACCOUNT_OAUTH",
        "sa-client",
    )
    assert "clientSecret" not in payload and "token" not in payload
    sc.set_credentials("sa-secret")
    payload = sc.to_dict()
    assert payload["clientSecret"] == "sa-secret"
    assert "token" not in payload
    assert "sa-secret" not in repr(sc)


def test_get_spaces_follows_the_cursor(mocker):
    get = mocker.patch(
        f"{API}._get_confluence_spaces",
        side_effect=[
            {"items": [{"key": "ENG"}], "next": "c2"},
            {"items": [{"key": "OPS"}], "next": None},
        ],
    )
    assert [s["key"] for s in _connector().get_spaces()] == ["ENG", "OPS"]
    assert [c.args[3] for c in get.call_args_list] == [None, "c2"]
    assert get.call_args_list[0].args[:2] == (67, "eng wiki")


def test_get_spaces_stops_when_a_cursor_comes_back(mocker):
    mocker.patch(
        f"{API}._get_confluence_spaces",
        side_effect=[
            {"items": [{"key": "ENG"}], "next": "c2"},
            {"items": [{"key": "OPS"}], "next": "c3"},
            {"items": [{"key": "ENG"}], "next": "c2"},
        ],
    )
    with pytest.raises(DataSourceException, match="cursor"):
        _connector().get_spaces()


def test_sync_sends_the_spaces_and_options(mocker):
    put = mocker.patch(f"{API}._put_sync_job")
    job = mocker.patch("hopsworks_common.core.job_api.JobApi.get").return_value
    _connector().sync(
        "ENG",
        include_blog_posts=False,
        sync_mode="full_load",
        full_refresh_days=3,
        schedule="daily",
    )
    fs_id, name, service, job_name, body = put.call_args.args
    assert (fs_id, name, service, job_name) == (
        67,
        "eng wiki",
        "confluence",
        "eng_wiki_confluence_sync",
    )
    assert body == {
        "featureGroupName": None,
        "path": None,
        "spaces": ["ENG"],
        "includeBlogPosts": False,
        "includeAttachments": True,
        "syncMode": "FULL_LOAD",
        "fullRefreshDays": 3,
        "environmentName": None,
    }
    job.run.assert_called_once_with(await_termination=False)
    job.schedule.assert_called_once_with(cron_expression="0 0 0 * * ? *")


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"spaces": []}, "between 1 and 50"),
        ({"spaces": [f"S{i}" for i in range(51)]}, "between 1 and 50"),
        ({"spaces": ["ENG"], "sync_mode": "INCREMENTAL_TIMESTAMP"}, "sync_mode"),
        ({"spaces": ["ENG"], "schedule": "weekly"}, "schedule"),
    ],
)
def test_sync_refuses_bad_arguments(mocker, kwargs, message):
    put = mocker.patch(f"{API}._put_sync_job")
    with pytest.raises(ValueError, match=message):
        _connector().sync(**kwargs)
    put.assert_not_called()


def test_sync_jobs_are_read_as_configs(mocker):
    mocker.patch(
        f"{API}._get_sync_jobs",
        return_value=[
            {
                "jobName": "j",
                "featureGroupName": "eng_wiki_pages",
                "path": "Resources/confluence/eng_wiki_pages",
                "spaces": ["ENG"],
                "includeBlogPosts": True,
                "includeAttachments": False,
                "syncMode": "INCREMENTAL",
                "fullRefreshDays": 7,
                "connectorName": "eng wiki",
            }
        ],
    )
    (config,) = _connector().list_sync_jobs()
    assert isinstance(config, ConfluenceSyncJobConfig)
    assert (config.spaces, config.include_attachments, config.full_refresh_days) == (
        ["ENG"],
        False,
        7,
    )


def test_get_and_delete_sync_job(mocker):
    get = mocker.patch(
        f"{API}._get_sync_job_config",
        return_value={"jobName": "j", "featureGroupName": "f", "path": "p"},
    )
    delete = mocker.patch(f"{API}._delete_sync_job_config")
    sc = _connector()
    assert sc.get_sync_job("j").job_name == "j"
    sc.delete_sync_job("j")
    get.assert_called_once_with(67, "eng wiki", "confluence", "j")
    delete.assert_called_once_with(67, "eng wiki", "confluence", "j")


def test_access_asks_the_backend(mocker):
    access = mocker.patch(
        f"{API}._get_confluence_access",
        return_value={
            "authorization": "Basic x",
            "apiBaseUrl": "https://example.atlassian.net",
        },
    )
    assert _connector()._access()["apiBaseUrl"] == "https://example.atlassian.net"
    access.assert_called_once_with(67, "eng wiki")


@pytest.mark.parametrize("method", ["get_databases", "get_tables"])
def test_browsing_is_refused(method):
    with pytest.raises(ValueError):
        getattr(_connector(), method)()


def test_a_data_source_syncs_through_the_confluence_connector(mocker):
    sc = _connector()
    sync = mocker.patch.object(ConfluenceConnector, "sync", return_value="job")
    assert ds.DataSource(storage_connector=sc).sync(spaces=["ENG"]) == "job"
    sync.assert_called_once_with(spaces=["ENG"])


def test_a_data_source_of_another_type_is_not_synced():
    sc = storage_connector.StorageConnector.from_response_json(
        {
            "type": "featurestoreS3ConnectorDTO",
            "id": 1,
            "name": "s3",
            "featurestoreId": 67,
            "storageConnectorType": "S3",
        }
    )
    with pytest.raises(ValueError, match="Gmail, Outlook and Confluence"):
        ds.DataSource(storage_connector=sc).sync()
