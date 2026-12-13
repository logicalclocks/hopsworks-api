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
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, call

import pytest
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.core.git_provider_api import GitProviderApi


@pytest.fixture
def instance(mocker):
    instance = MagicMock()
    mocker.patch("hopsworks_common.client._get_instance", return_value=instance)
    return instance


def _refused(status):
    error = RestAPIError.__new__(RestAPIError)
    error.response = SimpleNamespace(status_code=status)
    return error


_PAIR = call(
    "DELETE",
    ["users", "git", "provider"],
    query_params={"provider": "GitHub", "host": "github.com"},
)
_HALVES = [
    call("DELETE", ["users", "secrets", "github_token_github.com"]),
    call("DELETE", ["users", "secrets", "github_username_github.com"]),
]


def test_a_provider_is_deleted_in_one_request(instance):
    GitProviderApi()._delete_provider("GitHub", "github.com")

    # The token and the user name together: a credential saved between two deletes would lose its user name.
    assert instance._send_request.call_args_list == [_PAIR]


@pytest.mark.parametrize("status", [404, 405])
def test_a_backend_without_the_route_gets_the_two_deletes(instance, status):
    instance._send_request.side_effect = [_refused(status), None, None, None, None]

    GitProviderApi()._delete_provider("GitHub", "github.com")

    assert instance._send_request.call_args_list[:3] == [_PAIR, *_HALVES]


_LEGACY = [
    call("DELETE", ["users", "secrets", "github_token"]),
    call("DELETE", ["users", "secrets", "github_username"]),
]


def test_a_backend_without_the_route_also_loses_the_default_hosts_older_names(instance):
    # Only the names from before hosts were part of them are stored: the two with the host are not there.
    instance._send_request.side_effect = [
        _refused(404),
        _refused(404),
        _refused(404),
        None,
        None,
    ]

    GitProviderApi()._delete_provider("GitHub", "GitHub.com")

    assert instance._send_request.call_args_list[3:] == _LEGACY


def test_another_host_keeps_the_default_hosts_older_names(instance):
    instance._send_request.side_effect = [_refused(404), None, None]

    GitProviderApi()._delete_provider("GitHub", "ghe.corp")

    assert len(instance._send_request.call_args_list) == 3


def test_a_backend_without_the_route_says_when_nothing_was_stored(instance):
    instance._send_request.side_effect = _refused(404)

    with pytest.raises(RestAPIError):
        GitProviderApi()._delete_provider("GitHub", "github.com")

    assert len(instance._send_request.call_args_list) == 5


def test_a_delete_that_failed_is_not_tried_in_halves(instance):
    instance._send_request.side_effect = _refused(500)

    with pytest.raises(RestAPIError):
        GitProviderApi()._delete_provider("GitHub", "github.com")

    assert instance._send_request.call_args_list == [_PAIR]


class TestGetProvider:
    @pytest.fixture
    def listed(self, mocker):
        # As the backend lists a provider saved for GitHub.com: the host in lower case.
        send = mocker.Mock(
            return_value={
                "items": [
                    {
                        "gitProvider": "GitHub",
                        "username": "jim",
                        "token": "ghp_t",
                        "host": "github.com",
                    }
                ]
            }
        )
        mocker.patch(
            "hopsworks_common.client._get_instance",
            return_value=mocker.Mock(_send_request=send),
        )
        return send

    @pytest.mark.parametrize("host", ["github.com", "GitHub.com", " GITHUB.COM ", None])
    def test_a_host_is_found_whatever_its_case(self, listed, host):
        found = GitProviderApi()._get_provider("GitHub", host=host)

        assert found is not None
        assert found.username == "jim"

    def test_another_host_is_not_found(self, listed):
        assert GitProviderApi()._get_provider("GitHub", host="ghe.corp") is None

    def test_the_token_is_kept_out_of_sight(self, listed):
        found = GitProviderApi()._get_provider("GitHub")

        assert found._token == "ghp_t"
        # No public attribute carries it.
        public = [name for name in dir(found) if not name.startswith("_")]
        assert "token" not in public
        assert all(
            getattr(found, name) != "ghp_t"
            for name in ("username", "host", "git_provider")
        )
