#
#   Copyright 2022 Logical Clocks AB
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

import json

from hopsworks_apigen import also_available_as
from hopsworks_common import client, git_provider
from hopsworks_common.client.exceptions import GitException, RestAPIError
from hopsworks_common.engine import git_engine


# The host each provider's credential is for when its secrets are named without one.
_DEFAULT_HOSTS = {
    "github": "github.com",
    "gitlab": "gitlab.com",
    "bitbucket": "bitbucket.org",
}


@also_available_as("hopsworks.core.git_provider_api.GitProviderApi")
class GitProviderApi:
    def __init__(self):
        self._git_engine = git_engine.GitEngine()

    def _get_providers(self):
        _client = client._get_instance()
        path_params = ["users", "git", "provider"]

        return git_provider.GitProvider.from_response_json(
            _client._send_request("GET", path_params)
        )

    def _get_default_configured_provider(self):
        providers = self._get_providers()
        if providers is None or len(providers) == 0:
            raise GitException("No git provider is configured")
        if len(providers) == 1:
            return providers[0].git_provider
        raise GitException(
            "Multiple git providers are configured. Set the provider keyword to specify the provider to use"
        )

    def _get_provider(self, provider: str, host: str = None):
        _client = client._get_instance()
        path_params = ["users", "git", "provider"]

        providers = git_provider.GitProvider.from_response_json(
            _client._send_request("GET", path_params)
        )
        matching = []
        for p in providers:
            # A host's case says nothing, and the backend returns it in lower case whatever was saved.
            if p.git_provider.lower() == provider.lower() and (
                host is None or (p.host or "").lower() == host.strip().lower()
            ):
                matching.append(p)
        if len(matching) == 1:
            return matching[0]
        if len(matching) > 1:
            raise GitException(
                "Multiple git providers are configured. Set the host keyword to specify the provider to use"
            )
        return None

    def _set_provider(
        self,
        provider: str,
        username: str,
        token: str,
        host: str,
        create_only: bool = False,
    ):
        _client = client._get_instance()
        path_params = ["users", "git", "provider"]
        # With createOnly the backend saves the credential only when the user has none for the provider and host, and answers 409 otherwise.
        # A backend from before the parameter ignores it and replaces the credential.
        query_params = {"createOnly": "true"} if create_only else None

        provider_config = {
            "gitProvider": provider,
            "username": username,
            "token": token,
            "host": host,
        }

        headers = {"content-type": "application/json"}
        return git_provider.GitProvider.from_response_json(
            _client._send_request(
                "POST",
                path_params,
                query_params=query_params,
                headers=headers,
                data=json.dumps(provider_config),
            )
        )

    def _get_github_login_scopes(self) -> dict:
        # What the user's github.com login may do, read from GitHub by the backend: the token never leaves it.
        return client._get_instance()._send_request(
            "GET", ["users", "git", "provider", "github", "scopes"]
        )

    def _start_github_device_login(self, scopes: list[str]) -> dict:
        # The backend asks GitHub for the device code and keeps it; the handle it returns is what the poll sends back.
        return client._get_instance()._send_request(
            "POST",
            ["users", "git", "provider", "github", "device"],
            query_params={"scopes": " ".join(scopes)},
        )

    def _poll_github_device_login(
        self, device_code: str, create_only: bool = True
    ) -> dict:
        # createOnly: a github.com credential saved while the user approves the login is kept, and the status is EXISTS.
        # Without it the login replaces the credential the account has.
        return client._get_instance()._send_request(
            "POST",
            ["users", "git", "provider", "github", "device", "token"],
            headers={"content-type": "application/json"},
            data=json.dumps({"deviceCode": device_code, "createOnly": create_only}),
        )

    def _delete_provider(self, provider: str, host: str):
        _client = client._get_instance()
        try:
            # The token and the user name in one transaction: removed by two requests, a credential saved between them loses its user name.
            _client._send_request(
                "DELETE",
                ["users", "git", "provider"],
                query_params={"provider": provider, "host": host},
            )
            return
        except RestAPIError as exc:
            # A backend from before the route answers that the path has no such method, or is not there.
            if getattr(exc.response, "status_code", None) not in (404, 405):
                raise
        prefix = provider.lower()
        names = [f"{prefix}_token_{host}", f"{prefix}_username_{host}"]
        if host.strip().lower() == _DEFAULT_HOSTS.get(prefix):
            # The provider's default host may hold its credential under the names from before hosts were part of them, which such a backend reads for it and does not remove with the others.
            names += [f"{prefix}_token", f"{prefix}_username"]
        removed, missing = 0, None
        for name in names:
            try:
                _client._send_request("DELETE", ["users", "secrets", name])
                removed += 1
            except RestAPIError as exc:
                # One name of several is expected not to be there; none of them is nothing to remove, which the caller is told.
                if getattr(exc.response, "status_code", None) != 404:
                    raise
                missing = exc
        if not removed and missing is not None:
            raise missing
