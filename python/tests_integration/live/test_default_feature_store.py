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
r"""Live check: `get_feature_store()` with no name opens the project's own store, as the backend names it.

Not part of the unit suite (`pytest tests`). Run from the python directory:

    HOPSWORKS_LIVE_HOST=<host or url> HOPSWORKS_LIVE_KEY_FILE=<API key file> \
        HOPSWORKS_LIVE_PROJECT=<project display name> \
        pytest tests_integration/live/test_default_feature_store.py

The project must have a store whose name is not `<display name>_featurestore`, as on a cluster that
creates projects under generated names, and a store shared with it from another project, if any,
must not be picked. The test logs in from outside the cluster by display name, as a laptop script
does, and reads nothing else. A missing environment variable or an unreachable cluster fails the
run: there is no skip.
"""

import os
import urllib.parse

import hopsworks
import pytest
import requests
import urllib3


def _required_env(name):
    value = os.environ.get(name)
    if not value:
        pytest.fail(
            f"{name} is not set: the live lane needs it, see the module docstring."
        )
    return value


def test_the_default_store_is_the_one_the_backend_lists_for_the_project(tmp_path):
    host_value = _required_env("HOPSWORKS_LIVE_HOST").strip()
    host = urllib.parse.urlparse(host_value).hostname or host_value
    with open(_required_env("HOPSWORKS_LIVE_KEY_FILE")) as f:
        api_key = f.read().strip()
    display_name = _required_env("HOPSWORKS_LIVE_PROJECT")

    # The backend's own list, read without the SDK.
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    headers = {"Authorization": f"ApiKey {api_key}"}
    base = f"https://{host}/hopsworks-api/api"
    project_id = requests.get(
        f"{base}/project/getProjectInfo/{display_name}", headers=headers, verify=False
    ).json()["projectId"]
    listed = requests.get(
        f"{base}/project/{project_id}/featurestores", headers=headers, verify=False
    ).json()
    own = [s["featurestoreName"] for s in listed if s["projectId"] == project_id]
    assert len(own) == 1, listed
    assert own[0] != f"{display_name.lower()}_featurestore", (
        "precondition: the project's store must not be named after its display name"
    )

    project = hopsworks.login(
        host=host,
        port=443,
        project=display_name,
        api_key_value=api_key,
        hostname_verification=False,
        cert_folder=str(tmp_path),
        engine="python",
    )
    fs = project.get_feature_store()

    assert fs.name == own[0]
    assert fs.project_id == project_id
    assert fs.id == project.get_feature_store(own[0]).id
