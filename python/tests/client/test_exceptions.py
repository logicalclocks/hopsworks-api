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

import pickle

import pytest
import requests
from hopsworks_common.client.exceptions import RestAPIError, _ProjectLookupError


def _response(status_code: int, reason: str, body: bytes) -> requests.Response:
    response = requests.Response()
    response.status_code = status_code
    response.reason = reason
    response._content = body
    return response


class TestRestAPIError:
    def test_a_proxy_page_for_an_unavailable_server_says_to_retry(self):
        response = _response(
            503,
            "Service Temporarily Unavailable",
            b"<html><body>503 Service Temporarily Unavailable</body></html>",
        )

        error = RestAPIError("https://h/hopsworks-api/api/variables/versions", response)

        assert str(error) == (
            "The server is unavailable (url: https://h/hopsworks-api/api/variables/versions, "
            "HTTP code: 503, HTTP reason: Service Temporarily Unavailable). "
            "Retry in a few minutes, and contact your administrator if it persists."
        )
        assert "<html>" not in str(error)
        assert error.error_code is None

    def test_an_empty_answer_for_an_unavailable_server_says_to_retry(self):
        error = RestAPIError("https://h/api", _response(502, "Bad Gateway", b""))

        assert str(error).startswith("The server is unavailable")

    @pytest.mark.parametrize("status_code", [502, 503, 504])
    def test_a_plain_text_answer_keeps_its_text(self, status_code):
        response = _response(
            status_code, "Unavailable", b"model is loading: shard 3 of 5"
        )

        error = RestAPIError("https://h/v1/models/m:predict", response)

        assert "model is loading: shard 3 of 5" in str(error)
        assert f"HTTP code: {status_code}" in str(error)

    def test_a_json_error_keeps_the_server_s_messages(self):
        response = _response(
            503,
            "Service Unavailable",
            b'{"errorCode": 120001, "errorMsg": "Down", "usrMsg": "Try again"}',
        )

        error = RestAPIError("https://h/api", response)

        assert str(error).startswith("Metadata operation error: (url: https://h/api).")
        assert "error code: 120001, error msg: Down, user msg: Try again" in str(error)
        assert error.error_code == 120001
        assert error.user_message == "Try again"


class TestProjectLookupError:
    def test_it_survives_pickling_without_the_api_key(self):
        response = _response(
            403, "Forbidden", b'{"errorCode": 150068, "usrMsg": "Not a member"}'
        )
        response.request = requests.Request(
            "GET", "https://h/api", headers={"Authorization": "ApiKey my-secret-key"}
        ).prepare()
        error = _ProjectLookupError("https://h/api", response)

        pickled = pickle.dumps(error)
        copied = pickle.loads(pickled)

        assert b"my-secret-key" not in pickled
        assert str(copied) == str(error)
        assert copied.url == "https://h/api"
        assert copied.error_code == 150068
        assert copied.user_message == "Not a member"
        assert copied.response.status_code == 403
        # The error that was raised keeps its request.
        assert error.response.request is not None
