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

import requests
from hopsworks_common.client.exceptions import RestAPIError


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
