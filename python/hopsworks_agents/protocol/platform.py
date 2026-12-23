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
"""The agent's own line back to Hopsworks.

A deployment runs with the platform's address and a credential of its own in
the environment (``REST_ENDPOINT``, ``HOPSWORKS_PROJECT_ID``, ``DEPLOYMENT_ID``,
and the key the hopsworks client reads), which is how an agent reaches the
feature store from inside the cluster. This module uses the same to relay what
only the agent's callers know: an end user's verdict on a turn, posted to the
agent by a chat UI that has the gateway and nothing else.

Everything is imported lazily and only on the feedback route, so an agent that
never receives feedback never loads the hopsworks client.
"""

from __future__ import annotations

import json
import os
from typing import Any

from hopsworks_apigen import public

from .models import AgentError


class PlatformClient:
    """Hopsworks as the deployment sees it, through the process's live client."""

    @property
    def configured(self) -> bool:
        return bool(os.environ.get("REST_ENDPOINT")) and bool(self.deployment_id)

    @property
    def deployment_id(self) -> str:
        return os.environ.get("DEPLOYMENT_ID", "")

    @property
    def project_id(self) -> str:
        return os.environ.get("HOPSWORKS_PROJECT_ID") or os.environ.get(
            "PROJECT_ID", ""
        )

    #: How long to keep trying a trace the platform has not stored yet, in
    #: seconds between attempts. A verdict given as the reply lands beats its
    #: own trace there: the turn span closes after memory finalisation, and
    #: the sidecar batches before writing. The platform answers 404 until
    #: then, which is "not yet", not "no".
    TRACE_WAIT_S = (0.5, 1.0, 2.0, 4.0)

    @public
    def post_feedback(self, trace_id: str, body: dict[str, Any]) -> dict[str, Any]:
        """Record a verdict on one of this deployment's traces; the platform's row comes back.

        Waits out a trace still on its way. Any other refusal is returned to
        the caller immediately, and a trace that never arrives fails as it did
        before -- with the platform's own message.
        """
        import time  # noqa: PLC0415 -- only on this path

        for delay in (*self.TRACE_WAIT_S, None):
            try:
                return self._request(
                    "POST",
                    [
                        "otel",
                        "servings",
                        self.deployment_id,
                        "traces",
                        trace_id,
                        "feedback",
                    ],
                    body,
                )
            except AgentError as err:
                if err.status_code != 404 or delay is None:
                    raise
                time.sleep(delay)
        raise AssertionError("unreachable")  # pragma: no cover

    @public
    def latest_trace_id(self, conversation_id: str) -> str | None:
        """The newest trace of a conversation, as the platform recorded it."""
        rows = self._request(
            "GET",
            [
                "otel",
                "servings",
                self.deployment_id,
                "traces",
                "sessions",
                conversation_id,
            ],
            None,
            params={"limit": 1},
        )
        items = rows.get("items") if isinstance(rows, dict) else rows
        if not items:
            return None
        newest = max(items, key=lambda row: int(row.get("startTimeNs") or 0))
        return newest.get("traceId") or None

    # ── plumbing ────────────────────────────────────────────────────────────

    def _connect(self) -> Any:
        """The process's live Hopsworks client, connected as the deployment when there is none.

        Asked for on every call, never kept: each ``hopsworks.login()`` in the process (managed memory and the vector store make one) stops the client it replaces.
        A client kept from an earlier call, such as signing the card at startup, was then a stopped one, and every relayed verdict after it failed with a bare 500.
        """
        if not self.configured:
            raise AgentError(
                "this agent is not running as a Hopsworks deployment, so it has nowhere "
                "to record feedback",
                code="platform_unavailable",
                status_code=503,
            )
        from hopsworks_common import client as hopsworks_client  # noqa: PLC0415

        try:
            current = hopsworks_client._get_instance()
        except Exception:  # noqa: BLE001 -- nothing connected yet
            current = None
        if current is None or not getattr(current, "_connected", False):
            # _init, not init: the in-cluster client is built from the pod's
            # own material, and the name it is built under is private. An
            # agent process has nothing connected until something asks the
            # platform for the first time, so this is the path every relayed
            # verdict takes -- and the wrong name made all of them a 500.
            hopsworks_client._init("hopsworks")
            current = hopsworks_client._get_instance()
        return current

    def _post_as_deployment(self, url: str, body: dict[str, Any]) -> Any:
        """POST to the platform as the deployment itself, with its own workload key.

        The client connected for the agent may act as the user who started the
        deployment; a call the platform allows only to the deployment (signing
        its card) is made with ``SERVING_API_KEY`` instead, to the URL the
        platform gave, verified against the cluster's certificate authority.

        Raises:
            AgentError: The deployment has no key, or the platform refused.
        """
        import requests  # noqa: PLC0415

        key = os.environ.get("SERVING_API_KEY")
        if not key:
            raise AgentError(
                "this deployment has no workload key to call the platform with",
                code="platform_unavailable",
                status_code=503,
            )
        verify = getattr(self._connect(), "_verify", True)
        response = requests.post(
            url,
            json=body,
            headers={"Authorization": f"ApiKey {key}"},
            verify=verify,
            timeout=30,
        )
        if response.status_code >= 400:
            raise AgentError(
                _message(response),
                code="platform_refused",
                status_code=response.status_code,
            )
        return response.json()

    def _request(
        self,
        method: str,
        segments: list[str],
        body: dict[str, Any] | None,
        *,
        params: dict[str, Any] | None = None,
    ) -> Any:
        from hopsworks_common.client.exceptions import RestAPIError  # noqa: PLC0415

        client = self._connect()
        try:
            return client._send_request(
                method,
                ["project", self.project_id, *segments],
                query_params=params,
                headers={"content-type": "application/json"}
                if body is not None
                else None,
                data=None if body is None else json.dumps(body),
                timeout=30,
            )
        except RestAPIError as err:
            response = err.response
            message = _message(response)
            status = response.status_code if response is not None else 502
            raise AgentError(
                message,
                code="platform_refused",
                status_code=status if status >= 400 else 502,
            ) from err


def _message(response: Any) -> str:
    try:
        body = response.json()
    except Exception:  # noqa: BLE001 -- a body that is not JSON still has a status
        return f"Hopsworks returned HTTP {getattr(response, 'status_code', '?')}"
    if isinstance(body, dict):
        return str(
            body.get("usrMsg")
            or body.get("errorMsg")
            or f"Hopsworks returned HTTP {response.status_code}"
        )
    return f"Hopsworks returned HTTP {response.status_code}"
