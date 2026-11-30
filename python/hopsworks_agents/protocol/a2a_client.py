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
"""Calling another agent over A2A: ``remote_agent`` and what it returns.

An agent composes with other agents the way it uses any tool: it names one
(``remote_agent("pricing-assistant")``, a deployment of the same project, or
any A2A URL), asks it something, and gets the answer.
Underneath is the official ``a2a-sdk`` client, so the wire format and the
bindings are the reference implementation's; what this module adds is what a
Hopsworks agent needs around a call:

- the deployment is found by name in the project's agent directory, and
  called with the deployment's own key;
- a call made from a handler is recorded (``a2a_delegations``), so a turn that
  runs again, after ``ctx.interrupt`` or as the retry of a lost task, follows
  the remote task it already opened instead of opening another;
- a question the remote agent asks (``INPUT_REQUIRED``, ``AUTH_REQUIRED``)
  becomes a question of the calling agent's own, through ``ctx.interrupt``,
  and the person's answer is sent on to the remote task;
- a long remote task is waited for by polling, sped up by a push notification
  to this agent's ``/a2a/notifications`` when both sides can;
- the turn's trace context and evaluation baggage ride on every call, so the
  remote turn is a child of this one in the trace.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import json
import logging
import os
import re
import secrets
import time
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

from a2a.client import (
    A2ACardResolver,
    ClientCallContext,
    ClientConfig,
    ClientFactory,
)
from a2a.types import (
    AuthenticationInfo,
    CancelTaskRequest,
    GetTaskRequest,
    ListTasksRequest,
    Message,
    Part,
    Role,
    SendMessageRequest,
    SubscribeToTaskRequest,
    Task,
    TaskPushNotificationConfig,
    TaskState,
)
from a2a.utils.constants import TERMINAL_TASK_STATES, TransportProtocol
from google.protobuf.json_format import MessageToDict, ParseDict
from hopsworks_apigen import public

from . import a2a_delegations as _delegations
from .a2a import HOPSWORKS_EXTENSION_URI, NOTIFICATIONS_PATH
from .a2a_store import OWNER_SEPARATOR, _serving_id
from .context import Interrupted, _question_fingerprint
from .models import AgentError
from .scope import _principal


if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from a2a.types import AgentCard

    from .context import HandlerContext


_logger = logging.getLogger(__name__)

#: How long the first wait between two reads of a remote task is, in seconds; doubled each time.
POLL_FIRST_SECONDS = 5.0
#: The longest wait between two reads of a remote task, in seconds.
POLL_MAX_SECONDS = 60.0
#: How long a call waits for the remote task to end when the app's A2A config does not say, in seconds.
DEFAULT_DELEGATION_TIMEOUT = 3600.0
#: How long one request to a remote agent may take, in seconds; a stream is not bound by it between events.
REQUEST_TIMEOUT_SECONDS = 60.0
#: How long before a callback key expires a new one is asked for, in seconds.
CALLBACK_KEY_MARGIN_SECONDS = 3600.0
#: Where the cluster publishes the keys Agent Cards are signed with, under the REST endpoint.
JWKS_PATH = "/hopsworks-api/api/agents/jwks.json"
#: The signature algorithms a card is verified with.
SIGNATURE_ALGORITHMS = ["ES256", "EdDSA", "RS256"]

_PAUSED = frozenset(
    {TaskState.TASK_STATE_INPUT_REQUIRED, TaskState.TASK_STATE_AUTH_REQUIRED}
)
_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")

# the records and wake-ups of a process whose app serves no A2A of its own
_process_delegations = _delegations._ProcessDelegations()
_process_wakeups = _delegations._Wakeups()


@public
class RemoteAgentError(AgentError):
    """A call to another agent did not give an answer.

    Raised by [`RemoteAgent`][hopsworks_agents.protocol.a2a_client.RemoteAgent] when the remote agent cannot be found or reached, refuses the request, or ends the task failed, cancelled or rejected.
    `code` says which: `remote_agent_not_found`, `remote_agent_unreachable`, `remote_card_refused`, `remote_task_failed`, `remote_task_canceled`, `remote_task_rejected`, `remote_input_required` or `delegation_timeout`.
    A handler that lets it through ends its own turn with the same error.
    """

    def __init__(
        self,
        message: str,
        code: str = "remote_agent_error",
        status_code: int = 502,
        retryable: bool = False,
        task: Task | None = None,
    ):
        super().__init__(message, code, status_code, retryable)
        #: The remote task as it was last read, when the call got as far as one.
        self.task = task


@public
@dataclass(frozen=True)
class RemoteEvent:
    """One event of a remote task's stream, as [`RemoteAgent.stream`][hopsworks_agents.protocol.a2a_client.RemoteAgent.stream] yields it.

    `kind` is `task` (the task as it was created or last stored), `status` (its state changed), `delta` (more of its reply text), `artifact` (a chunk of another artifact) or `message` (a reply that is no task).
    """

    kind: str
    #: The text the event carries: a delta's characters, a status message's text.
    text: str
    #: The task's state by name, such as `TASK_STATE_WORKING`, on `task` and `status` events.
    state: str | None
    task_id: str | None
    #: The event as the A2A SDK decoded it.
    raw: Any


def _text_of_parts(parts: Any) -> str:
    return "".join(p.text for p in parts if p.WhichOneof("content") == "text")


def _task_text(task: Task) -> str:
    """What a task said: its reply artifact, else every artifact's text, else its last status message."""
    for artifact in task.artifacts:
        if artifact.artifact_id == "response" or artifact.name == "response":
            return _text_of_parts(artifact.parts)
    text = "".join(_text_of_parts(a.parts) for a in task.artifacts)
    return text or _text_of_parts(task.status.message.parts)


def _state_name(state: Any) -> str:
    return TaskState.Name(state)


def _hopsworks_metadata(message: Message) -> dict[str, Any]:
    metadata = MessageToDict(message.metadata) if message.HasField("metadata") else {}
    found = metadata.get("hopsworks")
    return found if isinstance(found, dict) else {}


def _remote_questions(task: Task) -> list[dict[str, Any]]:
    """The questions a paused remote task asks.

    A Hopsworks agent lists them in a data part of the status message; any
    other agent asks one, in the message's text.
    """
    message = task.status.message
    for part in message.parts:
        if part.WhichOneof("content") == "data":
            data = MessageToDict(part).get("data")
            if isinstance(data, dict) and isinstance(data.get("interrupts"), list):
                return [q for q in data["interrupts"] if isinstance(q, dict)]
    reason = (
        "auth_required"
        if task.status.state == TaskState.TASK_STATE_AUTH_REQUIRED
        else "input_required"
    )
    return [{"id": "", "reason": reason, "message": _text_of_parts(message.parts)}]


def _asked(message: Message) -> str:
    """A digest of what a message asks, apart from its id."""
    said = MessageToDict(message)
    said.pop("messageId", None)
    return hashlib.sha256(
        json.dumps(said, sort_keys=True, default=str).encode()
    ).hexdigest()[:32]


def _trace_headers() -> dict[str, str]:
    """The current span's ``traceparent`` and the baggage with it, for the remote turn to continue."""
    carrier: dict[str, str] = {}
    try:
        from opentelemetry.propagate import inject  # noqa: PLC0415

        inject(carrier)
    except Exception:  # noqa: BLE001 -- an untraced call is still a call
        _logger.debug("the trace context could not be attached", exc_info=True)
    return carrier


def _current_context() -> HandlerContext | None:
    from .autoevents import current_context  # noqa: PLC0415

    return current_context.get(None)


class _CallbackKey:
    """The key the remote agent's notifications pass this deployment's gateway with.

    One per process, asked of the platform on first use and again shortly
    before it expires: it opens only this deployment's notification route.
    """

    def __init__(self) -> None:
        self._key: str | None = None
        self._expires = 0.0
        self._refused_until = 0.0
        self._lock = asyncio.Lock()

    async def _get(self, platform: Any) -> str | None:
        now = time.time()
        if self._key and now < self._expires - CALLBACK_KEY_MARGIN_SECONDS:
            return self._key
        if now < self._refused_until:
            return None
        async with self._lock:
            if self._key and now < self._expires - CALLBACK_KEY_MARGIN_SECONDS:
                return self._key
            try:
                answer = await asyncio.to_thread(self._issue, platform)
                self._key = str(answer["key"])
                self._expires = _epoch(str(answer.get("expiresAt") or ""))
            except Exception as err:  # noqa: BLE001 -- without it the caller polls
                _logger.warning(
                    "the platform gave no callback key, so delegated tasks are "
                    "followed by polling only: %s",
                    err,
                )
                self._key = None
                self._refused_until = now + 300
        return self._key

    @staticmethod
    def _issue(platform: Any) -> dict[str, Any]:
        rest = (os.environ.get("REST_ENDPOINT") or "").rstrip("/")
        url = (
            f"{rest}/hopsworks-api/api/project/{platform.project_id}"
            f"/serving/{platform.deployment_id}/agents/callback-key"
        )
        return platform._post_as_deployment(url, {})


def _epoch(instant: str) -> float:
    from datetime import datetime  # noqa: PLC0415

    try:
        return datetime.fromisoformat(instant.replace("Z", "+00:00")).timestamp()
    except ValueError:
        # an expiry that cannot be read is taken to be a day away
        return time.time() + 86400


_callback_key = _CallbackKey()


@public
class RemoteAgent:
    """Another agent, called over A2A.

    Made by [`remote_agent`][hopsworks_agents.protocol.a2a_client.remote_agent]; nothing is contacted until the first call.
    Every method is a coroutine, to be awaited from a handler or a tool.

    Example:
        ```python
        from hopsworks_agents.protocol import AgentApp, remote_agent

        agent_app = AgentApp(name="concierge")
        pricing = remote_agent("pricing-assistant")


        @agent_app.chat
        async def chat(request, ctx):
            quote = await pricing.ask(f"Price this order: {request.text}")
            return f"Here is the quote: {quote}"
        ```
    """

    def __init__(
        self,
        target: str,
        *,
        headers: dict[str, str] | None = None,
        bindings: list[str] | None = None,
        streaming: bool | None = None,
        trusted_issuers: list[str] | None = None,
        require_signed: bool = False,
        timeout: float | None = None,
        httpx_client: Any = None,
    ):
        self._target = target.strip()
        if not self._target:
            raise ValueError("remote_agent needs a deployment name or a URL")
        self._headers = dict(headers or {})
        self._bindings = list(bindings) if bindings else None
        self._streaming = streaming
        self._trusted_issuers = list(trusted_issuers or [])
        self._require_signed = require_signed
        self._timeout = timeout
        self._http = httpx_client
        self._owns_http = httpx_client is None
        # set by the first call
        self._card: AgentCard | None = None
        self._url = ""
        self._in_project = False
        self._signature = "unknown"
        self._call_headers: dict[str, str] = {}
        self._stream_client: Any = None
        self._plain_client: Any = None
        self._connecting = asyncio.Lock()

    def __repr__(self) -> str:
        return f"RemoteAgent({self._target!r})"

    # region Finding and trusting the agent

    @property
    def _by_name(self) -> bool:
        return "://" not in self._target and bool(_NAME.match(self._target))

    async def _connect(self) -> None:
        if self._card is not None:
            return
        async with self._connecting:
            if self._card is not None:
                return
            headers = dict(self._headers)
            if self._by_name:
                url, key = await asyncio.to_thread(self._in_directory)
                headers.setdefault("Authorization", f"ApiKey {key}")
                self._in_project = True
            else:
                url = (
                    self._target if "://" in self._target else f"https://{self._target}"
                )
            url = url.rstrip("/")
            if self._http is None:
                import httpx  # noqa: PLC0415

                from .a2a import _tls_verify  # noqa: PLC0415

                self._http = httpx.AsyncClient(
                    headers=headers,
                    timeout=REQUEST_TIMEOUT_SECONDS,
                    follow_redirects=False,
                    verify=await asyncio.to_thread(_tls_verify),
                )
            self._call_headers = headers
            try:
                card = await A2ACardResolver(self._http, url).get_agent_card(
                    # with the credentials, which a client the caller brought
                    # does not carry by itself
                    http_kwargs={"headers": headers} if headers else None
                )
            except Exception as err:
                raise RemoteAgentError(
                    f"The Agent Card of {self._target} could not be read: {err}",
                    "remote_agent_unreachable",
                    retryable=True,
                ) from err
            self._signature = await self._verify(card)
            await asyncio.to_thread(self._check_interfaces, card, url)
            self._url = url
            self._build_clients(card)
            self._card = card

    def _in_directory(self) -> tuple[str, str]:
        """The URL of a deployment of this project, by name, and the key to call it with."""
        from .platform import PlatformClient  # noqa: PLC0415

        platform = PlatformClient()
        key = os.environ.get("SERVING_API_KEY")
        if not platform.configured or not key:
            raise RemoteAgentError(
                f"{self._target!r} names a deployment of this project, which only an "
                "agent running as a Hopsworks deployment can look up; pass the "
                "agent's URL instead",
                "remote_agent_not_found",
                404,
            )
        try:
            directory = platform._request("GET", ["agents", "cards"], None)
        except AgentError as err:
            raise RemoteAgentError(
                f"The project's agent directory could not be read: {err.message}",
                "remote_agent_unreachable",
                retryable=True,
            ) from err
        items = directory.get("items") if isinstance(directory, dict) else None
        for item in items or []:
            if isinstance(item, dict) and item.get("name") == self._target:
                url = item.get("url")
                if not url:
                    raise RemoteAgentError(
                        f"The agent {self._target} has no URL it can be called at: "
                        f"{item.get('error') or item.get('status') or 'not running'}",
                        "remote_agent_unreachable",
                        retryable=True,
                    )
                return str(url), key
        raise RemoteAgentError(
            f"This project has no agent deployment named {self._target}.",
            "remote_agent_not_found",
            404,
        )

    async def _verify(self, card: AgentCard) -> str:
        """Check the card's signature against the issuers this agent trusts; how it stands.

        `verified`, `unsigned`, or `untrusted_issuer` when it is signed by
        nobody this agent trusts.
        A signature by a trusted issuer that does not match the card is a
        card someone changed, and is refused.
        """
        trusted = set(self._trusted_issuers)
        rest = (os.environ.get("REST_ENDPOINT") or "").rstrip("/")
        if rest:
            trusted.add(rest + JWKS_PATH)
        named: list[str] = []
        for signature in card.signatures:
            try:
                padded = signature.protected + "=" * (-len(signature.protected) % 4)
                header = json.loads(base64.urlsafe_b64decode(padded))
            except (ValueError, UnicodeDecodeError):
                continue
            jku = header.get("jku") if isinstance(header, dict) else None
            if isinstance(jku, str) and jku in trusted and jku not in named:
                named.append(jku)
        if not card.signatures or not named:
            standing = "unsigned" if not card.signatures else "untrusted_issuer"
            if self._require_signed:
                raise RemoteAgentError(
                    f"The Agent Card of {self._target} is "
                    + (
                        "not signed."
                        if standing == "unsigned"
                        else "signed by an issuer this agent does not trust."
                    ),
                    "remote_card_refused",
                    403,
                )
            return standing
        import jwt  # noqa: PLC0415
        from a2a.utils.signing import (  # noqa: PLC0415
            SignatureVerificationError,
            create_signature_verifier,
        )

        keys: dict[tuple[str, str], Any] = {}
        for jku in named:
            try:
                response = await self._http.get(jku)
                response.raise_for_status()
                for jwk in response.json().get("keys") or []:
                    keys[(jku, str(jwk.get("kid")))] = jwt.PyJWK(jwk)
            except Exception as err:
                raise RemoteAgentError(
                    f"The keys {self._target}'s card is signed with could not be "
                    f"read from {jku}: {err}",
                    "remote_agent_unreachable",
                    retryable=True,
                ) from err

        def provide(kid: str | None, jku: str | None) -> Any:
            found = keys.get((str(jku), str(kid)))
            if found is None:
                raise jwt.PyJWTError("no such key")
            return found

        try:
            create_signature_verifier(provide, SIGNATURE_ALGORITHMS)(card)
        except SignatureVerificationError as err:
            raise RemoteAgentError(
                f"The Agent Card of {self._target} does not match its signature.",
                "remote_card_refused",
                403,
            ) from err
        return "verified"

    def _check_interfaces(self, card: AgentCard, url: str) -> None:
        """Refuse a card that sends this agent's requests somewhere the agent must not reach.

        A card is the remote agent's own word for where it is called.
        An interface on the host the author named is taken as given; one on
        another host is held to the rule for any URL an agent is handed (see
        ``a2a._pin``), so a card cannot point the caller at the cluster's
        inside.
        """
        from .a2a import _pin  # noqa: PLC0415

        named = (urlparse(url).hostname or "").lower()
        for interface in card.supported_interfaces:
            if interface.protocol_binding == TransportProtocol.GRPC:
                target = urlparse("https://" + interface.url.split("://")[-1])
            else:
                target = urlparse(interface.url)
            if (target.hostname or "").lower() == named:
                continue
            try:
                _pin(target.geturl(), "The Agent Card's interface")
            except AgentError as err:
                raise RemoteAgentError(
                    f"The Agent Card of {self._target} names an interface this "
                    f"agent does not call: {err.message}",
                    "remote_card_refused",
                    403,
                ) from err

    def _build_clients(self, card: AgentCard) -> None:
        bindings = self._bindings or [
            TransportProtocol.JSONRPC,
            TransportProtocol.HTTP_JSON,
        ]

        def config(streaming: bool) -> ClientConfig:
            made = ClientConfig(
                httpx_client=self._http,
                streaming=streaming,
                supported_protocol_bindings=list(bindings),
                # the author's order, when they gave one
                use_client_preference=self._bindings is not None,
            )
            if TransportProtocol.GRPC in bindings:
                made.grpc_channel_factory = _grpc_channel
            return made

        try:
            self._plain_client = ClientFactory(config(False)).create(card)
            self._stream_client = ClientFactory(config(True)).create(card)
        except ValueError as err:
            raise RemoteAgentError(
                f"{self._target} serves none of the bindings asked for "
                f"({', '.join(bindings)}): {err}",
                "remote_card_refused",
                400,
            ) from err

    def _streams(self) -> bool:
        card = self._card
        return self._streaming is not False and bool(
            card is not None and card.capabilities.streaming
        )

    def _speaks_hopsworks(self) -> bool:
        card = self._card
        return card is not None and any(
            e.uri == HOPSWORKS_EXTENSION_URI for e in card.capabilities.extensions
        )

    def _call(self) -> ClientCallContext:
        """What rides on one call: the credentials, for the bindings that take them per call, and the trace."""
        return ClientCallContext(
            service_parameters={**self._call_headers, **_trace_headers()},
            timeout=self._timeout,
        )

    # endregion

    # region The card

    @public
    async def card(self) -> AgentCard:
        """The remote agent's Agent Card, read on first use.

        Returns:
            The card as the agent serves it to this caller.

        Raises:
            hopsworks_agents.protocol.a2a_client.RemoteAgentError: The agent could not be found or reached, or its card was refused.
        """
        await self._connect()
        return self._card

    @public
    async def extended_card(self) -> AgentCard:
        """The card the remote agent gives an authenticated caller, when it has one: every skill with its examples and exact media types.

        Returns:
            The extended card, or the public one when the agent serves no other.

        Raises:
            hopsworks_agents.protocol.a2a_client.RemoteAgentError: The agent could not be reached.
        """
        from a2a.types import GetExtendedAgentCardRequest  # noqa: PLC0415

        await self._connect()
        if not self._card.capabilities.extended_agent_card:
            return self._card
        try:
            return await self._plain_client.get_extended_agent_card(
                GetExtendedAgentCardRequest(), context=self._call()
            )
        except Exception as err:
            raise self._unreachable(err) from err

    @public
    async def signature(self) -> str:
        """How the remote agent's card stands with the issuers this agent trusts.

        Returns:
            `verified` when a trusted issuer's signature matches the card, `unsigned` when it carries none, `untrusted_issuer` when it is signed only by issuers this agent was not told to trust.
        """
        await self._connect()
        return self._signature

    # endregion

    # region The raw client surface

    def _message(
        self,
        message: str | Message,
        *,
        context_id: str | None,
        task_id: str | None,
        ctx: HandlerContext | None,
    ) -> Message:
        if isinstance(message, Message):
            made = Message()
            made.CopyFrom(message)
        else:
            made = Message(role=Role.ROLE_USER, parts=[Part(text=str(message))])
        if not made.message_id:
            made.message_id = uuid.uuid4().hex
        if context_id:
            made.context_id = context_id
        if task_id:
            made.task_id = task_id
        subject = getattr(ctx, "subject", None) if ctx is not None else None
        # who the outer agent is talking to, for the remote agent's memory:
        # said only to an agent that reads it, and only when the turn has one
        if (
            subject
            and subject != ctx.conversation_id
            and self._speaks_hopsworks()
            and "subject" not in _hopsworks_metadata(made)
        ):
            ParseDict({"metadata": {"hopsworks": {"subject": subject}}}, made)
        return made

    @public
    async def send(
        self,
        message: str | Message,
        *,
        context_id: str | None = None,
        task_id: str | None = None,
        return_immediately: bool = False,
        push: TaskPushNotificationConfig | None = None,
        accepted_output_modes: list[str] | None = None,
    ) -> Task | Message:
        """Send one message and return what the agent answers with, as the protocol gives it.

        Nothing is recorded, and nothing waits past the answer: a caller that passes `return_immediately` reads the task later with [`get_task`][hopsworks_agents.protocol.a2a_client.RemoteAgent.get_task].
        Inside a handler prefer [`ask`][hopsworks_agents.protocol.a2a_client.RemoteAgent.ask], which survives the turn being run again.

        Parameters:
            message: The text to send, or an A2A `Message` built by the caller.
            context_id: The conversation with the remote agent to continue; the agent starts one when none is given.
            task_id: The paused task this message answers.
            return_immediately: Whether to get the task back as soon as it is accepted instead of when it ends or pauses.
            push: Where the remote agent should post the task's updates.
            accepted_output_modes: The media types the caller takes in the reply.

        Returns:
            The task, or the message when the agent replies without one.

        Raises:
            hopsworks_agents.protocol.a2a_client.RemoteAgentError: The agent could not be reached or refused the request.
        """
        await self._connect()
        request = self._request(
            self._message(
                message, context_id=context_id, task_id=task_id, ctx=_current_context()
            ),
            return_immediately=return_immediately,
            push=push,
        )
        if accepted_output_modes:
            request.configuration.accepted_output_modes.extend(accepted_output_modes)
        return await self._send_plain(request)

    @staticmethod
    def _request(
        message: Message,
        *,
        return_immediately: bool = False,
        push: TaskPushNotificationConfig | None = None,
    ) -> SendMessageRequest:
        request = SendMessageRequest(message=message)
        if return_immediately:
            request.configuration.return_immediately = True
        if push is not None:
            request.configuration.task_push_notification_config.CopyFrom(push)
        return request

    async def _send_plain(self, request: SendMessageRequest) -> Task | Message:
        try:
            async for event in self._plain_client.send_message(
                request, context=self._call()
            ):
                return event.task if event.HasField("task") else event.message
        except Exception as err:
            raise self._unreachable(err) from err
        raise RemoteAgentError(
            f"{self._target} answered nothing.", "remote_agent_unreachable"
        )

    @public
    async def get_task(self, task_id: str, history_length: int | None = None) -> Task:
        """Read a task of the remote agent, with its history and artifacts.

        Parameters:
            task_id: The task's id, as the remote agent gave it.
            history_length: How many of the task's latest messages to return; all of them when not given.

        Returns:
            The task as the remote agent stores it now.

        Raises:
            hopsworks_agents.protocol.a2a_client.RemoteAgentError: The agent could not be reached, or has no such task for this caller.
        """
        await self._connect()
        request = GetTaskRequest(id=task_id)
        if history_length is not None:
            request.history_length = history_length
        try:
            return await self._plain_client.get_task(request, context=self._call())
        except Exception as err:
            raise self._unreachable(err) from err

    @public
    async def list_tasks(
        self,
        *,
        context_id: str | None = None,
        status: str | None = None,
        page_size: int | None = None,
        page_token: str | None = None,
    ) -> Any:
        """List this caller's tasks on the remote agent.

        Parameters:
            context_id: Only the tasks of this conversation.
            status: Only the tasks in this state, by name, such as `TASK_STATE_COMPLETED`.
            page_size: How many tasks to return at most.
            page_token: The `next_page_token` of the previous page.

        Returns:
            The A2A `ListTasksResponse`: `tasks`, `next_page_token` and `total_size`.

        Raises:
            hopsworks_agents.protocol.a2a_client.RemoteAgentError: The agent could not be reached.
        """
        await self._connect()
        request = ListTasksRequest()
        if context_id:
            request.context_id = context_id
        if status:
            request.status = TaskState.Value(status)
        if page_size:
            request.page_size = page_size
        if page_token:
            request.page_token = page_token
        try:
            return await self._plain_client.list_tasks(request, context=self._call())
        except Exception as err:
            raise self._unreachable(err) from err

    @public
    async def cancel(self, task_id: str) -> Task:
        """Ask the remote agent to cancel a task.

        Parameters:
            task_id: The task's id, as the remote agent gave it.

        Returns:
            The task after the cancel.

        Raises:
            hopsworks_agents.protocol.a2a_client.RemoteAgentError: The agent could not be reached, or the task cannot be cancelled any more.
        """
        await self._connect()
        try:
            return await self._plain_client.cancel_task(
                CancelTaskRequest(id=task_id), context=self._call()
            )
        except Exception as err:
            raise self._unreachable(err) from err

    @public
    async def stream(
        self,
        message: str | Message,
        *,
        context_id: str | None = None,
        task_id: str | None = None,
    ) -> AsyncIterator[RemoteEvent]:
        """Send one message and yield the task's events as the remote agent produces them.

        A remote agent that does not stream yields the one task it answers with.
        The stream is not recorded: a turn that is run again streams again, on a new remote task, so a handler that may pause on `ctx.interrupt` after this call should use [`ask`][hopsworks_agents.protocol.a2a_client.RemoteAgent.ask].

        Parameters:
            message: The text to send, or an A2A `Message` built by the caller.
            context_id: The conversation with the remote agent to continue.
            task_id: The paused task this message answers.

        Yields:
            The events, in order: see [`RemoteEvent`][hopsworks_agents.protocol.a2a_client.RemoteEvent].

        Raises:
            hopsworks_agents.protocol.a2a_client.RemoteAgentError: The agent could not be reached or refused the request.
        """
        await self._connect()
        request = self._request(
            self._message(
                message, context_id=context_id, task_id=task_id, ctx=_current_context()
            )
        )
        client = self._stream_client if self._streams() else self._plain_client
        try:
            async for event in client.send_message(request, context=self._call()):
                yield _event(event)
        except Exception as err:
            raise self._unreachable(err) from err

    @public
    async def subscribe(self, task_id: str) -> AsyncIterator[RemoteEvent]:
        """Follow a task that is already running on the remote agent.

        Parameters:
            task_id: The task's id, as the remote agent gave it.

        Yields:
            The task as it stands, then its events until it ends or pauses.

        Raises:
            hopsworks_agents.protocol.a2a_client.RemoteAgentError: The agent could not be reached, or the task is not running.
        """
        await self._connect()
        try:
            async for event in self._stream_client.subscribe(
                SubscribeToTaskRequest(id=task_id), context=self._call()
            ):
                yield _event(event)
        except Exception as err:
            raise self._unreachable(err) from err

    def _unreachable(self, err: Exception) -> Exception:
        """A failed call as the error a handler sees; an interrupt or an error of ours passes as it is."""
        if isinstance(err, (AgentError, Interrupted, asyncio.CancelledError)):
            return err
        return RemoteAgentError(
            f"The call to {self._target} failed: {type(err).__name__}: {err}",
            "remote_agent_unreachable",
            retryable=True,
        )

    # endregion

    # region Asking, and following what was asked

    @public
    async def ask(
        self,
        message: str | Message,
        *,
        context_id: str | None = None,
        key: str | None = None,
        timeout: float | None = None,
    ) -> str:
        """Ask the remote agent and return its answer, once it has one.

        Called from a handler, the remote task is recorded under the turn.
        When the turn runs again (the person answered a `ctx.interrupt`, or the task was lost and is retried), the same call finds the task it opened and follows it, so the remote agent is asked once however often the handler runs.
        A question the remote agent asks pauses the calling agent's own turn with that question, through `ctx.interrupt`; the person's answer is passed on, and the call returns the remote agent's final answer on the run that follows.

        Parameters:
            message: The text to send, or an A2A `Message` built by the caller.
            context_id: The conversation with the remote agent to continue; inside a turn it defaults to one kept for the calling conversation.
            key: A name for this call that is the same each time the turn runs; by default its place among the turn's calls to this agent.
                The recorded task is followed only when the replay sends the same message under the same key, and a call that changed opens a new task.
            timeout: How many seconds to wait for the remote task to end, instead of the app's `A2AConfig(delegation_timeout=...)`.

        Returns:
            The text of the remote agent's reply.

        Raises:
            hopsworks_agents.protocol.a2a_client.RemoteAgentError: The agent could not be found or reached, the task ended failed, cancelled or rejected, it did not end in time, or it asked a question outside a turn that could put it to a person.
        """
        task = await self.ask_task(
            message, context_id=context_id, key=key, timeout=timeout
        )
        return self._said(task)

    @staticmethod
    def _said(answer: Task | Message) -> str:
        if isinstance(answer, Message):
            return _text_of_parts(answer.parts)
        return _task_text(answer)

    @public
    async def ask_task(
        self,
        message: str | Message,
        *,
        context_id: str | None = None,
        key: str | None = None,
        timeout: float | None = None,
    ) -> Task | Message:
        """Ask the remote agent, as [`ask`][hopsworks_agents.protocol.a2a_client.RemoteAgent.ask] does, and return the finished task itself, with its artifacts.

        Parameters:
            message: The text to send, or an A2A `Message` built by the caller.
            context_id: The conversation with the remote agent to continue; inside a turn it defaults to one kept for the calling conversation.
            key: A name for this call that is the same each time the turn runs.
            timeout: How many seconds to wait for the remote task to end.

        Returns:
            The completed task, or the message when the agent replies without a task.

        Raises:
            hopsworks_agents.protocol.a2a_client.RemoteAgentError: As for [`ask`][hopsworks_agents.protocol.a2a_client.RemoteAgent.ask].
        """
        return await self._ask(
            message, context_id=context_id, key=key, timeout=timeout, same_message=True
        )

    async def _ask(
        self,
        message: str | Message,
        *,
        context_id: str | None,
        key: str | None,
        timeout: float | None,
        same_message: bool,
    ) -> Task | Message:
        """Ask, recorded under the turn; ``same_message`` is whether a recorded task is followed only when the message is the one it was opened with."""
        await self._connect()
        ctx = _current_context()
        deadline = time.monotonic() + self._budget(ctx, timeout)
        if ctx is not None and not context_id:
            # one conversation with the remote agent per conversation of ours,
            # named so the id of ours is not handed to another party
            context_id = hashlib.sha256(
                f"{ctx.conversation_id}\x1f{self._url}".encode()
            ).hexdigest()[:32]
        outbound = self._message(message, context_id=context_id, task_id=None, ctx=ctx)
        record: _delegations._Delegation | None = None
        task: Task | None = None
        if ctx is not None:
            record, task = await self._recorded(ctx, outbound, key, same_message)
        if task is None:
            opened = await self._open(outbound, record)
            if isinstance(opened, Message):
                return opened
            task, record = opened
        return await self._follow(task, record, ctx, deadline)

    def _budget(self, ctx: HandlerContext | None, timeout: float | None) -> float:
        if timeout is not None:
            return timeout
        server = getattr(ctx, "_a2a", None) if ctx is not None else None
        config = getattr(server, "config", None)
        return float(
            getattr(config, "delegation_timeout", None) or DEFAULT_DELEGATION_TIMEOUT
        )

    @staticmethod
    def _stores(ctx: HandlerContext | None) -> tuple[Any, Any]:
        server = getattr(ctx, "_a2a", None) if ctx is not None else None
        records = getattr(server, "delegations", None) or _process_delegations
        wakeups = getattr(server, "wakeups", None) or _process_wakeups
        return records, wakeups

    @staticmethod
    def _owner(ctx: HandlerContext) -> str:
        server = getattr(ctx, "_a2a", None)
        private = bool(getattr(getattr(server, "ownership", None), "private", False))
        principal = _principal.get() if private else None
        serving = _serving_id()
        return f"{serving}{OWNER_SEPARATOR}{principal}" if principal else serving

    async def _recorded(
        self,
        ctx: HandlerContext,
        outbound: Message,
        key: str | None,
        same_message: bool = True,
    ) -> tuple[_delegations._Delegation, Task | None]:
        """The record this call files under, and the remote task it opened on an earlier run of the turn, when there is one."""
        records, _ = self._stores(ctx)
        owner = self._owner(ctx)
        outer = ctx._pending_key or ctx.conversation_id
        if not ctx._delegations_checked:
            ctx._delegations_checked = True
            if ctx.protocol != "a2a" and not ctx._claimed:
                # A conversation's turns share its key outside A2A, where a
                # turn is not a task: a turn that is not a replay starts with
                # nothing recorded, whatever an earlier one left.
                await records._clear(owner, outer)
        index = ctx._delegations_made.get(self._url, 0)
        ctx._delegations_made[self._url] = index + 1
        call = f"{self._url}#{key if key is not None else index}"
        asked = _asked(outbound)
        fresh = _delegations._Delegation(
            owner=owner,
            outer=outer,
            call=call,
            asked=asked,
            remote_name=self._card.name,
            remote_url=self._url,
            task_id="",
            context_id=outbound.context_id,
            state="",
        )
        found = await records._get(owner, outer, call)
        if found is None:
            return fresh, None
        if (same_message and found.asked != asked) or found.remote_url != self._url:
            # the replay asks something else under this key: the task of the
            # earlier question is nobody's any more
            with contextlib.suppress(Exception):
                await self.cancel(found.task_id)
            await records._forget(found)
            return fresh, None
        try:
            return found, await self.get_task(found.task_id)
        except RemoteAgentError as err:
            if err.retryable:
                raise
            # the remote agent no longer has the task: asked again
            await records._forget(found)
            return fresh, None

    async def _push(
        self, ctx: HandlerContext | None
    ) -> tuple[TaskPushNotificationConfig | None, str | None]:
        """Where the remote agent may post that the task changed, and the hash of the token it will send.

        Only when both sides can: the remote agent sends notifications, and
        this agent has a public URL they reach it at.
        """
        server = getattr(ctx, "_a2a", None) if ctx is not None else None
        if server is None or not self._card.capabilities.push_notifications:
            return None, None
        base = server._public_url()
        if not base:
            return None, None
        token = secrets.token_urlsafe(32)
        config = TaskPushNotificationConfig(
            url=base.rstrip("/") + NOTIFICATIONS_PATH, token=token
        )
        platform = server._app._platform
        if getattr(platform, "configured", False):
            credential = await _callback_key._get(platform)
            if credential is None:
                # the gateway would turn the notification away
                return None, None
            config.authentication.CopyFrom(
                AuthenticationInfo(scheme="ApiKey", credentials=credential)
            )
        return config, _delegations._token_hash(token)

    async def _open(
        self,
        outbound: Message,
        record: _delegations._Delegation | None,
        notify: bool = True,
    ) -> tuple[Task, _delegations._Delegation | None] | Message:
        """Send the message and return the task it opened, recorded before anything else is done with it.

        ``notify`` is off for a message that continues a task: the task
        already carries where to post its changes.
        """
        ctx = _current_context()
        records, _ = self._stores(ctx)
        if not self._streams():
            # the task is given back at once, and followed from here
            push, token_hash = await self._push(ctx) if notify else (None, None)
            try:
                answer = await self._send_plain(
                    self._request(outbound, return_immediately=True, push=push)
                )
            except RemoteAgentError as err:
                if push is None or not _webhook_refused(err):
                    raise
                # The remote agent will not post where it was told to (it
                # cannot reach this agent, or sends no notifications after
                # all), and refused the message with it: sent again without,
                # and the task is followed by reading it.
                _logger.info(
                    "%s does not take this agent's notification URL; its task "
                    "is followed by polling",
                    self._target,
                )
                push, token_hash = None, None
                answer = await self._send_plain(
                    self._request(outbound, return_immediately=True)
                )
            if isinstance(answer, Message):
                return answer
            if record is not None:
                record = await self._file(records, record, answer, token_hash)
            return answer, record
        # streamed: the first event names the task, which is recorded then;
        # the rest of the stream is the fastest way to learn it ended
        task_id = outbound.task_id or None
        filed = task_id is not None or record is None
        try:
            async for event in self._stream_client.send_message(
                self._request(outbound), context=self._call()
            ):
                if event.HasField("message"):
                    return event.message
                if task_id is None:
                    task_id = _task_id(event)
                if not filed and task_id:
                    opened = (
                        event.task
                        if event.HasField("task")
                        else await self.get_task(task_id)
                    )
                    record = await self._file(records, record, opened, None)
                    filed = True
                if event.HasField("status_update"):
                    state = event.status_update.status.state
                    if state in TERMINAL_TASK_STATES or state in _PAUSED:
                        break
        except (AgentError, Interrupted, asyncio.CancelledError):
            raise
        except Exception as err:
            if task_id is None:
                raise self._unreachable(err) from err
            # the stream broke after the task was opened: it is read instead
            _logger.info(
                "the stream of task %s on %s ended early (%s); following it by "
                "reading the task",
                task_id,
                self._target,
                err,
            )
        if task_id is None:
            raise RemoteAgentError(
                f"{self._target} answered nothing.", "remote_agent_unreachable"
            )
        return await self.get_task(task_id), record

    @staticmethod
    async def _file(
        records: Any,
        record: _delegations._Delegation,
        task: Task,
        token_hash: str | None,
    ) -> _delegations._Delegation:
        from dataclasses import replace  # noqa: PLC0415

        filed = replace(
            record,
            task_id=task.id,
            context_id=task.context_id,
            state=_state_name(task.status.state),
            token_hash=token_hash,
        )
        await records._put(filed)
        return filed

    async def _follow(
        self,
        task: Task,
        record: _delegations._Delegation | None,
        ctx: HandlerContext | None,
        deadline: float,
    ) -> Task:
        """Stay with a remote task until it has an answer: wait while it works, pass its questions on."""
        records, wakeups = self._stores(ctx)
        while True:
            state = task.status.state
            if record is not None and record.state != _state_name(state):
                record = await records._set_state(record, _state_name(state))
            if state == TaskState.TASK_STATE_COMPLETED:
                return task
            if state in TERMINAL_TASK_STATES:
                raise self._ended(task)
            if state in _PAUSED:
                task = await self._answer(task, record, ctx)
                continue
            task = await self._wait(task, record, wakeups, deadline)

    def _ended(self, task: Task) -> RemoteAgentError:
        state = task.status.state
        said = _text_of_parts(task.status.message.parts)
        facts = _hopsworks_metadata(task.status.message)
        code = {
            TaskState.TASK_STATE_FAILED: "remote_task_failed",
            TaskState.TASK_STATE_CANCELED: "remote_task_canceled",
            TaskState.TASK_STATE_REJECTED: "remote_task_rejected",
        }.get(state, "remote_task_failed")
        return RemoteAgentError(
            f"{self._target} did not complete the task"
            + (f": {said}" if said else f" ({_state_name(state)})."),
            code,
            retryable=bool(facts.get("retryable")),
            task=task,
        )

    async def _wait(
        self,
        task: Task,
        record: _delegations._Delegation | None,
        wakeups: Any,
        deadline: float,
    ) -> Task:
        """Read the task again until it is no longer working.

        Polled with a growing wait, cut short by a push notification when
        one comes: the notification is only the news that something changed,
        and the task read here is the truth.
        """
        token_hash = record.token_hash if record is not None else None
        event = wakeups._expect(token_hash) if token_hash else None
        wait = POLL_FIRST_SECONDS
        try:
            while True:
                left = deadline - time.monotonic()
                if left <= 0:
                    raise RemoteAgentError(
                        f"{self._target} did not end the task in time; it may "
                        "still be running there.",
                        "delegation_timeout",
                        504,
                        retryable=True,
                        task=task,
                    )
                if event is not None:
                    with contextlib.suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(event.wait(), min(wait, left))
                    event.clear()
                else:
                    await asyncio.sleep(min(wait, left))
                wait = min(wait * 2, POLL_MAX_SECONDS)
                try:
                    task = await self.get_task(task.id)
                except RemoteAgentError as err:
                    if not err.retryable:
                        raise
                    # the next read may get through
                    continue
                state = task.status.state
                if state in TERMINAL_TASK_STATES or state in _PAUSED:
                    return task
        finally:
            if token_hash:
                wakeups._done(token_hash)

    async def _answer(
        self,
        task: Task,
        record: _delegations._Delegation | None,
        ctx: HandlerContext | None,
    ) -> Task:
        """Put the remote task's questions to whoever the calling agent is talking to, and send the answers on.

        The first run of the turn pauses here, with the remote questions as
        the calling agent's own; the run that resumes it has the answers and
        continues the remote task with them.
        """
        questions = _remote_questions(task)
        if ctx is None:
            raise RemoteAgentError(
                f"{self._target} asks: "
                + "; ".join(str(q.get("message") or q.get("id")) for q in questions),
                "remote_input_required",
                409,
                task=task,
            )
        call = record.call if record is not None else self._url
        # named after the remote question itself, so the answer to an earlier
        # one is never taken for this one
        asked_in = task.status.message.message_id or task.id
        outer: list[dict[str, Any]] = []
        for question in questions:
            mine: dict[str, Any] = {
                "id": f"remote:{call}:{asked_in}:{question.get('id') or ''}",
                "reason": str(question.get("reason") or "input_required"),
                "metadata": {
                    **(
                        question["metadata"]
                        if isinstance(question.get("metadata"), dict)
                        else {}
                    ),
                    "remote_agent": self._card.name,
                    "remote_task_id": task.id,
                },
            }
            for field in ("message", "response_schema"):
                if question.get(field) is not None:
                    mine[field] = question[field]
            outer.append(mine)
        answers: dict[str, Any] = {}
        unanswered: list[dict[str, Any]] = []
        for question, mine in zip(questions, outer, strict=True):
            answer = ctx._resume.get(mine["id"])
            if answer is None or (
                answer.asked is not None and answer.asked != _question_fingerprint(mine)
            ):
                if question.get("expires_at"):
                    mine = {**mine, "expires_at": question["expires_at"]}
                unanswered.append(mine)
            else:
                answers[str(question.get("id") or "")] = answer
        if unanswered:
            raise Interrupted(unanswered)
        reply = self._reply(task, questions, answers)
        if reply is None:
            # the person declined the one question of an agent that has no
            # way to be told so: its task is ended instead
            with contextlib.suppress(Exception):
                await self.cancel(task.id)
            raise RemoteAgentError(
                f"The question {self._target} asked was declined.",
                "remote_task_canceled",
                409,
                task=task,
            )
        opened = await self._open(reply, None, notify=False)
        if isinstance(opened, Message):
            return await self.get_task(task.id)
        return opened[0]

    def _reply(
        self, task: Task, questions: list[dict[str, Any]], answers: dict[str, Any]
    ) -> Message | None:
        """The message that answers a paused remote task, in the form that agent reads."""
        reply = Message(
            role=Role.ROLE_USER,
            message_id=uuid.uuid4().hex,
            task_id=task.id,
            context_id=task.context_id,
        )
        auth = task.status.state == TaskState.TASK_STATE_AUTH_REQUIRED
        if questions and questions[0].get("id"):
            # a Hopsworks agent: each answer under the id of its question
            data: dict[str, Any] = {}
            for question_id, answer in answers.items():
                data[question_id] = (
                    {"$cancelled": True}
                    if answer.cancelled
                    else self._forwardable(answer.payload, auth)
                )
            ParseDict({"data": data}, reply.parts.add())
            return reply
        answer = next(iter(answers.values()))
        if answer.cancelled:
            return None
        payload = self._forwardable(answer.payload, auth)
        reply.parts.add().text = (
            payload if isinstance(payload, str) else json.dumps(payload, default=str)
        )
        return reply

    def _forwardable(self, payload: Any, auth: bool) -> Any:
        """An answer as it may leave the project.

        The answer to a request for credentials is a reference to them, never
        the credentials: the name of a project secret means something to an
        agent of this project, which can read it, and nothing to any other, so
        it stays here.
        """
        if (
            auth
            and not self._in_project
            and isinstance(payload, dict)
            and "secret" in payload
        ):
            _logger.warning(
                "a project secret was named in answer to %s, an agent outside "
                "the project: the name is not passed on",
                self._target,
            )
            return {k: v for k, v in payload.items() if k != "secret"}
        return payload

    # endregion

    # region As a tool

    @public
    def as_tool(
        self,
        framework: str = "plain",
        *,
        name: str | None = None,
        description: str | None = None,
    ) -> Any:
        """The remote agent as a tool a model can call, in a framework's tool type.

        The tool takes one argument, the request in words, and returns the remote agent's answer.
        It is [`ask`][hopsworks_agents.protocol.a2a_client.RemoteAgent.ask] made for a model: the remote task is recorded, and a turn that runs again follows it by the call's place in the turn, whatever words the model chose this time.
        A question the remote agent asks pauses the calling turn once the handler returns; the model is told the person is being asked, and on the run that resumes the turn its call returns the remote agent's answer.
        When the remote agent fails, the tool returns a sentence saying so, for the model to act on, rather than raising.

        Example:
            ```python
            pricing = remote_agent("pricing-assistant")
            tools = [
                pricing.as_tool(
                    "langgraph",
                    description="Quote a price for an order. Give the items and quantities.",
                ),
                *agent_app.memory_tools("langgraph"),
            ]
            ```

        Parameters:
            framework: `langgraph`, `llamaindex`, `openai_agents`, `claude_agents`, or `plain` for a bare coroutine function to wrap yourself.
            name: The tool's name; by default `ask_` and the agent's name.
            description: What the model is told the tool does. Say what the remote agent is for and what to give it: the default only names the agent.

        Returns:
            The tool, in the framework's type.

        Raises:
            ImportError: The framework's package is not installed.
            ValueError: The framework is not one of the supported ones.
        """
        from .tools import _normalize_framework  # noqa: PLC0415

        slug = re.sub(r"[^A-Za-z0-9_]+", "_", self._target.split("://")[-1]).strip("_")
        tool_name = name or f"ask_{slug}"[:64]
        said = description or (
            f"Ask the agent {self._target} to do something and get its answer. "
            "Give the whole request in words: the agent sees nothing else of "
            "this conversation."
        )
        agent = self

        async def ask(request: str) -> str:
            ctx = _current_context()
            waiting = _waiting_on(ctx, agent)
            if waiting:
                return waiting
            try:
                # A model drives the call, and words it anew when the turn runs
                # again: the call is the same one by its place in the turn.
                answer = await agent._ask(
                    request, context_id=None, key=None, timeout=None, same_message=False
                )
            except RemoteAgentError as err:
                return f"The agent {agent._target} gave no answer: {err.message}"
            except Interrupted as pause:
                if ctx is None:
                    raise
                # Raised from inside a tool, the pause would be the tool's
                # failure to most frameworks, and a sentence to the model. The
                # questions are left with the turn instead, which pauses with
                # them once the handler returns.
                known = {q["id"] for q in ctx._deferred_interrupts}
                ctx._deferred_interrupts.extend(
                    q for q in pause.interrupts if q["id"] not in known
                )
                return _waiting_on(ctx, agent)
            return agent._said(answer)

        ask.__name__ = tool_name
        ask.__qualname__ = tool_name
        ask.__doc__ = said
        framework = _normalize_framework(framework)
        if framework in ("plain", "custom"):
            return ask
        if framework == "langgraph":
            try:
                from langchain_core.tools import StructuredTool  # noqa: PLC0415
            except ImportError as err:
                raise ImportError(
                    "as_tool('langgraph') requires langchain-core: "
                    "pip install langchain-core"
                ) from err
            return StructuredTool.from_function(
                coroutine=ask, name=tool_name, description=said
            )
        if framework == "llamaindex":
            try:
                from llama_index.core.tools import FunctionTool  # noqa: PLC0415
            except ImportError as err:
                raise ImportError(
                    "as_tool('llamaindex') requires llama-index-core: "
                    "pip install llama-index-core"
                ) from err
            return FunctionTool.from_defaults(
                async_fn=ask, name=tool_name, description=said
            )
        if framework == "openai_agents":
            try:
                from agents import function_tool  # noqa: PLC0415
            except ImportError as err:
                raise ImportError(
                    "as_tool('openai_agents') requires openai-agents: "
                    "pip install openai-agents"
                ) from err
            return function_tool(
                ask, name_override=tool_name, description_override=said
            )
        if framework == "claude_agents":
            try:
                from claude_agent_sdk import tool as sdk_tool  # noqa: PLC0415
            except ImportError as err:
                raise ImportError(
                    "as_tool('claude_agents') requires claude-agent-sdk: "
                    "pip install claude-agent-sdk"
                ) from err

            async def invoke(args: dict[str, Any]) -> dict[str, Any]:
                text = await ask(str(args.get("request") or ""))
                return {"content": [{"type": "text", "text": text}]}

            return sdk_tool(tool_name, said, {"request": str})(invoke)
        raise ValueError(
            f"Unknown framework {framework!r}. Supported: 'langgraph', "
            "'llamaindex', 'openai_agents', 'claude_agents', 'plain' "
            "(a bare coroutine function to wrap yourself)."
        )

    # endregion

    @public
    async def close(self) -> None:
        """Close the connections to the remote agent that this object opened."""
        if self._owns_http and self._http is not None:
            await self._http.aclose()
            self._http = None
            self._card = None


def _waiting_on(ctx: HandlerContext | None, agent: RemoteAgent) -> str:
    """What a tool tells the model while the turn has a question of this agent's open; empty when it has none."""
    if ctx is None:
        return ""
    name = agent._card.name if agent._card is not None else agent._target
    asked = [
        str(q.get("message") or q.get("id"))
        for q in ctx._deferred_interrupts
        if (q.get("metadata") or {}).get("remote_agent") == name
    ]
    if not asked:
        return ""
    return (
        f"The agent {agent._target} needs an answer from the person before it can "
        f"go on: {' '.join(asked)} The person is being asked now. Do not call this "
        "tool again and do not answer for them; end your reply here."
    )


def _webhook_refused(err: RemoteAgentError) -> bool:
    """Whether a remote agent turned a message down for the notification config it carried."""
    cause = err.__cause__
    return type(cause).__name__ in (
        "InvalidParamsError",
        "PushNotificationNotSupportedError",
    )


def _task_id(event: Any) -> str | None:
    """The task a stream response is about."""
    if event.HasField("task"):
        return event.task.id or None
    if event.HasField("status_update"):
        return event.status_update.task_id or None
    if event.HasField("artifact_update"):
        return event.artifact_update.task_id or None
    return None


def _event(event: Any) -> RemoteEvent:
    """One stream response, said simply."""
    if event.HasField("task"):
        task = event.task
        return RemoteEvent(
            "task",
            _task_text(task),
            _state_name(task.status.state),
            task.id,
            task,
        )
    if event.HasField("status_update"):
        update = event.status_update
        return RemoteEvent(
            "status",
            _text_of_parts(update.status.message.parts),
            _state_name(update.status.state),
            update.task_id,
            update,
        )
    if event.HasField("artifact_update"):
        update = event.artifact_update
        reply = update.artifact.artifact_id == "response"
        return RemoteEvent(
            "delta" if reply else "artifact",
            _text_of_parts(update.artifact.parts),
            None,
            update.task_id,
            update,
        )
    return RemoteEvent(
        "message", _text_of_parts(event.message.parts), None, None, event.message
    )


def _grpc_channel(url: str) -> Any:
    """A TLS channel to an agent's gRPC address, verified like every other call out."""
    import certifi  # noqa: PLC0415
    import grpc  # noqa: PLC0415

    with open(certifi.where(), "rb") as roots:
        pem = roots.read()
    gateway_ca = (os.environ.get("HOPSWORKS_AGENT_GATEWAY_CA") or "").strip()
    if gateway_ca:
        pem += b"\n" + gateway_ca.encode()
    return grpc.aio.secure_channel(
        url.split("://")[-1], grpc.ssl_channel_credentials(root_certificates=pem)
    )


@public
def remote_agent(
    target: str,
    *,
    headers: dict[str, str] | None = None,
    bindings: list[str] | None = None,
    streaming: bool | None = None,
    trusted_issuers: list[str] | None = None,
    require_signed: bool = False,
    timeout: float | None = None,
    httpx_client: Any = None,
) -> RemoteAgent:
    """Another agent to call over A2A: a deployment of this project by name, or any A2A agent by URL.

    A name is looked up in the project's agent directory and the agent is called with this deployment's own key, so it works only inside a Hopsworks agent deployment.
    A URL is called with the `headers` given and nothing else: this deployment's key is never sent to an address the author wrote.
    Nothing is contacted until the first call, so this can be made at import time.

    Example:
        ```python
        from hopsworks_agents.protocol import remote_agent

        pricing = remote_agent("pricing-assistant")
        partner = remote_agent(
            "https://agents.partner.example.com/quotes",
            headers={"Authorization": f"Bearer {partner_token}"},
        )
        ```

    Parameters:
        target: The name of an agent deployment in this project, or the base URL (or hostname) of any A2A agent.
        headers: The headers every request carries, such as the credentials an agent outside the project asks for.
        bindings: The A2A bindings to use, in order of preference, from `JSONRPC`, `HTTP+JSON` and `GRPC`; by default the first of JSON-RPC and HTTP+JSON the agent's card lists.
        streaming: Whether to follow a task over the agent's stream; by default when its card says it streams, and by reading the task otherwise.
        trusted_issuers: The JWKS URLs of the issuers whose signature on the card is checked, besides this cluster's own.
        require_signed: Whether to refuse an agent whose card carries no signature of a trusted issuer.
        timeout: How many seconds one request may take.
        httpx_client: An `httpx.AsyncClient` to make the requests with, for a transport or trust of the caller's own; it is not closed by the agent.

    Returns:
        The agent, to `ask`, `stream` or hand to a model with `as_tool`.

    Raises:
        ValueError: The target is empty.
    """
    return RemoteAgent(
        target,
        headers=headers,
        bindings=bindings,
        streaming=streaming,
        trusted_issuers=trusted_issuers,
        require_signed=require_signed,
        timeout=timeout,
        httpx_client=httpx_client,
    )
