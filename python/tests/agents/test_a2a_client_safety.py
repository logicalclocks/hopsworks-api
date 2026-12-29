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
"""What a call to another agent must not do: send credentials elsewhere, mix callers, repeat an action, or guess.

The cases a review of the client side of A2A asked for, beside the ones in
``test_a2a_client``.
"""

from __future__ import annotations

import asyncio
import base64
import json
import time
from dataclasses import replace
from types import SimpleNamespace

import httpx
import pytest


pytest.importorskip("fastapi")
pytest.importorskip("a2a")

from a2a.types import Role, Task, TaskState, TaskStatus
from fastapi import Request  # noqa: TC002 -- FastAPI resolves the annotation at runtime
from fastapi.testclient import TestClient
from google.protobuf.json_format import MessageToDict
from hopsworks_agents.protocol import (
    AgentApp,
    RemoteAgentError,
    a2a,
    a2a_client,
    a2a_delegations,
    a2a_store,
    pending,
    remote_agent,
)
from hopsworks_agents.protocol.a2a import A2AConfig
from hopsworks_agents.protocol.evaluation import (
    DELEGATION_TYPE,
    RunVerifier,
    _outgoing,
    parse_baggage,
)

from tests.agents.test_a2a import (
    state_name,
    text_of,
    user_message,
)
from tests.agents.test_a2a_client import (  # noqa: F401 -- fast_polls applies here too
    INNER,
    answer_of,
    fast_polls,
    inner_app,
    outer_app,
    remote,
    reply_text,
    run,
    tasks_of,
    until,
)


def from_now(seconds):
    return time.monotonic() + seconds


class TestWhereCredentialsGo:
    """The credentials for an agent go to the address the author named, and nowhere a card or a signature points."""

    ELSEWHERE = "https://api.elsewhere.test"

    @pytest.fixture
    def public(self, monkeypatch):
        monkeypatch.setattr(a2a, "_resolve", lambda host, port: ["93.184.216.34"])

    def test_the_issuers_keys_are_fetched_without_them(self, monkeypatch):
        """Also when the caller brought a client that sends credentials wherever it goes."""
        from starlette.applications import Starlette
        from starlette.responses import JSONResponse
        from starlette.routing import Route

        inner = inner_app()
        jku = "http://keys.test/jwks.json"
        fetched = []
        through_the_callers_client = []

        async def card(request):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=inner), base_url=INNER
            ) as http:
                served = (await http.get("/.well-known/agent-card.json")).json()
            protected = base64.urlsafe_b64encode(
                json.dumps({"alg": "ES256", "kid": "k1", "jku": jku}).encode()
            ).decode()
            served["signatures"] = [{"protected": protected, "signature": "AAAA"}]
            return JSONResponse(served)

        async def keys_by_mistake(request):
            through_the_callers_client.append(dict(request.headers))
            return JSONResponse({"keys": []})

        site = Starlette(
            routes=[
                Route("/.well-known/agent-card.json", card),
                Route("/jwks.json", keys_by_mistake),
            ]
        )

        def issuer(request):
            fetched.append(dict(request.headers))
            return httpx.Response(200, json={"keys": []})

        async def issuer_client():
            return httpx.AsyncClient(transport=httpx.MockTransport(issuer))

        monkeypatch.setattr(a2a_client, "_issuer_client", issuer_client)

        async def scenario():
            mine = httpx.AsyncClient(
                transport=httpx.ASGITransport(app=site),
                headers={"Authorization": "Bearer partner"},
            )
            agent = remote_agent(INNER, httpx_client=mine, trusted_issuers=[jku])
            with pytest.raises(RemoteAgentError) as refused:
                await agent.card()
            # a signature that does not match, by an issuer whose keys were read
            assert refused.value.code == "remote_card_refused"

        run(scenario())
        assert len(fetched) == 1
        assert "authorization" not in fetched[0]
        assert not through_the_callers_client

    def test_an_interface_at_another_address_is_not_called_with_them(self, public):
        inner = inner_app(public_url=self.ELSEWHERE)

        async def scenario():
            agent = remote(inner, headers={"Authorization": "Bearer partner"})
            with pytest.raises(RemoteAgentError) as refused:
                await agent.ask("hi")
            assert refused.value.code == "remote_card_refused"
            assert not inner.seen

        run(scenario())

    def test_a_host_the_author_listed_is_sent_them(self, public):
        inner = inner_app(public_url=self.ELSEWHERE)
        seen = []

        @inner.middleware("http")
        async def note(request, call_next):
            seen.append((request.url.hostname, request.headers.get("authorization")))
            return await call_next(request)

        async def scenario():
            agent = remote(
                inner,
                headers={"Authorization": "Bearer partner"},
                credential_hosts=["api.elsewhere.test"],
            )
            assert await agent.ask("hi") == "inner says hi"

        run(scenario())
        assert ("api.elsewhere.test", "Bearer partner") in seen

    def test_an_interface_elsewhere_is_reached_at_the_address_that_was_checked(
        self, public, monkeypatch
    ):
        sent = []

        async def handle(self, request):
            sent.append(request)
            return httpx.Response(200, json={})

        monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", handle)

        async def scenario():
            transport = a2a_client._pinning_transport(
                True, {("api.elsewhere.test", 443)}
            )
            async with httpx.AsyncClient(transport=transport) as http:
                await http.post("https://api.elsewhere.test/a2a", json={})
                await http.get("https://named.test/card")

        run(scenario())
        pinned, named = sent
        assert pinned.url.host == "93.184.216.34"
        assert pinned.url.path == "/a2a"
        assert pinned.headers["host"] == "api.elsewhere.test"
        assert pinned.extensions["sni_hostname"] == "api.elsewhere.test"
        # the host the author named is reached as usual
        assert named.url.host == "named.test"

    def test_a_client_the_caller_brought_is_not_sent_elsewhere(self, public):
        inner = inner_app(public_url=self.ELSEWHERE)

        async def scenario():
            # no credentials, so the interface could be called, but only at
            # an address that was checked, which this client cannot be held to
            with pytest.raises(RemoteAgentError) as refused:
                await remote(inner).ask("hi")
            assert refused.value.code == "remote_card_refused"

        run(scenario())


class TestTheClustersOwnSignature:
    """A card the cluster signed names the cluster's public address; a deployment reads the keys from inside."""

    PUBLIC_HOST = "hopsworks.example.com"
    REST = "https://glassfish.internal:8182"

    def _signed(self, monkeypatch, jku):
        from cryptography.hazmat.primitives.asymmetric import ec
        from jwt import api_jws
        from jwt.algorithms import ECAlgorithm

        key = ec.generate_private_key(ec.SECP256R1())

        class Platform:
            configured = True
            deployment_id = "42"
            project_id = "119"

            def _post_as_deployment(self, url, body):
                token = api_jws.encode(
                    payload=body["payload"].encode(),
                    key=key,
                    algorithm="ES256",
                    headers={"typ": "JOSE", "kid": "k1", "jku": jku},
                )
                protected, _, signature = token.split(".")
                return {"signature": {"protected": protected, "signature": signature}}

        monkeypatch.setenv("HOPSWORKS_AGENT_PUBLIC_URL", INNER)
        monkeypatch.setenv("HOPSWORKS_AGENT_CARD_SIGN_URL", f"{self.REST}/sign")
        inner = inner_app(platform=Platform(), a2a=A2AConfig(task_store="memory"))
        jwk = {**json.loads(ECAlgorithm.to_jwk(key.public_key())), "kid": "k1"}
        return inner, jwk

    def _client(self, inner, jwk, asked, monkeypatch):
        def keys(request):
            asked.append(str(request.url))
            return httpx.Response(200, json={"keys": [jwk]})

        async def issuer_client():
            return httpx.AsyncClient(transport=httpx.MockTransport(keys))

        monkeypatch.setattr(a2a_client, "_issuer_client", issuer_client)
        return httpx.AsyncClient(
            transport=httpx.ASGITransport(app=inner), base_url=INNER
        )

    def test_a_card_signed_under_the_public_address_is_verified(self, monkeypatch):
        jku = f"https://{self.PUBLIC_HOST}{a2a_client.JWKS_PATH}"
        inner, jwk = self._signed(monkeypatch, jku)
        monkeypatch.setenv("REST_ENDPOINT", self.REST)
        monkeypatch.setenv("HOPSWORKS_PUBLIC_HOST", self.PUBLIC_HOST)
        asked = []

        async def scenario():
            await inner._a2a._sign()
            agent = remote_agent(
                INNER,
                httpx_client=self._client(inner, jwk, asked, monkeypatch),
                require_signed=True,
            )
            assert await agent.signature() == "verified"
            assert await agent.ask("hi") == "inner says hi"

        run(scenario())
        # read from inside the cluster, not at the address the signature names
        assert asked == [self.REST + a2a_client.JWKS_PATH]

    def test_another_clusters_signature_is_not_this_clusters(self, monkeypatch):
        jku = f"https://other.example.com{a2a_client.JWKS_PATH}"
        inner, jwk = self._signed(monkeypatch, jku)
        monkeypatch.setenv("REST_ENDPOINT", self.REST)
        monkeypatch.setenv("HOPSWORKS_PUBLIC_HOST", self.PUBLIC_HOST)

        async def scenario():
            await inner._a2a._sign()
            agent = remote_agent(
                INNER, httpx_client=self._client(inner, jwk, [], monkeypatch)
            )
            assert await agent.signature() == "untrusted_issuer"

        run(scenario())


class TestCallersDoNotMeet:
    """Two callers of a private agent who choose the same conversation id get two conversations with the remote agent."""

    def _notes(self):
        inner = AgentApp(name="Inner agent", description="notes its conversation")
        inner.conversations = []

        @inner.chat
        async def inner_chat(request, ctx):
            inner.conversations.append(ctx.conversation_id)
            return "ok"

        return inner

    def _asked_by(self, outer, callers):
        body = {
            "message": {"role": "user", "content": [{"type": "text", "text": "go"}]},
            "conversation_id": "shared",
        }
        with TestClient(outer) as client:
            for caller in callers:
                answered = client.post(
                    "/v1/chat", json=body, headers={"x-hopsworks-principal": caller}
                )
                assert answered.status_code == 200, answered.text

    @pytest.mark.parametrize("a2a_served", [False, None])
    def test_a_private_agent_keeps_them_apart_whether_or_not_it_serves_a2a(
        self, a2a_served
    ):
        inner = self._notes()
        agent = remote(inner)

        async def chat(request, ctx):
            return await agent.ask("hi")

        outer = outer_app(chat, memory_routes=False, a2a=a2a_served)
        assert (outer._a2a is None) is (a2a_served is False)
        self._asked_by(outer, ["user:alice", "user:alice", "user:bob"])
        alice, alice_again, bob = inner.conversations
        assert alice == alice_again
        assert bob != alice
        assert "shared" not in alice

    def test_their_records_are_filed_apart_too(self):
        inner = self._notes()
        agent = remote(inner)
        owners = []

        async def chat(request, ctx):
            owners.append(a2a_client.RemoteAgent._owner(ctx))
            return await agent.ask("hi")

        outer = outer_app(chat, memory_routes=False, a2a=False)
        self._asked_by(outer, ["user:alice", "user:bob"])
        assert owners[0] != owners[1]
        assert owners[0].endswith("user:alice")

    def test_a_shared_agent_has_one_conversation_per_conversation_id(self):
        inner = self._notes()
        agent = remote(inner)

        async def chat(request, ctx):
            return await agent.ask("hi")

        outer = outer_app(chat, a2a=False)
        self._asked_by(outer, ["user:alice", "user:bob"])
        assert inner.conversations[0] == inner.conversations[1]


class TestALostRun:
    """A run can be lost at any point: the next one neither repeats what the remote agent did nor guesses."""

    async def _paused_after_asking(self, agent):
        async def chat(request, ctx):
            quote = await agent.ask("price it")
            accepted = ctx.interrupt(f"Accept {quote}?", key="accept")
            return f"{quote}, accepted: {accepted.payload}"

        outer = outer_app(chat)
        paused = await answer_of(outer, "go", context_id="c1")
        assert state_name(paused) == "TASK_STATE_INPUT_REQUIRED"
        records = outer._a2a.delegations
        (record,) = list(records._records.values())
        return outer, paused, records, record

    def test_the_intent_is_recorded_before_the_message_is_sent(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            at_send = []

            @inner.middleware("http")
            async def note(request, call_next):
                if request.method == "POST":
                    at_send.append(
                        [(r.task_id, r.message_id) for r in records._records.values()]
                    )
                return await call_next(request)

            async def chat(request, ctx):
                return await agent.ask("price it")

            outer = outer_app(chat)
            records = outer._a2a.delegations
            await answer_of(outer, "go", context_id="c1")
            ((task_id, message_id),) = at_send[0]
            assert task_id == ""
            assert message_id

        run(scenario())

    def test_a_task_whose_id_never_came_back_is_found_by_its_message(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            outer, paused, records, record = await self._paused_after_asking(agent)
            # as the run would have left it, lost before the id was stored
            await records._put(replace(record, task_id="", state=""))
            done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert reply_text(done) == "inner says price it, accepted: yes"
            assert inner.seen == ["price it"]

        run(scenario())

    def test_a_message_the_remote_agent_never_took_is_sent_again_as_it_was(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            outer, paused, records, record = await self._paused_after_asking(agent)
            await records._put(
                replace(record, task_id="", state="", message_id="never-arrived")
            )
            done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert state_name(done) == "TASK_STATE_COMPLETED"
            assert inner.seen == ["price it", "price it"]
            sent = [
                m.message_id
                for t in await tasks_of(inner)
                for m in t.history
                if m.role == Role.ROLE_USER
            ]
            assert "never-arrived" in sent

        run(scenario())

    def test_a_recovered_task_comes_back_whole(self):
        """A listing may leave a task's artifacts out; the task that is followed is read in full."""

        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            seen = []

            async def chat(request, ctx):
                task = await agent.ask_task("price it")
                seen.append([a.artifact_id for a in task.artifacts])
                ctx.interrupt("Go on?", key="go")
                return "done"

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            records = outer._a2a.delegations
            (record,) = list(records._records.values())
            await records._put(replace(record, task_id="", state=""))
            listing = agent._plain_client.list_tasks

            async def bare(request, **kwargs):
                page = await listing(request, **kwargs)
                for task in page.tasks:
                    del task.artifacts[:]
                    del task.history[:]
                return page

            agent._plain_client.list_tasks = bare
            await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert seen[0] and seen[1] == seen[0]
            assert inner.seen == ["price it"]

        run(scenario())

    def test_an_agent_that_may_have_answered_without_a_task_is_not_asked_again(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            outer, paused, records, record = await self._paused_after_asking(agent)
            await records._put(
                replace(record, task_id="", state="", message_id="never-arrived")
            )
            # any agent but a Hopsworks one: no task proves nothing
            agent._speaks_hopsworks = lambda: False
            failed = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert state_name(failed) == "TASK_STATE_FAILED"
            assert "cannot be told" in text_of(failed.status.message)
            assert inner.seen == ["price it"]

        run(scenario())

    def test_an_answer_that_came_as_a_message_is_kept_and_not_asked_for_again(self):
        async def scenario():
            from a2a.types import Message, Part

            agent = remote(inner_app())
            sent = []

            async def answers_directly(outbound, record, notify=True, *, deadline):
                sent.append(outbound.message_id)
                return Message(
                    role=Role.ROLE_AGENT,
                    message_id="reply-1",
                    parts=[Part(text="forty-two")],
                )

            agent._open = answers_directly

            async def chat(request, ctx):
                quote = await agent.ask("price it")
                accepted = ctx.interrupt(f"Accept {quote}?", key="accept")
                return f"{quote}, accepted: {accepted.payload}"

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            (record,) = list(outer._a2a.delegations._records.values())
            assert record.state == a2a_delegations.REPLIED
            done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert reply_text(done) == "forty-two, accepted: yes"
            # the run that resumed the turn sent nothing
            assert len(sent) == 1

        run(scenario())

    def test_two_calls_under_one_key_at_once_are_one_call(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)

            async def chat(request, ctx):
                first, second = await asyncio.gather(
                    agent.ask("price it", key="quote"),
                    agent.ask("price it", key="quote"),
                )
                third = await agent.ask("price it", key="quote")
                return f"{first} | {second} | {third}"

            outer = outer_app(chat)
            done = await answer_of(outer, "go", context_id="c1")
            assert reply_text(done) == " | ".join(["inner says price it"] * 3)
            assert inner.seen == ["price it"]
            assert len(await tasks_of(inner)) == 1

        run(scenario())

    def test_an_agent_that_cannot_say_is_not_asked_again(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            outer, paused, records, record = await self._paused_after_asking(agent)
            await records._put(replace(record, task_id="", state=""))

            async def no_listing(*args, **kwargs):
                raise RuntimeError("tasks/list is not served")

            agent._plain_client.list_tasks = no_listing
            failed = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert state_name(failed) == "TASK_STATE_FAILED"
            assert "cannot be told" in text_of(failed.status.message)
            assert inner.seen == ["price it"]

        run(scenario())

    def test_the_records_outlive_the_handler_until_the_final_state_is_stored(self):
        async def scenario():
            agent = remote(inner_app())

            async def chat(request, ctx):
                return await agent.ask("price it")

            outer = outer_app(chat)
            states = []
            forget = outer._forget_delegations

            async def noting(ctx):
                states.extend(state_name(t) for t in await tasks_of(outer))
                await forget(ctx)

            outer._forget_delegations = noting
            await answer_of(outer, "go", context_id="c1")
            await until(lambda: asyncio.sleep(0, states), bool)
            assert states == ["TASK_STATE_COMPLETED"]

        run(scenario())

    def test_a_paused_turn_keeps_its_records_as_long_as_it_can_be_resumed(
        self, tmp_path, monkeypatch
    ):
        pytest.importorskip("aiosqlite")
        from datetime import datetime, timedelta

        from sqlalchemy import select

        monkeypatch.setenv(
            a2a_store.DATABASE_URL_ENV, f"sqlite+aiosqlite:///{tmp_path / 'tasks.db'}"
        )
        assert a2a_delegations.RETENTION >= pending.RETENTION

        async def scenario():
            agent = remote(inner_app())

            async def chat(request, ctx):
                quote = await agent.ask("price it")
                ctx.interrupt(f"Accept {quote}?", key="accept", expires_in=90 * 86400)
                return quote

            outer = outer_app(chat)
            records = outer._a2a.delegations
            try:
                await answer_of(outer, "go", context_id="c1")
                async with outer._a2a.stores.engine.connect() as conn:
                    (row,) = (await conn.execute(select(records.table))).all()
                assert row.expires_at > datetime.utcnow() + timedelta(days=90)
            finally:
                await outer._a2a.stores.engine.dispose()

        run(scenario())

    def test_a_database_that_could_not_be_asked_is_asked_again(
        self, tmp_path, monkeypatch
    ):
        pytest.importorskip("aiosqlite")
        monkeypatch.setenv(
            a2a_store.DATABASE_URL_ENV, f"sqlite+aiosqlite:///{tmp_path / 'tasks.db'}"
        )

        async def scenario():
            async def chat(request, ctx):
                return "ok"

            outer = outer_app(chat)
            server = outer._a2a
            stored = server.delegations
            exists = stored._exists
            try:

                async def down():
                    raise ConnectionError("the database is restarting")

                stored._exists = down
                await server._find_delegations()
                # nothing was settled: the records stay with the database
                assert server.delegations is stored
                assert server._delegations_found is False
                stored._exists = exists
                await server._find_delegations()
                assert server.delegations is stored
                assert server._delegations_found is True
            finally:
                await server.stores.engine.dispose()

        run(scenario())

    def test_a_table_that_is_not_there_is_told_from_a_failed_read(self):
        assert a2a_delegations._no_such_table(
            Exception("(1146, \"Table 'p.agent_a2a_delegations' doesn't exist\")")
        )
        assert a2a_delegations._no_such_table(Exception("no such table: x"))
        assert not a2a_delegations._no_such_table(
            ConnectionError("Can't connect to MySQL server")
        )


class TestAModelsCalls:
    """A model orders and words its calls anew on every run: each call still gets its own answer."""

    def _outer(self, tool, script, told):
        runs = []

        async def chat(request, ctx):
            runs.append(1)
            calls = script[len(runs) - 1]
            for call in calls:
                told.append(await tool(*call))
            ctx.interrupt("Go on?", key="go")
            return " / ".join(told[-len(calls) :])

        return outer_app(chat)

    def test_the_same_requests_in_another_order_get_each_its_own_answer(self):
        async def scenario():
            inner = inner_app()
            tool = remote(inner).as_tool()
            told = []
            outer = self._outer(
                tool, [[("red",), ("blue",)], [("blue",), ("red",)]], told
            )
            paused = await answer_of(outer, "go", context_id="c1")
            done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert reply_text(done) == "inner says blue / inner says red"
            assert inner.seen == ["red", "blue"]

        run(scenario())

    def test_reworded_requests_are_not_guessed_at_but_put_to_the_model(self):
        async def scenario():
            inner = inner_app()
            tool = remote(inner).as_tool()
            told = []
            outer = self._outer(
                tool,
                [
                    [("red",), ("blue",)],
                    [
                        ("the blue one",),
                        ("the blue one", "r2"),
                        ("a green one", "new"),
                        ("the red one", "r1"),
                    ],
                ],
                told,
            )
            paused = await answer_of(outer, "go", context_id="c1")
            done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert state_name(done) == "TASK_STATE_COMPLETED"
            unclear, blue, green, red = told[2:]
            assert '[r1] "red"' in unclear
            assert '[r2] "blue"' in unclear
            assert "not sent" in unclear
            assert blue == "inner says blue"
            assert green == "inner says a green one"
            assert red == "inner says red"
            assert inner.seen == ["red", "blue", "a green one"]

        run(scenario())

    def test_a_new_request_ahead_of_an_earlier_one_does_not_get_its_answer(self):
        """The turn asked for red; the run that resumes it asks for blue first, then red."""

        async def scenario():
            inner = inner_app()
            tool = remote(inner).as_tool()
            told = []
            outer = self._outer(
                tool,
                [[("red",)], [("blue",), ("blue", "new"), ("red",)]],
                told,
            )
            paused = await answer_of(outer, "go", context_id="c1")
            done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert state_name(done) == "TASK_STATE_COMPLETED"
            unclear, blue, red = told[1:]
            # one earlier request, and still not taken for it
            assert '[r1] "red"' in unclear
            assert "not sent" in unclear
            assert blue == "inner says blue"
            assert red == "inner says red"
            assert inner.seen == ["red", "blue"]

        run(scenario())

    def test_a_reworded_only_request_is_put_to_the_model_too(self):
        async def scenario():
            inner = inner_app()
            tool = remote(inner).as_tool()
            told = []
            outer = self._outer(
                tool, [[("red",)], [("the red one",), ("the red one", "r1")]], told
            )
            paused = await answer_of(outer, "go", context_id="c1")
            await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert "not sent" in told[1]
            assert told[2] == "inner says red"
            assert inner.seen == ["red"]

        run(scenario())

    def test_a_name_the_model_made_up_is_put_to_it_again(self):
        async def scenario():
            inner = inner_app()
            tool = remote(inner).as_tool()
            told = []
            outer = self._outer(
                tool, [[("red",), ("blue",)], [("the red one", "r7")]], told
            )
            paused = await answer_of(outer, "go", context_id="c1")
            await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert "not sent" in told[2]
            assert inner.seen == ["red", "blue"]

        run(scenario())

    def test_a_call_put_in_ahead_of_the_others_does_not_send_them_again(self):
        """Run 1 asks A then B; the run that resumes it asks X, A, B: A and B are followed, and only X is new."""

        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            runs = []

            async def chat(request, ctx):
                runs.append(1)
                order = ["A", "B"] if len(runs) == 1 else ["X", "A", "B"]
                answers = [await agent.ask(asked) for asked in order]
                ctx.interrupt("Go on?", key="go")
                return " / ".join(answers)

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert reply_text(done) == "inner says X / inner says A / inner says B"
            assert inner.seen == ["A", "B", "X"]
            states = sorted(state_name(t) for t in await tasks_of(inner))
            # nothing was cancelled on the way
            assert states == ["TASK_STATE_COMPLETED"] * 3

        run(scenario())

    def test_a_named_call_is_followed_whatever_it_says_on_the_next_run(self):
        """A message that differs between runs (a model's words, a timestamp) is one call when the author names it."""

        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            runs = []

            async def chat(request, ctx):
                runs.append(1)
                quote = await agent.ask(f"price it, attempt {len(runs)}", key="quote")
                ctx.interrupt("Accept?", key="accept")
                return quote

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert reply_text(done) == "inner says price it, attempt 1"
            assert inner.seen == ["price it, attempt 1"]

        run(scenario())

    def test_an_unnamed_call_that_changed_is_a_new_call_and_cancels_nothing(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            runs = []

            async def chat(request, ctx):
                runs.append(1)
                quote = await agent.ask(f"price it, attempt {len(runs)}")
                ctx.interrupt("Accept?", key="accept")
                return quote

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert inner.seen == ["price it, attempt 1", "price it, attempt 2"]
            states = [state_name(t) for t in await tasks_of(inner)]
            assert states == ["TASK_STATE_COMPLETED"] * 2

        run(scenario())

    def test_earlier_that_names_nothing_is_a_sentence_not_an_error(self):
        async def scenario():
            inner = inner_app()
            tool = remote(inner).as_tool()
            told = []

            async def chat(request, ctx):
                # a model that sets `earlier` although nothing was asked before
                told.append(await tool("red", "r1"))
                told.append(await tool("red"))
                return told[-1]

            outer = outer_app(chat)
            done = await answer_of(outer, "go", context_id="c1")
            assert "names nothing" in told[0]
            assert "not sent" in told[0]
            assert reply_text(done) == "inner says red"
            assert inner.seen == ["red"]

        run(scenario())

    def test_a_handlers_own_calls_in_another_order_are_followed_too(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            runs = []

            async def chat(request, ctx):
                runs.append(1)
                order = ["red", "blue"] if len(runs) == 1 else ["blue", "red"]
                answers = [await agent.ask(colour) for colour in order]
                ctx.interrupt("Go on?", key="go")
                return " / ".join(answers)

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert reply_text(done) == "inner says blue / inner says red"
            assert inner.seen == ["red", "blue"]

        run(scenario())


class TestTheDeadline:
    def test_a_stream_that_stays_open_does_not_outlast_the_call(self):
        async def scenario():
            inner = inner_app()
            inner.release = asyncio.Event()
            agent = remote(inner)
            await agent.card()
            assert agent._streams()
            started = time.monotonic()
            with pytest.raises(RemoteAgentError) as late:
                await agent.ask("wait forever", timeout=0.05)
            assert late.value.code == "delegation_timeout"
            # the stream never ends by itself: any bound shows that the call did
            assert time.monotonic() - started < 10
            inner.release.set()

        run(scenario())

    def test_a_replays_read_of_the_task_is_inside_it(self):
        async def scenario():
            agent = remote(inner_app())
            runs = []

            async def chat(request, ctx):
                runs.append(1)
                quote = await agent.ask("price it", timeout=0.1 if len(runs) > 1 else 5)
                ctx.interrupt("Accept?", key="accept")
                return quote

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            read = agent.get_task

            async def slow(task_id, history_length=None):
                await asyncio.sleep(0.5)
                return await read(task_id, history_length)

            agent.get_task = slow
            started = time.monotonic()
            failed = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert state_name(failed) == "TASK_STATE_FAILED"
            assert "in time" in text_of(failed.status.message)
            assert time.monotonic() - started < 0.45

        run(scenario())

    def test_finding_the_agent_is_inside_it(self):
        async def scenario():
            agent = remote(inner_app())

            async def slow():
                await asyncio.sleep(0.5)

            agent._connect = slow
            with pytest.raises(RemoteAgentError) as late:
                await agent.ask("hi", timeout=0.05)
            assert late.value.code == "delegation_timeout"

        run(scenario())

    def test_whatever_is_waited_for_is_waited_for_until_the_deadline(self):
        async def scenario():
            agent = remote(inner_app())
            assert await agent._bounded(asyncio.sleep(0, "in time"), from_now(1))
            with pytest.raises(RemoteAgentError) as late:
                await agent._bounded(asyncio.sleep(5), from_now(0.02))
            assert late.value.code == "delegation_timeout"
            with pytest.raises(RemoteAgentError):
                await agent._bounded(asyncio.sleep(5), from_now(-1))

        run(scenario())


class TestWhatLeavesTheProject:
    def test_each_answer_is_held_to_what_its_own_question_asked(self):
        agent = remote_agent("https://partner.example.com")
        task = Task(
            id="t1",
            context_id="c1",
            status=TaskStatus(state=TaskState.TASK_STATE_INPUT_REQUIRED),
        )
        questions = [
            {"id": "size", "reason": "input_required"},
            {"id": "crm", "reason": "auth_required"},
        ]
        answer = SimpleNamespace(
            cancelled=False, payload={"credential_ref": "crm_token", "note": "x"}
        )
        reply = agent._reply(task, questions, {"size": answer, "crm": answer})
        sent = MessageToDict(reply.parts[0])["data"]
        # an input answer is the person's own words; a credential's name stays home
        assert sent["size"] == {"credential_ref": "crm_token", "note": "x"}
        assert sent["crm"] == {"note": "x"}

    def test_the_subject_is_added_beside_what_the_message_carries(self):
        async def scenario():
            agent = remote(inner_app())
            await agent.card()
            message = user_message(
                "hi", hopsworks={"tenant": "acme", "nested": {"a": 1}}
            )
            message.metadata.update({"app": {"ticket": 7}})
            made = agent._message(
                message,
                context_id=None,
                task_id=None,
                ctx=SimpleNamespace(subject="ada", conversation_id="c1"),
            )
            assert MessageToDict(made.metadata) == {
                "app": {"ticket": 7.0},
                "hopsworks": {
                    "tenant": "acme",
                    "nested": {"a": 1.0},
                    "subject": "ada",
                },
            }

        run(scenario())


class TestGrpcChannels:
    @pytest.fixture
    def channels(self, monkeypatch):
        grpc = pytest.importorskip("grpc")
        made = []

        class Channel:
            def __init__(self, kind, target, options=None):
                self.kind, self.target, self.options = kind, target, options
                self.closed = False

            async def close(self):
                self.closed = True

        def secure(target, credentials, options=None):
            made.append(Channel("tls", target, options))
            return made[-1]

        def insecure(target, options=None):
            made.append(Channel("plain", target, options))
            return made[-1]

        monkeypatch.setattr(grpc.aio, "secure_channel", secure)
        monkeypatch.setattr(grpc.aio, "insecure_channel", insecure)
        return made

    def _agent(self, url):
        agent = remote_agent(url)
        agent._named = a2a_client._origin(url)
        return agent

    def test_an_agent_named_over_plain_http_is_called_without_tls(self, channels):
        agent = self._agent("http://inner.agents.example.com")
        agent._grpc_channel("inner.agents.example.com:80")
        assert [(c.kind, c.target) for c in channels] == [
            ("plain", "inner.agents.example.com:80")
        ]

    def test_an_agent_named_over_https_is_called_with_tls(self, channels):
        agent = self._agent("https://inner.agents.example.com")
        agent._grpc_channel("inner.agents.example.com:443")
        assert [(c.kind, c.target) for c in channels] == [
            ("tls", "inner.agents.example.com:443")
        ]

    def test_an_interface_elsewhere_is_dialled_at_the_address_that_was_checked(
        self, channels
    ):
        agent = self._agent("https://inner.agents.example.com")
        agent._grpc_pins[("grpc.elsewhere.test", 443)] = "93.184.216.34:443"
        agent._grpc_channel("grpc.elsewhere.test:443")
        (channel,) = channels
        assert (channel.kind, channel.target) == ("tls", "93.184.216.34:443")
        assert ("grpc.ssl_target_name_override", "grpc.elsewhere.test") in (
            channel.options
        )

    def test_close_closes_the_channels_it_opened(self, channels):
        async def scenario():
            agent = self._agent("https://inner.agents.example.com")
            agent._grpc_channel("inner.agents.example.com:443")
            await agent.close()
            assert channels[0].closed
            assert agent._grpc_channels == []

        run(scenario())


class TestADelegatedEvaluation:
    """A trial of one deployment that calls another agent is that trial there too, on the platform's word for who calls."""

    RUN = {"status": "RUNNING", "deploymentId": 7}

    @pytest.fixture(autouse=True)
    def cluster(self, monkeypatch):
        from cryptography.hazmat.primitives.asymmetric import ec
        from jwt.algorithms import ECAlgorithm

        self.key = ec.generate_private_key(ec.SECP256R1())
        self.jwk = {
            **json.loads(ECAlgorithm.to_jwk(self.key.public_key())),
            "kid": "k1",
        }
        # this agent is deployment 8; the run targets deployment 7
        monkeypatch.setenv("DEPLOYMENT_ID", "8")
        monkeypatch.setattr(a2a_client, "_eval_delegations", {})

    def _delegation(self, key=None, typ=DELEGATION_TYPE, **claims):
        import jwt

        said = {
            "sub": "7",
            "aud": "8",
            "run_id": "run-1",
            "exp": int(time.time()) + 600,
            **claims,
        }
        return jwt.encode(
            said, key or self.key, algorithm="ES256", headers={"typ": typ, "kid": "k1"}
        )

    def _verifier(self):
        return RunVerifier(
            lambda run_id: dict(self.RUN) if run_id == "run-1" else None,
            keys=lambda: [self.jwk],
        )

    def _trial(self, delegation=None):
        entries = {"hopsworks.eval.run_id": "run-1"}
        if delegation:
            entries["hopsworks.eval.delegation"] = delegation
        return parse_baggage(
            {"baggage": ",".join(f"{k}={v}" for k, v in entries.items())}
        )

    def test_a_run_the_platform_says_was_passed_on_is_accepted(self):
        assert self._verifier().verify(self._trial(self._delegation())) is True

    def test_a_run_of_another_deployment_is_refused_without_the_platforms_word(self):
        assert self._verifier().verify(self._trial()) is False

    def test_what_the_request_says_of_itself_is_not_the_platforms_word(self):
        """Signed by anyone else, for another agent, for another run, by another deployment, expired, or a signed card."""
        from cryptography.hazmat.primitives.asymmetric import ec

        forged = [
            self._delegation(key=ec.generate_private_key(ec.SECP256R1())),
            self._delegation(aud="9"),
            self._delegation(run_id="run-2"),
            self._delegation(sub="9"),
            self._delegation(exp=int(time.time()) - 5),
            self._delegation(typ="JOSE"),
            "not-a-token",
        ]
        verifier = self._verifier()
        for delegation in forged:
            assert verifier.verify(self._trial(delegation)) is False, delegation

    def test_accepting_a_delegated_run_does_not_accept_it_undelegated(self):
        verifier = self._verifier()
        assert verifier.verify(self._trial(self._delegation()))
        assert verifier.verify(self._trial()) is False

    @pytest.mark.parametrize("per_request", [True, False])
    def test_both_kinds_of_inner_agent_take_the_turn_as_a_trial(self, per_request):
        inner = AgentApp(name="Inner agent", eval_per_request=per_request)
        inner._eval_verifier = self._verifier()
        ctx = SimpleNamespace(evaluation=None, _eval_labelled=False)
        headers = {
            "baggage": "hopsworks.eval.run_id=run-1,hopsworks.eval.delegation="
            + self._delegation()
        }
        assert run(inner._attach_evaluation(ctx, headers)) is None
        # labelled as the trial it is, and run as one where the agent's tools check
        assert ctx._eval_labelled is True
        assert (ctx.evaluation is not None) is per_request

    @pytest.mark.parametrize("per_request", [True, False])
    def test_neither_kind_takes_a_claim_for_one(self, per_request):
        inner = AgentApp(name="Inner agent", eval_per_request=per_request)
        inner._eval_verifier = self._verifier()
        ctx = SimpleNamespace(evaluation=None, _eval_labelled=False)
        headers = {
            "baggage": "hopsworks.eval.run_id=run-1,hopsworks.eval.delegated_from=7"
        }
        refusal = run(inner._attach_evaluation(ctx, headers))
        # an agent whose tools check refuses the turn; any other serves it unlabelled
        assert (refusal is not None) is per_request
        assert ctx.evaluation is None
        assert ctx._eval_labelled is False

    def test_the_delegation_a_turn_arrived_with_is_not_passed_on(self):
        arrived = "hopsworks.eval.run_id=run-1,hopsworks.eval.delegation=for-me,x=y"
        assert _outgoing(arrived, None) == "hopsworks.eval.run_id=run-1,x=y"
        assert _outgoing(arrived, "for-them").endswith(
            ",x=y,hopsworks.eval.delegation=for-them"
        )

    def test_a_trial_that_calls_an_agent_of_the_project_carries_the_platforms_word(
        self, monkeypatch
    ):
        pytest.importorskip("opentelemetry.sdk")
        from opentelemetry import baggage, context

        asked = []
        granted = self._delegation()

        class Platform:
            project_id = "119"
            deployment_id = "7"

            def _post_as_deployment(self, url, body):
                asked.append((url, body))
                return {"delegation": granted, "expiresAt": "2099-01-01T00:00:00Z"}

        # the agents of this case are not deployment 8: nothing here is verified
        monkeypatch.delenv("DEPLOYMENT_ID")
        monkeypatch.setenv("REST_ENDPOINT", "https://glassfish.internal:8182")
        monkeypatch.setattr(a2a_client, "_platform_client", Platform)
        inner = inner_app()
        seen = []

        @inner.middleware("http")
        async def note(request, call_next):
            seen.append(request.headers.get("baggage") or "")
            return await call_next(request)

        async def scenario():
            agent = remote(inner)
            await agent.card()
            # found by name in the project; an agent called by URL is asked nothing for
            agent._in_project = True
            agent._target = "pricing"
            token = context.attach(
                baggage.set_baggage("hopsworks.eval.run_id", "run-1")
            )
            try:
                assert await agent.ask("hi") == "inner says hi"
                assert await agent.ask("again") == "inner says again"
            finally:
                context.detach(token)

        run(scenario())
        # asked of the platform once, for this run and this agent
        assert asked == [
            (
                "https://glassfish.internal:8182/hopsworks-api/api/project/119"
                "/serving/7/agents/eval-delegation",
                {"runId": "run-1", "target": "pricing"},
            )
        ]
        sent = [b for b in seen if "hopsworks.eval.run_id=run-1" in b]
        assert sent
        assert all(f"hopsworks.eval.delegation={granted}" in b for b in sent)

    def test_an_agent_called_by_url_is_given_no_delegation(self, monkeypatch):
        pytest.importorskip("opentelemetry.sdk")
        from opentelemetry import baggage, context

        def no_platform():
            raise AssertionError("the platform is not asked for an agent outside it")

        monkeypatch.delenv("DEPLOYMENT_ID")
        monkeypatch.setattr(a2a_client, "_platform_client", no_platform)

        async def scenario():
            agent = remote(inner_app())
            token = context.attach(
                baggage.set_baggage("hopsworks.eval.run_id", "run-1")
            )
            try:
                assert await agent.ask("hi") == "inner says hi"
            finally:
                context.detach(token)

        run(scenario())


class TestANotificationThatGoesWrong:
    """A notification is only the news that a task changed: one that is lost or comes twice changes nothing else."""

    @pytest.fixture
    def reachable(self, monkeypatch):
        monkeypatch.setattr(a2a_client.secrets, "token_urlsafe", lambda n: "the-token")
        # the remote agent checks where it is told to post; here that resolves
        monkeypatch.setattr(a2a, "_resolve", lambda host, port: ["127.0.0.1"])

    async def _waiting(self, inner, agent):
        async def chat(request, ctx):
            return await agent.ask("wait for it")

        outer = outer_app(chat, public_url="http://outer.test")
        asking = asyncio.create_task(answer_of(outer, "go", context_id="c1"))
        await until(lambda: asyncio.sleep(0, dict(outer._a2a.wakeups._events)), bool)
        return outer, asking

    def test_one_that_never_arrives_leaves_the_call_to_the_next_read(self, reachable):
        async def scenario():
            inner = inner_app()
            inner.release = asyncio.Event()
            outer, asking = await self._waiting(inner, remote(inner, streaming=False))
            inner.release.set()
            # nothing is posted: the task is read, and the call ends all the same
            done = await asyncio.wait_for(asking, 5)
            assert reply_text(done) == "inner says wait for it"
            assert inner.seen == ["wait for it"]

        run(scenario())

    def test_one_that_arrives_twice_is_taken_twice_and_acted_on_once(
        self, reachable, monkeypatch
    ):
        # a read every half minute: only a notification can end the wait in time
        monkeypatch.setattr(a2a_client, "POLL_FIRST_SECONDS", 30.0)

        async def scenario():
            inner = inner_app()
            inner.release = asyncio.Event()
            outer, asking = await self._waiting(inner, remote(inner, streaming=False))
            http = httpx.AsyncClient(
                transport=httpx.ASGITransport(app=outer), base_url="http://outer.test"
            )
            headers = {a2a.NOTIFICATION_TOKEN_HEADER: "the-token"}
            inner.release.set()
            await asyncio.sleep(0.05)
            first = await http.post(a2a.NOTIFICATIONS_PATH, json={}, headers=headers)
            again = await http.post(a2a.NOTIFICATIONS_PATH, json={}, headers=headers)
            assert (first.status_code, again.status_code) == (204, 204)
            done = await asyncio.wait_for(asking, 5)
            assert reply_text(done) == "inner says wait for it"
            assert inner.seen == ["wait for it"]
            assert len(await tasks_of(inner)) == 1
            # after the turn ended the token names nothing any more
            await until(
                lambda: asyncio.sleep(0, dict(outer._a2a.delegations._records)),
                lambda found: not found,
            )
            late = await http.post(a2a.NOTIFICATIONS_PATH, json={}, headers=headers)
            assert late.status_code == 401

        run(scenario())


class TestWhatIsWorthTryingAgain:
    """An agent that answered no is not asked the same thing until the time runs out."""

    def test_a_task_the_agent_does_not_have_is_not_an_agent_out_of_reach(self):
        async def scenario():
            agent = remote(inner_app())
            with pytest.raises(RemoteAgentError) as gone:
                await agent.get_task("no-such-task")
            assert gone.value.code == "remote_task_not_found"
            assert gone.value.retryable is False

        run(scenario())

    def test_what_an_error_says_is_read_from_the_sdks_error_or_the_status_under_it(
        self,
    ):
        class TaskNotFoundError(Exception):
            pass

        status = httpx.HTTPStatusError(
            "forbidden",
            request=httpx.Request("GET", "http://x"),
            response=httpx.Response(403),
        )
        wrapped = RuntimeError("the call failed")
        wrapped.__cause__ = status
        assert a2a_client._refusal(TaskNotFoundError()) == (
            "remote_task_not_found",
            404,
        )
        assert a2a_client._refusal(wrapped) == ("remote_agent_refused", 403)
        assert a2a_client._refusal(RuntimeError("HTTP Error 401: nope")) == (
            "remote_agent_refused",
            401,
        )
        assert a2a_client._refusal(RuntimeError("HTTP Error 404: gone")) == (
            "remote_agent_not_found",
            404,
        )
        assert a2a_client._refusal(ConnectionError("reset by peer")) is None
        assert a2a_client._refusal(RuntimeError("HTTP Error 503: busy")) is None

    def test_a_wait_ends_on_a_refusal_and_says_what_it_was(self):
        async def scenario():
            inner = inner_app()
            inner.release = asyncio.Event()
            agent = remote(inner, streaming=False)
            asking = asyncio.create_task(agent.ask("wait for it", timeout=30))
            await until(lambda: asyncio.sleep(0, list(inner.seen)), bool)

            async def refused(task_id, history_length=None):
                raise agent._unreachable(
                    RuntimeError("HTTP Error 403: no longer yours")
                )

            agent.get_task = refused
            started = time.monotonic()
            with pytest.raises(RemoteAgentError) as stopped:
                await asyncio.wait_for(asking, 5)
            assert stopped.value.code == "remote_agent_refused"
            assert time.monotonic() - started < 2
            inner.release.set()

        run(scenario())

    def test_a_replay_whose_task_is_gone_asks_again(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)

            async def chat(request, ctx):
                quote = await agent.ask("price it")
                ctx.interrupt("Accept?", key="accept")
                return quote

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            (record,) = list(outer._a2a.delegations._records.values())
            # the remote agent dropped the task since
            await outer._a2a.delegations._put(replace(record, task_id="dropped"))
            done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert reply_text(done) == "inner says price it"
            assert inner.seen == ["price it", "price it"]

        run(scenario())


class TestTheRecordIsWrittenOrTheCallFails:
    def _failing(self, records, times):
        put = records._put
        left = {"n": times}

        async def flaky(record):
            # the intent goes in; the write of the task id is what fails
            if record.task_id and left["n"] > 0:
                left["n"] -= 1
                raise ConnectionError("the database went away")
            await put(record)

        records._put = flaky

    def test_a_write_that_fails_once_is_made_again(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)

            async def chat(request, ctx):
                return await agent.ask("price it")

            outer = outer_app(chat)
            self._failing(outer._a2a.delegations, 1)
            seen = []
            forget = outer._forget_delegations

            async def noting(ctx):
                seen.extend(outer._a2a.delegations._records.values())
                await forget(ctx)

            outer._forget_delegations = noting
            done = await answer_of(outer, "go", context_id="c1")
            assert reply_text(done) == "inner says price it"
            await until(lambda: asyncio.sleep(0, seen), bool)
            assert seen[0].task_id

        run(scenario())

    def test_a_write_that_keeps_failing_fails_the_call(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)

            async def chat(request, ctx):
                return await agent.ask("price it")

            outer = outer_app(chat)
            self._failing(outer._a2a.delegations, 5)
            failed = await answer_of(outer, "go", context_id="c1")
            assert state_name(failed) == "TASK_STATE_FAILED"
            assert "could not be recorded" in text_of(failed.status.message)

        run(scenario())


class TestWhatFitsInARecord:
    """Nothing a record is found by is cut short, and what cannot be kept is refused before it matters."""

    def test_a_value_is_kept_whole_or_as_its_digest_never_cut(self):
        long = "c" * 2000
        fitted = a2a_delegations._fit(long, 512)
        assert len(fitted) <= 512
        assert fitted != long[:512]
        assert a2a_delegations._fit(fitted, 512) == fitted
        assert a2a_delegations._fit("short", 512) == "short"

    def test_a_record_of_a_long_turn_and_a_long_caller_is_found_again(
        self, tmp_path, monkeypatch
    ):
        pytest.importorskip("aiosqlite")
        monkeypatch.setenv(
            a2a_store.DATABASE_URL_ENV, f"sqlite+aiosqlite:///{tmp_path / 'tasks.db'}"
        )

        async def scenario():
            async def chat(request, ctx):
                return "ok"

            outer = outer_app(chat)
            records = outer._a2a.delegations
            owner, turn = "o" * 900, "t" * 3000
            record = a2a_delegations._Delegation(
                owner=owner,
                outer=turn,
                call="0123456789abcdef#0",
                asked="a",
                remote_name="Inner agent",
                remote_url="https://" + "h" * 3000,
                task_id="task-1",
                context_id="ctx",
                state="TASK_STATE_WORKING",
                message_id="m" * 200,
            )
            try:
                await records._put(record)
                found = await records._get(owner, turn, record.call)
                # read back, it is still the same record
                assert found._id == record._id
                assert found.message_id == "m" * 200
                assert [r._id for r in await records._list(owner, turn)] == [record._id]
                changed = await records._set_state(found, "TASK_STATE_COMPLETED")
                assert (await records._get(owner, turn, record.call)).state == (
                    "TASK_STATE_COMPLETED"
                )
                await records._put(changed)
                assert len(await records._list(owner, turn)) == 1
                await records._forget(found)
                assert await records._get(owner, turn, record.call) is None
            finally:
                await outer._a2a.stores.engine.dispose()

        run(scenario())

    def test_the_name_of_a_call_is_short_whatever_the_url_and_the_key(self):
        agent = remote_agent("https://" + "h" * 3000)
        agent._url = "https://" + "h" * 3000
        assert len(agent._call_key("7")) < 32
        assert a2a_client._place(SimpleNamespace(call=agent._call_key("7"))) == 7

    def test_a_message_id_too_long_to_record_is_refused_before_it_is_sent(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)

            async def chat(request, ctx):
                message = user_message("price it")
                message.message_id = "m" * 400
                return await agent.ask(message)

            outer = outer_app(chat)
            failed = await answer_of(outer, "go", context_id="c1")
            assert state_name(failed) == "TASK_STATE_FAILED"
            assert "message id" in text_of(failed.status.message)
            assert not inner.seen

        run(scenario())

    def test_a_task_id_too_long_to_record_fails_the_call(self):
        async def scenario():
            agent = remote(inner_app())
            record = a2a_delegations._Delegation(
                owner="o",
                outer="t",
                call="c#0",
                asked="a",
                remote_name="n",
                remote_url="u",
                task_id="",
                context_id="",
                state="",
            )
            task = Task(
                id="t" * 600,
                context_id="c1",
                status=TaskStatus(state=TaskState.TASK_STATE_WORKING),
            )
            with pytest.raises(RemoteAgentError) as refused:
                await agent._file(
                    a2a_delegations._ProcessDelegations(), record, task, None
                )
            assert refused.value.code == "remote_task_unrecordable"

        run(scenario())


class TestSmallerThings:
    def test_a_message_the_caller_built_keeps_its_own_conversation(self):
        async def scenario():
            inner = AgentApp(name="Inner agent", description="notes its conversation")
            conversations = []

            @inner.chat
            async def inner_chat(request, ctx):
                conversations.append(ctx.conversation_id)
                return "ok"

            agent = remote(inner)

            async def chat(request, ctx):
                await agent.ask(user_message("hi", context_id="the-callers-own"))
                await agent.ask("hi again")
                return "done"

            await answer_of(outer_app(chat), "go", context_id="c1")
            assert conversations[0] == "the-callers-own"
            assert conversations[1] != "the-callers-own"

        run(scenario())

    def test_a_request_answered_only_when_the_task_ends_is_given_as_long_as_a_call(
        self,
    ):
        async def scenario():
            agent = remote(inner_app())
            await agent.card()
            assert agent._call().timeout is None
            assert agent._call(blocking=True).timeout == (
                a2a_client.DEFAULT_DELEGATION_TIMEOUT
            )
            mine = remote(inner_app(), timeout=7.0)
            await mine.card()
            # the author's own word for it stands
            assert mine._call(blocking=True).timeout == 7.0

        run(scenario())

    def test_a_key_the_cluster_began_to_sign_with_is_read_at_once(self):
        from hopsworks_agents.protocol.evaluation import _delegator_of

        calls = []

        def keys():
            calls.append("cached")
            return [{"kid": "old"}]

        def refresh():
            calls.append("fresh")
            return [{"kid": "old"}]

        keys.refresh = refresh
        import jwt
        from cryptography.hazmat.primitives.asymmetric import ec

        token = jwt.encode(
            {"sub": "7", "aud": "8", "run_id": "run-1", "exp": int(time.time()) + 60},
            ec.generate_private_key(ec.SECP256R1()),
            algorithm="ES256",
            headers={"typ": DELEGATION_TYPE, "kid": "new"},
        )
        trial = parse_baggage(
            {
                "baggage": f"hopsworks.eval.run_id=run-1,hopsworks.eval.delegation={token}"
            }
        )
        assert _delegator_of(trial, "8", keys) is None
        assert calls == ["cached", "fresh"]


class TestAnAuthorsOwnNotificationRoute:
    """The notification path is the one a callback key opens: an author who receives pushes of their own keeps their route."""

    def _receiver(self):
        async def chat(request, ctx):
            return "ok"

        app = outer_app(chat, public_url="http://outer.test")
        app.received = []

        @app.post(a2a.NOTIFICATIONS_PATH)
        async def mine(request: Request):
            app.received.append(
                {
                    "token": request.headers.get(a2a.NOTIFICATION_TOKEN_HEADER),
                    "body": await request.json(),
                }
            )
            return {"taken": True}

        return app

    def test_a_notification_this_agent_did_not_ask_for_reaches_the_authors_route(self):
        app = self._receiver()
        with TestClient(app) as client:
            answered = client.post(
                a2a.NOTIFICATIONS_PATH,
                json={"statusUpdate": {"taskId": "t1"}},
                headers={a2a.NOTIFICATION_TOKEN_HEADER: "someone-elses"},
            )
            assert answered.status_code == 200, answered.text
            assert answered.json() == {"taken": True}
            # with no token at all, too
            assert client.post(a2a.NOTIFICATIONS_PATH, json={}).status_code == 200
        assert app.received == [
            {"token": "someone-elses", "body": {"statusUpdate": {"taskId": "t1"}}},
            {"token": None, "body": {}},
        ]

    def test_a_notification_of_a_task_this_agent_opened_is_still_the_sdks(
        self, monkeypatch
    ):
        monkeypatch.setattr(a2a_client, "POLL_FIRST_SECONDS", 30.0)
        monkeypatch.setattr(a2a_client.secrets, "token_urlsafe", lambda n: "the-token")
        monkeypatch.setattr(a2a, "_resolve", lambda host, port: ["127.0.0.1"])

        async def scenario():
            inner = inner_app()
            inner.release = asyncio.Event()
            agent = remote(inner, streaming=False)

            async def chat(request, ctx):
                return await agent.ask("wait for it")

            outer = outer_app(chat, public_url="http://outer.test")
            outer.received = []

            @outer.post(a2a.NOTIFICATIONS_PATH)
            async def mine(request: Request):
                outer.received.append(await request.json())
                return {"taken": True}

            asking = asyncio.create_task(answer_of(outer, "go", context_id="c1"))
            await until(
                lambda: asyncio.sleep(0, dict(outer._a2a.wakeups._events)), bool
            )
            http = httpx.AsyncClient(
                transport=httpx.ASGITransport(app=outer), base_url="http://outer.test"
            )
            inner.release.set()
            await asyncio.sleep(0.05)
            posted = await http.post(
                a2a.NOTIFICATIONS_PATH,
                json={"mine": False},
                headers={a2a.NOTIFICATION_TOKEN_HEADER: "the-token"},
            )
            # taken by the SDK, which wakes the call; the author's route never saw it
            assert posted.status_code == 204
            done = await asyncio.wait_for(asking, 5)
            assert reply_text(done) == "inner says wait for it"
            assert outer.received == []
            other = await http.post(
                a2a.NOTIFICATIONS_PATH,
                json={"mine": True},
                headers={a2a.NOTIFICATION_TOKEN_HEADER: "another"},
            )
            assert other.status_code == 200
            assert outer.received == [{"mine": True}]

        run(scenario())

    def test_without_a_route_of_the_authors_an_unknown_notification_is_refused(self):
        async def chat(request, ctx):
            return "ok"

        with TestClient(outer_app(chat)) as client:
            refused = client.post(
                a2a.NOTIFICATIONS_PATH,
                json={},
                headers={a2a.NOTIFICATION_TOKEN_HEADER: "guess"},
            )
            assert refused.status_code == 401
            assert refused.json()["detail"]["code"] == "unknown_notification"
            # another method on the path is not the route
            assert client.get(a2a.NOTIFICATIONS_PATH).status_code == 405
