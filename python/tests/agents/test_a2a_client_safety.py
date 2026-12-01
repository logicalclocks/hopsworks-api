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
    RunVerifier,
    _delegated,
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
        from starlette.applications import Starlette
        from starlette.responses import JSONResponse
        from starlette.routing import Route

        inner = inner_app()
        jku = "http://keys.test/jwks.json"
        fetched = []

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

        async def keys(request):
            fetched.append(dict(request.headers))
            return JSONResponse({"keys": []})

        site = Starlette(
            routes=[
                Route("/.well-known/agent-card.json", card),
                Route("/jwks.json", keys),
            ]
        )
        # the client the agent makes for itself, over a transport of the test's
        monkeypatch.setattr(
            a2a_client,
            "_pinning_transport",
            lambda verify, hosts: httpx.ASGITransport(app=site),
        )

        async def scenario():
            agent = remote_agent(
                INNER,
                headers={"Authorization": "Bearer partner"},
                trusted_issuers=[jku],
            )
            with pytest.raises(RemoteAgentError) as refused:
                await agent.card()
            # a signature that does not match, by an issuer whose keys were read
            assert refused.value.code == "remote_card_refused"

        run(scenario())
        assert fetched
        assert all("authorization" not in headers for headers in fetched)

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

    def _client(self, inner, jwk, asked):
        calls = httpx.ASGITransport(app=inner)

        class Both(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request):
                if request.url.host == "inner.test":
                    return await calls.handle_async_request(request)
                asked.append(str(request.url))
                return httpx.Response(200, json={"keys": [jwk]})

        return httpx.AsyncClient(transport=Both(), base_url=INNER)

    def test_a_card_signed_under_the_public_address_is_verified(self, monkeypatch):
        jku = f"https://{self.PUBLIC_HOST}{a2a_client.JWKS_PATH}"
        inner, jwk = self._signed(monkeypatch, jku)
        monkeypatch.setenv("REST_ENDPOINT", self.REST)
        monkeypatch.setenv("HOPSWORKS_PUBLIC_HOST", self.PUBLIC_HOST)
        asked = []

        async def scenario():
            await inner._a2a._sign()
            agent = remote_agent(
                INNER, httpx_client=self._client(inner, jwk, asked), require_signed=True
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
            agent = remote_agent(INNER, httpx_client=self._client(inner, jwk, []))
            assert await agent.signature() == "untrusted_issuer"

        run(scenario())


class TestCallersDoNotMeet:
    def test_two_callers_of_one_conversation_id_get_two_remote_conversations(
        self, monkeypatch
    ):
        async def scenario():
            inner = AgentApp(name="Inner agent", description="notes its conversation")
            conversations = []

            @inner.chat
            async def inner_chat(request, ctx):
                conversations.append(ctx.conversation_id)
                return "ok"

            agent = remote(inner)
            caller = {"is": "alice"}
            monkeypatch.setattr(
                a2a_client.RemoteAgent,
                "_owner",
                staticmethod(lambda ctx: f"42\x1fuser:{caller['is']}"),
            )

            async def chat(request, ctx):
                return await agent.ask("hi")

            outer = outer_app(chat)
            await answer_of(outer, "go", context_id="shared")
            await answer_of(outer, "again", context_id="shared")
            caller["is"] = "bob"
            await answer_of(outer, "go", context_id="shared")
            alice, alice_again, bob = conversations
            assert alice == alice_again
            assert bob != alice
            assert "shared" not in alice

        run(scenario())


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
            assert time.monotonic() - started < 1.0
            inner.release.set()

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
    """A trial of one deployment that calls another agent is that trial there too, and nothing else is."""

    RUN = {"status": "RUNNING", "deploymentId": 7}

    def _verifier(self):
        return RunVerifier(lambda run_id: dict(self.RUN) if run_id == "run-1" else None)

    def _trial(self, **said):
        entries = {"hopsworks.eval.run_id": "run-1", **said}
        return parse_baggage(
            {"baggage": ",".join(f"{k}={v}" for k, v in entries.items())}
        )

    def test_the_calling_deployment_says_whose_run_it_is(self, monkeypatch):
        monkeypatch.setenv("DEPLOYMENT_ID", "7")
        sent = _delegated("hopsworks.eval.run_id=run-1,other=x")
        assert sent.endswith(",hopsworks.eval.delegated_from=7")
        # further down the chain the run is still the first deployment's
        monkeypatch.setenv("DEPLOYMENT_ID", "8")
        assert _delegated(sent) == sent
        # baggage that names no run is not an evaluation's
        assert _delegated("other=x") == "other=x"

    def test_a_run_of_the_calling_deployment_is_accepted(self, monkeypatch):
        monkeypatch.setenv("DEPLOYMENT_ID", "8")
        trial = self._trial(**{"hopsworks.eval.delegated_from": "7"})
        assert trial.delegated_from == "7"
        assert self._verifier().verify(trial) is True

    def test_a_run_of_some_other_deployment_is_not(self, monkeypatch):
        monkeypatch.setenv("DEPLOYMENT_ID", "8")
        verifier = self._verifier()
        # not delegated at all, and delegated by a deployment the run does not target
        assert verifier.verify(self._trial()) is False
        assert (
            verifier.verify(self._trial(**{"hopsworks.eval.delegated_from": "9"}))
            is False
        )

    def test_accepting_a_delegated_run_does_not_accept_it_undelegated(
        self, monkeypatch
    ):
        monkeypatch.setenv("DEPLOYMENT_ID", "8")
        verifier = self._verifier()
        assert verifier.verify(self._trial(**{"hopsworks.eval.delegated_from": "7"}))
        assert verifier.verify(self._trial()) is False

    @pytest.mark.parametrize("per_request", [True, False])
    def test_both_kinds_of_inner_agent_take_the_turn_as_a_trial(
        self, monkeypatch, per_request
    ):
        monkeypatch.setenv("DEPLOYMENT_ID", "8")
        inner = AgentApp(name="Inner agent", eval_per_request=per_request)
        inner._eval_verifier = self._verifier()
        ctx = SimpleNamespace(evaluation=None, _eval_labelled=False)
        headers = {
            "baggage": "hopsworks.eval.run_id=run-1,hopsworks.eval.delegated_from=7"
        }
        assert run(inner._attach_evaluation(ctx, headers)) is None
        # labelled as the trial it is, and run as one where the agent's tools check
        assert ctx._eval_labelled is True
        assert (ctx.evaluation is not None) is per_request

    def test_the_baggage_a_call_carries_says_so(self, monkeypatch):
        pytest.importorskip("opentelemetry.sdk")
        from opentelemetry import baggage, context

        monkeypatch.setenv("DEPLOYMENT_ID", "7")
        token = context.attach(baggage.set_baggage("hopsworks.eval.run_id", "run-1"))
        try:
            carried = a2a_client._trace_headers()["baggage"]
        finally:
            context.detach(token)
        assert "hopsworks.eval.run_id=run-1" in carried
        assert "hopsworks.eval.delegated_from=7" in carried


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
