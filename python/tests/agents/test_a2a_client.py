"""Calling another agent over A2A: ``remote_agent`` against an ``AgentApp`` in the same process.

The remote agent is an ``AgentApp`` reached over httpx's ASGI transport, so
both ends are the real ones: the SDK client on one side, the SDK's request
handler on the other.
"""

from __future__ import annotations

import asyncio
import time

import httpx
import pytest


pytest.importorskip("fastapi")
pytest.importorskip("a2a")

from a2a.types import ListTasksRequest, TaskState
from fastapi.testclient import TestClient
from hopsworks_agents.protocol import (
    AgentApp,
    AgentError,
    RemoteAgentError,
    a2a_client,
    a2a_delegations,
    a2a_store,
    remote_agent,
)
from hopsworks_agents.protocol.a2a import (
    NOTIFICATION_TOKEN_HEADER,
    NOTIFICATIONS_PATH,
    A2AConfig,
)
from hopsworks_agents.protocol.context import Interrupted

from tests.agents.test_a2a import (
    connect,
    send,
    state_name,
    task_of,
    text_of,
    user_message,
)


INNER = "http://inner.test"


def run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def fast_polls(monkeypatch):
    """A read of the remote task every few milliseconds, not every few seconds."""
    monkeypatch.setattr(a2a_client, "POLL_FIRST_SECONDS", 0.02)
    monkeypatch.setattr(a2a_client, "POLL_MAX_SECONDS", 0.05)
    monkeypatch.delenv("DEPLOYMENT_ID", raising=False)
    monkeypatch.delenv(a2a_store.DATABASE_URL_ENV, raising=False)
    # the records of a process without an app of its own are the module's
    monkeypatch.setattr(
        a2a_client, "_process_delegations", a2a_delegations._ProcessDelegations()
    )


def inner_app(**kwargs):
    """The agent that is called: echoes, asks when told to, fails when told to."""
    app = AgentApp(name="Inner agent", description="the one that is called", **kwargs)
    app.seen = []
    app.release = None

    @app.chat
    async def chat(request, ctx):
        app.seen.append(request.text)
        if request.text.startswith("ask"):
            answer = ctx.interrupt("Which colour?", key="colour")
            if answer.cancelled:
                return "no colour then"
            return f"inner got {answer.payload}"
        if request.text.startswith("auth"):
            answer = ctx.interrupt(
                "Sign in to the warehouse.", reason="auth_required", key="warehouse"
            )
            return f"inner authorised with {answer.payload}"
        if request.text.startswith("fail"):
            raise AgentError("The warehouse is closed.", "closed", 503, retryable=True)
        if request.text.startswith("wait") and app.release is not None:
            await app.release.wait()
        return f"inner says {request.text}"

    return app


def remote(inner, base=INNER, **kwargs):
    http = httpx.AsyncClient(transport=httpx.ASGITransport(app=inner), base_url=base)
    return remote_agent(base, httpx_client=http, **kwargs)


async def tasks_of(app):
    client, _ = await connect(app)
    return list((await client.list_tasks(ListTasksRequest())).tasks)


def outer_app(handler, **kwargs):
    app = AgentApp(name="Outer agent", description="the one that calls", **kwargs)
    app.chat(handler)
    return app


async def answer_of(app, text, *, context_id, task_id=None, parts=None):
    client, _ = await connect(app)
    return task_of(
        await send(
            client,
            user_message(text, context_id=context_id, task_id=task_id, parts=parts),
        )
    )


async def until(read, holds, timeout=5.0):
    """Read until what is read holds; what was read last."""
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        found = await read()
        if holds(found) or asyncio.get_running_loop().time() > deadline:
            assert holds(found), found
            return found
        await asyncio.sleep(0.02)


def reply_text(task):
    return "".join(
        p.text for a in task.artifacts if a.artifact_id == "response" for p in a.parts
    )


class TestCallingAnAgent:
    def test_ask_returns_the_remote_agents_answer(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            assert await agent.ask("hello") == "inner says hello"
            card = await agent.card()
            assert card.name == "Inner agent"
            assert await agent.signature() == "unsigned"

        run(scenario())

    def test_an_agent_that_does_not_stream_is_followed_by_reading_its_task(self):
        async def scenario():
            inner = inner_app()
            inner.release = asyncio.Event()
            agent = remote(inner, streaming=False)
            asking = asyncio.create_task(agent.ask("wait for it"))
            await asyncio.sleep(0.1)
            assert not asking.done()
            inner.release.set()
            assert await asyncio.wait_for(asking, 5) == "inner says wait for it"

        run(scenario())

    @pytest.mark.parametrize("binding", ["JSONRPC", "HTTP+JSON"])
    def test_the_binding_asked_for_is_the_one_used(self, binding):
        async def scenario():
            agent = remote(inner_app(), bindings=[binding])
            assert await agent.ask("hi") == "inner says hi"
            await agent.card()
            transport = type(agent._plain_client._transport).__name__.lower()
            assert ("rest" in transport) == (binding == "HTTP+JSON")

        run(scenario())

    def test_a_binding_the_agent_does_not_serve_is_refused(self):
        async def scenario():
            agent = remote(inner_app(), bindings=["GRPC"])
            with pytest.raises(RemoteAgentError) as refused:
                await agent.ask("hi")
            assert refused.value.code == "remote_card_refused"

        run(scenario())

    def test_the_raw_surface_reads_lists_and_cancels_tasks(self):
        async def scenario():
            inner = inner_app()
            inner.release = asyncio.Event()
            agent = remote(inner)
            task = await agent.send("wait a while", return_immediately=True)
            assert state_name(task) in ("TASK_STATE_SUBMITTED", "TASK_STATE_WORKING")
            listed = await agent.list_tasks(context_id=task.context_id)
            assert [t.id for t in listed.tasks] == [task.id]
            cancelled = await agent.cancel(task.id)
            assert state_name(cancelled) == "TASK_STATE_CANCELED"
            assert state_name(await agent.get_task(task.id)) == "TASK_STATE_CANCELED"

        run(scenario())

    def test_stream_yields_the_task_its_text_and_its_end(self):
        async def scenario():
            agent = remote(inner_app())
            events = [event async for event in agent.stream("hello")]
            kinds = [event.kind for event in events]
            assert kinds[0] == "task"
            assert "delta" in kinds
            assert "".join(e.text for e in events if e.kind == "delta") == (
                "inner says hello"
            )
            assert events[-1].state == "TASK_STATE_COMPLETED"

        run(scenario())

    def test_a_failed_remote_task_is_an_error_that_says_why(self):
        async def scenario():
            agent = remote(inner_app())
            with pytest.raises(RemoteAgentError) as failed:
                await agent.ask("fail please")
            assert failed.value.code == "remote_task_failed"
            assert "The warehouse is closed." in failed.value.message
            assert failed.value.retryable is True
            assert state_name(failed.value.task) == "TASK_STATE_FAILED"

        run(scenario())

    def test_a_question_asked_outside_a_turn_is_an_error_with_the_task(self):
        async def scenario():
            agent = remote(inner_app())
            with pytest.raises(RemoteAgentError) as asked:
                await agent.ask("ask me")
            assert asked.value.code == "remote_input_required"
            assert "Which colour?" in asked.value.message
            assert state_name(asked.value.task) == "TASK_STATE_INPUT_REQUIRED"

        run(scenario())

    def test_a_task_that_does_not_end_in_time_is_given_up_on_not_cancelled(self):
        async def scenario():
            inner = inner_app()
            inner.release = asyncio.Event()
            agent = remote(inner, streaming=False)
            # The timeout also covers reading the card and sending the message.
            # On a slow runner those alone took longer than 0.2 s, so the task was never created.
            with pytest.raises(RemoteAgentError) as late:
                await agent.ask("wait forever", timeout=2.0)
            assert late.value.code == "delegation_timeout"
            assert late.value.retryable is True
            states = [state_name(t) for t in await tasks_of(inner)]
            assert states == ["TASK_STATE_WORKING"]
            inner.release.set()

        run(scenario())


class TestFindingAndTrustingAnAgent:
    def test_a_name_needs_the_platform(self, monkeypatch):
        monkeypatch.delenv("REST_ENDPOINT", raising=False)

        async def scenario():
            with pytest.raises(RemoteAgentError) as missing:
                await remote_agent("pricing-assistant").ask("hi")
            assert missing.value.code == "remote_agent_not_found"

        run(scenario())

    def test_a_name_is_found_in_the_directory_and_called_with_the_deployments_key(
        self, monkeypatch
    ):
        from hopsworks_agents.protocol import platform

        monkeypatch.setenv("REST_ENDPOINT", "https://hopsworks.test")
        monkeypatch.setenv("SERVING_API_KEY", "prefix.secret")
        monkeypatch.setenv("HOPSWORKS_PROJECT_ID", "7")
        asked = []

        def directory(self, method, segments, body, **kwargs):
            asked.append((method, segments))
            return {
                "items": [
                    {"name": "other", "url": "http://other.test"},
                    {"name": "pricing-assistant", "url": INNER + "/"},
                ]
            }

        monkeypatch.setattr(platform.PlatformClient, "_request", directory)
        monkeypatch.setattr(
            platform.PlatformClient, "configured", property(lambda self: True)
        )
        inner = inner_app()
        seen = []

        @inner.middleware("http")
        async def note(request, call_next):
            seen.append(request.headers.get("authorization"))
            return await call_next(request)

        async def scenario():
            http = httpx.AsyncClient(
                transport=httpx.ASGITransport(app=inner), base_url=INNER
            )
            agent = remote_agent("pricing-assistant", httpx_client=http)
            assert await agent.ask("hi") == "inner says hi"
            assert agent._in_project is True
            assert agent._url == INNER

        run(scenario())
        assert asked == [("GET", ["agents", "cards"])]
        # on every call that takes its credentials per call; the card is read
        # with the client's own headers, which an injected client brings itself
        assert "ApiKey prefix.secret" in seen

    def test_a_name_the_directory_does_not_list_is_not_found(self, monkeypatch):
        from hopsworks_agents.protocol import platform

        monkeypatch.setenv("SERVING_API_KEY", "prefix.secret")
        monkeypatch.setattr(
            platform.PlatformClient, "configured", property(lambda self: True)
        )
        monkeypatch.setattr(
            platform.PlatformClient, "_request", lambda *a, **k: {"items": []}
        )

        async def scenario():
            with pytest.raises(RemoteAgentError) as missing:
                await remote_agent("nobody").ask("hi")
            assert missing.value.code == "remote_agent_not_found"
            assert missing.value.status_code == 404

        run(scenario())

    def test_a_url_is_never_sent_the_deployments_key(self, monkeypatch):
        monkeypatch.setenv("SERVING_API_KEY", "prefix.secret")
        inner = inner_app()
        seen = []

        @inner.middleware("http")
        async def note(request, call_next):
            seen.append(dict(request.headers))
            return await call_next(request)

        async def scenario():
            agent = remote(inner, headers={"X-Partner": "token"})
            assert await agent.ask("hi") == "inner says hi"

        run(scenario())
        assert seen
        assert all("authorization" not in headers for headers in seen)
        assert any(headers.get("x-partner") == "token" for headers in seen)

    def test_an_unsigned_card_is_refused_when_a_signature_is_required(self):
        async def scenario():
            agent = remote(inner_app(), require_signed=True)
            with pytest.raises(RemoteAgentError) as refused:
                await agent.ask("hi")
            assert refused.value.code == "remote_card_refused"

        run(scenario())

    def test_a_card_that_points_at_a_private_address_is_refused(self, monkeypatch):
        from hopsworks_agents.protocol import a2a

        inner = inner_app(public_url="http://10.0.0.7/v1/ns/inner")
        monkeypatch.setattr(a2a, "_resolve", lambda host, port: [host])

        async def scenario():
            # the card is read at one host and names another, inside the cluster
            agent = remote(inner)
            with pytest.raises(RemoteAgentError) as refused:
                await agent.ask("hi")
            assert refused.value.code == "remote_card_refused"
            assert not inner.seen

        run(scenario())

    def test_an_agent_that_cannot_be_reached_is_an_error_worth_retrying(self):
        async def scenario():
            def refuse(request):
                raise httpx.ConnectError("no route")

            http = httpx.AsyncClient(transport=httpx.MockTransport(refuse))
            agent = remote_agent("https://gone.example.com", httpx_client=http)
            with pytest.raises(RemoteAgentError) as gone:
                await agent.ask("hi")
            assert gone.value.code == "remote_agent_unreachable"
            assert gone.value.retryable is True

        run(scenario())


class TestATurnThatRunsAgain:
    def test_a_replayed_turn_follows_the_task_it_opened(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)

            async def chat(request, ctx):
                quote = await agent.ask("price it")
                accepted = ctx.interrupt(f"Accept {quote}?", key="accept")
                return f"{quote}, accepted: {accepted.payload}"

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            assert state_name(paused) == "TASK_STATE_INPUT_REQUIRED"
            done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert state_name(done) == "TASK_STATE_COMPLETED"
            assert reply_text(done) == "inner says price it, accepted: yes"
            # asked once, however often the handler ran
            assert inner.seen == ["price it"]
            assert len(await tasks_of(inner)) == 1

        run(scenario())

    def test_two_calls_of_one_turn_are_two_tasks_each_followed_again(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)

            async def chat(request, ctx):
                first = await agent.ask("one")
                second = await agent.ask("two")
                ctx.interrupt("Go on?", key="go")
                return f"{first} / {second}"

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert reply_text(done) == "inner says one / inner says two"
            assert inner.seen == ["one", "two"]

        run(scenario())

    def test_a_call_that_changed_on_the_replay_opens_a_new_task(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            runs = []

            async def chat(request, ctx):
                runs.append(1)
                # what a model does: not the same words twice
                quote = await agent.ask(f"price it, attempt {len(runs)}")
                ctx.interrupt("Accept?", key="accept")
                return quote

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert reply_text(done) == "inner says price it, attempt 2"
            assert inner.seen == ["price it, attempt 1", "price it, attempt 2"]

        run(scenario())

    def test_a_key_names_the_call_whatever_its_place_in_the_turn(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            runs = []

            async def chat(request, ctx):
                runs.append(1)
                if len(runs) > 1:
                    # the replay makes another call first
                    await agent.ask("something else", key="extra")
                quote = await agent.ask("price it", key="quote")
                ctx.interrupt("Accept?", key="accept")
                return quote

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
            assert inner.seen == ["price it", "something else"]

        run(scenario())

    def test_a_finished_turn_leaves_no_record_behind(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)

            async def chat(request, ctx):
                return await agent.ask("price it")

            outer = outer_app(chat)
            done = await answer_of(outer, "go", context_id="c1")
            assert state_name(done) == "TASK_STATE_COMPLETED"
            # dropped once the task's final state is stored
            await until(
                lambda: asyncio.sleep(0, dict(outer._a2a.delegations._records)),
                lambda found: not found,
            )
            # the next task of the conversation asks again
            await answer_of(outer, "go", context_id="c1")
            assert inner.seen == ["price it", "price it"]

        run(scenario())

    def test_a_new_turn_of_a_conversation_does_not_take_up_an_abandoned_one(self):
        """Outside A2A a turn is not a task: the conversation is the key, and a new message starts clean."""
        inner = inner_app()
        agent = remote(inner)

        async def chat(request, ctx):
            quote = await agent.ask("price it")
            ctx.interrupt("Accept?", key="accept")
            return quote

        outer = outer_app(chat)
        body = {
            "message": {"role": "user", "content": [{"type": "text", "text": "go"}]},
            "conversation_id": "c9",
        }
        # one event loop for both requests, as on a running server
        with TestClient(outer) as client:
            first = client.post("/v1/chat", json=body)
            assert first.status_code == 200, first.text
            # the person never answers; they write again instead
            second = client.post("/v1/chat", json=body)
            assert second.status_code == 200, second.text
        assert inner.seen == ["price it", "price it"]

    def test_the_records_are_kept_in_the_database_when_tasks_are(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setenv(
            a2a_store.DATABASE_URL_ENV, f"sqlite+aiosqlite:///{tmp_path / 'a2a.db'}"
        )

        async def scenario():
            inner = inner_app(a2a=A2AConfig(task_store="memory"))
            agent = remote(inner)

            async def chat(request, ctx):
                quote = await agent.ask("price it")
                accepted = ctx.interrupt(f"Accept {quote}?", key="accept")
                return f"{quote}, accepted: {accepted.payload}"

            outer = outer_app(chat)
            records = outer._a2a.delegations
            assert records.durable
            assert outer._a2a._capabilities()["delegations"] == "database"

            async def rows():
                from sqlalchemy import select

                async with outer._a2a.stores.engine.connect() as conn:
                    return (await conn.execute(select(records.table))).all()

            try:
                paused = await answer_of(outer, "go", context_id="c1")
                assert state_name(paused) == "TASK_STATE_INPUT_REQUIRED"
                (row,) = await rows()
                (inner_task,) = await tasks_of(inner)
                assert row.remote_task_id == inner_task.id
                assert row.remote_name == "Inner agent"
                assert row.remote_url == INNER
                assert row.state == "TASK_STATE_COMPLETED"
                assert row.owner == "local"
                done = await answer_of(outer, "yes", context_id="c1", task_id=paused.id)
                assert reply_text(done) == "inner says price it, accepted: yes"
                assert inner.seen == ["price it"]
                # the finished turn's record goes once its final state is stored
                await until(rows, lambda found: found == [])
            finally:
                await outer._a2a.stores._close()

        run(scenario())

    def test_stored_records_are_replaced_forgotten_and_expired(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setenv(
            a2a_store.DATABASE_URL_ENV, f"sqlite+aiosqlite:///{tmp_path / 'a2a.db'}"
        )

        async def scenario():
            from sqlalchemy import update

            outer = outer_app(lambda request, ctx: "ok")
            records = outer._a2a.delegations
            record = a2a_delegations._Delegation(
                owner="local",
                outer="task-1",
                call="call-0",
                asked="x",
                remote_name="Inner agent",
                remote_url=INNER,
                task_id="t1",
                context_id="c1",
                state="TASK_STATE_WORKING",
            )
            try:
                assert await records._exists()
                await records._put(record)
                await records._put(a2a_delegations.replace(record, task_id="t2"))
                found = await records._get("local", "task-1", "call-0")
                assert found.task_id == "t2"
                changed = await records._set_state(found, "TASK_STATE_COMPLETED")
                assert changed.state == "TASK_STATE_COMPLETED"
                again = await records._get("local", "task-1", "call-0")
                assert again.state == "TASK_STATE_COMPLETED"
                # another turn's record is left alone by this turn's clearing
                other = a2a_delegations.replace(record, outer="task-2")
                await records._put(other)
                await records._clear("local", "task-1")
                assert await records._get("local", "task-1", "call-0") is None
                assert await records._get("local", "task-2", "call-0") is not None
                assert await records._expire() == 0
                async with outer._a2a.stores.engine.begin() as conn:
                    from datetime import datetime, timedelta

                    await conn.execute(
                        update(records.table).values(
                            expires_at=datetime.utcnow() - timedelta(seconds=1)
                        )
                    )
                assert await records._expire() == 1
                await records._forget(other)
            finally:
                await outer._a2a.stores._close()

        run(scenario())


class TestQuestionsOfTheRemoteAgent:
    def test_a_remote_question_pauses_the_calling_turn_and_its_answer_is_passed_on(
        self,
    ):
        async def scenario():
            inner = inner_app()
            agent = remote(inner)

            async def chat(request, ctx):
                return "outer: " + await agent.ask("ask me")

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            assert state_name(paused) == "TASK_STATE_INPUT_REQUIRED"
            assert text_of(paused.status.message) == "Which colour?"
            done = await answer_of(outer, "blue", context_id="c1", task_id=paused.id)
            assert state_name(done) == "TASK_STATE_COMPLETED"
            assert reply_text(done) == "outer: inner got blue"
            inner_tasks = await tasks_of(inner)
            assert [state_name(t) for t in inner_tasks] == ["TASK_STATE_COMPLETED"]

        run(scenario())

    def test_the_question_says_which_agent_asks(self):
        async def scenario():
            agent = remote(inner_app())
            asked = []

            async def chat(request, ctx):
                try:
                    return await agent.ask("ask me")
                except Interrupted as pause:
                    asked.extend(pause.interrupts)
                    raise

            outer = outer_app(chat)
            await answer_of(outer, "go", context_id="c1")
            assert len(asked) == 1
            assert asked[0]["message"] == "Which colour?"
            assert asked[0]["metadata"]["remote_agent"] == "Inner agent"
            assert asked[0]["id"].startswith("remote:")

        run(scenario())

    def test_a_declined_question_is_declined_on_the_remote_task(self):
        async def scenario():
            from tests.agents.test_a2a import data_part

            inner = inner_app()
            agent = remote(inner)
            asked = []

            async def chat(request, ctx):
                try:
                    return "outer: " + await agent.ask("ask me")
                except Interrupted as pause:
                    asked.extend(pause.interrupts)
                    raise

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            declined = data_part({asked[0]["id"]: {"$cancelled": True}})
            done = await answer_of(
                outer, None, context_id="c1", task_id=paused.id, parts=[declined]
            )
            assert reply_text(done) == "outer: no colour then"

        run(scenario())

    def test_a_request_for_credentials_stays_one_and_a_secret_name_stays_home(self):
        async def scenario():
            from tests.agents.test_a2a import data_part

            inner = inner_app()
            agent = remote(inner)
            asked = []

            async def chat(request, ctx):
                try:
                    return await agent.ask("auth first")
                except Interrupted as pause:
                    asked.extend(pause.interrupts)
                    raise

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            assert state_name(paused) == "TASK_STATE_AUTH_REQUIRED"
            # the agent is called by URL, so it is not known to be the project's
            reference = data_part(
                {asked[0]["id"]: {"credential_ref": "warehouse_token", "done": True}}
            )
            done = await answer_of(
                outer, None, context_id="c1", task_id=paused.id, parts=[reference]
            )
            assert reply_text(done) == "inner authorised with {'done': True}"

        run(scenario())


class TestNotifications:
    def test_a_notification_nobody_waits_on_is_refused(self):
        outer = outer_app(lambda request, ctx: "ok")
        client = TestClient(outer)
        assert client.post(NOTIFICATIONS_PATH, json={}).status_code == 401
        refused = client.post(
            NOTIFICATIONS_PATH, json={}, headers={NOTIFICATION_TOKEN_HEADER: "guess"}
        )
        assert refused.status_code == 401
        assert refused.json()["detail"]["code"] == "unknown_notification"

    def test_a_notification_cuts_the_wait_short(self, monkeypatch):
        # a read every half minute: only the notification can end the wait in time
        monkeypatch.setattr(a2a_client, "POLL_FIRST_SECONDS", 30.0)
        monkeypatch.setattr(a2a_client.secrets, "token_urlsafe", lambda n: "the-token")
        from hopsworks_agents.protocol import a2a

        # the remote agent checks where it is told to post; here that resolves
        monkeypatch.setattr(a2a, "_resolve", lambda host, port: ["127.0.0.1"])

        async def scenario():
            inner = inner_app()
            inner.release = asyncio.Event()
            agent = remote(inner, streaming=False)

            async def chat(request, ctx):
                return await agent.ask("wait for it")

            outer = outer_app(chat, public_url="http://outer.test")
            asking = asyncio.create_task(answer_of(outer, "go", context_id="c1"))
            http = httpx.AsyncClient(
                transport=httpx.ASGITransport(app=outer), base_url="http://outer.test"
            )
            headers = {NOTIFICATION_TOKEN_HEADER: "the-token"}
            for _ in range(200):
                await asyncio.sleep(0.01)
                if outer._a2a.wakeups._events:
                    break
            assert outer._a2a.wakeups._events, "the turn never waited"
            # what the remote agent was told: where to post, and with which token
            inner_client, _ = await connect(inner)
            (inner_task,) = await tasks_of(inner)
            configs = await inner._a2a.push_configs.get_info(inner_task.id, None)
            assert [c.url for c in configs] == [
                "http://outer.test" + NOTIFICATIONS_PATH
            ]
            assert [c.token for c in configs] == ["the-token"]
            inner.release.set()
            await asyncio.sleep(0.05)
            started = time.monotonic()
            posted = await http.post(NOTIFICATIONS_PATH, json={}, headers=headers)
            assert posted.status_code == 204
            done = await asyncio.wait_for(asking, 5)
            assert time.monotonic() - started < 5
            assert reply_text(done) == "inner says wait for it"

        run(scenario())

    def test_an_agent_that_refuses_the_webhook_is_followed_by_reading_its_task(self):
        async def scenario():
            inner = inner_app()
            agent = remote(inner, streaming=False)

            async def chat(request, ctx):
                return await agent.ask("hello")

            # a URL the remote agent cannot resolve, so it refuses to post there
            outer = outer_app(chat, public_url="http://outer.invalid")
            done = await answer_of(outer, "go", context_id="c1")
            assert reply_text(done) == "inner says hello"
            (inner_task,) = await tasks_of(inner)
            assert not await inner._a2a.push_configs.get_info(inner_task.id, None)

        run(scenario())

    def test_a_task_another_replica_waits_on_is_recognised_from_the_table(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setenv(
            a2a_store.DATABASE_URL_ENV, f"sqlite+aiosqlite:///{tmp_path / 'a2a.db'}"
        )

        async def scenario():
            outer = outer_app(lambda request, ctx: "ok")
            records = outer._a2a.delegations
            try:
                await records._put(
                    a2a_delegations._Delegation(
                        owner="local",
                        outer="task",
                        call="call",
                        asked="x",
                        remote_name="Inner agent",
                        remote_url=INNER,
                        task_id="t1",
                        context_id="c1",
                        state="TASK_STATE_WORKING",
                        token_hash=a2a_delegations._token_hash("the-token"),
                    )
                )
                http = httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=outer), base_url="http://o.test"
                )
                known = await http.post(
                    NOTIFICATIONS_PATH,
                    json={},
                    headers={NOTIFICATION_TOKEN_HEADER: "the-token"},
                )
                assert known.status_code == 204
                unknown = await http.post(
                    NOTIFICATIONS_PATH,
                    json={},
                    headers={NOTIFICATION_TOKEN_HEADER: "another"},
                )
                assert unknown.status_code == 401
            finally:
                await outer._a2a.stores._close()

        run(scenario())


class TestAsATool:
    def test_the_plain_tool_asks_and_returns_the_answer(self):
        async def scenario():
            agent = remote(inner_app())
            tool = agent.as_tool(name="ask_inner", description="Ask the inner agent.")
            assert tool.__name__ == "ask_inner"
            assert tool.__doc__.startswith("Ask the inner agent.")
            assert await tool("hello") == "inner says hello"

        run(scenario())

    def test_a_failure_is_a_sentence_for_the_model_not_an_exception(self):
        async def scenario():
            agent = remote(inner_app())
            said = await agent.as_tool()("fail please")
            assert "gave no answer" in said
            assert "The warehouse is closed." in said

        run(scenario())

    def test_a_question_of_the_remote_agent_passes_through_the_tool(self):
        async def scenario():
            agent = remote(inner_app())
            tool = agent.as_tool()

            async def chat(request, ctx):
                return "outer: " + await tool("ask me")

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            assert state_name(paused) == "TASK_STATE_INPUT_REQUIRED"
            done = await answer_of(outer, "red", context_id="c1", task_id=paused.id)
            assert reply_text(done) == "outer: inner got red"

        run(scenario())

    def test_a_question_reaches_the_person_when_the_framework_swallows_the_pause(self):
        """A model drives the tool: its framework turns an exception into a message, and it words the call anew on the replay."""

        async def scenario():
            inner = inner_app()
            agent = remote(inner)
            tool = agent.as_tool()
            told = []
            runs = []

            async def chat(request, ctx):
                runs.append(1)
                # the model's words differ between the two runs of the turn
                said = await tool(f"ask me, wording {len(runs)}")
                told.append(said)
                if len(runs) == 2:
                    # told what was asked before, the model says it is that one
                    said = await tool(f"ask me, wording {len(runs)}", "r1")
                    told.append(said)
                if len(runs) == 1:
                    # a model that calls again anyway, while the question is open
                    told.append(await tool("ask me once more"))
                return f"the model said: {said}"

            outer = outer_app(chat)
            paused = await answer_of(outer, "go", context_id="c1")
            # the handler returned normally, and the turn paused all the same
            assert state_name(paused) == "TASK_STATE_INPUT_REQUIRED"
            assert text_of(paused.status.message) == "Which colour?"
            assert "needs an answer from the person" in told[0]
            assert "Which colour?" in told[0]
            # the second call of the paused run asked nothing
            assert told[1] == told[0]
            assert inner.seen == ["ask me, wording 1"]
            done = await answer_of(outer, "green", context_id="c1", task_id=paused.id)
            assert state_name(done) == "TASK_STATE_COMPLETED"
            # the reworded call was not sent, and not guessed at either
            assert '[r1] "ask me, wording 1"' in told[2]
            # named by the model, it followed the task the first run opened
            assert told[3] == "inner got green"
            assert inner.seen[:1] == ["ask me, wording 1"]
            assert "ask me, wording 2" not in inner.seen

        run(scenario())

    def test_a_stream_handler_pauses_after_its_text_when_a_tool_left_a_question(self):
        async def scenario():
            agent = remote(inner_app())
            tool = agent.as_tool()
            outer = AgentApp(name="Outer agent", description="streams")

            @outer.stream
            async def stream(request, ctx):
                yield "Let me check. "
                yield await tool("ask me")

            paused = await answer_of(outer, "go", context_id="c1")
            assert state_name(paused) == "TASK_STATE_INPUT_REQUIRED"
            done = await answer_of(outer, "red", context_id="c1", task_id=paused.id)
            assert reply_text(done) == "Let me check. inner got red"

        run(scenario())

    def test_the_default_name_is_made_from_the_target(self):
        assert remote_agent("pricing-assistant").as_tool().__name__ == (
            "ask_pricing_assistant"
        )

    def test_a_langgraph_tool_is_built_when_langchain_is_installed(self):
        pytest.importorskip("langchain_core")

        async def scenario():
            tool = remote(inner_app()).as_tool(
                "langgraph", name="ask_inner", description="Ask the inner agent."
            )
            assert tool.name == "ask_inner"
            assert await tool.ainvoke({"request": "hello"}) == "inner says hello"

        run(scenario())

    def test_an_unknown_framework_is_refused(self):
        with pytest.raises(ValueError, match="Unknown framework"):
            remote_agent("x").as_tool("smolagents")


class TestWhatRidesOnACall:
    def test_the_turns_trace_continues_in_the_remote_turn(self):
        pytest.importorskip("opentelemetry.sdk")
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider

        inner = inner_app()
        seen = []

        @inner.middleware("http")
        async def note(request, call_next):
            seen.append(request.headers.get("traceparent"))
            return await call_next(request)

        async def scenario():
            agent = remote(inner)
            tracer = TracerProvider().get_tracer("test")
            with tracer.start_as_current_span("outer turn") as span:
                await agent.ask("hi")
                return format(span.get_span_context().trace_id, "032x")

        trace_id = run(scenario())
        carried = [value for value in seen if value]
        assert carried, seen
        assert all(value.split("-")[1] == trace_id for value in carried)
        assert trace.get_current_span() is not None

    def test_the_subject_is_told_to_an_agent_that_reads_it(self):
        async def scenario():
            inner = AgentApp(name="Inner agent", description="reads the subject")
            subjects = []

            @inner.chat
            async def inner_chat(request, ctx):
                subjects.append(ctx.subject)
                return "ok"

            agent = remote(inner)

            async def chat(request, ctx):
                return await agent.ask("hi")

            outer = outer_app(chat)
            client, _ = await connect(outer)
            await send(
                client,
                user_message("go", context_id="c1", hopsworks={"subject": "ada"}),
            )
            assert subjects == ["ada"]

        run(scenario())

    def test_the_manifest_says_where_notifications_arrive(self):
        outer = outer_app(lambda request, ctx: "ok")
        manifest = TestClient(outer).get("/.well-known/hopsworks-agent.json").json()
        assert manifest["endpoints"]["a2a_notifications"] == NOTIFICATIONS_PATH
        a2a = manifest["capabilities"]["custom"]["hopsworks"]["a2a"]
        assert a2a["delegations"] == "memory"
        assert a2a["delegation_timeout"] == 3600.0

    def test_a_delegation_timeout_must_be_positive(self):
        with pytest.raises(ValueError, match="delegation_timeout"):
            A2AConfig(delegation_timeout=0)
        assert state_name  # the helpers are the A2A suite's
        assert TaskState.TASK_STATE_COMPLETED


class TestTheA2ASdksOwnTracing:
    """Off unless the author says otherwise: its spans bury the agent's own."""

    @staticmethod
    def _enabled(env_value):
        import os
        import subprocess
        import sys

        env = dict(os.environ)
        env.pop("OTEL_INSTRUMENTATION_A2A_SDK_ENABLED", None)
        if env_value is not None:
            env["OTEL_INSTRUMENTATION_A2A_SDK_ENABLED"] = env_value
        code = (
            "import hopsworks_agents.protocol.a2a, os, a2a.utils.telemetry as t;"
            "print(os.environ['OTEL_INSTRUMENTATION_A2A_SDK_ENABLED']);"
            "print(type(t.trace).__name__)"
        )
        out = subprocess.run(
            [sys.executable, "-c", code],
            env=env,
            capture_output=True,
            text=True,
            check=True,
            cwd=os.path.dirname(os.path.dirname(os.path.dirname(__file__))),
        ).stdout.split()
        return out[-2], out[-1]

    def test_it_is_off_when_nothing_is_said(self):
        value, tracer = self._enabled(None)
        assert value == "false"
        # the SDK swaps its tracing for a stand-in that records nothing
        assert tracer == "_NoOp"

    def test_an_author_turns_it_on(self):
        value, tracer = self._enabled("true")
        assert value == "true"
        assert tracer != "_NoOp"
