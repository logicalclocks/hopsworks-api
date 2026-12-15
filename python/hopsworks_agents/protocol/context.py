"""Handler context — the optional second argument to a chat/stream handler.

Handlers may be written with one or two parameters; the SDK inspects the
signature and passes a :class:`HandlerContext` only when a second parameter is
declared, so ``def chat(request)`` and ``def chat(request, ctx)`` both work.

The context bundles per-turn conveniences (history, memory, logger,
deployment/framework identity, correlation ids) and ``emit_event`` for
surfacing intermediate progress (tool calls, retrieval, code execution) as
AG-UI events while streaming — without the author hand-crafting
SSE.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import threading
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from hopsworks_apigen import public


if TYPE_CHECKING:
    from collections.abc import AsyncIterator, MutableMapping

    from .evaluation import EvalTrial
    from .harness_sessions import ClaudeSession
    from .memory import ChatMemory, Turn
    from .models import ChatRequest, ResumeAnswer


log = logging.getLogger(__name__)


class _HelperCalls:
    """Pairs what a framework stream helper reports with what the tracing spans show.

    A helper (`stream_langchain`, `stream_llamaindex`) reports the tool calls the
    framework announces in its event stream. With tracing on, the framework's
    instrumentation opens a span for the same calls, which the automatic emitter
    would report a second time, as another chip under the span's id.

    The two cannot be paired when either happens. A span opens, and often closes,
    before the helper has read the call's start from the stream, and an
    instrumentation may say that a span is a tool only when it closes. So while a
    helper is reading, a tool span is held until it closes, and paired then with a
    call the helper reported as finished, in whichever order the two arrive.
    A paired span is dropped. A span no call claimed is another tool, traced on its
    own, and is reported when the helper stops reading.

    A span and a call carry no shared id, so they are paired by the tool's name and
    how the call ended. A span that failed is never taken for a call the helper
    reported as done: with two calls of one tool, one the helper's and one traced
    on its own, the failure of either stays in the transcript. Where the two cannot
    be told apart at all, the cost is a call shown twice, never one left out.

    Outside a helper nothing is held: a tool traced before the helper starts or
    after it ends is reported as its span opens and closes.
    A call the helper reported whose span is still open when the helper stops
    stays claimed, so that span closing later is not a second chip.
    The cost: a call that never had a span (a tool the tracing does not
    instrument) keeps its claim until the handler returns, and a tool of the same
    name and outcome traced on its own later in the turn is taken for it and not
    shown.

    A handler that abandons the helper's generator (a `break`, a client that hung
    up) leaves it open until it is collected, so the turn calls `_stop` when the
    handler returns: what was held is reported then, not lost.
    """

    def __init__(self, ctx: HandlerContext):
        self._ctx = ctx
        self._lock = threading.Lock()
        self._reading = 0
        #: Calls the helper reported as finished whose span has not closed yet,
        #: by tool name and outcome.
        self._unpaired_calls: dict[tuple[str, str], int] = {}
        #: Closed spans no reported call has claimed yet: what to emit for each.
        self._unpaired_spans: list[dict[str, Any]] = []

    def __enter__(self) -> None:
        with self._lock:
            self._reading += 1

    def __exit__(self, *_exc: object) -> None:
        with self._lock:
            # Not below zero: the turn may have stopped a generator left open.
            self._reading = max(0, self._reading - 1)
            if self._reading:
                return
            spans, self._unpaired_spans = self._unpaired_spans, []
        for span in spans:
            self._emit(span)

    def _stop(self) -> None:
        """The handler returned: no helper is reading, whatever was left open."""
        with self._lock:
            self._reading = 0
            spans, self._unpaired_spans = self._unpaired_spans, []
            self._unpaired_calls.clear()  # the turn is over: nothing left to claim
        for span in spans:
            self._emit(span)

    @property
    def _active(self) -> bool:
        """Whether a helper is reading, so tool spans are held.

        Read without the lock, so it is a hint: `_closed` decides under the lock.
        A span that opened just as a helper stopped is reported whole when it closes.
        """
        return self._reading > 0

    def _finished(self, name: str, status: str) -> None:
        """The helper reported how a call of this tool ended: claim its span, closed or not."""
        with self._lock:
            if not self._reading:
                return
            for index, span in enumerate(self._unpaired_spans):
                if (span["name"], span["status"]) == (name, status):
                    del self._unpaired_spans[index]
                    return
            key = (name, status)
            self._unpaired_calls[key] = self._unpaired_calls.get(key, 0) + 1

    def _closed(self, span: dict[str, Any]) -> bool:
        """A tool span nothing was sent for has closed; False when it is the caller's to report.

        The helper's when a call it reported claims the span, also after the helper
        stopped. Held when a helper is still reading and may yet report it.
        """
        with self._lock:
            key = (span["name"], span["status"])
            claimed = self._unpaired_calls.get(key, 0)
            if claimed:
                self._unpaired_calls[key] = claimed - 1
                return True
            if not self._reading:
                return False
            self._unpaired_spans.append(span)
            return True

    def _emit(self, span: dict[str, Any]) -> None:
        """Report a span nobody claimed, whole: it ran and ended while it was held."""
        try:
            self._ctx._emit_sync(
                span["name"],
                "running",
                None,
                None,
                span["id"],
                kind="tool",
                args=span.get("args"),
            )
            self._ctx._emit_sync(
                span["name"],
                span["status"],
                span.get("message"),
                None,
                span["id"],
                kind="tool",
                args=span.get("args"),
                result=span.get("result"),
            )
        except Exception:  # noqa: BLE001 -- progress events never fail a turn
            log.debug("could not report a held tool span", exc_info=True)


class HandlerContext:
    def __init__(
        self,
        request: ChatRequest,
        memory: ChatMemory | None,
        framework: str,
        response_id: str,
        turn_id: str = "",
        subject: str | None = None,
        subjects: Any | None = None,
        trial_subjects: MutableMapping[str, str] | None = None,
    ):
        self.request = request
        self.conversation_id = request.conversation_id or ""
        self.memory = memory
        self.framework = framework
        self.deployment_id = os.environ.get("DEPLOYMENT_ID")
        self.logger = logging.getLogger("hopsworks_agent")
        # correlation ids: stable for the life of this turn
        self.response_id = response_id
        self.message_id = request.message.id
        #: Which protocol the turn arrived on: ``chat`` (``/v1/chat``), ``agui``
        #: (``/v1/run``) or ``a2a``. Set by the route; for the handler that cares.
        self.protocol = "chat"
        #: The A2A task this turn is, when it arrived over A2A; None otherwise.
        self.task_id: str | None = None
        #: Set when the caller cancelled the task or hung up, for a handler that
        #: wants to stop early inside a long tool: ``if ctx.cancelled.is_set()``.
        #: The turn itself is interrupted at its next ``await`` regardless.
        self.cancelled = asyncio.Event()
        # turn identity: groups every memory row this turn writes, so a reply,
        # its tool calls, and anything derived from them stay linked
        self.turn_id = turn_id
        # whether the client actually named a subject. Kept separate from the
        # resolved value below because "we know who this is" and "we fell back"
        # are different security stories, and an audit view must not present a
        # per-conversation fallback as a user identity.
        self.has_subject = subject is not None
        # durable per-user memory is keyed by this. Without a subject it falls
        # back to the conversation, so memories degrade to per-conversation
        # durability rather than leaking into a shared bucket.
        self.subject = subject or self.conversation_id
        # where the subject came from: "client" (asserted on the request),
        # "conversation" (the fallback above), or "app" (the agent identified
        # the user mid-turn — see rebind_subject).
        self.subject_source = "client" if subject is not None else "conversation"
        # writes the conversation-to-subject index, so a customer key can be
        # traced back to that customer's conversations. None when the app did
        # not configure one; every use tolerates that.
        self._subjects = subjects
        # Who each evaluation trial's conversation was bound to, for the trial's
        # next turn. A trial's messages are filed under its own conversation, so
        # the store cannot answer that the way it does for a person's turns.
        self._trial_subjects = trial_subjects
        # The evaluation trial this turn belongs to, when it is one: set by
        # AgentApp from the request's baggage, after verifying the run with
        # Hopsworks (or without verifying, under EVAL_MODE, where the whole
        # deployment is an evaluation). None means this is a customer's turn,
        # or a deployment that did not declare eval_per_request. Tools, which
        # get no context, ask hopsworks_agents.protocol.evaluation.in_evaluation().
        self.evaluation: EvalTrial | None = None
        # Whether the eval ids on the request were checked out with Hopsworks,
        # which is a narrower question than `evaluation`: a read-only suite may
        # be run against an agent that never declared eval_per_request, and that
        # turn is a trial to label even though its tools run for real. Only a
        # labelled turn carries hopsworks.eval.* onto its spans -- baggage comes
        # over the wire, and those attributes are what the platform reads back
        # to tell a test from a customer.
        self._eval_labelled = False
        # turn lifecycle bookkeeping, owned by AgentApp
        self._turn_open = False
        self._next_seq = 1
        # a resume holds the conversation's pending record until the turn ends
        self._claimed = False
        # the turn asked a person and is waiting: the record is fresh, not held
        self._paused = False
        # The app's A2A side, for a call to another agent made from this turn
        # (remote_agent): where its records are kept and its notifications land.
        self._a2a: Any = None
        # how many calls this turn made to each remote agent, which names a
        # call the same way on every run of the turn
        self._delegations_made: dict[str, int] = {}
        # whether this turn looked at what earlier turns left recorded
        self._delegations_checked = False
        # what earlier runs of this turn asked of each remote agent, the calls
        # of those this run has taken up, and the place its next new call gets
        self._delegations_prior: dict[str, list[Any]] = {}
        self._delegations_claimed: set[str] = set()
        self._delegations_next: dict[str, int] = {}
        # one call at a time decides which earlier call it is
        self._delegations_lock = asyncio.Lock()
        # the calls of this run by the record they file under, each with the
        # future of its outcome: a second call under the same key waits for
        # the first instead of sending the message again
        self._delegations_inflight: dict[str, Any] = {}
        # Whether the app keeps its callers apart (memory_routes=False): what
        # this turn asks of other agents is then filed and named per caller,
        # whether or not the app serves A2A itself.
        self._private = False
        # Questions a tool of this turn has for a person, asked where raising
        # would not reach the handler (a framework that turns a tool's
        # exception into a message for the model): the turn pauses with them
        # once the handler returns.
        self._deferred_interrupts: list[dict[str, Any]] = []
        # the turn's root OTel span, set by the route when tracing is active.
        # None when untraced, so every read must tolerate it.
        self._span: Any = None
        # emit plumbing, wired by the route: a queue while streaming, else a
        # buffer surfaced in the response metadata
        self._event_queue: asyncio.Queue[Any] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._event_buffer: list[dict[str, Any]] = []
        # artifact chunks emitted while no transport streams them: assembled
        # onto the response's artifacts when the turn ends
        self._artifact_buffer: list[dict[str, Any]] = []
        # Where the questions this turn asks are recorded: the conversation,
        # or over A2A the task, since one context may hold several tasks.
        self._pending_key = self.conversation_id
        # The history as this turn first read it. Several turns of one
        # conversation can run at once (A2A tasks on one context), and a turn
        # that reads the conversation twice must not see it change under it.
        self._history_snapshot: list[Turn] | None = None
        #: Tool names the handler has emitted an event for in this turn. The
        #: automatic span-driven emitter stays off them: an agent that reports
        #: its own progress has said what it wants shown.
        self._handler_emitted: set[str] = set()
        #: Spans the automatic emitter opened and then found to be the handler's
        #: after all, so its closing event is dropped with its opening one.
        self._auto_suppressed: set[str] = set()
        #: Spans the automatic emitter sent a "running" event for, whose close it owes.
        self._auto_opened: set[str] = set()
        #: Pairs the tool calls a framework stream helper reports with the tool spans
        #: the automatic emitter sees, while a helper is reading; see _HelperCalls.
        self._helper_calls = _HelperCalls(self)
        # set by the LLM-span detector when a model call is traced during this
        # turn: what says whether the turn's own usage figure is the only one
        # a reader of these spans will find
        self._saw_llm_span = False
        # every event this turn emitted, regardless of transport — the buffer
        # above is drained into the response metadata and is empty while
        # streaming, so it can't double as the record we persist
        self._recorded_events: list[dict[str, Any]] = []
        # The answers this run carries, by interrupt id, and how many times the
        # handler has asked so far: an interrupt without a key is named by its
        # place in the turn, which a replay of the same turn reproduces.
        self._resume: dict[str, ResumeAnswer] = {
            answer.interrupt_id: answer for answer in getattr(request, "resume", [])
        }
        self._interrupts_asked = 0
        # The Claude sessions this turn ran in, copied to HopsFS when it ends.
        # With what each restored, and when its content was first written.
        self._claude_sessions: dict[str, tuple[Any, float | None]] = {}
        # Sessions of an agent without memory: run once, then dropped.
        self._ephemeral_claude_sessions: set[str] = set()
        # Set when the turn has ended and its sessions were saved or released:
        # a handler still running after a hang-up then opens no session, since
        # nothing would save or release it. Read and set under the lock.
        self._claude_sessions_closed = False
        self._claude_sessions_lock = threading.Lock()
        # Set while no `def` handler of this turn runs in a worker thread: its
        # sessions are saved only once it has returned, since a client that
        # hangs up does not stop the thread or the CLI it is running.
        self._handler_returned = threading.Event()
        self._handler_returned.set()

    @property
    def history(self) -> list[Turn]:
        """Prior turns of this conversation from the configured memory store.

        (empty list when no memory is configured).

        With a summarizer configured this is the turns *since* the last fold —
        everything older is in :attr:`summary`. Pass both to the model.
        """
        if self.memory is None:
            return []
        if self._history_snapshot is None:
            self._history_snapshot = self.memory.get(self.conversation_id)
        return list(self._history_snapshot)

    @property
    def summary(self) -> str | None:
        """Rolling summary of the turns folded out of :attr:`history`, or None.

        None means nothing has been folded yet, so ``history`` is the whole
        conversation.
        """
        if self.memory is None:
            return None
        return self.memory.get_summary(self.conversation_id)

    @public
    def state(self, scope: str = "user") -> dict[str, str]:
        """Scoped durable state as a plain ``{key: value}`` dict.

        ``user`` is keyed by :attr:`subject` and outlives the conversation;
        ``session`` is this conversation only; ``app`` is agent-wide.
        """
        if self.memory is None:
            return {}
        owner = self._state_owner(scope)
        facts = {
            row["key"]: row["value"] for row in self.memory.list_state(scope, owner)
        }
        if self._trial_overlay(scope):
            # what this trial wrote, over what the person already had
            facts.update(
                {
                    row["key"]: row["value"]
                    for row in self.memory.list_state(scope, self.conversation_id)
                }
            )
        return facts

    @public
    def recall(self, key: str, *, scope: str = "user") -> str | None:
        """One durable fact, read under the owner its scope is keyed by.

        The single-key read beside :meth:`state`, which returns the whole scope::

            language = ctx.recall("preferred_language")
            cart = ctx.recall("cart_id", scope="session")

        ``None`` when nothing is stored under that key, and for an agent running
        without memory. Any scope can be read, ``app`` included -- what a turn
        may not do is *write* that one.

        Raises:
            ValueError: no such scope. A typo would otherwise read as "nothing
                stored", which is the failure these methods exist to prevent.
        """
        from .memory import SCOPES

        if scope not in SCOPES:
            raise ValueError(f"unknown scope {scope!r}; expected one of {SCOPES}")
        if self.memory is None:
            return None
        if self._trial_overlay(scope):
            written = self.memory.get_state(scope, self.conversation_id, key)
            if written is not None:
                return written
        return self.memory.get_state(scope, self._state_owner(scope), key)

    @public
    def remember(
        self,
        key: str,
        value: str,
        *,
        scope: str = "user",
        source_ref: str | None = None,
    ) -> bool:
        """Write one durable fact, under the owner the scope is keyed by.

        The write half of :meth:`state`, which reads with that owner::

            ctx.remember("preferred_language", "Swedish")
            ctx.remember("cart_id", cart.id, scope="session")

        Without it an agent writing state had to call
        ``memory.set_state(scope, owner, ...)`` and work the owner out for
        itself — the subject for ``user``, the conversation for ``session`` —
        which is a convention that reads correctly and is wrong in a way
        nothing reports: state written under the wrong owner is simply never
        read back.

        ``user`` outlives the conversation and ``session`` is this conversation
        only. ``app`` is agent-wide and may not be written from a turn: it is
        injected into every user's context, so one conversation writing it is
        how a prompt injection reaches everybody. Operators write that scope out
        of band, with :meth:`~hopsworks_agents.protocol.memory.ChatMemory.set_state`.

        The fact is recorded as the agent's, which is what makes it bounded: the
        value is cut to the store's cap and given an expiry, and it is listed in
        the subject's own audit view as agent-written. ``source_ref`` defaults to
        this turn, so "why does the agent believe this?" resolves to a
        conversation and a message rather than to nothing.

        Args:
            key: a short, stable identifier. Not normalised: a programmatic
                caller chose it, unlike the model-facing ``remember`` tool.
            value: the fact, written so it is useful without the chat around it.
            scope: ``user`` or ``session``.
            source_ref: what this fact came from; this turn by default.

        Returns:
            Whether there was a store to write to. False for an agent running
            without memory, which is the same way :meth:`state` and
            :attr:`history` degrade rather than raising.

        Raises:
            ValueError: the scope cannot be written from a turn.
        """
        from .memory import WRITABLE_SCOPES

        if scope not in WRITABLE_SCOPES:
            raise ValueError(
                f"cannot write scope {scope!r} from a turn; use 'user' for what "
                "is true about this person across conversations, or 'session' "
                f"for this conversation only (writable: {WRITABLE_SCOPES})"
            )
        if self.memory is None:
            return False
        self.memory.set_state(
            scope,
            self._write_owner(scope),
            key,
            value,
            source_ref=source_ref if source_ref is not None else self._provenance(),
        )
        return True

    @public
    def forget(self, key: str | None = None, *, scope: str = "user") -> int:
        """Erase one durable fact, or every fact in a scope when ``key`` is omitted.

        The counterpart to :meth:`remember`, with the same owner rule and the
        same restriction: ``app`` is not a turn's to change.

        Returns:
            How many facts were removed; 0 for an agent running without memory.

        Raises:
            ValueError: the scope cannot be written from a turn.
        """
        from .memory import WRITABLE_SCOPES

        if scope not in WRITABLE_SCOPES:
            raise ValueError(
                f"cannot erase scope {scope!r} from a turn (writable: {WRITABLE_SCOPES})"
            )
        if self.memory is None:
            return 0
        # In a trial this erases only what the trial itself wrote: the person's
        # own facts are read through, never changed, so a replay cannot forget
        # anything on their behalf.
        return self.memory.delete_state(scope, self._write_owner(scope), key)

    def _provenance(self) -> str:
        """Where a fact written this turn came from, as the store records it.

        The ids rather than the text: the content is in the conversation this
        points at, and a copy here would be a second place to erase it from.
        """
        import json

        return json.dumps(
            {
                "conversation_id": self.conversation_id,
                "turn_id": self.turn_id,
                "message_id": self.message_id,
            }
        )

    @public
    def rebind_subject(self, subject: str) -> None:
        """Bind durable memory to the end user this turn just identified.

        The transport authenticates the *chatbot*, not the person using it — a
        project-wide serving key is the bot's own credential, the same way any
        app holds an API key to reach its backend. So when the agent does what
        a real chatbot does and asks who it is speaking to, the answer arrives
        mid-turn, after :meth:`begin_turn` has already stamped the question with
        whatever the client asserted (often the operator, or the
        per-conversation fallback).

        Calling this points ``user`` scope, :meth:`system_context` and
        :meth:`search` at the person instead::

            ctx.rebind_subject(customer_key(first, last, phone))

        It also restamps the rows this turn already wrote, so the turn is not
        split between two subjects. Safe to call repeatedly; the last call wins.

        This is identification, not authentication. The subject it binds is
        only as trustworthy as whatever the agent used to derive it, and
        ``user`` scope is readable by anyone who can reproduce that value.
        """
        if not subject or subject == self.subject:
            return
        self.subject = subject
        # "the app worked it out", which is neither "the client told us" nor
        # "we fell back to the conversation" — an audit view must be able to
        # tell the three apart.
        self.subject_source = "app"
        self.has_subject = True
        if self.memory is not None and not self._in_trial:
            # A trial's rows stay the trial's: stamped with the person, they would
            # join that person's conversation list and episodic search.
            self.memory.rebind_turn_subject(self.conversation_id, self.turn_id, subject)
        if self._in_trial and self._trial_subjects is not None:
            # Kept for the trial's next turn, which otherwise started unbound: the
            # agent identified the person again on every turn, and a multi-turn
            # task could not test that a binding carries over.
            self._trial_subjects[self.conversation_id] = subject
        # the same identification, recorded where a developer holding a
        # customer key will look for it. One writer for both, so the index and
        # the memory rows cannot end up disagreeing about who this is.
        self.record_subject(subject, source="app")

    @public
    def record_subject(self, subject: str, source: str = "app") -> bool:
        """Say who this conversation is with, without changing what it can read.

        This is the labelling half of :meth:`rebind_subject`, split out because
        the two carry very different authority. ``subject`` keys durable memory,
        so rebinding it decides which person's facts the agent may read;
        recording it decides what a traces table displays. Only the second is
        safe to expose to a model, which is why the ``identify`` tool calls this
        and nothing else.

        Best-effort: returns whether a row landed, and never raises.
        """
        if not subject or self._subjects is None:
            return False
        if source == "model" and self.has_subject:
            # A model's label never overwrites an identity that keys memory. The
            # index keeps one row per conversation and the last claim wins, so an
            # agent that called `identify` again on turn three replaced the app's
            # binding with its own guess, and every trace of the conversation then
            # reported subject_source "model" -- including turns where the app had
            # bound the person and memory followed them. The binding already says
            # who this is, more authoritatively than the label could.
            return False
        return self._subjects.record(self.conversation_id, subject, source)

    def _state_owner(self, scope: str) -> str:
        if scope == "session":
            return self.conversation_id
        if scope == "app":
            return ""
        return self.subject

    @property
    def _in_trial(self) -> bool:
        """Whether this turn is an evaluation trial rather than somebody's turn."""
        return self.evaluation is not None or self._eval_labelled

    def _trial_overlay(self, scope: str) -> bool:
        """Whether this turn reads a real person's facts but must not write them.

        A trial replaying a promoted task runs as the subject the original turn
        ran as -- that is the only way a memory regression can fail for the
        reason the original did. Reading that person's memory is the point;
        writing it is not: a regression suite run nightly would otherwise
        rewrite a customer's stored profile with whatever the agent concluded
        during the test. So in a trial with a subject, ``user`` writes land
        under the trial's own conversation and reads look there first.
        """
        return scope == "user" and self.has_subject and self._in_trial

    def _write_owner(self, scope: str) -> str:
        """The owner a write goes under, which differs from a read's only in a trial."""
        if self._trial_overlay(scope):
            return self.conversation_id
        return self._state_owner(scope)

    @property
    def _stamp_subject(self) -> str:
        """The subject a turn's stored messages are filed under.

        The person for their own turns. For a trial, the trial's conversation:
        filed under the person, a replay's messages joined their conversation
        list and came back from their episodic search as things they had said.
        """
        return self.conversation_id if self._in_trial else self.subject

    @public
    def claude_session(self, *, cwd: str | None = None) -> ClaudeSession:
        """This conversation's Claude Agent SDK session, kept on HopsFS between turns.

        The Claude CLI keeps a session as a file on the pod's disk, which a restart, a scale to zero or a new revision starts without.
        This gives the conversation a session id of its own, puts its latest transcript back from HopsFS before the turn, and copies it to HopsFS when the turn ends.
        Deleting the conversation deletes the transcript too, and the deployment's message retention applies to it.

        Spread the result's `options` into the `ClaudeAgentOptions` of the `query()` that answers the user, and only that one.
        A nested `query()`, such as an analyst the coordinator calls as a tool, runs in a session of its own.
        When the result's `resumed` is false, give the model `history` in the prompt: the session has none of the earlier turns.

        An agent without memory gets a new session every turn, kept nowhere, so it stays stateless.

        Example:
            ```python
            session = await asyncio.to_thread(ctx.claude_session)
            options = ClaudeAgentOptions(**session.options, system_prompt=SYSTEM, tools=[])
            prompt = request.text if session.resumed else with_history(ctx.history, request.text)
            async for message in query(prompt=prompt, options=options):
                ...
            ```

        Parameters:
            cwd: The working directory the CLI runs in, when the agent sets one; it is then part of `options`, so do not pass `cwd` to `ClaudeAgentOptions` as well.

        Returns:
            The session, with the options to run in it and whether it carries the earlier turns.

        Raises:
            AgentError: The stored transcript exists but could not be read (status 503, retryable); answering without it would lose the conversation.
                Also when the conversation is still answering an earlier message (status 409, retryable), or when the turn has already ended, such as after the client hung up (status 409).
        """
        import uuid

        from .harness_sessions import (
            ClaudeSession,
            SessionUnavailable,
            _claim,
            _conversation_session_id,
            _release,
            _restore,
        )
        from .models import AgentError

        turn_over = AgentError(
            "This turn has ended; its session is no longer open.",
            code="turn_ended",
            status_code=409,
        )
        if self.memory is None:
            session_id = str(uuid.uuid4())
            with self._claude_sessions_lock:
                if self._claude_sessions_closed:
                    raise turn_over
                self._ephemeral_claude_sessions.add(session_id)
            return ClaudeSession(session_id, False, cwd)
        if self._claude_sessions_closed:
            raise turn_over
        session_id = _conversation_session_id(self.conversation_id, self._private)
        if session_id in self._claude_sessions:
            # Asked again in the same turn: the same session, restored once.
            return ClaudeSession(
                session_id, self._claude_sessions[session_id][0].resumed, cwd
            )
        if not _claim(session_id):
            # Two CLI processes on one transcript would interleave their turns
            # in the copy that is saved.
            raise AgentError(
                "This conversation is still answering an earlier message; "
                "try again when it is done.",
                code="conversation_busy",
                status_code=409,
                retryable=True,
            )
        retention = self._message_retention()
        try:
            opened = _restore(session_id, retention, cwd)
        except SessionUnavailable as err:
            _release(session_id)
            self.logger.warning("Claude session unavailable: %s", err)
            raise AgentError(
                "This conversation's session could not be read; try again.",
                code="session_unavailable",
                status_code=503,
                retryable=True,
            ) from err
        except BaseException:
            _release(session_id)
            raise
        # A session that resumed nothing may still be given the history in its
        # prompt, so its content is as old as the oldest message memory holds:
        # its retention runs from then, not from this turn.
        first_written = (
            self._oldest_message_time()
            if not opened.resumed and retention is not None
            else None
        )
        with self._claude_sessions_lock:
            if not self._claude_sessions_closed:
                self._claude_sessions[session_id] = (opened, first_written)
                return ClaudeSession(session_id, opened.resumed, cwd)
        # The turn ended while the session was restored: it would stay claimed,
        # and every later turn of the conversation on this pod refused.
        _release(session_id)
        raise turn_over

    def _oldest_message_time(self) -> float | None:
        """When the oldest message memory holds for this conversation was written, None when it cannot say."""
        from .scope import _scoped, _ScopedMemory

        memory, key = self.memory, self.conversation_id
        if isinstance(memory, _ScopedMemory):
            # Past the wrapper: transcript() is not scoped by it.
            memory, key = memory._inner, _scoped(key)
        transcript = getattr(memory, "transcript", None)
        if transcript is None:
            return None
        try:
            rows = transcript(key)
        except Exception:  # noqa: BLE001 -- retention then runs from this turn
            self.logger.warning(
                "Could not read when this conversation started", exc_info=True
            )
            return None
        times = []
        for row in rows:
            created = row.get("created_at") if isinstance(row, dict) else None
            if not isinstance(created, str):
                continue
            with contextlib.suppress(ValueError):
                moment = datetime.fromisoformat(created)
                if moment.tzinfo is None:
                    moment = moment.replace(tzinfo=timezone.utc)
                times.append(moment.timestamp())
        return min(times) if times else None

    def _message_retention(self) -> int | None:
        """How many days the memory keeps a message, which the session transcript follows."""
        days = getattr(self.memory, "_message_retention", None)
        return days if isinstance(days, int) else None

    def _close_claude_sessions_if_none(self) -> bool:
        """End the turn's sessions when it opened none, so a handler still running opens none after this; whether it did."""
        with self._claude_sessions_lock:
            if self._claude_sessions or self._ephemeral_claude_sessions:
                return False
            self._claude_sessions_closed = True
            return True

    def _save_claude_sessions(self) -> None:
        """Copy every session this turn ran in to HopsFS, and drop the ones kept nowhere."""
        from .harness_sessions import _discard_ephemeral, _release, _save

        retention = self._message_retention()
        with self._claude_sessions_lock:
            self._claude_sessions_closed = True
            sessions, self._claude_sessions = self._claude_sessions, {}
            ephemeral, self._ephemeral_claude_sessions = (
                self._ephemeral_claude_sessions,
                set(),
            )
        for session_id, (opened, first_written) in sorted(sessions.items()):
            try:
                _save(session_id, opened, first_written, retention)
            finally:
                _release(session_id)
        for session_id in sorted(ephemeral):
            _discard_ephemeral(session_id)

    def _release_claude_sessions(self) -> None:
        """Give up this turn's sessions without saving them, for a handler that is still running."""
        from .harness_sessions import _release

        with self._claude_sessions_lock:
            self._claude_sessions_closed = True
            sessions, self._claude_sessions = self._claude_sessions, {}
            self._ephemeral_claude_sessions = set()
        for session_id in sessions:
            _release(session_id)

    @public
    def system_context(
        self,
        header: str = "Context from earlier:",
        state_header: str = "What you know about this user:",
    ) -> str:
        """Memory assembled into a block to drop into your system prompt.

        The SDK builds this every turn with no model round-trip, but it does not
        place it: where context belongs is a property of your prompt, so you
        decide. Returns ``""`` when there is nothing to add, which is safe to
        concatenate unconditionally::

            system = MY_PROMPT + ctx.system_context()

        Carries short-term memory (the rolling summary) and semantic memory
        (scoped durable state), each only once configured.
        """
        blocks = []
        summary = self.summary
        if summary:
            blocks.append(f"{header}\n{summary}")
        if self.memory is not None:
            state = self.memory.state_block(self.subject, self.conversation_id)
            if state:
                blocks.append(f"{state_header}\n{state}")
        if not blocks:
            return ""
        return "\n\n" + "\n\n".join(blocks) + "\n"

    # ── the same three, off the event loop ───────────────────────────────
    #
    # Reading memory is a database round trip. In a `def` handler that is
    # already a worker thread, so the properties above are the right thing to
    # use. In an `async def` handler they run on the event loop, and while they
    # do, every other conversation in this replica waits -- and so do /health
    # and /ready. These are the same reads, awaited.

    @public
    async def ahistory(self) -> list[Turn]:
        """:attr:`history`, read in a worker thread."""
        if self.memory is None:
            return []
        return await asyncio.to_thread(lambda: self.history)

    @public
    async def asummary(self) -> str | None:
        """:attr:`summary`, read in a worker thread."""
        if self.memory is None:
            return None
        return await asyncio.to_thread(self.memory.get_summary, self.conversation_id)

    @public
    async def arecall(self, key: str, *, scope: str = "user") -> str | None:
        """:meth:`recall`, read in a worker thread."""
        return await asyncio.to_thread(lambda: self.recall(key, scope=scope))

    @public
    async def aremember(
        self,
        key: str,
        value: str,
        *,
        scope: str = "user",
        source_ref: str | None = None,
    ) -> bool:
        """:meth:`remember`, written in a worker thread."""
        return await asyncio.to_thread(
            lambda: self.remember(key, value, scope=scope, source_ref=source_ref)
        )

    @public
    async def aforget(self, key: str | None = None, *, scope: str = "user") -> int:
        """:meth:`forget`, run in a worker thread."""
        return await asyncio.to_thread(lambda: self.forget(key, scope=scope))

    @public
    async def asystem_context(
        self,
        header: str = "Context from earlier:",
        state_header: str = "What you know about this user:",
    ) -> str:
        """:meth:`system_context`, assembled in a worker thread."""
        return await asyncio.to_thread(self.system_context, header, state_header)

    @public
    def interrupt(
        self,
        message: str | None = None,
        *,
        reason: str = "confirmation",
        key: str | None = None,
        response_schema: dict[str, Any] | None = None,
        tool_call_id: str | None = None,
        expires_in: float | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ResumeAnswer:
        """Pause the turn and ask a person, returning their answer once they give it.

        The first time, this ends the run: the client receives an AG-UI
        interrupt saying what was asked, and nothing after this line runs.
        When the client answers, the turn runs again from the start with the
        answer attached, and this call returns it instead of pausing.
        So everything before it runs twice, and must be safe to repeat: ask
        before acting, not after.

        Example:
            ```python
            @agent_app.chat
            async def chat(request, ctx):
                order = await find_order(request.text)
                answer = ctx.interrupt(
                    f"Refund {order.amount} to order {order.id}?",
                    key=f"refund-{order.id}-{order.amount}",
                    response_schema={
                        "type": "object",
                        "properties": {"approved": {"type": "boolean"}},
                        "required": ["approved"],
                    },
                )
                if answer.cancelled or not answer.payload.get("approved"):
                    return "Understood, no refund."
                await refund(order)
                return "Refunded."
            ```

        Parameters:
            message: What to ask, for the person reading it.
            reason: Why the agent is asking: `confirmation`, `input_required` or `tool_call`, or a word of your own.
            key: A name for this question that is the same each time the turn runs; by default its place among the turn's questions.
                It must name the action and what it does, not only the object it is about (`refund-42-40EUR`, not `refund-42`): the answer is taken only when the replay asks the same question, the same `message`, `reason`, `response_schema`, `tool_call_id` and `metadata`, and a question that changed since it was answered is asked again.
            response_schema: A JSON Schema the answer's payload should match; the chat panel builds its form from it.
            tool_call_id: The tool call this question is about, when it is about one.
            expires_in: Seconds after which the question can no longer be answered.
            metadata: Anything else the client should see with the question.

        Returns:
            `ResumeAnswer`: the person's answer, on the run that resumes the turn.
        """
        index = self._interrupts_asked
        self._interrupts_asked += 1
        interrupt_id = key or f"interrupt-{index}"
        question: dict[str, Any] = {"id": interrupt_id, "reason": reason}
        if message is not None:
            question["message"] = message
        if tool_call_id is not None:
            question["tool_call_id"] = tool_call_id
        if response_schema is not None:
            question["response_schema"] = response_schema
        if metadata is not None:
            question["metadata"] = metadata
        answer = self._resume.get(interrupt_id)
        # The replay is not deterministic (a model drives it, the data moved on): the
        # answer is to what was asked then, so a question that is not the same one,
        # under the same id, is asked again instead of taking the earlier answer.
        if answer is not None and (
            answer.asked is None or answer.asked == _question_fingerprint(question)
        ):
            return answer
        if expires_in is not None:
            from datetime import datetime, timedelta, timezone  # noqa: PLC0415

            question["expires_at"] = (
                datetime.now(timezone.utc) + timedelta(seconds=expires_in)
            ).isoformat()
        raise Interrupted([question])

    @public
    async def emit_event(
        self,
        name: str,
        status: str = "running",
        message: str | None = None,
        data: dict[str, Any] | None = None,
        event_id: str | None = None,
    ) -> None:
        """Surface an intermediate progress event (a retrieval, a plan, a code run).

        On ``/v1/run`` it is sent immediately as an AG-UI ``STEP_STARTED`` (for
        ``running``) or ``STEP_FINISHED`` event, with ``message``, ``data`` and
        the status under the event's ``metadata.hopsworks``; on ``/v1/chat`` it is
        buffered into the response metadata.
        Tool calls the framework makes are reported as AG-UI tool calls without
        this, when tracing is on.

        ``event_id`` ties a ``running`` event to its later ``done``/``failed``
        so a client renders one chip that updates rather than several. Pass the
        same id for the start and end of one call (the SDK's auto-emit uses the
        span id); omit it and each event stands alone.
        """
        # The handler is emitting for this tool itself, so the automatic emitter
        # must not emit for it too: two chips for one call, with different ids,
        # one closing under the tool's name and one under the event's.
        self._handler_emitted.add(name)
        self._emit_sync(name, status, message, data, event_id)

    @public
    async def emit_artifact(
        self,
        name: str,
        part: Any,
        *,
        append: bool = False,
        last: bool = False,
        artifact_id: str | None = None,
        description: str | None = None,
    ) -> None:
        """Send a piece of a named artifact while the handler works.

        An A2A client receives it as a task artifact chunk as soon as it is
        emitted, so a long report or a large file can go out as it is built
        instead of with the reply.
        The reply text itself needs none of this: it is always the artifact
        named `response`.

        Parameters:
            name: The artifact's name, as the client lists it.
            part: What to send: a `TextContent`, `ImageContent`, `AudioContent`, `FileContent` or `UrlContent`.
            append: Whether this continues the artifact's earlier chunks rather than starting it.
                The first chunk of an artifact always starts it, whatever is passed.
            last: Whether this is the artifact's final chunk.
            artifact_id: A stable id for clients that follow the artifact across chunks; the name by default.
            description: What the artifact is, for a client that lists it.
        """
        payload: dict[str, Any] = {
            "kind": "artifact",
            "name": name,
            "id": artifact_id or name,
            "part": part.model_dump() if hasattr(part, "model_dump") else part,
            "append": append,
            "last": last,
        }
        if description is not None:
            payload["description"] = description
        self._dispatch(payload)

    async def _emit_tool_call(
        self,
        name: str,
        status: str,
        event_id: str | None,
        args: Any = None,
        result: Any = None,
        message: str | None = None,
    ) -> None:
        """Report a tool call the handler's framework made, as an AG-UI tool call.

        For the framework stream helpers, which see the call itself. The call's
        own span is kept from the automatic emitter, which would report it a
        second time; see _HelperCalls.
        """
        if status != "running":
            self._helper_calls._finished(name, status)
        self._emit_sync(
            name, status, message, None, event_id, kind="tool", args=args, result=result
        )

    def _emit_sync(
        self,
        name: str,
        status: str,
        message: str | None,
        data: dict[str, Any] | None,
        event_id: str | None,
        *,
        kind: str = "step",
        args: Any = None,
        result: Any = None,
    ) -> None:
        """Non-async emit used by both ``emit_event`` and the auto-emit span.

        processor (which runs in sync OTel callbacks, possibly off-thread).
        ``kind`` says how the event goes on the wire: a ``tool`` is an AG-UI tool
        call, carrying its arguments and result, and a ``step`` is an AG-UI step.
        """
        payload: dict[str, Any] = {"name": name, "status": status, "kind": kind}
        if event_id is not None:
            payload["id"] = event_id
        if message is not None:
            payload["message"] = message
        if data is not None:
            payload["data"] = data
        if args is not None:
            payload["args"] = _bounded_text(args, _MAX_ARGS_TEXT)
        if result is not None:
            payload["result"] = _bounded_text(result)
        self._dispatch(payload)

    @public
    async def stream_langchain(
        self, events: AsyncIterator[dict[str, Any]]
    ) -> AsyncIterator[str]:
        """Pipe a LangChain/LangGraph ``astream_events(version="v2")`` stream.

        through, yielding assistant text deltas and turning tool calls into
        AG-UI tool calls automatically — no manual ``emit_event`` and no
        dependency on tracing:

            async for delta in ctx.stream_langchain(agent.astream_events(...)):
                yield delta

        ``on_tool_start`` / ``on_tool_end`` / ``on_tool_error`` become
        running / done / failed events keyed by the tool's ``run_id`` so start
        and end collapse into one chip.
        """
        with self._helper_calls:
            async for event in events:
                kind = event.get("event")
                if kind == "on_chat_model_stream":
                    chunk = (event.get("data") or {}).get("chunk")
                    content = getattr(chunk, "content", None)
                    if isinstance(content, str):
                        if content:
                            yield content
                    elif isinstance(content, list):
                        for block in content:
                            if isinstance(block, dict) and block.get("type") == "text":
                                text = block.get("text", "")
                                if text:
                                    yield text
                elif kind == "on_tool_start":
                    await self._emit_tool_call(
                        event.get("name", "tool"),
                        "running",
                        event.get("run_id"),
                        args=(event.get("data") or {}).get("input") or None,
                    )
                elif kind == "on_tool_end":
                    output = (event.get("data") or {}).get("output")
                    await self._emit_tool_call(
                        event.get("name", "tool"),
                        "done",
                        event.get("run_id"),
                        result=getattr(output, "content", output),
                    )
                elif kind == "on_tool_error":
                    err = (event.get("data") or {}).get("error")
                    await self._emit_tool_call(
                        event.get("name", "tool"),
                        "failed",
                        event.get("run_id"),
                        message=str(err) if err else None,
                    )

    @public
    async def stream_llamaindex(self, handler: Any) -> AsyncIterator[str]:
        """Pipe a LlamaIndex workflow agent run through, yielding assistant.

        text deltas and turning tool calls into AG-UI tool calls:

            handler = agent.run(msg)          # a WorkflowHandler
            async for delta in ctx.stream_llamaindex(handler):
                yield delta

        Duck-typed on the workflow event class names (``AgentStream`` →
        deltas, ``ToolCall`` / ``ToolCallResult`` → running / done, keyed by
        ``tool_id``) so it works across LlamaIndex versions.
        """
        with self._helper_calls:
            async for event in handler.stream_events():
                cls = type(event).__name__
                if cls == "AgentStream":
                    delta = getattr(event, "delta", None)
                    if isinstance(delta, str) and delta:
                        yield delta
                elif cls == "ToolCall":
                    await self._emit_tool_call(
                        getattr(event, "tool_name", "tool"),
                        "running",
                        getattr(event, "tool_id", None),
                        args=getattr(event, "tool_kwargs", None) or None,
                    )
                elif cls == "ToolCallResult":
                    output = getattr(event, "tool_output", None)
                    await self._emit_tool_call(
                        getattr(event, "tool_name", "tool"),
                        "done",
                        getattr(event, "tool_id", None),
                        result=getattr(output, "content", output),
                    )

    def _dispatch(self, payload: dict[str, Any]) -> None:
        artifact = payload.get("kind") == "artifact"
        if artifact:
            # not a progress event: it is output, and can be megabytes, so it
            # is neither recorded in the transcript nor shown as a chip
            kind, buffer = "artifact", self._artifact_buffer
        else:
            self._recorded_events.append(payload)
            kind, buffer = "tool_event", self._event_buffer
        queue = self._event_queue
        loop = self._loop
        if queue is None or loop is None:
            buffer.append(payload)
            return
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            # already on the request's event loop (handler called emit_event):
            # enqueue directly so ordering vs. yielded deltas is preserved
            queue.put_nowait((kind, payload))
        else:
            # off-thread (a framework tool running in a threadpool): hop back
            # onto the loop safely
            loop.call_soon_threadsafe(queue.put_nowait, (kind, payload))


# Arguments and results ride on progress events and into the memory transcript,
# so a tool that returns a whole document does not get to fill either.
_MAX_EVENT_TEXT = 4000
# A tool call's arguments are JSON a client may parse (the chat panel shows
# them as the call was made), so they are bounded far more loosely than a
# result or a message, which are read by a person.
_MAX_ARGS_TEXT = 64_000


def _bounded_text(value: Any, limit: int = _MAX_EVENT_TEXT) -> str:
    if isinstance(value, str):
        text = value
    else:
        try:
            text = json.dumps(value, default=str)
        except (TypeError, ValueError):
            text = str(value)
    if len(text) > limit:
        return text[:limit] + "…"
    return text


#: What makes a question the one that was asked: the id names it, these say what it is.
_ASKED_KEYS = ("message", "reason", "response_schema", "tool_call_id", "metadata")


def _question_fingerprint(question: dict[str, Any]) -> str:
    """A digest of what a question asks, to tell an answer's question from another under the same id."""
    import hashlib  # noqa: PLC0415

    asked = {key: question.get(key) for key in _ASKED_KEYS}
    return hashlib.sha256(
        json.dumps(asked, sort_keys=True, default=str).encode()
    ).hexdigest()[:32]


class Interrupted(Exception):  # noqa: N818 -- it is a signal, not an error
    """Raised by ``ctx.interrupt`` to end the run with a question for a person.

    The route catches it and ends the run with an AG-UI interrupt outcome; a
    handler that catches it by accident (``except Exception``) keeps the turn
    from pausing, so let it through.
    """

    def __init__(self, interrupts: list[dict[str, Any]]):
        super().__init__("the turn is waiting for a person")
        self.interrupts = interrupts
