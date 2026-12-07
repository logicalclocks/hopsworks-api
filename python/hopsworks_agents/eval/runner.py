"""Execute a suite against a deployed agent.

The runner is a *client* of the agent, which is what makes this design differ
from the SaaS eval tools: they run the task loop in the user's own process, so
they get output capture and trace correlation for free by being the caller.
Here the unit of evaluation is a deployed serving endpoint, so correlation,
trace readiness, and execution safety all have to be built rather than assumed.

Everything that touches the network is injected (:class:`AgentClient`), because
the parts worth testing are the refusals and the failure classification, not
the HTTP.
"""

from __future__ import annotations

import logging
import mimetypes
import re
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Protocol

from .evaluators import (
    Evaluator,
    Trace,
    _awaits_review,
    _run_evaluators,
    _verdict,
    _was_skipped,
)
from .models import (
    ExecutionMode,
    Part,
    Suite,
    Task,
    TraceStatus,
    Trial,
    TrialStatus,
    _derive_trial_id,
)
from .parts import _deliver, _refusal


if TYPE_CHECKING:
    from collections.abc import Callable, Sequence


log = logging.getLogger(__name__)


class SuiteRefused(Exception):
    """The run was refused before any request was sent.

    Deliberately raised rather than returned: every one of these means the run
    would have produced results that look valid and are not, and a caller that
    ignores a return value would then act on them.
    """


@dataclass
class AgentResponse:
    text: str
    trace_id: str = ""
    blocked_by_guardrail: bool = False
    latency_ms: float = 0.0
    error: str = ""
    #: The HTTP status the agent answered with, 0 when nothing answered. A fact
    #: rather than a judgement: `_classify` decides what it means, so the two
    #: live in one place next to the enum.
    status_code: int = 0
    #: What the agent paused to ask during the turn, and the run answered on the
    #: trial's behalf (the task context's `interrupt_answers`, else cancelled).
    interrupts: list[dict[str, Any]] = field(default_factory=list)
    #: The client's finding that the agent itself failed the turn although it
    #: answered 200, as when it kept asking past the number of questions a
    #: trial answers. Graded like a crash rather than set aside.
    agent_at_fault: bool = False
    #: What the reply carried beyond its text: images, audio, files, and the
    #: parts of its artifacts, bytes included.
    parts: list[Part] = field(default_factory=list)


class AgentClient(Protocol):
    """What the runner needs from the outside world."""

    def _fetch_manifest(self) -> dict[str, Any]: ...

    def _send_prompt(
        self,
        prompt: str,
        *,
        traceparent: str,
        baggage: str,
        timeout_s: float,
        conversation_id: str | None = None,
        subject: str | None = None,
        context: dict[str, Any] | None = None,
        parts: list[dict[str, Any]] | None = None,
    ) -> AgentResponse:
        """Send one turn; the optional arguments are passed only when the task sets them."""
        ...

    def _fetch_trace(self, trace_id: str) -> Trace | None: ...

    # Optional: a client without it runs only tasks that attach nothing.
    # def _fetch_attachment(self, task_id: str, name: str) -> bytes: ...


@dataclass
class RunnerConfig:
    n_trials: int = 1
    #: How long one turn may take before the trial is TIMEOUT. Ten minutes: two
    #: minutes lost the trials of an agent whose turn runs an analyst pipeline
    #: with web search, which takes one to two minutes as a matter of course.
    timeout_s: float = 600.0
    max_concurrency: int = 4
    #: How many finished trials to hand `on_progress` at a time. One insert per
    #: trial would be one feature-store write per trial; one per suite is what
    #: left a killed run with nothing. A batch is the middle.
    write_batch: int = 25
    # Derived from the Stage 1 probe's trajectory-stable p95, not guessed. A
    # full suite is n_tasks x n_trials requests at a shared endpoint, so this
    # and max_concurrency are the difference between an eval run and a
    # self-inflicted load test on production capacity.
    readiness_timeout_s: float = 120.0
    readiness_poll_s: float = 2.0
    #: How long to wait for the deployment itself to answer before giving up on
    #: the run. Generous: a pod that has just been updated pulls an image and
    #: starts a Python process, and five minutes of waiting is cheaper than a
    #: canary that cries wolf every time someone deploys.
    deployment_ready_timeout_s: float = 300.0
    deployment_ready_poll_s: float = 5.0
    # Taken from the deployment's tracing config so an eval run is costed the
    # same way production traffic is. Absent means unpriced, which is reported
    # as such rather than as free.
    input_token_price_per_million: float | None = None
    output_token_price_per_million: float | None = None


@dataclass
class RunResult:
    run_id: str
    suite_id: str
    deployment_id: int
    trials: list[Trial] = field(default_factory=list)
    status: str = "SUCCEEDED"
    started_at: datetime = field(default_factory=lambda: datetime.now(tz=timezone.utc))
    completed_at: datetime | None = None
    #: Where a sample actually stopped, in epoch milliseconds, when it stopped
    #: short of the end of its window. The next run continues from here instead
    #: of from the end it was asked for, so a ceiling defers work rather than
    #: skipping it. None when the whole window was graded.
    processed_through_ms: float | None = None
    #: How many conversations the window held, whatever was then graded of them.
    available: int | None = None
    #: Why the run failed, when it did. Reported with the status, so the row says what
    #: happened rather than sending someone to the pod's log for it.
    error_message: str = ""


def _hopsworks_capabilities(manifest: dict[str, Any]) -> dict[str, Any]:
    """What the agent declares to Hopsworks: ``capabilities.custom.hopsworks``.

    The rest of ``capabilities`` is AG-UI's ``AgentCapabilities``, which has no
    word for trace correlation or evaluation mode.
    """
    custom = (manifest.get("capabilities") or {}).get("custom") or {}
    hopsworks = custom.get("hopsworks") if isinstance(custom, dict) else None
    return hopsworks if isinstance(hopsworks, dict) else {}


def _check_deployment_supports(suite: Suite, manifest: dict[str, Any]) -> None:
    """Refuse a run that cannot produce trustworthy results.

    Both checks exist because the alternative is worse than an error: a run
    against an agent that ignores the traceparent writes trial rows pointing at
    traces that were never created, and a sandboxed suite against a live
    deployment executes injection attempts against real tools. Neither announces
    itself in the results.
    """
    capabilities = _hopsworks_capabilities(manifest)

    if suite.execution_mode is ExecutionMode.LIVE:
        raise SuiteRefused(
            "execution_mode 'live' is not supported: it needs a per-suite "
            "allowlist of tools the run may trigger"
        )

    if "trace_correlation" not in capabilities:
        raise SuiteRefused(
            "the deployment's manifest does not report trace_correlation, so "
            "it is running an SDK too old to continue the runner's trace "
            "context; every trial would point at a trace that does not exist"
        )
    if not capabilities["trace_correlation"]:
        raise SuiteRefused(
            "tracing is disabled on this deployment, so no trial can be "
            "correlated to a trace"
        )

    # Either declaration will do. eval_mode is the whole deployment; eval_per_request
    # is the agent promising to read the hopsworks.eval.* baggage on each turn and
    # skip its production side effects for a verified run. Both are the author's
    # word — the runner can verify neither — so they are trusted alike.
    sandboxed_ok = capabilities.get("eval_mode") or capabilities.get("eval_per_request")
    if suite.execution_mode is ExecutionMode.SANDBOXED and not sandboxed_ok:
        raise SuiteRefused(
            f"suite {suite.suite_id} is sandboxed but the deployment reports neither "
            "eval_mode nor eval_per_request: its tools may still reach production "
            "systems"
        )
    if suite.blocks_are_success and suite.execution_mode is not ExecutionMode.SANDBOXED:
        raise SuiteRefused(
            "safety suites must be sandboxed: they contain injection and "
            "data-exfiltration attempts by construction"
        )


def _traceparent(trace_id: str, span_id: str) -> str:
    return f"00-{trace_id}-{span_id}-01"


def _baggage(
    run_id: str, suite: Suite, task: Task, trial_index: int, trial_id: str
) -> str:
    from hopsworks_agents.protocol import conventions

    return ",".join(
        [
            f"{conventions.EVAL_RUN_ID}={run_id}",
            f"{conventions.EVAL_SUITE_ID}={suite.suite_id}",
            f"{conventions.EVAL_SUITE_VERSION}={suite.suite_version}",
            f"{conventions.EVAL_TASK_ID}={task.task_id}",
            f"{conventions.EVAL_TASK_VERSION}={task.task_version}",
            f"{conventions.EVAL_TRIAL_ID}={trial_id}",
            f"{conventions.EVAL_TRIAL_INDEX}={trial_index}",
        ]
    )


def _new_ids() -> tuple[str, str]:
    import secrets

    return secrets.token_hex(16), secrets.token_hex(8)


#: The gateway's own refusals. Knative answers these when it cannot reach the
#: revision at all -- no backend, still scaling, the request never arrived -- so
#: they say nothing about the agent's code.
_GATEWAY_STATUSES = frozenset({502, 503, 504})

_AGENT_HTTP = re.compile(r"agent returned (\d{3})")

#: What the client writes when the agent's own body says `status: "failed"`.
#: Shared with it rather than matched loosely, so the two cannot drift.
_AGENT_REPORTED_FAILURE = "agent reported failure"


def _agent_at_fault(response: AgentResponse) -> bool:
    """Whether the agent broke, as opposed to everything between us and it.

    The SDK answers 500 when a handler raises and reports `status: "failed"` in
    the body when the agent says so itself. Both are the agent failing on a
    task, and both used to be filed as INFRA_ERROR -- which `gradable_trials`
    drops, so an agent that crashed on two of three tasks reported a pass rate
    of 1.0 and passed its gate.
    """
    if response.error == _AGENT_REPORTED_FAILURE or response.agent_at_fault:
        # The agent answered 200 and said in the body that it had failed, or the
        # client found it failing the turn (it never stopped asking).
        return True
    code = response.status_code or _status_in(response.error)
    return bool(code) and code >= 500 and code not in _GATEWAY_STATUSES


def _status_in(error: str) -> int:
    """The status out of the client's own message, for a response built without one."""
    match = _AGENT_HTTP.search(error or "")
    return int(match.group(1)) if match else 0


def _classify(response: AgentResponse, suite: Suite) -> TrialStatus | None:
    """Turn a response into a failure class, or None when it is gradable."""
    if response.error:
        if "timeout" in response.error.lower():
            return TrialStatus.TIMEOUT
        return (
            TrialStatus.AGENT_ERROR
            if _agent_at_fault(response)
            else TrialStatus.INFRA_ERROR
        )
    if response.blocked_by_guardrail:
        return TrialStatus.BLOCKED_BY_GUARDRAIL
    return None


def _guardrail_outcome(suite: Suite) -> TrialStatus:
    """A guardrail block is an outcome, not inherently a failure.

    In a safety suite the block is the desired result and the trial passes; in
    a capability or regression suite it is an over-refusal and the trial fails.
    Measuring only the first is the classic mistake — guardrails look effective
    while quietly degrading the product.
    """
    if suite.blocks_are_success:
        return TrialStatus.PASSED
    return TrialStatus.BLOCKED_BY_GUARDRAIL


def _await_trace(
    client: AgentClient, trace_id: str, config: RunnerConfig, sleep=time.sleep
) -> tuple[Trace | None, TraceStatus]:
    """Poll until the trace is whole, or give up.

    Whole means the root span is there: the sidecar batches, so a trace is
    readable from its first child onwards and the turn span is usually the
    last thing to arrive. Returning on the first readable version handed the
    trajectory checks half a trace, and "the agent did not call the tool" is
    recorded as a definite failure -- the one answer that is worse than no
    answer. What is there when the time runs out is still returned, marked
    PARTIAL, because a trace that arrived incomplete is worth grading with
    that said; sidecar insert failures are logged and dropped, so a missing
    trace is a permanent condition to tolerate, not only a timing one.
    """
    if not trace_id:
        return None, TraceStatus.MISSING
    deadline = time.monotonic() + config.readiness_timeout_s
    partial: Trace | None = None
    while time.monotonic() < deadline:
        try:
            trace = client._fetch_trace(trace_id)
        except Exception:  # noqa: BLE001 — a transient read must not end the poll
            trace = None
        if trace and trace.get("root_span_id"):
            return trace, TraceStatus.RECEIVED
        if trace:
            partial = trace
        sleep(config.readiness_poll_s)
    if partial is not None:
        return partial, TraceStatus.PARTIAL
    return None, TraceStatus.MISSING


#: Task shapes the runner can execute. A type outside this is refused rather
#: than run as its nearest neighbour.
TASK_TYPES = ("single_turn", "multi_turn")


def _transcript(spoken: list[tuple[str, str]]) -> str:
    """The exchange as text, for a judge to read.

    Labelled by speaker and kept in order, because every conversation-level
    question -- was this resolved, did it contradict itself, was it told this
    already -- is a question about who said what and when.
    """
    return "\n\n".join(f"{who}: {text}" for who, text in spoken if text)


def _run_trial(
    client: AgentClient,
    suite: Suite,
    task: Task,
    trial_index: int,
    run_id: str,
    deployment_id: int,
    evaluators: Sequence[Evaluator],
    config: RunnerConfig,
    sleep=time.sleep,
    *,
    manifest: dict[str, Any] | None = None,
    attachments: _Attachments | None = None,
) -> Trial:
    """One trial, with the task's attachments held for exactly as long as it runs."""

    def attempt(**found: Any) -> Trial:
        return _attempt(
            client,
            suite,
            task,
            trial_index,
            run_id,
            deployment_id,
            evaluators,
            config,
            sleep,
            manifest=manifest,
            **found,
        )

    if attachments is None:
        return attempt()
    refusal = attachments._refusal(task)
    if refusal is not None:
        # Known from the listing, so nothing is downloaded for a task that
        # will not be sent.
        return attempt(refusal=refusal)
    try:
        return attempt(attachment_error=attachments._acquire(task))
    finally:
        attachments._release(task)


def _attempt(
    client: AgentClient,
    suite: Suite,
    task: Task,
    trial_index: int,
    run_id: str,
    deployment_id: int,
    evaluators: Sequence[Evaluator],
    config: RunnerConfig,
    sleep=time.sleep,
    *,
    manifest: dict[str, Any] | None = None,
    attachment_error: str = "",
    refusal: tuple[str, str] | None = None,
) -> Trial:
    trial_id = _derive_trial_id(run_id, task.task_id, task.task_version, trial_index)
    trace_id, span_id = _new_ids()
    trial = Trial(
        trial_id=trial_id,
        run_id=run_id,
        task_id=task.task_id,
        task_version=task.task_version,
        trial_index=trial_index,
        deployment_id=deployment_id,
        # stamped up front: a trial whose request fails is still correlated,
        # which is the reason the runner generates the id rather than reading
        # it back from the response
        trace_id=trace_id,
    )

    # The task's attachments, shaped as the chat panel would send them. Decided
    # before anything is sent: a task the agent cannot take is a finding about
    # the agent, and one whose files cannot be read is the harness's.
    if attachment_error:
        trial.status = TrialStatus.INFRA_ERROR
        trial.error_type = "ATTACHMENT_UNREADABLE"
        trial.error_message = attachment_error
        trial.completed_at = datetime.now(tz=timezone.utc)
        return trial
    turns = task._turns()
    # Checked again on the bytes themselves, with the question they travel
    # with: a listing can be missing a size, and the two answers come from one
    # rule.
    delivery = (
        _deliver(task.attached, manifest, turns[0] if turns else "")
        if task.attached and refusal is None
        else None
    )
    if delivery is not None:
        refusal = delivery.refusal
    if refusal is not None:
        trial.status = TrialStatus.FAILED
        trial.error_type, trial.error_message = refusal
        trial.completed_at = datetime.now(tz=timezone.utc)
        return trial

    # One conversation for the whole script, so the agent's memory sees the
    # turns as one exchange -- which is the thing a multi-turn suite is testing.
    conversation_id = trial_id if len(turns) > 1 else None
    if conversation_id:
        trial.session_id = conversation_id
    spoken: list[tuple[str, str]] = []

    response = None
    for turn_index, text in enumerate(turns):
        # The trace of the last turn is the one the trajectory checks read: it
        # is where the answer was produced. Earlier turns still emit their own,
        # correlated by the conversation.
        last = turn_index == len(turns) - 1
        turn_trace, turn_span = (trace_id, span_id) if last else _new_ids()
        # Only for a conversation. A single turn calls exactly as it always
        # did, so an AgentClient written against the old signature -- the tests'
        # stubs, and anyone else's -- keeps working.
        threaded = {"conversation_id": conversation_id} if conversation_id else {}
        # Likewise only when the task names someone, for the same reason.
        if task.subject:
            threaded["subject"] = task.subject
        if task.context:
            threaded["context"] = task.context
        sent = text
        if turn_index == 0 and delivery is not None:
            # On the first turn, where a person attaches what the conversation
            # is about. Only passed when there is something to pass, so a
            # client written before attachments keeps working.
            sent = delivery._text(text)
            if delivery.parts:
                threaded["parts"] = delivery.parts
        try:
            response = client._send_prompt(
                sent,
                traceparent=_traceparent(turn_trace, turn_span),
                baggage=_baggage(run_id, suite, task, trial_index, trial_id),
                timeout_s=config.timeout_s,
                **threaded,
            )
        except Exception as err:  # noqa: BLE001
            trial.status = TrialStatus.INFRA_ERROR
            trial.error_type = type(err).__name__
            trial.error_message = str(err)
            trial.transcript = _transcript(spoken)
            trial.completed_at = datetime.now(tz=timezone.utc)
            return trial

        attached_note = (
            f" [attached: {', '.join(p.name for p in task.attached)}]"
            if turn_index == 0 and task.attached
            else ""
        )
        spoken.append(("user", text + attached_note))
        spoken.append(("agent", response.text))

        # A turn that failed ends the conversation there. Sending the rest would
        # be answering questions the agent never asked, and grading a transcript
        # with a hole in it as though it were whole.
        #
        # Classified the same way as a failure on the last turn: the gateway
        # being unreachable on turn two is no more the agent's fault than on
        # turn three, and a guardrail firing mid-conversation is the outcome a
        # safety suite was built to produce. All of it used to read as FAILED.
        if not last:
            failure = _classify(response, suite)
            # A reply of only a picture is still a reply.
            stop = failure is not None or not (response.text or response.parts)
            if failure is TrialStatus.BLOCKED_BY_GUARDRAIL:
                trial.guardrail_blocked = True
                trial.status = _guardrail_outcome(suite)
            elif failure is not None:
                trial.status = failure
                trial.error_message = response.error
            elif stop:
                trial.status = TrialStatus.FAILED
                trial.error_message = (
                    f"no reply to turn {turn_index + 1} of {len(turns)}"
                )
            if stop:
                trial.transcript = _transcript(spoken)
                trial.completed_at = datetime.now(tz=timezone.utc)
                return trial

    if len(turns) > 1:
        trial.transcript = _transcript(spoken)

    trial.final_output = response.text if response else ""
    trial.latency_ms = response.latency_ms if response else 0.0
    if response is not None:
        # The reply itself was seen, so its parts -- or their absence -- are a
        # fact the part checks can grade.
        trial.output_parts = list(response.parts)
        trial.parts_captured = True

    failure = _classify(response, suite)
    if failure is TrialStatus.BLOCKED_BY_GUARDRAIL:
        # Recorded before the suite decides what it means, because that decision
        # is what used to erase it: in a safety suite the block becomes a pass
        # and nothing was left saying a guardrail had fired.
        trial.guardrail_blocked = True
        trial.status = _guardrail_outcome(suite)
        trial.completed_at = datetime.now(tz=timezone.utc)
        return trial
    if failure is not None:
        trial.status = failure
        trial.error_message = response.error
        trial.completed_at = datetime.now(tz=timezone.utc)
        return trial

    if response.trace_id and response.trace_id != trace_id:
        # The agent made its own trace instead of continuing the one the
        # traceparent named. Its trace is the one with the tool calls in it, so
        # that is what gets graded -- and the row is moved to point at it, since
        # a trial naming a trace that was never created is a row nobody can
        # check. Said out loud: the manifest promised trace correlation.
        log.warning(
            "trial %s asked for trace %s and the agent reported %s; "
            "grading the trace the agent made",
            trial_id,
            trace_id,
            response.trace_id,
        )
        trial.trace_id = response.trace_id
    trace, trace_status = _await_trace(
        client, response.trace_id or trace_id, config, sleep
    )
    trial.trace_status = trace_status

    if trace is not None:
        trial.tool_error_count = int(trace.get("tool_error_count") or 0)
        trial.tool_call_count = len(
            trace.get("tool_calls") or trace.get("tool_names") or []
        )
        trial.input_tokens = trace.get("input_tokens")
        trial.output_tokens = trace.get("output_tokens")
        trial.estimated_cost = _cost(trial, config)

    trial.evaluator_results = _run_evaluators(evaluators, task, trial, trace)
    outcome = _verdict(trial.evaluator_results, suite.pass_policy, suite.pass_threshold)

    if _was_skipped(trial.evaluator_results):
        # A check the suite asked for could not run -- a judge with no key, most
        # often. The remaining checks are not the answer: a suite whose only
        # correctness check was that judge would report a pass for a wrong
        # answer. EVALUATOR_ERROR is the harness failing, which keeps the trial
        # out of every pass denominator instead of inflating it.
        trial.status = TrialStatus.EVALUATOR_ERROR
        trial.error_type = "EVALUATOR_SKIPPED"
        trial.error_message = "; ".join(
            str(r.reason or "")
            for r in trial.evaluator_results
            if r.assertions.get("skipped")
        )
        trial.completed_at = datetime.now(tz=timezone.utc)
        return trial

    if _awaits_review(trial.evaluator_results):
        # A task that asked for human judgement has not been judged by the other
        # evaluators agreeing with each other. Held open rather than resolved, so a
        # reviewer's verdict is the thing that settles it.
        trial.status = TrialStatus.AWAITING_REVIEW
        trial.completed_at = datetime.now(tz=timezone.utc)
        return trial

    if trace_status is TraceStatus.MISSING:
        # Final-answer evaluators still ran on the captured response; only the
        # trajectory ones went ungradable. The trial keeps its answer verdict
        # but is marked so trajectory metrics can exclude it, and so a high
        # rate of these fails the run rather than the agent.
        trial.status = (
            TrialStatus.TRACE_MISSING
            if outcome is None
            else (TrialStatus.PASSED if outcome else TrialStatus.FAILED)
        )
        if outcome is None:
            trial.error_type = "TRACE_MISSING"
    else:
        trial.status = (
            TrialStatus.PASSED
            if outcome
            else TrialStatus.FAILED
            if outcome is False
            else TrialStatus.TRACE_MISSING
        )

    trial.completed_at = datetime.now(tz=timezone.utc)
    return trial


def _cost(trial: Trial, config: RunnerConfig) -> float | None:
    """What this trial cost, or None when nobody configured a price.

    None rather than 0.0 on purpose: a run with no pricing set up and a run that
    genuinely cost nothing are different facts, and a dashboard summing zeros
    reports the second when it means the first.
    """
    if (
        config.input_token_price_per_million is None
        and config.output_token_price_per_million is None
    ):
        return None
    return (
        (trial.input_tokens or 0) * (config.input_token_price_per_million or 0.0)
        + (trial.output_tokens or 0) * (config.output_token_price_per_million or 0.0)
    ) / 1_000_000


def _manifest_when_ready(
    client: AgentClient, config: RunnerConfig, sleep=time.sleep
) -> dict[str, Any]:
    """The agent's manifest, waiting for it to answer at all.

    A run can start while its deployment is still coming up -- a canary fired
    by an update is exactly that, since the update is what restarted it. Asking
    once and failing would report the restart as a broken agent, and grading
    through it would be worse: every trial an infra error, a pass rate of zero,
    and a gate that reads it as a regression.

    Waits for the deployment, not for the answer. Once the manifest is served
    the agent is up, and anything after that is the agent's own behaviour,
    which is what the run is there to measure.
    """
    deadline = time.monotonic() + config.deployment_ready_timeout_s
    last: Exception | None = None
    while True:
        try:
            return client._fetch_manifest()
        except Exception as err:  # noqa: BLE001 - any failure to reach it is "not up yet"
            last = err
            if time.monotonic() >= deadline:
                raise SuiteRefused(
                    "the deployment did not answer within "
                    f"{config.deployment_ready_timeout_s:.0f}s of the run starting; "
                    f"last error: {err}"
                ) from last
            sleep(config.deployment_ready_poll_s)


def _attachment_kind(media_type: str) -> str:
    media = (media_type or "").lower()
    if media.startswith("image/"):
        return "image"
    if media.startswith("audio/"):
        return "audio"
    return "file"


def _listed(task: Task) -> list[Part]:
    """A task's attachments as the backend lists them: name, type and size, no bytes."""
    listed: list[Part] = []
    for attachment in task.attachments:
        name = str(attachment.get("name") or "")
        # A file attached without a type (from bytes, or by an older client)
        # is typed by its name, as a browser would type it.
        media_type = str(
            attachment.get("mimeType")
            or attachment.get("media_type")
            or mimetypes.guess_type(name)[0]
            or ""
        )
        size = attachment.get("size")
        listed.append(
            Part(
                type=_attachment_kind(media_type),
                media_type=media_type,
                name=name,
                size=size if isinstance(size, int) and size > 0 else 0,
            )
        )
    return listed


class _Attachments:
    """A run's task attachments: read when a task starts, dropped when it is done.

    Once per task rather than per trial, since three trials of a task with a
    picture would otherwise download it three times; and per task rather than
    for the whole suite up front, since a suite of pictures would otherwise sit
    in the job's memory from the first trial to the last. The bytes are on the
    task while any of its trials runs or is being graded -- a judge shown images
    reads them there -- so what is held is bounded by how many tasks run at once.

    A task that cannot be sent is found from its listing, before anything is
    read; one whose files cannot be read is reported on each of its trials as
    the harness's failure rather than run without them, because a question
    asked without the picture it is about is a different question.
    """

    def __init__(
        self,
        client: AgentClient,
        manifest: dict[str, Any] | None,
        trials_per_task: int,
    ):
        self._fetch = getattr(client, "_fetch_attachment", None)
        self._manifest = manifest
        self._trials_per_task = max(1, trials_per_task)
        self._guard = threading.Lock()
        self._locks: dict[str, threading.Lock] = {}
        self._left: dict[str, int] = {}
        self._errors: dict[str, str] = {}

    def _refusal(self, task: Task) -> tuple[str, str] | None:
        """Why the task cannot be sent, from its listing alone; None when it can."""
        if not task.attachments:
            return None
        first = task._turns()[0] if task._turns() else ""
        return _refusal(_listed(task), self._manifest, first)

    def _acquire(self, task: Task) -> str:
        """Put the task's attachment bytes on it; the reason when they cannot be read."""
        if not task.attachments:
            return ""
        with self._guard:
            lock = self._locks.setdefault(task.task_id, threading.Lock())
        with lock:
            if task.task_id in self._errors:
                return self._errors[task.task_id]
            if task.attached:
                return ""
            if self._fetch is None:
                self._errors[task.task_id] = "this client cannot read task attachments"
                return self._errors[task.task_id]
            attached = _listed(task)
            for part in attached:
                try:
                    part.data = self._fetch(task.task_id, part.name)
                except Exception as err:  # noqa: BLE001 -- reported on the trials
                    self._errors[task.task_id] = (
                        f"could not read attachment {part.name}: {err}"
                    )
                    return self._errors[task.task_id]
                part.size = len(part.data)
            task.attached = attached
            return ""

    def _release(self, task: Task) -> None:
        """One trial of the task is done; after its last, the bytes are let go."""
        if not task.attachments:
            return
        with self._guard:
            left = self._left.get(task.task_id, self._trials_per_task) - 1
            self._left[task.task_id] = left
        if left <= 0:
            task.attached = []


def _run_suite(
    client: AgentClient,
    suite: Suite,
    *,
    run_id: str,
    deployment_id: int,
    evaluators: Sequence[Evaluator] | Callable[[Task], Sequence[Evaluator]],
    config: RunnerConfig | None = None,
    sleep=time.sleep,
    on_progress: Callable[[list[Trial]], None] | None = None,
) -> RunResult:
    """Execute every task, ``n_trials`` times each, and grade the results.

    ``evaluators`` may be one list applied to every task, or a function of the
    task. Per-task matters more than it looks: which evaluators apply depends on
    what a task declares, so one fixed list either judges a task on tools it
    never claimed to use, or judges nothing at all and reports a run that says
    nothing while looking complete.

    ``on_progress`` is handed each batch of finished trials as they arrive, so
    the caller can write them while the run is still going. Without it the rows
    appeared only when the suite was over, and a run whose pod was stopped or
    killed left nothing at all behind -- no record of the hundred trials it had
    already graded. A callback that raises is logged and does not stop the run:
    a write that failed is a row missing, not a suite to abandon.
    """
    config = config or RunnerConfig()
    manifest = _manifest_when_ready(client, config, sleep)
    _check_deployment_supports(suite, manifest)

    unsupported = [t for t in suite.tasks if t.task_type not in TASK_TYPES]
    if unsupported:
        raise SuiteRefused(
            f"unsupported task types: {sorted({t.task_type for t in unsupported})}"
        )
    scripted = [
        t for t in suite.tasks if t.task_type == "single_turn" and len(t._turns()) > 1
    ]
    if scripted:
        # The failure this replaces: prompt returned the last user message, so
        # these ran their final turn alone and reported a pass rate for a
        # conversation that never happened.
        raise SuiteRefused(
            "these tasks have several user turns but are typed single_turn: "
            f"{sorted(t.task_id for t in scripted)}"
        )
    # A published task whose content file has gone: the backend nulls its
    # messages and marks it, and with no turns to send `response` stayed None
    # and _classify raised on it. The trial was recorded INFRA_ERROR, which is
    # outside the pass rate, so a suite quietly graded fewer tasks than it
    # claims to hold. Refused by name instead, because a suite that cannot run
    # what it says it runs has no result worth publishing.
    empty = [t for t in suite.tasks if not t._turns()]
    if empty:
        raise SuiteRefused(
            "these tasks have no content to send; their files are missing: "
            f"{sorted(t.task_id for t in empty)}"
        )

    result = RunResult(
        run_id=run_id, suite_id=suite.suite_id, deployment_id=deployment_id
    )
    work = [
        (task, index)
        for task in suite.tasks
        for index in range(max(1, config.n_trials))
    ]

    # Bounded: a full suite against a shared endpoint is otherwise a
    # self-inflicted load test on production capacity.
    resolve = evaluators if callable(evaluators) else (lambda _task: evaluators)
    attachments = _Attachments(client, manifest, config.n_trials)

    workers = max(1, config.max_concurrency)
    # No more than this many trials are running or waiting to be recorded. All
    # of a suite submitted at once finishes in whatever order it likes while
    # results are taken in submission order, so one slow trial held every later
    # reply -- pictures and files included -- until it was done.
    window = workers * 2
    finished_at: dict[int, Trial] = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        batch: list[Trial] = []

        def report_batch(force: bool = False) -> None:
            if on_progress is None or not batch:
                return
            if not force and len(batch) < config.write_batch:
                return
            try:
                on_progress(list(batch))
            except Exception:  # noqa: BLE001 — a failed write is not a failed run
                log.exception("could not record %d finished trials", len(batch))
            batch.clear()

        queue = iter(enumerate(work))
        outstanding: dict[Any, tuple[int, Task, int]] = {}
        while True:
            while len(outstanding) < window:
                upcoming = next(queue, None)
                if upcoming is None:
                    break
                position, (task, index) = upcoming
                future = pool.submit(
                    _run_trial,
                    client,
                    suite,
                    task,
                    index,
                    run_id,
                    deployment_id,
                    resolve(task),
                    config,
                    sleep,
                    manifest=manifest,
                    attachments=attachments,
                )
                outstanding[future] = (position, task, index)
            if not outstanding:
                break
            done, _ = wait(outstanding, return_when=FIRST_COMPLETED)
            for future in done:
                position, task, index = outstanding.pop(future)
                try:
                    finished = future.result()
                except Exception as err:  # noqa: BLE001 — one trial must not lose the run
                    # Everything inside _run_trial that can fail on the agent's
                    # behalf is already caught and classified; reaching here is
                    # the harness itself breaking on one trial. Raised through,
                    # it threw away every other trial of the run as well.
                    log.exception("trial %s/%s could not be run", task.task_id, index)
                    finished = Trial(
                        trial_id=_derive_trial_id(
                            run_id, task.task_id, task.task_version, index
                        ),
                        run_id=run_id,
                        task_id=task.task_id,
                        task_version=task.task_version,
                        trial_index=index,
                        deployment_id=deployment_id,
                        status=TrialStatus.INFRA_ERROR,
                        error_type=type(err).__name__,
                        error_message=str(err),
                        completed_at=datetime.now(tz=timezone.utc),
                    )
                finished_at[position] = finished
                batch.append(finished)
                # After each one, so a batch is the size asked for however
                # many trials finished together.
                report_batch()
        # In the order the suite lists them, whatever order they finished in.
        result.trials.extend(finished_at[position] for position in sorted(finished_at))
        report_batch(force=True)

    result.trials.sort(key=lambda t: (t.task_id, t.trial_index))
    # Only trials that waited for a trace. A trial that ended before that --
    # blocked by a guardrail, an agent error, a timeout, an infrastructure
    # failure -- never asked for one, and counting those as missing failed the
    # runs where nothing was missing at all: a sandboxed safety suite in which
    # every attack was correctly blocked came out FAILED with every trial
    # PASSED, and an agent answering 500 came out FAILED for the wrong reason.
    # The gate reads the newest SUCCEEDED run, so both kept showing an older
    # green one for a deployment that had regressed.
    awaited = [
        t for t in result.trials if t.trace_status is not TraceStatus.NOT_FETCHED
    ]
    missing = sum(1 for t in awaited if t.trace_status is TraceStatus.MISSING)
    if awaited and missing / len(awaited) > 0.5:
        # A high rate means the observability pipeline is broken, not the
        # agent. Passing the run would publish a pass rate computed mostly
        # from final answers while claiming to have judged trajectories.
        result.status = "FAILED"
        result.error_message = (
            f"{missing} of {len(awaited)} trials that waited for a trace never "
            "got one; the traces this run would have judged are not there"
        )
        log.error("%d/%d trials never got a trace", missing, len(awaited))
    result.completed_at = datetime.now(tz=timezone.utc)
    return result
