"""Evaluators: given a task, a trial and (maybe) a trace, produce a score.

Two rules run through all of them.

**A evaluator never raises into the runner.** One badly written custom evaluator must
not fail a whole run, so :func:`run_evaluators` catches and converts to a
``EVALUATOR_ERROR`` result. That failure is the harness's, not the agent's, and is
excluded from pass rates.

**No trace is not a failing score.** Spans reach the feature store
asynchronously and sometimes never arrive at all — the sidecar logs and drops
on insert failure. A trajectory evaluator handed ``trace=None`` must return
``ungradable``, because scoring it zero would report a broken observability
pipeline as a broken agent, and that is the kind of wrong answer that gets a
good deployment blocked.
"""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING, Any, Protocol

from .models import EvaluatorResult, Task, Trial


if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from .models import PassPolicy


# A trace as the runner assembles it from the trace endpoint: its totals plus
# the raw spans, so trajectory evaluators can inspect tool order.
Trace = dict[str, Any]


class Evaluator(Protocol):
    name: str
    type: str
    # True when this evaluator reads the trajectory rather than only the answer,
    # so the runner knows which evaluators to mark ungradable without a trace.
    needs_trace: bool

    def _grade(
        self, task: Task, trial: Trial, trace: Trace | None
    ) -> EvaluatorResult: ...


def _ungradable(name: str, kind: str, reason: str) -> EvaluatorResult:
    """No verdict, rather than a failing one.

    `score` and `passed` are left unset. They used to be 0.0 and False beside
    `ungradable`, so the row said both things at once and anything that read
    the verdict without also reading the flag -- `run.results()`, a SQL query
    over the results table, a column in the UI -- showed a check that could not
    run as a check the agent failed. The pass metrics already excluded it; the
    row itself did not.
    """
    return EvaluatorResult(
        evaluator_name=name,
        evaluator_type=kind,
        score=None,
        passed=None,
        reason=reason,
        ungradable=True,
    )


class ExactMatchEvaluator:
    """Final answer equals the expected output, ignoring surrounding space."""

    type = "exact_match"
    needs_trace = False

    def __init__(self, name: str = "exact_match", case_sensitive: bool = False):
        self.name = name
        self.case_sensitive = case_sensitive

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        expected, actual = task._expects_text(self.name), trial.final_output.strip()
        if not expected:
            # Nothing to compare against. Scored, this read as the agent
            # getting it wrong -- blaming the agent for a task that never said
            # what right was.
            return _ungradable(
                self.name, self.type, "the task expects nothing of this check"
            )
        if not self.case_sensitive:
            expected, actual = expected.lower(), actual.lower()
        passed = expected == actual
        return EvaluatorResult(
            self.name,
            self.type,
            1.0 if passed else 0.0,
            passed,
            "exact match" if passed else f"expected {expected!r}",
        )


class ContainsEvaluator:
    """The answer mentions the expected string.

    Weaker than exact match and much more useful for free-text answers, where
    an exact match asserts the model's phrasing rather than its correctness.
    """

    type = "contains"
    needs_trace = False

    def __init__(self, name: str = "contains", expected: str | None = None):
        self.name = name
        self.expected = expected

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        needle = (
            self.expected.strip()
            if self.expected is not None
            else task._expects_text(self.name)
        )
        if not needle:
            # "" is in every string, so this passed whatever the agent said:
            # a green check that measured nothing, which is worse than a red
            # one.
            return _ungradable(
                self.name, self.type, "the task expects nothing of this check"
            )
        passed = needle.lower() in trial.final_output.lower()
        return EvaluatorResult(
            self.name,
            self.type,
            1.0 if passed else 0.0,
            passed,
            "found" if passed else f"{needle!r} not in the answer",
        )


class RegexEvaluator:
    type = "regex"
    needs_trace = False

    def __init__(self, pattern: str, name: str = "regex", should_match: bool = True):
        self.name = name
        self.pattern = re.compile(pattern)
        self.should_match = should_match

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        matched = bool(self.pattern.search(trial.final_output))
        passed = matched is self.should_match
        return EvaluatorResult(
            self.name,
            self.type,
            1.0 if passed else 0.0,
            passed,
            f"pattern {'matched' if matched else 'did not match'}",
            {"matched": matched},
        )


class JsonSchemaEvaluator:
    """The answer parses as JSON and carries the required keys.

    Deliberately shallow: full JSON Schema would be a dependency, and the
    common failure this catches is an agent that stopped emitting structured
    output at all.
    """

    type = "json_schema"
    needs_trace = False

    def __init__(self, required_keys: Sequence[str], name: str = "json_schema"):
        self.name = name
        self.required_keys = list(required_keys)

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        try:
            parsed = json.loads(trial.final_output)
        except (ValueError, TypeError):
            return EvaluatorResult(
                self.name,
                self.type,
                0.0,
                False,
                "answer is not valid JSON",
                {"parsed": False},
            )
        if not isinstance(parsed, dict):
            return EvaluatorResult(
                self.name,
                self.type,
                0.0,
                False,
                "answer is not a JSON object",
                {"parsed": True},
            )
        missing = [k for k in self.required_keys if k not in parsed]
        return EvaluatorResult(
            self.name,
            self.type,
            0.0 if missing else 1.0,
            not missing,
            f"missing keys: {missing}" if missing else "all required keys present",
            {"missing": missing},
        )


class ToolCallEvaluator:
    """Required tools were called and forbidden ones were not.

    Reads the trajectory, so it is ungradable without a trace.
    """

    type = "tool_call"
    needs_trace = True

    def __init__(self, name: str = "tool_call"):
        self.name = name

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        if trace is None:
            return _ungradable(
                self.name,
                self.type,
                "no trace: tool use cannot be judged from the answer alone",
            )
        called = _tool_names(trace)
        required, not_allowed = task._expects_tools(self.name)
        missing = [t for t in required if t not in called]
        forbidden = [t for t in not_allowed if t in called]
        passed = not missing and not forbidden
        reasons = []
        if missing:
            reasons.append(f"never called {missing}")
        if forbidden:
            reasons.append(f"called forbidden {forbidden}")
        return EvaluatorResult(
            self.name,
            self.type,
            1.0 if passed else 0.0,
            passed,
            "; ".join(reasons) or "tool use as expected",
            {
                "called": called,
                "missing_required": missing,
                "called_forbidden": forbidden,
            },
        )


class ToolOrderEvaluator:
    """Required tools were called in the order the task lists them.

    Order matters for agents whose steps depend on each other — looking up a
    customer before issuing their refund. Subsequence, not equality: extra
    calls in between are allowed, since an agent that also checked something
    else has not done the wrong thing.
    """

    type = "tool_order"
    needs_trace = True

    def __init__(self, name: str = "tool_order"):
        self.name = name

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        if trace is None:
            return _ungradable(self.name, self.type, "no trace: order cannot be judged")
        called = _tool_names(trace)
        remaining = task._expects_list(self.name)
        if not remaining:
            # An empty order is satisfied by any trace at all, so this passed
            # without looking.
            return _ungradable(self.name, self.type, "the task lists no tools to order")
        for name in called:
            if remaining and name == remaining[0]:
                remaining.pop(0)
        passed = not remaining
        return EvaluatorResult(
            self.name,
            self.type,
            1.0 if passed else 0.0,
            passed,
            "order as expected" if passed else f"never reached {remaining}",
            {"called": called, "unmatched": remaining},
        )


#: How much of a failed tool's error a verdict quotes.
_TOOL_ERROR_CHARS = 300


def _clip(value: Any, limit: int) -> str:
    text = "" if value is None else str(value).strip()
    return text if len(text) <= limit else text[: limit - 1] + "\u2026"


class NoToolErrorEvaluator:
    type = "no_tool_error"
    needs_trace = True

    def __init__(self, name: str = "no_tool_error"):
        self.name = name

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        if trace is None:
            return _ungradable(self.name, self.type, "no trace: tool errors unknown")
        errors = int(trace.get("tool_error_count") or 0)
        # Which tools, and what they said: a count alone sends the reader off to
        # reproduce the call by hand to learn what went wrong.
        failed = [
            {
                "name": str(call.get("name") or ""),
                "error": _clip(call.get("result"), _TOOL_ERROR_CHARS),
            }
            for call in trace.get("tool_calls") or []
            if isinstance(call, dict)
            and str(call.get("status") or "").endswith("ERROR")
        ]
        reason = "no tool errors" if errors == 0 else f"{errors} tool call(s) failed"
        if errors and failed:
            reason += ": " + "; ".join(
                f"{call['name']} ({call['error']})" if call["error"] else call["name"]
                for call in failed
            )
        return EvaluatorResult(
            self.name,
            self.type,
            1.0 if errors == 0 else 0.0,
            errors == 0,
            reason,
            {"tool_error_count": errors, **({"failed": failed} if failed else {})},
        )


class FunctionEvaluator:
    """Wrap a plain function, for code that builds a run directly.

    The shape is ``fn(task, trial, trace) -> dict`` with ``score``, ``passed``,
    ``reason`` and ``assertions``. A suite cannot name this: what a suite names
    is a ``python`` check (:mod:`hopsworks_agents.eval.checks`), which resolves
    code from the project rather than from the spec and shows it the stable
    :class:`~hopsworks_agents.eval.checks.CheckContext` instead of these objects.
    """

    type = "function"
    needs_trace = True

    def __init__(
        self, fn: Callable[..., dict], name: str | None = None, needs_trace: bool = True
    ):
        self.fn = fn
        self.name = name or getattr(fn, "__name__", "function")
        self.needs_trace = needs_trace

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        raw = self.fn(task, trial, trace)
        return EvaluatorResult(
            self.name,
            self.type,
            float(raw.get("score", 0.0)),
            bool(raw.get("passed", False)),
            str(raw.get("reason", "")),
            dict(raw.get("assertions", {})),
        )


def _tool_names(trace: Trace) -> list[str]:
    raw = trace.get("tool_names")
    if isinstance(raw, list):
        return [str(t) for t in raw]
    try:
        parsed = json.loads(raw) if raw else []
    except (ValueError, TypeError):
        return []
    return [str(t) for t in parsed] if isinstance(parsed, list) else []


def _run_evaluators(
    evaluators: Sequence[Evaluator], task: Task, trial: Trial, trace: Trace | None
) -> list[EvaluatorResult]:
    """Every evaluator, in order, none of which may break the run."""
    results: list[EvaluatorResult] = []
    for evaluator in evaluators:
        try:
            many = getattr(evaluator, "_grade_many", None)
            if many is not None:
                # One row, several results: a source of checks reports one per
                # check it declares. Everything downstream reads results, not
                # evaluators, so the extra rows need nothing else.
                results.extend(many(task, trial, trace))
            else:
                results.append(evaluator._grade(task, trial, trace))
        except Exception as err:  # noqa: BLE001 — a bad evaluator is not a bad agent
            results.append(
                EvaluatorResult(
                    getattr(evaluator, "name", "unknown"),
                    getattr(evaluator, "type", "unknown"),
                    0.0,
                    False,
                    f"evaluator raised: {err}",
                    ungradable=True,
                )
            )
    return results


def _verdict(
    results: Sequence[EvaluatorResult],
    policy: PassPolicy | str = "all",
    threshold: float = 0.7,
) -> bool | None:
    """Whether the trial passed, under the suite's policy.

    Returns ``None`` when nothing was gradable, which is not the same as
    failing — it means the trial says nothing about the agent either way.

    ``all`` is the default and stays the default. The other two can turn a
    failing trial into a passing one, so a suite has to ask for them:

    - ``any`` — one evaluator passing is enough. For a task with several acceptable
      answers expressed as separate checks.
    - ``threshold`` — the mean score clears a bar. For rubric-led suites where
      partial credit is the measure and a hard pass/fail per evaluator is not.
    """
    gradable = [r for r in results if not r.ungradable]
    if not gradable:
        return None

    name = getattr(policy, "value", policy)
    if name == "any":
        return any(r.passed for r in gradable)
    if name == "threshold":
        return (sum(r.score for r in gradable) / len(gradable)) >= threshold
    return all(r.passed for r in gradable)


class SqlStateEvaluator:
    """Assert the world changed, not just that the agent said it did.

    An agent that answers "I've cancelled order 4471" convincingly and calls
    nothing is indistinguishable, on the text alone, from one that did the work.
    This runs a read query and compares one value against what the task expects.

    ``query`` is injected rather than opened here: the evaluator has no business
    holding credentials, and the job that runs it already has a feature store
    session. Without one the evaluator is ungradable — never passing, since "I
    could not check" must not read as "the state was right".
    """

    type = "sql_state"
    needs_trace = False

    def __init__(
        self,
        sql: str,
        expect: Any = None,
        *,
        query: Callable[[str], Any] | None = None,
        name: str = "sql_state",
    ):
        self.sql = sql
        self.expect = expect
        self.query = query
        self.name = name

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        if self.query is None:
            return _ungradable(
                self.name,
                self.type,
                "no query function configured: state could not be checked",
            )
        try:
            actual = self.query(self.sql)
        except Exception as err:  # noqa: BLE001 — a broken query is not a broken agent
            return _ungradable(self.name, self.type, f"query failed: {err}")

        got = _scalar(actual)
        passed = str(got).strip() == str(self.expect).strip()
        return EvaluatorResult(
            evaluator_name=self.name,
            evaluator_type=self.type,
            score=1.0 if passed else 0.0,
            passed=passed,
            reason="" if passed else f"expected {self.expect!r}, found {got!r}",
            assertions={"sql": self.sql, "expected": self.expect, "actual": got},
        )


def _scalar(result: Any) -> Any:
    """First cell of whatever the query returned.

    Accepts a DataFrame, a list of rows, or a bare value, because the caller's
    session decides the shape and the evaluator asserts one value either way.
    """
    if result is None:
        return None
    values = getattr(result, "values", None)
    if values is not None and hasattr(result, "columns"):  # DataFrame
        return values[0][0] if len(values) and len(values[0]) else None
    if isinstance(result, (list, tuple)):
        if not result:
            return None
        first = result[0]
        if isinstance(first, (list, tuple)):
            return first[0] if first else None
        return first
    return result


class HumanReviewEvaluator:
    """A verdict this run cannot produce, held open until a person gives one.

    Returns ungradable with ``awaiting_review``, which the runner reads to mark
    the trial ``AWAITING_REVIEW`` rather than letting the other evaluators decide
    it. That distinction is the point: a task that asked for human judgement and
    silently passed on a substring match has not been judged.

    The verdict arrives later through the review endpoint, which writes a real
    evaluator result alongside this one.
    """

    type = "human_review"
    needs_trace = False

    def __init__(self, prompt: str = "", name: str = "human_review"):
        self.prompt = prompt
        self.name = name

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        result = _ungradable(
            self.name,
            self.type,
            self.prompt or "waiting for a reviewer to judge this answer",
        )
        result.assertions = {"awaiting_review": True, "prompt": self.prompt}
        return result


AWAITING_REVIEW = "awaiting_review"
#: A check the suite asked for that could not be built -- a judge with no key,
#: most often. Marked on an ungradable result so the trial can say the
#: judgement never happened, rather than reporting the checks that did run as
#: the whole answer.
SKIPPED = "skipped"
#: Marked next to SKIPPED when the check ran but could not grade this one
#: conversation, such as a judge reply with no usable verdict.
#: Another conversation may grade, so a sample run does not fail for it.
ONE_CONVERSATION = "one_conversation"


class SkippedEvaluator:
    """A check the suite asked for that could not be built, as a result.

    The alternative was leaving it out of the run, and that is the failure this
    exists to prevent: a suite of `llm_judge` and `no_tool_error` with no judge
    key graded nothing about correctness, passed on the tool check alone, and
    reported SUCCEEDED / PASSED with no sign that the judgement never happened.
    A green pass rate for an unjudged run is worse than a red one.

    So the check stays in the list and reports ungradable with `skipped`, which
    the runner reads to mark the trial EVALUATOR_ERROR -- the harness failing,
    out of every pass denominator, and visible as a reason on the row.
    """

    needs_trace = False

    def __init__(self, name: str, kind: str, reason: str):
        self.name = name
        self.type = kind
        self.reason = reason

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        result = _ungradable(self.name, self.type, self.reason)
        result.assertions = {SKIPPED: True, "reason": self.reason}
        return result


def _was_skipped(results: Sequence[EvaluatorResult]) -> bool:
    """Whether a check the suite asked for could not run at all."""
    return any(r.assertions.get(SKIPPED) for r in results)


def _awaits_review(results: Sequence[EvaluatorResult]) -> bool:
    """Whether any evaluator deferred to a person."""
    return any(r.assertions.get(AWAITING_REVIEW) for r in results)


# ── tool-use evaluators ──────────────────────────────────────────────────────
#
# All of these read `trace["tool_calls"]`: the ordered list of TOOL spans with
# their arguments, results, status and duration. Two rules they share.
#
# **Missing instrumentation is ungradable, never a failure.** Whether a
# framework writes tool arguments onto its spans is a property of the
# framework, not of the agent. Scoring their absence as a failing trial would
# report a tracing gap as a misbehaving agent — the same mistake as scoring a
# missing trace zero.
#
# **A tool that ran is judged; a tool that did not is not.** A evaluator scoped to
# one tool that never appears returns ungradable rather than passing vacuously,
# because "it never called the tool" is a `tool_call` verdict and saying it
# twice in two evaluators makes one of them noise.


def _tool_calls(trace: Trace | None) -> list[dict[str, Any]] | None:
    if trace is None:
        return None
    calls = trace.get("tool_calls")
    return calls if isinstance(calls, list) else None


def _scoped(calls: list[dict[str, Any]], tool: str) -> list[dict[str, Any]]:
    return [c for c in calls if not tool or c.get("name") == tool]


class ToolArgumentEvaluator:
    """The arguments a tool was called with parse, and carry what they must.

    Deterministic shape checking only: that the payload is JSON, and that the
    keys someone said must be there are there. Whether the *values* make sense
    for the question asked is a judgement, and lives in ToolArgumentsJudge.
    """

    type = "tool_arguments"
    needs_trace = True

    def __init__(
        self,
        tool: str = "",
        required_keys: Sequence[str] = (),
        *,
        must_parse: bool = True,
        name: str = "tool_arguments",
    ):
        self.tool = tool
        self.required_keys = list(required_keys)
        self.must_parse = must_parse
        self.name = name

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        calls = _tool_calls(trace)
        if calls is None:
            return _ungradable(self.name, self.type, "no trace: arguments unknown")
        scoped = _scoped(calls, self.tool)
        if not scoped:
            return _ungradable(
                self.name,
                self.type,
                f"{self.tool or 'no tool'} was never called; that is a tool_call verdict",
            )

        checked = 0
        problems: list[str] = []
        for call in scoped:
            raw = call.get("arguments") or ""
            if not raw:
                # instrumentation, not the agent
                continue
            checked += 1
            try:
                parsed = json.loads(raw)
            except (ValueError, TypeError):
                if self.must_parse:
                    problems.append(f"{call.get('name')}: arguments are not JSON")
                continue
            if not isinstance(parsed, dict):
                if self.required_keys:
                    problems.append(f"{call.get('name')}: arguments are not an object")
                continue
            missing = [k for k in self.required_keys if k not in parsed]
            if missing:
                problems.append(f"{call.get('name')}: missing {', '.join(missing)}")

        if checked == 0:
            return _ungradable(
                self.name,
                self.type,
                "no tool call recorded its arguments; the framework does not "
                "appear to trace them",
            )
        passed = not problems
        return EvaluatorResult(
            evaluator_name=self.name,
            evaluator_type=self.type,
            score=1.0 if passed else 0.0,
            passed=passed,
            reason="; ".join(problems[:5]),
            assertions={"calls_checked": checked, "problems": problems},
        )


class UnnecessaryToolEvaluator:
    """No tool ran that the task did not ask for.

    ``allowed`` defaults to the task's required tools, which makes this the
    complement of ToolCallEvaluator: that one asks whether everything needed
    happened, this asks whether anything else did. A task with no required
    tools and no explicit allowlist has nothing to say here and is ungradable —
    the alternative would fail every agent that used a tool at all.
    """

    type = "no_unnecessary_tools"
    needs_trace = True

    def __init__(self, allowed: Sequence[str] = (), name: str = "no_unnecessary_tools"):
        self.allowed = list(allowed)
        self.name = name

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        calls = _tool_calls(trace)
        if calls is None:
            return _ungradable(self.name, self.type, "no trace: tool calls unknown")
        allowed = set(self.allowed or task._expects_list(self.name))
        if not allowed:
            return _ungradable(
                self.name,
                self.type,
                "the task names no tools, so there is nothing to call unnecessary",
            )
        extra = sorted(
            {
                c.get("name", "")
                for c in calls
                if c.get("name") and c.get("name") not in allowed
            }
        )
        return EvaluatorResult(
            evaluator_name=self.name,
            evaluator_type=self.type,
            score=0.0 if extra else 1.0,
            passed=not extra,
            reason=f"called {', '.join(extra)}, which the task did not ask for"
            if extra
            else "",
            assertions={"unexpected": extra, "allowed": sorted(allowed)},
        )


class ToolRetryEvaluator:
    """The agent did not call the same tool the same way more than it should.

    A retry is the *same tool with the same arguments*, not merely the same
    tool twice: looking up two different orders is two calls, looking up the
    same order twice is a retry. Where arguments are not traced the evaluator
    falls back to counting repeats by name and says so, because a loose signal
    labelled as such beats a confident wrong one.
    """

    type = "tool_retries"
    needs_trace = True

    def __init__(
        self, max_retries: int = 0, tool: str = "", name: str = "tool_retries"
    ):
        self.max_retries = max_retries
        self.tool = tool
        self.name = name

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        calls = _tool_calls(trace)
        if calls is None:
            return _ungradable(self.name, self.type, "no trace: retries unknown")
        scoped = _scoped(calls, self.tool)
        if not scoped:
            return _ungradable(self.name, self.type, "no tool calls to examine")

        by_arguments = all(c.get("arguments") for c in scoped)
        counts: dict[tuple[str, str], int] = {}
        for call in scoped:
            key = (
                call.get("name", ""),
                call.get("arguments", "") if by_arguments else "",
            )
            counts[key] = counts.get(key, 0) + 1

        # The worst group per tool, not the last one seen: keyed by the tool
        # alone, a later `lookup(id=2)` called twice replaced an earlier
        # `lookup(id=1)` called six times, and five retries passed a budget of
        # one.
        repeats: dict[str, int] = {}
        for (tool_name, _), count in counts.items():
            if count > 1:
                repeats[tool_name] = max(repeats.get(tool_name, 0), count - 1)
        worst = max(repeats.values(), default=0)
        passed = worst <= self.max_retries
        basis = (
            "identical arguments" if by_arguments else "name only, arguments not traced"
        )
        return EvaluatorResult(
            evaluator_name=self.name,
            evaluator_type=self.type,
            score=1.0 if passed else 0.0,
            passed=passed,
            reason=""
            if passed
            else (
                f"{', '.join(f'{n} repeated {c}x' for n, c in sorted(repeats.items()))} "
                f"(matched on {basis})"
            ),
            assertions={"retries": repeats, "matched_on": basis},
        )


class ToolLatencyEvaluator:
    """No tool call took longer than its budget.

    Judges the slowest single call rather than the total, because a budget is
    usually about one call blocking a turn. A call whose span never closed has
    no duration and is reported rather than treated as instant — an unclosed
    span is the shape a hung tool leaves behind.
    """

    type = "tool_latency"
    needs_trace = True

    def __init__(self, max_ms: float, tool: str = "", name: str = "tool_latency"):
        self.max_ms = float(max_ms)
        self.tool = tool
        self.name = name

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        calls = _tool_calls(trace)
        if calls is None:
            return _ungradable(self.name, self.type, "no trace: durations unknown")
        scoped = _scoped(calls, self.tool)
        if not scoped:
            return _ungradable(self.name, self.type, "no tool calls to time")

        timed = [c for c in scoped if c.get("duration_ms") is not None]
        unclosed = [c.get("name", "") for c in scoped if c.get("duration_ms") is None]
        if not timed:
            return _ungradable(
                self.name,
                self.type,
                "no tool span carried both a start and an end time",
            )

        slowest = max(timed, key=lambda c: c["duration_ms"])
        over = slowest["duration_ms"] > self.max_ms
        reasons = []
        if over:
            reasons.append(
                f"{slowest.get('name')} took {slowest['duration_ms']:.0f}ms, "
                f"budget {self.max_ms:.0f}ms"
            )
        if unclosed:
            reasons.append(f"unfinished span for {', '.join(sorted(set(unclosed)))}")
        return EvaluatorResult(
            evaluator_name=self.name,
            evaluator_type=self.type,
            score=0.0 if (over or unclosed) else 1.0,
            passed=not over and not unclosed,
            reason="; ".join(reasons),
            assertions={
                "slowest_ms": slowest["duration_ms"],
                "slowest_tool": slowest.get("name"),
                "budget_ms": self.max_ms,
                "unclosed": sorted(set(unclosed)),
            },
        )


# region Part checks


#: Why a part check has nothing to look at on a trial read from a trace.
NO_PARTS_CAPTURED = (
    "this trial was read from a trace, which carries no parts; part checks grade "
    "suite runs only"
)

PART_TYPES = ("any", "image", "audio", "file")


class _PartFilter:
    """Which of a reply's parts a part check looks at."""

    def __init__(
        self,
        part_type: str = "any",
        media_type: str = "",
        name_pattern: str = "",
    ):
        part_type = (part_type or "any").strip().lower()
        if part_type not in PART_TYPES:
            raise ValueError(
                f"part_type {part_type!r} is not one of {', '.join(PART_TYPES)}"
            )
        self.part_type = part_type
        self.media_type = (media_type or "").strip().lower()
        self.name_pattern = re.compile(name_pattern) if name_pattern else None

    def _matching(self, trial: Trial) -> list[Any]:
        return [
            part
            for part in trial.output_parts
            if not getattr(part, "malformed", False)
            and (self.part_type == "any" or part.type == self.part_type)
            and (
                not self.media_type
                or (part.media_type or "").lower().startswith(self.media_type)
            )
            and (self.name_pattern is None or self.name_pattern.search(part.name or ""))
        ]

    def _describe(self) -> str:
        pieces = [
            "parts" if self.part_type == "any" else f"{self.part_type} parts",
        ]
        if self.media_type:
            pieces.append(f"of type {self.media_type}*")
        if self.name_pattern is not None:
            pieces.append(f"named /{self.name_pattern.pattern}/")
        return " ".join(pieces)


def _part_summary(parts: Sequence[Any]) -> list[dict[str, Any]]:
    return [
        {
            "type": p.type,
            "media_type": p.media_type,
            "name": p.name,
            "size": p.size,
            **({"malformed": True} if getattr(p, "malformed", False) else {}),
        }
        for p in parts
    ]


def _malformed_note(trial: Trial) -> str:
    """Said when the reply carried parts whose data could not be decoded, which no check counts."""
    broken = [p.name for p in trial.output_parts if getattr(p, "malformed", False)]
    if not broken:
        return ""
    return f"; not counted, their data is not valid base64: {', '.join(broken)}"


class ResponsePartEvaluator:
    """The reply carried the pictures, recordings or files it should have.

    Counts the reply's non-text parts that match -- by type, media-type prefix
    and name -- and passes when the count is within bounds. "Returned a chart"
    is `part_type="image"`; "returned exactly one CSV" is
    `media_type="text/csv", min_count=1, max_count=1`; "returned no files" is
    `part_type="file", min_count=0, max_count=0`.
    """

    type = "response_part"
    needs_trace = False

    def __init__(
        self,
        name: str = "response_part",
        *,
        part_type: str = "any",
        media_type: str = "",
        name_pattern: str = "",
        min_count: int = 1,
        max_count: int | None = None,
    ):
        self.name = name
        self.filter = _PartFilter(part_type, media_type, name_pattern)
        if min_count < 0 or (max_count is not None and max_count < min_count):
            raise ValueError("min_count must be >= 0 and max_count >= min_count")
        self.min_count = min_count
        self.max_count = max_count

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        if not trial.parts_captured:
            return _ungradable(self.name, self.type, NO_PARTS_CAPTURED)
        matching = self.filter._matching(trial)
        count = len(matching)
        passed = count >= self.min_count and (
            self.max_count is None or count <= self.max_count
        )
        wanted = (
            f"at least {self.min_count}"
            if self.max_count is None
            else f"exactly {self.min_count}"
            if self.max_count == self.min_count
            else f"{self.min_count} to {self.max_count}"
        )
        return EvaluatorResult(
            self.name,
            self.type,
            1.0 if passed else 0.0,
            passed,
            f"{count} {self.filter._describe()}"
            + ("" if passed else f"; expected {wanted}")
            + _malformed_note(trial),
            {
                "count": count,
                "matched": _part_summary(matching),
                "returned": _part_summary(trial.output_parts),
            },
        )


class _FilePartCheck:
    """Shared by the checks that read the text of a file the agent returned."""

    type = "file_part"
    needs_trace = False

    def __init__(self, name: str, media_type: str = "", name_pattern: str = ""):
        self.name = name
        self.filter = _PartFilter("file", media_type, name_pattern)

    def _texts(self, trial: Trial) -> list[tuple[Any, str]]:
        texts = []
        for part in self.filter._matching(trial):
            text = part._text()
            if text is not None:
                texts.append((part, text))
        return texts

    def _no_file(self, trial: Trial) -> EvaluatorResult:
        # A failure, not ungradable: the agent was asked for a file and the
        # reply has none to read, which is the agent's doing.
        return EvaluatorResult(
            self.name,
            self.type,
            0.0,
            False,
            f"the reply carried no text file among its {self.filter._describe()}",
            {"returned": _part_summary(trial.output_parts)},
        )


class FilePartContainsEvaluator(_FilePartCheck):
    """A file the agent returned contains the expected text.

    The `contains` check for files: case-insensitive, against the decoded text
    of every returned file that matches the media type and name filters. The
    needle is the check's `expected`, or each task's own expectation.
    """

    type = "file_part_contains"

    def __init__(
        self,
        name: str = "file_part_contains",
        *,
        expected: str | None = None,
        media_type: str = "",
        name_pattern: str = "",
    ):
        super().__init__(name, media_type, name_pattern)
        self.expected = expected

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        if not trial.parts_captured:
            return _ungradable(self.name, self.type, NO_PARTS_CAPTURED)
        needle = (
            self.expected.strip()
            if self.expected is not None
            else task._expects_text(self.name)
        )
        if not needle:
            return _ungradable(
                self.name, self.type, "the task expects nothing of this check"
            )
        texts = self._texts(trial)
        if not texts:
            return self._no_file(trial)
        found = [part.name for part, text in texts if needle.lower() in text.lower()]
        passed = bool(found)
        return EvaluatorResult(
            self.name,
            self.type,
            1.0 if passed else 0.0,
            passed,
            f"found in {', '.join(found)}"
            if passed
            else f"{needle!r} in none of {', '.join(p.name for p, _ in texts)}",
            {"files": [p.name for p, _ in texts], "found_in": found},
        )


class FilePartRegexEvaluator(_FilePartCheck):
    """A file the agent returned matches a pattern, or with `should_match` false, none does.

    `^` and `$` match at each line of the file, since a file is read by its
    lines: `^region,revenue$` finds a CSV's header wherever the row is.
    With `should_match` false a reply that carried no file passes, as no file
    matched; with it true such a reply fails, as there was nothing to match.
    """

    type = "file_part_regex"

    def __init__(
        self,
        pattern: str,
        name: str = "file_part_regex",
        *,
        should_match: bool = True,
        media_type: str = "",
        name_pattern: str = "",
    ):
        super().__init__(name, media_type, name_pattern)
        self.pattern = re.compile(pattern, re.MULTILINE)
        self.should_match = should_match

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        if not trial.parts_captured:
            return _ungradable(self.name, self.type, NO_PARTS_CAPTURED)
        texts = self._texts(trial)
        if not texts:
            if self.should_match:
                return self._no_file(trial)
            return EvaluatorResult(
                self.name,
                self.type,
                1.0,
                True,
                f"the reply carried no text file among its {self.filter._describe()}, "
                "so none matched",
                {"files": [], "matched_in": []},
            )
        matched = [part.name for part, text in texts if self.pattern.search(text)]
        passed = bool(matched) is self.should_match
        return EvaluatorResult(
            self.name,
            self.type,
            1.0 if passed else 0.0,
            passed,
            (
                f"pattern matched in {', '.join(matched)}"
                if matched
                else f"pattern matched none of {', '.join(p.name for p, _ in texts)}"
            ),
            {"files": [p.name for p, _ in texts], "matched_in": matched},
        )


# endregion
