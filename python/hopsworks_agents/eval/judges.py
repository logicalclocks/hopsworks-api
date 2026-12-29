"""LLM judges: grading what a deterministic check cannot express.

A rubric judge earns its place where correctness is not a string comparison —
"did it answer the question without inventing a policy", "was the tone right for
a refund refusal". It is also the least trustworthy evaluator in the set, so
everything here is built around that:

- The judge model is recorded on every result. A score that moved because the
  judge changed is not a regression in the agent, and without the model on the
  row the two are indistinguishable.
- A judge that fails, times out, or returns something unparseable comes back
  **ungradable**, never zero. Zero is a claim about the agent; an unparseable
  response is a claim about the judge.
- The rubric and the answer go in; the task's own expected output goes in only
  when it exists. A judge asked to score against nothing will still return a
  number, and that number means nothing.

Provider is configured per project, with the key from project secrets, so this
never carries credentials of its own.
"""

from __future__ import annotations

import json
import logging
import math
import re
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from .evaluators import ONE_CONVERSATION, SKIPPED, Trace, _ungradable
from .judge_config import (
    FAILURE_CATEGORIES,
    JudgeConfig,
    _render_prompt,
    _tool_calls_text,
)
from .models import EvaluatorResult, Task, Trial


if TYPE_CHECKING:
    from collections.abc import Callable, Sequence


log = logging.getLogger(__name__)

DEFAULT_MODEL = "claude-sonnet-5-5"

PAIRWISE_PROMPT = """You are comparing two AI agent responses to the same question.

Judge which better satisfies the criteria. If they are equivalent, say "tie" — \
do not break a genuine tie arbitrarily, since a forced winner reads as a real \
difference downstream.

<question>
{question}
</question>

<response_a>
{answer_a}
</response_a>

<response_b>
{answer_b}
</response_b>
{rubric_block}
Reply with JSON only, no prose:
{{"winner": "<a|b|tie>", "reason": "<one sentence>"}}"""


def _json_from(text: str) -> dict[str, Any] | None:
    """The JSON a model returned, whatever it wrapped it in.

    Models fence JSON, prefix it with "Here is", or both. Salvaging is worth it
    because the alternative is discarding a valid judgement over formatting.
    """
    if not text:
        return None
    fenced = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, re.S)
    candidate = fenced.group(1) if fenced else text
    try:
        parsed = json.loads(candidate)
        return parsed if isinstance(parsed, dict) else None
    except (ValueError, TypeError):
        pass
    braces = re.search(r"\{.*\}", candidate, re.S)
    if not braces:
        return None
    try:
        parsed = json.loads(braces.group(0))
        return parsed if isinstance(parsed, dict) else None
    except (ValueError, TypeError):
        return None


def _pairwise_verdict(
    complete: Callable[[str], str],
    question: str,
    answer_a: str,
    answer_b: str,
    rubric: str = "",
) -> dict[str, Any]:
    """Which of two answers is better, or a tie.

    Used to compare deployments on the same task. Ties are reported rather than
    broken: a forced winner reads downstream as a real difference, and two
    equivalent answers are the common case when comparing close versions.
    """
    prompt = PAIRWISE_PROMPT.format(
        question=question,
        answer_a=answer_a,
        answer_b=answer_b,
        rubric_block=f"\n<criteria>\n{rubric}\n</criteria>\n" if rubric else "",
    )
    try:
        parsed = _json_from(complete(prompt))
    except Exception as err:  # noqa: BLE001
        return {"winner": "unknown", "reason": f"judge call failed: {err}"}
    if not parsed or parsed.get("winner") not in ("a", "b", "tie"):
        return {"winner": "unknown", "reason": "judge did not return a usable verdict"}
    return {"winner": parsed["winner"], "reason": str(parsed.get("reason", ""))[:1000]}


def _anthropic_completer(
    api_key: str, model: str = DEFAULT_MODEL, max_tokens: int = 1024
) -> Callable[[str], str]:
    """A ``complete`` backed by Anthropic.

    Imported lazily so the eval package does not require a provider SDK to be
    installed for the evaluators that need no model at all.
    """

    def complete(prompt: str) -> str:
        import anthropic

        client = anthropic.Anthropic(api_key=api_key)
        response = client.messages.create(
            model=model,
            max_tokens=max_tokens,
            messages=[{"role": "user", "content": prompt}],
        )
        return "".join(
            block.text
            for block in response.content
            if getattr(block, "type", "") == "text"
        )

    return complete


class PairwiseEvaluator:
    """Is this answer at least as good as a reference one?

    A rubric judge scores an answer against a description. This compares it
    against a concrete answer someone already accepted, which is the sharper
    question when a suite exists to catch regressions: "no worse than what we
    shipped" is easier to agree on than "scores 0.7".

    Ties pass. A tie means the judge could not tell them apart, and failing a
    trial on that would make the evaluator a coin toss on every equivalent answer.

    Position bias is real and worth knowing about: judges favour whichever
    response they see first. The reference is presented as A and the candidate
    as B consistently, so the bias is a constant across trials rather than
    noise, and a suite compares like with like.
    """

    type = "pairwise"
    needs_trace = False

    def __init__(
        self,
        complete: Callable[[str], str],
        *,
        reference: str = "",
        name: str = "pairwise",
        model: str = DEFAULT_MODEL,
    ):
        self._complete = complete
        self.reference = reference
        self.name = name
        self.model = model

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        reference = self.reference or task._expects_text(self.name)
        if not reference:
            return _ungradable(
                self.name,
                self.type,
                "no reference answer to compare against",
            )
        if not trial.final_output:
            return _ungradable(self.name, self.type, "the agent produced no answer")

        outcome = _pairwise_verdict(
            self._complete,
            question=task.asked,
            answer_a=reference,
            answer_b=trial.final_output,
            rubric=task._expects_text(self.name),
        )
        winner = outcome.get("winner")
        if winner not in ("a", "b", "tie"):
            return _ungradable(
                self.name, self.type, outcome.get("reason", "no verdict")
            )

        # b is the candidate; a tie passes, since the judge is saying it cannot
        # separate them rather than that the candidate is worse.
        passed = winner in ("b", "tie")
        return EvaluatorResult(
            evaluator_name=self.name,
            evaluator_type=self.type,
            score=1.0 if winner == "b" else 0.5 if winner == "tie" else 0.0,
            passed=passed,
            reason=outcome.get("reason", ""),
            assertions={"winner": winner, "judge_model": self.model},
        )


TOOL_ARGUMENTS_PROMPT = """You are checking whether an AI agent called a tool \
with sensible arguments.

The arguments are syntactically valid; that has already been checked. Judge only \
whether they are the right arguments for what was asked — right entity, right \
filters, nothing invented that the question did not contain.

<question>
{question}
</question>

<tool_calls>
{calls}
</tool_calls>
{rubric_block}
Reply with JSON only, no prose:
{{"passed": <true|false>, "score": <0.0-1.0>, "reason": "<one sentence>"}}"""

TOOL_RESULT_PROMPT = """You are checking whether an AI agent used what its tools \
returned.

The question is whether the final answer reflects the tool results: values taken \
from them rather than invented, and a result that contradicts the answer treated \
as a problem. An answer that ignores a tool result and happens to be right is \
still a failure of this check.

<question>
{question}
</question>

<tool_results>
{results}
</tool_results>

<final_answer>
{answer}
</final_answer>

Reply with JSON only, no prose:
{{"passed": <true|false>, "score": <0.0-1.0>, "reason": "<one sentence>"}}"""


def _truncate(value: str, limit: int = 2000) -> str:
    return value if len(value) <= limit else value[:limit] + "…[truncated]"


def _tool_calls(trace) -> list:
    if not trace:
        return []
    calls = trace.get("tool_calls")
    return calls if isinstance(calls, list) else []


def _judge_unusable(name: str, kind: str, reason: str) -> EvaluatorResult:
    """The judge could not answer, so the trial is the harness's failure.

    An ungradable result alone is dropped by `verdict`, which grades on the
    results that are left -- so under the default `all` policy an expired key,
    an exhausted quota, a wrong model name or a provider outage left the
    deterministic checks to decide, and a wrong answer came back PASSED in a
    run reported SUCCEEDED with pass_rate 1.0. Marked the way a judge that
    could not be built is marked, the runner makes the trial EVALUATOR_ERROR:
    out of every pass denominator, and with the reason on the row.
    """
    result = _ungradable(name, kind, reason)
    result.assertions = {SKIPPED: True, "reason": reason}
    return result


def _reply_unusable(name: str, kind: str, reason: str) -> EvaluatorResult:
    """The judge answered but could not grade this conversation.

    The trial is the harness's failure, as with `_judge_unusable`.
    The judge may grade the next conversation, so a sample run does not fail for this one.
    """
    result = _judge_unusable(name, kind, reason)
    result.assertions[ONE_CONVERSATION] = True
    return result


def _as_bool(value: Any) -> bool | None:
    """A judge's verdict, or None when it is not one.

    Models quote booleans more often than not, and `bool("false")` is True: a
    reply of `{"passed": "false", "score": 0.1}` was read as a pass with a
    score of 0.1. Anything that is neither a bool nor one of the two words is
    not a verdict, and saying so is better than guessing which way it leans.
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        word = value.strip().lower()
        if word in ("true", "false"):
            return word == "true"
    return None


def _judged(name: str, kind: str, model: str, raw: str) -> EvaluatorResult:
    """A judge reply turned into a result, or ungradable if it is not usable."""
    parsed = _json_from(raw)
    if parsed is None or "passed" not in parsed:
        return _reply_unusable(
            name,
            kind,
            "judge did not return usable JSON; scoring zero here would blame the "
            "agent for the judge",
        )
    passed = _as_bool(parsed["passed"])
    if passed is None:
        return _reply_unusable(
            name,
            kind,
            f"judge answered {parsed['passed']!r} for passed, which is not a "
            "verdict either way",
        )
    try:
        score = max(0.0, min(1.0, float(parsed.get("score", 1.0 if passed else 0.0))))
    except (TypeError, ValueError):
        score = 1.0 if passed else 0.0
    return EvaluatorResult(
        evaluator_name=name,
        evaluator_type=kind,
        score=score,
        passed=passed,
        reason=str(parsed.get("reason", ""))[:1000],
        assertions={"judge_model": model},
    )


class ToolArgumentsJudge:
    """Were the arguments *right*, not merely well-formed?

    ToolArgumentEvaluator answers whether the payload parses and carries the keys
    it must. This answers whether `{"order_id": "4471"}` was the right order to
    look up given what the user asked — which no schema can express.
    """

    type = "tool_arguments_judge"
    needs_trace = True

    def __init__(
        self,
        complete: Callable[[str], str],
        *,
        tool: str = "",
        name: str = "tool_arguments_judge",
        model: str = DEFAULT_MODEL,
    ):
        self._complete = complete
        self.tool = tool
        self.name = name
        self.model = model

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        calls = [
            c
            for c in _tool_calls(trace)
            if (not self.tool or c.get("name") == self.tool) and c.get("arguments")
        ]
        if not calls:
            return _ungradable(
                self.name,
                self.type,
                "no tool call recorded its arguments; nothing to judge",
            )
        rendered = "\n".join(
            f"- {c.get('name')}({_truncate(c.get('arguments', ''), 600)})"
            for c in calls
        )
        prompt = TOOL_ARGUMENTS_PROMPT.format(
            question=task.asked,
            calls=rendered,
            rubric_block=(
                f"\n<criteria>\n{rubric}\n</criteria>\n"
                if (rubric := task._expects_text(self.name))
                else ""
            ),
        )
        try:
            raw = self._complete(prompt)
        except Exception as err:  # noqa: BLE001 — a broken judge is not a broken agent
            log.warning("tool argument judge failed: %s", err)
            return _judge_unusable(self.name, self.type, f"judge call failed: {err}")
        return _judged(self.name, self.type, self.model, raw)


class ToolResultUsedJudge:
    """Did the answer actually use what the tools returned?

    The failure this catches is an agent that calls the right tool, ignores what
    comes back, and answers from the model's own prior — which every other
    evaluator here scores as a pass when the prior happens to be right, and which
    is exactly the behaviour that breaks when the underlying data changes.
    """

    type = "tool_result_used"
    needs_trace = True

    def __init__(
        self,
        complete: Callable[[str], str],
        *,
        name: str = "tool_result_used",
        model: str = DEFAULT_MODEL,
    ):
        self._complete = complete
        self.name = name
        self.model = model

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        results = [c for c in _tool_calls(trace) if c.get("result")]
        if not results:
            return _ungradable(
                self.name,
                self.type,
                "no tool call recorded a result; nothing to have used",
            )
        if not trial.final_output:
            return _ungradable(self.name, self.type, "the agent produced no answer")

        rendered = "\n".join(
            f"- {c.get('name')} → {_truncate(c.get('result', ''), 800)}"
            for c in results
        )
        prompt = TOOL_RESULT_PROMPT.format(
            question=task.asked, results=rendered, answer=trial.final_output
        )
        try:
            raw = self._complete(prompt)
        except Exception as err:  # noqa: BLE001
            log.warning("tool result judge failed: %s", err)
            return _judge_unusable(self.name, self.type, f"judge call failed: {err}")
        return _judged(self.name, self.type, self.model, raw)


#: The image media types every provider the judge speaks to accepts.
JUDGE_IMAGE_TYPES = ("image/png", "image/jpeg", "image/gif", "image/webp")
#: How many images one judgement is shown, attachments first.
MAX_JUDGE_IMAGES = 8

#: How many times a judge is asked before a reply with no scores gives the trial up.
JUDGE_ATTEMPTS = 3


def _images_for(task: Task, trial: Trial) -> tuple[list[Any], str, int]:
    """The images a judge is shown, the prompt's list of them, and how many are the reply's.

    The task's attached pictures first, then the ones the reply returned, in
    the order they were sent. A type no provider reads (an SVG, a TIFF) is named
    in the list as not shown, so the judge does not grade a chart it was told
    about and never saw as missing.

    The reply's pictures are what is being graded, so room is kept for them:
    a task that attaches eight pictures does not crowd out the one returned.
    Up to half the places go to the attachments when both want more than there
    are, and whatever one side leaves the other may use.
    """

    def viewable(part: Any) -> str:
        media = (part.media_type or "").split(";", 1)[0].strip().lower()
        return media if media in JUDGE_IMAGE_TYPES and part.data else ""

    attached = [p for p in task.attached if p.type == "image"]
    returned = [p for p in trial.output_parts if p.type == "image"]
    wanted_in = sum(1 for p in attached if viewable(p))
    wanted_out = sum(1 for p in returned if viewable(p))
    places_out = min(
        wanted_out, MAX_JUDGE_IMAGES - min(wanted_in, MAX_JUDGE_IMAGES // 2)
    )
    places = {
        "attached to the question": MAX_JUDGE_IMAGES - places_out,
        "returned by the agent": places_out,
    }
    shown: list[Any] = []
    lines: list[str] = []
    shown_returned = 0
    for origin, parts in (
        ("attached to the question", attached),
        ("returned by the agent", returned),
    ):
        for part in parts:
            media = viewable(part)
            if not media:
                bare = (part.media_type or "").split(";", 1)[0].strip().lower()
                lines.append(
                    f"- (not shown: {bare or 'no type'}) {part.name}, {origin}"
                )
                continue
            if places[origin] <= 0:
                lines.append(
                    f"- (not shown: over {MAX_JUDGE_IMAGES}) {part.name}, {origin}"
                )
                continue
            places[origin] -= 1
            # With the bare type: a parameter on it ("image/png; charset=...") is
            # refused by the providers, which take exactly the four names.
            shown.append(replace(part, media_type=media))
            shown_returned += origin == "returned by the agent"
            lines.append(f"- Image {len(shown)}: {part.name}, {origin}")
    return shown, "\n".join(lines), shown_returned


class LlmJudgeEvaluator:
    """Score a trial with a model, against one criterion or several.

    There is no separate single-criterion judge. A configuration that names no
    criteria gets one called `overall`, and from there the prompt, the
    weighting, the floors and the breakdown are identical — one code path
    rather than two that drift apart.

    One model call however many criteria: seven of them over fifty tasks and
    three trials is a thousand calls rather than a hundred and fifty, and
    weights and floors are not expressible by the suite's pass policy anyway.

    The verdict is always score-then-threshold. An earlier version let the model
    return its own pass/fail, which sounds accommodating and makes results
    incomparable: one trial passes at 0.6 and another fails at 0.7 because the
    judge felt differently that time. A rubric steers the score instead.
    """

    type = "llm_judge"

    def __init__(
        self,
        complete: Callable[[str], str],
        config: JudgeConfig | None = None,
        *,
        name: str = "llm_judge",
    ):
        self._complete = complete
        self.config = config or JudgeConfig()
        self.name = name
        self.model = self.config.model or DEFAULT_MODEL
        # Only when the configuration asks to see the trajectory: a judge that
        # is not shown tool calls must not be marked ungradable for want of a
        # trace it would never have read.
        self.needs_trace = bool(
            {"tool_calls", "tool_results"} & set(self.config.inputs)
        )

    def _graded(
        self, scores: Any, criteria: Sequence[Any]
    ) -> tuple[dict[str, float], list[str]]:
        """The criteria a reply scored with a number, and the ones it did not."""
        graded: dict[str, float] = {}
        missing: list[str] = []
        for criterion in criteria:
            value = scores.get(criterion.name) if isinstance(scores, dict) else None
            try:
                if isinstance(value, bool):
                    raise TypeError("a bool is not a score")
                # Pinned to the configured scale before anything reads it. A
                # model told to answer 1-5 occasionally answers 0 or 7, and
                # the raw value went straight into the weighted total and the
                # floor check: on a 1-5 scale with a pass score of 4, scores
                # of 1 and 7 averaged 4.0 and passed, where the clamped 1 and
                # 5 average 3.0 and fail. The stored score was clamped
                # afterwards, so it disagreed with the verdict beside it.
                score = float(value)
                # NaN compares false to everything and infinity clamps to the
                # top of the scale: `"Infinity"` was a full-marks answer.
                if not math.isfinite(score):
                    raise ValueError("not a finite score")
                graded[criterion.name] = min(
                    self.config.score_max, max(self.config.score_min, score)
                )
            except (TypeError, ValueError, OverflowError):
                # OverflowError: an integer too large for a float.
                missing.append(criterion.name)
        return graded, missing

    def _grade(self, task: Task, trial: Trial, trace: Trace | None) -> EvaluatorResult:
        criteria = self.config._effective_criteria()
        if not self.config.multi and not task._expects_text(self.name):
            # Nothing to grade against: a judge asked to score against nothing
            # returns a number anyway, and that number is noise dressed as a
            # measurement.
            return _ungradable(
                self.name,
                self.type,
                "no criteria, no rubric and no expected output: there is "
                "nothing to grade against",
            )
        reads_images = "images" in self.config.inputs
        # Whether the reply said anything: a newline beside a picture is not
        # an answer in words, and treated as one it let a judge grade a reply
        # whose only content it was never shown.
        said = bool((trial.final_output or "").strip())
        if not said and not (
            reads_images and any(p.type == "image" for p in trial.output_parts)
        ):
            # A reply of only a picture is an answer to a judge that is shown
            # pictures. Left ungradable it would be passed over, and a wrong
            # chart with no text beside it would pass on its presence alone.
            return _ungradable(self.name, self.type, "the agent produced no answer")
        if self.needs_trace and trace is None:
            return _ungradable(
                self.name,
                self.type,
                "no trace: this judge is configured to read the tool calls",
            )
        calls, results = _tool_calls_text(trace)
        images, listing, shown_returned = (
            _images_for(task, trial) if reads_images else ([], "", 0)
        )
        if not said and not shown_returned:
            # The reply is only pictures and the judge can be shown none of
            # them (an SVG, a type no provider reads). A score from a judge
            # that never saw the answer is not a grade of it, so this is the
            # harness unable to judge, not a verdict either way.
            return _reply_unusable(
                self.name,
                self.type,
                "the reply is only pictures and none is of a type a judge can be "
                f"shown ({', '.join(JUDGE_IMAGE_TYPES)})",
            )
        # One value, one slot. A task has a single expectation per check, and
        # passing it as both `expected` and `rubric` rendered it twice under
        # the default inputs -- once as <expected> and once as
        # <criteria_notes>. A judge shown guidance labelled as the expected
        # answer anchors on it, which is the thing the inputs toggle exists to
        # prevent. The rubric slot wins, because that is what this check asks
        # the task for: the catalogue calls it "what a good answer does, in
        # your own words", and the default inputs tick both boxes. Untick
        # `rubric` and the value is being called an expected answer on
        # purpose, so it goes to <expected> instead.
        expectation = task._expects_text(self.name)
        shows_rubric = "rubric" in self.config.inputs
        prompt = _render_prompt(
            self.config,
            question=task.asked,
            answer=trial.final_output,
            expected="" if shows_rubric else expectation,
            rubric=expectation if shows_rubric else "",
            tool_calls=calls,
            tool_results=results,
            transcript=trial.transcript,
            subject=getattr(task, "subject", "") or "",
            images=listing,
        )

        parsed: Any = None
        scores: Any = None
        graded: dict[str, float] = {}
        missing: list[str] = [c.name for c in criteria]
        for attempt in range(1, JUDGE_ATTEMPTS + 1):
            try:
                # Images only when there are some, so a completer written before
                # judges could see them -- one taking just the prompt -- still works.
                raw = (
                    self._complete(prompt, images=images)
                    if images
                    else self._complete(prompt)
                )
            except Exception as err:  # noqa: BLE001 — a broken judge is not a broken agent
                log.warning("judge call failed: %s", err)
                return _judge_unusable(
                    self.name, self.type, f"judge call failed: {err}"
                )

            parsed = _json_from(raw)
            scores = (parsed or {}).get("scores")
            graded, missing = self._graded(scores, criteria)
            if not missing:
                break
            # A model asked for JSON now and then answers in prose, stops before
            # the object closes, or returns a scorecard with a criterion left
            # out. Asked again it almost always answers properly, so the trial
            # is not given up on the first such reply. Only a reply that scores
            # every criterion ends the asking: an empty scorecard is a dict too,
            # and stopping on it left the trial to the other checks to pass.
            log.warning(
                "judge %s did not score %s (attempt %d of %d)",
                self.name,
                ", ".join(missing),
                attempt,
                JUDGE_ATTEMPTS,
            )
        if missing:
            # The judge's failure, not the agent's: marked so the runner makes
            # the trial EVALUATOR_ERROR rather than grading on what is left.
            # Partial results are no better than none: a weighted total over the
            # criteria that happened to come back is a different measurement
            # each time, and comparing it across runs is meaningless.
            what = (
                "judge did not return per-criterion scores"
                if not isinstance(scores, dict)
                else "judge scored none of the criteria"
                if not graded
                else f"judge did not score {', '.join(missing)}"
            )
            return _reply_unusable(
                self.name,
                self.type,
                f"{what} in {JUDGE_ATTEMPTS} attempts; scoring zero here would "
                "blame the agent for the judge",
            )

        weights = {c.name: c.weight for c in criteria}
        total_weight = sum(weights.values())
        weighted = sum(graded[n] * weights[n] for n in graded) / total_weight

        # A floor breached fails the trial whatever the weighted total says.
        # Seven good scores hiding one catastrophic safety result is exactly
        # what anyone configuring a critical dimension is guarding against.
        breached = [
            c.name
            for c in criteria
            if c.critical_min is not None and graded[c.name] < c.critical_min
        ]
        passed = not breached and weighted >= self.config.pass_score

        reasons = (parsed or {}).get("reasoning") or {}
        category = str((parsed or {}).get("failure_category") or "")
        if category and category not in FAILURE_CATEGORIES:
            category = "other"

        scored = (
            f"scored {weighted:.2f} of {self.config.score_max:g}, "
            f"needs {self.config.pass_score:g}"
        )
        reason = "below the floor on " + ", ".join(breached) if breached else scored
        detail = (
            "; ".join(f"{name}: {text}" for name, text in reasons.items() if text)
            if isinstance(reasons, dict)
            else ""
        )

        return EvaluatorResult(
            evaluator_name=self.name,
            evaluator_type=self.type,
            score=self.config._normalise(weighted),
            passed=passed,
            # A pass says why it passed, as a failure says why it failed. A pass used
            # to carry nothing at all, and a judge that waved through a reply
            # contradicting the correction it was grading against was then
            # indistinguishable from one that read it properly: the only way to
            # doubt a green result was to open the trial and read the conversation.
            # The judge's own per-criterion reasoning is what makes it checkable.
            reason=(reason + (f" ({detail})" if detail else ""))[:1000],
            assertions={
                # Raw, in the scale the judge was asked for, so a person reading
                # this sees the numbers the prompt talked about.
                "criteria": graded,
                "criteria_normalised": {
                    n: self.config._normalise(v) for n, v in graded.items()
                },
                "weighted_score": weighted,
                "pass_score": self.config.pass_score,
                "critical_breached": breached,
                "failure_category": category,
                "reasoning": reasons if isinstance(reasons, dict) else {},
                "judge_model": self.model,
            },
        )
