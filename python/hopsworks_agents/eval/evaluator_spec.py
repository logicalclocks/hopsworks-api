r"""Building evaluators from what a task declares.

Before this, evaluators were *inferred*: a rubric got a judge, an expected output
got a substring check, tools got the tool evaluators. That covers the common cases
and reaches none of the others — a task had no way to ask for a regex, a JSON
shape, or a state check, so four implemented evaluators could never run.

A spec is a JSON array stored on the suite:

    [{"type": "regex", "pattern": "^ORD-\\\\d{4}$"},
     {"type": "json_schema", "required_keys": ["order_id", "status"]}]

The spec lives on the suite rather than on each task, so every task in a suite
is measured the same way. There is no inference: checks derived from whatever a
task happened to declare would make two tasks in one suite incomparable, which
is the thing a suite exists to prevent.

**The spec never carries code.** A ``python`` row names a file in the project,
a repository, or a module in the job's environment, and every check the source
declares with ``@check`` runs, each reported under its own name; the code is
resolved by the job, which runs as the project, from a place a project member
already had to be able to write. Checks live on suites
and in the library and never on tasks, so a task promoted from production or
imported from a file cannot bring one in. ``FunctionEvaluator`` stays the
in-process wrapper for code that builds a run directly.
"""

from __future__ import annotations

import json
import logging
import re
from typing import TYPE_CHECKING, Any

from .evaluators import (
    ContainsEvaluator,
    Evaluator,
    ExactMatchEvaluator,
    FilePartContainsEvaluator,
    FilePartRegexEvaluator,
    HumanReviewEvaluator,
    JsonSchemaEvaluator,
    NoToolErrorEvaluator,
    RegexEvaluator,
    ResponsePartEvaluator,
    SkippedEvaluator,
    SqlStateEvaluator,
    ToolArgumentEvaluator,
    ToolCallEvaluator,
    ToolLatencyEvaluator,
    ToolOrderEvaluator,
    ToolRetryEvaluator,
    UnnecessaryToolEvaluator,
)
from .judge_config import (
    HOPSWORKS,
    JudgeConfigError,
    _api_key_for,
    _api_key_source,
    _completer_for,
    _gateway_unusable,
    _judge_provider_of,
    _parse_judge_config,
)


if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from .models import Suite


log = logging.getLogger(__name__)

# The types a task may name. Kept explicit rather than derived from a module
# scan so adding a evaluator is a decision rather than an accident.
SPEC_TYPES = (
    "exact_match",
    "contains",
    "regex",
    "json_schema",
    "tool_call",
    "tool_order",
    "no_tool_error",
    "tool_arguments",
    "no_unnecessary_tools",
    "tool_retries",
    "tool_latency",
    "tool_arguments_judge",
    "tool_result_used",
    "llm_judge",
    "pairwise",
    "sql_state",
    "human_review",
    "python",
    "response_part",
    "file_part_contains",
    "file_part_regex",
)


class SpecError(ValueError):
    """A spec that cannot be turned into a evaluator, with the reason."""


def _one(
    entry: dict[str, Any],
    *,
    judge_completer: Callable[[str], str] | None,
    query: Callable[[str], Any] | None,
    sources: Any = None,
    judge_model: str = "",
) -> Evaluator | None:
    kind = str(entry.get("type") or "").strip()
    name = str(entry.get("name") or kind or "evaluator")

    if kind == "python":
        # Imported here: the checks module pulls in the loader plumbing, and a
        # suite without a custom check should not need it.
        from .checks import PythonSourceEvaluator, _parse_source, _validate_entry

        try:
            _validate_entry(entry)
            source = _parse_source(entry)
        except ValueError as err:
            raise SpecError(str(err)) from err
        return PythonSourceEvaluator(
            name,
            source,
            only=entry.get("only"),
            exclude=entry.get("exclude"),
            params=entry.get("params"),
            sources=sources,
        )

    if kind == "exact_match":
        return ExactMatchEvaluator(
            name=name, case_sensitive=bool(entry.get("case_sensitive", False))
        )
    if kind == "contains":
        return ContainsEvaluator(name=name, expected=entry.get("expected"))
    if kind == "regex":
        pattern = entry.get("pattern")
        if not pattern:
            raise SpecError("a regex evaluator needs a pattern")
        return RegexEvaluator(
            pattern=str(pattern),
            name=name,
            should_match=_flag(entry.get("should_match"), True, "should_match"),
        )
    if kind == "json_schema":
        keys = entry.get("required_keys") or entry.get("requiredKeys") or []
        if not isinstance(keys, (list, tuple)) or not keys:
            raise SpecError("a json_schema evaluator needs required_keys")
        return JsonSchemaEvaluator(required_keys=[str(k) for k in keys], name=name)
    if kind == "tool_call":
        return ToolCallEvaluator(name=name)
    if kind == "tool_order":
        return ToolOrderEvaluator(name=name)
    if kind == "no_tool_error":
        return NoToolErrorEvaluator(name=name)
    if kind == "tool_arguments":
        keys = entry.get("required_keys") or entry.get("requiredKeys") or []
        return ToolArgumentEvaluator(
            tool=str(entry.get("tool") or ""),
            required_keys=[str(k) for k in keys],
            must_parse=bool(entry.get("must_parse", True)),
            name=name,
        )
    if kind == "no_unnecessary_tools":
        allowed = entry.get("allowed") or []
        return UnnecessaryToolEvaluator(allowed=[str(a) for a in allowed], name=name)
    if kind == "tool_retries":
        return ToolRetryEvaluator(
            max_retries=int(entry.get("max_retries", 0)),
            tool=str(entry.get("tool") or ""),
            name=name,
        )
    if kind == "tool_latency":
        budget = entry.get("max_ms")
        if budget is None:
            raise SpecError("a tool_latency evaluator needs max_ms")
        return ToolLatencyEvaluator(
            max_ms=float(budget), tool=str(entry.get("tool") or ""), name=name
        )
    if kind in ("response_part", "file_part_contains", "file_part_regex"):
        filters = {
            "media_type": str(entry.get("media_type") or ""),
            "name_pattern": str(entry.get("name_pattern") or ""),
        }
        try:
            if kind == "response_part":
                return ResponsePartEvaluator(
                    name=name,
                    part_type=str(entry.get("part_type") or "any"),
                    min_count=_count(entry.get("min_count"), 1, "min_count"),
                    max_count=(
                        None
                        if entry.get("max_count") is None
                        else _count(entry.get("max_count"), 0, "max_count")
                    ),
                    **filters,
                )
            if kind == "file_part_contains":
                expected = entry.get("expected")
                return FilePartContainsEvaluator(
                    name=name,
                    expected=None if expected in (None, "") else str(expected),
                    **filters,
                )
            pattern = entry.get("pattern")
            if not pattern:
                raise SpecError("a file_part_regex evaluator needs a pattern")
            return FilePartRegexEvaluator(
                str(pattern),
                name=name,
                should_match=_flag(entry.get("should_match"), True, "should_match"),
                **filters,
            )
        except re.error as err:
            # Saved through a validator that reads another dialect, so a
            # pattern can reach a run that cannot compile it. The check then
            # reports that it could not run, on every trial, rather than the
            # run ending before the first one.
            return SkippedEvaluator(
                name, kind, f"not a valid regular expression: {err}"
            )
        except ValueError as err:
            raise SpecError(str(err)) from err
    if kind == "human_review":
        return HumanReviewEvaluator(prompt=str(entry.get("prompt") or ""), name=name)
    if kind == "sql_state":
        sql = entry.get("sql") or entry.get("query")
        if not sql:
            raise SpecError("a sql_state evaluator needs a sql query")
        return SqlStateEvaluator(
            sql=str(sql), expect=entry.get("expect"), query=query, name=name
        )

    if kind in ("llm_judge", "pairwise", "tool_arguments_judge", "tool_result_used"):
        # Imported here because judges pulls in the provider plumbing, and a
        # suite with no judge configured should not need it loaded.
        from .judges import (
            DEFAULT_MODEL,
            LlmJudgeEvaluator,
            PairwiseEvaluator,
            ToolArgumentsJudge,
            ToolResultUsedJudge,
        )

        # Every judged evaluator may bring its own provider, model and key, not
        # only the rubric one — there is no reason a pairwise comparison should
        # be stuck with the project default when a rubric judge is not.
        try:
            config = _parse_judge_config(entry)
        except JudgeConfigError as err:
            raise SpecError(str(err)) from err

        completer = judge_completer
        # A check of its own when it names a model or a provider; whitespace names
        # neither, as the backend reads it too, and grades with the job's judge.
        if config.model or _judge_provider_of(entry):
            api_key = _api_key_for(config)
            if api_key:
                completer = _completer_for(config, api_key)
            else:
                log.warning(
                    "no key for judge %r (%s provider); looked in %s. The check "
                    "is reported as skipped and its trials are not graded",
                    name,
                    config.provider,
                    _api_key_source(config),
                )
                if config.provider == HOPSWORKS and _gateway_unusable(config):
                    # Said as it is: a model the gateway does not route is not a key problem.
                    return SkippedEvaluator(
                        name,
                        kind,
                        "the project's LLM gateway cannot grade this check: "
                        + _gateway_unusable(config),
                    )
                return SkippedEvaluator(
                    name,
                    kind,
                    f"no API key for the {config.provider} judge; looked in "
                    f"{_api_key_source(config)}",
                )

        if completer is None:
            # Kept in the list rather than dropped. A judge that silently left
            # the run took the only check that graded correctness with it, and
            # the remaining checks reported a pass -- which reads as "the agent
            # answered correctly" and means "nobody asked".
            log.info("no judge configured; %s evaluator %r is skipped", kind, name)
            return SkippedEvaluator(
                name, kind, "no judge model is configured for this deployment"
            )

        if completer is judge_completer and not config.model and judge_model:
            # Graded by the deployment's judge, so that is the model to record.
            # Left to the default, a result graded by the project's own model
            # said it was graded by one that never saw it.
            config.model = judge_model
        model = config.model or DEFAULT_MODEL
        if kind == "llm_judge":
            return LlmJudgeEvaluator(completer, config, name=name)
        if kind == "tool_arguments_judge":
            return ToolArgumentsJudge(
                completer, tool=str(entry.get("tool") or ""), name=name, model=model
            )
        if kind == "tool_result_used":
            return ToolResultUsedJudge(completer, name=name, model=model)
        return PairwiseEvaluator(
            completer,
            reference=str(entry.get("reference") or ""),
            name=name,
            model=model,
        )

    raise SpecError(
        f"unknown evaluator type {kind!r}; expected one of {', '.join(SPEC_TYPES)}"
    )


def _flag(raw: Any, default: bool, key: str) -> bool:
    """A yes or no from a spec, or the default when absent.

    Refused when it is anything else: ``bool("false")`` is true, so a spec
    written as JSON with the flag in quotes would run the check inverted.
    """
    if raw is None:
        return default
    if not isinstance(raw, bool):
        raise SpecError(f"{key} must be true or false, not {raw!r}")
    return raw


def _count(raw: Any, default: int, key: str) -> int:
    """A whole, non-negative count from a spec, or the default when absent."""
    if raw is None or raw == "":
        return default
    if isinstance(raw, bool):
        raise SpecError(f"{key} must be a whole number")
    try:
        value = int(raw)
    except (TypeError, ValueError) as err:
        raise SpecError(f"{key} must be a whole number") from err
    if value != raw and not (isinstance(raw, str) and raw.strip().isdigit()):
        raise SpecError(f"{key} must be a whole number")
    if value < 0:
        raise SpecError(f"{key} must not be negative")
    return value


def _evaluators_from_spec(
    spec: str | Sequence[dict[str, Any]] | None,
    *,
    judge_completer: Callable[[str], str] | None = None,
    query: Callable[[str], Any] | None = None,
    sources: Any = None,
    judge_model: str = "",
) -> list[Evaluator]:
    """Every evaluator a spec asks for.

    Raises :class:`SpecError` on anything malformed. The caller decides what a
    bad spec means — the backend refuses it at authoring time, so by the time a
    run reads one it should already be valid.

    ``sources`` is the job's :class:`hopsworks_agents.eval.checks._CheckSources`,
    which resolves where a ``python`` check's code is. Without one, only checks
    from an importable module can load, and nothing here touches a file or a
    repository -- which is what lets authoring validate a spec with no I/O.

    ``judge_model`` is the model behind ``judge_completer``, recorded on the
    results of a check that names none of its own.
    """
    if not spec:
        return []
    entries: Any = spec
    if isinstance(spec, str):
        try:
            entries = json.loads(spec)
        except (ValueError, TypeError) as err:
            raise SpecError(f"not valid JSON: {err}") from err
    if not isinstance(entries, (list, tuple)):
        raise SpecError("a evaluator spec is an array of objects")

    evaluators: list[Evaluator] = []
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise SpecError(f"entry {index + 1} is not an object")
        try:
            evaluator = _one(
                entry,
                judge_completer=judge_completer,
                query=query,
                sources=sources,
                judge_model=judge_model,
            )
        except SpecError as err:
            raise SpecError(f"entry {index + 1}: {err}") from err
        if evaluator is not None:
            evaluators.append(evaluator)
    if sources is not None:
        # Every built-in's name is spoken for before any python source names
        # its checks, so a declared check never writes over a built-in's row.
        sources._reserve([e.name for e in evaluators if e.type != "python"])
    return evaluators


def _validate_spec(spec: str | None) -> None:
    """Raise :class:`SpecError` unless every entry could be built.

    Uses stand-in judge and query callables so a spec naming those evaluators
    validates without a provider key or a database session — authoring a task
    must not depend on runtime configuration that only the job has.
    """
    _evaluators_from_spec(
        spec, judge_completer=lambda _prompt: "", query=lambda _sql: None
    )


def _flatten_rows(spec: str | Sequence[dict[str, Any]] | None):
    """Rows as the spec builder wants them: config merged in beside type and name.

    The API stores one row per check with everything but its type and name in a
    `config` object, so a suite is not rationed one column for all of them. The
    builder reads a flat entry, which is also what a person writes by hand, so
    the two shapes meet here rather than in every caller.
    """
    if not isinstance(spec, (list, tuple)):
        return spec
    entries = []
    for row in spec:
        if not isinstance(row, dict) or "config" not in row:
            entries.append(row)
            continue
        merged = dict(row)
        config = merged.pop("config") or {}
        merged.pop("position", None)
        if isinstance(config, str):
            try:
                config = json.loads(config) if config.strip() else {}
            except ValueError:
                config = {}
        if isinstance(config, dict):
            merged = {**config, **merged}
        if merged.get("name") is None:
            merged.pop("name", None)
        entries.append(merged)
    return entries


def _evaluators_for_suite(
    suite: Suite,
    *,
    judge_completer: Callable[[str], str] | None = None,
    query: Callable[[str], Any] | None = None,
    sources: Any = None,
    judge_model: str = "",
) -> list[Evaluator]:
    """The checks every task in this suite is graded by.

    There is no per-task variation and no inference. Both were removed together,
    because they are the same idea: if the checks are derived from what each
    task happens to declare, two tasks in one suite are measured differently and
    the suite's pass rate stops meaning anything. A suite names its checks, and
    every task is held to them.

    The checks are still parameterised by each task — a shared "contains" reads
    each task's own expected output — so tasks differ in substance while the
    measurement stays identical.
    """
    return _evaluators_from_spec(
        _flatten_rows(suite.evaluators),
        judge_completer=judge_completer,
        query=query,
        sources=sources,
        judge_model=judge_model,
    )
