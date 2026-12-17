"""The job the backend starts when a run is created.

    python -m hopsworks_agents.eval.run_job --run-id <runId>

The run id is the only argument, deliberately: which suite version, which
deployment and how many trials all live on the row it names, so the job and the
record cannot disagree about what was executed.

What it does, in order: read the run, load the suite's tasks, execute them
against the deployment, write trials, evaluator results and metrics to the feature
store, and report the outcome back. Reporting back matters as much as the work
— a run stuck in RUNNING because the job died is indistinguishable from one
still going, and the UI has no way to tell you which.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from hopsworks_apigen import public

from ._retry import _retrying
from .api import _hopsworks_session
from .evaluator_spec import SpecError, _evaluators_for_suite
from .judges import LlmJudgeEvaluator
from .metrics import _run_metrics
from .models import ExecutionMode, PassPolicy, Suite, Task
from .run_fields import _deployment_ready_timeout_s, _run_trials
from .runner import RunnerConfig, SuiteRefused, _run_suite
from .sample_job import _evaluators_for, _run_sample


if TYPE_CHECKING:
    from collections.abc import Collection, Sequence


log = logging.getLogger(__name__)

TRIALS_FG = "agent_eval_trials"
EVALUATOR_RESULTS_FG = "agent_eval_evaluator_results"
RUN_METRICS_FG = "agent_eval_run_metrics"


class ResultsNotStored(RuntimeError):
    """The online store refused rows a run produced, after the retries.

    Carries the rows by table, so the caller can keep them somewhere else: a
    verdict is a judge call someone paid for, and a store that is full is not a
    reason to throw it away.
    """

    def __init__(
        self, unwritten: dict[str, list[dict[str, Any]]], cause: BaseException
    ):
        self.unwritten = unwritten
        self.cause = cause
        super().__init__(_storage_failure(unwritten, cause))


def _out_of_space(err: BaseException) -> bool:
    """MySQL error 1114, which is how RonDB reports a tablespace with no room left."""
    seen: set[int] = set()
    current: BaseException | None = err
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        args = getattr(current, "args", ())
        if args and args[0] == 1114:
            return True
        text = str(current)
        if "(1114," in text or ("The table '" in text and "' is full" in text):
            return True
        current = getattr(current, "orig", None) or current.__cause__
    return False


def _rows_of(counts: dict[str, int]) -> str:
    return ", ".join(
        f"{count} rows of {name}" for name, count in counts.items() if count
    )


def _storage_failure(
    unwritten: dict[str, list[dict[str, Any]]],
    cause: BaseException,
    kept: str | None = None,
    lost: dict[str, int] | None = None,
) -> str:
    """What to tell the person who started the run; short enough to survive the report.

    ``kept`` is the folder the refused rows were written to as files, and
    ``lost`` how many rows of each table are in no file. A folder with some of
    the rows is said as that, never as the rows having been kept.
    """
    tables = _rows_of({name: len(rows) for name, rows in unwritten.items()})
    missing = _rows_of(lost or {})
    if kept and not missing:
        where = f" The rows were kept in {kept}."
    elif kept:
        where = f" Only part was kept in {kept}: {missing} could not be kept as files."
    else:
        where = " The rows could not be kept as files either."
    # The driver's own error, not SQLAlchemy's wrapping of it, which carries the
    # statement and every parameter and would push the rest out of the message.
    said = str(getattr(cause, "orig", None) or cause)
    if _out_of_space(cause):
        return (
            "the online feature store (RonDB) is out of space, so the results of this "
            f"run could not be stored ({tables}).{where} This is a cluster capacity "
            "problem, not a fault of the suite or the agent: ask an administrator to "
            f"free or add RonDB disk space, then run it again. RonDB said: {said}"
        )
    return (
        f"the results of this run could not be stored ({tables}).{where} Cause: {said}"
    )


def _store_rows(
    feature_store: Any, tables: Sequence[tuple[str, list[dict[str, Any]]]]
) -> None:
    """Write each table's rows online, and say together which could not be written.

    Every table is tried even after one refuses: the trials table can have room
    when the results table has none, and a trial row with no verdict still says
    the agent answered.
    """
    unwritten: dict[str, list[dict[str, Any]]] = {}
    cause: BaseException | None = None
    for name, rows in tables:
        if not rows:
            continue
        # Online only, so no offline materialization job is started -- see the
        # note in _write_results. Retried, because an online insert is an upsert
        # and a 500 under load is the platform's, not the run's.
        try:
            _retrying(
                lambda name=name, rows=rows: _insert_online(feature_store, name, rows),
                what=f"writing {len(rows)} rows to {name}",
            )
        except Exception as err:  # noqa: BLE001 -- gathered, and raised as one below
            log.error("could not write %d rows to %s: %s", len(rows), name, err)
            unwritten[name] = rows
            cause = cause or err
            continue
        log.info("wrote %d rows to %s", len(rows), name)
    if cause is not None:
        raise ResultsNotStored(unwritten, cause) from cause


class _Unwritten:
    """The rows of one run the online store refused, kept as files as they are refused.

    A batch refused while the run is going is kept at once, not at the end: the
    runner carries on after a failed progress write, and a run stopped before
    its final write would otherwise leave those verdicts nowhere but in memory.
    The final write tries every such trial again, so what was kept is cleared
    when it succeeds, and when it fails only the rows not already kept are added.

    What is in a file is counted per file that was uploaded, so a folder that
    holds one batch and not the rest is never reported as holding them all.
    """

    def __init__(self, dataset_api: Any, project_name: str, run_id: str):
        self._api = dataset_api
        self._project = project_name
        self._run_id = run_id
        self._batches = 0
        #: Per table, the trials whose rows a batch file already holds.
        self._kept: dict[str, set[str]] = {}
        #: Per table, how many rows the final write could put in no file.
        self.lost: dict[str, int] = {}
        self.folder: str | None = None

    def _keep(self, unwritten: dict[str, list[dict[str, Any]]], label: str) -> set[str]:
        """Write each table's rows to a file of its own; the tables whose file was uploaded."""
        folder, uploaded = _keep_unwritten(
            self._api, self._project, self._run_id, unwritten, label
        )
        if uploaded:
            self.folder = folder
        for name in uploaded:
            self._kept.setdefault(name, set()).update(
                str(row["trial_id"]) for row in unwritten[name] if row.get("trial_id")
            )
        return uploaded

    def _batch(self, unwritten: dict[str, list[dict[str, Any]]]) -> None:
        """Keep a batch refused while the run is still going."""
        self._batches += 1
        self._keep(unwritten, f"batch-{self._batches:04d}")

    def _final(self, unwritten: dict[str, list[dict[str, Any]]]) -> str | None:
        """Keep what the final write could not store and no batch file holds.

        Returns the folder when it holds any of this run's rows, and leaves in
        ``lost`` how many rows of each table are in no file.
        """
        left = {
            name: [
                row
                for row in rows
                if str(row.get("trial_id") or "") not in self._kept.get(name, ())
            ]
            for name, rows in unwritten.items()
        }
        uploaded = self._keep(left, "final")
        self.lost = {
            name: len(rows)
            for name, rows in left.items()
            if rows and name not in uploaded
        }
        return self.folder

    def _clear(self) -> None:
        """Remove the batch files once the final write has stored their rows after all."""
        if self.folder is None:
            return
        try:
            _within(PART_STORE_TIMEOUT_S, self._api.remove, self.folder)
            self.folder = None
            self._kept.clear()
        except Exception:  # noqa: BLE001 -- stale copies of rows that are stored; said, not fatal
            log.warning(
                "the rows in %s were stored after all, but the folder could not be removed",
                self.folder,
                exc_info=True,
            )


def _unwritten_dir(project_name: str, run_id: str) -> str:
    from .parts import _segment

    return (
        f"/Projects/{project_name}/Resources/agent_evals/runs/"
        f"{_segment(run_id, 'run')}/unwritten"
    )


def _keep_unwritten(
    dataset_api: Any,
    project_name: str,
    run_id: str,
    unwritten: dict[str, list[dict[str, Any]]],
    label: str = "final",
) -> tuple[str, set[str]]:
    """Keep the rows the online store refused as JSON lines in the project.

    Under ``Resources/agent_evals/runs/<run>/unwritten/``, one file per table
    and ``label``: ``<table>-<label>.jsonl``. The label keeps the files of one
    refused batch from replacing those of the batch before it.

    Returns the folder and the tables whose file was uploaded. Each file is on
    its own: one that cannot be written does not stop the next, and is not among
    the tables returned. Best effort throughout: when the store is full the
    filesystem may be refusing too, and then the run's own error is all there is.
    """
    import tempfile
    from pathlib import Path

    folder = _unwritten_dir(project_name, run_id)
    unwritten = {name: rows for name, rows in unwritten.items() if rows}
    uploaded: set[str] = set()
    if dataset_api is None or not unwritten:
        return folder, uploaded
    try:
        _within(PART_STORE_TIMEOUT_S, dataset_api.mkdir, folder)
    except _StorageStalled:
        log.error("the dataset service did not answer; the unwritten rows are not kept")
        return folder, uploaded
    except Exception as err:  # noqa: BLE001 -- it may exist; the upload says if not
        log.debug("mkdir %s: %s", folder, err)
    with tempfile.TemporaryDirectory() as scratch:
        for name, rows in unwritten.items():
            try:
                local = Path(scratch) / f"{name}-{label}.jsonl"
                with local.open("w", encoding="utf-8") as out:
                    for row in rows:
                        out.write(json.dumps(row, default=str) + "\n")
                _within(
                    PART_STORE_TIMEOUT_S,
                    dataset_api.upload,
                    str(local),
                    folder,
                    overwrite=True,
                )
                uploaded.add(name)
            except Exception:  # noqa: BLE001 -- the run's error is reported all the same
                log.exception(
                    "could not keep %d unwritten rows of %s of run %s in %s",
                    len(rows),
                    name,
                    run_id,
                    folder,
                )
    return folder, uploaded


def _api(host: str, project_id: int) -> str:
    return f"{host.rstrip('/')}/hopsworks-api/api/project/{project_id}/agent-evals"


def _query_for(project: Any) -> Any:
    """A read-only query function for state evaluators, or None.

    Bound to the feature store the job already authenticated to, so a state
    assertion sees exactly what the project can see and nothing wider. Returned
    lazily: a suite with no sql_state evaluator should not pay for a session.
    """

    def query(sql: str) -> Any:
        return project.get_feature_store().sql(sql)

    return query


def _judge_for(
    provider: str | None = None,
    model: str | None = None,
    base_url: str | None = None,
    api_key_env: str | None = None,
) -> LlmJudgeEvaluator | None:
    """The judge used by a check that names no model of its own.

    One setting for the deployment, passed by the backend from the evaluation
    job: a project that judges with one model should say so once rather than in
    every check. A check that names its own provider or model still wins --
    this is the default, not an override.

    EVAL_JUDGE_API_KEY when set, so evaluation can be pointed at a separate key,
    otherwise the provider's own variable. Both are environment variables and
    nothing else: a key set on a Hopsworks account is injected into every job
    container, so it is already here by the time this runs.

    Asking a secrets API for it was a second mechanism that had to be configured
    separately — and, being asked wrongly, silently skipped every judge while the
    run reported success.

    ``base_url`` is where the judge's API is when not the provider's own, and
    ``api_key_env`` the variable holding its key when not the provider's own.
    The OpenAI-compatible provider is somebody's own endpoint, so it has no
    address to fall back to and is no judge without one. It commonly wants no
    credential either: a model served inside the cluster has no secret to put
    in a variable, so that provider alone runs without a key.
    """
    from .judge_config import (
        GATEWAY_JUDGE_ENV,
        HOPSWORKS,
        PROVIDERS,
        JudgeConfig,
        _api_key_for,
        _api_key_source,
        _completer_for,
        _gateway_model,
        _gateway_unusable,
    )

    chosen = (provider or os.environ.get("EVAL_JUDGE_PROVIDER") or "anthropic").lower()
    if os.environ.get(GATEWAY_JUDGE_ENV) == "1" and chosen != HOPSWORKS:
        # Hopsworks sets this from the saved job, and no run can: the job's
        # judge is the project's LLM gateway. The arguments are the run's. An
        # execution started through the plain jobs API with its own --run-id
        # carries no --judge-provider, and graded with Anthropic's default on
        # whatever key the account had. What the job was saved with decides.
        log.warning(
            "the evaluation job's judge is the project's LLM gateway, so it is "
            "used rather than %s, which this execution %s",
            chosen,
            "was started with" if provider else "would default to",
        )
        chosen = HOPSWORKS
        model = base_url = api_key_env = None
    registry = PROVIDERS.get(chosen)
    if registry is None:
        log.warning("unknown judge provider %s; falling back to anthropic", chosen)
        chosen, registry = "anthropic", PROVIDERS["anthropic"]
    named = model or os.environ.get("EVAL_JUDGE_MODEL") or ""
    config = JudgeConfig(
        provider=chosen,
        model=named or registry["default_model"],
        # From the job and nowhere else. An address read from the environment
        # is one the backend cannot see, and it decides from the stored one
        # whether the analysis job calls the same endpoint and may share a key.
        base_url=(base_url or "").strip(),
        api_key_env=(api_key_env or "").strip(),
    )
    if chosen == HOPSWORKS:
        # The project's LLM gateway. Its address, its model and the key are the
        # job's own, given by Hopsworks: the model is the job's llm pick, or the
        # project's default model. Nothing the job names for another provider
        # applies, and no key of the account's is sent to it.
        unusable = _gateway_unusable()
        if unusable:
            log.warning(
                "the evaluation job's judge provider is hopsworks, the project's "
                "LLM gateway, which cannot be used: %s. Tasks graded only by the "
                "default judge report nothing.",
                unusable,
            )
            return None
        config.model = _gateway_model()
        config.base_url = ""
        config.api_key_env = ""
        log.info("LLM judge enabled (provider=%s model=%s)", chosen, config.model)
        return LlmJudgeEvaluator(_completer_for(config, _api_key_for(config)), config)
    if chosen == "custom" and not config.base_url:
        log.warning(
            "the evaluation job's judge provider is custom (OpenAI-compatible) "
            "but it names no base URL, so there is no endpoint to call. Set "
            "judge_base_url on the evaluation job. Tasks graded only by the "
            "default judge report nothing."
        )
        return None
    if chosen == "custom" and not config.model:
        # No default to fall back to either: whatever was sent instead would be
        # a name the endpoint may not serve, and not the one recorded.
        log.warning(
            "the evaluation job's judge provider is custom (OpenAI-compatible) "
            "but it names no model. Set judge_model on the evaluation job. "
            "Tasks graded only by the default judge report nothing."
        )
        return None
    # A variable the job names wins, as it does for a check that names one.
    # Otherwise EVAL_JUDGE_API_KEY, then the provider's own variable, or for
    # Anthropic the Claude Code login the user connected, which the job is
    # handed as an agent deployment is.
    # Never for the custom provider: its endpoint is somebody's own server, and
    # the account's evaluation key is a credential for somewhere else. It gets
    # a key only from the variable the job names for it.
    api_key = _api_key_for(config)
    if not config.api_key_env and chosen != "custom":
        api_key = os.environ.get("EVAL_JUDGE_API_KEY") or api_key
    if not api_key and config.api_key_env:
        # For every provider, custom included: a custom judge may be keyless
        # only by naming no variable. One that names a variable that is not set
        # was called without a key, and every trial failed at the endpoint with
        # nothing here to say why.
        log.warning(
            "the evaluation job's judge names %s for its key and it is not set. "
            "Set it in your account's environment variables, or clear "
            "judge_api_key_env. Tasks graded only by the default judge report "
            "nothing.",
            config.api_key_env,
        )
        return None
    if not api_key and chosen != "custom":
        log.info(
            "no default judge key in EVAL_JUDGE_API_KEY or %s. Set one in your "
            "account's environment variables and it reaches every job. A judge "
            "naming its own variable is unaffected; tasks graded only by the "
            "default judge report nothing.",
            _api_key_source(config),
        )
        return None

    log.info(
        "LLM judge enabled (provider=%s model=%s%s)",
        chosen,
        config.model,
        f" base_url={config.base_url}" if config.base_url else "",
    )
    return LlmJudgeEvaluator(_completer_for(config, api_key), config)


def _tags(raw: Any) -> list[str]:
    """Tags are stored as a JSON array of strings; anything else is no tags."""
    if isinstance(raw, list):
        return [str(tag) for tag in raw]
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
        except ValueError:
            return []
        return [str(tag) for tag in parsed] if isinstance(parsed, list) else []
    return []


def _to_suite(run: dict[str, Any], tasks: list[dict[str, Any]]) -> Suite:
    """The API's shape as the runner's models.

    Expectations arrive keyed by check name, which is the same key results are
    reported under, so this is a copy rather than a translation. It used to map
    four fixed fields — expectedOutput, requiredTools, forbiddenTools, rubric —
    which no longer exist on either side.
    """
    return Suite(
        suite_id=run["suiteId"],
        suite_version=run.get("suiteVersion", 1),
        tags=_tags(run.get("tags")),
        blocks_are_success=bool(run.get("blocksAreSuccess")),
        execution_mode=ExecutionMode(run.get("executionMode", "read_only")),
        evaluators=run.get("evaluators") or "",
        pass_policy=PassPolicy(run.get("passPolicy") or "all"),
        pass_threshold=float(run.get("passThreshold") or 0.7),
        tasks=[
            Task(
                task_id=t["taskId"],
                task_version=t.get("version", 1),
                input_messages=t.get("inputMessages") or "[]",
                task_type=t.get("taskType", "single_turn"),
                expectations={
                    name: value
                    for name, value in (t.get("expectations") or {}).items()
                    if value
                },
                category=t.get("category") or "",
                subject=t.get("subject") or "",
                context=_context(t.get("context")),
                attachments=[
                    a
                    for a in (t.get("attachments") or [])
                    if isinstance(a, dict) and a.get("name")
                ],
            )
            for t in tasks
        ],
    )


def _context(raw: Any) -> dict[str, Any]:
    """A task's request context: a JSON object as text, or already an object; anything else is none."""
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


#: How much of a failure's message is reported. It travels as a query parameter
#: and the column holds 1000 characters, so a stack trace in the message used to
#: make the one request that says the run failed fail itself -- leaving the run
#: at RUNNING for ever, which is the state this report exists to prevent.
MAX_ERROR_CHARS = 900


def _short(message: str) -> str:
    text = str(message or "")
    return (
        text if len(text) <= MAX_ERROR_CHARS else text[: MAX_ERROR_CHARS - 1] + "\u2026"
    )


def _write_trials(feature_store: Any, trials: Sequence[Any]) -> None:
    """The trial and evaluator-result rows for trials that have finished.

    Called while the run is still going, so a run whose pod is stopped or
    killed leaves the work it had already done rather than nothing at all --
    and `.partial`, which the SDK documents, has rows to show. The run-level
    metrics are not written here: they are an aggregate over the whole run, and
    writing them per batch would append a different set of numbers for the same
    run to the offline table each time.
    """
    if not trials:
        return

    now = datetime.now(tz=timezone.utc)
    rows = _trial_rows(trials, now)
    evaluator_rows = _evaluator_rows(trials, now)
    _store_rows(
        feature_store, [(TRIALS_FG, rows), (EVALUATOR_RESULTS_FG, evaluator_rows)]
    )


def _trial_rows(trials: Sequence[Any], now: datetime) -> list[dict[str, Any]]:
    return [
        {
            "run_id": t.run_id,
            "trial_id": t.trial_id,
            "task_id": t.task_id,
            "task_version": t.task_version,
            "trial_index": t.trial_index,
            "deployment_id": t.deployment_id,
            "trace_id": t.trace_id,
            "trace_status": t.trace_status.value,
            "session_id": t.session_id,
            "status": t.status.value,
            "started_at": t.started_at,
            "completed_at": t.completed_at or now,
            "latency_ms": t.latency_ms,
            "input_tokens": t.input_tokens or 0,
            "output_tokens": t.output_tokens or 0,
            "estimated_cost": t.estimated_cost,
            "final_output": t.final_output,
            # Without the bytes: those are files under the run's folder, and
            # each part's `path` says where.
            "output_parts": (
                json.dumps([part._row() for part in t.output_parts])
                if t.output_parts
                else ""
            ),
            "error_type": t.error_type,
            "error_message": t.error_message,
            "created_at": now,
        }
        for t in trials
    ]


def _evaluator_rows(trials: Sequence[Any], now: datetime) -> list[dict[str, Any]]:
    return [
        {
            "run_id": t.run_id,
            "result_id": f"{t.trial_id}/{g.evaluator_name}",
            "trial_id": t.trial_id,
            "task_id": t.task_id,
            "evaluator_name": g.evaluator_name,
            "evaluator_type": g.evaluator_type,
            "score": g.score,
            "passed": g.passed,
            "ungradable": g.ungradable,
            "reason": g.reason,
            "assertions_json": json.dumps(g.assertions),
            "judge_model": str(g.assertions.get("judge_model", "")),
            "evaluator_version": "1",
            "created_at": now,
        }
        for t in trials
        for g in t.evaluator_results
    ]


def _write_results(
    feature_store: Any,
    result: Any,
    run: dict[str, Any],
    tasks: list[dict[str, Any]] | None = None,
    *,
    already_written: Collection[str] = (),
) -> None:
    """Everything the run produced, minus the trials already written as they finished.

    `already_written` holds the trial ids a progress writer has flushed. They are
    skipped rather than written again: the online row would be replaced, but the
    offline table appends, and a run would read as having run each of those trials
    twice.
    """
    now = datetime.now(tz=timezone.utc)
    pending = [t for t in result.trials if t.trial_id not in set(already_written)]
    trials = _trial_rows(pending, now)
    evaluator_rows = _evaluator_rows(pending, now)
    metric_rows = [
        # A sample has no suite, so its metric rows carry an empty suite id and
        # version 0. Empty rather than absent: the row records that this run
        # executed no suite, which is what tells a query reading both kinds
        # apart when it has only the metrics in hand.
        {**m, "suite_version": run.get("suiteVersion") or 0, "created_at": now}
        for m in _run_metrics(
            result.run_id,
            run.get("suiteId") or "",
            run["deploymentId"],
            result.trials,
            blocks_are_success=bool(run.get("blocksAreSuccess")),
            # so score-by-category has categories to group on; the tasks are
            # already in hand from building the suite
            categories={t["taskId"]: t.get("category") or "" for t in (tasks or [])},
            # Only a sample has one: a suite run's window is the suite.
            window_size=getattr(result, "available", None),
        )
    ]

    # Online only, and deliberately: an insert that is not online-only
    # starts the feature group's offline materialization job, which is a
    # Spark driver and its executors per write. These rows are read back
    # over JDBC from the online store -- nothing reads the offline copy --
    # so that was a cluster's worth of work per run for an output nobody
    # looks at, scheduled against the same nodes as the agent pods it is
    # recording. `mode: append` went with it: it configures the Delta
    # writer, which an online-only write never reaches.
    _store_rows(
        feature_store,
        [
            (TRIALS_FG, trials),
            (EVALUATOR_RESULTS_FG, evaluator_rows),
            (RUN_METRICS_FG, metric_rows),
        ],
    )


def _insert_online(feature_store: Any, name: str, rows: Sequence[Any]) -> None:
    """One upsert into a feature group's online store; safe to repeat.

    Over SQL, not through the feature group's Kafka topic: only a data owner
    may produce to that, and a data scientist runs evaluations too.
    """
    import pandas as pd

    from .online_tables import _write_online  # noqa: PLC0415

    group = feature_store.get_feature_group(name, 1)
    if group is None:
        raise RuntimeError(
            f"feature group {name} v1 does not exist in this project's feature store; "
            "Hopsworks provisions it when a run is started -- check the server log for why "
            "that failed"
        )
    frame = _without_undeclared(group, pd.DataFrame(rows))
    _write_online(feature_store, group, _match_schema(group, frame))


#: Columns added after the feature groups were first created. A project whose
#: group predates one does not get it -- a group that holds data is never
#: dropped to add a column -- so the rows are written without it there rather
#: than refused.
_LATER_COLUMNS = frozenset({"output_parts"})


def _without_undeclared(group: Any, frame: Any) -> Any:
    declared = {
        getattr(f, "name", None) for f in getattr(group, "features", None) or []
    }
    if not declared:
        return frame
    missing = [c for c in _LATER_COLUMNS if c in frame.columns and c not in declared]
    if missing:
        log.info(
            "%s has no %s column (created before it existed); written without it",
            getattr(group, "name", "the feature group"),
            ", ".join(missing),
        )
        frame = frame.drop(columns=missing)
    return frame


#: How long one call to the dataset service may take while storing a part. The
#: service's client sets no timeout of its own, and the trial rows -- the
#: verdicts -- are written after the parts, so a stalled service would hold them.
PART_STORE_TIMEOUT_S = 60.0


class _StorageStalled(Exception):
    """A call to the dataset service did not come back in time."""


def _within(seconds: float, call: Any, *args: Any, **kwargs: Any) -> Any:
    """Run a call that has no timeout of its own, and stop waiting after ``seconds``.

    On a daemon thread, so a call that never returns does not keep the job
    alive after everything else is done.
    """
    import threading

    outcome: dict[str, Any] = {}

    def run() -> None:
        try:
            outcome["value"] = call(*args, **kwargs)
        except BaseException as err:  # noqa: BLE001 -- handed to the caller
            outcome["error"] = err

    worker = threading.Thread(target=run, daemon=True, name="eval-store-part")
    worker.start()
    worker.join(seconds)
    if worker.is_alive():
        raise _StorageStalled(f"no answer in {seconds:.0f} s")
    if "error" in outcome:
        raise outcome["error"]
    return outcome.get("value")


def _store_output_parts(
    dataset_api: Any,
    project_name: str,
    run_id: str,
    trials: Sequence[Any],
    state: dict[str, Any] | None = None,
    timeout_s: float = PART_STORE_TIMEOUT_S,
) -> None:
    """Write the bytes of what each trial's reply returned, for the run's page to show.

    Under ``Resources/agent_evals/runs/<run>/outputs/<trial>/``, one file per
    part, and the part's ``path`` set to where it went. Best effort: a part
    that cannot be written -- too large, a filesystem refusal -- keeps no path,
    and its trial is graded and recorded all the same, because the picture is
    evidence for a person and the verdict was reached without it.
    """
    import tempfile
    from pathlib import Path

    from .parts import MAX_STORED_BYTES, _segment, _trial_dir

    def unsettled(part: Any) -> bool:
        # A part given by address has no bytes; one already settled has had
        # them stored or found too large. An empty file is still a file.
        return part.type != "url" and not part.kept

    state = state if state is not None else {}

    def let_go(remaining: Sequence[Any]) -> None:
        for trial in remaining:
            for part in trial.output_parts:
                if unsettled(part):
                    part.size = part.size or len(part.data)
                    part.kept, part.data = True, b""

    pending = [t for t in trials if any(unsettled(p) for p in t.output_parts)]
    if not pending:
        return
    if dataset_api is None or state.get("stalled"):
        # Nowhere to write them, now or later -- or a service that has already
        # stopped answering once this run: let go rather than held to the end
        # of a run that will not store them, or waited for part by part.
        let_go(pending)
        return
    root = (
        f"/Projects/{project_name}/Resources/agent_evals/runs/"
        f"{_segment(run_id, 'run')}/outputs"
    )
    for trial in pending:
        folder = _trial_dir(trial.task_id, trial.task_version, trial.trial_index)
        try:
            _within(timeout_s, dataset_api.mkdir, f"{root}/{folder}")
        except _StorageStalled:
            state["stalled"] = True
        except Exception as err:  # noqa: BLE001 -- it may exist; the upload says if not
            log.debug("mkdir %s/%s: %s", root, folder, err)
        if state.get("stalled"):
            log.warning(
                "the dataset service did not answer in %.0f s; the parts of this run "
                "are graded and recorded but no longer stored",
                timeout_s,
            )
            let_go(pending)
            return
        for index, part in enumerate(trial.output_parts):
            if not unsettled(part):
                continue
            part.size = part.size or len(part.data)
            if len(part.data) > MAX_STORED_BYTES:
                log.info(
                    "not storing %s of trial %s: %d bytes is over %d",
                    part.name,
                    trial.trial_id,
                    len(part.data),
                    MAX_STORED_BYTES,
                )
                part.kept, part.data = True, b""
                continue
            file_name = f"{index + 1}-{_segment(part.name)}"
            try:
                with tempfile.TemporaryDirectory() as scratch:
                    local = Path(scratch) / file_name
                    local.write_bytes(part.data)
                    _within(
                        timeout_s,
                        dataset_api.upload,
                        str(local),
                        f"{root}/{folder}",
                        overwrite=True,
                    )
                part.path = f"{folder}/{file_name}"
                # Graded and written: the bytes are a file now, and a run of
                # many charts does not keep them all until it ends.
                part.kept, part.data = True, b""
            except _StorageStalled:
                state["stalled"] = True
                log.warning(
                    "storing %s of trial %s got no answer in %.0f s; the parts of "
                    "this run are graded and recorded but no longer stored",
                    part.name,
                    trial.trial_id,
                    timeout_s,
                )
                let_go(pending)
                return
            except Exception:  # noqa: BLE001 -- see the docstring
                log.warning(
                    "could not store %s of trial %s",
                    part.name,
                    trial.trial_id,
                    exc_info=True,
                )
                # One attempt, then let go. Kept for a retry, the bytes of every
                # trial stayed in memory for as long as the storage stayed
                # broken, which is the whole run; and the trial's row is
                # written either way, so nothing would come back for them.
                part.kept, part.data = True, b""


# What pandas infers, against what a feature group declares. Two dtypes per
# type: the plain one, and the nullable one for a column with a hole in it.
_FEATURE_TYPES = {
    "int": ("int32", "Int32"),
    "bigint": ("int64", "Int64"),
    "smallint": ("int16", "Int16"),
    "tinyint": ("int8", "Int8"),
    "float": ("float32", "Float32"),
    "double": ("float64", "Float64"),
    "boolean": ("bool", "boolean"),
    "string": ("string", "string"),
}


def _match_schema(group: Any, frame: Any) -> Any:
    """Types as the feature group declares them, not as pandas guessed.

    Two guesses go wrong. Python has one integer type and pandas reads it as
    int64, so a column the feature group declares `int` arrives as `bigint` and
    the insert is refused. And a column that is None in every row — trace_id
    when no trial got a trace, error_message when none failed — has no type at
    all: pandas keeps it as object, Arrow infers `null`, and Delta refuses a
    null-typed column outright. Both refusals come after the whole suite has
    run, which is the most expensive moment to discover them; the second also
    arrives exactly when a run has already failed, and takes the record of
    that failure with it.

    Read off the group rather than a list of column names here: the schema is
    defined in the backend, and a list kept in this file would be a copy that
    drifts the first time a column is added there.

    A column with nulls gets the nullable form of its type — pandas' `Int32`
    rather than `int32` — which Arrow carries as the declared type with nulls
    instead of as `null`.
    """
    for feature in getattr(group, "features", None) or []:
        declared = (getattr(feature, "type", "") or "").lower()
        name = getattr(feature, "name", None)
        if name not in frame.columns:
            continue
        if declared == "timestamp":
            # A timestamp column that is None in every row -- decided_at before anyone has
            # decided -- is the null-typed case above in another type. Parsed as UTC datetimes so
            # Arrow carries a timestamp with nulls, at microseconds because that is what Delta
            # stores and what pandas would otherwise warn about casting to.
            frame[name] = _as_timestamps(frame[name])
            continue
        dtypes = _FEATURE_TYPES.get(declared)
        if not dtypes:
            continue
        plain, nullable = dtypes
        target = nullable if frame[name].isna().any() else plain
        try:
            frame[name] = frame[name].astype(target)
        except (TypeError, ValueError):
            # Not what the schema says at all; the feature store's own error
            # will be clearer than one invented here.
            log.debug("left %s as %s", name, frame[name].dtype)
    return frame


def _as_timestamps(column: Any) -> Any:
    import pandas as pd  # noqa: PLC0415 -- only reached with a frame in hand

    try:
        parsed = pd.to_datetime(column, utc=True)
    except (TypeError, ValueError):
        log.debug("left a timestamp column as %s", column.dtype)
        return column
    try:
        return parsed.astype("datetime64[us, UTC]")
    except (TypeError, ValueError):
        return parsed


def _execute(run_id: str, session, base: str, project, host: str, args) -> bool:
    """One recorded run. True when it finished, false when it failed.

    Returns rather than exits, because a job runs several: a suite that refuses
    must not take the three beside it down, and each has its own row to say what
    became of it.
    """

    def report(
        status: str, error: str | None = None, processed_through_ms: float | None = None
    ) -> None:
        # Reported even on the failure paths: a run left RUNNING because the job
        # died looks exactly like one still going, and nothing can tell you which.
        #
        # processed_through closes the window where the run actually stopped, so
        # the next one continues from there rather than from the end this one was
        # asked for -- what makes a ceiling defer work instead of skipping it.
        try:
            answer = session.put(
                f"{base}/runs/{run_id}/status",
                params={
                    "status": status,
                    **({"errorMessage": _short(error)} if error else {}),
                    **(
                        {"processedThrough": int(processed_through_ms)}
                        if processed_through_ms
                        else {}
                    ),
                },
                timeout=30,
            )
            # The request that closes the run. Unchecked, a 4xx or 5xx here
            # left the row RUNNING for ever -- the state this report exists to
            # prevent -- with nothing anywhere saying the close was refused.
            if answer.status_code >= 400:
                log.error(
                    "reporting status %s was refused: %s %s",
                    status,
                    answer.status_code,
                    _short(answer.text),
                )
        except Exception:  # noqa: BLE001 — never mask the real failure
            log.exception("could not report status %s", status)

    sources = None
    outputs_api = None
    unwritten: _Unwritten | None = None
    try:
        run = session.get(f"{base}/runs/{run_id}", timeout=60).json()

        from .client import HopsworksAgentClient

        judge = _judge_for(
            args.judge_provider,
            args.judge_model,
            args.judge_base_url,
            args.judge_api_key_env,
        )
        # The judge is a evaluator; the spec needs the bare completer behind it, so
        # a task can ask for a rubric judge and a pairwise judge independently.
        completer = judge._complete if judge is not None else None  # noqa: SLF001
        # With the model behind it, so a check graded by this judge records the
        # model that graded it rather than the runner's built-in default.
        default_model = judge.model if judge is not None else ""
        query = _query_for(project)

        client = HopsworksAgentClient(
            session=session,
            api_base=host,
            project_id=project.id,
            project_name=project.name,
            deployment_id=run["deploymentId"],
            # set when the deployment scales to zero: the route that wakes it
            agent_url=run.get("agentUrl"),
            agent_host=run.get("agentHost"),
        )
        sources = _check_sources(session, base, host, project, run)

        # Which question this run answers. Read off the row rather than taken as
        # an argument, so a scheduled execution and a hand-started one cannot
        # differ.
        # Written as they are graded rather than only at the end: a run that is
        # stopped, or whose pod is killed, leaves the work it had already done.
        # The ids are remembered so the final write does not append them twice.
        written: set[str] = set()
        store = project.get_feature_store()
        try:
            outputs_api = project.get_dataset_api()
        except Exception:  # noqa: BLE001 -- then output parts are not stored
            outputs_api = None

        storing: dict[str, Any] = {}

        def keep_parts(trials: list) -> None:
            # Never in the way of the rows: a verdict is written whether or not
            # the picture beside it could be kept.
            try:
                _store_output_parts(
                    outputs_api, project.name, run_id, trials, state=storing
                )
            except Exception:  # noqa: BLE001 -- the trial rows are written all the same
                log.exception("could not store what %d trials returned", len(trials))

        unwritten = _Unwritten(outputs_api, project.name, run_id)

        def record(finished: list) -> None:
            keep_parts(finished)
            try:
                _write_trials(store, finished)
            except ResultsNotStored as refused:
                # Kept now, because the runner goes on after a failed progress
                # write and the run may be stopped before its final one.
                unwritten._batch(refused.unwritten)
                raise
            written.update(t.trial_id for t in finished)

        from .checks import _preload

        if run.get("runType") == "ONLINE_SAMPLE":
            evaluators = _evaluators_for(
                run,
                judge_completer=completer,
                sources=sources,
                judge_model=default_model,
            )
            _preload(evaluators)
            result = _run_sample(
                client,
                session,
                host,
                project.id,
                run,
                evaluators,
                strategy=args.sample_strategy,
                shared=not args.sample_independent,
                on_progress=record,
            )
            _write_results(store, result, run, already_written=written)
            unwritten._clear()
            report(
                result.status,
                error=result.error_message or None,
                processed_through_ms=result.processed_through_ms,
            )
            log.info(
                "online sample %s finished: %d of %s conversations graded",
                run_id,
                len(result.trials),
                result.available if result.available is not None else "?",
            )
            return result.status == "SUCCEEDED"

        tasks = session.get(
            f"{base}/suites/{run['suiteId']}/tasks",
            params={"version": run.get("suiteVersion")},
            timeout=60,
        ).json()
        suite = _to_suite(run, tasks)

        # One list for the whole suite: every task is measured the same way,
        # which is what makes the run's pass rate comparable to the next one's.
        evaluators = _evaluators_for_suite(
            suite,
            judge_completer=completer,
            query=query,
            sources=sources,
            judge_model=default_model,
        )
        _preload(evaluators)
        result = _run_suite(
            client,
            suite,
            run_id=run_id,
            deployment_id=run["deploymentId"],
            evaluators=evaluators,
            config=RunnerConfig(
                n_trials=_run_trials(run, 1),
                **({"timeout_s": args.trial_timeout_s} if args.trial_timeout_s else {}),
                readiness_timeout_s=args.readiness_timeout_s,
                max_concurrency=args.max_concurrency,
                deployment_ready_timeout_s=_deployment_ready_timeout_s(
                    run, RunnerConfig.deployment_ready_timeout_s
                ),
                input_token_price_per_million=run.get("inputTokenPricePerMillion"),
                output_token_price_per_million=run.get("outputTokenPricePerMillion"),
            ),
            on_progress=record,
        )
        keep_parts([t for t in result.trials if t.trial_id not in written])
        _write_results(store, result, run, tasks, already_written=written)
        unwritten._clear()
        report(result.status)
        log.info("run %s finished: %s", run_id, result.status)
        return result.status == "SUCCEEDED"
    except SpecError as err:
        # Authoring validates the spec, so reaching here means a task was written
        # before that check existed or around it. Named as a run failure rather
        # than an agent one.
        log.exception("a task has an unusable evaluator spec")
        report("FAILED", f"evaluator spec: {err}")
        return False
    except ResultsNotStored as err:
        # The work was done and the store had no room for it. Said as that, and
        # the rows kept as files, rather than a bare FAILED with a driver error.
        log.error("run %s: %s", run_id, err)
        kept = unwritten._final(err.unwritten) if unwritten is not None else None
        lost = (
            unwritten.lost
            if unwritten is not None
            else {name: len(rows) for name, rows in err.unwritten.items()}
        )
        report("FAILED", _storage_failure(err.unwritten, err.cause, kept, lost))
        return False
    except SuiteRefused as err:
        # A refusal is a result, not a crash: the run would have produced
        # numbers that looked valid, and saying so is the point.
        log.error("run refused: %s", err)
        report("FAILED", str(err))
        return False
    except Exception as err:  # noqa: BLE001
        log.exception("run %s failed", run_id)
        report("FAILED", str(err))
        return False
    finally:
        if sources is not None:
            sources._close()


def _check_sources(session, base: str, host: str, project, run: dict[str, Any]):
    """Where this run's ``python`` checks read their code from.

    One per run, because two things on it are the run's: the deployment under
    test (for a check in the deployment's own repository) and the published
    suite's snapshot directory, which freezes a git check on the first run of a
    published version and is ``None`` for a draft or a monitor so neither pins.
    Nothing here fails the run: a check whose source cannot be read reports
    that on its own rows.
    """
    from .checks import _CheckSources

    deployment_id = run.get("deploymentId")

    def serving_view() -> dict[str, Any]:
        return session.get(
            f"{host.rstrip('/')}/hopsworks-api/api/project/{project.id}"
            f"/serving/{deployment_id}",
            timeout=60,
        ).json()

    snapshot_dir = None
    suite_id, version = run.get("suiteId"), run.get("suiteVersion")
    if suite_id and run.get("runType") != "ONLINE_SAMPLE":
        try:
            suite = session.get(
                f"{base}/suites/{suite_id}", params={"version": version}, timeout=60
            ).json()
            if str(suite.get("status") or "").upper() == "PUBLISHED":
                snapshot_dir = (
                    f"/Projects/{project.name}/Resources/agent_evals/suites/"
                    f"{suite_id}/v{suite.get('version') or version or 1}/checks"
                )
        except Exception:  # noqa: BLE001 -- then this run does not pin
            log.warning("could not read suite %s; checks are not pinned", suite_id)
    try:
        dataset_api = project.get_dataset_api()
    except Exception:  # noqa: BLE001 -- only file sources need it
        dataset_api = None
    return _CheckSources(
        dataset_api=dataset_api,
        project_name=project.name,
        serving_view=serving_view,
        snapshot_dir=snapshot_dir,
    )


@public
def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    # Repeatable: one evaluation job runs everything it is configured to run --
    # three suites and a monitor, say -- in a single execution, so its resources
    # are paid for once rather than per target.
    parser.add_argument("--run-id", required=True, action="append", dest="run_ids")
    parser.add_argument(
        "--readiness-timeout-s",
        type=float,
        default=120.0,
        help="derive from the Stage 1 probe's trajectory-stable "
        "p95 rather than accepting this default",
    )
    parser.add_argument("--max-concurrency", type=int, default=4)
    parser.add_argument(
        "--trial-timeout-s",
        type=float,
        default=None,
        help="how long one turn of a trial may take before it is TIMEOUT; the "
        "evaluation job's trial_timeout_s, passed by the backend. Ten minutes "
        "when unset",
    )
    parser.add_argument(
        "--judge-provider",
        default=None,
        help="the provider a check that names none judges with; the deployment's "
        "one judge setting, passed by the backend",
    )
    parser.add_argument("--judge-model", default=None)
    parser.add_argument(
        "--judge-base-url",
        default=None,
        help="where the default judge's API is, when not the provider's own; "
        "required by the custom (OpenAI-compatible) provider",
    )
    parser.add_argument(
        "--judge-api-key-env",
        default=None,
        help="the environment variable holding the default judge's key, when "
        "not the provider's own",
    )
    parser.add_argument(
        "--sample-independent",
        action="store_true",
        help="let each evaluator draw its own random sample. Shared by default: "
        "every evaluator of one execution grades the same conversations, so "
        "their verdicts are about the same traffic",
    )
    parser.add_argument(
        "--sample-strategy",
        choices=("oldest", "random"),
        # The same default the backend passes on every scheduled execution. It used
        # to be "oldest" here, so a run started by hand -- which is handed only its
        # run id -- graded a different slice of its window than the same job on a
        # schedule, and the two were not comparable.
        default="random",
        help="which conversations a sample grades when its window holds more than "
        "its ceiling: the oldest of them, leaving the rest for the next run, or a "
        "random spread of the whole window, which keeps the cost fixed and does not "
        "come back for the rest",
    )
    # The scheduler appends "-start_time <fire time>" to every scheduled execution's arguments.
    # This job reads its window off its run rows, not that flag, so it is tolerated and ignored
    # rather than refused -- a refusal here is a scheduled job that never runs.
    args, ignored = parser.parse_known_args()
    if ignored:
        logging.getLogger(__name__).info(
            "ignoring arguments this job does not read: %s", " ".join(ignored)
        )
    logging.basicConfig(level=logging.INFO)

    import hopsworks

    project = hopsworks.login()
    host = os.environ.get("HOPSWORKS_HOST") or os.environ["REST_ENDPOINT"]
    # Auth and the cluster's CA chain, both as the hopsworks client already
    # resolved them for the login above. Building either by hand failed twice:
    # a job has no API key, and the internal endpoint is signed by a CA no
    # system trust store carries.
    session = _hopsworks_session()
    base = _api(host, project.id)

    outcomes = [
        _execute(run_id, session, base, project, host, args) for run_id in args.run_ids
    ]
    failed = outcomes.count(False)
    if failed:
        # Non-zero so the job reads as failed and any alert on it fires, while
        # every run that did finish keeps the status it reported for itself.
        log.error("%d of %d runs failed", failed, len(outcomes))
        raise SystemExit(1)


if __name__ == "__main__":
    main()
