"""The feedback review job: triage the verdicts people gave, with a model's help.

One job per agent, run by hand from the Feedback tab or on a schedule. Each
execution is a recorded run of type FEEDBACK_REVIEW whose window is on when the
feedback was given; the backend holds the watermark, so this reads the window off
the run row and only reports back.

The shape is the evaluation runner's: ``--run-id`` is repeatable, one failed run
does not take its siblings down, and rows are written through ``_match_schema`` so
a column that happens to be all-null does not trip the Delta writer.

What it does per verdict is in :mod:`triage`; what it decides is nothing. Every
row it writes is a proposal a person will look at.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from hopsworks_apigen import public

from .agent_source import (
    DEFAULT_SOURCE_CHARS,
    CodeLocation,
    SourceBundle,
    _load_agent_source,
    _relevant_files,
)
from .api import _hopsworks_session
from .client import HopsworksAgentClient
from .clusters import (
    KNOWN_SIGNATURES_LIMIT,
    Cluster,
    _assign_clusters,
    _from_api,
    _known_signatures,
    _merge_decisions,
)
from .judge_config import (
    GATEWAY_JUDGE_ENV,
    HOPSWORKS,
    JudgeConfig,
    _api_key_for,
    _api_key_source,
    _completer_for,
    _gateway_model,
    _gateway_unusable,
    _tool_calls_text,
)
from .online_tables import _write_online
from .run_fields import _run_trials
from .run_job import _api, _match_schema, _short
from .sample_job import _conversation_before, _question_and_answer, _started_ns
from .triage import TriageInput, _triage, _triage_row


if TYPE_CHECKING:
    from collections.abc import Callable, Sequence


log = logging.getLogger(__name__)

TRIAGE_FG = "agent_feedback_triage"
CLUSTERS_FG = "agent_feedback_clusters"
#: How many feedback rows one listing request asks for.
PAGE = 100
#: A ceiling on one execution whatever the job says, so a mistyped budget cannot run up a bill.
MAX_BUDGET = 5000


def _otel(host: str, project_id: int, deployment_id: int) -> str:
    return (
        f"{host.rstrip('/')}/hopsworks-api/api/project/{project_id}"
        f"/otel/servings/{deployment_id}"
    )


def _jobs(host: str, project_id: int) -> str:
    return f"{host.rstrip('/')}/hopsworks-api/api/project/{project_id}/jobs"


def _serving(host: str, project_id: int, deployment_id: int) -> str:
    return f"{host.rstrip('/')}/hopsworks-api/api/project/{project_id}/serving/{deployment_id}"


#: What a review reads by default: people's verdicts, the errors the platform found in traces,
#: and the traces an online judge failed. Anomalies (latency, tool loops) are opt-in: they are
#: thresholds, and a threshold is an opinion. The backend applies these when it starts a run;
#: the job carries them so its log says what the run was fed.
DEFAULT_SOURCES = ("feedback", "errors", "judge")


def _read_job(
    session: Any, host: str, project_id: int, job_name: str | None
) -> tuple[dict[str, Any], str]:
    """The run's job, or why it could not be read.

    Its configuration says which provider reads the feedback, so a review does
    not go ahead without it: an error answer, an exception or a body that is not
    a job is a reason, not an empty configuration to fill with defaults.
    """
    if not job_name:
        return {}, "the run names no job, so the review's settings are unknown"
    try:
        answer = session.get(f"{_jobs(host, project_id)}/{job_name}", timeout=60)
    except Exception as err:  # noqa: BLE001 -- the reason goes on the run
        return {}, f"could not read job {job_name}: {err}"
    status = getattr(answer, "status_code", 200)
    if status >= 400:
        return {}, (
            f"could not read job {job_name}: {status} "
            f"{(getattr(answer, 'text', '') or '')[:200]}"
        )
    try:
        job = answer.json()
    except ValueError:
        return {}, f"could not read job {job_name}: the answer is not JSON"
    if not isinstance(job, dict) or not isinstance(job.get("config"), dict):
        return {}, f"could not read job {job_name}: the answer holds no configuration"
    return job, ""


#: The provider Hopsworks launched the review job with.
REVIEW_PROVIDER_ENV = "HOPSWORKS_REVIEW_PROVIDER"


def _launch_mismatch(settings: dict[str, Any]) -> str:
    """Why the provider read off the job is not the one the job was launched with, or "".

    The pod's environment is fixed at launch -- the gateway's model among it --
    while the rest of the settings are read off the job now, so an edit in
    between could pair one provider with the other's model. Hopsworks records the
    launch provider in HOPSWORKS_REVIEW_PROVIDER, and HOPSWORKS_LLM_JUDGE=1 when
    it is the gateway; a configuration that names another is not followed, in
    either direction.
    """
    chosen = settings["provider"]
    launched = (os.environ.get(REVIEW_PROVIDER_ENV) or "").strip().lower()
    if not launched and os.environ.get(GATEWAY_JUDGE_ENV) == "1":
        launched = HOPSWORKS
    if launched and chosen != launched:
        return (
            f"the job was launched to review with the {launched} provider, but its "
            f"configuration now names {chosen}: it was edited after the run was "
            "queued. Run the review again"
        )
    return ""


def _review_settings(job: dict[str, Any] | None) -> dict[str, Any]:
    """The model settings off the job's configuration, with the defaults the backend uses."""
    config = (job or {}).get("config") or {}
    raw_sources = str(config.get("sources") or "")
    sources = (
        tuple(s.strip() for s in raw_sources.split(",") if s.strip()) or DEFAULT_SOURCES
    )
    read_code = config.get("readSourceCode")
    # Blank is the default, as the backend launches it (HOPSWORKS_REVIEW_PROVIDER).
    provider = str(config.get("provider") or "").strip().lower() or "anthropic"
    # The project's LLM gateway is reached at the address, with the model and the key Hopsworks
    # gave the job: the model is the job's llm pick, not the one named for another provider.
    on_gateway = provider == HOPSWORKS
    return {
        "provider": provider,
        "model": _gateway_model() if on_gateway else str(config.get("model") or ""),
        "reasoning_effort": str(config.get("reasoningEffort") or ""),
        "api_key_env": "" if on_gateway else str(config.get("apiKeyEnv") or ""),
        # where the model is when not the provider's own, and what a gateway in front of it wants
        "base_url": "" if on_gateway else str(config.get("baseUrl") or ""),
        # the gateway takes the job's own key and no headers of another endpoint
        "headers": {} if on_gateway else _headers_setting(config.get("headers")),
        # Zero is a choice -- "do not show the model the earlier turns" -- and `or`
        # read it as absent, so the one setting that turns the context off was the
        # one setting that could not be made. The backend keeps the same rule: only
        # a negative number falls back to the default.
        "context_turns": _int_setting(config.get("contextTurns"), 20),
        "sources": sources,
        # on unless the job says otherwise: a review that cannot see the code cannot tell a bug
        # from a bad answer, and telling them apart is the point
        "read_source_code": True if read_code is None else bool(read_code),
        "source_location": str(config.get("sourceLocation") or ""),
        "source_chars": int(config.get("sourceChars") or DEFAULT_SOURCE_CHARS),
    }


def _int_setting(raw: Any, default: int) -> int:
    """A number off the job's configuration, where absent means the default and 0 means 0."""
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return default
    return default if value < 0 else value


def _headers_setting(raw: Any) -> dict[str, str]:
    """The job's extra headers: a JSON object as text, or already an object; anything else is none."""
    if isinstance(raw, str):
        if not raw.strip():
            return {}
        try:
            raw = json.loads(raw)
        except ValueError:
            log.warning("the job's headers are not a JSON object; sending none")
            return {}
    if not isinstance(raw, dict):
        return {}
    return {str(k): str(v) for k, v in raw.items() if str(k).strip()}


def _code_location(
    session: Any,
    host: str,
    project_id: int,
    deployment_id: int,
    settings: dict[str, Any],
) -> CodeLocation:
    """Where the agent's code is: the job's override when set, else what the deployment says."""
    override = CodeLocation._from_override(settings.get("source_location") or "")
    view: dict[str, Any] = {}
    try:
        response = session.get(_serving(host, project_id, deployment_id), timeout=60)
        response.raise_for_status()
        view = response.json() or {}
    except Exception:  # noqa: BLE001 -- the code is a help; a review without it still reviews
        log.exception(
            "could not read deployment %s; its code location is unknown", deployment_id
        )
    described = CodeLocation._from_serving(view)
    if override._known():
        # the entry script is still the deployment's, unless the override names a file itself
        override.script_file = override.script_file or described.script_file
        return override
    return described


#: Output budget of an analysis call, grown further when a model runs out of it.
ANALYSIS_MAX_TOKENS = 8_000


def _completer_from(
    settings: dict[str, Any],
) -> tuple[Callable[[str], str] | None, str]:
    """The model call, or why there is none. A missing key is a reason, not an exception."""
    config = JudgeConfig(
        provider=settings["provider"],
        model=settings["model"],
        reasoning_effort=settings["reasoning_effort"],
        api_key_env=settings["api_key_env"],
        base_url=settings.get("base_url", ""),
        headers=dict(settings.get("headers") or {}),
        # A triage answers with findings and patches, against a prompt carrying the
        # agent's source; a reasoning model thinks inside the same budget. The judge
        # default of 1,500 ran out before the JSON was finished.
        max_tokens=ANALYSIS_MAX_TOKENS,
    )
    if config.provider == "custom" and not config.base_url:
        return (
            None,
            "an OpenAI-compatible provider needs a base URL; set one on the job",
        )
    if config.provider == HOPSWORKS and _gateway_unusable():
        return (
            None,
            f"the project's LLM gateway cannot be used: {_gateway_unusable()}",
        )
    key = _api_key_for(config)
    if not key and config.api_key_env:
        # For every provider, custom included, as the evaluation job does: a
        # custom endpoint may be keyless only by naming no variable. One that
        # names a variable that is not set was called without a key, and every
        # call failed at the endpoint with nothing here to say why.
        return (
            None,
            f"the job names {config.api_key_env} for its key and it is not set; "
            "set it in your account's environment variables, or clear the job's "
            "API key environment variable",
        )
    # A custom provider is somebody's own endpoint -- a vLLM, an internal
    # gateway, a model server on the cluster -- and those commonly want no
    # credential at all. Demanding one made them unusable: there is no secret to
    # put in the variable, and the job refused to run without it.
    if not key and config.provider != "custom":
        return (
            None,
            f"no API key: set {_api_key_source(config)} on the job's environment",
        )
    return _completer_for(config, key), ""


def _ms(value: Any) -> float:
    """An epoch-millisecond reading of whatever the API sent for a timestamp."""
    if value is None or value == "":
        return 0.0
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return 0.0
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp() * 1000


TRACE_SOURCE_PREFIX = "feedback:trace:"


def _trace_of(run: dict[str, Any]) -> str:
    """The one trace a run was asked to review, or empty for a window."""
    source = str(run.get("sampleSource") or "")
    return (
        source[len(TRACE_SOURCE_PREFIX) :]
        if source.startswith(TRACE_SOURCE_PREFIX)
        else ""
    )


def _feedback_in_window(
    session: Any, otel_base: str, from_ms: float, to_ms: float, trace_id: str = ""
) -> list[dict[str, Any]]:
    """Every verdict that needs attention in (from, to], oldest first -- or every verdict.

    on one trace, whenever given, when a reviewer asked for that trace again.

    "negative" to the server means everything that is not an endorsement, so a
    false alarm is included: those are often a mislabelled negative, and the
    model's reading of them is worth having.
    """
    rows: list[dict[str, Any]] = []
    offset = 0
    while True:
        params: dict[str, Any] = {
            "verdict": "negative",
            "limit": PAGE,
            "offset": offset,
        }
        if trace_id:
            params["traceId"] = trace_id
        else:
            params["from"] = str(int(from_ms))
            params["to"] = str(int(to_ms))
        response = session.get(f"{otel_base}/feedback", params=params, timeout=60)
        response.raise_for_status()
        page = response.json() or {}
        items = page.get("items") or []
        rows.extend(items)
        offset += len(items)
        if not items or offset >= int(page.get("count") or 0):
            break
    rows.sort(key=lambda r: (_ms(r.get("createdAt")), str(r.get("feedbackId") or "")))
    return rows


def _existing_clusters(session: Any, otel_base: str) -> list[Cluster]:
    """The deployment's clusters as the backend has them; none when they cannot be read,.

    because a review that cannot see its clusters still reviews, it just files under new ones.
    """
    try:
        response = session.get(f"{otel_base}/feedback/clusters", timeout=60)
        response.raise_for_status()
        body = response.json() or []
        items = body if isinstance(body, list) else body.get("items") or []
        return [_from_api(item) for item in items]
    except Exception:  # noqa: BLE001 -- clustering is a help, not a requirement
        log.exception(
            "could not read existing clusters; new ones will be made where needed"
        )
        return []


def _review_feedback(
    session: Any,
    client: Any,
    otel_base: str,
    run: dict[str, Any],
    settings: dict[str, Any],
    complete: Callable[[str], str] | None,
    no_model_reason: str = "",
    clusters: Sequence[Cluster] = (),
    source: SourceBundle | None = None,
) -> tuple[list[dict[str, Any]], float | None]:
    """Triage the run's window. Returns the rows to write and, when the budget cut the.

    window short, the timestamp the next run should start from.
    """
    from_ms = _ms(run.get("sampleFrom"))
    to_ms = _ms(run.get("sampleTo")) or datetime.now(tz=timezone.utc).timestamp() * 1000
    budget = min(_run_trials(run, 0) or MAX_BUDGET, MAX_BUDGET)

    trace_id = _trace_of(run)
    pending = _feedback_in_window(session, otel_base, from_ms, to_ms, trace_id)
    if not pending:
        if trace_id:
            log.info("no feedback needing attention on trace %s", trace_id)
        else:
            log.info("no feedback to review between %s and %s", from_ms, to_ms)
        return [], None
    chosen = pending[:budget]
    if len(chosen) < len(pending):
        # Finish the millisecond the cut landed in. The cursor the next run
        # starts from is a time and the next window excludes it, so a cut
        # between two rows written in the same millisecond dropped the rest of
        # them for ever -- and that is not rare traffic: the detectors file
        # their findings under the trace's own timestamp, so one trace with
        # three findings is three rows sharing one. Reviewing a few past the
        # budget is the smaller cost, and it is bounded by the group.
        edge = _ms(chosen[-1].get("createdAt"))
        while (
            len(chosen) < len(pending)
            and _ms(pending[len(chosen)].get("createdAt")) == edge
        ):
            chosen.append(pending[len(chosen)])
    if len(chosen) < len(pending):
        log.warning(
            "%d verdicts in the window, reviewing the oldest %d; the rest wait for the next run",
            len(pending),
            len(chosen),
        )
    else:
        log.info("reviewing %d verdicts", len(chosen))

    rows: list[dict[str, Any]] = []
    sessions: dict[str, list[dict[str, Any]]] = {}
    signatures = _known_signatures(clusters)
    for feedback in chosen:
        rows.append(
            _review_one(
                session,
                client,
                otel_base,
                run,
                settings,
                complete,
                no_model_reason,
                feedback,
                sessions,
                signatures,
                source,
            )
        )
        # Offered to the triages after it in this run, first. Only the clusters of
        # earlier runs were, so the same failure triaged twice in one run -- an
        # agent crashing on every turn -- was named twice in slightly different
        # words and became two clusters that a reviewer had to merge by hand.
        signature = str(rows[-1].get("failure_signature") or "").strip()
        if signature and signature not in signatures:
            signatures = [signature, *signatures][:KNOWN_SIGNATURES_LIMIT]

    processed_through = (
        _ms(chosen[-1].get("createdAt")) if len(chosen) < len(pending) else None
    )
    return rows, processed_through


def _review_one(
    session: Any,
    client: Any,
    otel_base: str,
    run: dict[str, Any],
    settings: dict[str, Any],
    complete: Callable[[str], str] | None,
    no_model_reason: str,
    feedback: dict[str, Any],
    sessions: dict[str, list[dict[str, Any]]],
    signatures: Sequence[str] = (),
    source: SourceBundle | None = None,
) -> dict[str, Any]:
    provenance = {
        "run_id": str(run["runId"]),
        "provider": settings["provider"],
        "model": settings["model"],
    }
    if complete is None:
        return _triage_row(feedback, None, error=no_model_reason, **provenance)
    trace_id = str(feedback.get("traceId") or "")
    try:
        detail = session.get(f"{otel_base}/traces/{trace_id}", timeout=60).json()
        trace = client._fetch_trace(trace_id)
    except Exception as err:  # noqa: BLE001 -- one unreadable trace is one row that says so
        log.exception("could not read trace %s", trace_id)
        return _triage_row(
            feedback, None, error=f"could not read trace: {err}", **provenance
        )
    question, answer = _question_and_answer(detail)
    earlier = _conversation_before(
        session,
        otel_base,
        str(feedback.get("sessionId") or ""),
        _started_ns({}, detail),
        sessions,
    )
    tool_calls, tool_results = _tool_calls_text(trace)
    source_files: list[tuple[str, str]] = []
    if source:
        # the files this trace has a reason to be read against: what it called, and the words
        # of the failure (a detector's error message, a reviewer's note)
        source_files = _relevant_files(
            source,
            tool_names=list((trace or {}).get("tool_names") or []),
            clues=[
                str(feedback.get("note") or ""),
                str(feedback.get("expectedToolBehavior") or ""),
            ],
            budget_chars=int(settings.get("source_chars") or DEFAULT_SOURCE_CHARS),
        )
        # Which files the model was shown, and which were cut: when a triage cites
        # no code, this says whether it looked and found nothing or never saw it.
        shown = {path for path, _ in source_files}
        log.info(
            "trace %s: showing %s; clipped %s; not shown %s",
            feedback.get("traceId"),
            ", ".join(
                path for path, text in source_files if "[clipped" not in text[-60:]
            )
            or "nothing",
            ", ".join(path for path, text in source_files if "[clipped" in text[-60:])
            or "nothing",
            ", ".join(
                sorted(p for p in source.files if p not in shown and p.endswith(".py"))
            )[:500]
            or "nothing",
        )
    result, why = _triage(
        complete,
        TriageInput(
            feedback=feedback,
            question=question,
            answer=answer,
            earlier_turns=earlier,
            tool_calls=tool_calls,
            tool_results=tool_results,
            known_signatures=signatures,
            source_files=source_files,
            source_origin=source.origin if source else "",
        ),
        context_turns=settings["context_turns"],
    )
    return _triage_row(feedback, result, error=why, **provenance)


def _write_clusters(feature_store: Any, clusters: Sequence[Cluster]) -> None:
    """Upsert the clusters that changed.

    The online table keys on cluster_id, so a cluster written again replaces its row.
    """
    if not clusters:
        return
    import pandas as pd  # noqa: PLC0415

    now = datetime.now(tz=timezone.utc)
    group = feature_store.get_feature_group(CLUSTERS_FG, 1)
    if group is None:
        raise RuntimeError(
            f"feature group {CLUSTERS_FG} v1 does not exist in this project's feature store; "
            "Hopsworks provisions it when a review job is started -- check the server log for why "
            "that failed, then run the review again"
        )
    frame = pd.DataFrame([c._to_row(now) for c in clusters])
    # Over SQL, not through the feature group's Kafka topic: only a data owner
    # may produce to that, and a data scientist starts reviews too.
    _write_online(feature_store, group, _match_schema(group, frame))
    log.info("wrote %d clusters to %s", len(clusters), CLUSTERS_FG)


def _write_triage(feature_store: Any, rows: Sequence[dict[str, Any]]) -> None:
    if not rows:
        return
    import pandas as pd  # noqa: PLC0415 -- only a job that has rows pays for pandas

    group = feature_store.get_feature_group(TRIAGE_FG, 1)
    if group is None:
        # The backend creates this when a review is started; a missing group means that step
        # failed, and its reason is in the server log, not here. Said plainly rather than left
        # as an attribute error on None.
        raise RuntimeError(
            f"feature group {TRIAGE_FG} v1 does not exist in this project's feature store; "
            "Hopsworks provisions it when a review job is started -- check the server log for "
            "why that failed, then run the review again"
        )
    # Over SQL, as for the clusters above.
    _write_online(feature_store, group, _match_schema(group, pd.DataFrame(list(rows))))
    log.info("wrote %d rows to %s", len(rows), TRIAGE_FG)


def _execute(run_id: str, session: Any, base: str, project: Any, host: str) -> bool:
    def report(
        status: str, error: str | None = None, processed_through: float | None = None
    ) -> None:
        params: dict[str, Any] = {"status": status}
        if error:
            # Trimmed: it travels as a query parameter and the column holds 1000
            # characters, so a stack trace in the message made the one request that
            # says the run failed fail itself.
            params["errorMessage"] = _short(error)
        if processed_through is not None:
            # the window closes where the budget ran out, so the next run picks up the rest
            params["processedThrough"] = str(int(processed_through))
        try:
            answer = session.put(
                f"{base}/runs/{run_id}/status", params=params, timeout=30
            )
            # As in run_job: unchecked, a refusal of the request that closes
            # the run leaves the row RUNNING with nothing saying why.
            if answer.status_code >= 400:
                log.error(
                    "reporting status %s was refused: %s %s",
                    status,
                    answer.status_code,
                    (answer.text or "")[:300],
                )
        except Exception:  # noqa: BLE001 -- never mask the real failure
            log.exception("could not report status %s", status)

    try:
        run = session.get(f"{base}/runs/{run_id}", timeout=60).json()
        if run.get("runType") != "FEEDBACK_REVIEW":
            report(
                "FAILED",
                f"run {run_id} is a {run.get('runType')} run, not a feedback review",
            )
            return False
        job, unreadable = _read_job(session, host, project.id, run.get("jobName"))
        if unreadable:
            # The defaults are another provider's: reviewing with them would send
            # the feedback, and the agent's code, somewhere the job was not told to.
            report("FAILED", unreadable)
            return False
        settings = _review_settings(job)
        mismatch = _launch_mismatch(settings)
        if mismatch:
            report("FAILED", mismatch)
            return False
        complete, reason = _completer_from(settings)
        if complete is None:
            # Not a review. Every row would be ungradable, and a SUCCEEDED run moves the
            # watermark past the window -- so the feedback nobody reviewed would never be
            # offered again. The run fails with the reason on it instead.
            report("FAILED", reason or "no usable judge model for the review")
            return False
        deployment_id = int(run["deploymentId"])
        client = HopsworksAgentClient(
            session=session,
            api_base=host,
            project_id=project.id,
            project_name=project.name,
            deployment_id=deployment_id,
            # set when the deployment scales to zero: the route that wakes it
            agent_url=run.get("agentUrl"),
            agent_host=run.get("agentHost"),
        )
        otel_base = _otel(host, project.id, deployment_id)
        clusters = _existing_clusters(session, otel_base)
        log.info("sources for this run: %s", ", ".join(settings["sources"]))
        source: SourceBundle | None = None
        if settings["read_source_code"]:
            location = _code_location(
                session, host, project.id, deployment_id, settings
            )
            source = _load_agent_source(location, dataset_api=_dataset_api(project))
            if not source:
                log.warning(
                    "reviewing without the agent's source code (%s)",
                    source.origin or "location unknown",
                )
        rows, processed_through = _review_feedback(
            session,
            client,
            otel_base,
            run,
            settings,
            complete,
            reason,
            clusters,
            source,
        )
        changed = _assign_clusters(rows, clusters)
        # Re-read immediately before writing: a review run takes minutes, and whole rows go
        # back, so a dismiss, promotion or rename made while it was going was undone by it.
        changed = _merge_decisions(changed, _existing_clusters(session, otel_base))
        feature_store = project.get_feature_store()
        # Clusters first, and not the other way round. Either write can fail -- a full
        # tablespace is how we found this -- and the run then fails without moving the
        # watermark, so the next one sees the same feedback again. A cluster written
        # without its members is refilled by that run, because the members are filed by
        # signature and land in the same cluster. A triage row written with a cluster_id
        # that was never created is not: the re-triage gets a new run id, so a new row,
        # and the orphan stays pointing at nothing for good.
        _write_clusters(feature_store, changed)
        _write_triage(feature_store, rows)
        if rows and all(row.get("ungradable") for row in rows):
            # Every model call failed -- an expired key, an exhausted quota, a
            # provider outage. Reported SUCCEEDED this moved the watermark to
            # the end of the window, so the feedback nobody managed to analyse
            # was never offered to another run. The rows are written either way:
            # they say what the provider answered, which is the diagnosis.
            reasons = {str(row.get("error") or "").strip() for row in rows}
            report(
                "FAILED",
                "nothing in this window could be analysed ("
                + "; ".join(sorted(r for r in reasons if r)[:3])
                + f"); {len(rows)} verdicts are waiting for the next run",
            )
            return False
        report("SUCCEEDED", processed_through=processed_through)
        return True
    except Exception as err:  # noqa: BLE001 -- the row must say what happened
        log.exception("review run %s failed", run_id)
        report("FAILED", str(err))
        return False


def _dataset_api(project: Any) -> Any:
    try:
        return project.get_dataset_api()
    except Exception:  # noqa: BLE001 -- only needed for a HopsFS code path
        return None


@public
def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True, action="append", dest="run_ids")
    # The scheduler appends "-start_time <fire time>" to every scheduled execution's arguments.
    # This job reads its window off its run rows, not that flag, so it is tolerated and ignored
    # rather than refused -- a refusal here is a scheduled job that never runs.
    args, ignored = parser.parse_known_args()
    if ignored:
        logging.getLogger(__name__).info(
            "ignoring arguments this job does not read: %s", " ".join(ignored)
        )
    logging.basicConfig(level=logging.INFO)

    import hopsworks  # noqa: PLC0415 -- only inside a job

    project = hopsworks.login()
    host = os.environ.get("HOPSWORKS_HOST") or os.environ["REST_ENDPOINT"]
    session = _hopsworks_session()
    base = _api(host, project.id)
    outcomes = [
        _execute(run_id, session, base, project, host) for run_id in args.run_ids
    ]
    failed = outcomes.count(False)
    if failed:
        log.error("%d of %d review runs failed", failed, len(outcomes))
        raise SystemExit(1)


if __name__ == "__main__":
    main()
