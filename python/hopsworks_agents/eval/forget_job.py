"""The job that deletes what deleted agent deployments left in the offline store.

Hopsworks deletes a deployment's rows from the online tables itself when the
deployment is deleted. The offline (Delta) copies are files on HopsFS that only
a job can rewrite, so the deleted deployments are filed and this job is started
for them once a day:

    python -m hopsworks_agents.eval.forget_job --deployment-ids 3,4 \
        --feature-groups otel_spans:812,agent_memory_messages:815 \
        --run-ids-file /Projects/demo/Resources/agent_platform_jobs/agent_offline_cleanup_runs.txt

Hopsworks names the feature groups to clean, each with its id, and names only
those it created.
A feature group with one of these names is not always one Hopsworks created:
a project can have made its own ``otel_spans`` before the names were reserved,
and this job must not delete from that one.
So a feature group is cleaned only while the one of that name still has the id
Hopsworks gave.

Most projects have nothing offline: the agent tables are written online, and a
Delta copy exists only for a deployment that traces with
``OTEL_TRACING_STORAGE=both`` or whose memory was exported. A feature group
with no Delta table is skipped.

An evaluator result names its run and nothing else, so the deployment it was for
is known only through the run.
Hopsworks files a deleted deployment's runs before it deletes their online rows,
and hands them over in the file `--run-ids-file` names, one run a line.
The runs the offline trials and run metrics name for the deployment are added to
those, but they are not relied on: the results can be all that was ever written
offline.

The job can be run again for the same deployments. It exits with an error when
any feature group could not be cleaned, which is what makes Hopsworks start it
again the next day.
"""

from __future__ import annotations

import argparse
import logging
import os
import tempfile
from typing import Any

from hopsworks_apigen import public


log = logging.getLogger(__name__)

# Partitioned by the deployment: its rows are whole partitions.
DEPLOYMENT_FGS = (
    "otel_spans",
    "otel_span_attributes",
    "otel_events",
    "otel_event_attributes",
    "otel_trace_metrics",
    "otel_llm_metrics",
    "otel_tool_metrics",
    "agent_trace_features",
    "agent_trace_feedback",
    "agent_feedback_triage",
    "agent_feedback_clusters",
    "agent_conversation_subjects",
    "agent_memory_messages",
    "agent_memory_conversations",
    "agent_memory_facts",
)
# Partitioned by the evaluation run. The first two name the deployment in a
# column; a result names only its run.
RUN_FGS_WITH_DEPLOYMENT = ("agent_eval_run_metrics", "agent_eval_trials")
RUN_RESULTS_FG = "agent_eval_evaluator_results"


def _delta_table(feature_group: Any) -> Any:
    """The feature group's Delta table, or None when it has none."""
    from hsfs.core.feature_group_engine import FeatureGroupEngine

    engine = FeatureGroupEngine._delta_engine_for(feature_group)
    return engine._delta_rs_table() if engine is not None else None


def _owned(feature_store: Any, name: str, allowed: dict[str, int]) -> Any:
    """The feature group of this name, if it is the one Hopsworks named.

    None when Hopsworks did not name it, or when the project has none.

    Raises:
        RuntimeError: If the feature group of that name is not the one Hopsworks named: it was replaced since, and is not to be deleted from.
    """
    if name not in allowed:
        return None
    feature_group = feature_store.get_feature_group(name, 1)
    if feature_group is None:
        return None
    if feature_group.id != allowed[name]:
        raise RuntimeError(
            f"feature group {name} has id {feature_group.id}, not the {allowed[name]} "
            "Hopsworks created; leaving it alone"
        )
    return feature_group


def _key_columns(feature_group: Any) -> list[str]:
    """The columns an offline delete matches on."""
    columns = list(feature_group.primary_key)
    if feature_group.event_time:
        columns.append(feature_group.event_time)
    columns.extend(feature_group.partition_key or [])
    return list(dict.fromkeys(columns))


def _remove(feature_group: Any, rows: Any) -> int:
    """Delete `rows`, the keys of rows read from the Delta table, from it."""
    if rows.num_rows:
        feature_group.remove_rows(rows, storage="offline")
    return rows.num_rows


def _forget_partitions(
    feature_store: Any, name: str, deployment_id: int, allowed: dict[str, int]
) -> int:
    """Delete a deployment's partition of one feature group. Returns the rows deleted."""
    feature_group = _owned(feature_store, name, allowed)
    table = _delta_table(feature_group) if feature_group is not None else None
    if table is None:
        return 0
    # A partition value is compared as text, for the bigint and the string
    # deployment_id columns alike.
    rows = table.to_pyarrow_table(
        partitions=[("deployment_id", "=", str(deployment_id))],
        columns=_key_columns(feature_group),
    )
    return _remove(feature_group, rows)


def _forget_runs(
    feature_store: Any,
    deployment_id: int,
    allowed: dict[str, int],
    filed_runs: frozenset[str] = frozenset(),
) -> int:
    """Delete the results of the deployment's evaluation runs. Returns the rows deleted.

    A result is found through its run.
    The runs are those Hopsworks filed, `filed_runs`, and those the trials and the run metrics name for the deployment.
    The results go first: were the job to stop after the trials were deleted, the next run could no longer tell which of the results they named to delete.
    """
    found = []
    run_ids: set[str] = set(filed_runs)
    for name in RUN_FGS_WITH_DEPLOYMENT:
        feature_group = _owned(feature_store, name, allowed)
        table = _delta_table(feature_group) if feature_group is not None else None
        if table is None:
            continue
        rows = table.to_pyarrow_table(
            columns=_key_columns(feature_group),
            filters=[("deployment_id", "=", deployment_id)],
        )
        run_ids.update(rows.column("run_id").to_pylist())
        found.append((feature_group, rows))

    deleted = 0
    results = _owned(feature_store, RUN_RESULTS_FG, allowed) if run_ids else None
    table = _delta_table(results) if results is not None else None
    if table is not None:
        deleted += _remove(
            results,
            table.to_pyarrow_table(
                partitions=[("run_id", "in", sorted(run_ids))],
                columns=_key_columns(results),
            ),
        )
    for feature_group, rows in found:
        deleted += _remove(feature_group, rows)
    return deleted


def _forget_deployment(
    feature_store: Any,
    deployment_id: int,
    allowed: dict[str, int],
    filed_runs: frozenset[str] = frozenset(),
) -> list[str]:
    """Delete one deployment's offline rows. Returns what could not be cleaned."""
    failed = []
    for what in (
        *(n for n in DEPLOYMENT_FGS if n in allowed),
        "the evaluation results",
    ):
        try:
            if what in DEPLOYMENT_FGS:
                deleted = _forget_partitions(
                    feature_store, what, deployment_id, allowed
                )
            else:
                deleted = _forget_runs(
                    feature_store, deployment_id, allowed, filed_runs
                )
        except Exception:  # noqa: BLE001 — one table must not keep the rest
            log.exception("Could not delete deployment %s from %s", deployment_id, what)
            failed.append(f"{what} of deployment {deployment_id}")
            continue
        if deleted:
            log.info(
                "Deleted %d offline rows of deployment %s from %s",
                deleted,
                deployment_id,
                what,
            )
    return failed


def _forget(
    feature_store: Any,
    deployment_ids: list[int],
    feature_groups: dict[str, int],
    filed_runs: frozenset[str] = frozenset(),
) -> list[str]:
    """Delete the deployments' offline rows from the named feature groups.

    `filed_runs` are the evaluation runs Hopsworks filed for these deployments.

    Returns what could not be cleaned.
    """
    allowed = feature_groups
    failed = []
    for deployment_id in deployment_ids:
        failed.extend(
            _forget_deployment(feature_store, deployment_id, allowed, filed_runs)
        )
    return failed


def _read_run_ids(text: str) -> frozenset[str]:
    """The run ids in a file of one run a line."""
    return frozenset(line.strip() for line in text.splitlines() if line.strip())


def _filed_runs(project: Any, path: str | None) -> frozenset[str]:
    """The evaluation runs Hopsworks filed, read from the file at `path` in the project."""
    if not path:
        return frozenset()
    with tempfile.TemporaryDirectory() as directory:
        local = project.get_dataset_api().download(
            path, local_path=os.path.join(directory, "runs.txt"), overwrite=True
        )
        with open(local, encoding="utf-8") as runs:
            return _read_run_ids(runs.read())


def _feature_groups(value: str) -> dict[str, int]:
    try:
        pairs = [part.rsplit(":", 1) for part in value.split(",") if part.strip()]
        return {name.strip(): int(fg_id) for name, fg_id in pairs}
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"expected name:id pairs separated by commas, got {value!r}"
        ) from None


def _deployment_ids(value: str) -> list[int]:
    try:
        ids = [int(part) for part in value.split(",") if part.strip()]
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"expected deployment ids separated by commas, got {value!r}"
        ) from None
    if not ids:
        raise argparse.ArgumentTypeError("expected at least one deployment id")
    return ids


@public
def main() -> None:
    """Delete the offline rows of the deleted deployments named by `--deployment-ids`.

    Only the feature groups named by `--feature-groups` are cleaned.

    Raises:
        SystemExit: If a feature group could not be cleaned, so that the job fails.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--deployment-ids",
        type=_deployment_ids,
        required=True,
        help="ids of deleted agent deployments, separated by commas",
    )
    parser.add_argument(
        "--feature-groups",
        type=_feature_groups,
        required=True,
        help="the agent feature groups Hopsworks created in the project, as name:id "
        "pairs separated by commas; no other is touched",
    )
    parser.add_argument(
        "--run-ids-file",
        help="path in the project of a file listing the evaluation runs of the "
        "deployments, one a line; their results are deleted",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO)
    import hopsworks

    project = hopsworks.login()
    failed = _forget(
        project.get_feature_store(),
        args.deployment_ids,
        args.feature_groups,
        _filed_runs(project, args.run_ids_file),
    )
    if failed:
        raise SystemExit("Could not delete the offline rows of: " + ", ".join(failed))


if __name__ == "__main__":
    main()
