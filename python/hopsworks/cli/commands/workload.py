"""``hops workload``: the project's Jupyter servers, terminals, Ray sessions and Airflow DAGs of every member.

The project owner frees the project's compute with these: ``hops session stop`` ends only the
caller's own terminal. Hopsworks answers the owner only (``GET /project/{id}/workloads``, error 150139 for
anyone else). A stopped Jupyter server, terminal or Ray session is started again by its member; a stopped DAG is
paused, and ``hops workload resume dag <id>`` unpauses it.
"""

from __future__ import annotations

import click
from hopsworks.cli import output, session
from hopsworks_common import client


# RESTCodes.ProjectErrorCode: the caller is not the project's owner.
_OWNER_ONLY = 150139
# RESTCodes.ProjectErrorCode: the workload is not one of this project's.
_NOT_IN_PROJECT = 150140

_KINDS = ("jupyter", "terminal", "ray", "dag")


def _refusal(exc: Exception, what: str) -> click.ClickException:
    code = getattr(exc, "error_code", None)
    if code == _OWNER_ONLY:
        return click.ClickException(f"Only the project's owner can {what}.")
    if code == _NOT_IN_PROJECT:
        return click.ClickException("No such workload in this project: run `hops workload list`.")
    return click.ClickException(f"Could not {what}: {exc}")


def _read(project_id: int) -> dict:
    return client._get_instance()._send_request("GET", ["project", project_id, "workloads"]) or {}


def rows(workloads: dict) -> list[dict]:
    """One row per running workload: kind, ref (what `stop` takes), member and state."""
    out: list[dict] = []
    for j in workloads.get("jupyter") or []:
        out.append({"kind": "jupyter", "ref": j["username"], "member": j["username"], "state": "draining" if j.get("draining") else "running"})
    for t in workloads.get("terminals") or []:
        out.append({"kind": "terminal", "ref": t["username"], "member": t["username"], "state": "running"})
    for r in workloads.get("ray") or []:
        out.append({"kind": "ray", "ref": r["applicationId"], "member": r.get("username") or "-", "state": "running"})
    for d in workloads.get("dags") or []:
        paused = d.get("paused")
        state = "paused" if paused else "unknown" if paused is None else "active"
        runs = d.get("activeRuns") or 0
        out.append({"kind": "dag", "ref": d["dagId"], "member": "-", "state": f"{state}, {runs} run{'s' if runs != 1 else ''} going"})
    return out


@click.group("workload")
def workload_group() -> None:
    """Members' Jupyter, terminals, Ray and DAGs (owner only).

    `hops session stop` ends only your own terminal.
    """


@workload_group.command("list")
@click.pass_context
def workload_list(ctx: click.Context) -> None:
    """List what runs in the project for every member.

    REF is what `hops workload stop` takes. Jobs, apps and deployments are listed by their own commands.

    \f
    Args:
        ctx: Click context.
    """
    project_id = session.get_project(ctx).id
    try:
        workloads = _read(project_id)
    except Exception as exc:  # noqa: BLE001 - SDK raises a mix of types
        raise _refusal(exc, "list the members' workloads") from exc
    found = rows(workloads)
    airflow = workloads.get("dagsAvailable") is not False
    if output.JSON_MODE:
        output.print_json({"workloads": found, "dagsAvailable": airflow})
        return
    if not airflow:
        output.warn("Airflow did not answer: its DAGs are not listed.")
    if not found:
        output.info("Nothing runs: no Jupyter server, terminal, Ray session or active DAG.")
        return
    output.print_table(["KIND", "REF", "MEMBER", "STATE"], [[r["kind"], r["ref"], r["member"], r["state"]] for r in found])


@workload_group.command("stop")
@click.argument("kind", type=click.Choice(_KINDS))
@click.argument("ref")
@click.pass_context
def workload_stop(ctx: click.Context, kind: str, ref: str) -> None:
    """Stop one workload, or pause a DAG.

    REF is a member's username for jupyter and terminal, a Ray session's id, or a DAG's id; a paused DAG's running
    runs end too. Nothing is deleted. The member starts their server, terminal or session again; `hops workload resume dag REF`
    unpauses a DAG.

    \f
    Args:
        ctx: Click context.
        kind: jupyter, terminal, ray or dag.
        ref: The workload's REF from `hops workload list`.
    """
    project_id = session.get_project(ctx).id
    try:
        client._get_instance()._send_request("POST", ["project", project_id, "workloads", kind, ref, "stop"])
    except Exception as exc:  # noqa: BLE001 - SDK raises a mix of types
        raise _refusal(exc, f"stop {kind} {ref}") from exc
    output.success("✓ %s %s %s", "Paused" if kind == "dag" else "Stopped", kind, ref)


@workload_group.command("resume")
@click.argument("kind", type=click.Choice(["dag"]))
@click.argument("ref")
@click.pass_context
def workload_resume(ctx: click.Context, kind: str, ref: str) -> None:
    """Unpause a DAG that `hops workload stop dag` paused.

    \f
    Args:
        ctx: Click context.
        kind: dag.
        ref: The DAG's id.
    """
    project_id = session.get_project(ctx).id
    try:
        client._get_instance()._send_request("POST", ["project", project_id, "workloads", kind, ref, "resume"])
    except Exception as exc:  # noqa: BLE001 - SDK raises a mix of types
        raise _refusal(exc, f"resume {kind} {ref}") from exc
    output.success("✓ Resumed dag %s", ref)
