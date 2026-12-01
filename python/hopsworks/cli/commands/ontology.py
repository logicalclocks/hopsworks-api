"""``hops ontology``: ask an ``ontology`` factory system questions about its data, confirm the metrics it drafts, check it can answer, find its ontology graph, and restore an earlier generation of it.

Every command reaches the system's app through the Hopsworks app proxy with a proxy token, which only a Data owner or Data scientist can mint, and only on a cluster with ``hopsable_proxy_enabled``.
Only ``checkpoint`` also serves a member who cannot mint one, from the project's copy of the graph.
The app is named after the system's slug.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import click
from hopsworks.cli import output, session
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.core import ontology_api


if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator


@click.group("ontology")
def ontology_group() -> None:
    """Ontology systems: ask questions about the data in plain language, confirm drafted metrics, check readiness, find and restore the ontology graph."""


def _shown(events: Iterable[dict[str, Any]]) -> Iterator[dict[str, Any]]:
    for event in events:
        if event.get("type") == "step":
            output.info("  %s", ontology_api._step_line(event))
        yield event


def _cell(value: Any) -> str:
    return "" if value is None else str(value)


def _print_answer(answer: dict[str, Any], slug: str) -> None:
    if output.JSON_MODE:
        output.print_json(answer)
        return
    click.echo(answer["answer"] or "(no answer text)")
    if answer.get("semantic_query"):
        click.echo("")
        for line in _semantic_lines(answer["semantic_query"]):
            click.echo(line)
    _print_rows(answer)
    if answer.get("draft"):
        click.echo("")
        for line in _draft_lines(answer["draft"], slug):
            click.echo(line)
    if answer.get("sources"):
        click.echo("\nSources:")
        for line in _source_lines(answer["sources"]):
            click.echo("  " + line)


def _print_rows(answer: dict[str, Any]) -> None:
    if answer["sql"]:
        click.echo("\nSQL:\n" + answer["sql"])
    rows = answer["rows"]
    if rows:
        headers = list(dict.fromkeys(key for row in rows for key in row))
        click.echo("")
        output.print_table(
            headers, [[_cell(row.get(h)) for h in headers] for row in rows]
        )
    if answer["truncated"]:
        click.echo(f"(the first {len(rows)} of {answer['row_count']} rows)")


def _semantic_lines(semantic: dict[str, Any]) -> list[str]:
    """What the answer asked of the system's semantic project, one part of the request per line."""
    lines = [
        f"Semantic query ({semantic.get('kind')}) on {semantic.get('project')}, "
        f"build {semantic.get('build')}:"
    ]
    request = semantic.get("request") or {}
    parts = [
        ("saved query", semantic.get("saved_query")),
        ("metrics", ", ".join(request.get("metrics") or [])),
        ("group by", ", ".join(request.get("group_by") or [])),
        (
            "filters",
            "; ".join(
                f"{f.get('group_by')} {f.get('op')} {f.get('value')}"
                for f in request.get("filters") or []
            ),
        ),
        ("where", "; ".join(request.get("where") or [])),
        (
            "having",
            "; ".join(
                f"{h.get('metric')} {h.get('op')} {h.get('value')}"
                for h in request.get("having") or []
            ),
        ),
        ("time range", _time_range(request.get("time_range"))),
        ("order by", ", ".join(request.get("order_by") or [])),
        ("limit", request.get("limit")),
        ("rows", None if request.get("apply_group_by", True) else "every row"),
        ("missing", semantic.get("missing")),
    ]
    lines += [f"  {label}: {value}" for label, value in parts if value]
    return lines


def _time_range(bounds: dict[str, Any] | None) -> str | None:
    if not bounds:
        return None
    return f"{bounds.get('start') or 'the start'} to {bounds.get('end') or 'the end'}"


def _draft_lines(draft: dict[str, Any], slug: str) -> list[str]:
    """A drafted metric in words and as YAML, and what to do next by its state."""
    lines = [
        f"Drafted metric {draft.get('label') or draft.get('name')} ({draft.get('name')}): {draft.get('state')}",
        f"  {draft.get('words')}",
    ]
    lines += [f"    {line}" for line in str(draft.get("definition") or "").splitlines()]
    state = draft.get("state")
    if state == "pending_confirmation":
        lines.append(
            f"Confirm it: hops ontology draft confirm {slug} {draft.get('id')} --hash {draft.get('hash')}"
        )
    elif state == "pending_promotion":
        lines.append(
            f"Build {draft.get('build_id')} holds it; the semantic project serves only a build a Data owner promotes."
        )
    elif state == "failed":
        lines.append(f"The semantic layer refused it: {draft.get('message')}")
    return lines


def _source_lines(sources: dict[str, Any]) -> list[str]:
    """The answer's sources record in plain lines."""
    lines = [
        f"ontology generation: {sources.get('ontology_generation') or 'none published'}"
    ]
    semantic = sources.get("semantic_query")
    if semantic:
        lines.append(
            f"semantic project {semantic.get('project')}, saved query "
            f"{semantic.get('saved_query')}, build {semantic.get('build')}"
        )
    for found in sources.get("entity_resolutions") or []:
        # A canonical name is withheld when one of the entity's spellings is personal data.
        name = found.get("canonical_name")
        entity = f'"{name}"' if name else f"entity {found.get('entity_id')}"
        lines.append(
            f'"{found.get("mention")}" -> {found.get("term")} {entity} ({found.get("method")})'
        )
        for spelling in found.get("spellings") or []:
            column = ".".join(
                p
                for p in (
                    spelling.get("database"),
                    spelling.get("schema_name"),
                    spelling.get("table"),
                    spelling.get("column"),
                )
                if p
            )
            values = ", ".join(repr(v) for v in spelling.get("values") or [])
            lines.append(f"  {column}: {values}")
        if found.get("omitted"):
            lines.append(f"  and {found['omitted']} more spelling(s)")
    if sources.get("entity_resolution_skipped"):
        lines.append(
            f"entity resolution skipped: {sources['entity_resolution_skipped']}"
        )
    models = sources.get("models") or {}
    used = ", ".join(f"{k} {v}" for k, v in models.items() if v)
    if used:
        lines.append(f"models: {used}")
    lines.append(f"from {sources.get('started_at')} to {sources.get('finished_at')}")
    return lines


@ontology_group.command("ask")
@click.argument("slug")
@click.argument("question")
@click.option(
    "--conversation-id",
    help="Continue the conversation with this UUID: follow-up questions resolve against its earlier turns, and the turn is saved in it.",
)
@click.option(
    "--timeout",
    type=float,
    default=900.0,
    show_default=True,
    help="Seconds to wait for the answer.",
)
@click.pass_context
def ontology_ask(
    ctx: click.Context,
    slug: str,
    question: str,
    conversation_id: str | None,
    timeout: float,
) -> None:
    """Ask the ontology system SLUG a QUESTION; print the answer, its semantic query, its SQL, its rows and its sources.

    The steps are printed as they are taken.
    The semantic query is what the answer asked of the system's semantic project: its metrics, group-bys, filters and time range, and the build that answered.
    The SQL is what the semantic layer planned, which Trino ran.
    At most 100 rows are shown, and the output says how many the query returned.
    A question no metric answers comes back with a drafted metric and the command that confirms it.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
        question: The question, in plain language.
        conversation_id: The conversation to continue.
        timeout: Seconds to wait for the answer.
    """
    session.get_project(ctx)
    failure = None
    try:
        answer = ontology_api._answer(
            _shown(ontology_api._ask(slug, question, conversation_id, timeout=timeout))
        )
    except RestAPIError as exc:
        failure = ontology_api._refusal(exc, slug)
        if failure is None:
            raise
    # OSError covers a timeout and every requests connection error.
    except (RuntimeError, OSError) as exc:
        failure = f"{slug}: {exc}"
    # Raised outside the handler, so the CLI's REST error rewriting does not append the raw error again.
    if failure:
        raise click.ClickException(failure)
    _print_answer(answer, slug)


@ontology_group.group("draft")
def draft_group() -> None:
    """Metrics chat drafted for your questions that no metric answered."""


def _print_draft(state: dict[str, Any], slug: str) -> None:
    if output.JSON_MODE:
        output.print_json(state)
        return
    for line in _draft_lines(state["draft"], slug):
        click.echo(line)
    answer = state["answer"]
    if answer:
        click.echo("")
        click.echo(answer["error"] or answer["answer"] or "(no answer text)")
        if answer.get("semantic_query"):
            click.echo("")
            for line in _semantic_lines(answer["semantic_query"]):
                click.echo(line)
        _print_rows(answer)


def _draft_call(slug: str, call: Any, *args: Any) -> dict[str, Any]:
    failure = None
    try:
        return call(slug, *args)
    except RestAPIError as exc:
        failure = ontology_api._refusal(exc, slug)
        if failure is None:
            raise
    # OSError covers a timeout and every requests connection error.
    except OSError as exc:
        failure = f"{slug}: {exc}"
    # Raised outside the handler, so the CLI's REST error rewriting does not append the raw error again.
    raise click.ClickException(failure)


@draft_group.command("show")
@click.argument("slug")
@click.argument("draft_id")
@click.pass_context
def draft_show(ctx: click.Context, slug: str, draft_id: str) -> None:
    """Show the metric the ontology system SLUG drafted for you as DRAFT_ID, and where its confirmation stands.

    Only the member who asked the question sees the draft.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
        draft_id: The draft, as `hops ontology ask` printed it.
    """
    session.get_project(ctx)
    _print_draft(_draft_call(slug, ontology_api._draft, draft_id), slug)


@draft_group.command("confirm")
@click.argument("slug")
@click.argument("draft_id")
@click.option(
    "--hash",
    "definition_hash",
    required=True,
    help="The draft's hash as `hops ontology ask` printed it: the definition you confirm.",
)
@click.option(
    "--timeout",
    type=float,
    default=ontology_api._CONFIRM_TIMEOUT_S,
    show_default=True,
    help="Seconds to wait for the semantic layer to compile and serve it.",
)
@click.pass_context
def draft_confirm(
    ctx: click.Context,
    slug: str,
    draft_id: str,
    definition_hash: str,
    timeout: float,
) -> None:
    """Add the metric the ontology system SLUG drafted for you as DRAFT_ID to its semantic project, and answer the question with it.

    The definition is saved as `models/drafted/<metric>.yml` of the semantic project and compiled.
    In a FOLLOW project the draft ends `completed` with the answer, once the semantic layer serves the build; in a PINNED one it ends `pending_promotion` until a Data owner promotes the build.
    Running it again, as after a lost connection, prints where the draft stands and changes nothing.
    Exits 1 when the semantic layer refuses the definition, which leaves the draft `failed`.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
        draft_id: The draft, as `hops ontology ask` printed it.
        definition_hash: The draft's hash.
        timeout: Seconds to wait.
    """
    session.get_project(ctx)
    state = _draft_call(
        slug, ontology_api._confirm_draft, draft_id, definition_hash, timeout
    )
    _print_draft(state, slug)
    if state["draft"].get("state") == "failed":
        ctx.exit(1)


@ontology_group.command("checkpoint")
@click.argument("slug")
@click.pass_context
def ontology_checkpoint(ctx: click.Context, slug: str) -> None:
    """Show the accepted checkpoint of the ontology graph of the system SLUG, and where to read it with Cypher.

    The owner, in whose home the system's directory is, reads the checkpoint itself.
    Every other member reads the project's copy, the newest `checkpoint-*` directory in it, which leaves out what an Observer may not see and is built when a job ends.
    An Observer, who cannot mint the app's proxy token, gets the newest copy whose manifest matches its name, without the owner's path or the head generation.
    Open either read-only.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
    """
    session.get_project(ctx)
    failure = None
    try:
        graph = ontology_api._checkpoint(slug)
    except RestAPIError as exc:
        failure = ontology_api._refusal(exc, slug)
        if failure is None:
            raise
    except RuntimeError as exc:
        failure = str(exc)
    # Raised outside the handler, so the CLI's REST error rewriting does not append the raw error again.
    if failure:
        raise click.ClickException(failure)
    if output.JSON_MODE:
        output.print_json(graph)
        return
    if graph["owner_path"] is None:
        output.print_table(
            ["FIELD", "VALUE"],
            [
                ["checkpoint", graph["checkpoint_id"]],
                ["generation", graph["generation"]],
                ["members read", graph["copy_path"]],
            ],
        )
        output.info(
            "Your role cannot mint a proxy token for %s, so this is the newest checkpoint in the project's copy "
            "whose manifest matches its name; the owner's path and the head generation are not available to your role.",
            slug,
        )
        return
    output.print_table(
        ["FIELD", "VALUE"],
        [
            ["checkpoint", graph["checkpoint_id"]],
            ["generation", graph["generation"]],
            ["head generation", graph["head_generation"]],
            ["published at", graph["published_at"]],
            ["graph model", graph["graph_model"]],
            ["owner reads", graph["owner_path"]],
            ["members read", f"{graph['project_copy']}/checkpoint-* (the newest)"],
        ],
    )
    if graph["head_generation"] != graph["generation"]:
        output.info(
            "The app is installing generation %s; run the command again for its checkpoint.",
            graph["head_generation"],
        )


@ontology_group.command("history")
@click.argument("slug")
@click.pass_context
def ontology_history(ctx: click.Context, slug: str) -> None:
    """List the generations of the ontology graph of the system SLUG that `hops ontology restore` can publish again, newest first.

    Retention keeps the last five generations, every generation younger than an hour, and the last of each of the previous seven days.
    A retired generation is listed until a job deletes its directory, and a lost one is what a restore found missing or damaged.
    Only a Data owner can list them.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
    """
    session.get_project(ctx)
    failure = None
    try:
        generations = ontology_api._history(slug)
    except RestAPIError as exc:
        failure = ontology_api._restore_refusal(exc, slug)
        if failure is None:
            raise
    # Raised outside the handler, so the CLI's REST error rewriting does not append the raw error again.
    if failure:
        raise click.ClickException(failure)
    if output.JSON_MODE:
        output.print_json(generations)
        return
    output.print_table(
        ["CHECKPOINT", "GENERATION", "STATE", "ACCEPTED AT", "ORIGIN"],
        [
            [
                g["checkpoint_id"],
                f"{g['generation']} (head)" if g["head"] else g["generation"],
                g["state"],
                g["accepted_at"],
                _cell(g["origin"]),
            ]
            for g in generations
        ],
    )


@ontology_group.command("restore")
@click.argument("slug")
@click.argument("checkpoint_id")
@click.pass_context
def ontology_restore(ctx: click.Context, slug: str, checkpoint_id: str) -> None:
    """Publish the generation CHECKPOINT_ID of the ontology graph of the system SLUG again, as its newest generation, which the app then serves.

    CHECKPOINT_ID is one `hops ontology history` lists, with or without the `checkpoint-` of its directory's name.
    A copy of an accepted checkpoint directory put back into the graph store under its own name is restored by its id the same way.
    The generation it replaces stays in the history and can be restored in turn, and the vectors are rebuilt for the restored generation in the background.
    Only a Data owner can restore, and not while one of the system's jobs runs.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
        checkpoint_id: The generation to restore.
    """
    session.get_project(ctx)
    failure = None
    try:
        restored = ontology_api._restore(slug, checkpoint_id)
    except RestAPIError as exc:
        failure = ontology_api._restore_refusal(exc, slug)
        if failure is None:
            raise
    except ValueError as exc:
        failure = str(exc)
    # Raised outside the handler, so the CLI's REST error rewriting does not append the raw error again.
    if failure:
        raise click.ClickException(failure)
    if output.JSON_MODE:
        output.print_json(restored)
        return
    output.success(
        "Restored generation %s of %s as generation %s, checkpoint %s",
        restored["restored_generation"],
        slug,
        restored["generation"],
        restored["checkpoint_id"],
    )


@ontology_group.command("status")
@click.argument("slug")
@click.pass_context
def ontology_status(ctx: click.Context, slug: str) -> None:
    """Show whether the ontology system SLUG can answer questions, and what stands in the way.

    Exits 1 when it cannot.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
    """
    project = session.get_project(ctx)
    app = project.get_app_api().get_app(slug)
    if app is None:
        raise click.ClickException(f"no app {slug} in project {project.name}")
    facts: dict[str, Any] = {
        "app": slug,
        "state": app.state,
        "serving": app.serving,
        "url": app.app_url,
    }
    if app.serving:
        failure = None
        try:
            facts.update(ontology_api._readiness(slug))
        except RestAPIError as exc:
            failure = ontology_api._refusal(exc, slug)
            if failure is None:
                raise
        if failure:
            raise click.ClickException(failure)
    else:
        facts.update(
            ready=False,
            blockers=[
                f"The app is {app.state}; start it with `hops app start {slug}`."
            ],
            unverified=[],
        )

    if output.JSON_MODE:
        output.print_json(facts)
    else:
        shown = {k: v for k, v in facts.items() if k not in ("blockers", "unverified")}
        output.print_table(
            ["FIELD", "VALUE"],
            [[k, ", ".join(v) if isinstance(v, list) else v] for k, v in shown.items()],
        )
        for line in facts["blockers"]:
            output.warn("blocker: %s", line)
        for line in facts["unverified"]:
            output.info("unverified: %s", line)
    if not facts["ready"]:
        ctx.exit(1)
