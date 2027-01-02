"""``hops ontology``: ask an ``ontology`` factory system questions about its data and its documents, confirm the metrics it drafts, review what its documents state, certify or remove its Terms, check it can answer, find its ontology graph, and restore an earlier generation of it.

Every command reaches the system's app through the Hopsworks app proxy with a proxy token, which only a Data owner or Data scientist can mint; a client that logs in with an API key also needs ``hopsable_proxy_enabled`` on the cluster, which a session such as a Terminal's does not.
Only ``checkpoint`` also serves a member who cannot mint one, and every member on a cluster that mints none, from the project's copy of the graph.
The app is named after the system's slug.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import click
from hopsworks.cli import output, session
from hopsworks_common import util
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.core import ontology_api


if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator


@click.group("ontology")
def ontology_group() -> None:
    """Ontology systems: ask questions about the data and the documents in plain language, confirm drafted metrics, review what the documents state, certify or remove Terms, check readiness, find and restore the ontology graph."""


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
    for line in _citation_lines(answer.get("passages") or []):
        click.echo(line)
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


def _place(passage: dict[str, Any]) -> str:
    """Where in its file a passage or a citation is: its page, heading path, and sheet and cells."""
    sheet = passage.get("sheet")
    cells = passage.get("cell_range")
    parts = [
        f"page {passage['page']}" if passage.get("page") else None,
        passage.get("heading") or None,
        (f"sheet {sheet}, cells {cells}" if cells else f"sheet {sheet}")
        if sheet
        else None,
        "read from a scan" if passage.get("origin") == "scan" else None,
    ]
    return ", ".join(part for part in parts if part)


def _link(link: str | None) -> str | None:
    """A file link the app gives relative to Hopsworks, as an address of the cluster's UI."""
    if not link or not link.startswith("/"):
        return link
    return util._get_hostname_replaced_url(link)


def _citation_lines(passages: list[dict[str, Any]]) -> list[str]:
    """The passages an answer cites, by their number in its text, then those its query was planned with: each with its document, place, quote and link."""
    cited = sorted(
        (p for p in passages if p.get("number") is not None),
        key=lambda p: p["number"],
    )
    planned = [p for p in passages if p.get("number") is None]
    lines: list[str] = []
    for title, group in (
        ("Citations:", cited),
        ("Documents the query was planned with:", planned),
    ):
        if not group:
            continue
        lines += ["", title]
        for passage in group:
            marker = (
                f"[{passage['number']}] " if passage.get("number") is not None else ""
            )
            place = _place(passage)
            lines.append(
                f"  {marker}{passage.get('name') or passage.get('path')}"
                + (f", {place}" if place else "")
            )
            indent = " " * (2 + len(marker))
            if passage.get("quote"):
                lines.append(f'{indent}"{passage["quote"]}"')
            link = _link(passage.get("link"))
            if link:
                lines.append(f"{indent}{link}")
    return lines


def _semantic_lines(semantic: dict[str, Any]) -> list[str]:
    """What the answer asked of the system's semantic project, one part of the request per line."""
    if semantic.get("kind") == "document":
        return ["Answered from the system's documents; no semantic query ran."]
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
        (
            "statements of documents",
            "; ".join(
                f"{item.get('kind')} {item.get('name')} ({item.get('state')})"
                for item in semantic.get("document_items") or []
            ),
        ),
        ("with documents", "yes" if semantic.get("with_documents") else None),
        ("documents left out", semantic.get("documents_left_out")),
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
    """Ask the ontology system SLUG a QUESTION; print the answer, its citations, its semantic query, its SQL, its rows and its sources.

    The steps are printed as they are taken.
    An answer from the system's documents, alone or beside a query's result, numbers each statement a document makes, and the citations under it give each number's document, place in it, quote and the link that opens the file in Hopsworks.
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
    An Observer, who cannot mint the app's proxy token, and a client the cluster mints none for (`hopsable_proxy_enabled`), gets the newest copy whose manifest matches its name, without the owner's path or the head generation.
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
            "No proxy token could be minted for %s (your role cannot mint one, or the cluster has them switched off), "
            "so this is the newest checkpoint in the project's copy whose manifest matches its name; "
            "the owner's path and the head generation are not available this way.",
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


@ontology_group.group("documents")
def documents_group() -> None:
    """The documents an ontology system reads, and what they state: list them, review the statements, ask for a scan, change what a document is read as, delete their files."""


def _documents_call(slug: str, call: Any, *args: Any) -> Any:
    failure = None
    try:
        return call(slug, *args)
    except RestAPIError as exc:
        failure = ontology_api._documents_refusal(exc, slug)
        if failure is None:
            raise
    except ValueError as exc:
        failure = str(exc)
    # OSError covers a timeout and every requests connection error.
    except OSError as exc:
        failure = f"{slug}: {exc}"
    # Raised outside the handler, so the CLI's REST error rewriting does not append the raw error again.
    raise click.ClickException(failure)


_RELATION_WORDS = {
    "IS_A": "is a kind of",
    "PART_OF": "is part of",
    "PERFORMS": "performs",
    "USES": "uses",
    "ABOUT": "is about",
    "SAME_AS": "is the same as",
}


def _statement(item: dict[str, Any]) -> str:
    """A statement of a document in a line: a node's name and text, or what a relationship or an addition says."""
    source = (item.get("source") or {}).get("name") or ""
    target = item.get("target") or {}
    kind = item.get("kind")
    if kind == "RELATED_TO":
        # A relationship's text is its cardinality.
        cardinality = f" ({item['text']})" if item.get("text") else ""
        return f"{source} {item.get('name') or 'is related to'} {target.get('name') or ''}{cardinality}"
    if kind in _RELATION_WORDS:
        return f"{source} {_RELATION_WORDS[kind]} {target.get('name') or ''}"
    named = item.get("name") or ""
    if kind == "addition":
        named = f"{target.get('kind') or ''} {target.get('name') or ''}".strip()
    languages = item.get("languages") or {}
    synonyms = ", ".join(
        f"{s} ({languages[s]})" if s in languages else s
        for s in item.get("synonyms") or []
    )
    return (
        named
        + (f": {item['text']}" if item.get("text") else "")
        + (f" (synonyms: {synonyms})" if synonyms else "")
    )


def _cited(item: dict[str, Any]) -> str:
    """Where a statement's first citation is, with its quote when the caller may read it, and how many more there are."""
    citations = item.get("citations") or []
    if not citations:
        return ""
    first = citations[0]
    name = (first.get("path") or "").rsplit("/", 1)[-1]
    place = _place(first)
    text = name + (f", {place}" if place else "")
    if first.get("quote"):
        text += f': "{first["quote"]}"'
    if len(citations) > 1:
        text += f" (and {len(citations) - 1} more)"
    return text


@documents_group.command("list")
@click.argument("slug")
@click.pass_context
def documents_list(ctx: click.Context, slug: str) -> None:
    """List the documents the ontology system SLUG reads: what each is read as, whether it was read, its pages and passages, and how many of its statements are extracted, certified and rejected.

    Pages with text are a PDF's pages with a text layer; of the others, scanned ones were read by the vision model, skipped ones wait for a scan, and failed ones were not read by it.
    Rejected statements are counted only for a member who may certify.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
    """
    session.get_project(ctx)
    documents = _documents_call(slug, ontology_api._documents)
    if output.JSON_MODE:
        output.print_json(documents)
        return
    output.print_table(
        [
            "PATH",
            "KINDS",
            "STATUS",
            "PAGES WITH TEXT",
            "SCANNED",
            "SKIPPED",
            "FAILED",
            "PASSAGES",
            "EXTRACTED",
            "CERTIFIED",
            "REJECTED",
            "SCAN ASKED",
        ],
        [
            [
                d.get("path"),
                ",".join(d.get("kinds") or []),
                # A file deleted through the app says so in place of how its last read went.
                _cell(
                    d["state"]
                    if d.get("state") in ("deleting", "deleted")
                    else d.get("status")
                ),
                _cell(d.get("pages_with_text")),
                _cell(d.get("pages_scanned")),
                _cell(d.get("pages_skipped")),
                _cell(d.get("pages_failed")),
                _cell(d.get("passages")),
                _cell((d.get("items") or {}).get("extracted")),
                _cell((d.get("items") or {}).get("certified")),
                _cell((d.get("items") or {}).get("rejected")),
                "yes" if d.get("scan_requested") else "",
            ]
            for d in documents
        ],
    )
    for d in documents:
        if d.get("error"):
            output.warn("%s: %s", d.get("path"), d["error"])
        if d.get("kinds_set_by"):
            output.info(
                "%s is read as %s, as %s set it",
                d.get("path"),
                ", ".join(d.get("kinds") or []),
                d["kinds_set_by"],
            )
        if d.get("state") == "deleting":
            output.info(
                "%s: the next run of %s-documents deletes its file, as %s asked",
                d.get("path"),
                slug,
                d.get("delete_requested_by") or "its owner",
            )
        elif d.get("state") == "deleted":
            output.info(
                "%s: its file is deleted; what stays of it: %s",
                d.get("path"),
                ", ".join(d.get("kept") or []) or "nothing",
            )


@documents_group.command("items")
@click.argument("slug")
@click.option(
    "--kind",
    "kinds",
    multiple=True,
    help="Only statements of this kind, repeatable: Term, Acronym, Role, System, Process, Step, BusinessRule, IS_A, PART_OF, RELATED_TO, PERFORMS, USES, ABOUT, SAME_AS or addition.",
)
@click.option(
    "--state",
    "states",
    multiple=True,
    type=click.Choice(["extracted", "certified", "rejected"]),
    help="Only statements in this state, repeatable.",
)
@click.option(
    "--document", help="Only this document's statements: its id, path or file name."
)
@click.pass_context
def documents_items(
    ctx: click.Context,
    slug: str,
    kinds: tuple[str, ...],
    states: tuple[str, ...],
    document: str | None,
) -> None:
    """List what the documents of the ontology system SLUG state, with where each statement is cited and the quote.

    A statement is `extracted` until a person certifies or rejects it; `hops ontology documents certify` and `reject` take its kind and id.
    Rejected statements are listed only to a member who may certify, and the quotes only to a member whose role may read the documents' passages.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
        kinds: The kinds to list.
        states: The states to list.
        document: The document to list.
    """
    session.get_project(ctx)
    document_id = (
        _documents_call(slug, ontology_api._document, document)["id"]
        if document
        else None
    )
    items = _documents_call(
        slug, ontology_api._document_items, kinds, states, document_id
    )
    if output.JSON_MODE:
        output.print_json(items)
        return
    output.print_table(
        ["KIND", "ID", "STATE", "STATEMENT", "CITED"],
        [
            [
                item.get("kind"),
                item.get("id"),
                item.get("state"),
                _statement(item),
                _cited(item),
            ]
            for item in items
        ],
    )


@documents_group.command("scan")
@click.argument("slug")
@click.argument("document")
@click.pass_context
def documents_scan(ctx: click.Context, slug: str, document: str) -> None:
    """Ask for a scan of the pages without text of DOCUMENT, a document of the ontology system SLUG named by its id, path or file name.

    The system's documents job reads them with the vision model on its next run, within its page budget, and never sends a scanned page again.
    The app refuses when no model that reads images can be used, or when the document has no page left to scan.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
        document: The document's id, path or file name.
    """
    session.get_project(ctx)
    found = _documents_call(slug, ontology_api._document, document)
    asked = _documents_call(slug, ontology_api._ask_scan, found["id"])
    if output.JSON_MODE:
        output.print_json(asked)
        return
    output.success(
        "A scan of %s is asked for: the next run of %s-documents reads its pages without text",
        asked.get("path"),
        slug,
    )


@documents_group.command("kinds")
@click.argument("slug")
@click.argument("document")
@click.argument("kinds", nargs=-1, type=click.Choice(ontology_api.DOCUMENT_KINDS))
@click.option(
    "--reset",
    is_flag=True,
    help="Read the document as its documents entry in ontology.yaml says, instead of naming KINDS.",
)
@click.pass_context
def documents_kinds(
    ctx: click.Context, slug: str, document: str, kinds: tuple[str, ...], reset: bool
) -> None:
    """Read DOCUMENT, a document of the ontology system SLUG named by its id, path or file name, as KINDS: glossary, guide, policy or several of them, or other alone.

    The documents job extracts it again as those kinds on its next run, which takes what the old kinds stated out of the graph, but certified statements.
    A document read as other is only indexed for search: its passages are searched and cited, and nothing is extracted from it.
    A policy is read as a guide is, and its business rules bind every answer of the system's chat agent.
    `--reset` gives the document back the kinds of its documents entry.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
        document: The document's id, path or file name.
        kinds: What the document is.
        reset: Whether to take its entry's kinds instead.
    """
    if bool(kinds) == reset:
        raise click.UsageError(
            "name the kinds, glossary, guide, policy or several, or other alone, or --reset"
        )
    if "other" in kinds and len(set(kinds)) > 1:
        raise click.UsageError(
            "other stands alone: a document is read for terms or only indexed"
        )
    session.get_project(ctx)
    found = _documents_call(slug, ontology_api._document, document)
    changed = _documents_call(
        slug, ontology_api._set_kinds, found["id"], None if reset else list(kinds)
    )
    if output.JSON_MODE:
        output.print_json(changed)
        return
    output.success(
        "%s is read as %s from the next run of %s-documents on%s",
        changed.get("path"),
        ", ".join(changed.get("kinds") or []),
        slug,
        ", as its documents entry says" if reset else "",
    )


def _n(count: int, one: str, many: str) -> str:
    return f"{count} {one if count == 1 else many}"


def _goes_with(data: dict[str, Any]) -> list[str]:
    """What a dry run of a deletion says goes with the files, a line each, and what stays in the graph of the statements."""
    counts, extracted = data.get("counts") or {}, data.get("extracted") or []
    lines = []
    if "passages" in extracted:
        passages = counts.get("passages", 0)
        lines.append(
            _n(passages, "passage leaves", "passages leave") + " the search index"
        )
    if "statements" in extracted:
        by_kind = ", ".join(
            f"{kind} {count}"
            for kind, count in sorted((counts.get("removed") or {}).items())
            if count
        )
        lines.append(
            _n(counts.get("statements", 0), "statement leaves", "statements leave")
            + " the ontology"
            + (f" ({by_kind})" if by_kind else "")
        )
        for key, one, many in (
            (
                "certified",
                "certified statement stays, without its source",
                "certified statements stay, without their source",
            ),
            (
                "shared",
                "statement other documents state too stays",
                "statements other documents state too stay",
            ),
            (
                "kept",
                "statement a person rejected or edited stays",
                "statements a person rejected or edited stay",
            ),
        ):
            if counts.get(key):
                lines.append(_n(counts[key], one, many))
    return lines


@documents_group.command("delete")
@click.argument("slug")
@click.argument("documents", nargs=-1, required=True)
@click.option(
    "--passages",
    is_flag=True,
    help="Also delete the documents' passages from the search index.",
)
@click.option(
    "--statements",
    is_flag=True,
    help="Also delete what the documents state from the ontology.",
)
@click.option(
    "--all",
    "everything",
    is_flag=True,
    help="Also delete everything extracted from the documents: --passages and --statements.",
)
@click.option("--dry-run", is_flag=True, help="Say what would go, and delete nothing.")
@click.option("--yes", is_flag=True, help="Skip confirmation prompt.")
@click.pass_context
def documents_delete(
    ctx: click.Context,
    slug: str,
    documents: tuple[str, ...],
    passages: bool,
    statements: bool,
    everything: bool,
    dry_run: bool,
    yes: bool,
) -> None:
    """Delete from the project the files of DOCUMENTS, documents of the ontology system SLUG each named by its id, path or file name.

    The system's documents job, started now, deletes the files, which cannot be undone.
    What was extracted from them stays in the system unless you name it: `--passages` takes their passages out of the search index, `--statements` takes what they state out of the ontology, and `--all` takes both.
    A certified statement stays in the ontology without its source, and a statement other documents state too stays.
    What stays of a deleted file is still listed by `hops ontology documents list`, and naming the document again with more options takes it.
    Only the system's owner, while a Data owner of the project, may delete files; any Data owner can take a document out of the index in the app instead, which keeps the file.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
        documents: Each document's id, path or file name.
        passages: Whether the documents' passages go with the files.
        statements: Whether what the documents state goes with the files.
        everything: Whether both go.
        dry_run: Whether to only say what would go.
        yes: Whether to skip the confirmation.
    """
    if len(documents) > ontology_api.DOCUMENTS_DELETE_LIMIT:
        raise click.UsageError(
            f"at most {ontology_api.DOCUMENTS_DELETE_LIMIT} documents at a time, not {len(documents)}"
        )
    session.get_project(ctx)
    listed = _documents_call(slug, ontology_api._documents)
    # In the order named, each once.
    ids = list(
        dict.fromkeys(
            _documents_call(slug, ontology_api._document, name, listed)["id"]
            for name in documents
        )
    )
    wanted = {"passages": passages, "statements": statements}
    extracted = [
        part for part in ontology_api.DOCUMENT_EXTRACTED if everything or wanted[part]
    ]
    preview = _documents_call(
        slug, ontology_api._delete_documents, ids, extracted, True
    )
    files = preview["data"]["files"]
    deleting = [f for f in files if f["deletes"]]
    if dry_run and output.JSON_MODE:
        output.print_json(preview)
        return
    if not output.JSON_MODE:
        for found in deleting:
            kept = ", ".join(found.get("kept") or [])
            output.info(
                "%s%s", found["path"], f" (stays in the system: {kept})" if kept else ""
            )
        for line in _goes_with(preview["data"]):
            output.info("%s", line)
    for found in files:
        if not found["deletes"]:
            output.warn(
                "Not deleted: %s: %s",
                found.get("path") or found["asked"],
                found["reason"],
            )
    if not deleting:
        raise click.ClickException(f"no file of {slug} to delete")
    if dry_run:
        return
    if not yes:
        click.confirm(
            f"Delete {len(deleting)} of the project's files? This cannot be undone.",
            abort=True,
        )
    result = _documents_call(
        slug,
        ontology_api._delete_documents,
        [f["id"] for f in deleting],
        extracted,
        False,
    )
    if output.JSON_MODE:
        output.print_json(result)
        return
    job = result.get("job") or {}
    asked = len([f for f in result["data"]["files"] if f["deletes"]])
    it = "it" if asked == 1 else "them"
    output.success(
        "%s of %s %s to be deleted%s",
        _n(asked, "file", "files"),
        slug,
        "is" if asked == 1 else "are",
        f": {job['name']} started and deletes {it}"
        if job.get("started")
        else f": a documents run is under way and deletes {it} when it is done"
        if job.get("running")
        else "",
    )
    if job.get("error"):
        output.warn(
            "The documents job did not start, and the files stay until it runs: %s",
            job["error"],
        )


def _decide(
    ctx: click.Context, slug: str, kind: str, item_id: str, decision: str
) -> None:
    session.get_project(ctx)
    item = _documents_call(slug, ontology_api._decide_item, kind, item_id, decision)
    if output.JSON_MODE:
        output.print_json(item)
        return
    output.success("%s %s: %s", item.get("state"), item.get("kind"), _statement(item))


@documents_group.command("certify")
@click.argument("slug")
@click.argument("kind")
@click.argument("item_id")
@click.pass_context
def documents_certify(ctx: click.Context, slug: str, kind: str, item_id: str) -> None:
    """Certify, as you, the statement ITEM_ID of kind KIND that a document of the ontology system SLUG makes, as `hops ontology documents items` lists it.

    A certified statement is kept when its document changes, and a certified Term of a document is certified in name and description.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
        kind: The statement's kind, such as Term or IS_A.
        item_id: The statement's id.
    """
    _decide(ctx, slug, kind, item_id, "certify")


@documents_group.command("reject")
@click.argument("slug")
@click.argument("kind")
@click.argument("item_id")
@click.pass_context
def documents_reject(ctx: click.Context, slug: str, kind: str, item_id: str) -> None:
    """Reject, as you, the statement ITEM_ID of kind KIND that a document of the ontology system SLUG makes, as `hops ontology documents items` lists it.

    A rejected statement is kept and no longer shown or used, so the documents job does not take it from its document again.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
        kind: The statement's kind, such as Term or IS_A.
        item_id: The statement's id.
    """
    _decide(ctx, slug, kind, item_id, "reject")


@ontology_group.group("terms")
def terms_group() -> None:
    """Certify or remove Terms of an ontology system, many at once."""


def _bulk(ctx: click.Context, slug: str, action: str, ids: tuple[str, ...]) -> None:
    if len(ids) > ontology_api.TERMS_BULK_LIMIT:
        raise click.UsageError(
            f"at most {ontology_api.TERMS_BULK_LIMIT} Terms at a time, not {len(ids)}"
        )
    session.get_project(ctx)
    result = _documents_call(slug, ontology_api._bulk_terms, action, list(ids))
    if output.JSON_MODE:
        output.print_json(result)
        return
    done = "Certified" if action == "certify" else "Removed"
    output.success("%s %d of %d Terms of %s", done, len(result["done"]), len(ids), slug)
    for skipped in result["skipped"]:
        output.warn("Skipped %s: %s", skipped["id"], skipped["reason"])


@terms_group.command("certify")
@click.argument("slug")
@click.argument("ids", nargs=-1, required=True)
@click.pass_context
def terms_certify(ctx: click.Context, slug: str, ids: tuple[str, ...]) -> None:
    """Certify, as you, the name and description of each Term IDS names in the ontology system SLUG, at most 200, in one write of the ontology.

    A Term a document made is certified in its review too, as `hops ontology documents certify` does, so it is kept when its document changes.
    An id no Term has is skipped and named.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
        ids: The Terms' ids, as `hops ontology documents items --kind Term` or the app lists them.
    """
    _bulk(ctx, slug, "certify", ids)


@terms_group.command("remove")
@click.argument("slug")
@click.argument("ids", nargs=-1, required=True)
@click.pass_context
def terms_remove(ctx: click.Context, slug: str, ids: tuple[str, ...]) -> None:
    """Remove, as you, each Term IDS names that a document of the ontology system SLUG made, at most 200, in one write of the ontology.

    A removed Term is rejected: it is kept, no longer listed or used, so its document does not propose it again.
    A Term from data stands for a table and is skipped, since compile makes it again; so is an id no Term has, each named with the reason.

    Args:
        ctx: Click context.
        slug: The system, which is also its app's name.
        ids: The Terms' ids, as `hops ontology documents items --kind Term` or the app lists them.
    """
    _bulk(ctx, slug, "remove", ids)
