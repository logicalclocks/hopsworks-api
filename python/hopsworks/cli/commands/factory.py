"""``hops factory``: the software factories of this project, and the systems they build.

Fifteen are built in, as YAML definitions the cluster ships: ``ml-batch``,
``ml-realtime``, ``ml-streaming`` and ``ml-agent`` build ML systems, ``ml-finetune``
fine-tunes a foundation model with LoRA, ``ml-rag`` indexes documents and answers
questions over them, ``analytics-bronze``,
``analytics-silver``, ``analytics-gold`` and ``analytics-semantic`` build analytics layers,
``analytics-pipeline`` builds a data pipeline, ``analytics-ingestion`` the
ingestion of data sources into feature groups, ``analytics-dashboard`` a
dashboard (a Python app with an Ask box, or a Superset dashboard), ``ontology`` an ontology and
text-to-SQL app over SQL data sources, and ``custom-factory`` a project
factory of your own, each from its written instructions. A
project's own factories are YAML definitions (apiVersion hopsworks.ai/factory/v1) its data owners create,
import, clone and delete. ``hops factory run <name>`` builds a system with a
factory, and ``hops factory system ...`` lists, reports on and deletes the
systems built.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import click
import yaml
from hopsworks.cli import agents, factory_spec, output, session, system_doc
from hopsworks.cli.commands import analytics, build, mlsystem


TEMPLATE = Path(__file__).resolve().parent.parent / "templates" / "hops-factory.md"
# Subcommands that read only local files, so they run without a cluster.
CLUSTER_FREE = {"validate", "launch", "github-token", "draft"}


@click.group("factory")
@click.pass_context
def factory_group(ctx: click.Context) -> None:
    """The software factories: the built-in ML system and analytics layer factories, and the project's own.

    Every subcommand but validate refuses to run unless the cluster's factory_enabled variable is true.

    Args:
        ctx: Click context.
    """
    # Click runs this before a subcommand parses its own --help, which needs no cluster.
    if (
        ctx.invoked_subcommand
        and ctx.invoked_subcommand not in CLUSTER_FREE
        and not {"--help", "-h"} & set(sys.argv[1:])
    ):
        _require_enabled(ctx)


def _require_enabled(ctx: click.Context) -> None:
    """Raise unless the cluster's factory_enabled variable is true; a cluster without it has no Factory."""
    from hopsworks_common.client import exceptions
    from hopsworks_common.core import variable_api

    session.get_project(ctx)
    try:
        enabled = variable_api.VariableApi()._get_variable("factory_enabled")
    except exceptions.RestAPIError:
        enabled = None
    if str(enabled).strip().lower() != "true":
        raise click.ClickException(
            "The Factory is not enabled for this Hopsworks cluster."
        )


factory_group.add_command(mlsystem.system_group)


# region Managing factories


@factory_group.command("list")
@click.pass_context
def factory_list(ctx: click.Context) -> None:
    """List the factories: the built-in ones and the project's own, with how many systems each built.

    Args:
        ctx: Click context.
    """
    from hopsworks_common.core import factory_api

    session.get_project(ctx)
    factories = factory_api._list()
    if output.JSON_MODE:
        output.print_json(
            [
                {k: v for k, v in f.items() if k not in ("spec", "definition")}
                for f in factories
            ]
        )
        return
    output.print_table(
        ["NAME", "TITLE", "KIND", "VERSION", "SYSTEMS", "ENABLED"],
        [
            [
                f.get("name"),
                f.get("title"),
                "built-in" if f.get("builtin") else "project",
                f.get("currentVersion"),
                f.get("systems", 0),
                "yes" if f.get("enabled") else "no",
            ]
            for f in factories
        ],
    )


@factory_group.command("get")
@click.argument("name")
@click.option("--version", type=int, help="An earlier version of the definition.")
@click.pass_context
def factory_get(ctx: click.Context, name: str, version: int | None) -> None:
    """Print the YAML definition of factory NAME.

    Args:
        ctx: Click context.
        name: The factory.
        version: An earlier version of its definition.
    """
    from hopsworks_common.core import factory_api

    session.get_project(ctx)
    factory = factory_api._get(name, version)
    if output.JSON_MODE:
        output.print_json(factory)
        return
    click.echo(factory.get("definition", ""), nl=False)


@factory_group.command("export")
@click.argument("name")
@click.option("--version", type=int, help="An earlier version of the definition.")
@click.option(
    "-o",
    "--output",
    "out",
    type=click.Path(dir_okay=False, path_type=Path),
    help="The file to write; defaults to <name>.factory.yaml.",
)
@click.pass_context
def factory_export(
    ctx: click.Context, name: str, version: int | None, out: Path | None
) -> None:
    """Write the YAML definition of factory NAME to a file, to import in another project or cluster.

    Args:
        ctx: Click context.
        name: The factory.
        version: An earlier version of its definition.
        out: The file to write.
    """
    from hopsworks_common.core import factory_api

    project = session.get_project(ctx)
    factory = factory_api._get(name, version)
    target = out or Path(f"{name}.factory.yaml")
    header = f"# Exported from project {getattr(project, 'name', '?')}, factory {name} version {factory.get('version')}.\n"
    target.write_text(header + factory.get("definition", ""), encoding="utf-8")
    output.success(f"Wrote {target}")


@factory_group.command("validate")
@click.argument("file", type=click.Path(exists=True, dir_okay=False, path_type=Path))
def factory_validate(file: Path) -> None:
    """Check the factory definition in FILE, without a cluster.

    Args:
        file: The definition.
    """
    found = factory_spec.text_problems(file.read_text(encoding="utf-8"))
    if found:
        raise click.ClickException("\n  ".join(["invalid definition:", *found]))
    output.success(f"{file} is a valid factory definition")


@factory_group.command("import")
@click.argument("file", type=click.Path(exists=True, dir_okay=False, path_type=Path))
@click.option("--name", help="Import it under this name instead of the one it carries.")
@click.option(
    "--update",
    is_flag=True,
    help="Save it as a new version of the factory of its name.",
)
@click.option("--yes", is_flag=True, help="Skip the review and the confirmation.")
@click.pass_context
def factory_import(
    ctx: click.Context, file: Path, name: str | None, update: bool, yes: bool
) -> None:
    """Import the factory definition in FILE, written here or exported from another project.

    The review prints its questions, phases, skills and its build instructions in full:
    Claude Code follows those instructions in your Terminal, with your credentials.

    Args:
        ctx: Click context.
        file: The definition.
        name: The name to import it under.
        update: Save it as a new version of the factory of its name.
        yes: Skip the review and the confirmation.
    """
    from hopsworks_common.core import factory_api

    text = file.read_text(encoding="utf-8")
    found = factory_spec.text_problems(text)
    if found:
        raise click.ClickException("\n  ".join(["invalid definition:", *found]))
    doc = factory_spec.parse(text)
    if not yes:
        _review(doc)
        click.confirm("Import this factory?", abort=True)
    session.get_project(ctx)
    if update:
        factory = factory_api._update(name or doc["name"], text)
    else:
        factory = factory_api._create(text, name)
    output.success(
        f"Factory {factory.get('name')} version {factory.get('currentVersion')} saved"
    )


@factory_group.command("clone")
@click.argument("source")
@click.argument("name")
@click.option("--title", help="Its title; defaults to the source's title and (copy).")
@click.pass_context
def factory_clone(
    ctx: click.Context, source: str, name: str, title: str | None
) -> None:
    """Clone factory SOURCE, built-in or the project's own, into a new project factory NAME.

    Args:
        ctx: Click context.
        source: The factory to clone.
        name: The new factory.
        title: The new factory's title.
    """
    from hopsworks_common.core import factory_api

    session.get_project(ctx)
    original = factory_api._get(source)
    text = original.get("definition", "")
    new_title = title or f"{original.get('title', source)} (copy)"
    text = _replace_top(text, "title", json.dumps(new_title))
    factory = factory_api._create(text, name)
    output.success(f"Cloned {source} into {factory.get('name')}")


@factory_group.command("enable")
@click.argument("name")
@click.pass_context
def factory_enable(ctx: click.Context, name: str) -> None:
    """Show the project factory NAME in the Factory again.

    Args:
        ctx: Click context.
        name: The factory.
    """
    _set_enabled(ctx, name, True)


@factory_group.command("disable")
@click.argument("name")
@click.pass_context
def factory_disable(ctx: click.Context, name: str) -> None:
    """Hide the project factory NAME from the Factory; its systems are kept.

    Args:
        ctx: Click context.
        name: The factory.
    """
    _set_enabled(ctx, name, False)


@factory_group.command("delete")
@click.argument("name")
@click.option("--yes", is_flag=True, help="Skip the confirmation prompt.")
@click.pass_context
def factory_delete(ctx: click.Context, name: str, yes: bool) -> None:
    """Delete the project factory NAME; refused while systems it built still exist.

    Args:
        ctx: Click context.
        name: The factory.
        yes: Skip the confirmation.
    """
    from hopsworks_common.core import factory_api

    if not yes:
        click.confirm(f"Delete factory {name}?", abort=True)
    session.get_project(ctx)
    factory_api._delete(name)
    output.success(f"Deleted factory {name}")


def _set_enabled(ctx: click.Context, name: str, enabled: bool) -> None:
    from hopsworks_common.core import factory_api

    session.get_project(ctx)
    factory_api._set_enabled(name, enabled)
    output.success(f"Factory {name} {'enabled' if enabled else 'disabled'}")


def _replace_top(text: str, key: str, value: str) -> str:
    """The YAML with its top-level `key` set to `value`, keeping everything else as written."""
    line = re.compile(rf"(?m)^{key}:[^\n]*$")
    if line.search(text):
        return line.sub(lambda _: f"{key}: {value}", text, count=1)
    return f"{key}: {value}\n{text}"


def _review(doc: dict) -> None:
    click.echo(f"\n{doc.get('title')} ({doc.get('name')})")
    if doc.get("description"):
        click.echo(f"  {doc['description']}")
    click.echo("\nQuestions:")
    for field in factory_spec.fields(doc):
        flag = " (required)" if field.get("required") else ""
        click.echo(f"  - {field.get('label')} [{field.get('type')}]{flag}")
    click.echo(
        "\nPhases: " + ", ".join(p.get("label", "?") for p in doc.get("phases", []))
    )
    build_spec = doc.get("build") or {}
    if build_spec.get("builtin"):
        click.echo(f"Builds with the built-in {build_spec['builtin']} factory.")
    if build_spec.get("skills"):
        click.echo("Skills: " + ", ".join(build_spec["skills"]))
    if build_spec.get("instructions"):
        click.echo("\nClaude Code will follow these instructions in your Terminal:\n")
        click.echo(build_spec["instructions"])


# endregion

# region Running a factory


@factory_group.command("run")
@click.argument("name")
@click.argument("slug", required=False)
@click.option(
    "--answers",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="A JSON file of the answers to the factory's questions, as the Hopsworks UI writes it; without it they are asked here.",
)
@click.option(
    "--preset",
    help="Start from one of the factory's examples (`hops factory get NAME` lists them under presets).",
)
@click.option(
    "--change",
    "change_id",
    help="Request this change of a recorded system (`hops factory get NAME` lists the factory's changes); its answers come from --answers or are asked here.",
)
@click.option(
    "--no-launch",
    is_flag=True,
    help="Record the system or the change but do not start its agent.",
)
@click.option(
    "--agent",
    type=click.Choice(agents.AGENTS),
    help="The agent a new system is built with (claude by default); a recorded system keeps its own.",
)
@click.option(
    "--here",
    is_flag=True,
    help="Run the agent in this terminal tab instead of a new tmux window.",
)
@click.pass_context
def factory_run(
    ctx: click.Context,
    name: str,
    slug: str | None,
    answers: Path | None,
    preset: str | None,
    change_id: str | None,
    no_launch: bool,
    agent: str | None,
    here: bool,
) -> None:
    """Build a system with the factory NAME, resume the system SLUG, or change it.

    A new system's answers come from --answers, or each of the factory's
    questions is asked in turn. The system is recorded in ./<slug>/system.yaml,
    registered so the Hopsworks UI lists it, and built by its agent, Claude Code
    or GitHub Copilot (--agent), which it keeps for every later build. A system
    already recorded (SLUG under the current directory, or the current
    directory itself) is resumed from its system.yaml, which holds the
    factory, its version and every answer, so it needs none. With --change,
    the change's answers are recorded in system.yaml as a pending request,
    which the build carries out when it resumes.

    Args:
        ctx: Click context.
        name: The factory.
        slug: The recorded system to resume or change.
        answers: A JSON file of the answers.
        preset: The example to start from.
        change_id: The change to request.
        no_launch: Record without starting the agent.
        agent: The agent a new system is built with.
        here: Run the agent in this process.
    """
    from hopsworks_common.core import factory_api

    project = session.get_project(ctx)
    definition = factory_api._get(name)
    if not definition.get("enabled", True):
        raise click.ClickException(
            f"the factory {name} is disabled; `hops factory enable {name}` turns it on"
        )
    _check_semantic_access(name, definition["spec"], project)
    existing = _recorded(slug)
    if change_id and existing is None:
        raise click.ClickException(
            "a change is made to a recorded system: name its SLUG, or run this in its directory"
        )
    if existing is not None:
        if not factory_spec.SLUG.match(existing.name):
            raise click.ClickException(
                f"{existing.name!r} is not a system slug (lowercase letters, digits and hyphens); "
                "rename the directory to resume it"
            )
        system_doc.check(existing)
        agents.refuse_other(existing, agent)
        if preset:
            raise click.UsageError(
                f"{existing} is already recorded; its answers are in its system.yaml"
            )
        if answers and not change_id:
            raise click.UsageError(
                f"{existing} is already recorded; pass --change with --answers to change it"
            )
        # A Hopsworks page loaded before agents could be chosen records a change with
        # --no-launch, outside the build lease, and then starts Claude Code on it.
        if change_id and no_launch and agents.of(existing) != agents.DEFAULT:
            raise click.ClickException(
                f"{existing.name} is built with {agents.LABELS[agents.of(existing)]}: "
                "request the change with --here, or reload the Hopsworks page"
            )
        ctx.meta[agents.HERE] = here
        launch = not no_launch
        if launch:
            agent_of = agents.of(existing)
            command = agents.argv(agent_of, None)[0]
            # Outside a Terminal the resume prints how to start the agent, as --no-launch does.
            if shutil.which(command):
                agents.ready(agent_of, command)
            else:
                launch = False
        # The lease is taken before the change is written, so a change never lands
        # while another builder works on the system; the agent adopts it. A change
        # takes it even when no agent starts, for the write alone.
        held = launch or bool(change_id)
        adopted = os.environ.get(system_doc.TOKEN_ENV)
        if held:
            os.environ[system_doc.TOKEN_ENV] = system_doc.acquire(existing)["token"]
        try:
            if change_id:
                _request_change(ctx, definition, existing, change_id, answers)
            _resume(ctx, definition, existing, launch)
        except BaseException:
            if held and not adopted:
                system_doc.release(existing)
            raise
        # A resume that started no agent here or in another window leaves no one to give it back.
        if held and not adopted and not ctx.meta.get(agents.HANDED):
            system_doc.release(existing)
        return
    if slug:
        raise click.ClickException(
            f"no system {slug!r} under {Path.cwd()}; leave SLUG out to build a new one"
        )
    spec = definition["spec"]
    _check_requires(name, spec)
    _check_llm_answer(name, spec)
    chosen = _preset(spec, preset)
    llm_models = _llm_models_once(ctx)
    data = (
        _llm_defaults(spec["form"], _read_answers(answers), llm_models)
        if answers
        else _ask(
            spec["form"], (chosen or {}).get("answers") or {}, llm_models=llm_models
        )
    )
    if chosen:
        data = {**data, **(chosen.get("fixed") or {})}
    slug_answer = factory_spec.slug_of(spec, data)
    reused = (
        _recorded(slug_answer)
        if isinstance(slug_answer, str) and factory_spec.SLUG.match(slug_answer)
        else None
    )
    if reused is not None:
        agents.refuse_other(reused, agent)
    else:
        # The build reads the definition's own answers over the form's; a resumed system keeps its recorded picks.
        build_answers = (spec.get("build") or {}).get("answers") or {}
        _check_llm_picks(spec["form"], {**data, **build_answers}, llm_models)
    ctx.meta[agents.AGENT] = agent
    ctx.meta[agents.NEW_SYSTEM] = reused is None
    ctx.meta[agents.HERE] = here
    new_repos = [
        record
        for f in factory_spec.fields(spec)
        if f.get("type") == "repository"
        and (record := factory_spec.repo_record(data.get(f.get("id")))).get("url")
        == "new"
    ]
    ctx.meta[agents.NEW_REPO] = bool(new_repos)
    ctx.meta[agents.REPO_ACCOUNT] = next(
        (r["account"] for r in new_repos if r.get("account")), None
    )
    create_system(ctx, definition, data, not no_launch)


# Hopsworks' answer to registering a new system of a factory that needs Platform Intelligence where the project cannot use it.
NEEDS_PLATFORM_INTELLIGENCE = 150132


def _needs_platform_intelligence(name: str, reason: str | None) -> str:
    return (
        f"the factory {name} needs Platform Intelligence, which this project cannot use: "
        + (
            reason
            or "a cluster administrator sets the project's default LLM, or the cluster's, on the LLM gateway"
        )
    )


def _reason(refusal: str | None) -> str | None:
    """The reason Hopsworks gave after the colon of its refusal, None when it gave none."""
    _, _, reason = (refusal or "").partition(": ")
    return reason.strip() or None


def _check_requires(name: str, spec: dict) -> None:
    """Refuse a new system, before asking anything, of a factory that needs what the project does not offer the caller.

    Where Hopsworks cannot say, it decides when the system registers.
    """
    from hopsworks_common.client import exceptions
    from hopsworks_common.core import factory_api

    if factory_spec.PLATFORM_INTELLIGENCE not in (spec.get("requires") or []):
        return
    try:
        availability = factory_api._platform_intelligence()
    except exceptions.RestAPIError:
        return
    if availability.get("available") is not True:
        raise click.ClickException(
            _needs_platform_intelligence(name, availability.get("reason"))
        )


def _check_semantic_access(name: str, spec: dict, project: Any) -> None:
    """Refuse, before anything is asked, created or resumed, a factory whose system has an app with semantic access when the caller is not a Data owner of `project`.

    The analytics-semantic build and the ontology build, and their clones, create that app, and Hopsworks lets only a Data owner turn semantic access on.
    """
    from hopsworks.cli import teardown

    build_spec = spec.get("build") or {}
    if (
        build_spec.get("builtin") != "analytics-semantic"
        and (build_spec.get("answers") or {}).get("system_type") != "ontology"
    ):
        return
    role = teardown.project_role(project)
    if role == "Data owner":
        return
    raise click.ClickException(
        f"the factory {name} sets up an app that queries the semantic layer as each "
        f"member who opens it, which only a Data owner of the project {project.name} "
        f"can do, and your role there is {role or 'unknown'}: ask a Data owner of "
        f"{project.name} to build it"
    )


# The account variables an app read its LLM from before the project's LLM gateway.
_ACCOUNT_LLM = frozenset({"LLM_URL", "LLM_MODEL", "LLM_API_KEY"})


def _check_llm_answer(name: str, spec: dict) -> None:
    """Refuse, before asking anything, a factory whose build keeps the agent's LLM in account variables.

    It is a project's clone of the ml-agent factory from before the LLM gateway pick: its form
    would save an LLM key in the user's account that agents no longer read.
    So is a clone of the earlier analytics-semantic factory, whose form asks for the app's LLM address, model and key.
    """
    build_spec = spec.get("build") or {}
    builtin = build_spec.get("builtin")
    current = None
    if (
        builtin == "mlsystem"
        and (build_spec.get("answers") or {}).get("llm") == "account"
    ):
        current = "ml-agent"
    elif builtin == "analytics-semantic" and any(
        field.get("type") == "account_env" and field.get("env") in _ACCOUNT_LLM
        for section in (spec.get("form") or {}).get("sections") or []
        for field in section.get("fields") or []
    ):
        current = "analytics-semantic"
    if current:
        raise click.ClickException(
            f"the factory {name} keeps the agent's LLM key in your account variables, which "
            f"agents no longer read: clone the current {current} factory, whose form picks a "
            "model of the project's LLM gateway"
        )


def _llm_models_once(ctx: click.Context):
    """A loader of the project's LLM gateway models that lists them on its first call only."""
    listed: dict = {}

    def load() -> dict:
        if "models" not in listed:
            listed["models"] = build.llm_models(ctx)
        return listed["models"]

    return load


def _check_llm_picks(form: dict, answers: dict, llm_models) -> None:
    """Refuse answers whose llm fields pick a model the project cannot call, saying who can change that.

    A field required neither by `required` nor by its `required_when` and left at the project default is not checked:
    it may be the model of a mode not chosen, and the system reports a default it cannot call when it calls it.
    """
    for field in factory_spec.form_fields(form):
        if field["type"] != "llm":
            continue
        pick = factory_spec.value_at(answers, field.get("key") or field["id"])
        # A missing or malformed answer is reported with the others by answer_problems.
        if pick is None or factory_spec.llm_pick_problems(
            pick, field["label"], field.get("sources") or factory_spec.LLM_SOURCES
        ):
            continue
        if pick == {"source": "DEFAULT"} and not factory_spec.is_required(
            field, form, answers
        ):
            continue
        problem = factory_spec.llm_problem(pick, llm_models())
        if problem:
            raise click.ClickException(f"{field['label']}: {problem}")


@factory_group.command("launch", context_settings={"ignore_unknown_options": True})
@click.option(
    "--dir",
    "directory",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    default=Path("."),
    help="The system's directory (the current one by default).",
)
@click.option(
    "--agent",
    type=click.Choice(agents.AGENTS),
    help="The agent for a directory that holds no system; a system is always opened with its own.",
)
@click.option(
    "--prompt-file",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="A file whose text is the first prompt.",
)
@click.argument("prompt", nargs=-1, type=click.UNPROCESSED)
def factory_launch(
    directory: Path,
    agent: str | None,
    prompt_file: Path | None,
    prompt: tuple[str, ...],
) -> None:
    """Open the agent that builds the system in --dir, in this terminal tab, on PROMPT.

    A system is opened with the agent its system.yaml records (Claude Code for one
    recorded before agents could be chosen), under its build lease, which refuses
    while another builder holds it. A directory that holds no system opens --agent,
    Claude Code by default, with no lease. Put the prompt after `--`, or in
    --prompt-file.

    Args:
        directory: The system's directory.
        agent: The agent for a directory that holds no system.
        prompt_file: A file holding the first prompt.
        prompt: The first prompt.
    """
    directory = directory.resolve()
    text = (
        prompt_file.read_text(encoding="utf-8") if prompt_file else " ".join(prompt)
    ).strip() or None
    system = (directory / "system.yaml").is_file()
    if system:
        agents.refuse_other(directory, agent)
    agents.start(
        directory,
        agents.of(directory) if system else (agent or agents.DEFAULT),
        text,
        lease=system,
        here=True,
    )


@factory_group.command("draft", context_settings={"ignore_unknown_options": True})
@click.option(
    "--agent",
    type=click.Choice(agents.AGENTS),
    help="The draft's agent; a draft keeps the one it started with unless another is named, which starts a new session.",
)
@click.option(
    "--instructions-file",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    required=True,
    help="The draft chat's instructions.",
)
@click.option(
    "--kickoff", default="", help="The first message of a new session given no MESSAGE."
)
@click.argument("message", nargs=-1, type=click.UNPROCESSED)
def factory_draft(
    agent: str | None,
    instructions_file: Path,
    kickoff: str,
    message: tuple[str, ...],
) -> None:
    """Start or carry on the Factory's draft chat in this draft directory (factory-drafts/<factory>), in this terminal tab.

    The draft records its agent (`.agent`, Claude Code for a draft that predates
    it) and its session id (`.claude-session` or `.copilot-session`), so a reopened
    page resumes the same conversation. The instructions are Claude Code's
    appended system prompt, and GitHub Copilot's AGENTS.md in the draft directory.

    Args:
        agent: The draft's agent.
        instructions_file: The draft chat's instructions.
        kickoff: The first message of a new session given no MESSAGE.
        message: The user's message.
    """
    import uuid

    here = Path.cwd()
    recorded = (
        (here / ".agent").read_text(encoding="utf-8").strip()
        if (here / ".agent").is_file()
        else "claude"
    )
    chosen = agents.check(agent or recorded)
    sessions = here / f".{chosen}-session"
    session = (
        sessions.read_text(encoding="utf-8").strip()
        if chosen == recorded and sessions.is_file()
        else ""
    )
    if session and not _draft_session_exists(chosen, session):
        session = ""
    text = " ".join(message).strip()
    instructions = instructions_file.read_text(encoding="utf-8")
    if not session:
        session = str(uuid.uuid4())
        sessions.write_text(session, encoding="utf-8")
        text = text or kickoff
    (here / ".agent").write_text(chosen + "\n", encoding="utf-8")
    new = not _draft_session_exists(chosen, session)
    if chosen == "copilot":
        (here / "AGENTS.md").write_text(instructions, encoding="utf-8")
        argv = [
            "copilot",
            "--allow-all",
            "--no-auto-update",
            "--session-id" if new else f"--resume={session}",
            *([session] if new else []),
            *(["-i", text] if text else []),
        ]
    else:
        argv = [
            "claude",
            "--session-id" if new else "--resume",
            session,
            "--append-system-prompt",
            instructions,
            *([text] if text else []),
        ]
    agents.ready(chosen, argv[0])
    os.execvpe(argv[0], argv, {**os.environ, **agents.env(chosen, here, None)})


def _draft_session_exists(agent: str, session: str) -> bool:
    """Whether the agent kept the draft's session, so it can be resumed."""
    if agent == "copilot":
        home = Path(os.environ.get("COPILOT_HOME") or Path.home() / ".copilot")
        return (home / "session-state" / session).is_dir()
    claude = Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude")
    return any((claude / "projects").glob(f"*/{session}.jsonl"))


@factory_group.command("github-token")
@click.option(
    "--account",
    default=None,
    help="The GitHub login the token must authenticate as: the account the Factory showed. With another, nothing is printed.",
)
@click.option(
    "--remote",
    default=None,
    help="The git remote a push from this directory goes to, such as origin. Unless git sends this token to every push URL of it, nothing is printed.",
)
def factory_github_token(account: str | None, remote: str | None) -> None:
    """Print the GitHub token the user saved in Hopsworks for the cluster's GitHub host, for `gh` (GH_TOKEN).

    In a Hopsworks Terminal it is the token the account holds now, which Hopsworks keeps mounted there.
    Git over HTTPS is made to push with the same credential, so it acts as the account `gh` acts as;
    when git would send another, the token is not printed.
    Elsewhere it is the token ~/.git-credentials holds for exactly that host, and nothing is written.
    Nothing is printed, and the exit status is 1, when there is none; what holds it back is said on stderr.

    Args:
        account: The login the token must authenticate as on the host, ignoring case; GitHub is asked. None accepts any.
        remote: The remote a push from this directory goes to; every push URL of it must be an HTTPS URL on the host that git sends this token to. None checks the host alone.
    """
    from hopsworks.cli import github_host

    host = github_host.host()
    mounted, credential = github_host.account_credential(host)
    if not mounted:
        credential = github_host.stored_credential(host)
    if not credential:
        if mounted:
            # The account holds none now: git must not keep the one it held.
            with contextlib.suppress(OSError):
                github_host.sync(host, None)
        raise SystemExit(1)

    def held(why: str) -> None:
        click.echo(why, err=True)
        raise SystemExit(1)

    if account:
        # The user name the token is saved under does not say whose it is.
        login = github_host.token_login(host, credential[1])
        if login is None:
            held(
                f"{host} did not say which account the token saved in Hopsworks is for: "
                "it refused the token, or could not be reached."
            )
        if login.lower() != account.lower():
            held(
                f"The token here for {host} is {login}'s, not {account}'s. "
                "A running Terminal follows the account's Git provider within a few minutes; "
                f"a token saved in Account Settings under the name {account} that is {login}'s stays {login}'s."
            )

    def look(url: str) -> str:
        return (
            "See `git config --show-origin --get-all credential.helper` and "
            f"`git config --show-origin --get-urlmatch credential.helper {url}`."
        )

    if mounted:
        try:
            follows = github_host.sync(host, credential)
        except OSError:
            follows = False
        if not follows:
            # gh would act as the account and git push as another user.
            held(
                f"git does not use the account's credential for {host} ({credential[0]}): "
                "another credential helper answers for the host, or ~/.git-credentials could not be written. "
                + look(f"https://{host}")
            )
    if remote:
        urls = github_host.push_urls(remote)
        if not urls:
            held(f"git has no remote named {remote} to push to from this directory.")
        for url in urls:
            # A remote URL may carry a password: it is never shown.
            shown = github_host.redacted(url)
            if not github_host.on_host(url, host):
                held(
                    f"A push to {shown} cannot be checked: it is not an HTTPS URL on {host}, "
                    "so git does not send it the token saved in Hopsworks, and which account it pushes as is not known."
                )
            if github_host.sends_authorization(url):
                # The header authenticates the push, whatever a helper answers; its value is never shown.
                held(
                    f"git sends an Authorization header of its own to {shown} from this directory (http.extraHeader), "
                    "so the push is not made with the token saved in Hopsworks, and which account it pushes as is not known. "
                    "See `git config --show-origin --name-only --get-regexp 'http\\..*extraheader'`."
                )
            # The whole URL: a user name in it, or a helper for its owner, selects the credential.
            sent = github_host.git_credential(host, url)
            if sent is None or sent[1] != credential[1]:
                held(
                    f"git does not send the account's credential ({credential[0]}) to {shown} from this directory: "
                    "the URL names another user, or another credential helper answers for that repository. "
                    + look(shown)
                )
    click.echo(credential[1])


def _recorded(slug: str | None) -> Path | None:
    """The directory of a system already recorded: SLUG under here (a layer may be in its analytics repository), or here."""
    cwd = Path.cwd()
    if not slug:
        return cwd if (cwd / "system.yaml").is_file() else None
    if (cwd / slug / "system.yaml").is_file():
        return cwd / slug
    return next((d for d in analytics._layer_dirs(cwd) if d.name == slug), None)


def _preset(spec: dict, preset: str | None) -> dict | None:
    if preset is None:
        return None
    presets = spec.get("presets") or []
    for entry in presets:
        if entry.get("id") == preset:
            return entry
    known = ", ".join(p.get("id", "?") for p in presets) or "none"
    raise click.BadParameter(
        f"no preset {preset!r}; this factory has {known}", param_hint="--preset"
    )


def _read_answers(path: Path) -> dict:
    try:
        answers = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise click.BadParameter(str(exc), param_hint="--answers") from exc
    if not isinstance(answers, dict):
        raise click.BadParameter(
            "the answers must be a JSON object", param_hint="--answers"
        )
    return answers


def _llm_defaults(form: dict, answers: dict, llm_models) -> dict:
    """The answers with each llm field they leave out at the pick the Factory page starts it at.

    That is the project default when the project can call it, else the first model of the project's LLM gateway the field offers.
    A failed listing stops the command for a required field, and leaves a field that is not required at the project default, which is not checked.
    """
    for field in factory_spec.form_fields(form):
        key = field.get("key") or field["id"]
        if field["type"] != "llm" or factory_spec.value_at(answers, key) is not None:
            continue
        sources = field.get("sources") or factory_spec.LLM_SOURCES
        try:
            start = factory_spec.llm_start(llm_models(), sources)
        except click.ClickException:
            if factory_spec.is_required(field, form, answers):
                raise
            start = {"source": "DEFAULT"}
        _put(answers, key, start)
    return answers


def _ask(form: dict, start: dict, system: dict | None = None, llm_models=None) -> dict:
    """The answers to a form's questions, asked section by section; `start` holds a preset's answers by field id.

    The answers are nested at each field's key, as the Hopsworks UI sends them.
    An entry field offers the entries of `system`, the system.yaml a change is made to;
    with `fill`, the chosen entry's values are the defaults of the questions after it.
    """
    answers: dict = {}
    filled: dict = {}
    for section in form["sections"]:
        click.echo()
        click.echo(click.style(section["title"], bold=True))
        for field in section.get("fields") or []:
            key = field.get("key") or field["id"]
            # A required_when is read from the answers so far, a question not yet asked at its default.
            field = {
                **field,
                "required": factory_spec.is_required(field, form, answers),
            }
            if field["type"] == "account_env":
                _account_env(field)
                continue
            if field["type"] == "secrets":
                value = _secrets(field)
            elif field["type"] == "llm":
                value = build.ask_llm(
                    llm_models(),
                    start.get(field["id"]),
                    field["required"],
                    field["label"],
                    field.get("sources") or factory_spec.LLM_SOURCES,
                )
            elif field["type"] == "entry":
                value, entry = _ask_entry(field, system or {}, start.get(field["id"]))
                if field.get("fill"):
                    filled = entry
            else:
                default = factory_spec.value_at(filled, key) if filled else None
                if default is None:
                    default = start.get(field["id"], field.get("default"))
                value = _ask_field(field, default)
            if value is not None:
                _put(answers, key, value)
    return answers


def _ask_entry(field: dict, system: dict, default: Any) -> tuple[Any, dict]:
    offered = factory_spec.entries(system, field)
    if not offered:
        raise click.ClickException(
            f"{field['label']}: system.yaml has nothing at {field['from']} to choose from"
        )
    for i, entry in enumerate(offered, 1):
        click.echo(f"  {i}. {entry['label']} ({entry['value']})")
    values = [str(e["value"]) for e in offered]
    picked = click.prompt(
        field["label"],
        type=click.Choice(values),
        default=str(default) if str(default) in values else values[0],
    )
    entry = offered[values.index(picked)]
    return entry["value"], entry["entry"]


def _put(answers: dict, path: str, value: Any) -> None:
    *parents, last = path.split(".")
    node = answers
    for part in parents:
        node = node.setdefault(part, {})
    node[last] = value


def _ask_field(field: dict, default: Any, label: str | None = None) -> Any:
    """One answer, asked until it is valid; None for an optional question left empty."""
    label = label or field["label"]
    if field.get("help"):
        click.echo(click.style(f"  {field['help']}", dim=True))
    while True:
        value = _prompt(field, default, label)
        if value == "" or value == []:
            value = None
        found = factory_spec._field_problems(field, value, label)
        if not found:
            return value
        output.warn(found[0])


def _prompt(field: dict, default: Any, label: str) -> Any:
    kind = field["type"]
    options = [factory_spec._option_value(o) for o in field.get("options") or []]
    if kind == "boolean":
        return click.confirm(label, default=bool(default))
    if kind == "choice":
        return click.prompt(
            label,
            type=click.Choice(options),
            default=default if default in options else options[0],
        )
    if kind == "list":
        return _ask_list(field, default if isinstance(default, list) else [], label)
    if kind == "files":
        return _ask_files(options, default if isinstance(default, list) else [], label)
    if kind == "semantic_project":
        start = _semantic_start(default)
        create = start.get("create", True)
        if click.confirm(
            f"{label}: create a new one",
            default=None if create is None else create is not False,
        ):
            name = click.prompt(
                f"{label}: its name, empty for the system's name with underscores",
                default=start.get("name") or "",
                show_default=False,
                type=str,
            ).strip()
            return {"create": True, **({"name": name} if name else {})}
        name = click.prompt(
            f"{label}: the name of the project's one (hops semantic list)",
            default=start.get("name"),
            type=str,
        ).strip()
        ident = click.prompt(f"{label}: its id", default=start.get("id"), type=int)
        return {"create": False, "name": name, "id": ident}
    if kind == "repository":
        start = default if isinstance(default, dict) else {"create": True}
        if click.confirm("Create new GitHub repo", default=start.get("create", True)):
            return {"create": True}
        url = click.prompt(
            "URL of the GitHub, GitLab, Bitbucket or other git repository to store the code,"
            " or local to keep it in Hopsworks only",
            default="local" if start.get("local") else start.get("url") or "local",
            type=str,
        ).strip()
        if url in ("", "local"):
            return {"create": False, "local": True}
        return {"create": False, "url": url}
    shown = _shown(kind, default)
    hint = {
        "multichoice": f" ({', '.join(options)}; comma-separated)",
        "feature_group": " (name or name:version)",
        "feature_groups": " (name or name:version, comma-separated)",
        "directories": " (in the project, such as Resources/docs; comma-separated)",
        "datetime": " (UTC, such as 2025-01-01 or 2025-01-01T06:00Z)",
    }.get(kind, "")
    raw = click.prompt(
        label + hint, default=shown, show_default=bool(shown), type=str
    ).strip()
    if kind == "number":
        try:
            number = float(raw)
        except ValueError:
            return raw or None
        return int(number) if number.is_integer() else number
    if kind == "datetime":
        return factory_spec.utc_instant(raw) or raw or None
    if kind == "multichoice":
        return [v.strip() for v in raw.split(",") if v.strip()]
    if kind == "feature_group":
        return _feature_group(raw) if raw else None
    if kind == "feature_groups":
        return [_feature_group(v.strip()) for v in raw.split(",") if v.strip()]
    if kind == "directories":
        return [v.strip().rstrip("/") for v in raw.split(",") if v.strip()]
    return raw


def _shown(kind: str, default: Any) -> str:
    """A default as the prompt shows it and takes it back."""
    if default is None:
        return ""
    if kind in ("multichoice", "directories") and isinstance(default, list):
        return ",".join(map(str, default))
    if kind in ("feature_group", "feature_groups"):
        groups = default if isinstance(default, list) else [default]
        return ",".join(
            f"{g.get('name')}:{g.get('version', 1)}"
            for g in groups
            if isinstance(g, dict)
        )
    return str(default)


def _feature_group(text: str) -> dict:
    name, _, version = text.partition(":")
    return {"name": name, "version": int(version) if version.isdigit() else 1}


def _ask_list(field: dict, start: list, label: str) -> list:
    items = []
    item_label = field.get("item_label") or "entry"
    while True:
        wanted = len(items) < len(start) or len(items) < field.get("min_items", 0)
        if not click.confirm(f"{label}: add a {item_label}?", default=wanted):
            return items
        preset = start[len(items)] if len(items) < len(start) else {}
        item: dict = {}
        for sub in field.get("fields") or []:
            value = _ask_field(
                sub,
                preset.get(sub["id"], sub.get("default")),
                f"  {item_label} {len(items) + 1}: {sub['label']}",
            )
            if value is not None:
                _put(item, sub.get("key") or sub["id"], value)
        items.append(item)


def _semantic_start(default: Any) -> dict:
    """The semantic project answer to offer first.

    An older answer, a name as text, opens as the project's semantic project of that name when it has one, else as a new project of that name.
    When the project's semantic projects cannot be listed, the name stays unresolved, `create` None, and the member says whether it is new.
    """
    from hopsworks_common.client import exceptions

    if isinstance(default, dict):
        return default
    name = default.strip() if isinstance(default, str) else ""
    if not name:
        return {"create": True}
    try:
        found = (
            session.get_project(click.get_current_context())
            .get_semantic_layer_api()
            .get_project(name)
        )
    except exceptions.RestAPIError as error:
        output.warn(
            f"Could not look up the semantic project {name} ({error}); it may already "
            "exist, so say whether to create a new one."
        )
        return {"create": None, "name": name}
    if found is None:
        return {"create": True, "name": name}
    return {"create": False, "name": found.name, "id": found.id}


def _ask_files(kinds: list[str], start: list, label: str) -> list:
    """Files and directories of the project, each with one of `kinds` or none, for the system to classify; a directory with its subdirectories unless the user says not, and its patterns.

    What is not asked here of a preset item, such as an older item's `scan`, `language` or `role_addresses`, is kept as it was; its `kinds` becomes the `kind` asked.
    An older item without `dir` is offered as the form reads it, a directory unless its name ends in a format the documents job reads, so a directory such as `orders.v2` keeps its `recursive` and patterns.
    An item answered as a file keeps no `recursive` or patterns, and a pattern list accepted unchanged stays as it was.
    """
    items: list[dict] = []
    while True:
        if not click.confirm(
            f"{label}: add a file or directory?", default=len(items) < len(start)
        ):
            return items
        preset = start[len(items)] if len(items) < len(start) else {}
        preset = preset if isinstance(preset, dict) else {}
        where = f"  {label} {len(items) + 1}"
        path = (
            click.prompt(
                f"{where}: path in the project, such as Resources/handbooks",
                default=preset.get("path"),
                type=str,
            )
            .strip()
            .strip("/")
        )
        kind = factory_spec.file_kind(preset)
        item = {
            key: value for key, value in preset.items() if key not in ("kind", "kinds")
        }
        item["path"] = path
        while True:
            chosen = click.prompt(
                f"{where}: what it is, {', '.join(kinds)}, or empty for the system to classify it from its text",
                default=kind if kind in kinds else "",
                show_default=kind in kinds,
                type=str,
            ).strip()
            if not chosen or chosen in kinds:
                break
            click.echo(f"Choose one of {', '.join(kinds)}, or leave it empty.")
        if chosen:
            item["kind"] = chosen
        if not click.confirm(
            f"{where}: a directory?",
            default=factory_spec.file_is_directory({**preset, "path": path}),
        ):
            for key in ("dir", "recursive", "include", "exclude"):
                item.pop(key, None)
            items.append(item)
            continue
        item["dir"] = True
        if click.confirm(
            f"{where}: with its subdirectories?",
            default=preset.get("recursive", True),
        ):
            item.pop("recursive", None)
        else:
            item["recursive"] = False
        for name, question in (
            ("include", "only files matching"),
            ("exclude", "leave out files matching"),
        ):
            kept = preset.get(name)
            listed = (
                isinstance(kept, list) and factory_spec.file_patterns(kept) is not None
            )
            shown = ",".join(factory_spec.file_patterns(kept) or [])
            typed = click.prompt(
                f"{where}: {question} (patterns below it, comma-separated; * also matches /)",
                default=shown,
                show_default=False,
                type=str,
            )
            # Only typed text separates patterns with commas: a listed pattern may hold one.
            patterns = (
                kept if listed and typed == shown else factory_spec.file_patterns(typed)
            )
            if patterns:
                item[name] = patterns
            else:
                item.pop(name, None)
        items.append(item)


def _account_env(field: dict) -> None:
    """Ask for an account variable the build reads, unless the account has it, and save it there.

    Hopsworks sets account variables in every job, app and deployment the user
    starts, so the value never enters the answers, system.yaml or a Claude session.
    """
    from hopsworks_common.core import env_var_api

    env = field["env"]
    try:
        api = env_var_api.EnvVarsApi()
        present = {v.name for v in api.get_env_vars(include_value=False)}
    except Exception as exc:  # noqa: BLE001 - the build reads it later, or reports it missing
        output.warn(
            f"Could not read your account environment variables ({exc}); set {env} in "
            "Account settings, Environment variables, before the build needs it."
        )
        return
    if env in present:
        click.echo(
            click.style(
                f"  {field['label']}: {env} is saved in your account.", dim=True
            )
        )
        return
    secret = bool(field.get("secret"))
    while True:
        value = click.prompt(
            field["label"] + (" (not shown)" if secret else ""),
            default="" if secret else str(field.get("default") or ""),
            hide_input=secret,
            show_default=not secret,
        ).strip()
        if value or not field.get("required"):
            break
        output.warn(f"{field['label']} is required.")
    if value:
        api.set_env_var(env, value, visibility="PRIVATE")
        output.success(f"Saved {env} in your account settings.")


def _secrets(field: dict) -> list[str] | None:
    """Ask for secrets by name, save each value as a private account variable, and return the names.

    A name the account already holds keeps its value when none is typed; only the
    names reach the answers, so no value enters system.yaml or a Claude session.
    """
    from hopsworks_common.core import env_var_api

    if field.get("help"):
        click.echo(click.style(f"  {field['help']}", dim=True))
    api = env_var_api.EnvVarsApi()
    try:
        present = {v.name for v in api.get_env_vars(include_value=False)}
    except Exception as exc:  # noqa: BLE001 - every name is then asked with its value
        output.warn(f"Could not read your account environment variables ({exc}).")
        present = set()
    names: list[str] = []
    while True:
        name = click.prompt(
            f"{field['label']}: secret variable name (empty to finish)",
            default="",
            show_default=False,
        ).strip()
        if not name:
            if names or not field.get("required"):
                return names or None
            output.warn(f"{field['label']} is required.")
            continue
        if not factory_spec.ENV.match(name):
            output.warn(
                f"{name} is not an environment variable name (capitals, digits and underscores, starting with a letter)."
            )
            continue
        saved = name in present
        hint = " (saved in your account; empty keeps it)" if saved else ""
        value = click.prompt(
            f"  {name}{hint} (not shown)",
            default="",
            hide_input=True,
            show_default=False,
        ).strip()
        if value:
            api.set_env_var(name, value, visibility="PRIVATE")
            present.add(name)
            output.success(f"Saved {name} in your account settings.")
        elif not saved:
            output.warn(f"{name} needs a value: it is not saved in your account.")
            continue
        if name not in names:
            names.append(name)


def _built_with(definition: dict, target: Path) -> tuple[dict, dict]:
    """The system.yaml in `target`, and the definition of the factory version it was built with."""
    from hopsworks_common.core import factory_api

    doc = yaml.safe_load((target / "system.yaml").read_text(encoding="utf-8")) or {}
    name = definition["name"]
    recorded = doc.get("factory") or {}
    if recorded.get("name") not in (None, name):
        raise click.ClickException(
            f"{target.name} was built by the factory {recorded['name']}; "
            f"run `hops factory run {recorded['name']} {target.name}` instead"
        )
    if recorded.get("version") not in (None, definition.get("version")):
        definition = factory_api._get(name, recorded["version"])
    return doc, definition


def _request_change(
    ctx: click.Context,
    definition: dict,
    target: Path,
    change_id: str,
    answers_path: Path | None,
) -> None:
    """Record a pending change request in the system's system.yaml, from its answers; the build carries it out."""
    from datetime import datetime, timezone

    # A system keeps the factory version it was built with, but its changes are the current
    # version's: each request records the instructions it was made with.
    doc, _ = _built_with(definition, target)
    spec = definition["spec"]
    try:
        change = factory_spec.change_of(spec, change_id)
    except KeyError:
        known = ", ".join(c["id"] for c in spec.get("changes") or []) or "none"
        raise click.BadParameter(
            f"no change {change_id!r}; this factory has {known}", param_hint="--change"
        ) from None
    llm_models = _llm_models_once(ctx)
    answers = (
        _llm_defaults(change["form"], _read_answers(answers_path), llm_models)
        if answers_path
        else _ask(change["form"], {}, doc, llm_models=llm_models)
    )
    found = factory_spec.answer_problems(spec, answers, change["form"], doc)
    if found:
        raise click.ClickException("\n  ".join(["invalid answers:", *found]))
    _check_llm_picks(change["form"], answers, llm_models)
    request = {
        "id": change_id,
        "label": change["label"],
        "at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%MZ"),
        "answers": answers,
        "instructions": change["instructions"],
        "status": "pending",
    }
    system_doc.update(
        target, lambda current: current.setdefault("changes", []).append(request)
    )
    system_file = target / "system.yaml"
    if _in_git(target):
        subprocess.run(
            [
                "git",
                "-C",
                str(target),
                "commit",
                "-q",
                "-m",
                f"[{target.name}] request: {change['label']}",
                "--",
                "system.yaml",
            ],
            check=False,
            capture_output=True,
        )
    output.success(f"{change['label']} requested in {system_file}")


def _in_git(target: Path) -> bool:
    try:
        done = subprocess.run(
            ["git", "-C", str(target), "rev-parse", "--is-inside-work-tree"],
            check=False,
            capture_output=True,
            encoding="utf-8",
            errors="replace",
        )
    except OSError:  # No git installed, as is common on Windows.
        return False
    return done.returncode == 0


def _resume(ctx: click.Context, definition: dict, target: Path, launch: bool) -> None:
    """Start or resume the build of the system recorded in `target`, with the factory version it was built with."""
    _, definition = _built_with(definition, target)
    name = definition["name"]
    output.info(f"Resuming {target.name} from {target / 'system.yaml'}.")
    builtin = (definition["spec"].get("build") or {}).get("builtin")
    if builtin == "mlsystem":
        build.resume(ctx, target, launch)
    elif builtin in ("analytics-bronze", "analytics-silver", "analytics-gold"):
        layer = builtin.removeprefix("analytics-")
        analytics._launch(target, launch, f"/hops-{layer} {target.name}")
    elif builtin == "analytics-semantic":
        analytics._launch(target, launch, f"/hops-semantic-layer {target.name}")
    else:
        _write_build_files(target, definition, definition["spec"], target.name)
        analytics._launch(target, launch, f"/hops-factory-{name} {target.name}")


def _resume_if_recorded(
    ctx: click.Context, definition: dict, slug: object, launch: bool
) -> Path | None:
    """Resume the ML system `slug` when its system.yaml is in the working directory, and return its directory."""
    if not isinstance(slug, str) or not factory_spec.SLUG.fullmatch(slug):
        return None
    target = Path.cwd() / slug
    if not (target / "system.yaml").is_file():
        return None
    system_doc.check(target)
    _resume(ctx, definition, target, launch)
    return target


# endregion


def create_system(
    ctx: click.Context, definition: dict, answers: dict, launch: bool
) -> Path:
    """Create a system with a factory from its answers; returns its directory.

    A factory whose build is a built-in's (mlsystem, analytics-bronze|silver|gold|semantic, and any
    clone of them) hands the answers that built-in knows, with the factory's constant answers,
    to that built-in's create; the rest are recorded as `requirements.extra`, with the factory's
    instructions, in system.yaml. Any other factory writes system.yaml itself and starts Claude
    Code on the command generated from its instructions.

    Args:
        ctx: Click context.
        definition: The factory's definition, as the registry returns it.
        answers: The answers of its form.
        launch: Start Claude Code on the system.

    Returns:
        The system's directory.
    """
    spec = definition["spec"]
    build_spec = spec.get("build") or {}
    builtin = build_spec.get("builtin")
    merged = {**answers, **(build_spec.get("answers") or {})}
    if builtin == "mlsystem":
        resumed = _resume_if_recorded(ctx, definition, merged.get("slug"), launch)
        if resumed is not None:
            return resumed
    found = factory_spec.answer_problems(spec, answers)
    if found:
        raise click.ClickException("\n  ".join(["invalid answers:", *found]))
    if not builtin:
        return _create_own(ctx, definition, spec, answers, launch)
    known = BUILTIN_KEYS[builtin]
    ctx.meta[factory_spec.META] = {
        "name": definition["name"],
        "version": definition["version"],
        "digest": _digest(definition),
        "instructions": build_spec.get("instructions"),
        "extra": {k: v for k, v in merged.items() if k not in known},
    }
    data = {k: v for k, v in merged.items() if k in known}
    create = {
        "mlsystem": build.create,
        "analytics-bronze": analytics.create_bronze,
        "analytics-silver": analytics.create_silver,
        "analytics-gold": analytics.create_gold,
        "analytics-semantic": analytics.create_semantic,
    }[builtin]
    return create(ctx, data, launch)


# The answers each built-in build reads; a factory's other answers are its own.
BUILTIN_KEYS = {
    "mlsystem": build.ANSWER_KEYS,
    "analytics-bronze": analytics.BRONZE_KEYS,
    "analytics-silver": analytics.ANSWER_KEYS,
    "analytics-gold": analytics.GOLD_KEYS,
    "analytics-semantic": analytics.SEMANTIC_KEYS,
}


def _create_own(
    ctx: click.Context,
    definition: dict,
    spec: dict,
    answers: dict,
    launch: bool,
) -> Path:
    from hopsworks_common.client import exceptions

    name, version = definition["name"], definition["version"]
    slug = factory_spec.slug_of(spec, answers)
    target = Path.cwd() / slug
    system_file = target / "system.yaml"
    if system_file.exists():
        system_doc.check(target)
        _resume(ctx, definition, target, launch)
        return target
    created = not target.exists()
    target.mkdir(parents=True, exist_ok=True)
    # A blueprint knows its phases' minutes better than the factory: its fixed
    # answers carry them as phase_minutes, which are estimates, not requirements.
    answers = dict(answers)
    phase_minutes = answers.pop("phase_minutes", None) or {}
    phases = [
        {k: p[k] for k in ("key", "label", "minutes") if k in p} for p in spec["phases"]
    ]
    for phase in phases:
        if phase["key"] in phase_minutes:
            phase["minutes"] = phase_minutes[phase["key"]]
    doc: dict = {
        "schema_version": 1,
        "factory": {
            "name": name,
            "version": version,
            "digest": _digest(definition),
            "phases": phases,
        },
        "system": {
            "name": slug.replace("-", " ").capitalize(),
            "slug": slug,
            "version": "0.1.0",
            "status": "draft",
        },
        "requirements": {
            **answers,
            **((spec.get("build") or {}).get("answers") or {}),
        },
    }
    for phase in phases:
        doc.setdefault(phase["key"], {})["status"] = "pending"
    system_doc.create(target, doc)
    if factory_spec.creates_repo(answers.get("repo")):
        factory_spec.trust(target)
    _write_build_files(target, definition, spec, slug)
    output.success(f"Recorded in {system_file}")
    try:
        mlsystem.register(ctx, target, slug, name)
    except exceptions.RestAPIError as exc:
        # Resuming skips registration, so a system Hopsworks refused must not stay recorded.
        if created:
            shutil.rmtree(target, ignore_errors=True)
        else:
            system_file.unlink(missing_ok=True)
        if getattr(exc, "error_code", None) == NEEDS_PLATFORM_INTELLIGENCE:
            raise click.ClickException(
                _needs_platform_intelligence(name, _reason(exc.user_message))
            ) from exc
        raise click.ClickException(
            f"Hopsworks refused to register {slug}, so it is not recorded: "
            f"{exc.user_message or exc}"
        ) from exc
    except Exception as exc:  # noqa: BLE001 - the system is recorded either way
        output.warn(
            f"Not registered in the project's Factory ({exc}); run `hops factory system register {shlex.quote(str(target))} --factory {name}`."
        )
    analytics._launch(target, launch, f"/hops-factory-{name} {slug}")
    return target


def _digest(definition: dict) -> str | None:
    """The sha256 of the definition's YAML text as fetched, which the registry checks against the version it stores."""
    text = definition.get("definition")
    return system_doc.sha256(text) if isinstance(text, str) else None


def _write_build_files(target: Path, definition: dict, spec: dict, slug: str) -> None:
    """The system's AGENTS.md and the slash command its agent builds it with (Copilot reads `.claude/commands` in the system's directory too)."""
    name = definition["name"]
    build_spec = spec.get("build") or {}
    skills = build_spec.get("skills") or []
    values = {
        "{name}": name,
        "{title}": spec.get("title", name),
        "{version}": str(definition["version"]),
        "{slug}": slug,
        "{phases}": ", ".join(f"`{p['key']}` ({p['label']})" for p in spec["phases"]),
        "{skills}": (
            "- Load these skills before you start: "
            + ", ".join(f"**{s}**" for s in skills)
            + ".\n"
            if skills
            else ""
        ),
    }
    text = TEMPLATE.read_text(encoding="utf-8")
    for key, value in values.items():
        text = text.replace(key, value)
    # Last, so nothing in the user's instructions is read as a placeholder.
    text = text.replace("{instructions}", build_spec.get("instructions", "").strip())
    commands = target / ".claude" / "commands"
    commands.mkdir(parents=True, exist_ok=True)
    (commands / f"hops-factory-{name}.md").write_text(text, encoding="utf-8")
    agents = target / "AGENTS.md"
    if not agents.exists():
        agents.write_text(
            f"# {slug}\n\n"
            f"Built by the {spec.get('title', name)} factory (`{name}`) from `system.yaml`.\n"
            f"Build or resume it with `hops factory launch -- /hops-factory-{name} {slug}` in this directory.\n",
            encoding="utf-8",
        )


# endregion
