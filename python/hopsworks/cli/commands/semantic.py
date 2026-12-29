"""``hops semantic``: Semantic Layer projects, builds, tags, discovery, MetricFlow SQL queries, tests and Superset dashboards.

Wraps ``project.get_semantic_layer_api()``.
``query`` and ``sql`` take one MetricFlow SQL statement, or ``--saved-query`` to name a saved query.
``catalog``, ``metrics``, ``saved-queries``, ``search`` and ``objects`` read what the current build serves.
``init`` scaffolds ``knowledge:`` YAML over feature groups, optionally in a new private GitHub repository cloned through Hopsworks git.
``export list|run`` shows and runs the exports that write saved queries into feature groups, and ``connect`` prints what an Arrow Flight SQL client needs.
``transfer-ownership`` hands a semantic project, and so the identity its export jobs run as, to another Data Owner.
``history`` lists the queries run on a semantic project over every API.
"""

from __future__ import annotations

import contextlib
import hmac
import json
import os
import posixpath
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

import click
from hopsworks.cli import github_host, output, session
from hopsworks.cli.commands import fg as fg_cmd
from hopsworks.cli.commands import git as git_cmd
from hopsworks.cli.sql_command import SqlCommand
from hopsworks_common.client.exceptions import (
    GitException,
    JobExecutionException,
    SemanticBuildException,
    SemanticLayerException,
)


if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from hopsworks_common.semantic_layer import SemanticBuild, SemanticProject


@click.group("semantic")
def semantic_group() -> None:
    """Semantic Layer: datasets and metrics over feature groups, compiled from YAML and queried with MetricFlow SQL."""


def _api(ctx: click.Context) -> Any:
    return session.get_project(ctx).get_semantic_layer_api()


def _semantic_project(ctx: click.Context, name: str) -> SemanticProject:
    sp = _api(ctx).get_project(name)
    if sp is None:
        raise click.ClickException(
            f"No semantic project named '{name}'. Run `hops semantic list`."
        )
    return sp


def _split(
    _ctx: click.Context, _param: click.Parameter, values: tuple[str, ...]
) -> list[str] | None:
    """Flatten a repeatable, comma-separated option into one list."""
    items = [item.strip() for value in values for item in value.split(",")]
    return [item for item in items if item] or None


def _build_label(build: SemanticBuild | None) -> str:
    return f"{build.id} {build.status}" if build else "-"


def _parse_tags(
    _ctx: click.Context, _param: click.Parameter, values: tuple[str, ...]
) -> dict[str, Any] | None:
    """Read repeated ``NAME=VALUE`` options into tags, each value JSON or a plain string."""
    tags = {}
    for value in values:
        name, sep, raw = value.partition("=")
        if not sep or not name.strip():
            raise click.BadParameter(
                f"expected NAME=VALUE, got {value!r}", param_hint="--tag"
            )
        tags[name.strip()] = output.parse_tag_value(raw)
    return tags or None


# How long past the gateway's session cache, a minute when the gateway does not say, a test waits
# for the gateway to serve the build it compiled.
_SESSION_SECONDS = 60
_SERVING_MARGIN_SECONDS = 30
_SERVING_POLL_SECONDS = 5
# Where init clones a repository, and writes a scaffold unless --path names another directory.
_SEMANTIC_DIR = "Resources/semantic"
_CLONE_TIMEOUT_SECONDS = 600
# The `user:token@` part of any URL in a text.
_URL_LOGIN = re.compile(r"(?<=://)[^/\s@]+@")


# region Projects


@semantic_group.command("list")
@click.pass_context
def list_cmd(ctx: click.Context) -> None:
    """List the project's semantic projects with their current and newest builds.

    Args:
        ctx: Click context.
    """
    projects = _api(ctx).get_projects()
    if output.JSON_MODE:
        output.print_json([sp.to_dict() for sp in projects])
        return
    output.print_table(
        ["NAME", "ID", "MODE", "CURRENT BUILD", "LATEST BUILD", "ROOT PATH"],
        [
            [
                sp.name,
                sp.id,
                sp.deployment_mode,
                sp.current_build_id or "-",
                _build_label(sp.latest_build),
                sp.root_path,
            ]
            for sp in projects
        ],
    )
    for sp in projects:
        if sp.missing_mandatory_tags:
            output.warn(
                "%s lacks mandatory tags: %s (hops semantic tag set %s <name> <value>).",
                sp.name,
                ", ".join(sp.missing_mandatory_tags),
                sp.name,
            )


@semantic_group.command("create")
@click.argument("name")
@click.option(
    "--path",
    "root_path",
    required=True,
    help="Directory of the definitions, relative to the project, under /hopsfs/, "
    "or /Projects/<project>/...",
)
@click.option(
    "--git-repository-id",
    type=int,
    help="Hopsworks git repository that holds --path; detected from the path by default.",
)
@click.option(
    "--mode",
    type=click.Choice(["FOLLOW", "PINNED"], case_sensitive=False),
    default="FOLLOW",
    show_default=True,
    help="FOLLOW serves every new valid build; PINNED serves a build until "
    "another is promoted.",
)
@click.option(
    "--tag",
    "tags",
    multiple=True,
    callback=_parse_tags,
    metavar="NAME=VALUE",
    help="Schematised tag to attach, the value JSON or a plain string; repeatable. "
    "Pass the mandatory semantic project tags here, or the create is refused.",
)
@click.pass_context
def create_cmd(
    ctx: click.Context,
    name: str,
    root_path: str,
    git_repository_id: int | None,
    mode: str,
    tags: dict[str, Any] | None,
) -> None:
    """Register a directory of semantic definitions and start its first compile.

    A compile reads the `knowledge:` YAML files, the saved-query `.sql` files and the pages under the directory.

    Args:
        ctx: Click context.
        name: Semantic project name.
        root_path: Directory of the definitions.
        git_repository_id: Hopsworks git repository holding the directory.
        mode: Deployment mode.
        tags: Tags to attach in the same request.
    """
    sp = _api(ctx).create_project(
        name,
        root_path,
        git_repository_id=git_repository_id,
        deployment_mode=mode.upper(),
        **({"tags": tags} if tags else {}),
    )
    if output.JSON_MODE:
        output.print_json(sp.to_dict())
        return
    output.success(
        "Created semantic project %s (id=%s) on %s; its first compile runs in the "
        "background. Follow it with `hops semantic builds %s`.",
        sp.name,
        sp.id,
        sp.root_path,
        sp.name,
    )


@semantic_group.command("delete")
@click.argument("name")
@click.option("--yes", is_flag=True, help="Skip confirmation.")
@click.pass_context
def delete_cmd(ctx: click.Context, name: str, yes: bool) -> None:
    """Delete a semantic project and its builds; the YAML files stay in place.

    Args:
        ctx: Click context.
        name: Semantic project name.
        yes: Skip confirmation when True.
    """
    if not yes and not output.JSON_MODE:
        click.confirm(f"Delete semantic project {name} and its builds?", abort=True)
    _api(ctx).delete_project(name)
    if output.JSON_MODE:
        output.print_json({"deleted": name})
        return
    output.success("Deleted semantic project %s.", name)


@semantic_group.command("show")
@click.argument("name")
@click.pass_context
def show_cmd(ctx: click.Context, name: str) -> None:
    """Show a semantic project's settings, the build that answers queries, and whether it is stale.

    Args:
        ctx: Click context.
        name: Semantic project name.
    """
    sp = _semantic_project(ctx, name)
    try:
        serving = sp.serving()
        served = f"build {serving.build_id}" + (
            " (stale: the newest compile is invalid or running)"
            if serving.stale
            else ""
        )
    except SemanticLayerException as exc:
        serving = None
        served = exc.error_msg or str(exc)
    tags = sp.get_tags()
    if output.JSON_MODE:
        output.print_json(
            {
                **sp.to_dict(),
                "tags": tags,
                "serving": serving.to_dict() if serving else None,
            }
        )
        return
    output.print_table(
        ["FIELD", "VALUE"],
        [
            ["name", sp.name],
            ["id", sp.id],
            ["root path", sp.root_path],
            ["git repository", sp.git_repository_id or "-"],
            ["mode", sp.deployment_mode],
            ["owner", sp.owner or "-"],
            ["current build", sp.current_build_id or "-"],
            ["latest build", _build_label(sp.latest_build)],
            ["gateway serves", served],
            ["tags", ", ".join(sorted(tags)) or "-"],
            ["missing mandatory tags", ", ".join(sp.missing_mandatory_tags) or "-"],
        ],
    )


@semantic_group.command("update")
@click.argument("name")
@click.option("--path", "root_path", help="New directory of the definitions.")
@click.option(
    "--mode",
    type=click.Choice(["FOLLOW", "PINNED"], case_sensitive=False),
    help="New deployment mode.",
)
@click.pass_context
def update_cmd(
    ctx: click.Context,
    name: str,
    root_path: str | None,
    mode: str | None,
) -> None:
    """Change a semantic project's root path or deployment mode.

    A new root path compiles the definitions again in the background.

    Args:
        ctx: Click context.
        name: Semantic project name.
        root_path: New directory of the definitions.
        mode: New deployment mode.
    """
    if root_path is None and mode is None:
        raise click.UsageError("Give at least one of --path and --mode.")
    sp = _semantic_project(ctx, name).update(
        root_path=root_path,
        deployment_mode=mode.upper() if mode else None,
    )
    if output.JSON_MODE:
        output.print_json(sp.to_dict())
        return
    output.success(
        "Updated semantic project %s: %s, %s.",
        sp.name,
        sp.root_path,
        sp.deployment_mode,
    )
    if root_path is not None:
        output.info(
            "It compiles again; follow it with `hops semantic builds %s`.", sp.name
        )


@semantic_group.command("transfer-ownership")
@click.argument("name")
@click.argument("email")
@click.option("--yes", is_flag=True, help="Skip confirmation.")
@click.pass_context
def transfer_ownership_cmd(
    ctx: click.Context, name: str, email: str, yes: bool
) -> None:
    """Hand a semantic project over to another Data Owner, as whom its export jobs then run.

    You and the new owner must both be Data Owners whose project role allows
    Semantic layer: Run exports.

    Args:
        ctx: Click context.
        name: Semantic project name.
        email: Email address of the Data Owner who becomes the owner.
        yes: Skip confirmation when True.
    """
    sp = _semantic_project(ctx, name)
    if not yes and not output.JSON_MODE:
        click.confirm(
            f"Hand semantic project {name} over from {sp.owner or 'no owner'} to "
            f"{email}? Its export jobs will run as {email}.",
            abort=True,
        )
    sp = sp.transfer_ownership(email)
    if output.JSON_MODE:
        output.print_json(sp.to_dict())
        return
    output.success("Semantic project %s is now owned by %s.", sp.name, sp.owner)


@semantic_group.command(
    "init",
    epilog="""\b
Examples:
  hops semantic init sales --from-fg orders --from-fg customers:2
      writes Resources/semantic/sales/models/sales.yml and registers it
  hops semantic init sales --from-fg orders --repo new
      the same in a new private GitHub repository, cloned through Hopsworks git
  hops semantic init sales --repo https://github.com/acme/metrics.git
      clones an existing repository into Resources/semantic/ and registers it
""",
)
@click.argument("name")
@click.option(
    "--from-fg",
    "from_fg",
    multiple=True,
    metavar="FG[:VERSION]",
    help="Scaffold a dataset for this feature group, at its latest version "
    "unless one is given; repeatable.",
)
@click.option(
    "--path",
    "root_path",
    help="HopsFS directory to write the scaffold to, relative to the project, under "
    f"/hopsfs/, or /Projects/<project>/...; default {_SEMANTIC_DIR}/<name>.",
)
@click.option(
    "--repo",
    help="'new' for a new private GitHub repository (needs the GitHub CLI logged "
    "in, or a GitHub token saved in your Hopsworks account), or the URL of an "
    "existing repository to clone and register.",
)
@click.option(
    "--mode",
    type=click.Choice(["FOLLOW", "PINNED"], case_sensitive=False),
    default="FOLLOW",
    show_default=True,
    help="FOLLOW serves every new valid build; PINNED serves a build until "
    "another is promoted.",
)
@click.option(
    "--tag",
    "tags",
    multiple=True,
    callback=_parse_tags,
    metavar="NAME=VALUE",
    help="Schematised tag to attach to the semantic project; repeatable.",
)
@click.option(
    "--yes",
    is_flag=True,
    help="With --repo new, create the repository and register your GitHub CLI "
    "token with Hopsworks without asking. --no-save-login keeps the token from being registered.",
)
@click.option(
    "--save-login/--no-save-login",
    "save_login",
    default=None,
    help="With --repo new and no GitHub token in your Hopsworks account: register your GitHub CLI "
    "token as it, for every project, job and terminal of yours, without asking; or never, and "
    "create nothing instead. Asked when neither is given, unless --yes.",
)
@click.option(
    "--account",
    help="With --repo new, the GitHub account the repository must be created under: "
    "a login of another account is not used.",
)
@click.pass_context
def init_cmd(
    ctx: click.Context,
    name: str,
    from_fg: tuple[str, ...],
    root_path: str | None,
    repo: str | None,
    mode: str,
    tags: dict[str, Any] | None,
    yes: bool,
    save_login: bool | None,
    account: str | None,
) -> None:
    """Scaffold semantic definitions over feature groups, register them as a semantic project, and compile it.

    Each --from-fg feature group becomes a dataset in models/<name>.yml: it reads the feature group with ref() at its version, takes its primary key, and counts its rows in a row_count calculation.
    A SUM calculation per numeric feature is written commented out: uncomment the ones to serve.
    With --repo new the project lives in a new private GitHub repository, hops-semantic-<name>
    or the next free name, cloned through Hopsworks git into Resources/semantic/, so a pull
    recompiles it and each build records its commit. The repository is created with the GitHub
    CLI's own login, or without one with the GitHub token saved in your account (Account settings >
    Git providers), on the cluster's GitHub host and pushed over HTTPS. Hopsworks clones with the
    token registered in your account; when there is none, init registers the GitHub CLI's
    `gh auth token`, after asking, unless that token can delete repositories or GitHub does not
    say what it may do: then `hops git provider login` saves a login for the account first.
    With --account, the repository is created under that GitHub account or not at all.
    With --no-save-login the GitHub CLI's token is never registered: without a token in your account nothing is created.

    Args:
        ctx: Click context.
        name: Semantic project name, also the name of its definition file.
        from_fg: Feature groups to scaffold, each name[:version].
        root_path: HopsFS directory of the scaffold.
        repo: 'new', or the URL of an existing repository.
        mode: Deployment mode.
        tags: Tags to attach to the semantic project.
        yes: Skip the confirmations of --repo new.
        save_login: Whether the GitHub CLI's token may be registered as the account's, asked when not given.
        account: The GitHub account a new repository must be created under.
    """
    if account is not None and (repo is None or repo.lower() != "new"):
        raise click.UsageError("--account is for --repo new.")
    if save_login is not None and (repo is None or repo.lower() != "new"):
        raise click.UsageError("--save-login and --no-save-login are for --repo new.")
    existing = repo is not None and repo.lower() != "new"
    if repo is not None and root_path is not None:
        raise click.UsageError(
            f"--path is where a scaffold is written; with --repo the repository is cloned into {_SEMANTIC_DIR}/<repository>."
        )
    if existing and from_fg:
        raise click.UsageError(
            "--from-fg scaffolds a new project; an existing repository (--repo <url>) is registered as it is."
        )
    if existing and "@" in urlparse(repo).netloc:
        raise click.UsageError(
            "--repo takes the repository URL without a username or token; Hopsworks clones "
            "with the token registered for the provider (`hops git provider set`)."
        )
    api = _api(ctx)
    if api.get_project(name) is not None:
        raise click.ClickException(
            f"Semantic project '{name}' already exists; `hops semantic show {name}` shows it."
        )
    # Checked before anything is created, so a refused registration leaves no files, clone or repository.
    missing = sorted(api._mandatory_tags() - set(tags or {}))
    if missing:
        raise click.ClickException(
            f"Semantic projects here must carry the tags {', '.join(missing)}; pass each with "
            "--tag NAME=VALUE."
        )
    url = repo if existing else None
    git_repository_id = None
    externals = []
    if existing:
        clone = _clone(
            ctx, repo, git_cmd.provider_for_host(urlparse(repo).hostname or "")
        )
        path, git_repository_id = clone.path, clone.id
    else:
        feature_groups = [fg_cmd._get_fg(ctx, *_fg_ref(ref)) for ref in from_fg]
        # Refused before anything is created: no compile resolves these.
        # The backend resolves an external feature group only over a table, not a SQL query or a path.
        refused = []
        for fg in feature_groups:
            label = fg_cmd._fg_type_label(fg)
            if label == "spine":
                refused.append(
                    f"{fg.name} version {fg.version}: a spine group holds no rows for a dataset to read"
                )
            elif label == "external":
                source = fg_cmd._source_to_dict(fg)
                if source["query"] or not source["table"]:
                    refused.append(
                        f"{fg.name} version {fg.version}: an external feature group over a SQL query or a path "
                        "has no table for a dataset to read"
                    )
                else:
                    externals.append(f"{fg.name} version {fg.version}")
        if refused:
            raise click.ClickException("; ".join(refused) + ".")
        files = _scaffold(
            name,
            feature_groups,
            getattr(session.get_feature_store(ctx), "name", None),
        )
        if repo is None:
            path = _write_scaffold(ctx, root_path or f"{_SEMANTIC_DIR}/{name}", files)
        else:
            path, git_repository_id, url = _new_repo(
                ctx, name, files, yes, account, save_login
            )
    try:
        sp = api.create_project(
            name,
            path,
            git_repository_id=git_repository_id,
            deployment_mode=mode.upper(),
            **({"tags": tags} if tags else {}),
        )
    except Exception as exc:
        tag_args = "".join(
            f" --tag {shlex.quote(f'{k}={json.dumps(v) if not isinstance(v, str) else v}')}"
            for k, v in (tags or {}).items()
        )
        raise click.ClickException(
            f"Registering {name} failed: {exc}. The definitions are in {path}; once the cause is "
            f"fixed, register them with `hops semantic create {name} --path {shlex.quote(path)}"
            f"{tag_args}`."
        ) from exc
    build = None
    # A scaffold without feature groups has no dataset to serve yet.
    if existing or from_fg:
        try:
            build = sp.compile(wait=True)
        except SemanticBuildException as exc:
            build = exc.build
        if build.status == "VALID" and build.warning_count and build.issues is None:
            build = sp.get_build(build.id)
    if output.JSON_MODE:
        output.print_json(
            {
                "semantic_project": sp.to_dict(),
                "repository": url,
                "build": build.to_dict() if build else None,
            }
        )
    else:
        output.success(
            "Created semantic project %s on %s%s.",
            sp.name,
            sp.root_path,
            f", cloned from {url}" if url else "",
        )
        if build:
            _render_build(build)
        if externals and any(
            issue.rule == "RELATION"
            for issue in (build.issues if build else None) or []
        ):
            output.info(
                "An external feature group (%s) resolves only through a catalog Trino has loaded from its data "
                "source: a project catalog a Data Owner creates with `create_trino_catalog()`, or one another "
                "project shares with this one. A data source with credentials_mode PROVIDED yields only private "
                "catalogs, which no build reads.",
                ", ".join(externals),
            )
        if not existing:
            output.info(
                "%s models/%s.yml, then run `hops semantic compile %s --wait`.",
                "Uncomment the calculations to serve in"
                if from_fg
                else "Add datasets to",
                name,
                name,
            )
    if build and build.status != "VALID":
        ctx.exit(1)


# endregion

# region Tags


@semantic_group.group("tag")
def tag_group() -> None:
    """Schematised tags on a semantic project; a metric's tags are set in its definition."""


@tag_group.command("list")
@click.argument("name")
@click.pass_context
def tag_list_cmd(ctx: click.Context, name: str) -> None:
    """List the tags attached to a semantic project.

    Args:
        ctx: Click context.
        name: Semantic project name.
    """
    tags = _semantic_project(ctx, name).get_tags()
    if output.JSON_MODE:
        output.print_json(tags)
        return
    output.print_table(
        ["NAME", "VALUE"],
        [[tag, json.dumps(value, default=str)] for tag, value in tags.items()],
    )


@tag_group.command("get")
@click.argument("name")
@click.argument("tag")
@click.pass_context
def tag_get_cmd(ctx: click.Context, name: str, tag: str) -> None:
    """Print the value of one tag of a semantic project, as JSON.

    Args:
        ctx: Click context.
        name: Semantic project name.
        tag: Tag schema name.
    """
    value = _semantic_project(ctx, name).get_tag(tag)
    if value is None:
        raise click.ClickException(f"Semantic project '{name}' has no tag '{tag}'.")
    click.echo(json.dumps(value, indent=2 if output.JSON_MODE else None, default=str))


@tag_group.command("set")
@click.argument("name")
@click.argument("tag")
@click.argument("value")
@click.pass_context
def tag_set_cmd(ctx: click.Context, name: str, tag: str, value: str) -> None:
    """Attach a tag to a semantic project, or replace its value.

    Args:
        ctx: Click context.
        name: Semantic project name.
        tag: Tag schema name.
        value: Tag value, JSON or a plain string.
    """
    parsed = output.parse_tag_value(value)
    _semantic_project(ctx, name).add_tag(tag, parsed)
    if output.JSON_MODE:
        output.print_json({"name": tag, "value": parsed})
        return
    output.success("Set tag %s on semantic project %s.", tag, name)


@tag_group.command("delete")
@click.argument("name")
@click.argument("tag")
@click.pass_context
def tag_delete_cmd(ctx: click.Context, name: str, tag: str) -> None:
    """Remove a tag from a semantic project.

    Args:
        ctx: Click context.
        name: Semantic project name.
        tag: Tag schema name.
    """
    _semantic_project(ctx, name).delete_tag(tag)
    if output.JSON_MODE:
        output.print_json({"deleted": tag})
        return
    output.success("Removed tag %s from semantic project %s.", tag, name)


# endregion

# region Builds


def _render_build(build: SemanticBuild) -> None:
    if output.JSON_MODE:
        output.print_json(build.to_dict())
        return
    summary = (
        f"Build {build.id}: {build.status} "
        f"({build.error_count or 0} errors, {build.warning_count or 0} warnings)"
        + (f" at commit {build.git_commit}" if build.git_commit else "")
    )
    if build.status == "VALID":
        output.success(summary)
    elif build.status == "COMPILING":
        output.info(summary)
    else:
        output.error(summary)
    if build.issues:
        output.print_table(
            ["LEVEL", "RULE", "LOCATION", "ELEMENT", "MESSAGE"],
            [
                [
                    issue.level,
                    issue.rule or "-",
                    ":".join(
                        str(part)
                        for part in (issue.file, issue.line, issue.column)
                        if part is not None
                    )
                    or "-",
                    issue.element or "-",
                    issue.message,
                ]
                for issue in build.issues
            ],
        )


@semantic_group.command("compile")
@click.argument("name")
@click.option(
    "--wait",
    "--fail-on-error",
    "wait",
    is_flag=True,
    help="Wait for the compile, show its issues, and exit 1 when the build is "
    "INVALID or FAILED. --fail-on-error is the same flag.",
)
@click.pass_context
def compile_cmd(ctx: click.Context, name: str, wait: bool) -> None:
    """Compile a semantic project's definitions into a new build.

    Args:
        ctx: Click context.
        name: Semantic project name.
        wait: Block until the compile ends, and exit 1 unless the build is VALID.
    """
    sp = _semantic_project(ctx, name)
    try:
        build = sp.compile(wait=wait)
    except SemanticBuildException as exc:
        _render_build(exc.build)
        ctx.exit(1)
    if wait and build.warning_count and build.issues is None:
        build = sp.get_build(build.id)
    _render_build(build)
    if not wait and not output.JSON_MODE:
        output.info(
            "Follow it with `hops semantic builds %s`, or pass --wait.", sp.name
        )


@semantic_group.command("builds")
@click.argument("name")
@click.pass_context
def builds_cmd(ctx: click.Context, name: str) -> None:
    """List a semantic project's builds, newest first; * marks the one answering queries.

    Args:
        ctx: Click context.
        name: Semantic project name.
    """
    sp = _semantic_project(ctx, name)
    builds = sp.get_builds()
    if output.JSON_MODE:
        output.print_json(
            [{**b.to_dict(), "current": b.id == sp.current_build_id} for b in builds]
        )
        return
    output.print_table(
        [
            "ID",
            "STATUS",
            "CURRENT",
            "COMMIT",
            "ERRORS",
            "WARNINGS",
            "CREATED",
            "CREATOR",
        ],
        [
            [
                b.id,
                b.status,
                "*" if b.id == sp.current_build_id else "",
                b.git_commit or "-",
                b.error_count or 0,
                b.warning_count or 0,
                b.created or "-",
                b.creator or "-",
            ]
            for b in builds
        ],
    )


@semantic_group.command("build")
@click.argument("name")
@click.argument("build_id", type=int)
@click.pass_context
def build_cmd(ctx: click.Context, name: str, build_id: int) -> None:
    """Show one build with its validation issues, each at its file and line.

    Args:
        ctx: Click context.
        name: Semantic project name.
        build_id: Build id, from `hops semantic builds`.
    """
    _render_build(_semantic_project(ctx, name).get_build(build_id))


@semantic_group.command("promote")
@click.argument("name")
@click.argument("build_id", type=int)
@click.pass_context
def promote_cmd(ctx: click.Context, name: str, build_id: int) -> None:
    """Make a valid build the one that answers queries.

    Args:
        ctx: Click context.
        name: Semantic project name.
        build_id: Id of a VALID build.
    """
    sp = _semantic_project(ctx, name).promote(build_id)
    if output.JSON_MODE:
        output.print_json(sp.to_dict())
        return
    output.success("Build %s now answers queries on %s.", sp.current_build_id, sp.name)


# endregion

# region Discovery


@semantic_group.command("catalog")
@click.argument("name")
@click.option(
    "--table",
    help="Only this table: a dataset, entity, constellation or saved query.",
)
@click.pass_context
def catalog_cmd(ctx: click.Context, name: str, table: str | None) -> None:
    """List the tables of a semantic project's current build and their fields, one row per field.

    A statement reads a metric field with AGG(<field>), a relationship, or a role with a target, as <field>.<field of the target>, and any other field by its name.

    Args:
        ctx: Click context.
        name: Semantic project name.
        table: Name of the one table to list.
    """
    catalog = _semantic_project(ctx, name).catalog(table=table)
    if output.JSON_MODE:
        output.print_json(catalog)
        return
    output.print_table(
        ["TABLE", "TYPE", "FIELD", "KIND", "DATATYPE", "TARGET"],
        [
            [
                listed["name"],
                listed.get("type") or "-",
                field["name"],
                field.get("kind") or "-",
                field.get("datatype") or "-",
                field.get("target") or "-",
            ]
            for listed in catalog.get("tables") or []
            for field in listed.get("fields") or []
        ],
    )


@semantic_group.command("metrics")
@click.argument("name")
@click.option(
    "--tag",
    "tags",
    multiple=True,
    help="Only metrics whose definitions set this tag schema; repeat for several, "
    "all of which must be set.",
)
@click.pass_context
def metrics_cmd(ctx: click.Context, name: str, tags: tuple[str, ...]) -> None:
    """List the metrics of a semantic project's current build, with the tag schemas each sets.

    A metric is read from its table with AGG(<field>), as in `SELECT AGG(revenue) FROM orders`.

    Args:
        ctx: Click context.
        name: Semantic project name.
        tags: Tag schema names the metrics must set.
    """
    metrics = _semantic_project(ctx, name).list_metrics(tags=list(tags) or None)
    if output.JSON_MODE:
        output.print_json(metrics)
        return
    output.print_table(
        ["TABLE", "METRIC", "LABEL", "DATATYPE", "TAGS"],
        [
            [
                m["table"],
                m["name"],
                m.get("label") or "-",
                m.get("datatype") or "-",
                ",".join(sorted(m.get("tags") or {})) or "-",
            ]
            for m in metrics
        ],
    )


def _export_target(export: dict[str, Any] | None) -> str:
    if not export:
        return "-"
    target = f"{export.get('featureGroup')} v{export.get('version')}"
    return target if export.get("enabled", True) else f"{target} (disabled)"


@semantic_group.command("saved-queries")
@click.argument("name")
@click.pass_context
def saved_queries_cmd(ctx: click.Context, name: str) -> None:
    """List the saved queries of a semantic project's current build, with the feature group each exports to.

    Run one with --saved-query on `hops semantic query` or `sql`, or read it as a table in a statement of your own.

    Args:
        ctx: Click context.
        name: Semantic project name.
    """
    saved_queries = _semantic_project(ctx, name).list_saved_queries()
    if output.JSON_MODE:
        output.print_json(saved_queries)
        return
    output.print_table(
        ["NAME", "LABEL", "COLUMNS", "EXPORT"],
        [
            [
                q["name"],
                q.get("label") or "-",
                ",".join(q.get("columns") or []) or "-",
                _export_target(q.get("export")),
            ]
            for q in saved_queries
        ],
    )


@semantic_group.command("search")
@click.argument("name")
@click.argument("text")
@click.option(
    "--type",
    "types",
    multiple=True,
    help="Only objects of this type, as MetricFlow names it, such as Dataset, "
    "Calculation, Metric or Page; repeatable.",
)
@click.option(
    "--limit",
    type=click.IntRange(1, 100),
    default=10,
    show_default=True,
    help="Most results to list.",
)
@click.option(
    "--offset",
    type=click.IntRange(min=0),
    default=0,
    show_default=True,
    help="Results to skip; a page that is not the last says the offset of the next.",
)
@click.pass_context
def search_cmd(
    ctx: click.Context,
    name: str,
    text: str,
    types: tuple[str, ...],
    limit: int,
    offset: int,
) -> None:
    """Search the definitions of a semantic project's current build by their names, labels and descriptions.

    `hops semantic objects` prints the definitions of the ids it lists.

    Args:
        ctx: Click context.
        name: Semantic project name.
        text: Text to search for.
        types: Object types to keep.
        limit: Most results to list.
        offset: Results to skip.
    """
    found = _semantic_project(ctx, name).search(
        text, limit=limit, offset=offset, types=list(types) or None
    )
    if output.JSON_MODE:
        output.print_json(found)
        return
    output.print_table(
        ["ID", "TYPE", "LABEL", "PARENT", "SCORE", "DESCRIPTION"],
        [
            [
                hit["id"],
                hit.get("type") or "-",
                hit.get("label") or "-",
                hit.get("parent") or "-",
                "-"
                if not isinstance(hit.get("score"), (int, float))
                else f"{hit['score']:.3f}",
                output.first_line(hit.get("description")),
            ]
            for hit in found.get("results") or []
        ],
    )
    if found.get("next_offset") is not None:
        output.info(
            "%s matches; the next page is --offset %s.",
            found.get("total"),
            found["next_offset"],
        )


@semantic_group.command("objects")
@click.argument("name")
@click.argument("ids", nargs=-1, required=True, metavar="ID")
@click.pass_context
def objects_cmd(ctx: click.Context, name: str, ids: tuple[str, ...]) -> None:
    """Print the definitions of objects of a semantic project's current build as JSON, by id.

    An id comes from `hops semantic search`, or is written by kind and name, such as dataset:orders or metric:orders:revenue.
    An id the build has no object for prints as null.

    Args:
        ctx: Click context.
        name: Semantic project name.
        ids: One to 100 object ids.
    """
    objects = _semantic_project(ctx, name).get_objects(list(ids))
    output.print_json(objects)
    missing = [i for i in ids if objects.get(i) is None]
    if missing:
        output.warn("The current build has no object %s.", ", ".join(missing))


# endregion

# region Queries


_saved_query_option = click.option(
    "--saved-query",
    "saved_query",
    help="Name of a saved query (hops semantic saved-queries), instead of a statement.",
)


def _statement(statement: str | None, saved_query: str | None) -> dict[str, str]:
    """The SDK arguments for a MetricFlow SQL statement or a saved query.

    Raises:
        click.UsageError: Unless exactly one of the two is given.
    """
    if statement is not None and not statement.strip():
        statement = None
    if statement is not None and saved_query is not None:
        raise click.UsageError(
            "Give a statement or --saved-query, not both: a saved query is a statement of its own."
        )
    if saved_query is not None:
        return {"saved_query": saved_query}
    if statement is None:
        raise click.UsageError(
            'Give a MetricFlow SQL statement, such as "SELECT AGG(revenue) FROM orders", '
            "or --saved-query."
        )
    return {"sql": statement}


_QUERY_EXAMPLES = """\b
Examples:
  hops semantic {command} sales "SELECT customer.country AS country, AGG(revenue) AS revenue
      FROM orders WHERE status <> 'cancelled' GROUP BY 1 ORDER BY 2 DESC LIMIT 10"
  hops semantic {command} sales "SELECT DATE_TRUNC('month', ordered_at) AS month,
      AGG(revenue) AS revenue FROM orders GROUP BY 1"
  hops semantic {command} sales --saved-query revenue_by_country
"""


@semantic_group.command(
    "sql", cls=SqlCommand, epilog=_QUERY_EXAMPLES.format(command="sql")
)
@click.argument("name")
@click.argument("statement", required=False)
@_saved_query_option
@click.pass_context
def sql_cmd(
    ctx: click.Context, name: str, statement: str | None, saved_query: str | None
) -> None:
    """Print the Trino SQL a MetricFlow SQL statement or a saved query compiles to, without running it.

    A statement is one SELECT over the semantic project's tables: a metric is read with AGG(<metric>), and a field across a relationship as <relationship>.<field>.

    Args:
        ctx: Click context.
        name: Semantic project name.
        statement: One MetricFlow SQL query.
        saved_query: Saved query name, instead of a statement.
    """
    request = _statement(statement, saved_query)
    sql = _semantic_project(ctx, name).sql(**request)
    if output.JSON_MODE:
        output.print_json({"sql": sql})
        return
    click.echo(sql)


@semantic_group.command(
    "query", cls=SqlCommand, epilog=_QUERY_EXAMPLES.format(command="query")
)
@click.argument("name")
@click.argument("statement", required=False)
@_saved_query_option
@click.option(
    "--output",
    "-o",
    "fmt",
    type=click.Choice(["table", "json", "csv"]),
    default="table",
    show_default=True,
    help="How to print the rows; --json is the same as --output json.",
)
@click.option(
    "--no-cache",
    is_flag=True,
    help="Run the query on the engine even when the gateway's result cache holds it.",
)
@click.pass_context
def query_cmd(
    ctx: click.Context,
    name: str,
    statement: str | None,
    saved_query: str | None,
    fmt: str,
    no_cache: bool,
) -> None:
    """Run a MetricFlow SQL statement or a saved query as you on the query engine and print the rows.

    A statement is one SELECT over the semantic project's tables: a metric is read with AGG(<metric>), and a field across a relationship as <relationship>.<field>.
    `hops semantic sql` prints the Trino SQL it compiles to.

    Args:
        ctx: Click context.
        name: Semantic project name.
        statement: One MetricFlow SQL query.
        saved_query: Saved query name, instead of a statement.
        fmt: table, json or csv.
        no_cache: Skip the gateway's result cache.
    """
    import pandas as pd

    request = _statement(statement, saved_query)
    df = _semantic_project(ctx, name).query(
        **request, cache=not no_cache, dataframe_type="pandas"
    )
    if output.JSON_MODE or fmt == "json":
        # NaN is not JSON; a missing value prints as null.
        output.print_json(
            df.astype(object).where(df.notna(), None).to_dict(orient="records")
        )
    elif fmt == "csv":
        df.to_csv(sys.stdout, index=False)
    else:
        output.print_table(
            [str(column) for column in df.columns],
            [
                ["" if pd.isna(value) else str(value) for value in row]
                for row in df.itertuples(index=False)
            ],
        )


# endregion

# region Superset


@semantic_group.command(
    "dashboard",
    epilog="""\b
Examples:
  hops semantic dashboard sales --table orders --metric revenue --metric order_count \\
      --group-by status --time-column ordered_at
  hops semantic dashboard sales --saved-query revenue_by_country --title "Revenue"
""",
)
@click.argument("name")
@click.option("--table", help="Dataset or constellation whose metrics to chart.")
@click.option(
    "--metric",
    "metrics",
    multiple=True,
    callback=_split,
    help="Metric of --table to chart, by its field name; repeatable or "
    "comma-separated, one to eight.",
)
@click.option(
    "--group-by",
    "group_by",
    multiple=True,
    callback=_split,
    help="Column of --table for the breakdown table and the native filters, such as "
    "status, or a related dataset's, such as customer.country; repeatable or "
    "comma-separated; the first text column by default.",
)
@click.option(
    "--time-column",
    help="Date or timestamp column of --table the charts over time read; its first "
    "one by default.",
)
@click.option(
    "--saved-query",
    "saved_query",
    help="Show a saved query's rows in a table, instead of charting --table and "
    "--metric.",
)
@click.option(
    "--title",
    help="Dashboard title; by default named after the semantic project and the "
    "metrics or the saved query. A dashboard of yours with this title is updated "
    "in place.",
)
@click.pass_context
def dashboard_cmd(
    ctx: click.Context,
    name: str,
    table: str | None,
    metrics: list[str] | None,
    group_by: list[str] | None,
    time_column: str | None,
    saved_query: str | None,
    title: str | None,
) -> None:
    """Build a Superset dashboard of a table's metrics, or of a saved query, on your semantic connection in Superset, and print its URL.

    Needs semantic dashboards on.
    The dashboard has a line chart per metric over --time-column, a big number for the first metric, a breakdown table and native filters, and you own it.

    Args:
        ctx: Click context.
        name: Semantic project name.
        table: Dataset or constellation of the metrics.
        metrics: Metric field names of the table.
        group_by: Columns of the table, or paths to a related dataset's, for the breakdown table and the filters.
        time_column: Date or timestamp column of the table for the charts over time.
        saved_query: Saved query name, instead of a table and its metrics.
        title: Dashboard title.
    """
    if saved_query and (table or metrics or group_by or time_column):
        raise click.UsageError(
            "--saved-query shows the saved query's own columns: leave out --table, "
            "--metric, --group-by and --time-column."
        )
    if not saved_query and not (table and metrics):
        raise click.UsageError("Give --table and --metric, or --saved-query.")
    sp = _semantic_project(ctx, name)
    if saved_query:
        dashboard = sp.create_dashboard(saved_query=saved_query, title=title)
    else:
        dashboard = sp.create_dashboard(
            table=table,
            metrics=metrics,
            group_by=group_by,
            time_column=time_column,
            title=title,
        )
    if output.JSON_MODE:
        output.print_json(dashboard)
        return
    click.echo(
        f'Created dashboard {dashboard["id"]} "{dashboard["title"]}": {dashboard["url"]}'
    )


# endregion

# region History


@semantic_group.command("history")
@click.argument("name")
@click.option(
    "--user",
    help="User name whose queries to list; only Data Owners can list other users' queries.",
)
@click.option(
    "--status",
    type=click.Choice(["SUCCEEDED", "FAILED", "CANCELLED"], case_sensitive=False),
    multiple=True,
    help="Only queries with this status; repeat for several.",
)
@click.option(
    "--limit", type=int, default=50, show_default=True, help="Most queries listed."
)
@click.pass_context
def history_cmd(
    ctx: click.Context,
    name: str,
    user: str | None,
    status: tuple[str, ...],
    limit: int,
) -> None:
    """List the most recent queries run on a semantic project, newest first, over every API.

    Members see their own queries, Data Owners everyone's.

    Args:
        ctx: Click context.
        name: Semantic project name.
        user: User name to filter by.
        status: Statuses to keep.
        limit: Maximum number of queries.
    """
    frame = _semantic_project(ctx, name).query_history(
        limit=limit, status=list(status) or None, user=user
    )
    records = frame.astype(object).where(frame.notna(), None).to_dict(orient="records")
    if output.JSON_MODE:
        output.print_json(
            [
                {
                    **r,
                    "started_at": _iso(r["started_at"]),
                    "finished_at": _iso(r["finished_at"]),
                }
                for r in records
            ]
        )
        return
    output.print_table(
        [
            "STARTED",
            "USER",
            "SURFACE",
            "STATUS",
            "MS",
            "ROWS",
            "CACHE",
            "QUERY",
            "ERROR",
        ],
        [
            [
                _iso(r["started_at"]),
                r["user"] or "-",
                r["surface"],
                r["status"],
                r["duration_ms"],
                "-" if r["rows"] is None else r["rows"],
                r["cache"],
                _history_query(r["request"]),
                output.first_line(r["error"]),
            ]
            for r in records
        ],
    )


def _iso(value: Any) -> str | None:
    return None if value is None else value.isoformat()


def _history_query(request: Any) -> str:
    """A recorded request in a line: its statement, or the saved query it ran."""
    if isinstance(request, dict):
        if request.get("savedQuery"):
            return f"saved query {request['savedQuery']}"
        request = request.get("sql")
    if isinstance(request, str) and request.strip():
        return " ".join(request.split())
    return "-"


# endregion

# region Exports and clients


@semantic_group.group("export")
def export_group() -> None:
    """Exports: feature groups that jobs fill with a saved query's rows, defined under meta.hopsworks.export in the saved query's config header."""


@export_group.command("list")
@click.argument("name")
@click.pass_context
def export_list_cmd(ctx: click.Context, name: str) -> None:
    """List the exports of a semantic project's current build, with each one's last run.

    Args:
        ctx: Click context.
        name: Semantic project name.
    """
    exports = _semantic_project(ctx, name).exports()
    if output.JSON_MODE:
        output.print_json([export.to_dict() for export in exports])
        return
    output.print_table(
        [
            "NAME",
            "SAVED QUERY",
            "FEATURE GROUP",
            "SCHEDULE",
            "LOOKBACK",
            "STATUS",
            "LAST RUN",
            "ROWS",
            "MESSAGE",
        ],
        [
            [
                export.name,
                export.saved_query,
                f"{export.feature_group} v{export.version}",
                export.schedule or "on demand",
                export.lookback or "-",
                export.last_status or "-",
                export.last_run or "-",
                "-" if export.last_rows is None else export.last_rows,
                output.first_line(export.last_message),
            ]
            for export in exports
        ],
    )


@export_group.command("run")
@click.argument("name")
@click.argument("export")
@click.option("--wait", is_flag=True, help="Wait for the run and print its outcome.")
@click.pass_context
def export_run_cmd(ctx: click.Context, name: str, export: str, wait: bool) -> None:
    """Run an export now through its job, outside its schedule; needs the Data Owner role.

    Args:
        ctx: Click context.
        name: Semantic project name.
        export: Export name.
        wait: Wait for the job execution to end.
    """
    sp = _semantic_project(ctx, name)
    try:
        execution = sp.run_export(export, wait=wait)
    except JobExecutionException as exc:
        raise click.ClickException(
            f"The run of export {export} failed: {exc}. "
            f"`hops semantic export list {name}` says why."
        ) from exc
    outcome = (
        next((e for e in sp.exports() if e.name == export), None) if wait else None
    )
    if output.JSON_MODE:
        output.print_json(
            {
                "execution_id": execution.id,
                "state": execution.state,
                "export": outcome.to_dict() if outcome else None,
            }
        )
        return
    if outcome is None:
        output.success("Started export %s (execution #%s).", export, execution.id)
        return
    output.success(
        "Export %s %s: %s rows. %s",
        export,
        outcome.last_status,
        "-" if outcome.last_rows is None else outcome.last_rows,
        outcome.last_message or "",
    )


@semantic_group.command("connect")
@click.argument("name")
@click.option(
    "--ca-path",
    help="File to write the cluster's CA certificate to, when its certificates come "
    "from a private CA.",
)
@click.pass_context
def connect_cmd(ctx: click.Context, name: str, ca_path: str | None) -> None:
    """Print what an Arrow Flight SQL client needs to reach a semantic project, apart from an API key.

    That is the catalog and schema of its tables, the Flight host and port, the JDBC URL, the ADBC URI, the gateway's REST URL, and the CA certificate to trust.
    The client also needs an API key with the FEATURESTORE and TRINO scopes, and sends MetricFlow SQL.

    Args:
        ctx: Click context.
        name: Semantic project name.
        ca_path: Where to write the CA certificate.
    """
    info = _semantic_project(ctx, name).connection_info(ca_path=ca_path)
    if output.JSON_MODE:
        output.print_json(info)
        return
    output.print_table(
        ["FIELD", "VALUE"],
        [
            [field, "-" if info.get(key) is None else info[key]]
            for field, key in (
                ("catalog", "catalog"),
                ("schema", "schema"),
                ("flight host", "flight_host"),
                ("flight port", "flight_port"),
                ("jdbc url", "jdbc_url"),
                ("adbc uri", "adbc_uri"),
                ("rest url", "rest_url"),
                ("ca path", "ca_path"),
            )
        ],
    )


# endregion

# region Tests


def _metric_names(
    ctx: click.Context, param: click.Parameter, values: tuple[str, ...]
) -> list[str] | None:
    """Read --metric as ``_split`` does, each name ``<table>.<field>``."""
    names = _split(ctx, param, values)
    for name in names or []:
        table, dot, field = name.partition(".")
        if not (table and dot and field):
            raise click.BadParameter(
                f"expected <table>.<field>, got {name!r}", param_hint="--metric"
            )
    return names


def _await_serving(sp: SemanticProject, build_id: int) -> tuple[int, int]:
    """Wait for the gateway to serve `build_id`; return the build it serves when the wait ends, and the seconds the wait could last."""
    started = time.monotonic()
    serving = sp.serving()
    waited = (serving.session_seconds or _SESSION_SECONDS) + _SERVING_MARGIN_SECONDS
    while serving.build_id != build_id and time.monotonic() < started + waited:
        time.sleep(_SERVING_POLL_SECONDS)
        serving = sp.serving()
    return serving.build_id, waited


def _outcome(name: str, kind: str, error: Exception | None = None) -> dict[str, Any]:
    if error is None:
        return {"name": name, "kind": kind, "status": "PASS"}
    message = getattr(error, "error_msg", None) or str(error)
    return {"name": name, "kind": kind, "status": "FAIL", "error": message}


def _test_metrics(
    sp: SemanticProject,
    table: str,
    fields: list[str],
    group_by: Mapping[str, Sequence[str]],
) -> dict[str, dict[str, Any]]:
    """Run the metrics `fields` of `table` on the query engine, and say for each, by its ``<table>.<field>`` name, whether it ran.

    They run together in one statement, ``SELECT AGG(<field>), ... FROM <table>``, which reads the table once.
    When that statement fails, each metric runs on its own, to name the ones that fail and why.
    A metric that ``group_by`` gives a grouping runs on its own in that grouping, for one row of the answer.
    """

    def run(asked: list[str], keys: Sequence[str] = ()) -> None:
        selected = ", ".join([*keys, *(f"AGG({_column(field)})" for field in asked)])
        grouped = (
            f" GROUP BY {', '.join(str(i) for i in range(1, len(keys) + 1))} LIMIT 1"
            if keys
            else ""
        )
        sp.query(
            f"SELECT {selected} FROM {_column(table)}{grouped}",
            cache=False,
            dataframe_type="python",
        )

    ran = {}
    ungrouped = [field for field in fields if not group_by.get(f"{table}.{field}")]
    if len(ungrouped) > 1:
        with contextlib.suppress(SemanticLayerException):
            run(ungrouped)
            ran = {
                f"{table}.{field}": _outcome(f"{table}.{field}", "metric")
                for field in ungrouped
            }
    for field in fields:
        name = f"{table}.{field}"
        if name in ran:
            continue
        try:
            run([field], group_by.get(name) or ())
            ran[name] = _outcome(name, "metric")
        except SemanticLayerException as exc:
            ran[name] = _outcome(name, "metric", exc)
    return ran


def _test_saved_query(sp: SemanticProject, name: str) -> dict[str, Any]:
    try:
        sp.sql(saved_query=name)
    except SemanticLayerException as exc:
        return _outcome(name, "saved_query", exc)
    return _outcome(name, "saved_query")


@semantic_group.command("test")
@click.argument("name")
@click.option(
    "--metric",
    "metrics",
    multiple=True,
    callback=_metric_names,
    metavar="TABLE.FIELD",
    help="Only this metric, as hops semantic metrics names it; repeatable or "
    "comma-separated. Saved queries are then not compiled.",
)
@click.option(
    "--no-compile",
    is_flag=True,
    help="Test the build that answers queries now, without compiling first.",
)
@click.pass_context
def test_cmd(
    ctx: click.Context, name: str, metrics: list[str] | None, no_compile: bool
) -> None:
    """Compile, then run every metric once on the query engine and compile every saved query; exit 1 if anything fails.

    A compile checks the definitions against the feature groups; running each metric as you also catches what only the query engine sees, such as a type it cannot aggregate or a feature group you cannot read.
    Each metric runs as SELECT AGG(<field>) FROM <table>, ungrouped, so its feature groups are read whole: narrow it with --metric on large data.
    A metric with a window that orders by a column, such as a running total, runs grouped by that column.
    The metrics of one table run together in one statement; when it fails, they run one by one, so the table names each metric that fails and why.
    Each saved query is compiled to its SQL, without running it.
    The metrics run on the build just compiled, so the command exits 1 when that build does not answer queries: a PINNED project before its promote, or a gateway still serving the previous build.
    --no-compile tests the build that answers queries now.

    Args:
        ctx: Click context.
        name: Semantic project name.
        metrics: Metric names to run, each <table>.<field>.
        no_compile: Skip the compile.
    """
    sp = _semantic_project(ctx, name)
    if not no_compile:
        try:
            build = sp.compile(wait=True)
        except SemanticBuildException as exc:
            _render_build(exc.build)
            ctx.exit(1)
        if not output.JSON_MODE:
            _render_build(build)
        if sp.current_build_id != build.id:
            output.error(
                "Build %s does not answer queries until it is promoted "
                "(hops semantic promote %s %s); --no-compile tests build %s, which does.",
                build.id,
                name,
                build.id,
                sp.current_build_id,
            )
            ctx.exit(1)
        served, waited = _await_serving(sp, build.id)
        if served != build.id:
            output.error(
                "The gateway still serves build %s, not build %s, after %s s; "
                "run the test again once it serves the new build.",
                served,
                build.id,
                waited,
            )
            ctx.exit(1)
    listed = sp.list_metrics()
    group_by = {m["name"]: m.get("group_by") for m in listed}
    if metrics:
        pairs = [tuple(metric.split(".", 1)) for metric in dict.fromkeys(metrics)]
        saved_queries = []
    else:
        pairs = [(m["table"], m["field"]) for m in listed]
        saved_queries = [q["name"] for q in sp.list_saved_queries()]
    if not pairs and not saved_queries:
        output.error(
            "Semantic project %s defines no metric and no saved query, so there is "
            "nothing to test.",
            name,
        )
        ctx.exit(1)
    by_table: dict[str, list[str]] = {}
    for table, field in pairs:
        by_table.setdefault(table, []).append(field)
    ran = {}
    for table, fields in by_table.items():
        ran.update(_test_metrics(sp, table, fields, group_by))
    results = [ran[f"{table}.{field}"] for table, field in pairs]
    results += [_test_saved_query(sp, query) for query in saved_queries]
    failed = [r for r in results if r["status"] == "FAIL"]
    if output.JSON_MODE:
        output.print_json(results)
    else:
        output.print_table(
            ["NAME", "KIND", "STATUS", "DETAIL"],
            [
                [
                    r["name"],
                    r["kind"].replace("_", " "),
                    r["status"],
                    output.first_line(r["error"]) if "error" in r else "",
                ]
                for r in results
            ],
        )
        summary = ", ".join(
            f"{sum(r['status'] == 'PASS' for r in kept)} of {len(kept)} {what}"
            for what, kept in (
                ("metrics ran", [r for r in results if r["kind"] == "metric"]),
                (
                    "saved queries compiled",
                    [r for r in results if r["kind"] == "saved_query"],
                ),
            )
            if kept
        )
        if failed:
            output.error(summary)
        else:
            output.success(summary)
    if failed:
        ctx.exit(1)


# endregion

# region Scaffold

_NUMERIC_TYPES = frozenset(
    {
        "tinyint",
        "smallint",
        "int",
        "integer",
        "bigint",
        "float",
        "double",
        "real",
        "decimal",
    }
)
_IDENTIFIER = re.compile(r"^[a-z][a-z0-9_]*$")
# SQL's reserved words, such as `order`, `date` or `value`: a dataset named so is suffixed, and a column
# named so is quoted in an expression.
_SQL_KEYWORDS = frozenset(
    """
    abs all allocate allow alter and any are array array_max_cardinality as asensitive
    asof asymmetric at atomic authorization avg begin begin_frame begin_partition
    between bigint binary bit blob boolean both by call called cardinality cascaded
    case cast ceil ceiling char char_length character character_length check classifier
    clob close coalesce collate collect column commit condition connect constraint
    contains convert corr corresponding count covar_pop covar_samp create cross cube
    cume_dist current current_row current_transform_group_for_type cursor cycle date
    datetime day deallocate dec decimal declare default define delete dense_rank deref
    describe deterministic disallow disconnect distinct double drop dynamic each
    element else empty end end_frame end_partition equals escape every except exec
    execute exists exp explain extend external extract false fetch filter first_value
    float floor for foreign frame_row free friday from full function fusion get global
    grant group grouping groups having hold hour identity import in indicator initial
    inner inout insensitive insert int integer intersect intersection interval into is
    join json_array json_arrayagg json_exists json_object json_objectagg json_query
    json_scope json_value lag language large last_value lateral lead leading left like
    like_regex limit ln local lower match match_condition match_number match_recognize
    matches max measure measures member merge method min minus minute mod modifies
    module monday month multiset national natural nchar nclob new next no none
    normalize not nth_value ntile null nullif numeric occurrences_regex octet_length of
    offset old omit on one only open or order ordinal out outer over overlaps overlay
    parameter partition pattern per percent percent_rank percentile_cont
    percentile_disc period permute portion position position_regex power precedes
    precision prepare prev primary procedure qualify range rank reads real recursive
    ref references referencing regr_avgx regr_avgy regr_count regr_intercept regr_r2
    regr_slope regr_sxx regr_sxy regr_syy release reset result return returns revoke
    right rollback rollup row row_number rows running safe_cast safe_offset
    safe_ordinal saturday savepoint scope scroll search second seek select sensitive
    set show similar skip smallint some specific specifictype sql sqlexception sqlstate
    sqlwarning sqrt start static stddev_pop stddev_samp stream submultiset subset
    substring substring_regex succeeds sum sunday symmetric system system_time table
    tablesample then thursday time timestamp timezone_hour timezone_minute tinyint to
    trailing translate translate_regex translation treat trigger trim trim_array true
    truncate try_cast tuesday uescape union unique unknown unnest unsigned update upper
    upsert using uuid value value_of values var_pop var_samp varbinary varchar variant
    varying versioning wednesday when whenever where width_bucket window with within
    without year
    """.split()  # noqa: SIM905 - one word per line would take 368 lines
) | frozenset(
    # What sqlglot's Trino dialect (30.40) reads as a function without parentheses, its parser's
    # NO_PAREN_FUNCTIONS and NO_PAREN_FUNCTION_PARSERS, or refuses as a bare column, the names
    # the UI's catalog quotes too: unquoted, a column named current_date would read as today's
    # date in every row.
    """
    connect_by_root current_catalog current_date current_path current_schema current_time
    current_timestamp current_user glob ilike localtime localtimestamp lock notnull
    partitioned_by regexp returning rlike uncache xor
    """.split()  # noqa: SIM905
)
# Plain YAML scalars that a YAML 1.1 reader takes for a boolean or null rather than a name.
_YAML_WORDS = frozenset({"y", "n", "yes", "no", "on", "off", "true", "false", "null"})


def _fg_ref(ref: str) -> tuple[str, int | None]:
    name, sep, version = ref.rpartition(":")
    if not sep:
        return ref, None
    if not version.isdigit():
        raise click.BadParameter(
            f"expected FG or FG:VERSION, got {ref!r}", param_hint="--from-fg"
        )
    return name, int(version)


def _base_type(hive_type: str | None) -> str:
    return re.split(r"[(<]", (hive_type or "").lower(), maxsplit=1)[0].strip()


def _snake(raw: str) -> str:
    """``raw`` in lower snake case, starting with a letter and ending with a letter or digit, with no ``__``."""
    name = re.sub(r"[^a-z0-9]+", "_", raw.lower()).strip("_")
    return name if name[:1].isalpha() else f"f_{name}".rstrip("_")


def _valid_name(name: str) -> bool:
    """Whether a ``_snake`` name can stand unquoted as a table name in a MetricFlow SQL statement."""
    return name not in _SQL_KEYWORDS


def _element_name(raw: str) -> str:
    """``raw`` as a name a build accepts and a statement reads unquoted, suffixed ``_value`` when it is an SQL keyword."""
    name = _snake(raw)
    return name if _valid_name(name) else f"{name}_value"


def _column(raw: str) -> str:
    """A name as an SQL identifier: bare when it reads as one, else double-quoted."""
    if _IDENTIFIER.match(raw) and raw not in _SQL_KEYWORDS:
        return raw
    return '"' + raw.replace('"', '""') + '"'


def _yaml_quoted(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _yaml_name(name: str) -> str:
    """``name`` as a YAML scalar that reads back as the same string."""
    if _IDENTIFIER.match(name) and name not in _YAML_WORDS:
        return name
    return _yaml_quoted(name)


def _claim(name: str, prefix: str, free: Callable[[str], bool]) -> str:
    """``name``, or ``<prefix>_<name>`` when it is not free, numbered when that is not free either."""
    candidate, n = name, 1
    while not free(candidate):
        candidate = f"{prefix}_{name}" if n == 1 else f"{prefix}_{name}_{n}"
        n += 1
    return candidate


def _scaffold(
    name: str, feature_groups: Sequence[Any], own_feature_store: str | None = None
) -> dict[str, str]:
    """The definition file of a semantic project with one dataset per feature group, keyed by its path in the project.

    Each dataset reads its feature group with ``ref()`` and pins its version in ``meta.hopsworks``, so a new version changes no metric until the YAML does.
    Its primary key is the feature group's, and its one calculation is ``row_count``, a ``COUNT(*)``.
    A ``SUM`` per numeric feature outside the primary key and the event time is written commented out, for the author to choose, name and describe.
    Dataset names are the feature group names in lower snake case, suffixed ``_value`` when they are SQL keywords, and with the version when two feature groups share one.
    A calculation name that a feature of its dataset already has is prefixed with the dataset's name.

    Args:
        name: The semantic project's name, also the file's.
        feature_groups: Feature groups, with ``name``, ``version``, ``features``, ``primary_key``, ``event_time``, ``description`` and ``feature_store_name``.
        own_feature_store: The project's feature store; a feature group in another is named with its feature store.

    Returns:
        ``models/<name>.yml``.
    """
    path = f"models/{name}.yml"
    if not feature_groups:
        return {
            path: "# Add one dataset per feature group under `datasets:`; the hops-semantic skill has the format.\n"
            "knowledge:\n"
            "  datasets: []\n"
        }
    lines = [
        "# One dataset per feature group. Uncomment the calculations to serve, give them labels and",
        f"# descriptions, then run `hops semantic compile {name} --wait`.",
        "# A calculation carries schematised tags in meta.hopsworks.tags, tag schema name to value.",
        "knowledge:",
        "  datasets:",
    ]
    names: set[str] = set()
    for fg in feature_groups:
        dataset = _element_name(fg.name)
        if dataset in names:
            dataset = _claim(
                f"{dataset}_v{fg.version}", dataset, lambda c: c not in names
            )
        names.add(dataset)
        lines += _dataset(fg, dataset, own_feature_store)
    return {path: "\n".join(lines) + "\n"}


def _dataset(fg: Any, dataset: str, own_feature_store: str | None) -> list[str]:
    """The YAML lines of the dataset ``dataset`` over the feature group ``fg``."""
    primary_key = list(fg.primary_key or [])
    taken = {feature.name for feature in fg.features}

    def claim(calculation: str) -> str:
        claimed = _claim(calculation, dataset, lambda c: c not in taken)
        taken.add(claimed)
        return claimed

    lines = [f"    - name: {dataset}"]
    if fg.description:
        lines.append(f"      description: {json.dumps(fg.description)}")
    lines += [
        f"      source: ref('{fg.name}')",
        "      meta:",
        "        hopsworks:",
        f"          version: {fg.version}",
    ]
    feature_store = getattr(fg, "feature_store_name", None)
    if feature_store and own_feature_store and feature_store != own_feature_store:
        lines.append(f"          feature_store: {feature_store}")
    if primary_key:
        lines.append(
            f"      primary_key: [{', '.join(_yaml_name(c) for c in primary_key)}]"
        )
    lines += [
        "      calculations:",
        f"        - name: {claim('row_count')}",
        "          expr: COUNT(*)",
        f"          description: {json.dumps(f'Rows of feature group {fg.name}.')}",
    ]
    skipped = {*primary_key, fg.event_time}
    for feature in fg.features:
        if feature.name in skipped or _base_type(feature.type) not in _NUMERIC_TYPES:
            continue
        column = _column(feature.name)
        expr = f"SUM({column})"
        lines += [
            f"        # - name: {claim(f'total_{_snake(feature.name)}')}",
            f"        #   expr: {expr if column == feature.name else _yaml_quoted(expr)}",
        ]
    return lines


def _write_local(directory: Path, files: dict[str, str]) -> Path:
    for relative, content in files.items():
        target = directory / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    return directory


def _ensure_dir(datasets: Any, directory: str) -> None:
    parts = directory.strip("/").split("/")
    # /Projects/<project> exists; each directory below it is created when missing.
    for depth in range(3, len(parts) + 1):
        current = "/" + "/".join(parts[:depth])
        if not datasets.exists(current):
            datasets.mkdir(current)


def _write_scaffold(ctx: click.Context, path: str, files: dict[str, str]) -> str:
    """Upload the scaffold to the HopsFS directory ``path``, which must not exist; return its absolute path."""
    absolute = posixpath.normpath(_api(ctx)._absolute_path(path))
    if absolute.count("/") < 3:
        raise click.ClickException(
            f"--path {path} names no directory inside a project's dataset."
        )
    datasets = session.get_project(ctx).get_dataset_api()
    if datasets.exists(absolute):
        raise click.ClickException(
            f"{absolute} already exists. Pass another --path, or register it as it is "
            f"with `hops semantic create <name> --path {path}`."
        )
    parent, _, leaf = absolute.rpartition("/")
    _ensure_dir(datasets, parent)
    with tempfile.TemporaryDirectory() as tmp:
        datasets.upload(str(_write_local(Path(tmp) / leaf, files)), parent)
    return absolute


def _sh(
    args: list[str],
    cwd: str | Path | None = None,
    timeout: float = 120,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess:
    """Run a program with its output captured, exiting as in a shell.

    A program that cannot be run exits 126, a missing one 127 and a timeout 124.
    An unreadable PATH entry turns the lookup of a missing program into a permission error.
    So a permission error means 126 only when a file of that name is on the PATH, and 127 otherwise.
    """
    try:
        return subprocess.run(
            args,
            cwd=cwd,
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            check=False,
            env=env,
        )
    except FileNotFoundError:
        return subprocess.CompletedProcess(args, 127, "", f"{args[0]}: not found")
    except PermissionError:
        if shutil.which(args[0], mode=os.F_OK) is None:
            return subprocess.CompletedProcess(args, 127, "", f"{args[0]}: not found")
        return subprocess.CompletedProcess(
            args, 126, "", f"{args[0]}: permission denied"
        )
    except subprocess.TimeoutExpired:
        return subprocess.CompletedProcess(
            args, 124, "", f"{' '.join(args[:3])} timed out after {timeout:.0f} s"
        )


def _checked(
    args: list[str],
    cwd: str | Path | None = None,
    env: dict[str, str] | None = None,
) -> str:
    proc = _sh(args, cwd=cwd, env=env)
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip()
        raise click.ClickException(f"`{' '.join(args[:3])}` failed: {detail}")
    return proc.stdout.strip()


def _clone(
    ctx: click.Context, url: str, provider: str | None, init_name: str | None = None
) -> Any:
    """Clone ``url`` through Hopsworks git into Resources/semantic/; return the git repository."""
    project = session.get_project(ctx)
    parent = _api(ctx)._absolute_path(_SEMANTIC_DIR)
    _ensure_dir(project.get_dataset_api(), parent)
    try:
        # GitApi prints where to follow the clone; stdout is kept for the command's own output.
        with contextlib.redirect_stdout(sys.stderr):
            return project.get_git_api()._clone(
                url, parent, provider=provider, timeout=_CLONE_TIMEOUT_SECONDS
            )
    except GitException as exc:
        resume = (
            f" The repository exists; register it with `hops semantic init {init_name} --repo {url}`."
            if init_name
            else ""
        )
        detail = _URL_LOGIN.sub("", str(exc))
        raise click.ClickException(f"Cloning {url} failed: {detail}.{resume}") from exc


def _free_repo_name(
    host: str,
    owner: str,
    name: str,
    datasets: Any,
    parent: str,
    env: dict[str, str],
) -> str:
    """``hops-semantic-<name>``, or the first ``-<n>`` after it that is free under ``owner`` on ``host`` and in ``parent``."""
    base = f"hops-semantic-{name}"
    for n in range(1, 100):
        candidate = base if n == 1 else f"{base}-{n}"
        taken = _sh(
            ["gh", "repo", "view", f"{host}/{owner}/{candidate}", "--json", "name"],
            env=env,
        )
        if taken.returncode != 0 and not datasets.exists(f"{parent}/{candidate}"):
            return candidate
    raise click.ClickException(f"No free repository name after {base}-99.")


# How long a running Terminal may take to follow the account's Git provider.
# The dialog that starts init looks for the project for longer than this and the work after it.
_ACCOUNT_TOKEN_WAIT_SECONDS = 180
_LOG_IN = (
    "Log in with `gh auth login` (`github-login` in a Hopsworks terminal), or save a "
    "GitHub token under Account settings > Git providers, and run init again."
)


def _gh_env(host: str, token: str | None = None) -> dict[str, str]:
    """The environment ``gh``, and git, run in to act on ``host`` alone, as one account.

    ``GH_HOST`` pins the host, whatever hosts ``gh`` is configured with.
    A token the shell exports is dropped, so that without ``token`` the account is the one of the login ``gh`` has of its own.
    With ``token``, it is given in the one variable ``gh`` reads for this kind of host, and no other host receives it.
    Git pushes over HTTPS as the same account: ``gh auth git-credential`` is its only credential helper for the host, for the commands run in this environment alone, and it never prompts.
    """
    env = {k: v for k, v in os.environ.items() if k not in github_host.GH_TOKEN_VARS}
    env["GH_HOST"] = host
    env["GIT_TERMINAL_PROMPT"] = "0"
    if token:
        # github.com and a ghe.com tenant read the first, an Enterprise Server the second.
        cloud = host == github_host.DEFAULT or host.endswith(github_host.TENANT_SUFFIX)
        env["GH_TOKEN" if cloud else "GH_ENTERPRISE_TOKEN"] = token
    try:
        count = max(int(env.get("GIT_CONFIG_COUNT", "0")), 0)
    except ValueError:
        count = 0
    key = f"credential.https://{host}.helper"
    env["GIT_CONFIG_COUNT"] = str(count + 2)
    # An empty value drops the helpers configured before it, for this host alone.
    env[f"GIT_CONFIG_KEY_{count}"] = key
    env[f"GIT_CONFIG_VALUE_{count}"] = ""
    env[f"GIT_CONFIG_KEY_{count + 1}"] = key
    env[f"GIT_CONFIG_VALUE_{count + 1}"] = "!gh auth git-credential"
    return env


def _held_credential(host: str) -> tuple[bool, tuple[str, str] | None]:
    """Whether this is a Hopsworks Terminal, and the GitHub user name and token held here for ``host``.

    A Terminal has the account's credential mounted, which Hopsworks keeps current.
    Elsewhere the credential is the one ~/.git-credentials holds for the host.
    """
    mounted, credential = github_host.account_credential(host)
    if not mounted:
        credential = github_host.stored_credential(host)
    return mounted, credential


def _same_account(a: str, b: str) -> bool:
    """Whether two GitHub logins name one account: GitHub ignores their case."""
    return a.strip().lower() == b.strip().lower()


def _account_login(host: str, account: str | None) -> tuple[str, str]:
    """The GitHub login and token of the Git provider the account has now for ``host``.

    The token held here is used only while it is the account's current provider's.
    A Terminal follows a provider saved or replaced in Account settings after a minute or two, which is waited for: also when GitHub rejects the token held here, or says it is another account's, since a token replaced under the same user name arrives the same way.
    A provider removed there leaves a token here that is the account's no longer, and is not used.
    GitHub is then asked whose the token is: it must be the account the provider is saved as, and ``account`` when one is given, so the repository is created under the account the user was shown.

    Returns:
        The login GitHub says the token authenticates as, and the token.

    Raises:
        click.ClickException: When the account has no provider for the host, the token here is not its, GitHub does not accept it, or it is another account's.
    """
    provider = git_cmd.find_provider("GitHub", host)
    if provider is None:
        raise click.ClickException(
            f"Your Hopsworks account has no GitHub token for {host}. {_LOG_IN}"
        )
    mounted, held = _held_credential(host)
    follows = (
        "A running terminal follows Account settings > Git providers within a few minutes: run init again."
        if mounted
        else "Log in with `gh auth login` and run init again."
    )
    deadline = time.monotonic() + _ACCOUNT_TOKEN_WAIT_SECONDS
    told = False
    # The token the account has now, where the backend says: a token replaced by another of the same GitHub account is told from it by nothing else.
    saved = getattr(provider, "_token", None)
    if not isinstance(saved, str):
        saved = None
    while True:
        # What stands in the way of the credential held here, which a Terminal may yet replace with the account's.
        if (
            held is None
            or not _same_account(held[0], provider.username)
            or (saved and not hmac.compare_digest(held[1], saved))
        ):
            where = "This terminal" if mounted else "~/.git-credentials"
            problem = (
                f"{where} does not hold the GitHub token your Hopsworks account has now for {host} "
                f"(username {provider.username}), so no repository is created. {follows}"
            )
        else:
            state, owner, scopes = github_host.token_check(host, held[1])
            if state == "unreachable":
                raise click.ClickException(
                    f"{host} could not be reached to check the GitHub token saved in your Hopsworks "
                    "account, so no repository is created. Run init again."
                )
            if state != "ok":
                # Also a token that was replaced under the same user name, which the terminal has yet to follow.
                problem = (
                    f"{host} did not accept the GitHub token saved in your Hopsworks account (username "
                    f"{provider.username}). Replace the token under Account settings > Git providers, or "
                    "log in with `gh auth login` (`github-login` in a Hopsworks terminal), and run init again."
                )
            elif scopes is not None and "repo" not in scopes:
                # Where GitHub lists what the token may do: init creates a private repository, which takes `repo`.
                problem = (
                    f"The GitHub token saved in your Hopsworks account for {host} (username "
                    f"{provider.username}) cannot create private repositories (it has "
                    f"{', '.join(sorted(scopes)) or 'no scopes'}, not repo), so no repository is created. "
                    "Replace the token under Account settings > Git providers, or with `hops git "
                    "provider set --force`, and run init again."
                )
            elif not _same_account(owner, provider.username):
                problem = (
                    f"The GitHub token held here for {host} is {owner}'s, but your Hopsworks account's "
                    f"GitHub provider is saved as {provider.username}, so no repository is created. "
                    f"Save the token under the user name {owner} in Account settings > Git providers. "
                    + (follows if mounted else "")
                )
            else:
                break
        if not mounted:
            raise click.ClickException(problem)
        if not told:
            output.info(
                "Waiting for this terminal to follow the GitHub token saved in your Hopsworks account (username %s).",
                provider.username,
            )
            told = True
        # The user name alone does not say the token is current: one replaced under the same name arrives the same way.
        # Until the credential held here changes, or the account's does: the account may also come back to the token already held, which no change here would ever show.
        was = held, provider.username, saved
        now = was
        while now == was and time.monotonic() < deadline:
            time.sleep(5)
            _, held = _held_credential(host)
            provider = git_cmd.find_provider("GitHub", host)
            if provider is None:
                raise click.ClickException(_no_provider(host))
            saved = getattr(provider, "_token", None)
            if not isinstance(saved, str):
                saved = None
            now = held, provider.username, saved
        if now == was:
            raise click.ClickException(problem)
    if account and not _same_account(owner, account):
        raise click.ClickException(
            f"The GitHub token saved in your Hopsworks account for {host} is {owner}'s, not "
            f"{account}'s, so no repository is created."
        )
    return owner, held[1]


def _github_access(
    host: str, account: str | None
) -> tuple[dict[str, str], str, str | None, set[str] | None]:
    """How ``--repo new`` acts on ``host``: the environment for ``gh`` and git, and the account.

    The login ``gh`` has of its own for the host comes first: a token the shell exports is not one.
    It is used when GitHub accepts it, with ``account`` when it is that account's, when the scopes GitHub lists for it, if it lists any, include ``repo``, which a private repository takes, and when the Hopsworks account's GitHub provider, if there is one, is that account too: Hopsworks clones the repository with the provider.
    Otherwise the account is the one of the GitHub token saved in the Hopsworks account: a login of ``gh`` that expired, or is another account's, does not stand in the way of it.
    Either way the environment carries the token that was checked, so ``gh`` and git act with it even when ``gh`` is logged in as someone else meanwhile.

    Returns:
        The environment, the account's login, and, when ``gh``'s own login is the one used, its token and the scopes GitHub lists for it.

    Raises:
        click.ClickException: When ``gh`` is missing, GitHub cannot be reached, or there is no login to use.
    """
    env = _gh_env(host)
    own = _sh(["gh", "auth", "token", "--hostname", host], env=env)
    if own.returncode == 127:
        raise click.ClickException(
            "--repo new needs the GitHub CLI (`gh`), which is not installed."
        )
    skipped = "The GitHub CLI is not logged in"
    if own.returncode == 0 and own.stdout.strip():
        token = own.stdout.strip()
        state, owner, scopes = github_host.token_check(host, token)
        if state == "unreachable":
            # Not taken for a login that expired: the account's token would be tried against a host that does not answer.
            raise click.ClickException(
                f"{host} could not be reached to check the GitHub CLI's login, so no repository "
                "is created. Run init again."
            )
        if state != "ok":
            skipped = f"{host} no longer accepts the GitHub CLI's login"
        elif account is not None and not _same_account(owner, account):
            skipped = f"The GitHub CLI is logged in as {owner}, not {account}"
        elif scopes is not None and "repo" not in scopes:
            # Before it is chosen, or registered in the account: it would fail at the repository, with a token of the account's that can create it left unused.
            skipped = (
                "The GitHub CLI's login cannot create private repositories (it has "
                f"{', '.join(sorted(scopes)) or 'no scopes'}, not repo)"
            )
        else:
            provider = git_cmd.find_provider("GitHub", host)
            if provider is None or _same_account(provider.username, owner):
                return _gh_env(host, token), owner, token, scopes
            skipped = (
                f"The GitHub CLI is logged in as {owner}, but Hopsworks clones with your "
                f"account's GitHub provider, {provider.username}"
            )
    try:
        owner, token = _account_login(host, account)
    except click.ClickException as exc:
        raise click.ClickException(
            f"--repo new needs a GitHub login. {skipped}. {exc.message}"
        ) from exc
    output.info(
        "%s: using the GitHub token saved in your Hopsworks account (%s).",
        skipped,
        owner,
    )
    return _gh_env(host, token), owner, None, None


def _no_provider(host: str) -> str:
    """Why nothing is created when the account's GitHub provider is gone by the time the repository would be."""
    return (
        f"The GitHub token for {host} was removed from your Hopsworks account meanwhile, and "
        "Hopsworks clones a private repository with it, so no repository is created. "
        "Run `hops git provider login`, or save a token under Account settings > Git "
        "providers, and run init again."
    )


def _check_clone_token(
    host: str, owner: str, provider, env: dict[str, str], cli_token: str | None
) -> None:
    """Stop before the repository exists when the token Hopsworks would clone it with is not one that can.

    The user name of the account's provider says whose the token is supposed to be, not that it is the token init checked.
    With the account's token, the one init acts with must still be the account's: replaced meanwhile, the repository would be created with the earlier one.
    With the GitHub CLI's login, Hopsworks clones with the account's own token, which GitHub must accept as the owner's, and, where GitHub lists its scopes, as one that reads private repositories.
    A backend that does not say the token leaves nothing to compare, and nothing is checked.

    Raises:
        click.ClickException: When the account's token was replaced, GitHub does not accept it, it is another account's, or it cannot read private repositories.
    """
    saved = getattr(provider, "_token", None)
    if not isinstance(saved, str) or not saved:
        return
    acting = env.get("GH_TOKEN") or env.get("GH_ENTERPRISE_TOKEN") or ""
    if cli_token is None:
        if not hmac.compare_digest(acting, saved):
            raise click.ClickException(
                f"The GitHub token saved in your Hopsworks account for {host} was replaced "
                "meanwhile, so no repository is created with the earlier one. Run init again."
            )
        return
    if hmac.compare_digest(cli_token, saved):
        return
    state, who, scopes = github_host.token_check(host, saved)
    if state == "unreachable":
        raise click.ClickException(
            f"{host} could not be reached to check the GitHub token saved in your Hopsworks "
            "account, which Hopsworks clones with, so no repository is created. Run init again."
        )
    if state != "ok":
        raise click.ClickException(
            f"{host} does not accept the GitHub token saved in your Hopsworks account (username "
            f"{provider.username}), which Hopsworks clones with, so no repository is created. "
            "Replace the token under Account settings > Git providers, or with `hops git provider "
            "set --force`, and run init again."
        )
    if not _same_account(who, owner):
        raise click.ClickException(_other_provider(host, who, owner))
    # Where GitHub lists what the token may do: private repositories take the whole `repo` scope.
    # A token it lists nothing for (a fine-grained one) cannot be told, and is let through.
    if scopes is not None and "repo" not in scopes:
        has = ", ".join(sorted(scopes)) or "no scopes"
        raise click.ClickException(
            f"The GitHub token saved in your Hopsworks account for {host} (username "
            f"{provider.username}) cannot read private repositories (it has {has}, not repo), so "
            "Hopsworks could not clone the private repository init creates, and none is created. "
            "Replace the token under Account settings > Git providers, or with `hops git provider "
            "set --force`, and run init again."
        )


def _other_provider(host: str, saved_as: str | None, owner: str) -> str:
    """Why nothing is created when the account's GitHub provider became another account's than the repository's owner."""
    return (
        f"A GitHub token for {host} was registered in your Hopsworks account meanwhile"
        + (f", as {saved_as}" if saved_as else "")
        + f". Hopsworks clones with it, not as {owner}, so no repository is created. "
        "Run init again."
    )


def _remote_state(local: Path, env: dict[str, str], url: str) -> str | None:
    """What the repository at ``url`` holds after a push to it from ``local`` that reported a failure.

    The refs are read through ``origin``, whose fetch URL git may resolve to another repository than the one it pushes to (``pushurl``, ``insteadOf``): a mirror says nothing of the push destination, so its refs are not taken for it.

    Returns:
        ``arrived`` when its main is the commit of ``local``, ``empty`` when it has no ref at all, ``other`` when it has refs but not that commit on main, and None when the remote did not say or is not read at ``url``.
    """
    head = _sh(["git", "rev-parse", "HEAD"], cwd=local)
    read_at = _sh(["git", "ls-remote", "--get-url", "origin"], cwd=local, env=env)
    if read_at.returncode != 0 or read_at.stdout.strip() != url:
        return None
    remote = _sh(["git", "ls-remote", "origin"], cwd=local, env=env)
    if head.returncode != 0 or remote.returncode != 0:
        return None
    refs = [line.split() for line in remote.stdout.splitlines() if line.strip()]
    if [head.stdout.strip(), "refs/heads/main"] in refs:
        return "arrived"
    return "other" if refs else "empty"


def _new_repo(
    ctx: click.Context,
    name: str,
    files: dict[str, str],
    yes: bool,
    account: str | None = None,
    save_login: bool | None = None,
) -> tuple[str, int, str]:
    """Push the scaffold to a new private GitHub repository and clone it through Hopsworks git.

    Hopsworks clones with the account's GitHub provider, so each time the provider is read it must be the account the repository is created under, or there must be none yet.
    A GitHub CLI login is registered as the provider only with consent: ``save_login``, the answer to a question, or ``yes`` when ``save_login`` is not given.

    Returns:
        The clone's HopsFS path, its git repository id, and the repository URL.
    """
    host = github_host.host()
    env, owner, cli_token, cli_scopes = _github_access(host, account)
    parent = _api(ctx)._absolute_path(_SEMANTIC_DIR)
    repo = _free_repo_name(
        host, owner, name, session.get_project(ctx).get_dataset_api(), parent, env
    )
    url = f"https://{host}/{owner}/{repo}.git"
    # Only a login made with the GitHub CLI is registered: the account's token is the provider already.
    # Read again, whichever login init acts with: looking for a free name takes a while, and Hopsworks clones with the provider there is by then.
    provider = git_cmd.find_provider("GitHub", host)
    if provider is not None and not _same_account(provider.username, owner):
        raise click.ClickException(_other_provider(host, provider.username, owner))
    if provider is None and cli_token is None:
        # The token init acts with was the account's, and is no longer: Hopsworks would have nothing to clone with.
        raise click.ClickException(_no_provider(host))
    register = cli_token is not None and provider is None
    if register:
        # The rule of every login saved for the whole account, checked before anything is created.
        refusal = git_cmd.account_wide_refusal(cli_scopes)
        if refusal:
            raise click.ClickException(
                "Hopsworks clones a private repository with the GitHub token registered in your "
                "account, and you have none. Your GitHub CLI login is not registered as it: "
                f"{refusal}, and every project, job and terminal of yours would act with it. "
                "Run `hops git provider login`, or save a token under Account settings > Git "
                "providers, and run init again."
            )
        if save_login is False:
            raise click.ClickException(
                "Hopsworks clones a private repository with the GitHub token registered in your "
                "account, and you have none. With --no-save-login your GitHub CLI login is not "
                "registered as it, so no repository is created. Run `hops git provider login`, "
                "or save a token under Account settings > Git providers, and run init again."
            )
    if not yes and output.JSON_MODE:
        # JSON mode cannot ask, and creating a repository or storing a token needs consent.
        raise click.ClickException(
            "--repo new creates a GitHub repository and may register your GitHub token; "
            "with --json, pass --yes to confirm both."
        )
    if not yes:
        click.confirm(
            f"Create the private GitHub repository {owner}/{repo} with the scaffold, "
            f"and clone it into {parent}/{repo}?",
            abort=True,
        )
        if register and save_login is None:
            click.confirm(
                "Hopsworks clones a private repository with the GitHub token registered "
                "in your account, and you have none. Register your GitHub CLI token "
                "(`gh auth token`) as it, for every project, job and terminal of yours?",
                abort=True,
            )
    if register:
        if git_cmd.register_provider_if_absent(owner, cli_token, host):
            output.info(
                "Registered your GitHub CLI token for %s (username %s).", host, owner
            )
        else:
            # Hopsworks clones with the provider that was saved first, which must be able to: the same account.
            winner = git_cmd.find_provider("GitHub", host)
            if winner is None or not _same_account(winner.username, owner):
                raise click.ClickException(
                    _other_provider(host, winner.username if winner else None, owner)
                )
            output.info(
                "A GitHub token for %s (username %s) was registered meanwhile: it is left as it is.",
                host,
                winner.username,
            )
    with tempfile.TemporaryDirectory() as tmp:
        local = _write_local(Path(tmp) / repo, files)
        _checked(["git", "init", "--initial-branch=main"], cwd=local)
        _checked(["git", "add", "-A"], cwd=local)
        identity = []
        if _sh(["git", "config", "user.email"], cwd=local).returncode != 0:
            identity = [
                "-c",
                f"user.name={owner}",
                "-c",
                f"user.email={owner}@users.noreply.{host}",
            ]
        _checked(
            ["git", *identity, "commit", "-m", f"Scaffold semantic project {name}"],
            cwd=local,
        )
        # Pushed over HTTPS, whatever protocol `gh` is configured with: an SSH push would need a key, not this login.
        _checked(["git", "remote", "add", "origin", url], cwd=local)
        # Where git would really push, checked before the repository exists: a `pushInsteadOf` rule may rewrite the URL, to SSH or another host, and a header of git's own would authenticate as someone else.
        target = _sh(
            ["git", "remote", "get-url", "--push", "--all", "origin"],
            cwd=local,
            env=env,
        )
        targets = target.stdout.split() if target.returncode == 0 else []
        if targets != [url]:
            shown = ", ".join(github_host.redacted(t) for t in targets) or "nowhere"
            raise click.ClickException(
                f"git here would push {url} to {shown} (see `git config --show-origin "
                "--get-regexp 'url\\..*'`), not over HTTPS with this GitHub login, so no "
                "repository is created."
            )
        if github_host.sends_authorization(url, cwd=local, env=env):
            raise click.ClickException(
                f"git here sends an Authorization header of its own to {host} "
                "(http.extraHeader), so the push would not be made with this GitHub login, "
                "and no repository is created."
            )
        # The last thing before the repository exists: the question above may have stood open for long, and Hopsworks clones with the provider there is now.
        last = git_cmd.find_provider("GitHub", host)
        if last is None:
            raise click.ClickException(_no_provider(host))
        if not _same_account(last.username, owner):
            raise click.ClickException(_other_provider(host, last.username, owner))
        _check_clone_token(host, owner, last, env, cli_token)
        _checked(
            ["gh", "repo", "create", f"{host}/{owner}/{repo}", "--private"], env=env
        )
        push = _sh(["git", "push", "-u", "origin", "main"], cwd=local, env=env)
        if push.returncode != 0:
            # A push can fail here after GitHub took the commit, when its answer is lost.
            remote = _remote_state(local, env, url)
            if remote != "arrived":
                detail = _URL_LOGIN.sub("", (push.stderr or push.stdout).strip())
                advice = {
                    "empty": "The repository has no branch or tag: delete it on GitHub before "
                    "running init again, or init takes the next free name.",
                    "other": "The repository is not empty, and its main branch is not the "
                    "scaffold: something else pushed to it, so look at it before deleting it.",
                }.get(
                    remote,
                    "Whether the scaffold arrived could not be checked: look at the "
                    "repository before deleting it. When it has the scaffold, register it "
                    f"with `hops semantic init {name} --repo {url}`.",
                )
                raise click.ClickException(
                    f"Created {url}, but the first push failed: {detail} {advice}"
                )
            output.info(
                "The push reported a failure, but %s has the scaffold: carrying on.",
                url,
            )
    output.info("Created %s.", url)
    clone = _clone(ctx, url, "GitHub", init_name=name)
    return clone.path, clone.id, url


# endregion
