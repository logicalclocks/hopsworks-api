"""``hops prune``: delete a named list of assets, downstream first."""

from __future__ import annotations

import click
from hopsworks.cli import output, session


_FLAGS = [
    ("app", "apps", "--app", "An app to delete"),
    ("deployment", "deployments", "--deployment", "A deployment to delete"),
    ("job", "jobs", "--job", "A job to delete, with its schedule"),
    ("model", "models", "--model", "A model version to delete, as NAME:VERSION"),
    ("feature view", "fvs", "--fv", "A feature view to delete, as NAME:VERSION"),
    ("feature group", "fgs", "--fg", "A feature group to delete, as NAME:VERSION"),
    ("environment", "envs", "--env", "A Python environment to delete"),
]


def _options(command):
    for _, dest, flag, text in reversed(_FLAGS):
        command = click.option(flag, dest, multiple=True, help=f"{text}; repeatable.")(
            command
        )
    return command


@click.command("prune")
@_options
@click.option(
    "--yes",
    is_flag=True,
    help="Delete. Without it the command lists and deletes nothing.",
)
@click.pass_context
def prune_cmd(ctx: click.Context, yes: bool, **flags: tuple[str, ...]) -> None:
    """Delete the assets named, downstream first.

    Without --yes nothing is deleted: the command lists what it would delete, in
    order, what it keeps (anything you did not create) and what blocks the run
    (an asset not named that depends on a named one). With --yes it deletes,
    waits until Hopsworks no longer lists each asset, and prints what is still
    listed. Every asset is named: a model, feature view or feature group by
    NAME:VERSION.

    Exit codes: 0 everything named was deleted, 1 a delete failed or an asset
    was kept, 2 a usage error or a block, 3 a name was not found.

    \f
    Args:
        ctx: Click context.
        yes: Delete when True.
    """  # noqa: D301 - click's \f ends the help text before Args
    from hopsworks.cli import prune, teardown
    from hopsworks_common.core import users_api

    asked = []
    for kind, dest, _, _ in _FLAGS:
        for value in flags[dest]:
            try:
                asked.append(prune.parse(kind, value))
            except ValueError as exc:
                raise click.UsageError(str(exc)) from exc
    if not asked:
        raise click.UsageError(
            "Name at least one asset to delete; see hops prune --help"
        )

    project = session.get_project(ctx)
    teardown.require_data_owner(project)
    caller = users_api.UsersApi()._get_current_user()
    planned = prune.plan(project, caller, asked)
    result: dict = {
        "order": [{"asset": str(n), "state": state} for n, _, state in planned.delete],
        "kept": planned.kept,
        "blocks": planned.blocks,
        "not_found": [str(n) for n in planned.not_found],
        "not_checked": planned.unchecked,
        "steps": [],
        "still_listed": None,
    }

    def say(line: str = "") -> None:
        if not output.JSON_MODE:
            click.echo(line)

    def finish(code: int) -> None:
        if output.JSON_MODE:
            output.print_json(result)
        ctx.exit(code)

    say("Delete, in this order:" if planned.delete else "Nothing to delete.")
    for named, _, state in planned.delete:
        say(f"  {named} ({state})")
    if planned.kept:
        say("Kept:")
        for line in planned.kept:
            say(f"  {line}")
    if planned.blocks:
        say("Blocks:")
        for line in planned.blocks:
            say(f"  {line}")
    if planned.unchecked:
        say(
            "Not checked: Hopsworks records no link from a job to what it reads. "
            "A scheduled job not named here that reads a deleted table or model will fail at its next run:"
        )
        for line in planned.unchecked:
            say(f"  {line}")
    for named in planned.not_found:
        click.echo(
            f"not found: {named}: nothing {'was' if yes else 'would be'} deleted under this name",
            err=True,
        )

    if not yes:
        say("Nothing was deleted. Run it again with --yes to delete.")
        finish(0)
    if planned.blocks:
        say(
            "Nothing was deleted: name each asset under Blocks too, or leave out what it holds."
        )
        finish(2)

    def report(named, outcome: str) -> None:
        result["steps"].append({"asset": str(named), "outcome": outcome})
        say(f"  {named}: {outcome}")

    left = prune.run(project, planned, report)
    result["still_listed"] = left + planned.kept
    say("Still listed in Hopsworks:" + ("" if result["still_listed"] else " none"))
    for line in result["still_listed"]:
        say(f"  {line}")
    if left or planned.kept:
        finish(1)
    finish(3 if planned.not_found else 0)
