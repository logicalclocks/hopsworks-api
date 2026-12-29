"""``hops secrets`` — the account's secrets, by name.

A secret's value is never read or printed here: an agent or job reads it
itself through ``hopsworks.get_secrets_api().get(name)``.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import click
from hopsworks.cli import output, session


if TYPE_CHECKING:
    from collections.abc import Iterable


# UserErrorCode.SECRET_DELETION_FAILED: a foreign key of a data source or a Trino catalog holds the secret.
_SECRET_IN_USE = 160056
_GIT_CREDENTIAL = re.compile(r"(github|gitlab|bitbucket)_(?:token|username)(?:_(.+))?")
_GIT_DEFAULT_HOST = {
    "github": "github.com",
    "gitlab": "gitlab.com",
    "bitbucket": "bitbucket.org",
}


@click.group("secrets")
def secrets_group() -> None:
    """Secrets: saved names, never values."""


@secrets_group.command("list")
@click.pass_context
def secrets_list(ctx: click.Context) -> None:
    """List secret names with visibility, scope and added date.

    Values are never shown. Use it to check that a key a job or agent reads,
    such as `anthropic_api_key`, is saved before it runs.

    Args:
        ctx: Click context.
    """
    import hopsworks  # noqa: PLC0415 - the SDK import is lazy in the CLI

    session.get_project(ctx)
    try:
        found = hopsworks.get_secrets_api().get_secrets()
    except Exception as exc:  # noqa: BLE001 - SDK raises a mix of types
        raise click.ClickException(f"Could not list secrets: {exc}") from exc

    secrets = [
        {
            "name": s.name,
            "visibility": s.visibility,
            "scope": s.scope,
            "added_on": s.created,
        }
        for s in found or []
    ]
    if output.JSON_MODE:
        output.print_json(secrets)
        return
    output.print_table(
        ["NAME", "VISIBILITY", "SCOPE", "ADDED"],
        [
            [
                s["name"],
                s["visibility"] or "-",
                s["scope"] or "-",
                output.format_ts(s["added_on"]),
            ]
            for s in secrets
        ],
    )


def _git_credential(name: str) -> tuple[str, str] | None:
    """The provider and host of the git credential a secret name is part of, as Hopsworks reads names."""
    match = _GIT_CREDENTIAL.fullmatch(name)
    if match is None:
        return None
    provider, host = match.groups()
    return provider, (host or _GIT_DEFAULT_HOST[provider]).lower()


def _refuse_git_credential(name: str, names: Iterable[str]) -> None:
    """Refuse part of a git provider credential: Hopsworks would remove its other parts with it."""
    credential = _git_credential(name)
    if credential is None:
        return
    others = sorted(n for n in names if n != name and _git_credential(n) == credential)
    if others:
        provider, host = credential
        raise click.ClickException(
            f"Secret '{name}' is one git credential with {', '.join(others)}. Remove it whole "
            f"with `hops git provider delete --provider {provider} --host {host}`."
        )


@secrets_group.command("delete")
@click.argument("name")
@click.option("--yes", is_flag=True, help="Skip confirmation.")
@click.pass_context
def secrets_delete(ctx: click.Context, name: str, yes: bool) -> None:
    """Delete one of your secrets, by its exact name.

    First prints what is known to read it: the account variables that take their
    value from it. Hopsworks refuses the delete while a data source or a Trino
    catalog uses the secret. It does not record which app, job or deployment
    reads a secret in its code. Without --yes and with no terminal to ask in,
    it prints this and deletes nothing.

    Args:
        ctx: Click context.
        name: Secret name, exact.
        yes: Skip confirmation when True.
    """
    import hopsworks  # noqa: PLC0415 - the SDK import is lazy in the CLI

    session.get_project(ctx)
    api = hopsworks.get_secrets_api()
    try:
        saved = {s.name: s for s in api.get_secrets() or []}
        variables = hopsworks.get_env_vars_api().get_env_vars(include_value=False)
    except Exception as exc:  # noqa: BLE001 - SDK raises a mix of types
        raise click.ClickException(
            f"Could not read what uses secret '{name}', nothing was deleted: {exc}"
        ) from exc
    secret = saved.get(name)
    # The backend answers 200 for a name that does not exist.
    if secret is None:
        raise click.ClickException(
            f"You have no secret '{name}'. See `hops secrets list`."
        )
    _refuse_git_credential(name, saved)

    readers = sorted(v.name for v in variables or [] if v.secret_name == name)
    if readers:
        output.warn(
            "Account variables that take their value from it: %s. Jobs and apps start "
            "without them once it is deleted.",
            ", ".join(readers),
            always=True,
        )
    output.warn(
        "Hopsworks does not record which app, job or deployment reads '%s' in its code: "
        "one that does fails once it is deleted.",
        name,
        always=True,
    )
    if not yes:
        scope = f", project id {secret.scope}" if secret.scope else ""
        click.confirm(
            f"Delete secret '{name}' ({secret.visibility}{scope})?",
            abort=True,
            err=True,
        )
    try:
        secret.delete()
    except Exception as exc:  # noqa: BLE001 - SDK raises a mix of types
        if getattr(exc, "error_code", None) == _SECRET_IN_USE:
            raise click.ClickException(
                f"Secret '{name}' was not deleted: a data source or a Trino catalog "
                "still reads it. Delete that first."
            ) from exc
        raise click.ClickException(f"Could not delete secret '{name}': {exc}") from exc
    if output.JSON_MODE:
        output.print_json({"name": name, "deleted": True, "variables": readers})
        return
    output.success("✓ Deleted secret %s", name)
