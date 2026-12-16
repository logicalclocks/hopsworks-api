"""``hops git`` — the Git provider credentials Hopsworks keeps for your account.

Hopsworks stores one personal access token per Git provider host (GitHub,
GitLab, BitBucket) against your user. Jobs and the web terminal use it for
HTTPS git operations: the terminal pod writes it into ``~/.git-credentials``
with ``credential.helper store``, so ``git clone https://...`` needs no prompt.
``hops session push`` offers to register one when it syncs a checkout whose
remote is HTTPS, or when you prefer a token over shipping an SSH key.

The module-level helpers (``find_provider``, ``register_provider``) are what the
teleport flow calls; the click commands are the user-facing surface.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

import click
from hopsworks.cli import output, session
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.core import git_provider_api


# CLI spellings -> the enum labels the backend deserializes (GitProvider@XmlEnumValue).
_PROVIDERS = {"github": "GitHub", "gitlab": "GitLab", "bitbucket": "BitBucket"}
# Same defaults as the account-settings form and GitProvider.getDefaultHost().
_DEFAULT_HOST = {
    "GitHub": "github.com",
    "GitLab": "gitlab.com",
    "BitBucket": "bitbucket.org",
}
_HOST_TO_PROVIDER = {v: k for k, v in _DEFAULT_HOST.items()}


def canonical_provider(name: str) -> str:
    """Map a user spelling (``github``, ``GitHub``) to the backend label.

    Args:
        name: The provider as the user typed it, in any case.

    Returns:
        The label the backend uses (``GitHub``, ``GitLab``, ``BitBucket``).

    Raises:
        click.BadParameter: When ``name`` is none of the known providers.
    """
    label = _PROVIDERS.get((name or "").strip().lower())
    if not label:
        raise click.BadParameter(
            f"unknown provider {name!r}; use one of {', '.join(_PROVIDERS)}"
        )
    return label


def default_host(provider: str) -> str:
    return _DEFAULT_HOST[provider]


def cluster_host(provider: str) -> str:
    """The host a new registration defaults to: the cluster's GitHub host for GitHub, else the provider's public host.

    Args:
        provider: The provider label.

    Returns:
        The host.
    """
    if provider == "GitHub":
        from hopsworks.cli import github_host

        return github_host.host()
    return default_host(provider)


def provider_for_host(host: str) -> str | None:
    """Resolve the provider behind a Git host name.

    Args:
        host: The remote's host, such as ``github.com``.

    Returns:
        The provider label for a well-known host, or None for a custom host.
    """
    from hopsworks.cli import github_host

    name = (host or "").lower()
    if github_host.is_github(name):
        return "GitHub"
    return _HOST_TO_PROVIDER.get(name)


def list_providers() -> list:
    """Read the providers registered for the logged-in user.

    Needs a live client.

    Returns:
        The registered provider entries, empty when there are none.
    """
    return git_provider_api.GitProviderApi()._get_providers() or []


def find_provider(provider: str, host: str):
    """Look up the registered entry for a provider at a host.

    Args:
        provider: The backend provider label.
        host: The Git host; a registered entry without a host counts as the
            provider's default host.

    Returns:
        The matching registered provider, or None when there is none.
    """
    for p in list_providers():
        if (p.git_provider or "").lower() == provider.lower() and (
            (p.host or default_host(provider)).lower() == host.lower()
        ):
            return p
    return None


def register_provider(provider: str, username: str, token: str, host: str):
    """Store a personal access token for a provider at a host.

    An existing entry for the same provider and host is replaced.

    Args:
        provider: The backend provider label.
        username: The account the token belongs to.
        token: The personal access token.
        host: The Git host the token is for.

    Returns:
        The backend's response to the registration.
    """
    return git_provider_api.GitProviderApi()._set_provider(
        provider, username, token, host
    )


# A scope a credential saved for the whole account must not carry: every project, job and terminal of the user acts with it.
_REFUSED_SCOPE = "delete_repo"


def account_wide_refusal(scopes: set[str] | None) -> str | None:
    """Why a GitHub token with `scopes` is not saved, unasked, as the account's provider, which every project, job and terminal of the user acts with.

    The one rule for every login that is saved automatically: `hops git provider login`, and the GitHub CLI's login that `hops semantic init --repo new` registers.
    A token the user saves themself, in Account settings or with `hops git provider set`, is their choice and is not checked.

    Args:
        scopes: The OAuth scopes GitHub lists for the token, None when it lists none.

    Returns:
        The reason, None for a token that may be saved.
    """
    if scopes is None:
        return (
            "GitHub does not list what the token may do (a fine-grained token), "
            "so that it cannot delete repositories is not verified"
        )
    if _REFUSED_SCOPE in scopes:
        return f"the token can delete repositories ({_REFUSED_SCOPE})"
    return None


def register_provider_if_absent(username: str, token: str, host: str) -> bool:
    """Save a GitHub token as the account's provider for a host unless the account has one, and never replace one.

    The backend decides, so a provider saved meanwhile in Account settings or from another project is kept.

    Args:
        username: The account the token belongs to.
        token: The token.
        host: The GitHub host the token is for.

    Returns:
        False when the account already had a provider for the host, which is left as it is.
    """
    from hopsworks_common.client.exceptions import RestAPIError

    # A backend from before `createOnly` replaces the credential: read first, which leaves it the time of one request.
    if find_provider("GitHub", host) is not None:
        return False
    try:
        git_provider_api.GitProviderApi()._set_provider(
            "GitHub", username, token, host, create_only=True
        )
    except RestAPIError as exc:
        if getattr(exc.response, "status_code", None) == 409:
            return False
        raise
    return True


@click.group("git")
def git_group() -> None:
    """Git provider credentials Hopsworks holds for your account."""


@git_group.group("provider")
def provider_group() -> None:
    """List, register or remove a Git provider personal access token."""


@provider_group.command("list")
@click.pass_context
def list_cmd(ctx: click.Context) -> None:
    """List the Git providers registered for your account.

    Args:
        ctx: Click context.
    """
    session.get_project(ctx)
    rows = [
        {"provider": p.git_provider, "host": p.host or "", "username": p.username}
        for p in list_providers()
    ]
    for row in rows:
        if row["provider"] == "GitHub" and (row["host"] or _BACKEND_LOGIN_HOST) == (
            _BACKEND_LOGIN_HOST
        ):
            scopes = _login_scopes_shown()
            if scopes is not None:
                row["scopes"] = scopes
    if output.JSON_MODE:
        output.print_json({"providers": rows})
        return
    if not rows:
        output.info(
            "No Git providers registered. Add one with `hops git provider set`."
        )
        return
    output.print_table(
        ["PROVIDER", "HOST", "USERNAME", "SCOPES"],
        [[r["provider"], r["host"], r["username"], r.get("scopes", "")] for r in rows],
    )


def _login_scopes_shown() -> str | None:
    """What the github.com login may do, as GitHub lists it now: its scopes, or that GitHub refuses it.

    None when it cannot be told: the backend has no such route, GitHub could not be asked, or the token is fine-grained.
    """
    try:
        answer = git_provider_api.GitProviderApi()._get_github_login_scopes()
    except RestAPIError:
        return None
    if answer.get("state") == "REFUSED":
        return "refused by GitHub: log in again"
    if answer.get("state") != "OK" or answer.get("scopes") is None:
        return None
    return " ".join(answer["scopes"]) or "public information only"


@provider_group.command("set")
@click.option(
    "--provider",
    default="github",
    show_default=True,
    help="github, gitlab or bitbucket.",
)
@click.option(
    "--username", prompt="Git username", help="Your username on the provider."
)
@click.option(
    "--token",
    help="Personal access token. Prompted for (hidden) when not given; never "
    "logged or echoed.",
)
@click.option(
    "--host",
    help="Provider host (default: the cluster's GitHub host for GitHub, else the provider's public host).",
)
@click.option(
    "--force",
    is_flag=True,
    help="Replace a token already registered for this provider and host.",
)
@click.pass_context
def set_cmd(
    ctx: click.Context,
    provider: str,
    username: str,
    token: str | None,
    host: str | None,
    force: bool,
) -> None:
    """Register a personal access token for a Git provider.

    Idempotent: an existing registration for the same provider and host is left
    alone unless ``--force`` is given, so scripts can call this unconditionally.

    Args:
        ctx: Click context.
        provider: github, gitlab or bitbucket.
        username: Your username on the provider.
        token: The personal access token; prompted for when absent.
        host: Provider host, defaulting to the cluster's GitHub host for GitHub, else the provider's public host.
        force: Replace an existing registration.
    """
    label = canonical_provider(provider)
    host = (host or cluster_host(label)).strip()
    session.get_project(ctx)
    existing = find_provider(label, host)
    if existing and not force:
        if output.JSON_MODE:
            output.print_json(
                {
                    "provider": label,
                    "host": host,
                    "username": existing.username,
                    "registered": False,
                    "reason": "already registered",
                }
            )
            return
        output.info(
            "%s token for %s is already registered (username %s). "
            "Pass --force to replace it.",
            label,
            host,
            existing.username,
        )
        return
    if not token:
        token = click.prompt(f"{label} personal access token", hide_input=True)
    register_provider(label, username, token, host)
    if output.JSON_MODE:
        output.print_json(
            {"provider": label, "host": host, "username": username, "registered": True}
        )
        return
    output.success("✓ Registered %s token for %s (username %s)", label, host, username)


# What a GitHub login saved for the whole account may do beyond `gh`'s own minimum: push workflow files, as the account's device login asks.
_ACCOUNT_LOGIN_SCOPES = "workflow"


def _gh_config_dir() -> Path:
    """Where `gh` keeps its configuration, as `gh` itself resolves it."""
    for var, sub in (("GH_CONFIG_DIR", ""), ("XDG_CONFIG_HOME", "gh")):
        if os.environ.get(var):
            return Path(os.environ[var]) / sub
    if os.name == "nt" and os.environ.get("APPDATA"):
        return Path(os.environ["APPDATA"]) / "GitHub CLI"
    return Path.home() / ".config" / "gh"


def _keyring_login(host: str) -> bool:
    """Whether `gh` has a login for `host` that only the system keyring holds.

    A second `gh auth login` for the host clears the host's keyring entry, even one made with another configuration directory, so such a login would be lost.
    A login `gh` keeps in its `hosts.yml` is not in the keyring, and is safe.
    When `gh` reports a login and the file cannot be read, it is taken to be in the keyring.
    """
    import subprocess

    from hopsworks.cli import github_host

    env = {k: v for k, v in os.environ.items() if k not in github_host.GH_TOKEN_VARS}
    try:
        own = subprocess.run(
            ["gh", "auth", "token", "--hostname", host],
            env=env,
            check=False,
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            stdin=subprocess.DEVNULL,
        )
    except OSError:
        return False
    token = own.stdout.strip()
    if own.returncode != 0 or not token:
        return False
    try:
        return token not in (_gh_config_dir() / "hosts.yml").read_text(
            encoding="utf-8", errors="replace"
        )
    except OSError:
        return True


def _device_login(host: str) -> str:
    """Log in to GitHub with a browser, as `gh` does, and return the token, without touching the login `gh` has of its own.

    `gh` runs with a configuration directory of its own that is removed afterwards, and keeps the token in it, not in the system keyring.
    It still clears the keyring entry of the host when it logs in, so no login is made while `gh`'s own login for the host is one only the keyring holds.

    Raises:
        click.ClickException: When the login would cost `gh` its own, `gh` cannot be run, or the login does not complete.
    """
    import subprocess
    import tempfile

    from hopsworks.cli import github_host

    if _keyring_login(host):
        raise click.ClickException(
            f"The GitHub CLI keeps its login for {host} in the system keyring, and a second "
            "login here would remove it, so none is made. Save a token as your account's "
            "provider with `hops git provider set`, or under Account settings > Git providers."
        )
    with tempfile.TemporaryDirectory() as config:
        env = {
            k: v for k, v in os.environ.items() if k not in github_host.GH_TOKEN_VARS
        }
        env["GH_CONFIG_DIR"] = config
        # Every question is answered: gh prints the one-time code and the device page, and waits.
        env["GH_PROMPT_DISABLED"] = "1"
        try:
            done = subprocess.run(
                [
                    "gh",
                    "auth",
                    "login",
                    "--hostname",
                    host,
                    "--web",
                    "--insecure-storage",
                    "--scopes",
                    _ACCOUNT_LOGIN_SCOPES,
                ],
                env=env,
                check=False,
            )
            token = (
                subprocess.run(
                    ["gh", "auth", "token", "--hostname", host],
                    env=env,
                    check=False,
                    capture_output=True,
                    encoding="utf-8",
                    errors="replace",
                )
                if done.returncode == 0
                else None
            )
        except OSError as exc:
            raise click.ClickException(
                "The GitHub CLI (`gh`) could not be run to log in."
            ) from exc
    if token is None or token.returncode != 0 or not token.stdout.strip():
        raise click.ClickException(
            f"The GitHub login for {host} did not complete: nothing is saved."
        )
    return token.stdout.strip()


# The backend's device login: the host it logs in to, and the error code of a cluster whose admin turned it off.
_BACKEND_LOGIN_HOST = "github.com"
_BACKEND_LOGIN_NOT_CONFIGURED = 500042


def _login_scopes(
    minimal: bool, public_only: bool, no_workflow: bool, no_org: bool
) -> list[str]:
    """The GitHub scopes the login asks for, as the login dialog of Account settings chooses them.

    Raises:
        click.UsageError: When `--minimal` is combined with another option.
    """
    if minimal:
        if public_only or no_workflow or no_org:
            raise click.UsageError(
                "--minimal asks for metadata only: it takes none of the other options."
            )
        return ["read:org", "read:user"]
    scopes = [
        "public_repo" if public_only else "repo",
        None if no_workflow else "workflow",
        None if no_org else "read:org",
    ]
    return [scope for scope in scopes if scope]


def _github_login_state() -> str | None:
    """What GitHub says of the account's github.com login, as the backend reads it: NONE, OK, REFUSED or UNAVAILABLE.

    Returns:
        None when the backend predates the read, and with it the choice of permissions.

    Raises:
        click.ClickException: When the backend fails to answer.
    """
    try:
        return git_provider_api.GitProviderApi()._get_github_login_scopes().get("state")
    except RestAPIError as exc:
        if getattr(exc.response, "status_code", None) in (404, 405):
            return None
        raise click.ClickException(
            f"The GitHub login of your account could not be checked: {_reason(exc)}"
        ) from exc


def _backend_device_login(scopes: list[str], replace: bool = False) -> dict | None:
    """Log in to github.com with the backend's device login, which saves the login unless the account has one.

    With `replace`, the login replaces the account's github.com login instead.

    Returns:
        The poll's last answer, COMPLETE or EXISTS; None when the cluster does not offer the login.

    Raises:
        click.ClickException: When the login expires, is cancelled on GitHub or fails.
    """
    api = git_provider_api.GitProviderApi()
    try:
        device = api._start_github_device_login(scopes)
    except RestAPIError as exc:
        status = getattr(exc.response, "status_code", None)
        # A backend from before the login has no such route.
        if status in (404, 405) or str(getattr(exc, "error_code", "")) == str(
            _BACKEND_LOGIN_NOT_CONFIGURED
        ):
            return None
        raise click.ClickException(
            f"The GitHub login could not be started: {_reason(exc)}"
        ) from exc
    output.info(
        "Open %s and enter the code %s.",
        device.get("verificationUri") or "https://github.com/login/device",
        device.get("userCode"),
    )
    interval = int(device.get("interval") or 5)
    deadline = time.monotonic() + int(device.get("expiresIn") or 900)
    while True:
        # A second over the interval: GitHub slows a client that polls early.
        time.sleep(interval + 1)
        try:
            login = api._poll_github_device_login(
                device["deviceCode"], create_only=not replace
            )
        except RestAPIError as exc:
            raise click.ClickException(
                f"The GitHub login failed: {_reason(exc)}"
            ) from exc
        status = login.get("status")
        if status in ("COMPLETE", "EXISTS"):
            return login
        if status == "PENDING" and time.monotonic() < deadline:
            interval = int(login.get("interval") or interval)
            continue
        if status == "DENIED":
            raise click.ClickException(
                "The GitHub login was cancelled on GitHub: nothing is saved."
            )
        raise click.ClickException(
            "The code expired before it was entered: nothing is saved."
        )


def _reason(exc: RestAPIError) -> str:
    """What the backend said went wrong, without the request."""
    try:
        body = exc.response.json()
    except Exception:  # noqa: BLE001
        body = {}
    return body.get("usrMsg") or body.get("errorMsg") or "the backend refused it"


@provider_group.command("login")
@click.option(
    "--host",
    help="GitHub host (default: the cluster's GitHub host).",
)
@click.option(
    "--minimal",
    is_flag=True,
    help="Metadata only, for analyzing GitHub usage (read:org read:user): no write access, public repositories only.",
)
@click.option(
    "--public-only",
    is_flag=True,
    help="Public repositories only (public_repo) instead of all repositories (repo).",
)
@click.option(
    "--no-workflow",
    is_flag=True,
    help="Without pushing changes to GitHub Actions workflow files (workflow).",
)
@click.option(
    "--no-org",
    is_flag=True,
    help="Without reading organization and team membership (read:org).",
)
@click.pass_context
def login_cmd(
    ctx: click.Context,
    host: str | None,
    minimal: bool,
    public_only: bool,
    no_workflow: bool,
    no_org: bool,
) -> None:
    """Log in to GitHub with a browser and save the login as your account's GitHub provider.

    The saved login is used by every project, job and terminal of your account, as a token saved under Account settings > Git providers is.
    A provider already registered for the host is left alone: nothing is logged in or saved.
    Only a github.com login that GitHub refuses, such as one that expired, is replaced by the new login.
    On github.com the cluster makes the login, with the permissions the options choose: by default all repositories, Actions workflows and organization membership, as Account settings asks for.
    On another host, or on a cluster that does not offer that login, the GitHub CLI makes it in a configuration of its own, without the right to delete repositories: its own login (`gh auth login`, `github-login`) is neither used nor changed.

    Args:
        ctx: Click context.
        host: The GitHub host, defaulting to the cluster's.
        minimal: Ask for metadata only.
        public_only: Ask for public repositories only.
        no_workflow: Leave out Actions workflows.
        no_org: Leave out organization membership.
    """
    from hopsworks.cli import github_host

    host = (host or cluster_host("GitHub")).strip().lower()
    chosen = minimal or public_only or no_workflow or no_org
    scopes = _login_scopes(minimal, public_only, no_workflow, no_org)
    if chosen and host != _BACKEND_LOGIN_HOST:
        raise click.UsageError(
            f"The permission options are for a {_BACKEND_LOGIN_HOST} login only."
        )
    session.get_project(ctx)
    existing = find_provider("GitHub", host)
    state = (
        _github_login_state()
        if host == _BACKEND_LOGIN_HOST and (chosen or existing)
        else None
    )
    replace = bool(existing) and state == "REFUSED"
    if existing and not replace:
        output.info(
            "GitHub token for %s is already registered (username %s): left as it is.",
            host,
            existing.username,
        )
        return
    # Asked before a device code is: a backend without the read asks GitHub for its own permissions, whatever the options say.
    if chosen and state is None:
        raise click.ClickException(
            "This cluster does not offer the GitHub login with a choice of permissions: "
            "log in without the options, or save a token with `hops git provider set`."
        )
    if replace:
        output.info(
            "GitHub refuses the login saved for %s (username %s): the new login replaces it.",
            host,
            existing.username,
        )
    output.info(
        "The login is saved as your Hopsworks account's GitHub provider for %s: "
        "every project, job and terminal of yours uses it.",
        host,
    )
    if host == _BACKEND_LOGIN_HOST:
        login = _backend_device_login(scopes, replace=replace)
        if login is None and replace:
            raise click.ClickException(
                "This cluster does not offer the GitHub login that replaces a saved one: "
                "remove it with `hops git provider delete`, then log in again."
            )
        if login is None and chosen:
            raise click.ClickException(
                "This cluster does not offer the GitHub login with a choice of permissions: "
                "log in without the options, or save a token with `hops git provider set`."
            )
        if login is not None:
            if login.get("status") == "EXISTS":
                output.info(
                    "A GitHub token for %s was registered meanwhile: it is left as it is, and the new login is not saved.",
                    host,
                )
                return
            granted = login.get("scopes")
            missing = [s for s in scopes if granted is not None and s not in granted]
            output.success(
                "✓ Saved the GitHub login for %s (username %s)",
                host,
                login.get("username"),
            )
            if missing:
                output.info("GitHub did not grant %s.", ", ".join(missing))
            return
    token = _device_login(host)
    state, username, scopes = github_host.token_check(host, token)
    if state != "ok":
        raise click.ClickException(
            f"{host} did not say whose the new GitHub login is: nothing is saved."
        )
    refusal = account_wide_refusal(scopes)
    if refusal:
        raise click.ClickException(f"The GitHub login is not saved: {refusal}.")
    if not register_provider_if_absent(username, token, host):
        output.info(
            "A GitHub token for %s was registered meanwhile: it is left as it is, and the new login is not saved.",
            host,
        )
        return
    output.success("✓ Saved the GitHub login for %s (username %s)", host, username)


@provider_group.command("delete")
@click.option("--provider", default="github", show_default=True)
@click.option(
    "--host",
    help="Provider host (default: the cluster's GitHub host for GitHub, else the provider's public host).",
)
@click.pass_context
def delete_cmd(ctx: click.Context, provider: str, host: str | None) -> None:
    """Remove a registered Git provider token.

    Args:
        ctx: Click context.
        provider: github, gitlab or bitbucket.
        host: Provider host, defaulting to the cluster's GitHub host for GitHub, else the provider's public host.
    """
    label = canonical_provider(provider)
    host = (host or cluster_host(label)).strip()
    session.get_project(ctx)
    found = find_provider(label, host)
    # Also when none is listed: the listing leaves out a credential the backend cannot read, or holds half of, which still stands in the way of a login, and the removal is the same request whether or not anything is stored.
    # Under the host as it is registered: a backend that names the secrets after it may tell its case apart.
    try:
        git_provider_api.GitProviderApi()._delete_provider(
            label, (found.host if found else None) or host
        )
    except RestAPIError as exc:
        # A backend from before the removal of a whole credential says so when there is nothing to remove.
        if found or getattr(exc.response, "status_code", None) != 404:
            raise
        raise click.ClickException(f"No {label} token registered for {host}.") from exc
    if find_provider(label, host):
        raise click.ClickException(
            f"The {label} token for {host} is still registered: remove it under Account "
            "settings > Git providers."
        )
    if output.JSON_MODE:
        output.print_json(
            {"provider": label, "host": host, "deleted": True}
            if found
            else {"provider": label, "host": host, "deleted": True, "listed": False}
        )
        return
    if not found:
        output.success(
            "✓ No %s token was listed for %s; anything stored for it is removed",
            label,
            host,
        )
        return
    output.success("✓ Removed the %s token for %s", label, host)
