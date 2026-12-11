"""The GitHub host a cluster uses: github.com, or the GitHub Enterprise Cloud tenant in GH_HOST."""

from __future__ import annotations

import os
import re
import shlex
import subprocess
from pathlib import Path
from urllib.parse import unquote, urlsplit


DEFAULT = "github.com"
# Lower-case DNS labels, at least two of them, at most 160 characters: the host rule
# Hopsworks git providers use.
HOSTNAME = re.compile(
    r"^(?=.{1,160}$)[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$"
)
TENANT_SUFFIX = ".ghe.com"
# Where a Hopsworks Terminal has the account's git credentials mounted, one file per provider.
MOUNT = Path("/srv/hops/git-credentials")


def host() -> str:
    """The cluster's GitHub host: `GH_HOST`, which the Terminal sets for an enterprise host, else github.com.

    Returns:
        The host, lower case; github.com when `GH_HOST` is unset or not a host name.
    """
    value = os.environ.get("GH_HOST", "").strip().lower()
    return value if HOSTNAME.match(value) else DEFAULT


def is_github(name: str) -> bool:
    """Whether the git host `name` is GitHub: github.com, the cluster's host, or a `<tenant>.ghe.com` data-residency tenant.

    Args:
        name: The host.

    Returns:
        Whether `gh` serves it.
    """
    name = name.lower()
    if name in (DEFAULT, host()):
        return True
    return name.endswith(TENANT_SUFFIX) and bool(HOSTNAME.match(name))


def api_base(name: str) -> str:
    """The REST API root of the GitHub host `name`.

    Args:
        name: The host.

    Returns:
        api.github.com for github.com, api.<tenant>.ghe.com for a tenant, else the Enterprise Server form.
    """
    name = name.lower()
    if name == DEFAULT:
        return "https://api.github.com"
    if name.endswith(TENANT_SUFFIX):
        return f"https://api.{name}"
    return f"https://{name}/api/v3"


def _credential_in(text: str, name: str) -> tuple[str, str] | None:
    """The user name and token of the first `https://<user>:<token>@<host>` entry for exactly the host `name` in `text`."""
    for entry in text.split():
        parts = urlsplit(entry)
        if (
            parts.scheme == "https"
            and (parts.hostname or "").lower() == name.lower()
            and parts.password
        ):
            return unquote(parts.username or ""), unquote(parts.password)
    return None


def stored_credential(name: str, path: Path | None = None) -> tuple[str, str] | None:
    """The user name and token ~/.git-credentials holds for exactly the host `name`, decoded; None when it holds none.

    The Terminal writes there the tokens saved under Account settings > Git providers,
    one `https://<user>:<token>@<host>` line per host.

    Args:
        name: The host.
        path: The credentials file, ~/.git-credentials by default.

    Returns:
        The user name and token.
    """
    path = path or Path.home() / ".git-credentials"
    try:
        return _credential_in(path.read_text(encoding="utf-8"), name)
    except OSError:
        return None


def credential_for(name: str, path: Path | None = None) -> str | None:
    """The token ~/.git-credentials holds for exactly the host `name`, decoded; None when it holds none.

    Args:
        name: The host.
        path: The credentials file, ~/.git-credentials by default.

    Returns:
        The token.
    """
    found = stored_credential(name, path)
    return found[1] if found else None


def account_credential(
    name: str, mount: Path | None = None
) -> tuple[bool, tuple[str, str] | None]:
    """The GitHub credential the account holds now for exactly the host `name`, as a Hopsworks Terminal has it mounted.

    Hopsworks keeps the mounted file current: it follows a credential saved, replaced or removed
    under Account settings > Git providers while the Terminal runs, which ~/.git-credentials,
    written when the Terminal started, does not.

    Args:
        name: The host.
        mount: The directory Hopsworks mounts the account's git credentials at, `MOUNT` by default.

    Returns:
        Whether the mount is there, so the answer is the account's; and the user name and token, None when the account has none for the host.
    """
    try:
        text = ((mount or MOUNT) / "github").read_text(encoding="utf-8")
    except OSError:
        return False, None
    return True, _credential_in(text, name)


def sync(
    name: str, credential: tuple[str, str] | None, path: Path | None = None
) -> bool:
    """Make git over HTTPS use `credential`, and no other, for the host `name`: the account that `gh` is given.

    Only for a Hopsworks Terminal, whose ~/.git-credentials is the platform's to write.
    The file is changed through `git credential-store`, which locks it as git does, and only when it differs.
    The credential store is made git's helper when git has none, as the Terminal does when it starts with a credential.
    Git is then asked which credential it would send. When another helper answers for the host with a different one,
    the store is made the helper of this host alone, unless `gh` has a login of its own for the host: then git's helper
    is that login's, or the user's choice beside it, and is left as it is.

    Args:
        name: The host.
        credential: The user name and token the account holds, None when it holds none.
        path: The credentials file, ~/.git-credentials by default.

    Returns:
        Whether git, run here, sends `credential` to the host; True when the account holds none, where git is left to the user.
    """
    default = Path.home() / ".git-credentials"
    path = path or default
    name = name.lower()
    if stored_credential(name, path) != credential:
        target = f"protocol=https\nhost={name}\n"
        store = ["git", "credential-store", "--file", str(path)]
        # Every user name on the host: the account's previous user must not answer for it.
        _run([*store, "erase"], target + "\n")
        if credential is not None:
            _run(
                [*store, "store"],
                f"{target}username={credential[0]}\npassword={credential[1]}\n\n",
            )
    if credential is None:
        return True
    helper = _run(["git", "config", "--global", "--get", "credential.helper"])
    if helper is not None and helper.returncode == 1 and not helper.stdout.strip():
        _run(["git", "config", "--global", "credential.helper", "store"])
    if git_credential(name) == credential:
        return True
    if stored_credential(name, path) != credential or gh_login(name):
        return False
    # An empty value drops the helpers configured before it, for this host alone.
    key = f"credential.https://{name}.helper"
    _run(["git", "config", "--global", "--replace-all", key, ""])
    _run(
        [
            "git",
            "config",
            "--global",
            "--add",
            key,
            "store" if path == default else f"store --file {shlex.quote(str(path))}",
        ]
    )
    return git_credential(name) == credential


def git_credential(name: str) -> tuple[str, str] | None:
    """The user name and token git, run in this directory, would send to the host `name` over HTTPS, as its credential helpers answer.

    Args:
        name: The host.

    Returns:
        The user name and token; None when no helper has both, where git would ask the user.
    """
    # No prompt: a helper answers, or there is no answer.
    quiet = {"GIT_TERMINAL_PROMPT": "0", "GIT_ASKPASS": "", "SSH_ASKPASS": ""}
    done = _run(
        ["git", "credential", "fill"],
        f"protocol=https\nhost={name.lower()}\n\n",
        env={**os.environ, **quiet},
    )
    if done is None or done.returncode != 0:
        return None
    answer = dict(
        line.split("=", 1) for line in done.stdout.splitlines() if "=" in line
    )
    if not answer.get("username") or not answer.get("password"):
        return None
    return answer["username"], answer["password"]


def gh_login(name: str) -> bool:
    """Whether `gh` has a login of its own for the host `name`, one it does not take from the environment.

    Args:
        name: The host.

    Returns:
        True when `gh auth login` was run for the host.
    """
    given = (
        "GH_TOKEN",
        "GITHUB_TOKEN",
        "GH_ENTERPRISE_TOKEN",
        "GITHUB_ENTERPRISE_TOKEN",
    )
    env = {k: v for k, v in os.environ.items() if k not in given}
    done = _run(["gh", "auth", "token", "--hostname", name.lower()], env=env)
    return done is not None and done.returncode == 0 and bool(done.stdout.strip())


def _run(
    cmd: list[str], stdin: str | None = None, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess | None:
    """Run a git or gh command quietly; None when it is missing or does not answer."""
    try:
        return subprocess.run(
            cmd,
            input=stdin,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=15,
            check=False,
            env=env,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
