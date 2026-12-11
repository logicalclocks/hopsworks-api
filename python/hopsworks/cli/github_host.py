"""The GitHub host a cluster uses: github.com, or the GitHub Enterprise Cloud tenant in GH_HOST."""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit


DEFAULT = "github.com"
# Lower-case DNS labels, at least two of them, at most 160 characters: the host rule
# Hopsworks git providers use.
HOSTNAME = re.compile(
    r"^(?=.{1,160}$)[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$"
)
TENANT_SUFFIX = ".ghe.com"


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


def credential_for(name: str, path: Path | None = None) -> str | None:
    """The token ~/.git-credentials holds for exactly the host `name`, decoded; None when it holds none.

    The Terminal writes there the tokens saved under Account settings > Git providers,
    one `https://<user>:<token>@<host>` line per host.

    Args:
        name: The host.
        path: The credentials file, ~/.git-credentials by default.

    Returns:
        The token.
    """
    path = path or Path.home() / ".git-credentials"
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    for line in lines:
        parts = urlsplit(line.strip())
        if (
            parts.scheme == "https"
            and (parts.hostname or "").lower() == name.lower()
            and parts.password
        ):
            return unquote(parts.password)
    return None


def saved_credential(name: str) -> tuple[str, str] | None:
    """The GitHub credential saved under Account settings > Git providers for exactly the host `name`.

    Needs a live client. The Terminal writes these to ~/.git-credentials when it
    starts, so this is for a token saved since.

    Args:
        name: The host.

    Returns:
        The user name and the token, None when the account has no complete credential for the host.
    """
    from hopsworks_common import client

    reply = client._get_instance()._send_request("GET", ["users", "git", "provider"])
    for item in (reply or {}).get("items") or []:
        if (
            str(item.get("gitProvider") or "").lower() == "github"
            and (item.get("host") or DEFAULT).lower() == name.lower()
            and item.get("username")
            and item.get("token")
        ):
            return item["username"], item["token"]
    return None


def remember(name: str, username: str, token: str, path: Path | None = None) -> None:
    """Record a credential for the host `name` in ~/.git-credentials, as the Terminal does when it starts.

    git over HTTPS then uses it too: the credential store is made git's helper
    when git has none; a helper the user chose is left alone.

    Args:
        name: The host.
        username: The account the token belongs to.
        token: The token.
        path: The credentials file, ~/.git-credentials by default.
    """
    path = path or Path.home() / ".git-credentials"
    line = (
        f"https://{quote(username, safe='')}:{quote(token, safe='')}@{name.lower()}\n"
    )
    try:
        before = path.read_text(encoding="utf-8")
    except OSError:
        before = ""
    if before and not before.endswith("\n"):
        before += "\n"
    path.touch(mode=0o600, exist_ok=True)
    path.chmod(0o600)
    path.write_text(before + line, encoding="utf-8")
    try:
        helper = subprocess.run(
            ["git", "config", "--global", "--get", "credential.helper"],
            capture_output=True,
            timeout=15,
            check=False,
        )
        if helper.returncode == 1 and not helper.stdout.strip():
            subprocess.run(
                ["git", "config", "--global", "credential.helper", "store"],
                capture_output=True,
                timeout=15,
                check=False,
            )
    except (OSError, subprocess.TimeoutExpired):
        pass
