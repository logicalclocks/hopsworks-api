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
# The variables `gh` takes a token from instead of the login it has of its own.
GH_TOKEN_VARS = (
    "GH_TOKEN",
    "GITHUB_TOKEN",
    "GH_ENTERPRISE_TOKEN",
    "GITHUB_ENTERPRISE_TOKEN",
)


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
    """The GitHub credential the account holds now for exactly the host `name`, as a Hopsworks Terminal or Jupyter server has it mounted.

    Hopsworks keeps the mounted file current: it follows a credential saved, replaced or removed
    under Account settings > Git providers while the Terminal runs, which ~/.git-credentials,
    written when the Terminal started, does not.

    Args:
        name: The host.
        mount: The directory Hopsworks mounts the account's git credentials at, `MOUNT` by default.

    Returns:
        Whether the mount is there, so the answer is the account's; and the user name and token, None when the account has none for the host.
    """
    mount = mount or MOUNT
    if not mount.is_dir():
        return False, None
    # A Terminal mounts the GitHub entries as `github`, kept while empty; a Jupyter server mounts every provider's
    # entries as one `data` file, which the host match below reads just as well.
    for file in ("github", "data"):
        if not (mount / file).exists():
            continue
        try:
            text = (mount / file).read_text(encoding="utf-8")
        except OSError:
            # One that cannot be read is not the account's either, and ~/.git-credentials, a copy that may be
            # stale, must not stand in for it.
            return True, None
        return True, _credential_in(text, name)
    # Mounted without either file: the account has no GitHub credential.
    return True, None


def sync(
    name: str, credential: tuple[str, str] | None, path: Path | None = None
) -> bool:
    """Make git over HTTPS use `credential`, and no other, for the host `name`: the account that `gh` is given.

    Only for a Hopsworks Terminal, whose ~/.git-credentials is the platform's to write.
    Nothing is written when git already sends `credential`, as the Terminal's `hops` helper does from the mounted credentials: no copy of the token is made.
    Otherwise the file is changed through `git credential-store`, which locks it as git does, and only when it differs.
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
    if credential is not None and git_credential(name) == credential:
        return True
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
            "store"
            if path == default
            else f"store --file {shlex.quote(path.as_posix())}",
        ]
    )
    return git_credential(name) == credential


def git_credential(name: str, url: str | None = None) -> tuple[str, str] | None:
    """The user name and token git, run in this directory, would send to the host `name` over HTTPS, as its credential helpers answer.

    Args:
        name: The host.
        url: The repository's whole HTTPS URL, as git pushes to it: git may be configured with a helper for one repository or owner alone, and a user name in the URL selects the credential. None asks for the host.

    Returns:
        The user name and token; None when no helper has both, where git would ask the user.
    """
    # No prompt: a helper answers, or there is no answer.
    quiet = {"GIT_TERMINAL_PROMPT": "0", "GIT_ASKPASS": "", "SSH_ASKPASS": ""}
    asked = f"url={url}\n\n" if url else f"protocol=https\nhost={name.lower()}\n\n"
    done = _run(["git", "credential", "fill"], asked, env={**os.environ, **quiet})
    if done is None or done.returncode != 0:
        return None
    answer = dict(
        line.split("=", 1) for line in done.stdout.splitlines() if "=" in line
    )
    if not answer.get("username") or not answer.get("password"):
        return None
    return answer["username"], answer["password"]


def on_host(url: str, name: str) -> bool:
    """Whether git reaches the repository `url` over HTTPS on the host `name`, so the host's credential is what it sends.

    Args:
        url: The remote's URL.
        name: The host.

    Returns:
        False for SSH, another scheme, another host, or a URL with no repository path.
    """
    try:
        parts = urlsplit(url.strip())
        hostname = (parts.hostname or "").lower()
    except ValueError:
        return False
    return (
        parts.scheme == "https"
        and hostname == name.lower()
        and bool(parts.path.strip("/"))
    )


def sends_authorization(
    url: str, cwd: Path | str | None = None, env: dict[str, str] | None = None
) -> bool:
    """Whether git, run in `cwd` with `env`, sends `url` an `Authorization` header of its own (`http.extraHeader`).

    The directory and the environment are those of the push asked about: a header configured in another repository says nothing of it.

    Such a header, as `actions/checkout` configures one, authenticates the push whatever a credential helper answers,
    so the helper's credential does not say who pushes.
    Every configuration git reads here counts: the repository's, the user's, the system's, and the environment's.
    A header set for a URL counts when that URL is on the same host, or cannot be told apart; the path is not compared.

    Args:
        url: The HTTPS URL git pushes to.
        cwd: The directory the push runs in, this one when not given.
        env: The environment the push runs in, this process's when not given.

    Returns:
        True when one is configured, and when git's configuration could not be read.
    """
    done = _run(
        ["git", "config", "--get-regexp", r"^http\.(.*\.)?extraheader$"],
        env=env,
        cwd=cwd,
    )
    if done is None or done.returncode not in (0, 1):
        return True
    try:
        target = (urlsplit(url.strip()).hostname or "").lower()
    except ValueError:
        return True
    for line in done.stdout.splitlines():
        key, _, value = line.partition(" ")
        if not value.strip().lower().startswith("authorization:"):
            continue
        scope = key[len("http.") : -len("extraheader")].rstrip(".")
        if not scope:
            return True
        try:
            scoped = (urlsplit(scope).hostname or "").lower()
        except ValueError:
            return True
        if not scoped or "*" in scoped or scoped == target:
            return True
    return False


def push_urls(remote: str) -> list[str] | None:
    """Every URL a push to `remote` from this directory goes to, as git resolves them (`pushurl`, `pushInsteadOf`).

    Args:
        remote: The remote's name.

    Returns:
        The URLs; None when git has no such remote here.
    """
    done = _run(["git", "remote", "get-url", "--push", "--all", remote])
    if done is None or done.returncode != 0:
        return None
    return [line.strip() for line in done.stdout.splitlines() if line.strip()] or None


def redacted(url: str) -> str:
    """The URL `url` without the user name and password it may carry, to show the user.

    Args:
        url: The URL.

    Returns:
        The URL with nothing before the last `@` of its address; over-cut rather than shown when in doubt.
    """
    scheme, sep, rest = url.strip().partition("://")
    if not sep:
        return url.strip()
    return f"{scheme}://{rest.rsplit('@', 1)[-1]}"


def token_login(name: str, token: str) -> str | None:
    """The login of the account `token` authenticates as on the GitHub host `name`: whose repositories `gh` creates with it.

    The user name a token is saved under does not say: GitHub takes any user name with a token.

    Args:
        name: The host.
        token: The token.

    Returns:
        The login; None when the host did not say, because it refused the token or could not be reached.
    """
    import requests

    def bearer(request: requests.PreparedRequest) -> requests.PreparedRequest:
        request.headers["Authorization"] = f"Bearer {token}"
        return request

    try:
        # Given as `auth`, the token is what Requests sends: with a header alone, a ~/.netrc
        # entry for the host replaces it, and the answer is that entry's account.
        # No redirect is followed, where Requests would drop the token and read ~/.netrc again.
        response = requests.get(
            f"{api_base(name)}/user",
            auth=bearer,
            headers={"Accept": "application/vnd.github+json"},
            timeout=30,
            allow_redirects=False,
        )
        login = response.json().get("login") if response.status_code == 200 else None
    except (requests.RequestException, ValueError, AttributeError):
        return None
    return login if isinstance(login, str) and login else None


def token_check(name: str, token: str) -> tuple[str, str | None, set[str] | None]:
    """What the GitHub host `name` says of `token`: whether it accepts it, whose it is, and what it may do.

    The host is asked directly, so the answer is this token's alone, whatever logins `gh` holds.

    Args:
        name: The host.
        token: The token.

    Returns:
        `"ok"` with the login the token authenticates as and its OAuth scopes; `"rejected"` when the host refused the token as a credential (401); `"unreachable"` when the host did not answer, or answered anything else.
        The scopes are None when the host does not list them (no `X-OAuth-Scopes` header, as for a fine-grained token), so what the token may do cannot be told; an empty set is a token that lists none.
    """
    import requests

    def bearer(request: requests.PreparedRequest) -> requests.PreparedRequest:
        request.headers["Authorization"] = f"Bearer {token}"
        return request

    try:
        # As in `token_login`: the token is given as `auth` and no redirect is followed.
        response = requests.get(
            f"{api_base(name)}/user",
            auth=bearer,
            headers={"Accept": "application/vnd.github+json"},
            timeout=30,
            allow_redirects=False,
        )
        if response.status_code == 401:
            return "rejected", None, None
        login = response.json().get("login") if response.status_code == 200 else None
    except (requests.RequestException, ValueError, AttributeError):
        return "unreachable", None, None
    if not isinstance(login, str) or not login:
        return "unreachable", None, None
    listed = response.headers.get("X-OAuth-Scopes")
    scopes = (
        None
        if listed is None
        else {scope.strip() for scope in listed.split(",") if scope.strip()}
    )
    return "ok", login, scopes


def gh_login(name: str) -> bool:
    """Whether `gh` has a login of its own for the host `name`, one it does not take from the environment.

    Args:
        name: The host.

    Returns:
        True when `gh auth login` was run for the host.
    """
    env = {k: v for k, v in os.environ.items() if k not in GH_TOKEN_VARS}
    done = _run(["gh", "auth", "token", "--hostname", name.lower()], env=env)
    return done is not None and done.returncode == 0 and bool(done.stdout.strip())


def _run(
    cmd: list[str],
    stdin: str | None = None,
    env: dict[str, str] | None = None,
    cwd: Path | str | None = None,
) -> subprocess.CompletedProcess | None:
    """Run a git or gh command quietly; None when it is missing or does not answer."""
    try:
        # Bytes in: in text mode Windows sends "\r\n", and git reads the "\r" as part of the value.
        done = subprocess.run(
            cmd,
            **(
                {"stdin": subprocess.DEVNULL}
                if stdin is None
                else {"input": stdin.encode("utf-8")}
            ),
            capture_output=True,
            timeout=15,
            check=False,
            env=env,
            cwd=cwd,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return subprocess.CompletedProcess(
        done.args,
        done.returncode,
        done.stdout.decode("utf-8", "replace"),
        done.stderr.decode("utf-8", "replace"),
    )
