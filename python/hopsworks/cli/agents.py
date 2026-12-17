"""The coding agents that build a factory system, and how the Terminal starts each one."""

from __future__ import annotations

import os
import shlex
import shutil
import signal
import subprocess
from pathlib import Path

import click
import yaml


AGENTS = ("claude", "copilot")
DEFAULT = "claude"
LABELS = {"claude": "Claude Code", "copilot": "GitHub Copilot"}

# ctx.meta keys `hops factory run` sets for the launch at the end of every create and resume.
AGENT = "hops.agent"
HERE = "hops.here"
NEW_REPO = "hops.new_repo"
# The GitHub account the Factory showed the user who asked for the new repository, when it said.
REPO_ACCOUNT = "hops.repo_account"
# Set on a create whose slug names no recorded system: only such a system takes the agent the create names.
NEW_SYSTEM = "hops.new_system"
# Set once a launch handed the build lease to an agent in another tmux window.
HANDED = "hops.handed"

# A Hopsworks Terminal sets this variable for its own proxy; only its presence is read.
_TERMINAL = "TERMINAL_SHARED_SECRET"
# The time a build's Terminal session has left when the build starts: above the longest factory's estimate.
BUILD_HOURS = 4


def with_repo_go_ahead(request: str, slug: str, account: str | None = None) -> str:
    """`request` with the user's go-ahead for the new GitHub repository the create form asked for.

    Claude Code's auto mode holds `gh repo create` under the user's account
    until the user confirms it; the form's answer is that confirmation.
    It names the account the form showed, so the build creates the repository under no other.

    Args:
        request: The build command.
        slug: The new system's slug.
        account: The GitHub account the Factory showed the user, when it said.

    Returns:
        The request.
    """
    mine = f"my GitHub account {account}" if account else "my GitHub account"
    return (
        f"{request} I confirm: create this system's new private GitHub repository under {mine}, "
        f"hops-{slug}, or the next free name the repository contract gives when that is taken."
    )


def check(agent: str) -> str:
    """The agent name, refused when the Terminal has no such agent.

    Args:
        agent: The name.

    Returns:
        The name.

    Raises:
        click.BadParameter: an agent the factories do not build with.
    """
    if agent not in AGENTS:
        raise click.BadParameter(
            f"{agent!r} is not a factory agent; use one of {', '.join(AGENTS)}",
            param_hint="--agent",
        )
    return agent


def recorded(target: Path) -> str | None:
    """The agent `system.yaml` in `target` records, None when it records none or there is no system.

    Args:
        target: The system's directory.

    Returns:
        The agent.
    """
    try:
        doc = yaml.safe_load((target / "system.yaml").read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return None
    agent = ((doc or {}).get("system") or {}).get("agent")
    return agent if isinstance(agent, str) else None


def of(target: Path) -> str:
    """The agent that builds the system in `target`: the one it records, else Claude Code, which built every system recorded before agents could be chosen.

    Args:
        target: The system's directory.

    Returns:
        The agent.
    """
    return recorded(target) or DEFAULT


def refuse_other(target: Path, requested: str | None) -> None:
    """Refuse an agent other than the one an existing system is built with: its conversation, and its build, stay with that agent.

    Args:
        target: The existing system's directory.
        requested: The agent asked for, or None.

    Raises:
        click.ClickException: `requested` is not the system's agent.
    """
    if requested is not None and requested != of(target):
        raise click.ClickException(
            f"{target.name} is built with {LABELS[of(target)]}; it cannot be built with {LABELS[requested]}"
        )


def argv(agent: str, request: str | None) -> list[str]:
    """The command that starts `agent` in the Terminal, on `request` when there is one.

    Copilot runs with every tool, path and URL allowed: a factory build has no
    one to answer a permission prompt (`--allow-all-tools` alone still asks for
    paths outside the directory). It runs the version the image pins, whatever
    the user's autoUpdate setting says: the factory chat reads that version's
    session log and question forms.

    Args:
        agent: The agent.
        request: The first prompt, such as a build command.

    Returns:
        The command.
    """
    if agent == "copilot":
        return [
            "copilot",
            "--allow-all",
            "--no-auto-update",
            *(["-i", request] if request else []),
        ]
    return ["claude", *([request] if request else [])]


def trusted(directory: Path) -> bool:
    """Whether the platform created `directory`, a factory draft or a repository a build created, so an agent may trust it unasked.

    A directory inside such a repository counts too (an analytics layer is built
    inside its pipeline's repository), as for the Claude wrapper. A repository the
    user named keeps the agent's own trust check, which covers the repository's
    agent hooks and MCP servers.

    Args:
        directory: The directory.

    Returns:
        Whether it is trusted.
    """
    from hopsworks.cli import factory_spec

    home = Path(os.environ.get("HOPSFS_USER_HOME_DIR") or os.path.expanduser("~"))
    resolved = directory.resolve()
    if resolved.is_relative_to((home / "factory-drafts").resolve()):
        return True
    try:
        known = (home / factory_spec.TRUSTED_DIRS).read_text("utf-8").splitlines()
    except OSError:
        return False
    for line in known:
        if not line or not Path(line).is_absolute():
            continue
        listed = Path(line).resolve()
        # A filesystem root would trust every directory.
        if listed != Path(listed.anchor) and resolved.is_relative_to(listed):
            return True
    return False


def env(agent: str, directory: Path, token: str | None) -> dict[str, str]:
    """The environment `agent` starts with in `directory`, holding the build lease `token`.

    Args:
        agent: The agent.
        directory: Where it starts.
        token: The build lease's token, None outside a system.

    Returns:
        The variables to add.
    """
    from hopsworks.cli import system_doc

    added = {system_doc.TOKEN_ENV: token} if token else {}
    # Copilot's one way to trust a folder without writing ~/.copilot/config.json,
    # which holds the login in plain text. It also allows every tool, as argv does.
    if agent == "copilot" and trusted(directory):
        added["COPILOT_ALLOW_ALL"] = "true"
    return added


def copilot_signed_in() -> bool:
    """Whether GitHub Copilot finds a login to start with; False only when it surely has none.

    Copilot CLI 1.0.121 started without a login drops the request it was
    started on, and a `gh` login made afterwards reaches it only when it starts
    again. Its sources, in its order: a token variable, its own login recorded
    for the host, then `gh` on the host.

    Returns:
        Whether it is signed in, True when that cannot be told.
    """
    from hopsworks.cli import github_host

    if any(
        os.environ.get(name)
        for name in ("COPILOT_GITHUB_TOKEN", "GH_TOKEN", "GITHUB_TOKEN")
    ):
        return True
    host = os.environ.get("COPILOT_GH_HOST") or github_host.host()
    host = host.removeprefix("https://").rstrip("/")
    config = Path(os.environ.get("COPILOT_HOME") or Path.home() / ".copilot")
    try:
        # JSONC holding its /login per host; any mention of the host counts.
        if host in (config / "config.json").read_text("utf-8"):
            return True
    except OSError:
        pass
    if not shutil.which("gh"):
        return True
    try:
        found = subprocess.run(
            ["gh", "auth", "token", "--hostname", host],
            capture_output=True,
            timeout=15,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return True
    return found.returncode == 0


def ready(agent: str, executable: str) -> None:
    """Refuse to start `agent` when it cannot take a request: not installed, or GitHub Copilot with no login.

    Args:
        agent: The agent.
        executable: Its command.

    Raises:
        click.ClickException: it cannot be started.
    """
    if not shutil.which(executable):
        raise click.ClickException(
            f"{LABELS[agent]} ({executable}) is not installed here; start it in a Hopsworks Terminal"
        )
    if agent == "copilot" and not copilot_signed_in():
        from hopsworks.cli import github_host

        raise click.ClickException(
            f"GitHub Copilot is not signed in on {github_host.host()}: log in to GitHub "
            "(Log in to GitHub on the system's page, or `github-login` here), then start it again"
        )


def record(target: Path, agent: str) -> None:
    """Write `agent` to the new system's `system.yaml` before its first build.

    Args:
        target: The system's directory.
        agent: The agent.
    """
    from hopsworks.cli import system_doc

    if recorded(target) == agent:
        return
    system_doc.update(
        target, lambda doc: doc.setdefault("system", {}).__setitem__("agent", agent)
    )


def keep_terminal() -> None:
    """Give the Terminal session this process runs in at least `BUILD_HOURS` before it ends.

    Hopsworks stops a Terminal when its session expires, whatever runs in it, and
    a build's agent with it.
    Best effort: outside a Terminal, with no session, or when Hopsworks refuses
    the extension, the session is left as it is and the build starts anyway.
    """
    if not os.environ.get(_TERMINAL):
        return
    from hopsworks.cli import session, terminal_api

    try:
        project = session.get_project(click.get_current_context())
        left = (terminal_api.get_session(project.id) or {}).get(
            "minutesUntilExpiration"
        )
        if left is None or left >= BUILD_HOURS * 60:
            return
        hours = -(-(BUILD_HOURS * 60 - left) // 60)
        extended = terminal_api.extend_session(project.id, int(hours))
    except Exception as failure:  # noqa: BLE001 - the build starts whatever the session's state
        click.echo(
            f"Could not give the Terminal session more time ({failure}); "
            "`hops session extend` does it, before the session ends and the build with it.",
            err=True,
        )
        return
    now = (extended or {}).get("minutesUntilExpiration")
    click.echo(
        f"The Terminal session had {left} minutes left; extended to {now} so the build can finish."
    )


def start(
    directory: Path,
    agent: str,
    request: str | None,
    lease: bool,
    here: bool,
    window: str | None = None,
) -> None:
    """Start `agent` in `directory` on `request`, in this process or in a new tmux window.

    With `lease`, the system's build lease is taken first and handed to the
    agent; a lease another builder holds refuses before anything starts. The
    lease is given back when the agent exits, or at once when it cannot be
    started. A build in a Terminal also gets its session extended
    (`keep_terminal`). In this process the agent runs as a child and this process exits
    with its status; a new tmux window runs `hops factory launch`, which does the
    same there.

    Args:
        directory: Where the agent starts, a system's directory for a build.
        agent: The agent.
        request: The first prompt.
        lease: Take the system's build lease.
        here: Run in this process (the Terminal tab that ran the command), never a new window.
        window: The new tmux window's name, the directory's name by default.

    Raises:
        click.ClickException: the agent cannot be started (see `ready`).
        system_doc.LeaseHeld: another builder holds the lease.
    """
    from hopsworks.cli import system_doc

    command = argv(agent, request)
    ready(agent, command[0])
    held = system_doc.acquire(directory) if lease else None
    if lease:
        keep_terminal()
    try:
        if not here and os.environ.get("TMUX") and shutil.which("tmux"):
            _open_window(directory, agent, command, request, held, window)
            return
        _run_here(directory, agent, command, held)
    except Exception:
        if held is not None and not os.environ.get(system_doc.TOKEN_ENV):
            system_doc.release(directory, held["token"])
        raise


def _environment(
    agent: str, directory: Path, held: dict | None
) -> tuple[dict[str, str], list[str]]:
    """The variables `agent` gets in `directory` and the inherited ones it must not get."""
    added = env(agent, directory, held["token"] if held else None)
    # Trust is this launch's decision, never one inherited from the caller's environment.
    cleared = (
        ["COPILOT_ALLOW_ALL"]
        if agent == "copilot" and "COPILOT_ALLOW_ALL" not in added
        else []
    )
    return added, cleared


def _open_window(
    directory: Path,
    agent: str,
    command: list[str],
    request: str | None,
    held: dict | None,
    window: str | None,
) -> None:
    from hopsworks.cli import system_doc

    if held is None:
        added, cleared = _environment(agent, directory, None)
        # A tmux window starts from the server's environment, not this one's.
        line = [
            "env",
            *(f"-u{name}" for name in cleared),
            *(f"{k}={v}" for k, v in added.items()),
            *command,
        ]
    else:
        # The window adopts the lease and gives it back when its agent exits.
        line = [
            "env",
            f"{system_doc.TOKEN_ENV}={held['token']}",
            shutil.which("hops") or "hops",
            "factory",
            "launch",
            "--dir",
            str(directory),
            *(["--", request] if request else []),
        ]
    subprocess.run(
        [
            "tmux",
            "new-window",
            "-n",
            window or directory.name,
            "-c",
            str(directory),
            shlex.join(line),
        ],
        check=True,
    )
    click.echo(
        f"\nBuilding in the tmux window '{window or directory.name}'; the Hopsworks UI shows its progress."
    )


def _run_here(
    directory: Path, agent: str, command: list[str], held: dict | None
) -> None:
    from hopsworks.cli import system_doc

    added, cleared = _environment(agent, directory, held)
    # In the directory, so the agent reads its AGENTS.md.
    os.chdir(directory)
    environment = {
        **{k: v for k, v in os.environ.items() if k not in cleared},
        **added,
    }
    if held is None:
        os.execvpe(command[0], command, environment)
    status = _supervise(command, environment)
    system_doc.release(directory, held["token"])
    raise SystemExit(128 - status if status < 0 else status)


def _supervise(command: list[str], environment: dict[str, str]) -> int:
    """Run the agent in this terminal until it exits and return its status, so the lease can be given back after it.

    Ctrl+C, Ctrl+Backslash and a closed pane reach the agent too, which decides
    what they mean; this process waits for it. The handler is a function, not
    SIG_IGN, which the agent would inherit. SIGTERM still stops this process.
    """
    # SIGQUIT and SIGHUP are POSIX only.
    names = ("SIGINT", "SIGQUIT", "SIGHUP")
    signals = [getattr(signal, n) for n in names if hasattr(signal, n)]
    # On Windows npm installs the agent as a .cmd script, which CreateProcess finds only by its path.
    found = shutil.which(command[0])
    if found and found.lower().endswith((".cmd", ".bat")):
        command = [found, *command[1:]]
    previous = {s: signal.signal(s, lambda *_: None) for s in signals}
    try:
        return subprocess.run(command, env=environment, check=False).returncode
    finally:
        for s, handler in previous.items():
            signal.signal(s, handler)
