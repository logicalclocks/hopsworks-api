"""``hops factory system`` — the systems the project's factories built.

A system is registered by where its code lives, so every member of the project
sees it in the Hopsworks UI: a HopsFS directory in the project, or the Git
repository of a system built from an external client. ``hops factory run`` and
the build commands register systems themselves; these commands list them,
register or remove one by hand, report a system's health and delete it with
what it created. A change to a built system, an analytics layer's data marts
included, is a change request: ``hops factory run <factory> <system> --change``.
"""

from __future__ import annotations

import contextlib
import os
import re
import shlex
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import cached_property
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote

import click
from hopsworks.cli import output, session
from hopsworks_common.client.exceptions import RestAPIError


def hopsfs_mount() -> Path | None:
    """The HopsFS mount the terminal's home directory is under, None outside a Hopsworks terminal.

    Returns:
        The directory holding `Users/<user>`, the home `HOPSFS_USER_HOME_DIR` names.
    """
    home = Path(os.environ.get("HOPSFS_USER_HOME_DIR", ""))
    return home.parent.parent if home.parent.name == "Users" else None


# The registry stores the origin URL with a fragment identifying the system's subdirectory.
_GIT_DIRECTORY = "#hopsworks-path=/"
# Older manifests can use capitals, underscores or dots. The slug must still
# be a single path component and a literal prefix for wildcard cleanup.
_ASSET_SLUG = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")


def _git_root(path: Path) -> Path | None:
    try:
        result = subprocess.run(
            ["git", "-C", str(path), "rev-parse", "--show-toplevel"],
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
    except OSError:  # No git installed, as is common on Windows.
        return None
    return Path(result.stdout.strip()).resolve() if result.returncode == 0 else None


def _entry_slug(entry: dict) -> str:
    location = str(entry.get("pathToCode") or "")
    _, marker, relative = location.partition(_GIT_DIRECTORY)
    return (unquote(relative) if marker else location).rstrip("/").rsplit("/", 1)[-1]


def code_location(path: Path, project: str | None = None) -> str:
    """Where a system's code is, as the registry stores it.

    A directory under the Hopsworks terminal's HopsFS mount becomes its HopsFS path
    (``/Projects/<project>/...``); any other directory becomes the URL of its Git
    repository's ``origin``, with the relative directory in the fragment for a nested system.

    Args:
        path: The system's directory.
        project: The project's name, when the environment does not say.

    Returns:
        The HopsFS path or the Git URL.

    Raises:
        click.ClickException: when the directory is neither in HopsFS nor in a Git repository with an origin.
    """
    resolved = path.resolve()
    mount = hopsfs_mount()
    if mount is not None:
        try:
            relative = resolved.relative_to(mount.resolve())
        except ValueError:
            relative = None
        if relative is not None:
            name = (
                project
                or os.environ.get("PROJECT_NAME")
                or os.environ.get("HOPSWORKS_PROJECT")
            )
            if not name:
                raise click.ClickException(
                    "cannot tell which project this HopsFS mount belongs to"
                )
            return f"/Projects/{name}/{relative.as_posix()}"
    return _git_location(resolved)


def _git_location(resolved: Path) -> str:
    """Identify a Git checkout by origin and path within the work tree."""
    try:
        origin = subprocess.run(
            ["git", "-C", str(resolved), "remote", "get-url", "origin"],
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        ).stdout.strip()
    except OSError:  # No git installed, as is common on Windows.
        origin = ""
    if not origin:
        raise click.ClickException(
            f"{resolved} is neither in the project's HopsFS nor in a Git repository with an origin"
        )
    root = _git_root(resolved)
    if root is None:
        raise click.ClickException(f"cannot find the Git work tree for {resolved}")
    relative = resolved.relative_to(root)
    if relative == Path("."):
        return origin
    return origin.rstrip("/") + _GIT_DIRECTORY + quote(relative.as_posix())


def register(
    ctx: click.Context, path: Path, name: str | None = None, factory: str | None = None
) -> dict:
    """Register the system at `path`, built by `factory`, with the project's registry; returns the stored entry.

    The factory version and definition digest its system.yaml records go along, so the
    registry records the definition the system was generated from, not the factory's current one.

    Args:
        ctx: Click context.
        path: The system's directory.
        name: Its display name.
        factory: The factory that built it.

    Returns:
        The registry entry.
    """
    from hopsworks.cli import system_doc
    from hopsworks_common.core import ml_system_api

    project = session.get_project(ctx)
    recorded = system_doc.read(path)[0].get("factory") or {}
    if not isinstance(recorded, dict) or (
        factory is not None and recorded.get("name") not in (None, factory)
    ):
        recorded = {}
    location = code_location(path, getattr(project, "name", None))
    if _GIT_DIRECTORY in location:
        name = path.resolve().name if name is None else name
    if not location.startswith("/Projects/"):
        location = _registered_git_location(location, name)
    return ml_system_api._register(
        location,
        name,
        factory or recorded.get("name"),
        factory_version=recorded.get("version"),
        factory_digest=recorded.get("digest"),
    )


def _same_origin(left: str, right: str) -> bool:
    from hopsworks.cli import teardown

    if left.rstrip("/") == right.rstrip("/"):
        return True
    return teardown.same_repository(
        teardown.git_repository(left), teardown.git_repository(right)
    )


def _registered_git_location(location: str, name: str | None) -> str:
    """Reuse the stored clone URL and prevent ambiguous legacy registrations."""
    from hopsworks_common.core import ml_system_api

    origin, nested, relative = location.partition(_GIT_DIRECTORY)
    legacy = None
    for entry in ml_system_api._list():
        stored = str(entry.get("pathToCode") or "")
        remote, marker, directory = stored.partition(_GIT_DIRECTORY)
        if not _same_origin(origin, remote):
            continue
        if (marker, directory) == (nested, relative):
            return stored
        if nested and not marker and entry.get("name") == name:
            legacy = entry
    if legacy is not None:
        # The registry keys an entry by its path, so the entry cannot be given its subdirectory in place.
        raise click.ClickException(
            f"Registry entry {legacy['id']} names {name!r} for the whole repository, as "
            "older versions of the CLI registered it, so it cannot tell which directory "
            "is this system. If it is this one, remove it with "
            f"`hops factory system remove {legacy['id']}` and retry, which registers "
            "this directory; otherwise register this one under another name."
        )
    return location


def _when(value):
    # The API sends dates as epoch milliseconds.
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / 1000, tz=timezone.utc)
    return value


@click.group("system")
def system_group() -> None:
    """The systems the project's factories built: list, register, status, remove and delete them."""


@system_group.command("list")
@click.option("--factory", help="Only the systems this factory built.")
@click.pass_context
def system_list(ctx: click.Context, factory: str | None) -> None:
    """List the project's systems, newest first, with the factory that built each and whether you can open its code.

    Args:
        ctx: Click context.
        factory: Only this factory's systems.
    """
    from hopsworks_common.core import ml_system_api

    session.get_project(ctx)
    systems = ml_system_api._list(factory)
    if output.JSON_MODE:
        output.print_json(systems)
        return
    access = {True: "yes", False: "no", None: "repository"}

    def code_access(s: dict) -> str:
        if s.get("available") is False:
            return "unavailable"
        return access.get(s.get("accessible"), "-")

    output.print_table(
        ["ID", "NAME", "FACTORY", "OWNER", "UPDATED", "CODE ACCESS", "PATH"],
        [
            [
                s.get("id"),
                s.get("name"),
                f"{s.get('factory') or '-'} v{s.get('factoryVersion') or '?'}",
                s.get("ownerName") or s.get("owner"),
                output.format_ts(_when(s.get("lastUpdated"))),
                code_access(s),
                s.get("pathToCode"),
            ]
            for s in systems
        ],
    )


@system_group.command("register")
@click.argument("slug_or_dir", required=False, default=".")
@click.option("--name", help="Display name; defaults to the directory name.")
@click.option(
    "--factory",
    help="The factory that built it (hops factory list); a new entry defaults to ml-batch.",
)
@click.pass_context
def system_register(
    ctx: click.Context, slug_or_dir: str, name: str | None, factory: str | None
) -> None:
    """Register the system SLUG_OR_DIR (default: the current directory), or refresh its entry.

    Args:
        ctx: Click context.
        slug_or_dir: The system's slug or directory, found as the lease commands find it: a build runs in the system's own directory and names it by slug.
        name: Display name.
        factory: The factory that built it.
    """
    path = _system_path(slug_or_dir) or Path(slug_or_dir)
    if not path.is_dir():
        raise click.ClickException(f"no system {slug_or_dir!r} under {Path.cwd()}")
    entry = register(ctx, path, name, factory)
    output.success(f"Registered {entry.get('name')} at {entry.get('pathToCode')}")


def _find(system: str) -> dict:
    """The registry entry of `system`: its id, its name, or its directory's name (the slug)."""
    from hopsworks_common.core import ml_system_api

    if system.isdigit():
        with contextlib.suppress(Exception):
            return ml_system_api._get(int(system))
    matches = [
        s
        for s in ml_system_api._list()
        if system
        in (
            str(s.get("id")),
            s.get("name"),
            _entry_slug(s),
        )
    ]
    if not matches:
        raise click.ClickException(f"no system {system!r} in this project")
    if len(matches) > 1:
        raise click.ClickException(
            f"{len(matches)} systems are named {system!r}; use its id"
        )
    return matches[0]


def _local_dir(entry: dict) -> Path | None:
    """The system's directory under the terminal's HopsFS mount, None when its code is elsewhere."""
    code = str(entry.get("pathToCode") or "")
    mount = hopsfs_mount()
    found = code.split("/", 3)
    if not code.startswith("/Projects/") or len(found) < 4 or mount is None:
        return None
    return mount / found[3]


def _checkout_root(
    entry: dict, directory: Path | None
) -> tuple[str, Path | None, tuple[str, str, str] | None]:
    """The system's registered origin, and the local checkout and repository other systems may share."""
    from hopsworks.cli import teardown

    origin = str(entry.get("pathToCode") or "").partition(_GIT_DIRECTORY)[0]
    if not directory or origin.startswith("/Projects/"):
        return origin, None, None
    root = _git_root(directory)
    repository = teardown.git_repository(origin) if root else None
    return origin, root, repository


def _same_repository(
    other_origin: str, origin: str, repository: tuple[str, str, str] | None
) -> bool:
    from hopsworks.cli import teardown

    if other_origin.rstrip("/") == origin.rstrip("/"):
        return True
    # Only the same repository is read from this checkout: one that may be it on a host that ignores case may also be another.
    return teardown.same_repository(teardown.git_repository(other_origin), repository)


def _peer_directory(
    other: dict,
    root: Path | None,
    origin: str,
    repository: tuple[str, str, str] | None,
) -> Path | None:
    """Where another system's code is: in the shared checkout when it is in the same repository, else in HopsFS."""
    location = str(other.get("pathToCode") or "")
    other_origin, marker, relative = location.partition(_GIT_DIRECTORY)
    if root is None or not _same_repository(other_origin, origin, repository):
        return _local_dir(other)
    candidate = (root / unquote(relative)).resolve() if marker else root
    if candidate == root or root in candidate.parents:
        return candidate
    return _local_dir(other)


@dataclass(frozen=True)
class _Committed:
    """A system.yaml as a commit of a checkout holds it."""

    root: Path
    commit: str
    path: str

    def __str__(self) -> str:
        return f"{self.commit}:{self.path}"

    @cached_property
    def document(self) -> Any:
        """Parse this immutable copy once for project selection and ownership checks."""
        import yaml

        data = subprocess.check_output(
            ["git", "-C", str(self.root), "show", str(self)], stderr=subprocess.PIPE
        )
        return yaml.safe_load(data.decode("utf-8"))

    def last_written(self) -> int:
        """Commit time of the last change to this path on this branch."""
        written = _git_lines(
            self.root, "log", "-1", "--format=%ct", self.commit, "--", self.path
        )
        return int(written[0]) if written else 0


@dataclass
class _PeerCheckout:
    """Read the remote branch tips once per ownership check, including the check under the lease."""

    root: Path

    @cached_property
    def remote_branches(self) -> tuple[str, dict[str, str]]:
        from hopsworks.cli import teardown

        origin = teardown._git(self.root, "remote", "get-url", "origin").stdout.strip()
        repository = teardown.git_repository(origin) if origin else None
        result = teardown._git(
            self.root,
            "ls-remote",
            "--symref",
            "origin",
            "HEAD",
            "refs/heads/hops/*",
            # Sign in to GitHub through gh, as the other remote operations of cleanup do.
            host=repository[0] if repository else None,
        )
        if result.returncode:
            errors = result.stderr.strip().splitlines()
            reason = errors[-1] if errors else f"git exited with {result.returncode}"
            raise click.ClickException(
                f"Cannot verify the peer manifests on origin: {reason}. "
                "Cleanup reads them to keep what other systems use. Check access to the "
                "repository and retry cleanup; without --assets, hops factory system delete "
                "removes only the registry entry."
            )
        default = "main"
        heads = {}
        for line in result.stdout.splitlines():
            value, ref = line.split("\t")
            if value.startswith("ref: refs/heads/"):
                default = value.removeprefix("ref: refs/heads/")
            elif ref == "HEAD":
                heads[default] = value
            else:
                heads[ref.removeprefix("refs/heads/")] = value
        return default, heads

    def tips_for(self, directory: Path, project: str | None) -> list[str]:
        """Published and unpublished revisions that can hold this peer's manifest."""
        branch = f"hops/{directory.name}"
        branches = [branch, f"{branch}-{project}"] if project else [branch]
        default, remote = self.remote_branches
        prefixes = tuple(name + "/" for name in branches)
        tips = {
            name: commit
            for name, commit in remote.items()
            if name == default or name in branches or name.startswith(prefixes)
        }
        for commit in set(tips.values()):
            if _git_lines(self.root, "cat-file", "-t", commit) != ["commit"]:
                raise click.ClickException(
                    f"The current origin revision for {directory.name} is missing locally. "
                    # A single-branch clone fetches only its own branch.
                    'Run git fetch origin "+refs/heads/*:refs/remotes/origin/*" and retry cleanup.'
                )

        # A local-only branch can contain a peer's latest build. A divergent
        # published branch has two possible definitions, so refuse to choose.
        refs = [f"refs/heads/{name}" for name in [*branches, default]]
        for ref in _git_lines(
            self.root,
            "for-each-ref",
            "--format=%(refname:strip=2)%09%(objectname)",
            *refs,
        ):
            name, local = ref.split("\t")
            published = tips.setdefault(name, local)
            if local != published and _git_lines(
                self.root, "merge-base", local, published
            ) != [local]:
                raise click.ClickException(
                    f"Local branch {name} has changes not on origin. Reconcile the peer branch and retry cleanup."
                )

        # The Factory branch wins a timestamp tie with the default branch.
        if default in tips:
            tips[default] = tips.pop(default)
        return list(dict.fromkeys(tips.values()))


def _manifest_of(
    other: dict,
    other_directory: Path | None,
    checkout: _PeerCheckout | None,
    project: str | None,
) -> Path | _Committed | str | None:
    """Where another system's system.yaml is: committed in this checkout, here, in HopsFS, or None where it cannot be read.

    In this checkout the work tree may hold another branch's copy, so it is read only when no commit holds one.
    A commit of a build in another project, on a branch of the same name, holds that build's copy, so it is passed over.
    """
    in_checkout = (
        checkout is not None
        and other_directory is not None
        and other_directory.is_relative_to(checkout.root)
    )
    if in_checkout:
        committed = _committed_manifests(checkout, other_directory, project)
        if committed:
            fallback = None
            for manifest in committed:  # newest first
                rank = _build_rank(manifest, project)
                if rank == 0:
                    return manifest
                if rank == 1 and fallback is None:
                    fallback = manifest
            return fallback
    if other_directory is not None:
        return other_directory / "system.yaml"
    location = str(other.get("pathToCode") or "").rstrip("/")
    return f"{location}/system.yaml" if location.startswith("/Projects/") else None


def _committed_manifests(
    checkout: _PeerCheckout, directory: Path, project: str | None
) -> list[_Committed]:
    """Where the system.yaml of the system in `directory` is committed in the checkout at `root`, the newest copy first.

    The Factory gives each system its own branch, `hops/<slug>`, or `hops/<slug>-<project>` when a build in another project has that one, and later `hops/<slug>/<date>-<instruction>` beside it.
    Merged, they land on the default branch: the remote's, or `main` in a repository without a remote.
    So the work tree may hold another branch's copy of it, or none.
    A copy is as new as the commit that last wrote it, since a merged branch may be kept while the system moves on elsewhere.
    """
    root = checkout.root
    path = (directory / "system.yaml").relative_to(root).as_posix()
    manifests = [
        _Committed(root, commit, path)
        for commit in checkout.tips_for(directory, project)
        if _git_lines(root, "cat-file", "-t", f"{commit}:{path}") == ["blob"]
    ]
    if len(manifests) > 1:
        manifests.sort(key=_Committed.last_written, reverse=True)
    return manifests


def _build_rank(manifest: _Committed, project: str | None) -> int | None:
    """How likely the committed system.yaml is of a build in `project`, as its `system.target.project` records: 0 when it records `project`, 1 when it records none, None when it records another.

    One that cannot be parsed ranks 0, so the peer's read of it reports what is wrong.
    """
    import yaml

    if project is None:
        return 0
    try:
        doc = manifest.document
    except (subprocess.CalledProcessError, UnicodeError, yaml.YAMLError):
        return 0
    block = (doc.get("system") or doc.get("layer")) if isinstance(doc, dict) else None
    target = block.get("target") if isinstance(block, dict) else None
    recorded = target.get("project") if isinstance(target, dict) else None
    if recorded == project:
        return 0
    return 1 if recorded is None else None


def _git_lines(root: Path, *args: str) -> list[str]:
    """The lines git prints for `args` in the checkout at `root`, none when it fails."""
    result = subprocess.run(
        ["git", "-C", str(root), *args],
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    return result.stdout.splitlines() if result.returncode == 0 else []


def _read_manifest(manifest: Path | str) -> str | None:
    """Read a local or HopsFS manifest, returning None when it is absent."""
    from hopsworks.cli import teardown
    from hopsworks_common.core import dataset_api

    if isinstance(manifest, Path):
        try:
            return manifest.read_text("utf-8")
        except FileNotFoundError:
            return None
    try:
        found = dataset_api.DatasetApi().read_content(manifest)
    except RestAPIError as exc:
        if teardown._missing(exc):
            return None
        raise
    return None if found is None else found.content.decode("utf-8")


def _peer_doc(
    other: dict,
    slug: str,
    other_directory: Path | None,
    removing: Path | None,
    checkout: _PeerCheckout | None,
    project: str | None,
) -> dict | None:
    """Another system's system.yaml, None when there is none to read.

    Refuses when the directory being removed holds that system, or when its system.yaml cannot be read.
    """
    import yaml

    if (
        other_directory is not None
        and removing is not None
        and other_directory.resolve().is_relative_to(removing)
    ):
        raise click.ClickException(
            f"{removing} also holds the registered system {other.get('name') or slug} "
            f"(id {other.get('id')}) at {other_directory}."
        )
    manifest = _manifest_of(other, other_directory, checkout, project)
    if manifest is None:
        return None
    try:
        if isinstance(manifest, _Committed):
            doc = manifest.document
        else:
            text = _read_manifest(manifest)
            if text is None:
                return None
            doc = yaml.safe_load(text)
    except (
        OSError,
        UnicodeError,
        yaml.YAMLError,
        RestAPIError,
        subprocess.CalledProcessError,
    ) as exc:
        raise click.ClickException(
            f"Cannot verify the assets of {slug} (id {other.get('id')}): "
            f"cannot read {manifest}: {exc}"
        ) from exc
    if not isinstance(doc, dict):
        raise click.ClickException(
            f"Cannot verify the assets of {slug} (id {other.get('id')}): "
            f"expected a mapping in {manifest}."
        )
    return doc


def _recorded_slug(doc: dict | None) -> str | None:
    block = (doc or {}).get("system") or (doc or {}).get("layer") or {}
    if not isinstance(block, dict):
        raise click.ClickException("Expected a system or layer mapping in system.yaml.")
    if "slug" not in block:
        return None
    slug = block["slug"]
    if not isinstance(slug, str) or not _ASSET_SLUG.fullmatch(slug):
        raise click.ClickException(f"Invalid slug in system.yaml: {slug!r}")
    return slug


def _registered_slugs(entry: dict, project: str | None) -> tuple[str, ...]:
    """A registered directory identifies one slug. A Factory repository can include a project suffix."""
    location = str(entry.get("pathToCode") or "")
    name = _entry_slug(entry)
    if location.startswith("/Projects/") or _GIT_DIRECTORY in location:
        return (name,)
    name = name.removesuffix(".git").removeprefix("hops-")
    if project:
        plain = re.sub(rf"-{re.escape(project)}(-\d+)?$", "", name, flags=re.IGNORECASE)
        if plain and plain != name:
            return (name, plain)
    return (name,)


def _cleanup_slug(entry: dict, doc: dict, project: str | None) -> str:
    recorded = _recorded_slug(doc)
    if recorded:
        return recorded
    candidates = _registered_slugs(entry, project)
    if len(candidates) == 1 and _ASSET_SLUG.fullmatch(candidates[0]):
        return candidates[0]
    raise click.ClickException(
        f"Cannot determine the asset slug of {entry.get('name')}. Record it in system.yaml before cleanup."
    )


def _other_systems(
    entry: dict,
    directory: Path | None = None,
    *,
    removing_code: bool = False,
    project: str | None = None,
) -> dict[str, tuple[str, dict | None]]:
    """The registered origin of each other system, and its system.yaml as built in `project`, None where it cannot be found."""
    from hopsworks_common.core import ml_system_api

    origin, root, repository = _checkout_root(entry, directory)
    checkout = _PeerCheckout(root) if root is not None else None
    removing = directory.resolve() if directory and removing_code else None
    peers: dict[str, tuple[str, dict | None]] = {}
    for other in ml_system_api._list():
        if other.get("id") == entry.get("id"):
            continue
        other_origin = str(other.get("pathToCode") or "").partition(_GIT_DIRECTORY)[0]
        other_directory = _peer_directory(other, root, origin, repository)
        doc = _peer_doc(
            other, _entry_slug(other), other_directory, removing, checkout, project
        )
        try:
            recorded = _recorded_slug(doc)
        except click.ClickException as exc:
            location = (
                other_directory / "system.yaml"
                if other_directory
                else other.get("pathToCode")
            )
            raise click.ClickException(
                f"Invalid manifest for {other.get('name')} (id {other.get('id')}) at {location}: {exc.message}"
            ) from exc
        slugs = (recorded,) if recorded else _registered_slugs(other, project)
        for slug in slugs:
            key = slug if slug not in peers else f"{slug} (id {other.get('id')})"
            peers[key] = other_origin, doc
    return peers


def _docs_of(
    peers: dict[str, tuple[str, dict | None]], *, deleting_slug: str | None = None
) -> dict[str, dict | None]:
    if deleting_slug is not None and deleting_slug in peers:
        origin, _ = peers[deleting_slug]
        raise click.ClickException(
            f"The registration at {origin} can also own jobs named {deleting_slug}-*. "
            "Check out its current system.yaml to verify the slug, or remove an obsolete registration "
            "with hops factory system remove <peer-id>. Nothing was deleted."
        )
    return {slug: doc for slug, (_, doc) in peers.items()}


def _other_docs(
    entry: dict,
    directory: Path | None = None,
    *,
    removing_code: bool = False,
    project: str | None = None,
    deleting_slug: str | None = None,
) -> dict[str, dict | None]:
    return _docs_of(
        _other_systems(entry, directory, removing_code=removing_code, project=project),
        deleting_slug=deleting_slug,
    )


@system_group.command("remove")
@click.argument("system")
@click.pass_context
def system_remove(ctx: click.Context, system: str) -> None:
    """Remove SYSTEM (an id, name or slug) from the registry; its code is left in place.

    Args:
        ctx: Click context.
        system: The id, name or slug of the system.
    """
    from hopsworks_common.core import ml_system_api

    session.get_project(ctx)
    entry = _find(system)
    ml_system_api._remove(entry["id"])
    output.success(f"Removed {entry.get('name')} from the registry")


def _matched(deleter: Any, asset: Any) -> tuple[list[str], list[str]]:
    """The names a `*` job or environment asset matches now, for the plan, and a line for each match that is kept.

    The plan names what a pattern deletes, so a project whose jobs or environments cannot be listed stops the delete before it starts.
    """
    try:
        return deleter.matched(asset)
    except Exception as exc:
        raise click.ClickException(
            f"Could not list what {asset} matches: {exc}. Nothing was deleted."
        ) from exc


def _authored(project: Any, planned: list, slug: str) -> list[str]:
    """A line for each semantic project of the plan whose root holds definitions members wrote, which the delete takes with it."""
    from hopsworks.cli import teardown

    lines = []
    for asset in planned:
        try:
            files = teardown.authored_definitions(project, asset, slug)
        except Exception as exc:  # noqa: BLE001 - the listing informs, the delete goes on
            lines.append(
                f"could not list the definitions members wrote under the root of {asset}: {exc}"
            )
            continue
        if files:
            lines.append(
                f"{asset} also holds definitions members wrote, deleted with its root: "
                + ", ".join(files)
            )
    return lines


@system_group.command("delete")
@click.argument("system")
@click.option(
    "--assets",
    is_flag=True,
    help="Also delete what the system created: its app, deployments, jobs, models, "
    "feature view, the feature groups it writes, cloned environments, Resources/<slug> "
    "and its code directory. For a semantic layer, first remove any app the layer created.",
)
@click.option(
    "--repo",
    is_flag=True,
    help="Also delete its GitHub repository (implies --assets), or only its branch when "
    "the repository holds other builds.",
)
@click.option(
    "--path",
    type=click.Path(exists=True, file_okay=False, resolve_path=True, path_type=Path),
    help="The system's directory, when its code is not in this project's HopsFS.",
)
@click.option("--yes", is_flag=True, help="Skip the confirmation prompt.")
@click.pass_context
def system_delete(
    ctx: click.Context,
    system: str,
    assets: bool,
    repo: bool,
    path: Path | None,
    yes: bool,
) -> None:
    """Delete SYSTEM (an id, name or slug): its registry entry, and with --assets what it created.

    An analytics layer's assets are the jobs and tables it created, its deployed semantic project and app, and its directory.
    Any other system's assets are read from its system.yaml and deleted downstream first, skipping any already gone; the run stops at the first failure.
    Then the repository (with --repo; only the system's branch when the repository holds other builds), the code directory and the registry entry are deleted, so after a failure the system is still listed and the same command can be run again.
    A code directory that keeps a semantic project's root keeps its system.yaml until the entry is gone.
    While the system.yaml of another registered system cannot be read, its feature groups, feature views and data sources are kept, and so are the repository, the code and the registry entry that record them.
    Without --assets only the registry entry goes and the code is kept.

    Args:
        ctx: Click context.
        system: The id, name or slug of the system.
        assets: Delete the assets the system created.
        repo: Delete the system's GitHub repository too.
        path: The system's directory.
        yes: Skip confirmation when True.
    """
    import yaml
    from hopsworks.cli import system_doc, teardown
    from hopsworks.cli.commands import analytics
    from hopsworks_common.core import ml_system_api

    project = session.get_project(ctx)
    entry = _find(system)
    if path is not None:
        _check_path(path, entry, project)
    assets = assets or repo
    if assets:
        teardown.require_data_owner(project)
    steps: list = []
    # Steps after the registry entry, deleting what a retry reads.
    after: list = []
    kept: list[str] = []
    notes: list[str] = []
    doc: dict = {}
    peers: dict[str, tuple[str, dict | None]] | None = None
    # The systems whose system.yaml must be read before the record of what is kept can go.
    waiting_on: list[str] = []
    directory = path or _local_dir(entry)
    under_lease = assets and directory is not None and directory.exists()
    if assets:
        if directory is None:
            raise click.ClickException(
                f"cannot read the system.yaml of {entry.get('name')}; pass its directory with --path"
            )
        system_doc.check(directory)
        if not directory.exists():
            # A previous cleanup removed the code and only the registry entry remains.
            output.info(f"{directory} is gone, so its assets were deleted before it")
    if under_lease:
        spec = directory / "system.yaml"
        if not spec.is_file():
            raise click.ClickException(
                f"cannot read the system.yaml of {entry.get('name')}; pass its directory with --path"
            )
        doc = yaml.safe_load(spec.read_text(encoding="utf-8")) or {}
        slug = _cleanup_slug(entry, doc, getattr(project, "name", None))
        peers = _other_systems(
            entry, directory, removing_code=True, project=getattr(project, "name", None)
        )
        others = _docs_of(peers, deleting_slug=slug)
        _check_code_directory(entry, doc, others)
        if "layer" in doc:
            if repo:
                raise click.ClickException(
                    "an analytics layer shares its repository with the other layers; delete it without --repo"
                )
            steps = [
                (
                    f"recorded outputs and directory of the layer {directory}",
                    lambda: analytics.delete_layer(
                        ctx,
                        directory,
                        doc,
                        _owned_check(doc, slug, others),
                    ),
                )
            ]
        else:
            deleter = teardown.Deleter(project, others)
            planned, kept = teardown.plan(doc, slug, others)
            notes = _authored(project, planned, slug)
            if any(a.kind == "data source" and not a.owned_by for a in planned):
                notes.append("a data source is kept if other feature groups use it")
            if teardown.held_back(doc, slug, others):
                waiting_on = teardown.unread(others)
            code_path = (entry.get("pathToCode") or "").rstrip("/")
            for asset in planned:
                location = f"/Projects/{project.name}/{asset.name}"
                holder = _holder(peers, location) if asset.kind == "directory" else None
                # The final code-directory step removes the manifest and lease together.
                if asset.kind == "directory" and code_path == location:
                    continue
                if asset.kind == "directory" and code_path.startswith(location + "/"):
                    kept.append(
                        f"kept {asset}: it contains the system's code directory"
                    )
                    continue
                if holder:
                    kept.append(
                        f"kept {asset}: it holds the registered system {holder}"
                    )
                    continue
                label = str(asset)
                if asset.kind in ("job", "environment") and "*" in asset.name:
                    names, unproven = _matched(deleter, asset)
                    label += ": " + (", ".join(names) or "none found")
                    kept += unproven
                steps.append((label, lambda a=asset: deleter.delete(a)))
            if waiting_on:
                kept.append(
                    "kept the repository, code directory and registry entry: "
                    "they record what is kept"
                )
            elif repo:
                found = teardown.repo_of(doc)
                label = f"repository {found[1]}/{found[2]}" if found else "repository"
                steps.append(
                    (
                        label,
                        lambda: teardown.delete_repo(
                            doc,
                            slug,
                            getattr(project, "name", ""),
                            directory,
                            peers=peers.values(),
                        ),
                    )
                )

            def roots() -> dict[str, str] | None:
                return deleter.semantic_roots() if teardown.keeps_roots(doc) else None

            if not waiting_on:
                steps.append(
                    (
                        f"code directory {directory}",
                        lambda: teardown.delete_code(
                            directory, entry.get("pathToCode"), roots()
                        ),
                    )
                )
                if teardown.keeps_roots(doc):
                    after.append(
                        (
                            f"system.yaml of {directory}",
                            lambda: teardown.delete_spec(
                                directory, entry.get("pathToCode"), roots()
                            ),
                        )
                    )
    if not waiting_on:
        steps.append(
            (
                f"registry entry {entry.get('name')}",
                lambda: ml_system_api._remove(entry["id"]) or "deleted",
            )
        )
    steps += after

    if not output.JSON_MODE:
        click.echo(f"Deleting {entry.get('name')} ({entry.get('pathToCode')}):")
        for label, _ in steps:
            click.echo(f"  {label}")
        for line in kept:
            click.echo(f"  {line}")
        for line in notes:
            click.echo(f"  {line}")
    if not yes and not output.JSON_MODE:
        click.confirm("Delete all of these?", abort=True)
    outcomes: list[dict] = []

    def report(label: str, outcome: str) -> None:
        outcomes.append({"step": label, "outcome": outcome})
        if not output.JSON_MODE:
            click.echo(
                f"{outcome:>10}  {label}"
                if len(outcome) <= 10
                else f"  {label}: {outcome}"
            )

    if under_lease:
        failed = _run_as_planned(
            entry, directory, doc, peers, steps, report, getattr(project, "name", None)
        )
    else:
        failed = teardown.run(steps, report)
    if output.JSON_MODE:
        output.print_json(
            {
                "system": entry.get("id"),
                "steps": outcomes,
                "kept": kept,
                "notes": notes,
                "failed": failed,
            }
        )
    if failed in {label for label, _ in after}:
        raise click.ClickException(
            f"stopped at {failed}; {entry.get('name')} is no longer registered, so delete it by hand"
        )
    if failed:
        if assets and path is not None and not path.exists():
            raise click.ClickException(
                f"stopped at {failed} after deleting the assets and code. "
                f"Retry the registry removal with `hops factory system remove {entry['id']}`."
            )
        if _retry_refuses(path, entry, project):
            raise click.ClickException(
                f"stopped at {failed} with its git repository deleted, so a retry cannot tell {path} is {entry.get('name')}. "
                f"Delete what is left in {directory} yourself, then run `hops factory system remove {entry['id']}`."
            )
        raise click.ClickException(
            f"stopped at {failed}; {entry.get('name')} is still registered, so run the same delete again once that is fixed"
        )
    if waiting_on:
        raise click.ClickException(
            f"kept what the system.yaml of {', '.join(waiting_on)} may use, as listed above, and "
            f"{entry.get('name')} stays registered with its system.yaml, which records it. "
            "Run the same delete again once that system.yaml can be read here, or delete "
            f"what is kept yourself and then run `hops factory system remove {entry['id']}`."
        )
    kept = (
        ""
        if assets
        else f"; its code in {directory or entry.get('pathToCode')} is kept"
    )
    output.success(f"Deleted {entry.get('name')}{kept}")


def _check_code_directory(
    entry: dict, doc: dict, others: dict[str, dict | None]
) -> None:
    """Refuse recursive deletion of mounted code overlapping a protected data path."""
    from hopsworks.cli import teardown

    location = str(entry.get("pathToCode") or "")
    if not location.startswith("/Projects/"):
        return
    path = location.removeprefix("/Projects/").partition("/")[2].rstrip("/")
    if not path:
        raise click.ClickException(
            f"Cannot remove the project root as a code directory: {location}."
        )
    owner = teardown._claim_owner(teardown.claims(others), "directory", path)
    if owner:
        raise click.ClickException(
            f"Kept code directory {path}: it overlaps a directory used by {owner}."
        )
    if any(
        teardown._overlap(path, source)
        for source in teardown._pipeline_paths(doc, "reads")
    ):
        raise click.ClickException(
            f"Kept code directory {path}: it overlaps a pipeline input."
        )


def _holder(peers: dict[str, tuple[str, dict | None]], location: str) -> str | None:
    """A registered system whose HopsFS code overlaps the directory being removed."""
    from hopsworks.cli import teardown

    for slug, (origin, _) in peers.items():
        if origin.startswith("/Projects/") and teardown._overlap(
            origin.rstrip("/"), location
        ):
            return slug
    return None


def _plan_inputs(peers: dict[str, tuple[str, dict | None]]) -> tuple:
    """What the delete's plan takes from the other systems: their origins and repositories, what they claim, and which cannot be read.

    The rest of a peer's system.yaml, such as the phases a running build rewrites, does not change the plan.
    """
    from hopsworks.cli import teardown

    docs = _docs_of(peers)
    repositories = {
        slug: ((doc or {}).get("system") or (doc or {}).get("layer") or {}).get("repo")
        for slug, doc in docs.items()
    }
    origins = {slug: origin for slug, (origin, _) in peers.items()}
    return origins, repositories, teardown.claims(docs), teardown.unread(docs)


def _run_as_planned(
    entry: dict,
    directory: Path,
    doc: dict,
    peers: dict[str, tuple[str, dict | None]] | None,
    steps: list,
    report: Any,
    project: str | None = None,
) -> str | None:
    """Run the delete's steps under the system's lease, once what the plan was made from is unchanged.

    Returns:
        The label of the step that failed, or None.
    """
    from hopsworks.cli import system_doc, teardown

    if not directory.is_dir():
        raise click.ClickException(
            f"{directory} moved while the delete waited for confirmation; nothing was deleted"
        )
    with system_doc.holding(directory):
        if system_doc.read(directory)[0] != doc:
            raise click.ClickException(
                "The system definition changed while planning cleanup. Run the command again."
            )
        if peers is not None and _plan_inputs(
            _other_systems(entry, directory, removing_code=True, project=project)
        ) != _plan_inputs(peers):
            raise click.ClickException(
                "The registered systems changed while planning cleanup. Run the command again."
            )
        return teardown.run(steps, report)


@system_group.command("status")
@click.argument("system")
@click.option(
    "--hours",
    type=click.IntRange(min=1),
    default=24,
    show_default=True,
    help="How far back to read the job runs.",
)
@click.option(
    "--path",
    type=click.Path(exists=True, file_okay=False, resolve_path=True, path_type=Path),
    help="The system's directory, when its code is not in this project's HopsFS.",
)
@click.option(
    "--out",
    type=click.Path(dir_okay=False, path_type=Path),
    help="Where to write the HTML report; default: status/report.html in the system directory.",
)
@click.option(
    "--no-summary", is_flag=True, help="Skip the summary the system's agent writes."
)
@click.pass_context
def system_status(
    ctx: click.Context,
    system: str,
    hours: int,
    path: Path | None,
    out: Path | None,
    no_summary: bool,
) -> None:
    """Report the health of SYSTEM (an id, name or slug) as an HTML page.

    Reads the jobs, deployments and apps the system's system.yaml records: each
    job's runs in the last HOURS with the log tail of every failure, and each
    deployment and app with its state and its pods (readiness, restarts, the last
    termination reason, CPU and memory against the limits, from kubectl). Claude
    writes a short summary of what failed and why. An analytics layer's report
    reads its jobs and tables instead (freshness, rejected rows, file layout).
    The Factory Status button runs this and shows the page.

    Args:
        ctx: Click context.
        system: The id, name or slug of the system.
        hours: How far back to read job runs.
        path: The system's directory.
        out: Where to write the report.
        no_summary: Skip the agent's summary.
    """
    import yaml
    from hopsworks.cli import agents, health
    from hopsworks.cli.commands import analytics

    project = session.get_project(ctx)
    entry = _find(system)
    if path is not None and _GIT_DIRECTORY in str(entry.get("pathToCode") or ""):
        _check_path(path, entry, project)
    directory = path or _local_dir(entry)
    spec = directory / "system.yaml" if directory else None
    if spec is None or not spec.is_file():
        raise click.ClickException(
            f"cannot read the system.yaml of {entry.get('name')}; pass its directory with --path"
        )
    doc = yaml.safe_load(spec.read_text(encoding="utf-8")) or {}
    if "layer" in doc:
        analytics.layer_status(project, directory, doc, hours, no_summary, out)
        return
    facts = health.collect(project, doc, directory.name, hours)
    if output.JSON_MODE:
        output.print_json(facts)
        return
    summary = None if no_summary else health.summarize(facts, agents.of(directory))
    target = out or directory / "status" / "report.html"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(health.render(facts, summary), encoding="utf-8")
    c = facts["counts"]
    output.success(
        f"{facts['overall']}: {c['failed_runs']} of {c['runs']} job runs failed in {hours} h, "
        f"{c['broken_jobs']} jobs missing or unreadable, "
        f"{c['unhealthy_services']} of {c['services']} deployments, apps and dashboards unhealthy; report in {target}"
    )


def _system_path(slug_or_dir: str) -> Path | None:
    """The directory of a system: SLUG_OR_DIR itself, ./SLUG, the current directory when it is SLUG, or an analytics layer's in its analytics repository."""
    from hopsworks.cli.commands import analytics

    cwd = Path.cwd()
    here = [cwd] if cwd.name == slug_or_dir else []
    for candidate in (Path(slug_or_dir), cwd / slug_or_dir, *here):
        if (candidate / "system.yaml").is_file():
            return candidate
    return next((d for d in analytics._layer_dirs(cwd) if d.name == slug_or_dir), None)


def _require_path(slug_or_dir: str) -> Path:
    found = _system_path(slug_or_dir)
    if found is None:
        raise click.ClickException(f"no system {slug_or_dir!r} under {Path.cwd()}")
    return found


def _lease_path(slug_or_dir: str) -> Path:
    """The directory of a system for its build lease: SLUG_OR_DIR, ./SLUG or the current directory when it is SLUG, with or without a system.yaml yet, else an analytics layer's."""
    cwd = Path.cwd()
    here = [cwd] if cwd.name == slug_or_dir else []
    for candidate in (Path(slug_or_dir), cwd / slug_or_dir, *here):
        if candidate.is_dir():
            return candidate
    found = _system_path(slug_or_dir)
    if found is None:
        raise click.ClickException(f"no system {slug_or_dir!r} under {cwd}")
    return found


@system_group.command("dir")
@click.argument("slug")
def system_dir(slug: str) -> None:
    """Print the directory of the system SLUG under the current directory: ./SLUG, or an analytics layer's in its analytics repository.

    Args:
        slug: The system.
    """
    click.echo(_require_path(slug))


@system_group.command("write-doc")
@click.argument("slug_or_dir")
@click.option(
    "--expected-sha256",
    "expected",
    required=True,
    help="The sha256 of the system.yaml the edit started from.",
)
@click.option(
    "--from",
    "source",
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="The edited document; it is removed afterwards.",
)
def system_write_doc(slug_or_dir: str, expected: str, source: Path) -> None:
    """Replace the system.yaml of SLUG_OR_DIR with the edited document in --from.

    Exits 3 when system.yaml changed since the edit read it, and 2 when the edit is not a valid system.yaml.

    Args:
        slug_or_dir: The system's slug or directory.
        expected: The sha256 of the system.yaml the edit started from.
        source: The edited document.
    """
    from hopsworks.cli import system_doc

    try:
        target = _require_path(slug_or_dir)
        written = system_doc.replace(
            target, source.read_text(encoding="utf-8"), expected.lower()
        )
    finally:
        source.unlink(missing_ok=True)
    if output.JSON_MODE:
        output.print_json({"path": str(target / "system.yaml"), "sha256": written})
        return
    output.success(f"Wrote {target / 'system.yaml'} ({written})")


@system_group.group("lease")
def lease_group() -> None:
    """The build lease of a system: which invocation is building it, until when."""


@lease_group.command("show")
@click.argument("slug_or_dir")
def lease_show(slug_or_dir: str) -> None:
    """Print the build lease of SLUG_OR_DIR, if any; exits 1 when there is none.

    Args:
        slug_or_dir: The system's slug or directory.
    """
    from hopsworks.cli import system_doc

    held = system_doc.lease(_lease_path(slug_or_dir))
    if held is None:
        raise click.ClickException("no build lease")
    held = {**held, "expired": system_doc.expired(held)}
    if output.JSON_MODE:
        output.print_json(held)
        return
    for key, value in held.items():
        click.echo(f"{key}: {value}")


def _ttl(minutes: int):
    from datetime import timedelta

    return timedelta(minutes=minutes)


_TTL = click.option(
    "--ttl-minutes",
    type=click.IntRange(min=1),
    default=240,
    show_default=True,
    help="How long the lease lasts without a renewal.",
)
_TOKEN = click.option(
    "--token",
    envvar="HOPS_LEASE_TOKEN",
    help="The lease's token; default: $HOPS_LEASE_TOKEN.",
)


@lease_group.command("acquire")
@click.argument("slug_or_dir")
@_TOKEN
@_TTL
def lease_acquire(slug_or_dir: str, token: str | None, ttl_minutes: int) -> None:
    """Take the build lease of SLUG_OR_DIR and print its token; exits 4 while another invocation holds it.

    Args:
        slug_or_dir: The system's slug or directory.
        token: A token of a lease already held, to adopt.
        ttl_minutes: How long the lease lasts without a renewal.
    """
    from hopsworks.cli import system_doc

    held = system_doc.acquire(_lease_path(slug_or_dir), token, _ttl(ttl_minutes))
    if output.JSON_MODE:
        output.print_json(held)
        return
    click.echo(held["token"])


@lease_group.command("renew")
@click.argument("slug_or_dir")
@_TOKEN
@_TTL
def lease_renew(slug_or_dir: str, token: str | None, ttl_minutes: int) -> None:
    """Extend the build lease TOKEN holds; exits 4 when the lease is no longer TOKEN's.

    Args:
        slug_or_dir: The system's slug or directory.
        token: The lease's token.
        ttl_minutes: How long the lease lasts without a renewal.
    """
    from hopsworks.cli import system_doc

    if not token:
        raise click.UsageError("no --token and no HOPS_LEASE_TOKEN")
    held = system_doc.renew(_lease_path(slug_or_dir), token, _ttl(ttl_minutes))
    output.success(f"Lease renewed until {held['expires']}")


@lease_group.command("release")
@click.argument("slug_or_dir")
@_TOKEN
def lease_release(slug_or_dir: str, token: str | None) -> None:
    """Give up the build lease TOKEN holds; a lease held with another token is left alone.

    Args:
        slug_or_dir: The system's slug or directory.
        token: The lease's token.
    """
    from hopsworks.cli import system_doc

    if system_doc.release(_lease_path(slug_or_dir), token):
        output.success("Lease released")
    else:
        output.info("No lease held with that token")


def _table_ref(value: str) -> tuple[str, int | None]:
    """Parse a --table argument before looking up the system or its assets."""
    name, separator, version = value.partition(":")
    if not name:
        raise click.BadParameter("expected a feature group name")
    if separator:
        return name, click.IntRange(min=1).convert(version, param=None, ctx=None)
    return name, None


@system_group.command("delete-assets")
@click.argument("system")
@click.option("--job", "jobs", multiple=True, help="A job to delete; repeatable.")
@click.option(
    "--table",
    "tables",
    type=_table_ref,
    metavar="NAME[:VERSION]",
    multiple=True,
    help="A feature group to delete, as NAME or NAME:VERSION; repeatable.",
)
@click.option(
    "--path",
    type=click.Path(exists=True, file_okay=False, resolve_path=True, path_type=Path),
    help="The system's directory, when its code is not in this project's HopsFS.",
)
@click.pass_context
def system_delete_assets(
    ctx: click.Context,
    system: str,
    jobs: tuple[str, ...],
    tables: tuple[tuple[str, int | None], ...],
    path: Path | None,
) -> None:
    """Delete some of what SYSTEM (an id, name or slug) built: the jobs, then the feature groups.

    A build runs this when a change removes part of a system; the system and
    its registry entry stay. Every feature group is checked before anything
    is deleted: one the system reads, or one tagged as a lower analytics
    layer (any analytics table, for an ML system), stops the delete with
    nothing gone. What is already gone is skipped, so it can be run again.

    Args:
        ctx: Click context.
        system: The id, name or slug of the system.
        jobs: The jobs to delete.
        tables: The feature groups to delete, as NAME or NAME:VERSION.
        path: The system's directory.
    """
    from hopsworks.cli import system_doc, teardown
    from hopsworks.cli.commands import analytics

    project = session.get_project(ctx)
    entry = _find(system)
    if path is not None:
        _check_path(path, entry, project)
    teardown.require_data_owner(project)
    directory = path or _local_dir(entry)
    missing = click.ClickException(
        f"cannot read the system.yaml of {entry.get('name')}; pass its directory with --path"
    )
    if directory is None or not directory.is_dir():
        raise missing
    # A build holding the lease may be rewriting system.yaml; a build that runs this passes its token in HOPS_LEASE_TOKEN.
    with system_doc.holding(directory):
        doc, revision = system_doc.read(directory)
        if revision is None:
            raise missing
        project_name = getattr(project, "name", None)
        slug = _cleanup_slug(entry, doc, project_name)
        analytics.delete_assets(
            ctx,
            doc,
            list(jobs),
            list(tables),
            _owned_check(
                doc,
                slug,
                _other_docs(entry, directory, project=project_name, deleting_slug=slug),
            ),
        )


def _retry_refuses(path: Path | None, entry: dict, project: Any) -> bool:
    """Whether a retry with this --path would be refused, as when the delete removed the git remote that told it is the system's."""
    if path is None or not path.is_dir():
        return False
    try:
        _check_path(path, entry, project)
    except click.ClickException:
        return True
    return False


def _check_path(path: Path, entry: dict, project: Any) -> None:
    """Refuse a --path that is not the directory of the registry entry `entry`."""
    registered = str(entry.get("pathToCode") or "").rstrip("/")
    if registered.startswith("/Projects/"):
        location = code_location(path, getattr(project, "name", None))
    else:
        location = _git_location(path.resolve())
    origin, marker, relative = location.partition(_GIT_DIRECTORY)
    remote, stored_marker, stored_relative = registered.partition(_GIT_DIRECTORY)
    same = _same_origin(origin, remote)
    if same and marker and not stored_marker:
        name = shlex.quote(str(entry.get("name")))
        raise click.ClickException(
            f"Registry entry {entry.get('id')} identifies only the repository, as older "
            f"versions of the CLI registered it, so it cannot tell which directory is "
            f"{entry.get('name')}. If {path} is that system, remove the entry with "
            f"`hops factory system remove {entry.get('id')}`, register the directory "
            f"with `hops factory system register {shlex.quote(str(path))} --name {name}`, "
            "then retry."
        )
    if not same or (marker, relative) != (stored_marker, stored_relative):
        raise click.ClickException(
            f"{path} is not the directory of {entry.get('name')} (id {entry.get('id')})"
        )


def _owned_check(doc: dict, slug: str, others: dict[str, dict | None]):
    """A check refusing a job or feature group that is not this system's.

    Recorded versions take precedence over the slug naming convention.
    A claim by another system always prevents deletion, and so does another system whose system.yaml cannot be read, for what it could use.
    A feature group whose description names its maker (`teardown.made_by`) is that system's alone.
    """
    from hopsworks.cli import teardown

    assets = (
        teardown.layer_outputs(doc) if "layer" in doc else teardown.inventory(doc, slug)
    )
    owned_versions: dict[tuple[str, str], set[int | None]] = {}
    for asset in assets:
        # As in `teardown.claims`, an asset with `owned_by` records no version.
        if not asset.owned_by:
            owned_versions.setdefault((asset.kind, asset.name), set()).add(
                asset.version
            )
    written_groups, pipeline_groups = teardown._group_outputs(doc)
    claimed = teardown.claims(others)
    unknown = ", ".join(teardown.unread(others))

    def check(
        kind: str,
        name: str,
        *,
        version: int | None = None,
        description: str | None = None,
    ) -> None:
        other = (
            teardown.group_claimant(
                claimed, tuple(others), slug, name, description, version
            )
            if kind == "feature group"
            else teardown._claim_owner(claimed, kind, name, version)
        )
        if other:
            raise click.ClickException(
                f"{kind} {name} is named by the system {other}; nothing was deleted"
            )
        if unknown and kind in teardown.SHARED_KINDS:
            raise click.ClickException(
                f"cannot read the system.yaml of {unknown}, which may use {kind} {name}; nothing was deleted"
            )
        if (
            kind == "feature group"
            and name in pipeline_groups
            and version not in written_groups.get(name, set())
        ):
            raise click.ClickException(
                f"Feature group {name} v{version} is not recorded as an output of {slug}; nothing was deleted"
            )
        if kind == "feature group" and teardown.made_by(description) == slug:
            return
        versions = owned_versions.get((kind, name))
        if versions is not None:
            if None not in versions and version not in versions:
                raise click.ClickException(
                    f"{kind} {name} v{version} is not recorded in {slug}'s system.yaml; nothing was deleted"
                )
        elif not teardown.derives(name, slug):
            raise click.ClickException(
                f"{kind} {name} is not in {slug}'s system.yaml and does not carry its name; nothing was deleted"
            )
        else:
            # `sales-eu-train` carries `sales`, but it is the system sales-eu's.
            other = next(
                (
                    o
                    for o in others
                    if o != slug
                    and teardown.derives(o, slug)
                    and teardown.derives(name, o)
                ),
                None,
            )
            if other:
                raise click.ClickException(
                    f"{kind} {name} carries the name of the system {other}; nothing was deleted"
                )

    return check
