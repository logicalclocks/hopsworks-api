"""Deleting what an ML system created, for ``hops factory system delete``.

The assets come from the system's ``system.yaml``, conservatively: only what the
build writes or names as its own (feature groups it writes, its feature view,
its models, jobs, deployments and app, environments named after the system,
data sources it created, ``Resources/<slug>``), never a feature group it only
reads, a data source it reused or a base environment it runs on.

Every step treats an asset that is already gone as done, and the steps run
downstream first (an app before the model it serves, a feature view before the
feature groups it joins) and stop at the first failure, so a run that fails
part way can simply be run again.
The GitHub repository (or only the system's branch, when the repository holds
other builds), the code directory and the registry entry go last, in that
order, and only after every asset step succeeded: while the entry exists, the
system stays listed and the delete can be retried, and a retry that finds the
code already gone goes straight to the entry.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import subprocess
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit


if TYPE_CHECKING:
    from collections.abc import Callable, Iterable
    from pathlib import Path


# Parent keys under which a `feature_group` is one the system created.
_CREATED_FG = {"writes", "mounted_as", "ingested"}
_NAMED_VERSION = re.compile(r"^(\S+) v(\d+)\b")
_MENTION = re.compile(r"\b([A-Za-z_][\w]*) v(\d+)\b")
# `<feature view or group>_<version>_run_fm_<config>`, the job of a feature monitoring configuration.
_MONITORING_JOB = re.compile(r"^(\w+)_(\d+)_run_fm_(\w+)$")
# The backend's job that materializes a feature view's logging group.
_LOGGING_JOB = re.compile(r"^(\w+)_(\d+)_log_\d+_offline_fg_materialization$")


@dataclass(frozen=True)
class Asset:
    """One thing to delete.

    `version` None means every version; with `owned_by`, only what the
    description names that system in (for a feature group without a version,
    every version whose description does). A job named `<slug>-*` means every
    job with that prefix except the names in `excluded_jobs`.
    """

    kind: str
    name: str
    version: int | None = None
    owned_by: str | None = None
    excluded_jobs: frozenset[str] = frozenset()

    def __str__(self) -> str:
        if self.kind == "job" and self.name.endswith("-*"):
            return f"jobs {self.name} (any not named above)"
        if self.owned_by and self.kind == "feature group" and self.version is None:
            return f"{self.kind} {self.name} (every other version {self.owned_by} made)"
        shown = f"{self.kind} {self.name}" + (
            f" v{self.version}" if self.version is not None else ""
        )
        return shown + (f" (if {self.owned_by} made it)" if self.owned_by else "")


# Downstream first: nothing is deleted while something still in the list reads it.
ORDER = [
    "app",
    "deployment",
    "job",
    "model",
    "feature view",
    "feature group",
    "data source",
    "environment",
    "directory",
]

# What another system can use without carrying the owner's name.
SHARED_KINDS = frozenset({"feature group", "feature view", "data source"})


def _walk(node: Any, path: tuple = ()):
    if isinstance(node, dict):
        yield path, node
        for key, value in node.items():
            yield from _walk(value, (*path, key))
    elif isinstance(node, list):
        for value in node:
            yield from _walk(value, path)


def _strings(node: Any):
    if isinstance(node, dict):
        for value in node.values():
            yield from _strings(value)
    elif isinstance(node, list):
        for value in node:
            yield from _strings(value)
    elif isinstance(node, str):
        yield node


def _version(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def inventory(doc: dict, slug: str) -> list[Asset]:
    """The assets `doc` (a parsed system.yaml) says the system `slug` created, in deletion order.

    Args:
        doc: The parsed system.yaml.
        slug: The system.

    Returns:
        The assets.
    """
    found: list[Asset] = []

    def add(asset: Asset) -> None:
        if asset.name and asset not in found:
            found.append(asset)

    training = doc.get("training") or {}
    # One view, or a list of them for a system with several models (a recommender).
    views = [training.get("feature_view")] + list(training.get("feature_views") or [])
    for fv in views:
        if isinstance(fv, dict) and fv.get("name"):
            add(Asset("feature view", str(fv["name"])))
    app = doc.get("app") or {}
    if app.get("name") and app.get("wanted") is not False:
        add(Asset("app", str(app["name"])))

    written: list[str] = []
    groups: list[Asset] = []
    mentioned: set[tuple[str, int | None]] = set()
    for text in _strings(doc):
        mentioned.update((m.group(1), int(m.group(2))) for m in _MENTION.finditer(text))
    for path, node in _walk(doc):
        parent = path[-1] if path else None
        group = node.get("feature_group")
        if isinstance(group, str):
            version = _version(node.get("version"))
            # The data block lists only sources that were not already present.
            if (
                _CREATED_FG & set(path) or path[:1] == ("data",)
            ) and group not in written:
                written.append(group)
            mentioned.add((group, version))
        job = node.get("job")
        if isinstance(job, str):
            add(Asset("job", job))
        elif isinstance(job, dict) and isinstance(job.get("name"), str):
            add(Asset("job", job["name"]))
        model = node.get("model")
        if isinstance(model, dict) and isinstance(model.get("name"), str):
            add(Asset("model", model["name"]))
        if path == ("training", "models") and isinstance(node.get("name"), str):
            add(Asset("model", node["name"]))
        # A RAG system's embedding model, registered from Hugging Face.
        embedder = node.get("embedding_model")
        if isinstance(embedder, dict) and isinstance(embedder.get("name"), str):
            add(Asset("model", embedder["name"]))
        elif isinstance(model, str) and path[:1] == ("training",):
            named = _NAMED_VERSION.match(model)
            if named:
                add(Asset("model", named.group(1)))
        if path[:1] == ("inference",) and isinstance(node.get("deployment"), str):
            add(Asset("deployment", node["deployment"]))
        if parent == "connector" and node.get("created") and node.get("name"):
            add(Asset("data source", str(node["name"])))
        # An ingestion's data source is the system's only when the build created it.
        if (
            path == ("ingestion", "sources")
            and node.get("reused") is False
            and node.get("name")
        ):
            add(Asset("data source", str(node["name"])))
        # Only environments cloned for this system; a shared base keeps its own name.
        name = node.get("name")
        if (
            "environment" in path
            and isinstance(name, str)
            and name.startswith(f"{slug}-")
        ):
            add(Asset("environment", name))
    # Every version of a group the system writes that the file names, as a
    # {feature_group, version} or as "<name> v<N>" (earlier rounds, history);
    # all versions when it names none. In reverse order of discovery, so the
    # predictions and derived groups go before their sources, newest first.
    for group in reversed(written):
        versions = sorted(
            {v for g, v in mentioned if g == group and v is not None}, reverse=True
        )
        for version in versions or [None]:
            groups.append(Asset("feature group", group, version))
        # Earlier rounds' versions the file no longer names; a version counts
        # as this system's only when its description names the system.
        if versions:
            groups.append(Asset("feature group", group, owned_by=slug))
    # Jobs follow the <slug>-<purpose> naming; some are named only in prose.
    add(Asset("job", f"{slug}-*"))
    add(Asset("directory", f"Resources/{slug}"))

    rank = {kind: i for i, kind in enumerate(ORDER)}
    rest = sorted(found, key=lambda a: rank[a.kind])
    at = rank["feature group"]
    return (
        [a for a in rest if rank[a.kind] < at]
        + groups
        + [a for a in rest if rank[a.kind] > at]
    )


def layer_outputs(doc: dict) -> set[Asset]:
    """Collect the jobs, versioned tables and services recorded in an analytics layer.

    Args:
        doc: The layer's parsed system.yaml.

    Returns:
        The assets named by the layer.
    """
    from hopsworks.cli.commands import analytics

    assets = {Asset("job", job["name"]) for job in analytics.layer_jobs(doc)}
    assets.update(
        Asset("feature group", table["name"], analytics.table_version(table))
        for table in analytics.layer_tables(doc)
    )
    assets.update(Asset(kind, name) for kind, name in analytics.semantic_outputs(doc))
    return assets


def _references(doc: dict) -> set[Asset]:
    """The assets the system names, including feature groups and views it consumes."""
    found: set[Asset] = set()
    if doc.get("layer"):
        found.update(layer_outputs(doc))
        for source in doc.get("sources") or []:
            if isinstance(source, dict) and isinstance(source.get("name"), str):
                found.add(
                    Asset(
                        "feature group", source["name"], _version(source.get("version"))
                    )
                )

    def names(value: Any):
        if isinstance(value, str):
            yield value
        elif isinstance(value, list):
            yield from (v for v in value if isinstance(v, str))

    for path, node in _walk(doc):
        for name in names(node.get("feature_group")):
            found.add(Asset("feature group", name, _version(node.get("version"))))
        for key in ("reads", "parents"):
            for name in names(node.get(key)):
                found.add(Asset("feature group", name))
        if isinstance(node.get("feature_view"), str):
            found.add(Asset("feature view", node["feature_view"]))
        if node.get("kind") == "feature_group" and isinstance(node.get("name"), str):
            found.add(
                Asset("feature group", node["name"], _version(node.get("version")))
            )
        # A data source the system reads, whether it created it or reused it.
        named_source = path[-1:] == ("connector",) or path == ("ingestion", "sources")
        if named_source and isinstance(node.get("name"), str):
            found.add(Asset("data source", node["name"]))
        # An existing connector chosen as a data source is recorded by its name alone.
        if path == ("requirements", "data_sources") and isinstance(
            node.get("connector"), str
        ):
            found.add(Asset("data source", node["connector"]))
    return found


def derives(name: str, slug: str) -> bool:
    """Whether `name` carries the slug, as the build names what it creates (`<slug>-app`, `<slug_pkg>_predictions`, `<slug>model`).

    Dashes and underscores are ignored, and so is case.

    Args:
        name: The asset's name.
        slug: The system's slug.

    Returns:
        True when `name` contains `slug`.
    """
    plain = re.sub(r"[-_]", "", name.lower())
    return re.sub(r"[-_]", "", slug.lower()) in plain


def unread(others: dict[str, dict | None]) -> list[str]:
    """The other systems whose system.yaml cannot be read, so whatever they use is unknown.

    Args:
        others: Every other registered system's system.yaml, None where it cannot be read, by slug.

    Returns:
        Their slugs.
    """
    return [other for other, other_doc in others.items() if other_doc is None]


def held_back(doc: dict, slug: str, others: dict[str, dict | None]) -> list[Asset]:
    """The assets of the system `slug` that `plan` keeps only because another system's system.yaml cannot be read.

    Args:
        doc: The parsed system.yaml.
        slug: The system.
        others: Every other registered system's system.yaml, None where it cannot be read, by slug.

    Returns:
        The assets.
    """
    if not unread(others):
        return []
    claimed = claims(others)
    return [
        asset
        for asset in inventory(doc, slug)
        if asset.kind in SHARED_KINDS
        and not _claim_owner(claimed, asset.kind, asset.name, asset.version)
    ]


def plan(
    doc: dict, slug: str, others: dict[str, dict | None]
) -> tuple[list[Asset], list[str]]:
    """The assets to delete for the system `slug`, and why each one left out is kept.

    A system made from an example starts with the example's system.yaml, so its
    names alone do not prove it created an asset.
    `others` maps every other registered system's slug to its system.yaml: what
    any of them names is never deleted, and an asset whose name does not carry
    `slug` is deleted only where its description names `slug`.
    While the system.yaml of another system cannot be read, nothing it could use
    is deleted: no feature group, feature view or data source.

    Args:
        doc: The parsed system.yaml.
        slug: The system.
        others: Every other registered system's system.yaml, None where it cannot be read, by slug.

    Returns:
        The assets to delete, and a line for each asset kept.
    """
    claimed = claims(others)
    unknown = ", ".join(unread(others))
    assets: list[Asset] = []
    kept: list[str] = []
    for asset in inventory(doc, slug):
        owner = _claim_owner(claimed, asset.kind, asset.name, asset.version)
        if owner:
            kept.append(f"kept {asset}: {owner} names it too")
        elif unknown and asset.kind in SHARED_KINDS:
            kept.append(
                f"kept {asset}: cannot read the system.yaml of {unknown}, which may use it"
            )
        elif asset.kind == "job" and asset.name.endswith("-*"):
            prefix = asset.name[:-1]
            excluded = frozenset(
                name
                for kind, name in claimed
                if kind == "job" and name.startswith(prefix)
            )
            assets.append(replace(asset, excluded_jobs=excluded))
        elif asset.owned_by or derives(asset.name, slug):
            assets.append(asset)
        else:
            assets.append(replace(asset, owned_by=slug))
    return assets, kept


def require_data_owner(project: Any) -> None:
    """Refuse before anything is deleted when the caller is not a Data owner of `project`.

    Deleting apps, jobs and deployments is allowed to data owners only, so a delete by
    anyone else would stop at its first asset.

    Args:
        project: The project.

    Raises:
        click.ClickException: when the caller's role in the project is not Data owner.
    """
    import click
    from hopsworks_common.core import project_api

    teams = project_api.ProjectApi()._get_project_teams() or []
    role = next(
        (
            t.get("teamRole")
            for t in teams
            if (t.get("project") or {}).get("id") == getattr(project, "id", None)
        ),
        None,
    )
    if role != "Data owner":
        raise click.ClickException(
            f"only a Data owner of {getattr(project, 'name', 'the project')} can delete a "
            f"system's assets, and your role is {role or 'unknown'}; ask a data owner to delete it"
        )


def claims(
    others: dict[str, dict | None],
) -> dict[tuple[str, str], dict[int | None, str]]:
    """Index the versions each system creates or reads.

    Args:
        others: Every other registered system's system.yaml, None where it cannot be read, by slug.

    Returns:
        The claimed assets.
    """
    import click

    claimed: dict[tuple[str, str], dict[int | None, str]] = {}
    for other, other_doc in others.items():
        if other_doc is None:
            continue
        try:
            assets = [*inventory(other_doc, other), *_references(other_doc)]
        except click.ClickException as exc:
            raise click.ClickException(
                f"Cannot verify the assets of {other}: {exc.message}"
            ) from exc
        for asset in assets:
            # An asset with `owned_by` is found by its description, so it records no version to claim.
            if asset.kind == "feature group" and asset.owned_by:
                continue
            versions = claimed.setdefault((asset.kind, asset.name), {})
            versions.setdefault(asset.version, other)
    return claimed


def _claim_owner(
    claimed: dict[tuple[str, str], dict[int | None, str]],
    kind: str,
    name: str,
    version: int | None = None,
) -> str | None:
    """Find a registered owner whose claim overlaps the requested deletion."""
    versions = claimed.get((kind, name), {})
    if version is None:
        return next(iter(versions.values()), None)
    return versions.get(version) or versions.get(None)


def _names(slug: str):
    return re.compile(rf"(?<![\w-]){re.escape(slug)}(?![\w-])")


def _missing(exc: Exception) -> bool:
    status = getattr(getattr(exc, "response", None), "status_code", None)
    return status == 404 or "not found" in str(exc).lower()


class Deleter:
    """Deletes assets of one project; each call returns "deleted", "gone" or why it kept the asset, or raises."""

    def __init__(self, project: Any, other_slugs: tuple[str, ...] = ()) -> None:
        self.project = project
        # Other systems in the project, whose `<slug>-*` jobs are theirs.
        self.other_slugs = other_slugs
        self._fs = None

    @property
    def fs(self) -> Any:
        if self._fs is None:
            self._fs = self.project.get_feature_store()
        return self._fs

    def delete(self, asset: Asset) -> str:
        """Delete `asset`, stopping or unscheduling it first where that is needed.

        Args:
            asset: The asset.

        Returns:
            The outcome.
        """
        return getattr(self, "_" + asset.kind.replace(" ", "_"))(asset)

    def _each(self, asset: Asset, items: list) -> str:
        """Delete the items, only those whose description names `asset.owned_by` when it is set."""
        found = [i for i in items if i is not None]
        mine = found
        if asset.owned_by:
            owner = _names(asset.owned_by)
            mine = [
                i for i in found if owner.search(getattr(i, "description", None) or "")
            ]
        # The earlier versions of a group the system writes may all be another's.
        sweep = asset.kind == "feature group" and asset.version is None
        if found and not mine and not sweep:
            return f"kept {asset}: not created by {asset.owned_by}"
        stop = {"app": "stop", "job": "unschedule"}.get(asset.kind)
        for item in mine:
            # A job with no schedule, or an app that is not running, cannot be stopped.
            if stop:
                with contextlib.suppress(Exception):
                    getattr(item, stop)()
            if asset.kind == "deployment":
                item.delete(force=True)
            else:
                item.delete()
        return "deleted" if mine else "gone"

    def _app(self, asset: Asset) -> str:
        return self._each(asset, [self.project.get_app_api().get_app(asset.name)])

    def _deployment(self, asset: Asset) -> str:
        serving = self.project.get_model_serving()
        return self._each(asset, [serving.get_deployment(asset.name)])

    def _job(self, asset: Asset) -> str:
        if asset.name.endswith("-*"):
            return self._jobs_named(asset.name[:-1], asset.excluded_jobs)
        job = self._job_named(asset.name)
        if job is None:
            return "gone"
        monitoring = _MONITORING_JOB.match(asset.name)
        config = (
            self._monitoring_config(asset.name, *monitoring.groups())
            if monitoring
            else None
        )
        if config is not None:
            # The backend refuses to delete a feature monitoring job; deleting its
            # configuration deletes the job too.
            return self._each(asset, [config])
        logging = _LOGGING_JOB.match(asset.name)
        if logging and asset.owned_by:
            return self._logging_job(asset, job, *logging.groups())
        return self._each(asset, [job])

    def _job_named(self, name: str):
        try:
            return self.project.get_job_api().get_job(name)
        except Exception as exc:
            if _missing(exc):
                return None
            raise

    def _logging_job(self, asset: Asset, job, view: str, version: str) -> str:
        # A job has no description; its feature view's says whose it is, and a job
        # left behind by a deleted view is nobody's.
        try:
            owner = self.fs.get_feature_view(view, int(version))
        except Exception as exc:
            if not _missing(exc):
                raise
            owner = None
        mine = owner is None or _names(asset.owned_by).search(owner.description or "")
        if not mine:
            return f"kept {asset}: not created by {asset.owned_by}"
        return self._each(replace(asset, owned_by=None), [job])

    def _monitoring_config(self, job_name: str, entity: str, version: str, config: str):
        """The feature monitoring configuration whose job is `job_name`, or None when no feature view or group has one."""
        for getter in (self.fs.get_feature_view, self.fs.get_feature_group):
            try:
                owner = getter(entity, int(version))
            except Exception as exc:
                if _missing(exc):
                    continue
                raise
            # A feature view lookup of a feature group's name returns None.
            if owner is None:
                continue
            try:
                found = owner.get_feature_monitoring_configs(name=config)
            except Exception as exc:
                if _missing(exc):
                    continue
                raise
            if found is not None and getattr(found, "job_name", None) == job_name:
                return found
        return None

    def _jobs_named(self, prefix: str, excluded: frozenset[str]) -> str:
        jobs = [
            j
            for j in self.project.get_job_api().get_jobs() or []
            if j.name.startswith(prefix)
            and j.name not in excluded
            # `churn-example-v2-train` is churn-example-v2's, not churn-example's.
            and not any(
                j.name.startswith(f"{o}-")
                for o in self.other_slugs
                if o.startswith(prefix)
            )
        ]
        return self._each(Asset("job", prefix + "*"), jobs)

    def _model(self, asset: Asset) -> str:
        return self._each(
            asset, self.project.get_model_registry().get_models(asset.name) or []
        )

    def _feature_view(self, asset: Asset) -> str:
        try:
            views = self.fs.get_feature_views(asset.name) or []
        except Exception as exc:
            if _missing(exc):
                return "gone"
            raise
        # A feature view's training datasets are deleted with it.
        return self._each(asset, views)

    def _feature_group(self, asset: Asset) -> str:
        try:
            if asset.version is None:
                groups = self.fs.get_feature_groups(asset.name) or []
            else:
                groups = [self.fs.get_feature_group(asset.name, asset.version)]
        except Exception as exc:
            if _missing(exc):
                return "gone"
            raise
        return self._each(asset, groups)

    def _data_source(self, asset: Asset) -> str:
        from hopsworks_common.core import rest

        # A data source has no description to prove whose it is.
        if asset.owned_by:
            return f"kept {asset}: not created by {asset.owned_by}"
        try:
            rest._send_request(
                "DELETE",
                rest._project_path(
                    "featurestores", self.fs.id, "storageconnectors", asset.name
                ),
            )
        except Exception as exc:
            if _missing(exc):
                return "gone"
            raise
        return "deleted"

    def _environment(self, asset: Asset) -> str:
        env = self.project.get_environment_api().get_environment(asset.name)
        if env is None:
            return "gone"
        env.delete()
        return "deleted"

    def _directory(self, asset: Asset) -> str:
        datasets = self.project.get_dataset_api()
        if not datasets.exists(asset.name):
            return "gone"
        datasets.remove(asset.name)
        return "deleted"


# region GitHub repository


def repo_of(doc: dict) -> tuple[str, str, str] | None:
    """`(host, owner, name)` of the system's recorded GitHub repository, or None.

    Args:
        doc: The parsed system.yaml.

    Returns:
        The repository.
    """
    repo = (doc.get("system") or {}).get("repo") or {}
    return git_repository(str(repo.get("url") or ""))


def _ssh_authority(host: str, port: int | None, user: str | None) -> str:
    """Resolve the checkout's SSH alias without connecting to the remote."""
    import click

    if shutil.which("ssh"):
        destination = f"{user}@{host}" if user else host
        args = ["ssh", "-G"]
        if port is not None:
            args.extend(["-p", str(port)])
        try:
            config = subprocess.run(
                [*args, "--", destination],
                capture_output=True,
                encoding="utf-8",
                errors="replace",
                check=True,
                timeout=10,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise click.ClickException(
                f"Cannot resolve the SSH configuration for {host}."
            ) from exc
        options = {}
        for line in config.stdout.splitlines():
            key, separator, value = line.partition(" ")
            if separator:
                options[key] = value
        host = options.get("hostname", host).lower()
        if port is None and options.get("port", "").isdecimal():
            port = int(options["port"])
    if host == "ssh.github.com":
        # GitHub's SSH service for networks that block port 22, on port 443.
        return "github.com"
    # An SSH service on a custom port does not determine an HTTPS API endpoint.
    return host if port in (None, 22) else f"ssh://{host}:{port}"


def _is_plain_segment(part: str) -> bool:
    """Whether `part` can be an owner or repository name: no empty, `.` or `..` path segment."""
    return bool(re.fullmatch(r"[\w.-]+", part)) and part not in {".", ".."}


def git_repository(url: str) -> tuple[str, str, str] | None:
    """Parse the repository identity from an HTTPS or SSH Git remote.

    Args:
        url: The Git remote URL.

    Returns:
        The host, owner and repository name, or None for an unsupported URL.
    """
    scp = re.fullmatch(r"git@([\w.-]+):(.+)", url)
    if scp:
        url = f"ssh://git@{scp[1]}/{scp[2]}"
    try:
        parsed = urlsplit(url)
        host, port = parsed.hostname, parsed.port
    except ValueError:
        return None
    if parsed.scheme not in {"https", "ssh"} or not host:
        return None
    if parsed.query or parsed.fragment:
        return None
    parts = parsed.path.strip("/").removesuffix(".git").split("/")
    if len(parts) != 2 or not all(_is_plain_segment(part) for part in parts):
        return None
    owner, name = parts
    if parsed.scheme == "ssh":
        if not re.fullmatch(r"[\w][\w.-]*", host):
            return None
        if parsed.username and not re.fullmatch(r"[\w.-]+", parsed.username):
            return None
        host = _ssh_authority(host, port, parsed.username)
    elif port not in (None, 443):
        host = f"{host}:{port}"
    # GitHub, Enterprise Server too, ignores the case of owner and repository names.
    return host, owner.lower(), name.lower()


def _github(host: str, method: str, route: str) -> tuple[int, Any]:
    """Call the GitHub API through `gh` when it is logged in, else with a stored token."""
    if shutil.which("gh"):
        done = subprocess.run(
            ["gh", "api", "--hostname", host, "-X", method, "-i", route],
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
        head, _, body = done.stdout.partition("\r\n\r\n")
        status = re.match(r"HTTP/\S+ (\d+)", head)
        if status:
            code = int(status.group(1))
            return code, json.loads(body) if body.strip() else None
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    if not token:
        filled = subprocess.run(
            ["git", "credential", "fill"],
            input=f"protocol=https\nhost={host}\n\n",
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        ).stdout
        token = dict(
            line.split("=", 1) for line in filled.splitlines() if "=" in line
        ).get("password")
    if not token:
        raise RuntimeError(
            "no GitHub access: log in with `gh auth login`, or add a GitHub token in Account Settings"
        )
    import requests

    base = (
        "https://api.github.com" if host == "github.com" else f"https://{host}/api/v3"
    )
    response = requests.request(
        method,
        f"{base}/{route}",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
        },
        timeout=30,
    )
    return response.status_code, response.json() if response.content else None


def _git(
    directory: Path | None, *args: str, host: str | None = None
) -> subprocess.CompletedProcess:
    """Run git; with `host`, a remote operation that may sign in to it through `gh`.

    A terminal keeps `gh`'s login in the HopsFS home, but git's link to it
    (`gh auth setup-git`) lives in ~/.gitconfig, which a terminal restart
    resets; reading a private repository then fails for want of a username.
    `gh auth git-credential` is added after any helper already configured, so
    a stored token or the gh login answers, whichever is there.
    """
    helper = (
        ["-c", f"credential.https://{host}.helper=!gh auth git-credential"]
        if host and shutil.which("gh")
        else []
    )
    return subprocess.run(
        ["git", *helper, *args],
        cwd=directory if directory and directory.is_dir() else None,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=120,
        check=False,
        env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
    )


def _peer_branches(
    found: tuple[str, str, str], peers: Iterable[tuple[str, dict]]
) -> set[str | None]:
    """The branches other systems in the repository `found` record, with None for one that records no branch."""
    branches: set[str | None] = set()
    for origin, peer in peers:
        # A peer whose system.yaml cannot be read counts by its registered origin.
        known = peer or {}
        record = (known.get("system") or known.get("layer") or {}).get("repo") or {}
        if git_repository(str(record.get("url") or "")) == found:
            branches.add(record.get("branch") or None)
        elif git_repository(origin) == found:
            branches.add(None)
    return branches


def _remote_for(doc: dict, found: tuple[str, str, str], directory: Path | None) -> str:
    """The remote of the repository `found`: the directory's origin, unless it names another repository, such as a fork."""
    remote = ""
    if directory is not None:
        remote = _git(directory, "remote", "get-url", "origin").stdout.strip()
    # Git resolves an origin this parser does not understand, so it is used as is.
    if remote and git_repository(remote) in (None, found):
        return remote
    return _recorded_remote(doc, found)


def _recorded_remote(doc: dict, found: tuple[str, str, str]) -> str:
    """The remote of the repository `found`, as system.yaml records it."""
    host, owner, name = found
    if host.startswith("ssh://"):
        return doc["system"]["repo"]["url"]
    return f"https://{host}/{owner}/{name}.git"


def _branches(
    directory: Path | None, remote: str, found: tuple[str, str, str]
) -> list[str] | None:
    """The branches of `remote`, None when the repository is gone."""
    host, owner, name = found
    listed = _git(directory, "ls-remote", "--heads", remote, host=host)
    if listed.returncode != 0:
        if re.search(r"not found|does not exist", listed.stderr, re.IGNORECASE):
            return None
        raise RuntimeError(f"could not read {owner}/{name}: {listed.stderr.strip()}")
    return [
        line.split("refs/heads/", 1)[1]
        for line in listed.stdout.splitlines()
        if "refs/heads/" in line
    ]


def _is_within(branch: str, parent: str) -> bool:
    return branch == parent or branch.startswith(f"{parent}/")


def _own_branches(branches: list[str], own: str, peer_branches: set) -> list[str]:
    """The `hops/` branches the build cut: `own` and those under it, but none under another system's branch."""
    if not own:
        return []
    mine = []
    for branch in branches:
        if not branch.startswith("hops/") or not _is_within(branch, own):
            continue
        if any(_is_within(branch, parent) for parent in peer_branches):
            continue
        mine.append(branch)
    return mine


def delete_repo(
    doc: dict,
    slug: str,
    project: str,
    directory: Path | None = None,
    *,
    peers: Iterable[tuple[str, dict]] = (),
) -> str:
    """Delete the system's GitHub repository, or only its branch when the repository holds more.

    The build names a repository it creates `hops-<slug>` or `hops-<slug>-<project>[-N]`,
    and each build works on its own `hops/...` branch. Only a repository named so,
    with no other build's branch, is deleted: one with another name (including a
    `<slug>` repository from before the prefix), or with another build's branch,
    holds more than this system, so its branches (`hops/<branch>` and
    `hops/<branch>/...`) are deleted and the repository is kept; GitHub closes a
    pull request whose branch is deleted.
    Branches are read and deleted with git, which any of the gh login, a token
    or an SSH key allows; deleting a whole repository needs the GitHub API.

    Args:
        doc: The parsed system.yaml.
        slug: The system.
        project: The project's name.
        directory: The system's directory, for its git remote.
        peers: The registered origins and system.yaml files of other systems in the project.

    Returns:
        The outcome.

    Raises:
        RuntimeError: git or GitHub refused.
    """
    found = repo_of(doc)
    if found is None:
        return "gone"
    host, owner, name = found
    peer_branches = _peer_branches(found, peers)
    own = str(((doc.get("system") or {}).get("repo") or {}).get("branch") or "")
    if None in peer_branches or own in peer_branches:
        return f"kept {owner}/{name}; another registered system shares the repository and may use its branches"
    # GitHub repository names are case-insensitive, and a project name may have capitals.
    alone = re.fullmatch(
        rf"hops-{re.escape(slug)}(-{re.escape(project)}(-\d+)?)?",
        name,
        re.IGNORECASE,
    )
    remote = _remote_for(doc, found, directory)
    branches = _branches(directory, remote, found)
    if branches is None:
        return "gone"
    # Only branches the build cut are ever deleted: an example that works on
    # the default branch deletes its repository or nothing.
    mine = _own_branches(branches, own, peer_branches)
    others = [b for b in branches if b.startswith("hops/") and b not in mine]
    if alone and not peer_branches and not others and git_repository(remote) is None:
        # An origin this parser cannot read, such as a local mirror, may lack
        # branches the recorded repository holds, so that repository decides.
        remote = _recorded_remote(doc, found)
        branches = _branches(directory, remote, found)
        if branches is None:
            return "gone"
        mine = _own_branches(branches, own, peer_branches)
        others = [b for b in branches if b.startswith("hops/") and b not in mine]
    if peer_branches or others or not alone:
        if not mine:
            if own in branches:
                return (
                    f"kept {owner}/{name}; its {own} branch is not one the build made"
                )
            return "gone"
        pushed = _git(directory, "push", remote, "--delete", *mine, host=host)
        if pushed.returncode != 0:
            raise RuntimeError(
                f"could not delete {', '.join(mine)}: {pushed.stderr.strip()}"
            )
        why = (
            "holds other builds"
            if others or peer_branches
            else f"is not named hops-{slug}"
        )
        return f"deleted {', '.join(mine)}; kept {owner}/{name}, which {why}"
    if host.startswith("ssh://"):
        raise RuntimeError(
            "Cannot determine the GitHub API host from a nonstandard SSH port."
        )
    status, _ = _github(host, "DELETE", f"repos/{owner}/{name}")
    if status == 404:
        return "gone"
    if status == 403:
        raise RuntimeError(
            f"GitHub refused to delete {owner}/{name}; the token needs the delete_repo scope "
            f"(`gh auth refresh -h {host} -s delete_repo`)"
        )
    if status != 204:
        raise RuntimeError(f"GitHub answered HTTP {status} deleting {owner}/{name}")
    return "deleted"


def delete_code(directory: Path | None) -> str:
    """Delete the system's code directory, its git work tree included.

    Args:
        directory: The system's directory.

    Returns:
        The outcome.
    """
    if directory is None or not directory.exists():
        return "gone"
    # A removal that fails part way must leave the ownership record and, in a
    # checkout, the git remote that identifies the system, so it can be repeated:
    # those go last, and system.yaml is written back if the last step fails.
    spec = directory / "system.yaml"
    recorded = spec.read_bytes()
    mode = spec.stat().st_mode & 0o777
    try:
        for child in directory.iterdir():
            if child.name in {".git", "system.yaml"}:
                continue
            if child.is_dir() and not child.is_symlink():
                shutil.rmtree(child)
            else:
                child.unlink()
        shutil.rmtree(directory)
    except OSError:
        if directory.is_dir() and not spec.exists():
            fd = os.open(spec, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode)
            with os.fdopen(fd, "wb") as document:
                document.write(recorded)
        raise
    return "deleted"


# endregion


def run(
    steps: list[tuple[str, Callable[[], str]]], report: Callable[[str, str], None]
) -> str | None:
    """Run the steps in order, reporting each outcome, up to the first that fails.

    Args:
        steps: Each step's label and what runs it.
        report: Called with each step's label and outcome.

    Returns:
        The label of the step that failed, or None when every step succeeded.
        The later steps are not run: they are upstream of it, and deleting one
        of them first could leave the failed one broken.
    """
    for label, step in steps:
        try:
            report(label, step())
        except Exception as exc:  # noqa: BLE001 - reported, and the run stops here
            report(label, f"failed: {exc}")
            return label
    return None
