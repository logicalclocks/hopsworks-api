"""Deleting what an ML system created, for ``hops factory system delete``.

The assets come from the system's ``system.yaml``, conservatively: only what the
build writes or names as its own (feature groups it writes, its feature view,
its models, jobs, deployments and app, environments named after the system,
data sources it created, ``Resources/<slug>``, and an ontology system's
``Resources/ontology/<slug>``), never a feature group it only reads, a data
source it reused or a base environment it runs on.
``Resources/ontology`` holds every ontology system's copy of its graph, so a
system named ``ontology`` deletes only its own copy in it.
An ontology system's jobs record what they create (HWORKS-3744 plan D49): its
semantic project by id and root, and each Trino catalog and mounted feature
group with whether the system created it; its build records the time spine
likewise. Only what is recorded as created is deleted, the semantic project
only while the project of that name is still the recorded one, and a mount
only while its feature group has the recorded id. An ontology system is one
whose build records ``system_type: ontology``, which a clone of the factory
keeps under its own name. Of the directories the teardown of an ontology
system, or of any system that records a semantic project, deletes, its code
directory included, the root of each semantic project that stays registered
stays, such as an adopted one (``created: false``) rooted in
``Resources/<slug>``, with the directories that lead to it, and a directory
inside such a root stays whole, such as ``Resources/<slug>`` while a dbt
project is rooted at ``Resources``.

Every step treats an asset that is already gone as done, and the steps run
downstream first (an app before the model it serves, a feature view before the
feature groups it joins) and stop at the first failure, so a run that fails
part way can simply be run again.
The GitHub repository (or only the system's branch, when the repository holds
other builds), the code directory and the registry entry go last, in that
order, and only after every asset step succeeded: while the entry exists, the
system stays listed and the delete can be retried, and a retry that finds the
code already gone goes straight to the entry. A directory step leaves the
system.yaml of a code directory in it to the code directory step, and a code
directory that keeps a semantic project's root keeps its system.yaml too until
the entry is gone, so a retry reads it again, and then loses it.
"""

from __future__ import annotations

import contextlib
import fnmatch
import json
import os
import re
import shutil
import subprocess
import time
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from hopsworks_common.core import ontology_api


if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path


# Parent keys under which a `feature_group` is one the system created.
_CREATED_FG = {"writes", "mounted_as", "ingested"}
_NAMED_VERSION = re.compile(r"^(\S+) v(\d+)\b")
_MENTION = re.compile(r"\b([A-Za-z_][\w]*) v(\d+)\b")
# `<feature view or group>_<version>_run_fm_<config>`, the job of a feature monitoring configuration.
_MONITORING_JOB = re.compile(r"^(\w+)_(\d+)_run_fm_(\w+)$")
# The backend's job that materializes a feature view's logging group.
_LOGGING_JOB = re.compile(r"^(\w+)_(\d+)_log_\d+_offline_fg_materialization$")
# Every ontology system's directory of its graph's copies; no system owns it whole.
_ONTOLOGY_COPIES = "Resources/ontology"
# What an ontology system writes into the description of each entity resolution group it creates.
_MADE_BY = re.compile(r"(?<![\w-])ontology system ([^\s;]+); term ")


@dataclass(frozen=True)
class Asset:
    """One thing to delete.

    `version` None means every version; with `owned_by`, only what the
    description names that system in (for a feature group without a version,
    every version whose description does). A job named `<slug>-*` means every
    job with that prefix, and a feature group name with a `*` every group
    whose name it matches (such as the ones a system creates while it runs)
    whose description names `owned_by` and that no other system's
    system.yaml or slug claims.
    A group whose description carries the `ontology system <slug>; term <id>`
    phrase is that system's alone (`made_by`).
    An ontology system's recorded semantic project carries its id in
    `version` and its root in `record`; a recorded catalog carries the data
    source it was created from in `record`; a recorded mount carries its
    feature group's id in `id`, `None` when the record has none.
    A directory with `keep_roots` (see `keeps_roots`) keeps the root of
    each semantic project still registered and the directories that lead to
    it, and stays whole when it lies inside such a root.
    """

    kind: str
    name: str
    version: int | None = None
    owned_by: str | None = None
    record: str | None = None
    id: int | None = None
    keep_roots: bool = False

    def __str__(self) -> str:
        if self.kind == "job" and self.name.endswith("-*"):
            return f"jobs {self.name} (any not named above)"
        if self.kind == "semantic project" and self.version is not None:
            return (
                f"semantic project {self.name} (id {self.version}, root {self.record})"
            )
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
    "semantic project",
    "time spine",
    "mount",
    "feature group",
    "catalog",
    "data source",
    "shared environment",
    "environment",
    "directory",
]
# What system.yaml records as the system's own, so their names need not carry the slug.
_RECORDED = {"semantic project", "time spine", "mount", "catalog", "shared environment"}
# What the semantic project's generator and the factory write under its root; anything else is a member's.
_GENERATED = {"dbt_project.yml", "models/time_spine.yml", "models/generated.yml"}
_DRAFTED = "models/drafted/"
# The environment ontology systems share when the image does not ship the pinned app.
_SHARED_ENV = "ontology-"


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
        # An ontology system's vLLM deployments, which the project's ontology systems share.
        if path == ("serving", "deployments") and isinstance(
            node.get("deployment"), str
        ):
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
        # A pattern also matches other systems' groups, so each match must name this one.
        owner = slug if "*" in group else None
        for version in versions or [None]:
            groups.append(Asset("feature group", group, version, owned_by=owner))
        # Earlier rounds' versions the file no longer names; a version counts
        # as this system's only when its description names the system.
        if versions:
            groups.append(Asset("feature group", group, owned_by=slug))
    # Jobs follow the <slug>-<purpose> naming; some are named only in prose.
    add(Asset("job", f"{slug}-*"))
    if f"Resources/{slug}" != _ONTOLOGY_COPIES:
        add(Asset("directory", f"Resources/{slug}", keep_roots=keeps_roots(doc)))
    if _ontology(doc):
        # The project's copy of an ontology system's graph, which its jobs
        # write, and the root of its semantic project.
        add(Asset("directory", f"{_ONTOLOGY_COPIES}/{slug}", keep_roots=True))
        for asset in _ontology_records(doc, slug):
            add(asset)
        # Its entity resolution groups, also of a system whose system.yaml
        # was written before it recorded their patterns.
        for pattern in (
            f"{_stem(slug)}*_entity_alias",
            f"{_stem(slug)}*_entity_vectors",
        ):
            if pattern not in written:
                groups.insert(0, Asset("feature group", pattern, owned_by=slug))

    rank = {kind: i for i, kind in enumerate(ORDER)}
    rest = sorted(found, key=lambda a: rank[a.kind])
    at = rank["feature group"]
    return (
        [a for a in rest if rank[a.kind] < at]
        + groups
        + [a for a in rest if rank[a.kind] > at]
    )


def keeps_roots(doc: dict) -> bool:
    """Whether the teardown of the system `doc` describes keeps the roots of the semantic projects still registered, and what lies inside them.

    An ontology system keeps them, whatever its factory is named, and so does any system whose answers or records name a semantic project, created or adopted.
    A cluster may run without the semantic layer, so no other system's teardown reads it.

    Args:
        doc: The parsed system.yaml.

    Returns:
        True for a system that keeps them.
    """
    requirements = doc.get("requirements") or {}
    return (
        _ontology(doc)
        or "semantic_project" in doc
        or "semantic_project" in requirements
    )


def _ontology(doc: dict) -> bool:
    """Whether `doc` is an ontology system's: its build records `system_type: ontology`, which a clone of the factory keeps, or its factory is `ontology`."""
    requirements = doc.get("requirements") or {}
    return (
        requirements.get("system_type") == "ontology"
        or (doc.get("factory") or {}).get("name") == "ontology"
    )


def _ontology_records(doc: dict, slug: str) -> list[Asset]:
    """What an ontology system's system.yaml records as created by it.

    A system built before its compile recorded its semantic project gets the
    projects its name pattern matches whose definitions are in its directory.
    """
    found: list[Asset] = []
    project = doc.get("semantic_project")
    if isinstance(project, dict) and project.get("name"):
        if project.get("created") is not False:
            found.append(
                Asset(
                    "semantic project",
                    str(project["name"]),
                    _version(project.get("id")),
                    record=project.get("root"),
                )
            )
    else:
        found.append(Asset("semantic project", f"{_stem(slug)}*", owned_by=slug))
    spine = doc.get("time_spine") or {}
    if spine.get("created") and spine.get("feature_group"):
        found.append(
            Asset(
                "time spine",
                str(spine["feature_group"]),
                _version(spine.get("version")),
            )
        )
    recorded = doc.get("sources") or {}
    for mount in recorded.get("mounts") or []:
        if mount.get("created") and mount.get("feature_group"):
            found.append(
                Asset(
                    "mount",
                    str(mount["feature_group"]),
                    _version(mount.get("version")),
                    id=_version(mount.get("id")),
                )
            )
    for catalog in recorded.get("catalogs") or []:
        if catalog.get("created") and catalog.get("catalog"):
            found.append(
                Asset(
                    "catalog",
                    str(catalog["catalog"]),
                    record=catalog.get("data_source"),
                )
            )
    env = str((doc.get("env") or {}).get("name") or "")
    if env.startswith(_SHARED_ENV):
        found.append(Asset("shared environment", env))
    return found


def _references(doc: dict) -> set[tuple[str, str]]:
    """The feature groups and feature views `doc` reads, including those it did not create, and the Trino catalogs and the shared environment it uses."""
    found: set[tuple[str, str]] = set()

    def names(value: Any):
        if isinstance(value, str):
            yield value
        elif isinstance(value, list):
            yield from (v for v in value if isinstance(v, str))

    for _path, node in _walk(doc):
        groups = list(names(node.get("feature_group")))
        for key in ("reads", "parents"):
            groups.extend(names(node.get(key)))
        if node.get("kind") == "feature_group" and isinstance(node.get("name"), str):
            groups.append(node["name"])
        # An ontology system lists the groups it mounted and its time spine under
        # those kinds, and every other system reads them as feature groups.
        for name in groups:
            found.update(
                {("feature group", name), ("mount", name), ("time spine", name)}
            )
        if isinstance(node.get("feature_view"), str):
            found.add(("feature view", node["feature_view"]))
        if isinstance(node.get("catalog"), str):
            found.add(("catalog", node["catalog"]))
    env = (doc.get("env") or {}).get("name")
    if isinstance(env, str):
        found.add(("shared environment", env))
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


def plan(
    doc: dict, slug: str, others: dict[str, dict]
) -> tuple[list[Asset], list[str]]:
    """The assets to delete for the system `slug`, and why each one left out is kept.

    A system made from an example starts with the example's system.yaml, so its
    names alone do not prove it created an asset.
    `others` maps every other registered system's slug to its system.yaml: what
    any of them names is never deleted, and an asset whose name does not carry
    `slug` is deleted only where its description names `slug`.

    Args:
        doc: The parsed system.yaml.
        slug: The system.
        others: Every other registered system's system.yaml, by slug.

    Returns:
        The assets to delete, and a line for each asset kept.
    """
    claimed = claims(others)
    assets: list[Asset] = []
    kept: list[str] = []
    for asset in inventory(doc, slug):
        owner = claimed.get((asset.kind, asset.name))
        if owner:
            kept.append(f"kept {asset}: {owner} names it too")
        elif asset.owned_by or asset.kind in _RECORDED or derives(asset.name, slug):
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


def claims(others: dict[str, dict]) -> dict[tuple[str, str], str]:
    """What other systems create or read, as `(kind, name)` mapped to the first system naming it.

    Args:
        others: Every other registered system's system.yaml, by slug.

    Returns:
        The claimed assets.
    """
    claimed: dict[tuple[str, str], str] = {}
    for other, other_doc in others.items():
        for asset in inventory(other_doc, other):
            claimed.setdefault((asset.kind, asset.name), other)
        for key in _references(other_doc):
            claimed.setdefault(key, other)
    return claimed


def _stem(slug: str) -> str:
    return slug.replace("-", "_") + "_"


def made_by(description: str | None) -> str | None:
    """The system an entity resolution group's description names as its maker, or None for a group without the phrase.

    An ontology system writes `ontology system <slug>; term <term id>` into the description of each alias and vectors group it creates.
    Groups made before it did carry no such phrase.

    Args:
        description: The feature group's description.

    Returns:
        The slug the phrase names.
    """
    found = _MADE_BY.search(description or "")
    return found.group(1) if found else None


def group_claimant(
    claimed: dict[tuple[str, str], str],
    other_slugs: tuple[str, ...],
    slug: str,
    name: str,
    description: str | None = None,
) -> str | None:
    """The other system that claims the feature group `name`, or None when the system `slug` may delete it.

    Another system claims it when its system.yaml names it exactly.
    Otherwise a group whose description names its maker (`made_by`) is that system's alone, whatever its name.
    Otherwise another system claims it when its system.yaml names it with a
    `*` pattern, or when its slug starts the name and extends `slug`:
    `sales_eu_customer_1f3a9c2e_entity_alias` is sales-eu's, not sales's, even where
    sales-eu's system.yaml cannot be read. A pattern of a system whose slug
    `slug` extends claims nothing that carries `slug`, since sales's
    `sales_*_entity_alias` also matches sales-eu's groups.

    Args:
        claimed: What `claims` returned for the other systems.
        other_slugs: Every other registered system's slug.
        slug: The system deleting the group.
        name: The feature group's name.
        description: The feature group's description.

    Returns:
        The other system's slug.
    """
    if ("feature group", name) in claimed:
        return claimed[("feature group", name)]
    maker = made_by(description)
    if maker is not None:
        return None if maker == slug else maker
    own = _stem(slug)
    for (kind, pattern), other in claimed.items():
        if kind != "feature group" or not fnmatch.fnmatchcase(name, pattern):
            continue
        theirs = _stem(other)
        shorter = theirs != own and own.startswith(theirs)
        if not (shorter and name.startswith(own)):
            return other
    for other in other_slugs:
        if _stem(other).startswith(own) and name.startswith(_stem(other)):
            return other
    return None


def _names(slug: str):
    # A description may name the system as `<slug_>`, as feature groups do.
    stem = "[-_]".join(re.escape(part) for part in re.split(r"[-_]", slug))
    return re.compile(rf"(?<![\w-]){stem}(?![\w-])")


# Seconds a teardown waits for Hopsworks to remove a deleted Trino catalog before it
# deletes the catalog's secret; a cluster run saw one go in about a minute.
CATALOG_REMOVAL_SECONDS = 180


def _missing(exc: Exception) -> bool:
    status = getattr(getattr(exc, "response", None), "status_code", None)
    return status == 404 or "not found" in str(exc).lower()


class Deleter:
    """Deletes assets of one project; each call returns "deleted", "gone" or why it kept the asset, or raises."""

    def __init__(
        self,
        project: Any,
        others: dict[str, dict] | None = None,
        location: str | None = None,
    ) -> None:
        self.project = project
        # Every other registered system's system.yaml, by slug; one whose code
        # this terminal cannot read is empty, so only its slug protects its assets.
        self.other_slugs = tuple(others or {})
        self.claimed = claims(others or {})
        # Where the registry says the code is: a directory step leaves its
        # system.yaml to the code directory step, which runs after the repository.
        self.spec = _spec(location)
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
            return self._jobs_named(asset.name[:-1])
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

    def _jobs_named(self, prefix: str) -> str:
        jobs = [
            j
            for j in self.project.get_job_api().get_jobs() or []
            if j.name.startswith(prefix)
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
            if "*" in asset.name:
                # A system whose stem is too long for Hopsworks' names cuts it
                # in its groups' names, so a group the pattern misses is taken
                # too when its name ends as the pattern does and its description
                # names the system as its maker.
                tail = "*" + asset.name.rsplit("*", 1)[1]
                groups = [
                    g
                    for g in self.fs.get_feature_groups() or []
                    if (
                        fnmatch.fnmatchcase(g.name, asset.name)
                        or (
                            fnmatch.fnmatchcase(g.name, tail)
                            and asset.owned_by is not None
                            and made_by(getattr(g, "description", None))
                            == asset.owned_by
                        )
                    )
                    and asset.version in (None, g.version)
                ]
            elif asset.version is None:
                groups = self.fs.get_feature_groups(asset.name) or []
            else:
                groups = [self.fs.get_feature_group(asset.name, asset.version)]
        except Exception as exc:
            if _missing(exc):
                return "gone"
            raise
        if "*" in asset.name:
            return self._matched(asset, groups)
        return self._each(asset, groups)

    def _matched(self, asset: Asset, groups: list) -> str:
        """Delete the groups a pattern matched that name `asset.owned_by` in their description and that no other system claims."""
        if not asset.owned_by:
            return f"kept {asset}: a pattern deletes only the groups whose description names their system"
        theirs: dict[str, str] = {}
        for g in groups:
            description = getattr(g, "description", None)
            other = group_claimant(
                self.claimed, self.other_slugs, asset.owned_by, g.name, description
            )
            if other:
                why = "made it" if made_by(description) == other else "names it"
                theirs[g.name] = f"{other} {why}"
        outcome = self._each(asset, [g for g in groups if g.name not in theirs])
        if theirs:
            outcome += "; kept " + ", ".join(
                f"{name} ({why})" for name, why in sorted(theirs.items())
            )
        return outcome

    def _semantic_project(self, asset: Asset) -> str:
        """Delete the recorded semantic project while the project of its name has the recorded id and root, or the projects a pattern matches whose definitions are in `asset.owned_by`'s directory."""
        layer = self.project.get_semantic_layer_api()
        if "*" not in asset.name:
            found = layer.get_project(asset.name)
            if found is None:
                return "gone"
            if asset.version is not None and found.id != asset.version:
                return f"kept {asset}: the project of that name is now id {found.id}"
            if asset.record and ontology_api._project_relative(
                found.root_path
            ) != ontology_api._project_relative(asset.record):
                return f"kept {asset}: its root is now {found.root_path}"
            layer.delete_project(found.name)
            return "deleted"
        marker = f"/{asset.owned_by}/semantic/"
        mine = [
            p
            for p in layer.get_projects() or []
            if fnmatch.fnmatchcase(p.name, asset.name) and marker in (p.root_path or "")
        ]
        for found in mine:
            layer.delete_project(found.name)
        return "deleted" if mine else "gone"

    def _time_spine(self, asset: Asset) -> str:
        """Delete the time spine unless a semantic project is left in the project, since any of them may read it."""
        left = [
            p.name for p in self.project.get_semantic_layer_api().get_projects() or []
        ]
        if left:
            return f"kept {asset}: the semantic projects {', '.join(sorted(left))} may read it"
        return self._mount(asset)

    def _mount(self, asset: Asset) -> str:
        """Delete the feature group of the name and version; a mount only while it is the group system.yaml records by id, since a member may have replaced it under the same name and version."""
        try:
            group = self.fs.get_feature_group(asset.name, asset.version)
        except Exception as exc:
            if _missing(exc):
                return "gone"
            raise
        if asset.kind == "mount" and group is not None:
            if asset.id is None:
                return (
                    f"kept {asset}: system.yaml does not record its feature group id, "
                    "so whether the system created this group cannot be told"
                )
            if group.id != asset.id:
                return f"kept {asset}: it is now feature group {group.id}, not the recorded {asset.id}"
        return self._each(replace(asset, owned_by=None), [group])

    def _catalog(self, asset: Asset) -> str:
        """Delete the Trino catalog, then its connection secret when it is the caller's: Hopsworks leaves it among the secrets of the member who created the catalog.

        Waits up to `CATALOG_REMOVAL_SECONDS` for Hopsworks to remove the catalog before it deletes the secret, and raises when it has not, so the teardown stops with the system still registered.
        A catalog deleted by an earlier run still has its secret deleted.
        """
        trino = self.project.get_trino_catalog_api()
        try:
            found = trino.get_catalog(asset.name)
        except Exception as exc:
            if not _missing(exc):
                raise
            found = None
        secret_name = None
        if asset.record:
            source = self.fs.get_data_source(asset.record).storage_connector
            if source is not None:
                secret_name = (
                    f"trino_catalog_{self.fs.id}_{source.id}_connection_password"
                )
        done = "gone" if found is None else "deleted"
        if found is not None:
            trino.delete_catalog(asset.name)
        if secret_name is None:
            return done
        # Hopsworks removes a deleted catalog asynchronously, and refuses to
        # delete its secret while the catalog still references it.
        if found is not None and not self._catalog_gone(trino, asset.name):
            raise RuntimeError(
                f"deleted, but Hopsworks has not removed it after "
                f"{CATALOG_REMOVAL_SECONDS} s, and its secret {secret_name} can be "
                "deleted only after that: run the same delete again"
            )
        from hopsworks_common.core import secret_api

        secret = secret_api.SecretsApi().get_secret(secret_name)
        if secret is not None:
            secret.delete()
            return f"{done}, with its secret {secret_name}"
        if found is None:
            return done
        return (
            f"deleted; its secret {secret_name}, if it is still there, is "
            f"{found.get('creator') or 'its creator'}'s to delete in Account settings"
        )

    def _catalog_gone(self, trino: Any, name: str) -> bool:
        deadline = time.monotonic() + CATALOG_REMOVAL_SECONDS
        while True:
            try:
                trino.get_catalog(name)
            except Exception as exc:
                if _missing(exc):
                    return True
                raise
            if time.monotonic() >= deadline:
                return False
            time.sleep(2)

    def _shared_environment(self, asset: Asset) -> str:
        """Delete the environment the project's ontology systems share unless a job, app or deployment still runs in it."""
        users = [
            f"job {j.name}"
            for j in self.project.get_job_api().get_jobs() or []
            if (j.config or {}).get("environmentName") == asset.name
        ]
        users += [
            f"app {a.name}"
            for a in self.project.get_app_api().get_apps() or []
            if a.environment_name == asset.name
        ]
        users += [
            f"deployment {d.name}"
            for d in self.project.get_model_serving().get_deployments() or []
            if getattr(d.predictor, "environment", None) == asset.name
        ]
        if users:
            return f"kept {asset}: {', '.join(users)} runs in it"
        return self._environment(asset)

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

    def semantic_roots(self) -> dict[str, str]:
        """The root of each semantic project still registered, relative to the project, with the project's name.

        At a teardown's directory steps these are projects the system did not create: one it adopted, or one the semantic project step kept, such as one a member created again under the same root.

        Returns:
            The roots.
        """
        return {
            ontology_api._project_relative(found.root_path): found.name
            for found in self.project.get_semantic_layer_api().get_projects() or []
        }

    def _directory(self, asset: Asset) -> str:
        """Delete the directory, but the system.yaml of the code directory in it, with `keep_roots` the root of every semantic project still registered, and the directories that lead to them; nothing when the directory lies inside such a root."""
        datasets = self.project.get_dataset_api()
        if not datasets.exists(asset.name):
            return "gone"
        roots = self.semantic_roots() if asset.keep_roots else {}
        held = _held(asset.name, roots)
        if held:
            return f"kept {asset}: {held}"

        def listing(path: str) -> list[str]:
            # A listing is one page, 1,000 children by default: every page is read
            # before anything in the directory goes, which would shift the offsets.
            found: list[str] = []
            while page := datasets.list(path, offset=len(found)):
                found += page
            return [ontology_api._project_relative(p) for p in found]

        return _delete_around(asset.name, roots, listing, datasets.remove, self.spec)


def _held(path: str, roots: dict[str, str]) -> str | None:
    """Why `path` stays whole, when it is one of `roots` or lies inside one."""
    for root in sorted(roots, key=len, reverse=True):
        if path == root:
            return f"it is the root of semantic project {roots[root]}"
        if path.startswith(f"{root}/"):
            return f"it is inside {root}, the root of semantic project {roots[root]}"
    return None


def _spec(location: str | None) -> str | None:
    """The system.yaml of the code at `location`, relative to the project; None for code outside HopsFS."""
    where = str(location or "")
    if not where.startswith("/Projects/"):
        return None
    return f"{ontology_api._project_relative(where)}/system.yaml"


def _delete_around(
    path: str,
    roots: dict[str, str],
    children: Callable[[str], list[str]],
    remove: Callable[[str], None],
    spec: str | None = None,
) -> str:
    """Remove `path` but the roots of `roots` below it, the system.yaml `spec` when it lies below it, and the directories that lead to them; `children` lists every path in a directory, in full before any is removed."""
    below = {
        root: f"semantic project {name}"
        for root, name in roots.items()
        if root.startswith(f"{path}/")
    }
    if spec and spec.startswith(f"{path}/"):
        below[spec] = "deleted last, so a retry reads it"
    if not below:
        remove(path)
        return "deleted"

    def around(directory: str) -> None:
        for child in children(directory):
            if child in below:
                continue
            if any(kept.startswith(f"{child}/") for kept in below):
                around(child)
            else:
                remove(child)

    around(path)
    return "deleted all but " + ", ".join(
        f"{kept} ({why})" for kept, why in sorted(below.items())
    )


def authored_definitions(project: Any, asset: Asset) -> list[str]:
    """The files under the recorded semantic project's root that neither the factory nor compile nor a confirmed draft wrote, which members wrote themselves.

    Deleting the system deletes them with the root, so the delete lists them before it asks.

    Args:
        project: The project.
        asset: A semantic project recorded by id.

    Returns:
        Their paths under the root; empty for a pattern, a project that is gone, or one that is no longer the recorded one.
    """
    if asset.kind != "semantic project" or "*" in asset.name:
        return []
    found = project.get_semantic_layer_api().get_project(asset.name)
    if found is None or (asset.version is not None and found.id != asset.version):
        return []
    from hopsworks_common import client

    rest = client._get_instance()
    files = rest._send_request(
        "GET", ["project", rest._project_id, "semantic", "projects", found.id, "files"]
    )
    return sorted(
        path
        for path in (str(f.get("path")) for f in (files or {}).get("files") or [])
        if path not in _GENERATED and not path.startswith(_DRAFTED)
    )


# region GitHub repository


def repo_of(doc: dict) -> tuple[str, str, str] | None:
    """`(host, owner, name)` of the system's recorded GitHub repository, or None.

    Args:
        doc: The parsed system.yaml.

    Returns:
        The repository.
    """
    repo = (doc.get("system") or {}).get("repo") or {}
    url = str(repo.get("url") or "")
    found = re.match(
        r"^(?:https://|git@)([^/:]+)[/:]([^/]+)/([^/]+?)(?:\.git)?/?$", url
    )
    return (found.group(1), found.group(2), found.group(3)) if found else None


def _github(host: str, method: str, route: str) -> tuple[int, Any]:
    """Call the GitHub API on `host` through `gh` when it is logged in, else with a stored token.

    A token in the environment is the cluster's GitHub host's: it is used, by `gh` or
    here, only when `host` is that host.
    """
    from hopsworks.cli import github_host

    ambient = host.lower() == github_host.host()
    if shutil.which("gh"):
        env = dict(os.environ)
        if not ambient:
            for name in ("GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN"):
                env.pop(name, None)
        done = subprocess.run(
            ["gh", "api", "--hostname", host, "-X", method, "-i", route],
            capture_output=True,
            text=True,
            check=False,
            env=env,
        )
        # text=True has already turned the header block's CRLFs into LFs.
        head, _, body = done.stdout.partition("\n\n")
        status = re.match(r"HTTP/\S+ (\d+)", head)
        if status:
            code = int(status.group(1))
            return code, json.loads(body) if body.strip() else None
    token = (
        (os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN"))
        if ambient
        else None
    )
    if not token:
        filled = subprocess.run(
            ["git", "credential", "fill"],
            input=f"protocol=https\nhost={host}\n\n",
            capture_output=True,
            text=True,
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

    base = github_host.api_base(host)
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
        text=True,
        timeout=120,
        check=False,
        env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
    )


def delete_repo(
    doc: dict, slug: str, project: str, directory: Path | None = None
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

    Returns:
        The outcome.

    Raises:
        RuntimeError: git or GitHub refused.
    """
    found = repo_of(doc)
    if found is None:
        return "gone"
    host, owner, name = found
    remote = ""
    if directory is not None:
        remote = _git(directory, "remote", "get-url", "origin").stdout.strip()
    remote = remote or f"https://{host}/{owner}/{name}.git"
    listed = _git(directory, "ls-remote", "--heads", remote, host=host)
    if listed.returncode != 0:
        if re.search(r"not found|does not exist", listed.stderr, re.IGNORECASE):
            return "gone"
        raise RuntimeError(f"could not read {owner}/{name}: {listed.stderr.strip()}")
    branches = [
        line.split("refs/heads/", 1)[1]
        for line in listed.stdout.splitlines()
        if "refs/heads/" in line
    ]
    own = str(((doc.get("system") or {}).get("repo") or {}).get("branch") or "")
    # Only branches the build cut are ever deleted: an example that works on
    # the default branch deletes its repository or nothing.
    mine = [
        b
        for b in branches
        if b.startswith("hops/") and own and (b == own or b.startswith(f"{own}/"))
    ]
    others = [b for b in branches if b.startswith("hops/") and b not in mine]
    alone = re.fullmatch(
        rf"hops-{re.escape(slug)}(-{re.escape(project)}(-\d+)?)?", name
    )
    if others or not alone:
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
        why = "holds other builds" if others else f"is not named hops-{slug}"
        return f"deleted {', '.join(mine)}; kept {owner}/{name}, which {why}"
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


def delete_code(
    directory: Path | None,
    location: str | None = None,
    roots: dict[str, str] | None = None,
) -> str:
    """Delete the system's code directory, its git work tree included, but the roots of `roots` in it and the directories that lead to them.

    A directory that is or lies inside one of `roots` stays whole.
    One that keeps a root below it keeps its system.yaml too, which a retry reads while the registry entry stays; `delete_spec` deletes it after the entry.

    Args:
        directory: The system's directory.
        location: Where the registry says the code is: `/Projects/<project>/<path>` for a directory in HopsFS.
        roots: The roots of the semantic projects to keep, relative to the project, with each project's name, as `Deleter.semantic_roots` gives them.

    Returns:
        The outcome.
    """
    if directory is None or not directory.exists():
        return "gone"
    where = str(location or "")
    # A semantic project's root is a HopsFS path; a clone elsewhere holds none.
    if not roots or not where.startswith("/Projects/"):
        shutil.rmtree(directory)
        return "deleted"
    path = ontology_api._project_relative(where)
    held = _held(path, roots)
    if held:
        return f"kept {path}: {held}"

    def local(inner: str) -> Path:
        return directory / inner[len(path) + 1 :]

    keeps = any(root.startswith(f"{path}/") for root in roots)
    return _delete_around(
        path,
        roots,
        lambda inner: [f"{inner}/{child.name}" for child in local(inner).iterdir()],
        lambda inner: _remove_local(local(inner)),
        _spec(where) if keeps else None,
    )


def delete_spec(
    directory: Path | None,
    location: str | None = None,
    roots: dict[str, str] | None = None,
) -> str:
    """Delete the system.yaml that `delete_code` kept beside the roots it kept, once the registry entry is gone.

    One in a code directory that is or lies inside one of `roots` stays with it.

    Args:
        directory: The system's directory.
        location: Where the registry says the code is.
        roots: The roots of the semantic projects to keep, as `delete_code` takes them.

    Returns:
        The outcome.
    """
    spec = directory / "system.yaml" if directory is not None else None
    if spec is None or not spec.is_file():
        return "gone"
    where = str(location or "")
    if where.startswith("/Projects/"):
        held = _held(ontology_api._project_relative(where), roots or {})
        if held:
            return f"kept {spec}: {held}"
    spec.unlink()
    return "deleted"


def _remove_local(path: Path) -> None:
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path)
    else:
        path.unlink()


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
