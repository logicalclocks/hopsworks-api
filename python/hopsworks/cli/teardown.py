"""Deleting what an ML system created, for ``hops factory system delete``.

The assets come from the system's ``system.yaml``, conservatively: only what the
build writes or names as its own (feature groups it writes, its feature view,
its models, jobs, deployments and app, environments named after the system
that its system.yaml names or whose description names it,
data sources it created, ``Resources/<slug>``, and an ontology system's
``Resources/ontology/<slug>``), never a feature group it only reads, a data
source it reused or a base environment it runs on.
A Dashboard factory system's assets are only what its build records under
``outputs``: nothing found by the slug or named elsewhere in its system.yaml,
and each app, job, feature group, feature view or deployment only by the id
recorded beside its name.
An app, job, feature group, feature view or deployment any build records under
``outputs`` with its id is deleted only while the one of its name has that id,
so one created under the name since, by a member or after a teardown that
failed part way, stays.
``Resources/ontology`` holds every ontology system's copy of its graph, so a
system named ``ontology`` deletes only its own copy in it.
An ontology system's jobs record what they create (HWORKS-3744 plan D49): its
semantic project by id and root, and each Trino catalog and mounted feature
group with whether the system created it. Only what is recorded as created is
deleted, the semantic project only while the project of that name is still the
recorded one, and a mount only while its feature group has the recorded id. An
ontology system is one whose build records ``system_type: ontology``, which a
clone of the factory keeps under its own name. Of the directories the teardown
of an ontology system, or of any system that records a semantic project,
deletes, its code directory included, the root of each semantic project that
stays registered stays, such as an adopted one (``created: false``) rooted in
``Resources/<slug>``, with the directories that lead to it, and a directory
inside such a root stays whole, such as ``Resources/<slug>`` while a semantic
project is rooted at ``Resources``.

Every step treats an asset that is already gone as done, and the steps run
downstream first (an app before the model it serves, a feature view before the
feature groups it joins) and stop at the first failure, so a run that fails
part way can simply be run again.
The GitHub repository (or only the system's branch, when the repository holds
other builds), the code directory and the registry entry go last, in that
order, and only after every asset step succeeded: while the entry exists, the
system stays listed and the delete can be retried, and a retry that finds the
code already gone goes straight to the entry. No directory step deletes the
code directory or one that holds it: the code directory step does, removing its
system.yaml, git work tree and build lease last, and a code directory that
keeps a semantic project's root keeps its system.yaml until the entry is gone,
so a retry reads it again, and then loses it.
"""

from __future__ import annotations

import contextlib
import errno
import fnmatch
import hashlib
import json
import os
import posixpath
import re
import shutil
import subprocess
import time
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from hopsworks.cli import system_doc
from hopsworks_common.client.exceptions import SemanticLayerException
from hopsworks_common.core import ontology_api


if TYPE_CHECKING:
    from collections.abc import Callable, Iterable


# Parent keys under which a `feature_group` is one the system created.
_CREATED_FG = {"writes", "mounted_as", "ingested"}
_MENTION = re.compile(r"\b([A-Za-z_][\w]*) v(\d+)\b")
# The version keeps a decimal part so that `name v2.5` is refused rather than read as v2.
_NAMED_VERSION = re.compile(r"^(\S+) v(\d+(?:\.\d+)?)\b")
# `<feature view or group>_<version>_run_fm_<config>`, the job of a feature monitoring configuration.
_MONITORING_JOB = re.compile(r"^(\w+)_(\d+)_run_fm_(\w+)$")
# The backend's job that materializes a feature view's logging group.
_LOGGING_JOB = re.compile(r"^(\w+)_(\d+)_log_\d+_offline_fg_materialization$")
# Every ontology system's directory of its graph's copies; no system owns it whole.
_ONTOLOGY_COPIES = "Resources/ontology"
# Where a chat app that runs from the project keeps its page and server.
_CHAT_APPS = "Resources/chat-apps"
# What an ontology system writes into the description of each entity resolution group it creates.
_MADE_BY = re.compile(r"(?<![\w-])ontology system ([^\s;]+); term ")


@dataclass(frozen=True)
class Asset:
    """One thing to delete.

    `version` None means every version; with `owned_by`, only what the description names that system in (for a feature group without a version, every version whose description does).
    A job named `<slug>-*` means every job with that prefix except the names in `excluded`, and a feature group name with a `*` every group whose name it matches (such as the ones a system creates while it runs) whose description names `owned_by` and that no other system's system.yaml or slug claims.
    An environment named `<slug>-*-env` means the environments with that prefix and ending, except the names in `excluded`, that the system's own system.yaml writes (`named`) or whose description names `owned_by`: the name alone does not say who cloned an environment.
    A group whose description carries the `ontology system <slug>; term <id>`
    phrase is that system's alone (`made_by`).
    An ontology system's recorded semantic project carries its id in
    `version` and its root in `record`; a recorded catalog carries the data
    source it was created from in `record`; a recorded mount carries its
    feature group's id in `id`, `None` when the record has none, and so does
    an asset of a kind in `_BY_ID` that `outputs` records.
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
    excluded: frozenset[str] = frozenset()
    named: frozenset[str] = frozenset()

    def __str__(self) -> str:
        if self.kind == "job" and self.name.endswith("-*"):
            return f"jobs {self.name} (any not named above)"
        if self.kind == "environment" and "*" in self.name:
            return f"environments {self.name} (any not named above)"
        if self.kind == "semantic project" and self.version is not None:
            return (
                f"semantic project {self.name} (id {self.version}, root {self.record})"
            )
        if (
            self.owned_by
            and self.kind == "feature group"
            and self.version is None
            and self.id is None
        ):
            return f"{self.kind} {self.name} (every other version {self.owned_by} made)"
        if self.kind == "dashboard":
            return f"dashboard {self.name} (id {self.id}, with the charts only it shows and the datasets made for it)"
        shown = f"{self.kind} {self.name}" + (
            f" v{self.version}" if self.version is not None else ""
        )
        if self.id is not None and self.kind in _BY_ID:
            shown += f" (id {self.id})"
        return shown + (f" (if {self.owned_by} made it)" if self.owned_by else "")


# Downstream first: nothing is deleted while something still in the list reads it.
ORDER = [
    "app",
    "dashboard",
    "deployment",
    "job",
    "model",
    "feature view",
    "semantic project",
    "mount",
    "feature group",
    "catalog",
    "data source",
    "shared environment",
    "environment",
    "factory",
    "directory",
]
# What system.yaml records as the system's own, so their names need not carry the slug.
_RECORDED = {
    "semantic project",
    "mount",
    "catalog",
    "shared environment",
    "dashboard",
}
# The kinds `outputs` may record with their id, which tells the system's own from one
# created under its name since, and the `hops` command whose `info` shows that id.
_BY_ID = {
    "app": "app",
    "job": "job",
    "feature group": "fg",
    "feature view": "fv",
    "deployment": "deployment",
}
# What an ontology system's compile writes under its semantic project's root; anything else is a member's.
_GENERATED = {"models/generated.yml"}
_DRAFTED = "models/drafted/"
# Compile writes the certified questions here as saved queries, beside any a member wrote; the first line of its own names the system.
_SAVED = "models/saved/"
# The system's name in that first line, as the ontology app writes it (semantic_bridge._mark).
_SAVED_MARK = "meta={{'ontology': {{'system': {!r}}}}}"
# The environment ontology systems share when the image does not ship the pinned app.
_SHARED_ENV = "ontology-"

# What another system can use without carrying the owner's name.
SHARED_KINDS = frozenset(
    {
        "feature group",
        "feature view",
        "data source",
        "mount",
        "catalog",
        "shared environment",
        "semantic project",
    }
)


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


def _whole(value: Any) -> int | None:
    """`value` as a whole number of at least 1, else None; a YAML loader reads `version: "2"` as a string."""
    if isinstance(value, str) and value.strip().isdecimal():
        value = int(value)
    if isinstance(value, int) and not isinstance(value, bool) and value >= 1:
        return value
    return None


def _checked_version(value: Any, kind: str, name: str, where: str) -> int:
    """`value`, the version system.yaml records at `where` for the `kind` `name`, as a whole number.

    Raises:
        click.ClickException: If it is not a whole number of at least 1, since read as no version it would delete every version.
    """
    import click

    version = _whole(value)
    if version is None:
        raise click.ClickException(
            f"{kind.capitalize()} {name} at {where} in system.yaml records version "
            f"{value!r}, which is not a whole number of at least 1."
        )
    return version


def _recorded_version(entry: dict, kind: str, name: str, where: str) -> int | None:
    """The version `entry` records (see `_checked_version`), None when it has no `version`."""
    if "version" not in entry:
        return None
    return _checked_version(entry["version"], kind, name, where)


def _name_and_version(text: str, kind: str, where: str) -> tuple[str, int] | None:
    """The name and version of a record written `<name> v<N>` (see `_checked_version`), None when `text` is not written so."""
    named = _NAMED_VERSION.match(text)
    if named is None:
        return None
    return named.group(1), _checked_version(named.group(2), kind, named.group(1), where)


def _at(path: tuple, *keys: Any) -> str:
    """Where in system.yaml a record is, as its keys joined with dots."""
    return ".".join(str(key) for key in (*path, *keys))


# The kinds a factory's build records under `outputs`, as it may spell them, and the asset each is.
_OUTPUT_KINDS = {
    "app": "app",
    "apps": "app",
    "dashboard": "dashboard",
    "dashboards": "dashboard",
    "deployment": "deployment",
    "deployments": "deployment",
    "agent": "deployment",
    "agents": "deployment",
    "environment": "environment",
    "environments": "environment",
    "factory": "factory",
    "factories": "factory",
    "feature_group": "feature group",
    "feature_groups": "feature group",
    "feature group": "feature group",
    "feature_view": "feature view",
    "feature_views": "feature view",
    "feature view": "feature view",
    "job": "job",
    "jobs": "job",
    "model": "model",
    "models": "model",
}


def _recorded_outputs(doc: dict):
    """What a factory's build recorded under `outputs` as created by it: `(kind, name, version, id)` each.

    A build writes the record as a list of `{kind, name}` entries or as a mapping of each kind to its entries, an entry a name or `{name, version, id}`.
    An entry of a kind not known here, or without a name, is passed over: nothing is deleted on a guess.
    A model or feature view entry without a version may carry it in its name, written `<name> v<N>`.
    An analytics layer's `outputs` is another record, which `layer_outputs` reads.

    Raises:
        click.ClickException: If a model, feature view or feature group entry records a version that is not a whole number of at least 1.
    """
    outputs = doc.get("outputs")
    entries: list[tuple[str, Any, Any]] = []
    if isinstance(outputs, dict):
        for key, listed in outputs.items():
            for entry in listed if isinstance(listed, list) else [listed]:
                entries.append((_at(("outputs", key)), key, entry))
    elif isinstance(outputs, list):
        for entry in outputs:
            if isinstance(entry, dict):
                kind = entry.get("kind") or entry.get("type")
                entries.append(("outputs", kind, entry))
    for where, key, entry in entries:
        kind = _OUTPUT_KINDS.get(str(key).strip().lower().replace("-", "_"))
        name = entry.get("name") if isinstance(entry, dict) else entry
        if kind is None or not isinstance(name, str) or not name.strip():
            continue
        name = name.strip()
        entry = entry if isinstance(entry, dict) else {}
        if kind in ("model", "feature view", "feature group"):
            version = _recorded_version(entry, kind, name, where)
            if version is None and kind != "feature group":
                name, version = _name_and_version(name, kind, where) or (name, None)
        else:
            version = _version(entry.get("version"))
        yield kind, name, version, _whole(entry.get("id"))


def _group_outputs(doc: dict) -> tuple[dict[str, set[int]], set[str]]:
    """Written group versions and the names governed by pipeline reads and writes.

    A written group's version is read as `_recorded_version` reads it, and raises likewise.
    """
    written: dict[str, set[int]] = {}
    pipeline_groups: set[str] = set()
    for path, entry in _walk(doc):
        name = entry.get("feature_group")
        if not isinstance(name, str):
            continue
        # Direct writes are the pipeline output list. Older ML manifests can nest
        # named outputs under writes and keep their earlier versions in training history.
        if path == ("features", "pipelines", "writes") or path[:3] == (
            "features",
            "pipelines",
            "reads",
        ):
            pipeline_groups.add(name)
        if "reads" not in path and (
            _CREATED_FG.intersection(path) or path[:1] == ("data",)
        ):
            versions = written.setdefault(name, set())
            version = _recorded_version(entry, "feature group", name, _at(path))
            if version is not None:
                versions.add(version)
    return written, pipeline_groups


def _pipeline_paths(doc: dict, section: str) -> list[str]:
    """Resources paths read or created by a pipeline, relative to its project."""
    paths = []
    for location, entry in _walk(doc.get("features") or {}):
        if location != ("pipelines", section):
            continue
        path = entry.get("path")
        if not isinstance(path, str):
            continue
        path = path.rstrip("/")
        normalized = posixpath.normpath(path)
        if section == "writes" and (
            path != normalized
            or "\\" in path
            or "%" in path
            or path in {"Resources", "Resources/exports", _ONTOLOGY_COPIES}
        ):
            continue
        if normalized == "Resources" or normalized.startswith("Resources/"):
            paths.append(normalized)
    return paths


def _overlap(first: str, second: str) -> bool:
    """Deleting either directory recursively would affect the other."""
    return (
        first == second
        or first.startswith(second + "/")
        or second.startswith(first + "/")
    )


def inventory(doc: dict, slug: str) -> list[Asset]:
    """The assets `doc` (a parsed system.yaml) says the system `slug` created, in deletion order.

    A Dashboard factory system's (`_dashboard`) are only what its build recorded under `outputs`.

    Args:
        doc: The parsed system.yaml.
        slug: The system.

    Returns:
        The assets.

    Raises:
        click.ClickException: If a model, feature view or created feature group records a version that is not a whole number of at least 1, or a `training.history` entry is not written `<name> v<N>`.
    """
    found: list[Asset] = []

    def add(asset: Asset) -> None:
        if not asset.name or asset in found:
            return
        # A record with an id and one without name the same asset; keeping the one
        # without would delete whatever now has the name.
        alike = replace(asset, id=None)
        if asset.id is None and any(replace(a, id=None) == alike for a in found):
            return
        if asset.id is not None and alike in found:
            found[found.index(alike)] = asset
            return
        found.append(asset)

    groups: list[Asset] = []
    if _dashboard(doc):
        # A dashboard's build records everything it makes under `outputs`; an app, job or
        # group named anywhere else, or found by the slug, may be one it never created.
        _add_outputs(doc, slug, groups, add)
        return _in_deletion_order(found, groups)
    training = doc.get("training") or {}
    # One view, or a list of them for a system with several models (a recommender).
    views = [("training.feature_view", training.get("feature_view"))] + [
        ("training.feature_views", fv) for fv in training.get("feature_views") or []
    ]
    for where, fv in views:
        if isinstance(fv, dict) and fv.get("name"):
            name = str(fv["name"])
            version = _recorded_version(fv, "feature view", name, where)
            add(Asset("feature view", name, version))
    app = doc.get("app") or {}
    if app.get("name") and app.get("wanted") is not False:
        add(Asset("app", str(app["name"])))

    written, pipeline_groups = _group_outputs(doc)
    # An older ML manifest names the earlier rounds of a group it writes in the prose of `training.history`.
    earlier: set[tuple[str, int]] = set()
    for text in _strings(training.get("history")):
        earlier.update((m.group(1), int(m.group(2))) for m in _MENTION.finditer(text))
    # The groups the manifest names a version of anywhere, in a record or in prose.
    versioned = {m.group(1) for text in _strings(doc) for m in _MENTION.finditer(text)}
    for path, node in _walk(doc):
        parent = path[-1] if path else None
        if (
            isinstance(node.get("feature_group"), str)
            and node.get("version") is not None
        ):
            versioned.add(node["feature_group"])
        job = node.get("job")
        if isinstance(job, str):
            add(Asset("job", job))
        elif isinstance(job, dict) and isinstance(job.get("name"), str):
            add(Asset("job", job["name"]))
        model = node.get("model")
        if isinstance(model, dict) and isinstance(model.get("name"), str):
            where = _at(path, "model")
            version = _recorded_version(model, "model", model["name"], where)
            add(Asset("model", model["name"], version))
        if path == ("training", "models") and isinstance(node.get("name"), str):
            version = _recorded_version(node, "model", node["name"], _at(path))
            add(Asset("model", node["name"], version))
        # A model the build downloaded and registered instead of training one.
        pretrained = node.get("pretrained")
        if (
            path[:1] == ("training",)
            and isinstance(pretrained, dict)
            and isinstance(pretrained.get("name"), str)
        ):
            where = _at(path, "pretrained")
            version = _recorded_version(pretrained, "model", pretrained["name"], where)
            add(Asset("model", pretrained["name"], version))
        # A RAG system's embedding model, registered from Hugging Face.
        embedder = node.get("embedding_model")
        if isinstance(embedder, dict) and isinstance(embedder.get("name"), str):
            where = _at(path, "embedding_model")
            version = _recorded_version(embedder, "model", embedder["name"], where)
            add(Asset("model", embedder["name"], version))
        elif isinstance(model, str) and path[:1] == ("training",):
            named = _name_and_version(model, "model", _at(path, "model"))
            if named:
                add(Asset("model", *named))
        if path[:1] == ("inference",) and isinstance(node.get("deployment"), str):
            add(Asset("deployment", node["deployment"]))
        # An ontology system's vLLM deployments, which the project's ontology systems share,
        # and its chat agent, which Hopsworks deletes with its chat app but not the app's folder.
        if path == ("serving", "deployments") and isinstance(
            node.get("deployment"), str
        ):
            add(Asset("deployment", node["deployment"]))
            if isinstance(node.get("chat_app"), str):
                add(Asset("directory", f"{_CHAT_APPS}/{node['chat_app']}"))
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
    for group in reversed(written):
        owner = slug if "*" in group else None
        if group in pipeline_groups:
            # Pipeline inputs and outputs can be different versions of the same group.
            # Only explicit output versions belong to this system.
            for version in sorted(written[group], reverse=True):
                groups.append(Asset("feature group", group, version, owned_by=owner))
        else:
            # The versions its write records carry and the history names: one the system only reads is not its own.
            versions = sorted(
                written[group] | {v for g, v in earlier if g == group and v >= 1},
                reverse=True,
            )
            for version in versions:
                groups.append(Asset("feature group", group, version, owned_by=owner))
            if versions or group in versioned:
                # Of the versions it does not record as written, those whose description names this system.
                groups.append(Asset("feature group", group, owned_by=slug))
            else:
                groups.append(Asset("feature group", group, owned_by=owner))

    if "layer" not in doc:
        _add_outputs(doc, slug, groups, add)
    # An older ML manifest records each earlier feature view and model in `training.history`.
    # No other text adds a version: a description or an input names versions it did not make.
    history = training.get("history")
    for entry in history if isinstance(history, list) else [history]:
        if not isinstance(entry, dict):
            continue
        for key, kind in (("feature_view", "feature view"), ("model", "model")):
            text = entry.get(key)
            # An apply that replaced only one of the two leaves the other out or empty.
            if text is None:
                continue
            named = None
            if isinstance(text, str):
                named = _name_and_version(text, kind, "training.history")
            if named is None:
                import click

                raise click.ClickException(
                    f"{kind.capitalize()} {text!r} at training.history in system.yaml "
                    "is not written <name> v<N>."
                )
            add(Asset(kind, *named))
    for path in _pipeline_paths(doc, "writes"):
        add(Asset("directory", path))
    # Jobs follow the <slug>-<purpose> naming; some are named only in prose.
    add(Asset("job", f"{slug}-*"))
    # So do the environments cloned for the system (<slug>-jobs-env, <slug>-app-env),
    # which a build may record as a plain name or not at all.
    add(Asset("environment", f"{slug}-*-env"))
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
    return _in_deletion_order(found, groups)


def _add_outputs(
    doc: dict, slug: str, groups: list[Asset], add: Callable[[Asset], None]
) -> None:
    """Add what the build recorded under `outputs`: each feature group to `groups` unless one there already covers it, everything else through `add`.

    A kind of `_BY_ID` keeps the id its record carries; a feature group version already in `groups` takes it.

    Raises:
        click.ClickException: As `_recorded_outputs` does.
    """
    for kind, name, version, ident in _recorded_outputs(doc):
        if kind == "feature group":
            written = Asset("feature group", name, version)
            if ident is not None and version is not None and written in groups:
                groups[groups.index(written)] = replace(written, id=ident)
            elif not any(
                g.name == name and g.version in (None, version) for g in groups
            ):
                groups.append(replace(written, id=ident))
        elif kind == "dashboard":
            # Deleted by its id alone, and only while it still has the recorded title.
            if ident is not None:
                add(Asset("dashboard", name, id=ident))
        elif kind == "environment":
            # Only environments cloned for this system; a shared base keeps its own name.
            if name.startswith(f"{slug}-"):
                add(Asset("environment", name))
        elif kind in ("model", "feature view"):
            add(Asset(kind, name, version, id=ident if kind in _BY_ID else None))
        else:
            add(Asset(kind, name, id=ident if kind in _BY_ID else None))


def _in_deletion_order(found: list[Asset], groups: list[Asset]) -> list[Asset]:
    """`found` in the order of ORDER, with `groups` in their own order at the feature groups' place."""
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


def _dashboard(doc: dict) -> bool:
    """Whether `doc` is a Dashboard factory system's: its build records `system_type: dashboard`, which a clone of the factory keeps."""
    requirements = doc.get("requirements") or {}
    return (
        requirements.get("system_type") == "dashboard"
        or (doc.get("factory") or {}).get("name") == "analytics-dashboard"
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
    """The assets the system names, including the feature groups and views it consumes, and the Trino catalogs and the shared environment it uses."""
    found = {Asset("directory", path) for path in _pipeline_paths(doc, "reads")}
    groups: list[tuple[str, int | None]] = []
    if doc.get("layer"):
        found.update(layer_outputs(doc))
        groups.extend(
            (source["name"], _version(source.get("version")))
            for source in doc.get("sources") or []
            if isinstance(source, dict) and isinstance(source.get("name"), str)
        )

    def names(value: Any):
        if isinstance(value, str):
            yield value
        elif isinstance(value, list):
            yield from (v for v in value if isinstance(v, str))

    for path, node in _walk(doc):
        version = _version(node.get("version"))
        groups.extend((name, version) for name in names(node.get("feature_group")))
        for key in ("reads", "parents"):
            groups.extend((name, None) for name in names(node.get(key)))
        if node.get("kind") == "feature_group" and isinstance(node.get("name"), str):
            groups.append((node["name"], version))
        if isinstance(node.get("feature_view"), str):
            found.add(Asset("feature view", node["feature_view"]))
        if isinstance(node.get("catalog"), str):
            found.add(Asset("catalog", node["catalog"]))
        # A semantic project the system reads, as a dashboard records it under data.reads.
        if isinstance(node.get("semantic_project"), str):
            found.add(Asset("semantic project", node["semantic_project"]))
        # A data source the system reads, whether it created it or reused it.
        named_source = path[-1:] == ("connector",) or path == ("ingestion", "sources")
        if named_source and isinstance(node.get("name"), str):
            found.add(Asset("data source", node["name"]))
        if path == ("features", "pipelines", "reads") and isinstance(
            node.get("data_source"), str
        ):
            found.add(Asset("data source", node["data_source"]))
        # An existing connector chosen as a data source is recorded by its name alone.
        if path == ("requirements", "data_sources") and isinstance(
            node.get("connector"), str
        ):
            found.add(Asset("data source", node["connector"]))
    # An ontology system lists the groups it mounted under that kind, and every other system reads them as feature groups.
    for name, version in groups:
        found.update(Asset(kind, name, version) for kind in ("feature group", "mount"))
    env = (doc.get("env") or {}).get("name")
    if isinstance(env, str):
        found.add(Asset("shared environment", env))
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


def _may_be_shared(asset: Asset, exports: list[str]) -> bool:
    return asset.kind in SHARED_KINDS or (
        asset.kind == "directory"
        and any(_overlap(asset.name, path) for path in exports)
    )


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
    exports = _pipeline_paths(doc, "writes")
    return [
        asset
        for asset in inventory(doc, slug)
        if _may_be_shared(asset, exports)
        and not _claim_owner(claimed, asset.kind, asset.name, asset.version)
    ]


def plan(
    doc: dict, slug: str, others: dict[str, dict | None]
) -> tuple[list[Asset], list[str]]:
    """The assets to delete for the system `slug`, and why each one left out is kept.

    A system made from an example starts with the example's system.yaml, so its
    names alone do not prove it created an asset.
    `others` maps every other registered system's slug to its system.yaml: what any of them names is never deleted, and an asset whose name does not carry `slug` is deleted only where its description names `slug`.
    While the system.yaml of another system cannot be read, nothing it could use is deleted, such as a feature group, feature view, data source or semantic project.
    A Dashboard factory system's app, job, feature group, feature view or deployment that `outputs` records without its id is kept: nothing tells it from another of the same name.

    Args:
        doc: The parsed system.yaml.
        slug: The system.
        others: Every other registered system's system.yaml, None where it cannot be read, by slug.

    Returns:
        The assets to delete, and a line for each asset kept.
    """
    claimed = claims(others)
    unknown = ", ".join(unread(others))
    exports = _pipeline_paths(doc, "writes")
    inputs = _pipeline_paths(doc, "reads")
    assets: list[Asset] = []
    kept: list[str] = []
    found = inventory(doc, slug)
    dashboard = _dashboard(doc)
    for asset in found:
        owner = _claim_owner(claimed, asset.kind, asset.name, asset.version)
        if owner:
            kept.append(f"kept {asset}: {owner} names it too")
        elif dashboard and asset.kind in _BY_ID and asset.id is None:
            command = f"hops {_BY_ID[asset.kind]} info {asset.name}" + (
                f" --version {asset.version}" if asset.version is not None else ""
            )
            kept.append(
                f"kept {asset}: outputs records no id for it, so it cannot be told from "
                f"another {asset.kind} of that name; if it is this system's, record the ID "
                f"`{command}` shows as `id` beside its name before deleting, or delete it yourself"
            )
        elif asset.kind == "directory" and any(
            _overlap(asset.name, path) for path in inputs
        ):
            kept.append(f"kept {asset}: overlaps a pipeline input")
        elif unknown and _may_be_shared(asset, exports):
            kept.append(
                f"kept {asset}: cannot read the system.yaml of {unknown}, which may use it"
            )
        elif asset.kind in ("job", "environment") and "*" in asset.name:
            prefix = asset.name[: asset.name.index("*")]
            # Another system's, or this one's with a step of its own.
            excluded = frozenset(
                name
                for kind, name in claimed
                if kind == asset.kind and name.startswith(prefix)
            ) | frozenset(
                other.name
                for other in found
                if other.kind == asset.kind and "*" not in other.name
            )
            if asset.kind == "environment":
                asset = replace(
                    asset, owned_by=slug, named=_named_environments(doc, prefix)
                )
            assets.append(replace(asset, excluded=excluded))
        elif asset.owned_by or asset.kind in _RECORDED or derives(asset.name, slug):
            assets.append(asset)
        else:
            assets.append(replace(asset, owned_by=slug))
    return assets, kept


def project_role(project: Any) -> str | None:
    """The caller's role in `project`, such as `Data owner`, or None when Hopsworks lists none.

    Args:
        project: The project.

    Returns:
        The role.
    """
    from hopsworks_common.core import project_api

    teams = project_api.ProjectApi()._get_project_teams() or []
    return next(
        (
            t.get("teamRole")
            for t in teams
            if (t.get("project") or {}).get("id") == getattr(project, "id", None)
        ),
        None,
    )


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

    role = project_role(project)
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
            # An asset with `owned_by` is found by its description, so it records no version to claim; a `*` pattern is still claimed, by name.
            if (
                asset.kind == "feature group"
                and asset.owned_by
                and "*" not in asset.name
            ):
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
    if kind == "directory":
        for (claimed_kind, path), owners in claimed.items():
            if claimed_kind == kind and _overlap(name, path):
                return next(iter(owners.values()))
    versions = claimed.get((kind, name), {})
    if version is None:
        return next(iter(versions.values()), None)
    return versions.get(version) or versions.get(None)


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
    claimed: dict[tuple[str, str], dict[int | None, str]],
    other_slugs: tuple[str, ...],
    slug: str,
    name: str,
    description: str | None = None,
    version: int | None = None,
) -> str | None:
    """The other system that claims the feature group `name`, or None when the system `slug` may delete it.

    Another system claims it when its system.yaml names it exactly, in that version or every version.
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
        version: The feature group's version, None for every version.

    Returns:
        The other system's slug.
    """
    named = _claim_owner(claimed, "feature group", name, version)
    if named:
        return named
    maker = made_by(description)
    if maker is not None:
        return None if maker == slug else maker
    own = _stem(slug)
    for (kind, pattern), versions in claimed.items():
        if kind != "feature group" or "*" not in pattern:
            continue
        if not fnmatch.fnmatchcase(name, pattern):
            continue
        for other in versions.values():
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


def _named_environments(doc: dict, prefix: str) -> frozenset[str]:
    """The environment names `<prefix>...-env` that system.yaml writes anywhere in its values.

    A build records the environment a phase runs in as a name, as `{name: ...}` or in the command it ran.
    """
    return frozenset(
        word
        for text in _strings(doc)
        for word in re.findall(r"[\w-]+", text)
        if word.startswith(prefix) and word.endswith("-env")
    )


# Seconds a teardown waits for Hopsworks to remove a deleted Trino catalog before it
# deletes the catalog's secret; a cluster run saw one go in about a minute.
CATALOG_REMOVAL_SECONDS = 180


def _missing(exc: Exception) -> bool:
    status = getattr(getattr(exc, "response", None), "status_code", None)
    return status == 404 or "not found" in str(exc).lower()


def _dashboard_datasets(title: str) -> str:
    """What starts the name of each dataset a dashboard program creates for the dashboard `title` alone.

    hops-superset's dashboard program, and the analytics references that follow it, name the dataset of a metric query `<title as a slug>_<digest of the title>__<query>`.
    """
    slug = re.sub(r"[^a-z0-9]+", "_", title.lower()).strip("_")
    return f"{slug}_{hashlib.sha256(title.encode()).hexdigest()[:8]}__"


def _current_id(kind: str, item: Any) -> int | None:
    """The id of `item`, the `kind` found by its name, as `hops <kind> info` shows it: an app's is its job's."""
    if kind == "app":
        from hopsworks.cli.commands.app import _app_job_id

        return _app_job_id(item)
    return getattr(item, "id", None)


def _recorded(asset: Asset, found: list) -> tuple[list, str | None]:
    """The items of `found`, what now has `asset`'s name, that have the id `asset` records, and why the asset is kept when none has.

    An asset without a recorded id takes every item.
    """
    if asset.id is None or not found:
        return found, None
    recorded = [item for item in found if _current_id(asset.kind, item) == asset.id]
    if recorded:
        return recorded, None
    now = ", ".join(str(_current_id(asset.kind, item)) for item in found)
    return [], (
        f"kept {asset}: the {asset.kind} of that name is now id {now}, "
        f"not the recorded {asset.id}"
    )


def _superset_datasets(api: Any) -> list[dict]:
    """Every dataset in Superset, whose list answers a page at a time."""
    found: list[dict] = []
    page = 0
    while True:
        answer = api._request("GET", f"/api/v1/dataset/?q=(page:{page},page_size:100)")
        batch = (answer or {}).get("result") or []
        found += batch
        if len(batch) < 100:
            return found
        page += 1


class Deleter:
    """Deletes assets of one project; each call returns "deleted", "gone" or why it kept the asset, or raises."""

    def __init__(
        self,
        project: Any,
        others: dict[str, dict | None] | None = None,
    ) -> None:
        self.project = project
        # Every other registered system's system.yaml, by slug; one whose code
        # this terminal cannot read is None, so only its slug protects its assets.
        self.other_slugs = tuple(others or {})
        self.claimed = claims(others or {})
        self._fs = None
        # What `matched` read for each `*` job or environment asset.
        self._resolved: dict[Asset, tuple[list, list[str]]] = {}

    @property
    def fs(self) -> Any:
        if self._fs is None:
            self._fs = self.project.get_feature_store()
        return self._fs

    def delete(self, asset: Asset) -> str:
        """Delete `asset`, stopping it first where that is needed.

        Args:
            asset: The asset.

        Returns:
            The outcome.
        """
        return getattr(self, "_" + asset.kind.replace(" ", "_"))(asset)

    def matched(self, asset: Asset) -> tuple[list[str], list[str]]:
        """Read which jobs or environments a `*` asset matches in the project now, for the plan a member confirms.

        Deleting the asset afterwards takes these and no other, so a job or environment created since stays.

        Args:
            asset: A job or environment asset whose name has a `*`.

        Returns:
            The names its delete takes, and a line for each match it keeps.
        """
        if asset.kind == "job":
            jobs = self._jobs_matching(asset)
            self._resolved[asset] = (jobs, [])
            return [job.name for job in jobs], []
        names, unproven = self._environments_matching(asset)
        self._resolved[asset] = (names, unproven)
        return list(names), list(unproven)

    def _each(self, asset: Asset, items: list) -> str:
        """Delete the items, only the one with the id `asset` records when it records one, and only those whose description names `asset.owned_by` when it is set."""
        found, replaced = _recorded(asset, [i for i in items if i is not None])
        if replaced:
            return replaced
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
        # A job's id-checked delete removes its schedule; an unschedule goes by name.
        for item in mine:
            # An app that is not running cannot be stopped.
            if asset.kind == "app":
                with contextlib.suppress(Exception):
                    item.stop()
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
            return self._jobs_named(asset)
        job = self._job_named(asset.name)
        if job is None:
            return "gone"
        _, replaced = _recorded(asset, [job])
        if replaced:
            return replaced
        monitoring = _MONITORING_JOB.match(asset.name)
        config = (
            self._monitoring_config(asset.name, *monitoring.groups())
            if monitoring
            else None
        )
        if config is not None:
            # The backend refuses to delete a feature monitoring job; deleting its
            # configuration deletes the job too. The id checked above is the job's.
            return self._each(replace(asset, id=None), [config])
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

    def _jobs_matching(self, asset: Asset) -> list:
        prefix = asset.name[:-1]
        return [
            j
            for j in self.project.get_job_api().get_jobs() or []
            if j.name.startswith(prefix)
            and j.name not in asset.excluded
            # `churn-example-v2-train` is churn-example-v2's, not churn-example's.
            and not any(
                j.name.startswith(f"{o}-")
                for o in self.other_slugs
                if o.startswith(prefix)
            )
        ]

    def _jobs_named(self, asset: Asset) -> str:
        """Delete the jobs `matched` read for the pattern, or the ones it matches now when it was not asked."""
        planned = self._resolved.get(asset)
        jobs = self._jobs_matching(asset) if planned is None else planned[0]
        outcomes = []
        for job in jobs:
            try:
                outcomes.append(self._each(Asset("job", job.name), [job]))
            except Exception as exc:
                # Deleted since it was read, or replaced by a job with another id, which stays.
                if not _missing(exc):
                    raise
        return "deleted" if "deleted" in outcomes else "gone"

    def _dashboard(self, asset: Asset) -> str:
        """Delete the charts of the Superset dashboard the system recorded that no other dashboard shows, the datasets made for it that no chart is left on, then the dashboard.

        The dashboard goes by its id, and only while it still has the recorded title: Superset gives a deleted dashboard's id to none, but a restored or reset Superset numbers again from 1.
        It goes last, so a run that fails part way finds it again and deletes what is left.
        A dataset is the dashboard's only when it is named as a dashboard program names the ones it creates (`_dashboard_datasets`): any other, such as a member's dataset of a semantic project's metrics or of a feature group, stays.
        A Superset that cannot be read raises, so the record of the dashboard's id is kept until it can.
        """
        try:
            api = self.project.get_superset_api()
            found = (api.get_dashboard(asset.id) or {}).get("result") or {}
        except Exception as exc:
            if _missing(exc):
                return "gone"
            raise
        title = found.get("dashboard_title")
        if title != asset.name:
            return f"kept {asset}: the dashboard with that id is now titled {title!r}"
        listed = api._request("GET", f"/api/v1/dashboard/{asset.id}/charts")
        for chart_id in [c.get("id") for c in (listed or {}).get("result") or []]:
            if not isinstance(chart_id, int):
                continue
            chart = (api.get_chart(chart_id) or {}).get("result") or {}
            shown = [d.get("id") for d in chart.get("dashboards") or []]
            if any(other != asset.id for other in shown):
                continue
            api.delete_chart(chart_id)
        made_for_it = _dashboard_datasets(asset.name)
        for dataset in _superset_datasets(api):
            dataset_id = dataset.get("id")
            if not str(dataset.get("table_name") or "").startswith(made_for_it):
                continue
            related = api._request(
                "GET", f"/api/v1/dataset/{dataset_id}/related_objects"
            )
            left = ((related or {}).get("charts") or {}).get("count")
            if left == 0:
                api.delete_dataset(dataset_id)
        api.delete_dashboard(asset.id)
        return "deleted"

    def _factory(self, asset: Asset) -> str:
        """Delete the project factory the system published, unless a system built with it is left."""
        from hopsworks_common.core import factory_api

        try:
            found = factory_api._get(asset.name) or {}
        except Exception as exc:
            if _missing(exc):
                return "gone"
            raise
        if found.get("builtin"):
            return f"kept {asset}: it is built in"
        if asset.owned_by and not _names(asset.owned_by).search(
            found.get("description") or ""
        ):
            return f"kept {asset}: not created by {asset.owned_by}"
        built = found.get("systems") or 0
        if built:
            return f"kept {asset}: {built} system{'' if built == 1 else 's'} built with it {'is' if built == 1 else 'are'} left"
        factory_api._delete(asset.name)
        return "deleted"

    def _model(self, asset: Asset) -> str:
        registry = self.project.get_model_registry()
        if asset.version is not None:
            return self._each(asset, [registry.get_model(asset.name, asset.version)])
        return self._each(asset, registry.get_models(asset.name) or [])

    def _feature_view(self, asset: Asset) -> str:
        try:
            if asset.version is not None:
                views = [self.fs.get_feature_view(asset.name, asset.version)]
            else:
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
        theirs: dict[tuple[str, int], str] = {}
        for g in groups:
            description = getattr(g, "description", None)
            other = group_claimant(
                self.claimed,
                self.other_slugs,
                asset.owned_by,
                g.name,
                description,
                g.version,
            )
            if other:
                why = "made it" if made_by(description) == other else "names it"
                theirs[(g.name, g.version)] = f"{other} {why}"
        outcome = self._each(
            asset, [g for g in groups if (g.name, g.version) not in theirs]
        )
        if theirs:
            outcome += "; kept " + ", ".join(
                f"{name} v{version} ({why})"
                for (name, version), why in sorted(theirs.items())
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
            layer._delete_by_id(found.id)
            return "deleted"
        marker = f"/{asset.owned_by}/semantic/"
        mine = [
            p
            for p in layer.get_projects() or []
            if fnmatch.fnmatchcase(p.name, asset.name) and marker in (p.root_path or "")
        ]
        for found in mine:
            layer._delete_by_id(found.id)
        return "deleted" if mine else "gone"

    def _mount(self, asset: Asset) -> str:
        """Delete the mounted feature group while it is the one system.yaml records by id, since a member may have replaced it under the same name and version."""
        try:
            group = self.fs.get_feature_group(asset.name, asset.version)
        except Exception as exc:
            if _missing(exc):
                return "gone"
            raise
        if group is not None:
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
        Where Trino drops a catalog only at its next restart it does not wait, and says when that is.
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
        if found is not None:
            static, restart = self._static_catalogs(trino)
            wait = 0 if static else CATALOG_REMOVAL_SECONDS
            if not self._catalog_gone(trino, asset.name, wait):
                after = (
                    "Trino here removes a catalog only when it restarts"
                    + (f", next at {restart}" if restart else "")
                    if static
                    else f"Hopsworks has not removed it after {wait} s"
                )
                raise RuntimeError(
                    f"deleted, but {after}, and its secret {secret_name} can be "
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

    def _static_catalogs(self, trino: Any) -> tuple[bool, str | None]:
        """Whether Trino loads and drops catalogs only when it restarts, and when it next does; unknown counts as not."""
        try:
            capabilities = trino.get_capabilities() or {}
        except Exception:
            return False, None
        return (
            capabilities.get("dynamicCatalogs") is False,
            capabilities.get("nextScheduledRestart"),
        )

    def _catalog_gone(self, trino: Any, name: str, wait: float) -> bool:
        deadline = time.monotonic() + wait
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
        """Delete the environment unless a job, app or deployment still runs in it: the one the project's ontology systems share, or one named after a system."""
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
        """Delete the data source unless a feature group is left on it, since Hopsworks deletes every feature group made from it with it."""
        from hopsworks_common.core import rest

        # A data source has no description to prove whose it is.
        if asset.owned_by:
            return f"kept {asset}: not created by {asset.owned_by}"
        path = rest._project_path(
            "featurestores", self.fs.id, "storageconnectors", asset.name
        )
        try:
            connector_id = (rest._send_request("GET", path) or {}).get("id")
        except Exception as exc:
            if _missing(exc):
                return "gone"
            raise
        try:
            groups = rest._send_request(
                "GET", rest._project_path("featurestores", self.fs.id, "featuregroups")
            )
        except Exception as exc:  # noqa: BLE001 - an unread list keeps the source
            return (
                f"kept {asset}: could not list the feature groups made from it: {exc}"
            )
        if not isinstance(groups, list):
            answer = groups or {}
            groups = answer.get("items")
            if groups is None:
                if answer.get("count"):
                    return f"kept {asset}: could not read the feature store's {answer['count']} feature groups"
                groups = []
        users, unread = [], []
        for group in groups:
            label = f"{group.get('name')} v{group.get('version')}"
            source = group.get("dataSource")
            # A feature group on no data source answers one without a connector.
            connector = (
                source.get("storageConnector") if isinstance(source, dict) else {}
            )
            if connector is None:
                continue
            used = connector.get("id") if isinstance(connector, dict) else None
            if not isinstance(used, int) or not isinstance(connector_id, int):
                unread.append(label)
            elif used == connector_id:
                users.append(label)
        if users:
            return f"kept {asset}: {', '.join(users)} use{'s' if len(users) == 1 else ''} it"
        if unread:
            return (
                f"kept {asset}: could not read the data source of {', '.join(unread)}"
            )
        try:
            rest._send_request("DELETE", path)
        except Exception as exc:
            if _missing(exc):
                return "gone"
            raise
        return "deleted"

    def _environment(self, asset: Asset) -> str:
        if "*" in asset.name:
            return self._environments_named(asset)
        env = self.project.get_environment_api().get_environment(asset.name)
        if env is None:
            return "gone"
        env.delete()
        return "deleted"

    def _environments_matching(self, asset: Asset) -> tuple[list[str], list[str]]:
        """The environments named `<prefix>...-env` that are the system's, and a line for each that is not shown to be.

        One is the system's when its system.yaml writes the name (`asset.named`) or the environment's description names `asset.owned_by`.
        A job that is not the system's may run in an environment of such a name, which the name alone would delete once the system's jobs are gone.
        """
        prefix = asset.name[: asset.name.index("*")]
        owner = _names(asset.owned_by) if asset.owned_by else None
        mine, unproven = [], []
        for env in self.project.get_environment_api().get_environments() or []:
            name = env.name
            if (
                not (name.startswith(prefix) and name.endswith("-env"))
                or name in asset.excluded
                # `churn-example-v2-jobs-env` is churn-example-v2's, not churn-example's.
                or any(
                    name.startswith(f"{o}-")
                    for o in self.other_slugs
                    if o.startswith(prefix)
                )
            ):
                continue
            described = owner and owner.search(getattr(env, "description", None) or "")
            if name in asset.named or described:
                mine.append(name)
            else:
                unproven.append(
                    f"kept environment {name}: system.yaml does not name it, and its "
                    f"description does not name {asset.owned_by or 'a system'}"
                )
        return mine, unproven

    def _environments_named(self, asset: Asset) -> str:
        """Delete the environments `matched` read for the pattern, or the ones it matches now when it was not asked, that nothing runs in.

        One still in use, or not shown to be the system's, is kept, and said so.
        """
        planned = self._resolved.get(asset)
        names, unproven = (
            self._environments_matching(asset) if planned is None else planned
        )
        outcomes = [
            self._shared_environment(Asset("environment", name)) for name in names
        ]
        kept = [*unproven, *(o for o in outcomes if o.startswith("kept "))]
        if kept:
            return "; ".join(kept)
        return "deleted" if outcomes else "gone"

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
        """Delete the directory, but with `keep_roots` the root of every semantic project still registered and the directories that lead to it, and nothing when the directory lies inside such a root."""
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

        return _delete_around(asset.name, roots, listing, datasets.remove)


def _held(path: str, roots: dict[str, str]) -> str | None:
    """Why `path` stays whole, when it is one of `roots` or lies inside one."""
    for root in sorted(roots, key=len, reverse=True):
        if path == root:
            return f"it is the root of semantic project {roots[root]}"
        if path.startswith(f"{root}/"):
            return f"it is inside {root}, the root of semantic project {roots[root]}"
    return None


def _delete_around(
    path: str,
    roots: dict[str, str],
    children: Callable[[str], list[str]],
    remove: Callable[[str], None],
) -> str:
    """Remove `path` but the roots of `roots` below it and the directories that lead to them; `children` lists every path in a directory, in full before any is removed."""
    below = {root: name for root, name in roots.items() if root.startswith(f"{path}/")}
    if not below:
        remove(path)
        return "deleted"

    def around(directory: str) -> None:
        for child in children(directory):
            if child in below:
                continue
            if any(root.startswith(f"{child}/") for root in below):
                around(child)
            else:
                remove(child)

    around(path)
    return "deleted all but " + ", ".join(
        f"{root} (semantic project {name})" for root, name in sorted(below.items())
    )


def authored_definitions(project: Any, asset: Asset, system: str) -> list[str]:
    """The files under the recorded semantic project's root that neither the factory nor compile nor a confirmed draft wrote, which members wrote themselves.

    Deleting the system deletes them with the root, so the delete lists them before it asks.
    A saved query counts as compile's only when its first line names `system`; a file deleted between the listing and its read is left out.

    Args:
        project: The project.
        asset: A semantic project recorded by id.
        system: The slug of the ontology system being deleted.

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

    mark = _SAVED_MARK.format(system)

    def generated(path: str) -> bool | None:
        """Whether compile wrote `path`; None when the file is gone."""
        if path in _GENERATED or path.startswith(_DRAFTED):
            return True
        if not path.startswith(_SAVED):
            return False
        try:
            content = found.read_file(path).content
        except SemanticLayerException as exc:
            if exc.status_code == 404:
                return None
            raise
        return mark in (content or "").split("\n", 1)[0]

    paths = (str(f.get("path")) for f in (files or {}).get("files") or [])
    return sorted(path for path in paths if generated(path) is False)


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
    return host, owner, name


def _folded(identity: tuple[str, str, str]) -> tuple[str, ...]:
    return tuple(part.lower() for part in identity)


def same_repository(
    left: tuple[str, str, str] | None, right: tuple[str, str, str] | None
) -> bool:
    """Whether two parsed remotes name the same repository.

    github.com ignores the case of owner and repository names; another host, such as a self-hosted Git server, may not.

    Args:
        left: A remote as `git_repository` parses it.
        right: Another remote as `git_repository` parses it.

    Returns:
        Whether they are the same repository.
    """
    if left is None or right is None:
        return False
    if left[0] == "github.com":
        return _folded(left) == _folded(right)
    return left == right


def may_be_same_repository(
    left: tuple[str, str, str] | None, right: tuple[str, str, str] | None
) -> bool:
    """Whether two parsed remotes may name the same repository, as on a host that ignores case, such as GitHub Enterprise Server.

    For keeping what another system may use.

    Args:
        left: A remote as `git_repository` parses it.
        right: Another remote as `git_repository` parses it.

    Returns:
        Whether they may be the same repository.
    """
    return left is not None and right is not None and _folded(left) == _folded(right)


def _gh_hosts_file() -> Path:
    """Return the host configuration path used by the GitHub CLI."""
    if directory := os.environ.get("GH_CONFIG_DIR"):
        return Path(directory) / "hosts.yml"
    if directory := os.environ.get("XDG_CONFIG_HOME"):
        return Path(directory) / "gh" / "hosts.yml"
    if os.name == "nt" and (directory := os.environ.get("APPDATA")):
        return Path(directory) / "GitHub CLI" / "hosts.yml"
    return Path.home() / ".config" / "gh" / "hosts.yml"


def _github_host(host: str, *, check_account: bool = False) -> bool:
    """Verify a remote's exact HTTPS authority before using GitHub authentication."""
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]*(?::[0-9]+)?", host):
        return False
    if host == "github.com" or host == os.environ.get("GH_HOST", "").lower():
        return True

    import yaml

    path = _gh_hosts_file()
    if path.is_absolute():
        try:
            hosts = yaml.safe_load(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, yaml.YAMLError):
            hosts = None
        if isinstance(hosts, dict) and any(
            isinstance(name, str) and name.lower() == host for name in hosts
        ):
            return True

    if check_account:
        from hopsworks.cli.commands.git import find_provider

        return bool(find_provider("GitHub", host))
    return False


def _github(host: str, method: str, route: str) -> tuple[int, Any]:
    """Call the GitHub API on `host` through `gh` when it is logged in, else with a stored token.

    A token in the environment is the cluster's GitHub host's: it is used, by `gh` or
    here, only when `host` is that host.
    """
    from hopsworks.cli import github_host

    host = host.lower()
    if not _github_host(host, check_account=True):
        raise RuntimeError(
            f"{host} is not a configured GitHub host. For GitHub Enterprise, "
            "set GH_HOST or register the GitHub host in Account Settings."
        )
    ambient = host == github_host.host()
    if shutil.which("gh"):
        env = dict(os.environ)
        if not ambient:
            for name in ("GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN"):
                env.pop(name, None)
        done = subprocess.run(
            ["gh", "api", "--hostname", host, "-X", method, "-i", route],
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            check=False,
            env=env,
        )
        # Text mode has already turned the header block's CRLFs into LFs.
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


_GIT_TIMEOUT_SECONDS = 120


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
        if host and shutil.which("gh") and _github_host(host)
        else []
    )
    command = ["git", *helper, *args]
    try:
        return subprocess.run(
            command,
            cwd=directory if directory and directory.is_dir() else None,
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=_GIT_TIMEOUT_SECONDS,
            check=False,
            env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
        )
    except subprocess.TimeoutExpired:
        # Fail as git does, so each caller reports it as it reports git's own errors.
        return subprocess.CompletedProcess(
            command,
            returncode=1,
            stdout="",
            stderr=f"git did not finish within {_GIT_TIMEOUT_SECONDS} seconds",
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
        if may_be_same_repository(git_repository(str(record.get("url") or "")), found):
            branches.add(record.get("branch") or None)
        elif may_be_same_repository(git_repository(origin), found):
            branches.add(None)
    return branches


def _remote_for(doc: dict, found: tuple[str, str, str], directory: Path | None) -> str:
    """The remote of the repository `found`: the directory's origin, unless it names another repository, such as a fork."""
    remote = ""
    if directory is not None:
        remote = _git(directory, "remote", "get-url", "origin").stdout.strip()
    # Git resolves an origin this parser does not understand, so it is used as is.
    if remote:
        parsed = git_repository(remote)
        if parsed is None or same_repository(parsed, found):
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
    # Whole-repository deletion requires the exact spelling Factory generates.
    alone = re.fullmatch(
        rf"hops-{re.escape(slug)}(-{re.escape(project)}(-\d+)?)?", name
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
        # An origin this parser cannot read, such as a local mirror, may lack branches the recorded repository holds, so that repository decides.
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


def delete_code(
    directory: Path | None,
    location: str | None = None,
    roots: dict[str, str] | None = None,
) -> str:
    """Delete the system's code directory, its git work tree included, but the roots of `roots` in it and the directories that lead to them.

    The system.yaml, the git work tree and the build lease go last, once nothing else is left, and system.yaml is written back when one of them fails, so the delete can be run again.
    A directory that is or lies inside one of `roots` stays whole.
    One that keeps a root below it keeps its system.yaml, which a retry reads while the registry entry stays and `delete_spec` deletes after it, and the build lease, which goes when the delete gives it up.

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
    if roots and where.startswith("/Projects/"):
        path = ontology_api._project_relative(where)
        held = _held(path, roots)
        if held:
            return f"kept {path}: {held}"
        if any(root.startswith(f"{path}/") for root in roots):
            return _delete_beside_roots(directory, path, roots)
    # A removal that fails part way must leave the ownership record and, in a
    # checkout, the git remote that identifies the system, so it can be repeated,
    # and the build lease, so no build starts writing into the directory meanwhile.
    # Those go last, once nothing else is left, and system.yaml is written back if a last step fails.
    last = [".git", "system.yaml", system_doc.LEASE]
    spec = directory / "system.yaml"
    recorded = spec.read_bytes()
    mode = spec.stat().st_mode & 0o777
    try:
        for child in list(directory.iterdir()):
            if child.name not in last:
                _remove(child)
        left = sorted({child.name for child in directory.iterdir()} - set(last))
        if left:
            raise OSError(
                errno.ENOTEMPTY,
                f"{directory} holds {', '.join(left)}, written while it was deleted",
            )
        for name in last:
            _remove(directory / name)
        directory.rmdir()
    except OSError:
        if directory.is_dir() and not spec.exists():
            fd = os.open(spec, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode)
            with os.fdopen(fd, "wb") as document:
                document.write(recorded)
        raise
    return "deleted"


def _delete_beside_roots(directory: Path, path: str, roots: dict[str, str]) -> str:
    """Delete the code directory `directory`, at `path` in the project, but the roots of `roots` below it with the directories that lead to them, its system.yaml and the build lease."""
    kept = {f"{path}/system.yaml", f"{path}/{system_doc.LEASE}"}

    def local(inner: str) -> Path:
        return directory / inner[len(path) + 1 :]

    return _delete_around(
        path,
        roots,
        lambda inner: [
            f"{inner}/{child.name}"
            for child in local(inner).iterdir()
            if f"{inner}/{child.name}" not in kept
        ],
        lambda inner: _remove(local(inner)),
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


def _remove(path: Path) -> None:
    """Delete a file, link or directory tree, if it is there."""
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path)
    else:
        with contextlib.suppress(FileNotFoundError):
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
