"""Factory definitions (apiVersion hopsworks.ai/factory/v1): reading, checking, and what a factory writes.

The rules match hopsworks-ee's FactoryDefinitions, which checks every definition the cluster
stores; `hops factory validate` runs them here, without a cluster.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

import yaml


if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path


API_VERSION = "hopsworks.ai/factory/v1"
# Bytes of UTF-8, the size of the cluster's column for a definition.
MAX_LENGTH = 29000
# What the Factory page filters its cards by, tools as tags and programming languages as languages: a few short
# labels each.
MAX_TAGS = 8
MAX_TAG_LENGTH = 32
# The built-in factories; a project factory cannot take their names.
BUILTINS = (
    "ml-batch",
    "ml-realtime",
    "ml-streaming",
    "ml-agent",
    "ml-finetune",
    "ml-rag",
    "analytics-bronze",
    "analytics-silver",
    "analytics-gold",
    "analytics-pipeline",
    "analytics-ingestion",
    "analytics-semantic",
    "analytics-dashboard",
    "ontology",
    "custom-factory",
)
# The builds a factory can hand its answers to instead of writing its own instructions.
BUILTIN_BUILDS = (
    "mlsystem",
    "analytics-bronze",
    "analytics-silver",
    "analytics-gold",
    "analytics-semantic",
)
FIELD_TYPES = (
    "slug",
    "text",
    "textarea",
    "number",
    "boolean",
    "choice",
    "multichoice",
    "feature_group",
    "feature_groups",
    "list",
    "account_env",
    "secrets",
    "datetime",
    "directories",
    "entry",
    "repository",
    "files",
    "semantic_project",
    "llm",
)
# The sources of a model of the project's LLM gateway an llm field can pick; DEFAULT follows the project default.
LLM_SOURCES = ("PROJECT", "SHARED", "EXTERNAL")
NAME = re.compile(r"^[a-z][a-z0-9-]{0,62}$")
ID = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
SLUG = re.compile(r"^[a-z][a-z0-9-]*$")
PATH = re.compile(r"^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)*$")
ENV = re.compile(r"^[A-Z][A-Z0-9_]{0,62}$")
# A semantic project's name, as the semantic layer takes it.
SEMANTIC_NAME = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
# The longest include or exclude pattern of a files item, in characters (code points),
# and the control characters (Unicode category Cc) none may hold, as hopsworks-ee's Glob refuses them.
MAX_PATTERN = 200
CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")
# What the ontology app's guard (auto_ontology/documents/guard.py) and hopsworks-ee's ProjectFiles refuse in a files
# item's path: `:` starts a scheme or a shared dataset's alias, `%` an encoded character.
REFUSED_IN_PATH = re.compile(r"[:%\\\x00-\x1f\x7f-\x9f]")
# The extensions of the formats the ontology's documents job reads, hopsworks-ee's ProjectFiles.READ.
READ_EXTENSIONS = ("pdf", "docx", "xlsx", "pptx", "md", "markdown", "txt")
# Blocks of system.yaml a phase cannot be named after.
RESERVED_PHASES = ("system", "factory", "schema_version")
# What a definition's `requires` can name: its systems start only where the cluster has it.
PLATFORM_INTELLIGENCE = "platform_intelligence"
REQUIREMENTS = (PLATFORM_INTELLIGENCE,)
# The only `default_from` of a choice field: the Hopsworks form preselects the first of the browser's
# languages that is one of its options; `hops factory run` has no browser and takes the field's default.
BROWSER_LANGUAGE = "browser_language"


class _UniqueKeyLoader(yaml.SafeLoader):
    """A safe loader that refuses a key given twice, as the backend's does."""


def _mapping(loader: _UniqueKeyLoader, node: yaml.MappingNode, deep: bool = False):
    keys = set()
    for key_node, _ in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in keys:
            raise yaml.constructor.ConstructorError(
                None, None, f"duplicate key {key!r}", key_node.start_mark
            )
        keys.add(key)
    return loader.construct_mapping(node, deep)


_UniqueKeyLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _mapping
)


def parse(text: str) -> dict:
    """The definition as a dict; raises ValueError when it is empty, too long, not YAML, or not a mapping.

    Args:
        text: The definition's YAML.

    Returns:
        The definition.
    """
    if not text or not text.strip():
        raise ValueError("The definition is empty.")
    size = len(text.encode("utf-8"))
    if size > MAX_LENGTH:
        raise ValueError(f"The definition is {size} bytes; the limit is {MAX_LENGTH}.")
    try:
        doc = yaml.load(text, Loader=_UniqueKeyLoader)  # noqa: S506 - a SafeLoader subclass
    except yaml.YAMLError as exc:
        raise ValueError(f"The definition is not valid YAML: {exc}") from exc
    if not isinstance(doc, dict):
        raise ValueError("The definition must be a YAML mapping.")
    if _cyclic(doc, set()):
        raise ValueError("The definition must not contain itself through an alias.")
    return doc


def _cyclic(node: Any, path: set[int]) -> bool:
    # An alias inside its own anchor yields a collection that contains itself, which no JSON can carry.
    if not isinstance(node, (dict, list)):
        return False
    if id(node) in path:
        return True
    path.add(id(node))
    children = node.values() if isinstance(node, dict) else node
    found = any(_cyclic(child, path) for child in children)
    path.discard(id(node))
    return found


def problems(doc: dict) -> list[str]:
    """What is wrong with a parsed definition, one line each; empty when it is valid.

    Args:
        doc: The parsed definition.

    Returns:
        The problems.
    """
    found: list[str] = []
    if doc.get("apiVersion") != API_VERSION:
        found.append(f"apiVersion must be {API_VERSION}.")
    if doc.get("kind") != "Factory":
        found.append("kind must be Factory.")
    if not isinstance(doc.get("name"), str) or not NAME.match(doc["name"]):
        found.append(
            "name must be lowercase letters, digits and hyphens, starting with a letter, at most 63."
        )
    title = doc.get("title")
    if not _text(title) or len(title) > 255:
        found.append("title must be text of at most 255 characters.")
    if "description" in doc and not isinstance(doc["description"], str):
        found.append("description must be text.")
    _check_tags(doc.get("tags"), "tags", found)
    _check_tags(doc.get("languages"), "languages", found)
    if "chat" in doc and not isinstance(doc["chat"], str):
        found.append(
            "chat must be text: what the requirements chat asks about, in prose."
        )
    requires = doc.get("requires")
    if requires is not None and (
        not isinstance(requires, list) or any(r not in REQUIREMENTS for r in requires)
    ):
        found.append(
            "requires must be a list of what the factory needs of the cluster: "
            + ", ".join(REQUIREMENTS)
            + "."
        )
    ids = _check_form(doc.get("form"), "form", False, found)
    _check_phases(doc.get("phases"), found)
    _check_build(doc.get("build"), found)
    _check_list(doc.get("list"), found)
    _check_presets(doc.get("presets"), ids, found)
    _check_changes(doc.get("changes"), found)
    return found


def text_problems(text: str) -> list[str]:
    """The problems of YAML text, including a parse failure.

    Args:
        text: The definition's YAML.

    Returns:
        The problems.
    """
    try:
        return problems(parse(text))
    except ValueError as exc:
        return [str(exc)]


def fields(doc: dict) -> list[dict]:
    """Every top-level field of the create form, in order.

    Args:
        doc: The parsed definition.

    Returns:
        The fields.
    """
    return form_fields(doc.get("form"))


def form_fields(form: Any) -> list[dict]:
    """Every top-level field of a form, the create form or a change's, in order.

    A part of the wrong shape, such as `fields` that is not a list or a field that is not a mapping, holds none, so a definition not yet checked can be read.

    Args:
        form: The form.

    Returns:
        The fields.
    """
    sections = (form if isinstance(form, dict) else {}).get("sections")
    return [
        f
        for s in (sections if isinstance(sections, list) else [])
        if isinstance(s, dict) and isinstance(s.get("fields"), list)
        for f in s["fields"]
        if isinstance(f, dict)
    ]


def _check_form(form: Any, path: str, change: bool, found: list[str]) -> set[str]:
    """Check a form: the create form, which names the system with a slug field, or a change's, which may pick entries of system.yaml."""
    sections = form.get("sections") if isinstance(form, dict) else None
    ids: set[str] = set()
    if not isinstance(sections, list) or not sections:
        found.append(f"{path}.sections must be a non-empty list.")
        return ids
    section_ids: set[str] = set()
    keys: set[str] = set()
    choices = _choice_options(form)
    slug = False
    for s, section in enumerate(sections):
        where = f"{path}.sections[{s}]"
        if not isinstance(section, dict):
            found.append(f"{where} must be a mapping.")
            continue
        sid = section.get("id")
        if not isinstance(sid, str) or not ID.match(sid) or sid in section_ids:
            found.append(f"{where}.id must be a unique lowercase identifier.")
        else:
            section_ids.add(sid)
        if not _text(section.get("title")):
            found.append(f"{where}.title is required.")
        if "collapsed" in section and not isinstance(section["collapsed"], bool):
            found.append(f"{where}.collapsed must be true or false.")
        slug |= _check_fields(
            section.get("fields"),
            f"{where}.fields",
            ids,
            keys,
            choices,
            True,
            change,
            found,
        )
    if not slug and not change:
        found.append(
            "The form needs a field of type slug, which names the system's directory."
        )
    return ids


def _choice_options(form: Any) -> dict[str, list]:
    """The option values of each top-level choice field of a form, by field id: what a `required_when` can name."""
    return {
        f["id"]: [_option_value(o) for o in f["options"]]
        for f in form_fields(form)
        if isinstance(f.get("id"), str)
        and f.get("type") == "choice"
        and isinstance(f.get("options"), list)
    }


def _check_fields(
    items: Any,
    where: str,
    earlier: set[str],
    keys: set[str],
    choices: dict[str, list],
    top: bool,
    change: bool,
    found: list[str],
) -> bool:
    if not isinstance(items, list) or not items:
        found.append(f"{where} must be a non-empty list.")
        return False
    slug = False
    for f, field in enumerate(items):
        slug |= _check_field(
            field, f"{where}[{f}]", earlier, keys, choices, top, change, found
        )
    return slug


def _check_field(
    field: Any,
    where: str,
    earlier: set[str],
    keys: set[str],
    choices: dict[str, list],
    top: bool,
    change: bool,
    found: list[str],
) -> bool:
    if not isinstance(field, dict):
        found.append(f"{where} must be a mapping.")
        return False
    fid, kind = field.get("id"), field.get("type")
    if not isinstance(fid, str) or not ID.match(fid) or fid in earlier:
        found.append(f"{where}.id must be a unique lowercase identifier.")
    if kind not in FIELD_TYPES:
        found.append(f"{where}.type must be one of {', '.join(sorted(FIELD_TYPES))}.")
    if not _text(field.get("label")):
        found.append(f"{where}.label is required.")
    if "required" in field and not isinstance(field["required"], bool):
        found.append(f"{where}.required must be true or false.")
    key = field.get("key")
    if key is not None:
        if not isinstance(key, str) or not PATH.match(key):
            found.append(f"{where}.key must be a dotted path of lowercase identifiers.")
        elif key in keys:
            found.append(f"{where}.key {key} is used by another field.")
        else:
            keys.add(key)
    elif isinstance(fid, str):
        if fid in keys:
            found.append(f"{where}.id {fid} is used as another field's key.")
        keys.add(fid)
    if kind in ("choice", "multichoice", "files"):
        options = field.get("options")
        if (
            not isinstance(options, list)
            or not options
            or not all(_option_value(o) for o in options)
        ):
            found.append(
                f"{where}.options must be a non-empty list of text or of {{value, label}}."
            )
    if "default_from" in field:
        if kind != "choice":
            found.append(f"{where}.default_from is only for a choice field.")
        elif field["default_from"] != BROWSER_LANGUAGE:
            found.append(f"{where}.default_from must be {BROWSER_LANGUAGE}.")
    for bound in ("min", "max", "min_items", "max_items"):
        if bound in field and (
            isinstance(field[bound], bool) or not isinstance(field[bound], (int, float))
        ):
            found.append(f"{where}.{bound} must be a number.")
    if kind == "account_env":
        if not isinstance(field.get("env"), str) or not ENV.match(field["env"]):
            found.append(f"{where}.env must name an environment variable in capitals.")
        if not top:
            found.append(f"{where} cannot be an account_env inside a list.")
        if "secret" in field and not isinstance(field["secret"], bool):
            found.append(f"{where}.secret must be true or false.")
    if kind in ("secrets", "files", "semantic_project", "llm") and not top:
        found.append(f"{where} cannot be a {kind} inside a list.")
    if kind == "entry":
        if not change or not top:
            found.append(
                f"{where} cannot be an entry outside the top level of a change's form."
            )
        if not isinstance(field.get("from"), str) or not PATH.match(field["from"]):
            found.append(f"{where}.from must be a dotted path into system.yaml.")
        for name in ("value", "show"):
            if name in field and (
                not isinstance(field[name], str) or not ID.match(field[name])
            ):
                found.append(f"{where}.{name} must be a key of the entries.")
        if "fill" in field and not isinstance(field["fill"], bool):
            found.append(f"{where}.fill must be true or false.")
    if "when" in field:
        found.append(
            f"{where}.when is not supported: a factory's form has no conditions; put optional questions in a collapsed section."
        )
    if "required_when" in field:
        _check_required_when(
            field["required_when"], f"{where}.required_when", choices, top, found
        )
    if "sources" in field:
        sources = field["sources"]
        if kind != "llm":
            found.append(f"{where}.sources is only for an llm field.")
        elif (
            not isinstance(sources, list)
            or not sources
            or not all(isinstance(s, str) and s in LLM_SOURCES for s in sources)
            or len(set(sources)) != len(sources)
        ):
            found.append(
                f"{where}.sources must be a non-empty list of {', '.join(LLM_SOURCES)}, each at most once."
            )
    if kind == "list":
        _check_fields(
            field.get("fields"),
            f"{where}.fields",
            set(),
            set(),
            choices,
            False,
            change,
            found,
        )
    if isinstance(fid, str):
        earlier.add(fid)
    return top and kind == "slug"


def _check_required_when(
    condition: Any, where: str, choices: dict[str, list], top: bool, found: list[str]
) -> None:
    """Check a field's `required_when: {field, equals}`: required while the form's choice field `field` is answered `equals`, one of its option values."""
    if not top:
        found.append(f"{where} is not supported inside a list.")
        return
    if not isinstance(condition, dict) or set(condition) != {"field", "equals"}:
        found.append(
            f"{where} must be {{field, equals}}: a choice field of the form and one of its option values."
        )
        return
    ref = condition["field"]
    options = choices.get(ref) if isinstance(ref, str) else None
    if options is None:
        found.append(f"{where}.field must be the id of a choice field of the form.")
    elif condition["equals"] not in options:
        found.append(f"{where}.equals must be one of {ref}'s option values.")


def _check_phases(phases: Any, found: list[str]) -> None:
    if not isinstance(phases, list) or not phases:
        found.append("phases must be a non-empty list.")
        return
    keys: set[str] = set()
    for p, phase in enumerate(phases):
        phase = phase if isinstance(phase, dict) else {}
        key = phase.get("key")
        if not isinstance(key, str) or not ID.match(key) or key in keys:
            found.append(f"phases[{p}].key must be a unique lowercase identifier.")
        elif key in RESERVED_PHASES:
            found.append(f"phases[{p}].key cannot be {key}, a block of system.yaml.")
        else:
            keys.add(key)
        if not _text(phase.get("label")):
            found.append(f"phases[{p}].label is required.")
        if "minutes" in phase and (
            isinstance(phase["minutes"], bool)
            or not isinstance(phase["minutes"], (int, float))
        ):
            found.append(f"phases[{p}].minutes must be a number.")


def _check_build(build: Any, found: list[str]) -> None:
    if not isinstance(build, dict):
        found.append("build is required: builtin or instructions.")
        return
    builtin = build.get("builtin")
    if builtin is not None and builtin not in BUILTIN_BUILDS:
        found.append(
            f"build.builtin must be one of {', '.join(sorted(BUILTIN_BUILDS))}."
        )
    if builtin is None and not _text(build.get("instructions")):
        found.append("build.instructions is required when build.builtin is not set.")
    if "instructions" in build and not isinstance(build["instructions"], str):
        found.append("build.instructions must be text.")
    if "answers" in build and not isinstance(build["answers"], dict):
        found.append(
            "build.answers must be a mapping of the answers every system gets."
        )
    skills = build.get("skills")
    if skills is not None and (
        not isinstance(skills, list)
        or not all(isinstance(s, str) and NAME.match(s) for s in skills)
    ):
        found.append("build.skills must be a list of skill names.")


def _check_list(listing: Any, found: list[str]) -> None:
    if listing is None:
        return
    columns = listing.get("columns") if isinstance(listing, dict) else None
    if not isinstance(columns, list):
        found.append("list.columns must be a list.")
        return
    for c, column in enumerate(columns):
        column = column if isinstance(column, dict) else {}
        if (
            not _text(column.get("label"))
            or not isinstance(column.get("from"), str)
            or not PATH.match(column["from"])
        ):
            found.append(f"list.columns[{c}] needs a label and a dotted path in from.")


def _check_presets(presets: Any, ids: set[str], found: list[str]) -> None:
    if presets is None:
        return
    if not isinstance(presets, list):
        found.append("presets must be a list.")
        return
    seen: set[str] = set()
    for p, preset in enumerate(presets):
        where = f"presets[{p}]"
        preset = preset if isinstance(preset, dict) else {}
        pid = preset.get("id")
        if not isinstance(pid, str) or not NAME.match(pid) or pid in seen:
            found.append(f"{where}.id must be a unique lowercase name.")
        else:
            seen.add(pid)
        if not _text(preset.get("label")):
            found.append(f"{where}.label is required.")
        _check_tags(preset.get("tags"), f"{where}.tags", found)
        _check_tags(preset.get("languages"), f"{where}.languages", found)
        answers = preset.get("answers")
        if not isinstance(answers, dict):
            found.append(f"{where}.answers must be a mapping of field ids to answers.")
            continue
        found.extend(
            f"{where}.answers names {fid}, which is not a field of the form."
            for fid in answers
            if fid not in ids
        )


def _check_tags(tags: Any, where: str, found: list[str]) -> None:
    if tags is None:
        return
    if (
        not isinstance(tags, list)
        or len(tags) > MAX_TAGS
        # The cluster counts UTF-16 code units, two for a character outside the basic plane.
        or any(
            not _text(tag) or len(tag.encode("utf-16-le")) // 2 > MAX_TAG_LENGTH
            for tag in tags
        )
    ):
        found.append(
            f"{where} must be a list of at most {MAX_TAGS} labels of at most {MAX_TAG_LENGTH} characters each."
        )


def _check_changes(changes: Any, found: list[str]) -> None:
    if changes is None:
        return
    if not isinstance(changes, list):
        found.append("changes must be a list.")
        return
    seen: set[str] = set()
    for c, change in enumerate(changes):
        where = f"changes[{c}]"
        if not isinstance(change, dict):
            found.append(f"{where} must be a mapping.")
            continue
        cid = change.get("id")
        if not isinstance(cid, str) or not NAME.match(cid) or cid in seen:
            found.append(f"{where}.id must be a unique lowercase name.")
        else:
            seen.add(cid)
        if not _text(change.get("label")):
            found.append(f"{where}.label is required.")
        if "description" in change and not isinstance(change["description"], str):
            found.append(f"{where}.description must be text.")
        if not _text(change.get("instructions")):
            found.append(
                f"{where}.instructions are required: what the build does with it."
            )
        _check_form(change.get("form"), f"{where}.form", True, found)


def _option_value(option: Any) -> str | None:
    # An unquoted comma in a flow mapping's label makes extra keys and cuts the label.
    if isinstance(option, dict) and not set(option) <= {"value", "label"}:
        return None
    value = option.get("value") if isinstance(option, dict) else option
    return value if _text(value) else None


def _text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


# region Answers


def value_at(answers: dict, path: str) -> Any:
    """The answer at a dotted path of the answers a form sent.

    Args:
        answers: The answers.
        path: The dotted path.

    Returns:
        The answer, None when there is none.
    """
    node: Any = answers
    for part in path.split("."):
        node = node.get(part) if isinstance(node, dict) else None
    return node


# A git repository a system's code goes to: https://host/owner/name(.git), ssh://..., or git@host:owner/name.
REPO_URL = re.compile(r"^(https://[^\s/]+/\S+|ssh://\S+|git@[^\s:]+:\S+)$")
REPO_PROVIDERS = ("github", "gitlab", "bitbucket")


def repo_host(url: str) -> str:
    """The host of a repository URL, lower case.

    Args:
        url: The repository URL.

    Returns:
        The host.
    """
    return (
        re.sub(r"^(https?://|ssh://)?([^@/]*@)?", "", url)
        .split("/")[0]
        .split(":")[0]
        .lower()
    )


def repo_provider(url: str) -> str:
    """The git host a repository URL is on: github, gitlab, bitbucket, or git for any other.

    GitHub is github.com, the cluster's GitHub host, a `<tenant>.ghe.com` tenant, or a host named after GitHub.

    Args:
        url: The repository URL.

    Returns:
        The provider.
    """
    from hopsworks.cli import github_host

    host = repo_host(url)
    if github_host.is_github(host):
        return "github"
    return next((name for name in REPO_PROVIDERS if name in host), "git")


# A password or a token-shaped user; a bare username, as Bitbucket's clone URLs give,
# is not a credential, except on GitHub (has_credential).
CREDENTIAL_URL = re.compile(
    r"^https?://(?:[^/@\s]*:[^/@\s]*@"
    r"|(?:gh[pousr]_|github_pat_|glpat-|x-access-token|x-token-auth|oauth2)[^/@\s]*@)",
    re.IGNORECASE,
)


def has_credential(url: str) -> bool:
    """Whether an HTTPS repository URL carries a credential: a password, a token-shaped user, or any user on GitHub, whose HTTPS URLs never carry one.

    Args:
        url: The repository URL.

    Returns:
        Whether it does.
    """
    if CREDENTIAL_URL.match(url):
        return True
    return bool(
        re.match(r"^https?://[^/@\s]+@", url) and repo_provider(url) == "github"
    )


# A GitHub login, or the user name a Git provider credential was saved under.
ACCOUNT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._@+-]{0,99}$")


def repository_problems(value: Any, label: str) -> list[str]:
    """What is wrong with a repository answer, {create: true}, {create: false, url} or {create: false, local: true}.

    Args:
        value: The answer.
        label: The question, for the messages.

    Returns:
        The problems.
    """
    if not isinstance(value, dict) or not isinstance(value.get("create", True), bool):
        return [f"{label} must say whether to create a new GitHub repository."]
    if value.get("create", True) or value.get("local") is True:
        return []
    url = str(value.get("url") or "").strip()
    if not url:
        return [
            f"{label} is unchecked: give the URL of the repository to store the code in, or keep the code in Hopsworks only."
        ]
    if has_credential(url):
        return [
            f"{label}: the URL must not carry a password or token; the build pushes with the terminal's git login."
        ]
    if not REPO_URL.match(url):
        return [
            f"{url} is not a git repository URL (https://host/owner/name or git@host:owner/name)."
        ]
    return []


def repo_record(value: Any) -> dict:
    """What system.yaml records for a repository answer: url new for one the build creates, local for code kept in Hopsworks only, else url and provider.

    A new repository's answer may name the GitHub `account` the Factory showed the user who asked for it:
    the user name of the `gh` login or of the Account settings Git provider credential.
    It is recorded, so the build creates the repository under that account alone; one that is no user name is dropped.

    Args:
        value: The answer.

    Returns:
        The record.
    """
    if isinstance(value, str):
        return {"url": value}
    if not isinstance(value, dict) or value.get("create", True):
        record = {"url": "new", "provider": "github"}
        account = value.get("account") if isinstance(value, dict) else None
        if isinstance(account, str) and ACCOUNT.match(account):
            record["account"] = account
        return record
    if value.get("local") is True:
        return {"url": "local", "provider": "local"}
    url = str(value["url"]).strip()
    return {"url": url, "provider": repo_provider(url)}


def secrets_problems(value: Any, label: str) -> list[str]:
    """What is wrong with a secrets answer, the names of the account variables holding the secrets.

    The values are saved in the account before the answers are written, so an
    answer carrying anything but names is refused: it would put a secret in system.yaml.

    Args:
        value: The answer.
        label: The question, for the messages.

    Returns:
        The problems.
    """
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        return [
            f"{label} must be a list of account variable names; the values are saved in your account, never in the answers."
        ]
    return [
        f"{label}: {name!r} is not an environment variable name (capitals, digits and underscores, starting with a letter)."
        for name in value
        if not ENV.match(name)
    ]


def file_kind(item: dict) -> str | None:
    """The kind of an item of a files answer: its `kind`, or, in the shape before files fields, its `kinds` list, where glossary and guide together are `both`.

    Args:
        item: The item.

    Returns:
        The kind, None when the item names none or names several that are not glossary and guide.
    """
    if isinstance(item.get("kind"), str):
        return item["kind"]
    kinds = item.get("kinds")
    if not isinstance(kinds, list) or not all(isinstance(k, str) for k in kinds):
        return None
    if set(kinds) == {"glossary", "guide"}:
        return "both"
    return kinds[0] if len(set(kinds)) == 1 else None


def file_is_directory(item: dict) -> bool:
    """Whether an item of a files answer is a directory: its `dir`, else, as the form reads an item without one, unless its name ends in the extension of a format the documents job reads.

    So an older directory with a dot in its name, such as `orders.v2`, is a directory.

    Args:
        item: The item.

    Returns:
        Whether it is a directory.
    """
    if isinstance(item.get("dir"), bool):
        return item["dir"]
    name = str(item.get("path") or "").rstrip("/").rsplit("/", 1)[-1]
    _, dot, extension = name.rpartition(".")
    return not (dot and extension.lower() in READ_EXTENSIONS)


def file_patterns(value: Any) -> list[str] | None:
    """The shell patterns of a files item's `include` or `exclude`: a list, or, in the shape before files fields, comma-separated text.

    A list is taken as written, so an empty pattern in it, or a space or control character at either end, is checked as it is; only the comma-separated text is split and trimmed.

    Args:
        value: The answer.

    Returns:
        The patterns, empty when there are none; None when `value` is neither.
    """
    if value is None:
        return []
    if isinstance(value, str):
        return [p.strip() for p in value.split(",") if p.strip()]
    if isinstance(value, list) and all(isinstance(p, str) for p in value):
        return list(value)
    return None


def _pattern_problem(pattern: str) -> str | None:
    # hopsworks-ee's Glob.problem, rule for rule: the form, this CLI, the backend and the app refuse the same patterns.
    # A space is what str.isspace counts, a no-break space too.
    if not pattern.strip():
        return "a pattern is empty."
    if pattern[0].isspace() or pattern[-1].isspace():
        return "a pattern starts or ends with a space."
    if len(pattern) > MAX_PATTERN:
        return f"a pattern is longer than {MAX_PATTERN} characters."
    if CONTROL.search(pattern):
        return f"{CONTROL.sub('?', pattern)} holds a control character."
    if pattern.startswith("/"):
        return f"{pattern} is absolute; patterns match the path below the directory."
    if ".." in pattern.split("/"):
        return f"{pattern} leaves the directory with .."
    return None


def _entry_problem(path: str) -> str | None:
    # The ontology app's entry rules that need no system or member: its documents job fails its run on an entry it refuses.
    parts = path.split("/")
    if (
        any(part in ("", ".") for part in parts)
        or parts[0] == "Projects"
        or REFUSED_IN_PATH.search(path)
    ):
        return (
            f"{CONTROL.sub('?', path)} is not a path in the project as its datasets name it, such as Resources/handbooks,"
            " without :, %, a backslash, a control character or a . or .. part."
        )
    if path == "Users":
        return "Users holds every member's home: choose a directory in your own."
    return None


def files_problems(value: Any, kinds: list[str], label: str) -> list[str]:
    """What is wrong with a files answer: each item a path in the project with one of `kinds` or none, and a directory's patterns below it.

    A file is `{path, kind}`, with `dir: false` or no `dir`, a directory `{path, dir: true, kind, recursive, include, exclude}`; the shape before files fields, `{path, kinds, include: "a, b"}`, is read too.
    An item that names no kind is left for the system to classify from its text.
    A path the ontology app refuses to read is a problem too: `Users` itself, or one with a first part `Projects`, an empty or `.` part, a `:`, `%`, backslash or control character.

    Args:
        value: The answer.
        kinds: The field's options.
        label: The question, for the messages.

    Returns:
        The problems.
    """
    if not isinstance(value, list):
        return [f"{label} must be a list of files and directories in the project."]
    found: list[str] = []
    seen: set[str] = set()
    for item in value:
        path = item.get("path") if isinstance(item, dict) else None
        if not project_directory(path):
            found.append(f"{label}: {path or 'an item'} is not a path in the project.")
            continue
        path = path.strip("/")
        refused = _entry_problem(path)
        if refused:
            found.append(f"{label}: {refused}")
            continue
        if path in seen:
            found.append(f"{label}: {path} is chosen twice.")
        seen.add(path)
        named = item.get("kind") is not None or item.get("kinds") is not None
        if named and file_kind(item) not in kinds:
            found.append(f"{label}: choose what {path} is, {', '.join(kinds)}.")
        for flag in ("dir", "recursive"):
            if flag in item and not isinstance(item[flag], bool):
                found.append(f"{label}: {path}'s {flag} must be true or false.")
        for name in ("include", "exclude"):
            patterns = file_patterns(item.get(name))
            if patterns is None:
                found.append(f"{label}: {path}'s {name} must be a list of patterns.")
                continue
            found += [
                f"{label}: {path}: {problem}"
                for problem in map(_pattern_problem, patterns)
                if problem
            ]
    return found


def semantic_project_problems(value: Any, label: str) -> list[str]:
    """What is wrong with a semantic project answer: `{create: true}`, optionally with the new project's `name`, or `{create: false, name, id}`, one of the project's own.

    A name alone, the shape before semantic_project fields, is a new project of that name.

    Args:
        value: The answer.
        label: The question, for the messages.

    Returns:
        The problems.
    """
    if isinstance(value, str):
        value = {"create": True, "name": value.strip()}
    if not isinstance(value, dict) or not isinstance(value.get("create", True), bool):
        return [f"{label} must say whether to create a new semantic project."]
    name, ident = value.get("name"), value.get("id")
    if value.get("create", True) is False and (
        not name or isinstance(ident, bool) or not isinstance(ident, int)
    ):
        return [
            f"{label}: name one of the project's semantic projects with its id, or create a new one."
        ]
    if name and not (isinstance(name, str) and SEMANTIC_NAME.match(name)):
        return [
            f"{label}: {name} must be lowercase letters, digits and underscores, starting with a letter."
        ]
    return []


def _empty(value: Any) -> bool:
    return value is None or value == "" or value == []


def utc_instant(value: Any) -> str | None:
    """`value`, an ISO 8601 date or time, as `YYYY-MM-DDTHH:MMZ` in UTC; None when it is not one.

    A time without a zone is taken as UTC.

    Args:
        value: The answer to read, usually a string.

    Returns:
        The instant as `YYYY-MM-DDTHH:MMZ`, or None.
    """
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        moment = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if moment.tzinfo is not None:
        moment = moment.astimezone(timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%MZ")


def project_directory(value: Any) -> bool:
    """Whether `value` names a directory relative to the project root, such as `Resources/docs`.

    Args:
        value: The answer to check.

    Returns:
        True for a non-empty relative path with no `..` part.
    """
    return (
        isinstance(value, str)
        and bool(value.strip("/"))
        and not value.startswith("/")
        and ".." not in value.split("/")
    )


def is_required(field: dict, form: Any, answers: dict) -> bool:
    """Whether a field of `form` must be answered: it is `required`, or its `required_when` holds for `answers`.

    `required_when: {field, equals}` holds when the form's choice field `field` is answered `equals`, or, with no answer, defaults to it.

    Args:
        field: The field.
        form: The form the field is in.
        answers: The answers, nested by each field's key.

    Returns:
        Whether it must be answered.
    """
    if field.get("required"):
        return True
    condition = field.get("required_when")
    if not isinstance(condition, dict):
        return False
    ref = next(
        (f for f in form_fields(form) if f.get("id") == condition.get("field")), None
    )
    if ref is None:
        return False
    value = value_at(answers, ref.get("key") or ref["id"])
    return (ref.get("default") if value is None else value) == condition.get("equals")


def _field_problems(field: dict, value: Any, label: str) -> list[str]:
    kind = field["type"]
    # An llm answer is a pick or nothing: an empty string or list is not left out, but wrong.
    if value is None if kind == "llm" else _empty(value):
        return (
            [f"{label} is required."] if field.get("required") or kind == "slug" else []
        )
    options = [_option_value(o) for o in field.get("options") or []]
    if kind == "slug" and not (isinstance(value, str) and SLUG.match(value)):
        return [
            f"{label} must be lowercase letters, digits and hyphens, starting with a letter."
        ]
    if kind == "number":
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return [f"{label} must be a number."]
        if ("min" in field and value < field["min"]) or (
            "max" in field and value > field["max"]
        ):
            return [f"{label} is out of range."]
    if kind == "datetime" and utc_instant(value) is None:
        return [f"{label} must be a date or time in UTC, such as 2025-01-01T06:00Z."]
    if kind == "boolean" and not isinstance(value, bool):
        return [f"{label} must be true or false."]
    if kind == "choice" and value not in options:
        return [f"{label} must be one of {', '.join(options)}."]
    if kind == "multichoice" and not (
        isinstance(value, list) and set(value) <= set(options)
    ):
        return [f"{label} must be some of {', '.join(options)}."]
    if kind == "feature_group" and not (isinstance(value, dict) and value.get("name")):
        return [f"{label} must be a feature group."]
    if kind == "feature_groups" and not (
        isinstance(value, list)
        and all(isinstance(v, dict) and v.get("name") for v in value)
    ):
        return [f"{label} must be a list of feature groups."]
    if kind == "directories" and not (
        isinstance(value, list) and all(project_directory(v) for v in value)
    ):
        return [
            f"{label} must be a list of directories in the project, such as Resources/docs."
        ]
    if kind == "repository":
        return repository_problems(value, label)
    if kind == "llm":
        return llm_pick_problems(value, label, field.get("sources") or LLM_SOURCES)
    if kind == "secrets":
        return secrets_problems(value, label)
    if kind == "files":
        return files_problems(value, options, label)
    if kind == "semantic_project":
        return semantic_project_problems(value, label)
    if kind == "list":
        if not isinstance(value, list):
            return [f"{label} must be a list."]
        found = []
        if "min_items" in field and len(value) < field["min_items"]:
            found.append(f"{label} needs at least {field['min_items']}.")
        for i, item in enumerate(value):
            item = item if isinstance(item, dict) else {}
            for sub in field.get("fields") or []:
                found += _field_problems(
                    sub,
                    item.get(sub.get("key") or sub["id"]),
                    f"{label} {i + 1}: {sub['label']}",
                )
        return found
    return []


def llm_pick_problems(
    value: Any, label: str, sources: Sequence[str] = LLM_SOURCES
) -> list[str]:
    """What is wrong with the answer of an llm field, one line each.

    The answer is exactly `{"source": "DEFAULT"}` for the project default model, or
    `{"source": "PROJECT" | "SHARED" | "EXTERNAL", "id": <text>}` for a model of the
    project's LLM gateway, as `ModelServing.get_llm_models` lists it.
    An explicit pick must have one of `sources`, the field's `sources`; the project default is always accepted here.

    Args:
        value: The answer.
        label: The field's label.
        sources: The sources an explicit pick may have.

    Returns:
        The problems.
    """
    wrong = [
        f"{label} must be {{source: DEFAULT}}, or {{source, id}} with source one of {', '.join(LLM_SOURCES)}."
    ]
    if not isinstance(value, dict):
        return wrong
    if value == {"source": "DEFAULT"}:
        return []
    if set(value) != {"source", "id"} or value["source"] not in LLM_SOURCES:
        return wrong
    if not isinstance(value["id"], str) or not value["id"].strip():
        return [f"{label} must name a model: its id is empty."]
    if value["source"] not in sources:
        return [
            f"{label}: {value['id']} is a {value['source']} model; pick the project default or a {' or '.join(sources)} model."
        ]
    return []


def llm_choices(models: dict, sources: Sequence[str] = LLM_SOURCES) -> list[dict]:
    """The models an llm field lists: those of the project's LLM gateway of one of `sources` that serve the chat API.

    A model listed as `UNAVAILABLE` is among them, so it can be shown with its reason, but cannot be picked.

    Args:
        models: What `ModelServing.get_llm_models` returned.
        sources: The field's `sources`.

    Returns:
        The models, as that list holds them.
    """
    return [
        m
        for m in models.get("models") or []
        if (m.get("apis") or {}).get("chat") and m.get("source") in sources
    ]


def llm_start(models: dict, sources: Sequence[str] = LLM_SOURCES) -> dict:
    """The pick an llm field starts at, as the Factory page starts it.

    That is the project default when the project can call it, and otherwise the first model of one of `sources` the project's LLM gateway offers, a running one before a stopped one; an `UNAVAILABLE` model is never the start.
    With neither it stays the project default, whose check says where an LLM is configured.

    Args:
        models: What `ModelServing.get_llm_models` returned.
        sources: The field's `sources`.

    Returns:
        The pick, as `llm_pick_problems` accepts it.
    """
    default = {"source": "DEFAULT"}
    if not models.get("available") or llm_problem(default, models) is None:
        return default
    choices = [
        m for m in llm_choices(models, sources) if m.get("status") != "UNAVAILABLE"
    ]
    running = [m for m in choices if m.get("status") == "RUNNING"]
    first = next(iter(running or choices), None)
    if first is None:
        return default
    return {"source": first.get("source"), "id": first.get("id")}


def _listed(models: dict, pick: dict) -> dict | None:
    return next(
        (
            m
            for m in models.get("models") or []
            if (m.get("source"), m.get("id")) == (pick.get("source"), pick.get("id"))
        ),
        None,
    )


def llm_problem(pick: dict, models: dict) -> str | None:
    """Why the project cannot call the model an llm field picked, or None when it can.

    A model that is stopped, such as a vLLM deployment, can be picked: it is started before the build needs it.
    A model listed as `UNAVAILABLE`, such as one of a provider the cluster's policy blocks, cannot, and the reason is the server's.

    Args:
        pick: The answer, as `llm_pick_problems` accepts it.
        models: What `ModelServing.get_llm_models` returned.

    Returns:
        The reason, naming who can change it, or None.
    """
    if not models.get("available"):
        return (
            "The project's LLM gateway is not available"
            + (f" ({models['reason']})" if models.get("reason") else "")
            + ": a cluster administrator publishes it, and a Data Owner switches it on "
            "for the project in the project settings, LLM Gateway."
        )
    if pick.get("source") == "DEFAULT":
        default = models.get("default_model")
        if not default:
            return (
                "The project has no default LLM: pick a model, or have a Data Owner set "
                "the project default in the project settings, LLM Gateway."
            )
        if not models.get("default_routable"):
            return (
                f"The project's default LLM, {default.get('id')}, cannot be called now: "
                "pick another model, or have a Data Owner change the project default."
            )
        listed = _listed(models, default)
        if listed is not None and not (listed.get("apis") or {}).get("chat"):
            return (
                f"The project's default LLM, {default.get('id')}, does not serve the chat API: "
                "pick another model, or have a Data Owner change the project default."
            )
        return None
    listed = _listed(models, pick)
    if listed is not None:
        if not (listed.get("apis") or {}).get("chat"):
            return (
                f"The LLM {pick['id']} does not serve the chat API: pick another model."
            )
        if listed.get("status") == "UNAVAILABLE":
            return (
                f"The LLM {pick['id']} is unavailable"
                + (f" ({listed['reason']})" if listed.get("reason") else "")
                + ": pick another model."
            )
        return None
    return (
        f"The LLM {pick['id']} is not one of the project's models on its LLM gateway: "
        "pick another, or have a Data Owner add a provider in the project settings, LLM Gateway."
    )


def answer_problems(
    doc: dict, answers: dict, form: Any = None, system: dict | None = None
) -> list[str]:
    """What keeps the answers from creating a system, or from requesting a change, one line each, as the form checks them.

    `form` is a change's form, the create form when None; `system` is the system.yaml a
    change's entry fields pick from, which are not checked without it.
    The answers are nested by each field's key (its id when it has none); an account_env field's
    value never reaches the answers, since the UI saves it as an account variable, and a
    secrets field's answer is only the names of the account variables the UI saved.
    A field is required by its `required` or its `required_when`, as `is_required` says.

    Args:
        doc: The parsed definition.
        answers: The answers.
        form: The form answered; default: the create form.
        system: The system.yaml a change is made to.

    Returns:
        The problems.
    """
    found = []
    form = doc.get("form") if form is None else form
    for field in form_fields(form):
        if field["type"] == "account_env":
            continue
        value = value_at(answers, field.get("key") or field["id"])
        required = {**field, "required": is_required(field, form, answers)}
        found += _field_problems(required, value, field["label"])
        if (
            field["type"] == "entry"
            and system is not None
            and not _empty(value)
            and value not in [e["value"] for e in entries(system, field)]
        ):
            found.append(f"{field['label']}: {value} is not in system.yaml.")
    return found


def items_at(doc: Any, path: str) -> list:
    """The items of the list at a dotted path of system.yaml; a list met on the way is walked through, so `marts.jobs` is every mart's jobs.

    Args:
        doc: The system.yaml.
        path: The dotted path.

    Returns:
        The items.
    """
    nodes = [doc]
    for part in path.split("."):
        found = []
        for node in nodes:
            for item in node if isinstance(node, list) else [node]:
                if isinstance(item, dict) and part in item:
                    found.append(item[part])
        nodes = found
    return [i for node in nodes for i in (node if isinstance(node, list) else [node])]


def entries(system: dict, field: dict) -> list[dict]:
    """What an entry field offers from system.yaml: `{value, label, entry}` for each item of its `from` list.

    Args:
        system: The system.yaml.
        field: The entry field.

    Returns:
        The entries.
    """
    value, show = field.get("value") or "slug", field.get("show") or "name"
    return [
        {
            "value": item.get(value),
            "label": str(item.get(show) or item.get(value)),
            "entry": item,
        }
        for item in items_at(system, field["from"])
        if isinstance(item, dict) and item.get(value) is not None
    ]


def change_of(doc: dict, change_id: str) -> dict:
    """The change of the definition with this id; raises KeyError when it has none.

    Args:
        doc: The parsed definition.
        change_id: The change's id.

    Returns:
        The change.
    """
    for change in doc.get("changes") or []:
        if change.get("id") == change_id:
            return change
    raise KeyError(change_id)


def slug_of(doc: dict, answers: dict) -> str | None:
    """The system's slug: the answer to the form's slug field.

    Args:
        doc: The parsed definition.
        answers: The answers.

    Returns:
        The slug, None when the form has no slug field.
    """
    for field in fields(doc):
        if field.get("type") == "slug":
            return value_at(answers, field.get("key") or field["id"])
    return None


# endregion

# region What a factory writes


def record_factory(meta: dict | None, target: Path) -> None:
    """Record the factory that built the system in its system.yaml, when a project factory delegated to a built-in.

    `meta` is what `hops factory run <name>` put in the click context: the factory's
    name and version, its instructions, and the answers to its own fields, which go to
    `requirements.extra`.

    Args:
        meta: What `hops factory run` put in the click context.
        target: The system's directory.
    """
    if not meta:
        return
    from hopsworks.cli import system_doc

    record = {"name": meta["name"], "version": meta["version"]}
    if meta.get("digest"):
        record["digest"] = meta["digest"]
    if meta.get("instructions"):
        record["instructions"] = meta["instructions"]

    def change(doc: dict) -> None:
        doc["factory"] = record
        if meta.get("extra"):
            doc.setdefault("requirements", {})["extra"] = meta["extra"]

    system_doc.update(target, change)


TRUSTED_DIRS = ".hops/claude-trusted-dirs"


def trust(directory: Path) -> None:
    """Record `directory` as one the platform created, so the terminal's Claude Code trusts it.

    The Claude wrapper trusts only the home, `factory-drafts/*` and the directories
    listed in `${HOPSFS_USER_HOME_DIR:-$HOME}/.hops/claude-trusted-dirs`, one per line, so a
    repository the user cloned keeps the trust check on its `.claude/settings.json`.
    Never call it for an existing repository the user named.

    Args:
        directory: The system's directory or work tree.
    """
    import os
    from pathlib import Path

    home = os.environ.get("HOPSFS_USER_HOME_DIR") or os.path.expanduser("~")
    listing = Path(home) / TRUSTED_DIRS
    resolved = str(directory.resolve())
    try:
        known = listing.read_text("utf-8").splitlines() if listing.exists() else []
        if resolved in known:
            return
        listing.parent.mkdir(parents=True, exist_ok=True)
        with listing.open("a", encoding="utf-8") as f:
            f.write(resolved + "\n")
    except OSError:
        # Untrusted only means the project's Claude permissions are not applied.
        pass


def creates_repo(value: Any) -> bool:
    """Whether a repository answer has the build create a new repository, not use an existing one.

    A repository kept in Hopsworks only is one the build creates as well, so its work tree is trusted like a new GitHub one's.

    Args:
        value: The answer.

    Returns:
        True for a new repository, on GitHub or local.
    """
    return repo_record(value).get("url") in ("new", "local")


def factory_name(ctx: Any, default: str, target: Path | None = None) -> str:
    """The factory a built-in's create registers with.

    That is the project factory delegating to it in this run, else the factory the
    system's system.yaml records (a resumed build has no run context), else the built-in.

    Args:
        ctx: Click context.
        default: The built-in's own name.
        target: The system's directory.

    Returns:
        The factory's name.
    """
    meta = getattr(ctx, "meta", {}).get(META) if ctx is not None else None
    if meta:
        return meta["name"]
    if target is not None:
        from hopsworks.cli import system_doc

        recorded = system_doc.read(target)[0].get("factory")
        if isinstance(recorded, dict) and recorded.get("name"):
            return recorded["name"]
    return default


META = "hops.factory"

# endregion
