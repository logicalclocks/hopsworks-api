"""`hops factory`: the built-in factories, the project's own, and what a factory definition may say."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import click
import pytest
import yaml
from click.testing import CliRunner
from hopsworks.cli import factory_spec, session, system_doc
from hopsworks.cli.commands import analytics, build, factory, mlsystem
from hopsworks.cli.main import cli
from hopsworks_common.core import factory_api, ml_system_api

from tests.cli.helpers import llm_models


REVIEW = """\
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: churn-review
title: Churn review
description: A weekly review of churn drivers.
form:
  sections:
    - id: basics
      title: Basics
      fields:
        - {id: name, type: slug, label: Name, required: true}
        - {id: question, type: textarea, label: "What should it answer?", required: true}
        - {id: cadence, type: choice, label: Cadence, options: [daily, weekly], default: weekly}
        - {id: weeks, key: compare.weeks, type: number, label: Weeks, min: 1}
    - id: sources
      title: Sources
      collapsed: true
      fields:
        - id: tables
          type: list
          label: Tables
          fields:
            - {id: table, type: feature_group, label: Table, required: true}
            - {id: cadence, type: choice, label: Refresh, options: [{value: daily, label: Daily}, weekly]}
phases:
  - {key: build, label: Build, minutes: 20}
  - {key: verify, label: Verify}
build:
  skills: [hops-superset]
  instructions: Build a {dashboard} over the chosen tables.
list:
  columns:
    - {label: Cadence, from: requirements.cadence}
"""


def _definition(text: str = REVIEW, version: int = 2) -> dict:
    spec = yaml.safe_load(text)
    return {
        "name": spec["name"],
        "title": spec["title"],
        "version": version,
        "currentVersion": version,
        "definition": text,
        "spec": spec,
    }


@pytest.fixture
def logged_in(monkeypatch):
    monkeypatch.setattr(session, "get_project", lambda ctx: mock.Mock(name="churndemo"))


# region What a definition may say


def test_a_well_formed_definition_has_no_problems():
    assert factory_spec.text_problems(REVIEW) == []


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        (("name: churn-review", "name: Churn Review"), "name must be"),
        (("type: slug", "type: text"), "needs a field of type slug"),
        (("options: [daily, weekly]", "options: []"), "options must be"),
        (
            (
                "options: [daily, weekly]",
                "options: [{value: daily, label: Daily, at 2}]",
            ),
            "options must be",
        ),
        (("kind: Factory", "kind: Factory\nchat: [ask]"), "chat must be text"),
        (
            ("min: 1}", "min: 1, when: {field: cadence, equals: weekly}}"),
            "when is not supported",
        ),
        (("  instructions: Build", "  notes: Build"), "build.instructions is required"),
        (("type: number", "type: component"), "type must be one of"),
        (("key: compare.weeks", "key: name"), "is used by another field"),
        (("from: requirements.cadence", "from: x; rm"), "dotted path"),
        (("id: cadence", "id: name"), "unique"),
        (("key: verify", "key: system"), "a block of system.yaml"),
        (
            ("min: 1}", "min: 1, default_from: browser_language}"),
            "default_from is only for a choice field",
        ),
        (
            ("default: weekly}", "default: weekly, default_from: locale}"),
            "default_from must be browser_language",
        ),
    ],
)
def test_each_rule_names_what_is_wrong(change, problem):
    found = factory_spec.text_problems(REVIEW.replace(*change))
    assert any(problem in p for p in found), found


@pytest.mark.parametrize(
    ("text", "problem"),
    [
        ("!!python/object/apply:os.system [x]", "not valid YAML"),
        ("a: 1\na: 2", "not valid YAML"),
        ("x" * (factory_spec.MAX_LENGTH + 1), "the limit is"),
        ("- a list", "mapping"),
        ("build:\n  answers: &a {self: *a}", "not valid YAML"),
        ("a: &l [1, *l]", "contain itself"),
    ],
)
def test_unsafe_or_oversized_yaml_is_refused(text, problem):
    assert any(problem in p for p in factory_spec.text_problems(text))


def test_a_choice_field_at_any_level_may_take_its_default_from_the_browser_language():
    from_browser = REVIEW.replace(
        "default: weekly}", "default: weekly, default_from: browser_language}"
    ).replace(
        "options: [{value: daily, label: Daily}, weekly]}",
        "options: [{value: daily, label: Daily}, weekly], default_from: browser_language}",
    )
    assert factory_spec.text_problems(from_browser) == []
    multi = from_browser.replace(
        "{id: cadence, type: choice, label: Refresh",
        "{id: cadence, type: multichoice, label: Refresh",
    )
    assert factory_spec.text_problems(multi) == [
        "form.sections[1].fields[0].fields[1].default_from is only for a choice field."
    ]


# Weeks is required when Kind, a choice of a later section, is b.
CONDITIONAL = REVIEW.replace(
    "min: 1}", "min: 1, required_when: {field: kind, equals: b}}"
).replace(
    "      collapsed: true\n      fields:\n",
    "      collapsed: true\n      fields:\n"
    "        - {id: kind, type: choice, label: Kind, options: [a, {value: b, label: B}]}\n",
)


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        (("equals: b}", "equals: c}"), "required_when.equals must be one of kind's"),
        (
            ("field: kind,", "field: weeks,"),
            "required_when.field must be the id of a choice field of the form",
        ),
        (
            ("field: kind,", "field: nope,"),
            "required_when.field must be the id of a choice field of the form",
        ),
        (
            ("{field: kind, equals: b}", "{field: kind}"),
            "required_when must be {field, equals}",
        ),
        (
            ("{field: kind, equals: b}", "{field: kind, equals: b, not: c}"),
            "required_when must be {field, equals}",
        ),
        (("{field: kind, equals: b}", "kind"), "required_when must be {field, equals}"),
        (
            (
                "{id: table, type: feature_group, label: Table, required: true}",
                "{id: table, type: feature_group, label: Table, required_when: {field: cadence, equals: daily}}",
            ),
            "required_when is not supported inside a list",
        ),
    ],
)
def test_a_field_is_required_when_a_choice_of_the_form_has_a_value(change, problem):
    assert factory_spec.text_problems(CONDITIONAL) == []
    found = factory_spec.text_problems(CONDITIONAL.replace(*change))
    assert any(problem in p for p in found), found


LIMITED = REVIEW.replace(
    "        - {id: weeks,",
    "        - {id: pick, type: llm, label: LLM, sources: [PROJECT, EXTERNAL]}\n"
    "        - {id: weeks,",
)


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        *(
            (("[PROJECT, EXTERNAL]", wrong), "sources must be a non-empty list of")
            for wrong in (
                "[]",
                "[PROJECT, PROJECT]",
                "[DEFAULT]",
                "[project]",
                "PROJECT",
            )
        ),
        (("[PROJECT, EXTERNAL]", "[~]"), "sources must be a non-empty list of"),
        (("type: llm", "type: text"), "sources is only for an llm field"),
    ],
)
def test_an_llm_field_can_limit_the_sources_of_an_explicit_pick(change, problem):
    assert factory_spec.text_problems(LIMITED) == []
    found = factory_spec.text_problems(LIMITED.replace(*change))
    assert any(problem in p for p in found), found


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        (("  sections:\n", "  sections: 42\n  old:\n"), "form.sections must be"),
        (
            ("  sections:\n", "  sections:\n    - 42\n"),
            "form.sections[0] must be a mapping",
        ),
        (
            (
                "      fields:\n        - {id: name,",
                "      fields: 42\n      old:\n        - {id: name,",
            ),
            "form.sections[0].fields must be a non-empty list",
        ),
        (
            ("        - {id: name,", "        - 42\n        - {id: name,"),
            "form.sections[0].fields[0] must be a mapping",
        ),
        (
            ("options: [daily, weekly]", "options: 42"),
            "form.sections[0].fields[2].options must be",
        ),
        (
            ("options: [daily, weekly]", "options: [[daily], {value: [w]}, 3, ~]"),
            "form.sections[0].fields[2].options must be",
        ),
    ],
)
def test_a_misshapen_form_is_reported_where_it_is_wrong(change, problem):
    found = factory_spec.text_problems(CONDITIONAL.replace(*change))
    assert any(problem in p for p in found), found


def test_a_field_is_required_only_while_its_choice_has_the_value_or_defaults_to_it():
    spec = yaml.safe_load(CONDITIONAL)
    named = {"name": "q3-review", "question": "why"}
    assert factory_spec.answer_problems(spec, {**named, "kind": "b"}) == [
        "Weeks is required."
    ]
    assert factory_spec.answer_problems(spec, {**named, "kind": "a"}) == []
    assert factory_spec.answer_problems(spec, named) == []
    defaulted = yaml.safe_load(
        CONDITIONAL.replace(
            "options: [a, {value: b", "default: b, options: [a, {value: b"
        )
    )
    assert factory_spec.answer_problems(defaulted, named) == ["Weeks is required."]


def test_answers_are_checked_as_the_form_checks_them():
    spec = yaml.safe_load(REVIEW)
    good = {
        "name": "q3-review",
        "question": "why",
        "cadence": "weekly",
        "compare": {"weeks": 4},
        "tables": [{"table": {"name": "orders", "version": 1}, "cadence": "daily"}],
    }
    assert factory_spec.answer_problems(spec, good) == []
    assert factory_spec.slug_of(spec, good) == "q3-review"
    bad = {
        "name": "Q3",
        "cadence": "monthly",
        "compare": {"weeks": 0},
        "tables": [{"cadence": "hourly"}],
    }
    assert factory_spec.answer_problems(spec, bad) == [
        "Name must be lowercase letters, digits and hyphens, starting with a letter.",
        "What should it answer? is required.",
        "Cadence must be one of daily, weekly.",
        "Weeks is out of range.",
        "Tables 1: Table is required.",
        "Tables 1: Refresh must be one of daily, weekly.",
    ]


@pytest.mark.parametrize(
    "url, provider",
    [
        ("https://github.com/acme/churn", "github"),
        ("git@gitlab.example.com:acme/churn.git", "gitlab"),
        ("https://user@bitbucket.org/acme/churn.git", "bitbucket"),
        ("ssh://git@git.acme.internal/acme/churn", "git"),
    ],
)
def test_an_existing_repository_is_recorded_with_its_provider(url, provider):
    answer = {"create": False, "url": url}
    assert factory_spec.repository_problems(answer, "Repo") == []
    assert factory_spec.repo_record(answer) == {"url": url, "provider": provider}


def test_a_new_repository_needs_no_url_and_an_existing_one_a_clean_url():
    assert factory_spec.repo_record({"create": True}) == {
        "url": "new",
        "provider": "github",
    }
    assert factory_spec.repository_problems({"create": True}, "Repo") == []
    for answer, problem in (
        ({"create": False}, "give the URL"),
        ({"create": False, "url": "churn"}, "is not a git repository URL"),
        (
            {"create": False, "url": "https://me:token@github.com/a/b"},
            "password or token",
        ),
        (
            {"create": False, "url": "https://ghp_TOKEN@github.com/a/b.git"},
            "password or token",
        ),
        ("yes", "must say whether"),
    ):
        assert problem in factory_spec.repository_problems(answer, "Repo")[0]


def test_code_kept_in_hopsworks_needs_no_url_and_creates_no_repository():
    answer = {"create": False, "local": True}
    assert factory_spec.repository_problems(answer, "Repo") == []
    assert factory_spec.repo_record(answer) == {"url": "local", "provider": "local"}
    # The build creates it, so its work tree is trusted like a new GitHub one's.
    assert factory_spec.creates_repo(answer)
    assert (
        "Hopsworks only"
        in factory_spec.repository_problems({"create": False, "local": False}, "Repo")[
            0
        ]
    )


INGEST = """\
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: crm-ingest
title: CRM ingestion
form:
  sections:
    - id: basics
      title: Basics
      fields:
        - {id: slug, type: slug, label: Name, required: true}
        - {id: credentials, type: secrets, label: Credentials, required: true}
phases:
  - {key: ingest, label: Ingest}
build:
  instructions: Ingest the CRM with the credentials named in requirements.credentials.
"""


def test_a_secrets_field_is_top_level_only():
    assert factory_spec.text_problems(INGEST) == []
    nested = INGEST.replace(
        "        - {id: credentials, type: secrets, label: Credentials, required: true}",
        "        - id: sources\n"
        "          type: list\n"
        "          label: Sources\n"
        "          fields:\n"
        "            - {id: credentials, type: secrets, label: Credentials}",
    )
    assert any(
        "cannot be a secrets inside a list" in p
        for p in factory_spec.text_problems(nested)
    )


@pytest.mark.parametrize(
    ("answer", "problem"),
    [
        (["CRM_PASSWORD", "HUBSPOT_TOKEN"], None),
        (None, "Credentials is required."),
        (["crm_password"], "is not an environment variable name"),
        ([{"name": "CRM_PASSWORD", "value": "hunter2"}], "must be a list of"),
        ({"CRM_PASSWORD": "hunter2"}, "must be a list of"),
    ],
)
def test_a_secrets_answer_is_only_variable_names(answer, problem):
    spec = yaml.safe_load(INGEST)
    found = factory_spec.answer_problems(spec, {"slug": "crm", "credentials": answer})
    if problem is None:
        assert found == []
    else:
        assert len(found) == 1 and problem in found[0], found


def test_an_answers_file_with_secret_values_is_refused(
    tmp_path, monkeypatch, logged_in
):
    registered, launched = _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(INGEST)
    )
    answers = tmp_path / "answers.json"
    answers.write_text(
        json.dumps(
            {
                "slug": "crm",
                "credentials": [{"name": "CRM_PASSWORD", "value": "hunter2"}],
            }
        )
    )
    refused = CliRunner().invoke(
        cli, ["factory", "run", "crm-ingest", "--answers", str(answers)]
    )
    assert refused.exit_code != 0 and "must be a list of" in refused.output
    assert not (tmp_path / "crm").exists()
    answers.write_text(json.dumps({"slug": "crm", "credentials": ["CRM_PASSWORD"]}))
    done = CliRunner().invoke(
        cli, ["factory", "run", "crm-ingest", "--answers", str(answers)]
    )
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "crm" / "system.yaml").read_text())
    assert doc["requirements"] == {"slug": "crm", "credentials": ["CRM_PASSWORD"]}
    assert launched == ["/hops-factory-crm-ingest crm"]


def test_secrets_asked_here_are_saved_privately_and_only_their_names_recorded(
    tmp_path, monkeypatch, logged_in
):
    from hopsworks_common.core import env_var_api

    registered, launched = _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(INGEST)
    )
    api = mock.Mock()
    api.get_env_vars.return_value = [mock.Mock()]
    api.get_env_vars.return_value[0].name = "HUBSPOT_TOKEN"
    monkeypatch.setattr(env_var_api, "EnvVarsApi", lambda: api)
    typed = [
        "crm",
        "",  # required: asked again
        "crm_password",  # not a variable name: asked again
        "CRM_PASSWORD",
        "hunter2",
        "HUBSPOT_TOKEN",
        "",  # saved in the account: kept
        "",
    ]
    done = CliRunner().invoke(
        cli, ["factory", "run", "crm-ingest"], input="\n".join(typed) + "\n"
    )
    assert done.exit_code == 0, done.output
    assert "Credentials is required" in done.output
    assert "crm_password is not an environment variable name" in done.output
    assert "HUBSPOT_TOKEN (saved in your account; empty keeps it)" in done.output
    api.set_env_var.assert_called_once_with(
        "CRM_PASSWORD", "hunter2", visibility="PRIVATE"
    )
    text = (tmp_path / "crm" / "system.yaml").read_text()
    assert "hunter2" not in text
    assert yaml.safe_load(text)["requirements"]["credentials"] == [
        "CRM_PASSWORD",
        "HUBSPOT_TOKEN",
    ]


def test_analytics_ingestion_is_a_built_in():
    assert "analytics-ingestion" in factory_spec.BUILTINS


ONTOLOGY = """\
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: ontology
title: Ontology and text-to-SQL
form:
  sections:
    - id: basics
      title: Basics
      fields:
        - {id: slug, type: slug, label: Name, required: true}
        - {id: repo, type: repository, label: Repository, default: {create: true}}
        - {id: ui_language, type: choice, label: UI language, default: en, default_from: browser_language, options: [en, fr, es, de, it]}
    - id: sources
      title: Sources
      fields:
        - id: data_sources
          type: list
          label: Data sources
          item_label: Data source
          fields:
            - {id: name, type: text, label: Data source, required: true}
            - {id: tables, type: text, label: Tables}
            - {id: exclude, type: text, label: Leave out}
        - {id: feature_groups, type: feature_groups, label: Feature groups}
        - {id: all_feature_groups, type: boolean, label: Every feature group, default: false}
    - id: documents
      title: Documents
      collapsed: true
      fields:
        - {id: documents, type: files, label: Documents, options: [glossary, guide, both, other]}
        - {id: documents_scan, type: boolean, label: Scan PDF pages without text, default: false}
        - {id: documents_language, type: text, label: Language of the documents}
    - id: semantic
      title: Semantic project
      collapsed: true
      fields:
        - {id: semantic_project, type: semantic_project, label: Semantic project}
        - {id: semantic_mode, type: choice, label: Builds served, default: FOLLOW, options: [FOLLOW, PINNED]}
    - id: models
      title: Models
      collapsed: true
      fields:
        - {id: llm_mode, type: choice, label: LLM, default: external, options: [external, local]}
        - {id: llm_fast_mode, type: choice, label: Fast LLM, default: external, options: [external, local]}
        - {id: embedding_mode, type: choice, label: Embedding model, default: external, options: [external, local]}
        - {id: embedding_dim, type: choice, label: Dimension, default: "1024", options: ["1024", "2048"]}
        - {id: vision_model, type: text, label: Vision model}
        - {id: llm_fast_model, type: account_env, env: LLM_FAST_MODEL, label: Fast LLM model}
        - {id: hf_token, type: account_env, env: HF_TOKEN, secret: true, label: Hugging Face token}
    - id: schedule
      title: Schedule
      collapsed: true
      fields:
        - {id: pii_detection, type: boolean, label: PII detection, default: false}
phases:
  - {key: reqs, label: Requirements, minutes: 5}
  - {key: env, label: Environment, minutes: 15}
  - {key: models, label: Models, minutes: 60}
  - {key: app, label: App, minutes: 10}
  - {key: sources, label: Sources, minutes: 20}
  - {key: documents, label: Documents, minutes: 15}
  - {key: compile, label: Compile, minutes: 60}
  - {key: verify, label: Verify, minutes: 10}
build:
  answers: {system_type: ontology}
  skills: [hops-ontology, hops-app, hops-app-db, hops-job]
  instructions: Follow hops-ontology/references/auto_ontology/README.md.
presets:
  - id: wwi-example
    label: Sales example
    answers: {slug: sales-ontology}
    fixed: {example: wwi}
"""


def test_ontology_is_a_built_in_that_takes_the_planned_form():
    assert "ontology" in factory_spec.BUILTINS
    assert factory_spec.text_problems(ONTOLOGY) == []


def test_an_ontology_needs_no_documents_and_each_item_its_path_and_kind():
    spec = yaml.safe_load(ONTOLOGY)
    named = {"slug": "sales-ontology"}

    assert factory_spec.answer_problems(spec, named) == []
    assert factory_spec.answer_problems(spec, {**named, "documents": []}) == []
    chosen = [
        {"path": "Resources/wwi_documents/wwi_glossary.pdf", "kind": "glossary"},
        {
            "path": "Resources/wwi_documents/wwi_handbook.md",
            "dir": False,
            "kind": "both",
        },
        {
            "path": "Resources/wwi_documents/notices",
            "dir": True,
            "kind": "other",
            "recursive": False,
            "include": ["*.pdf"],
            "exclude": ["*draft*"],
        },
    ]
    assert factory_spec.answer_problems(spec, {**named, "documents": chosen}) == []
    assert factory_spec.answer_problems(
        spec,
        {
            **named,
            "documents": [
                {"path": "Resources/wwi_documents/wwi_codes.xlsx"},
                {"path": "Resources/wwi_documents/wwi_codes.xlsx", "kind": "manual"},
                {"kind": "guide"},
                {
                    "path": "Resources/wwi_documents",
                    "dir": True,
                    "kind": "guide",
                    "recursive": "no",
                    "include": ["/Projects/demo/*.pdf", ""],
                    "exclude": ["../*"],
                },
            ],
        },
    ) == [
        "Documents: Resources/wwi_documents/wwi_codes.xlsx is chosen twice.",
        "Documents: choose what Resources/wwi_documents/wwi_codes.xlsx is, glossary, guide, both, other.",
        "Documents: an item is not a path in the project.",
        "Documents: Resources/wwi_documents's recursive must be true or false.",
        "Documents: Resources/wwi_documents: /Projects/demo/*.pdf is absolute; patterns match the path below the directory.",
        "Documents: Resources/wwi_documents: a pattern is empty.",
        "Documents: Resources/wwi_documents: ../* leaves the directory with ..",
    ]


def test_an_ontology_takes_a_ui_language_of_its_options_or_none():
    spec = yaml.safe_load(ONTOLOGY)
    named = {"slug": "sales-ontology"}

    for language in ("en", "fr", "es", "de", "it"):
        assert (
            factory_spec.answer_problems(spec, {**named, "ui_language": language}) == []
        )
    # Answers saved before the form asked it build an English app.
    assert factory_spec.answer_problems(spec, named) == []
    assert factory_spec.answer_problems(spec, {**named, "ui_language": "pt"}) != []


def test_documents_answered_before_files_fields_are_still_read():
    spec = yaml.safe_load(ONTOLOGY)
    old = [
        {
            "path": "Resources/wwi_documents",
            "kinds": ["glossary", "guide"],
            "scan": True,
            "include": "*.pdf, *.docx",
            "exclude": "drafts/*",
            "language": "en",
        },
        {"path": "Resources/wwi_documents/wwi_codes.xlsx", "kinds": ["glossary"]},
    ]
    named = {"slug": "sales-ontology", "semantic_project": "orders_semantic"}

    assert factory_spec.answer_problems(spec, {**named, "documents": old}) == []
    assert [factory_spec.file_kind(item) for item in old] == ["both", "glossary"]
    assert factory_spec.file_patterns(old[0]["include"]) == ["*.pdf", "*.docx"]
    assert factory_spec.answer_problems(
        spec,
        {
            **named,
            "semantic_project": "Orders Semantic",
            "documents": [
                {"path": "Resources/wwi_documents", "kinds": ["other", "guide"]}
            ],
        },
    ) == [
        "Documents: choose what Resources/wwi_documents is, glossary, guide, both, other.",
        "Semantic project: Orders Semantic must be lowercase letters, digits and underscores, starting with a letter.",
    ]


@pytest.mark.parametrize(
    ("value", "problem"),
    [
        (None, None),
        ("", None),
        ({"create": True}, None),
        ({"create": True, "name": "orders_semantic"}, None),
        ({"create": False, "name": "sales_semantic", "id": 2052}, None),
        ({"create": False, "name": "sales_semantic"}, "name one of the project's"),
        ({"create": False, "id": 2052}, "name one of the project's"),
        ({"create": False, "name": "sales_semantic", "id": True}, "name one of"),
        ({"create": "yes"}, "whether to create"),
        ({"create": True, "name": "1orders"}, "must be lowercase letters"),
        (["orders_semantic"], "whether to create"),
    ],
)
def test_a_semantic_project_answer_is_a_new_one_or_one_of_the_projects(value, problem):
    field = {"id": "semantic_project", "type": "semantic_project", "label": "S"}
    found = factory_spec._field_problems(field, value, "S")
    if problem is None:
        assert found == []
    else:
        assert len(found) == 1 and problem in found[0], found


@pytest.mark.parametrize("kind", ["files", "semantic_project"])
def test_files_and_semantic_project_fields_are_top_level_only(kind):
    field = f"{{id: inner, type: {kind}, label: Inner, options: [glossary]}}"
    text = REVIEW.replace(
        "{id: table, type: feature_group, label: Table, required: true}", field
    )
    assert f"cannot be a {kind} inside a list." in " ".join(
        factory_spec.text_problems(text)
    )


def test_a_files_field_needs_options():
    text = REVIEW.replace(
        "{id: question, type: textarea,", "{id: question, type: files,"
    )
    assert any("options must be" in p for p in factory_spec.text_problems(text))


def test_an_ontology_records_its_documents_and_reads_them_between_ingest_and_compile(
    tmp_path, monkeypatch, logged_in
):
    _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(ONTOLOGY, 1)
    )
    entry = {
        "path": "Resources/handbooks",
        "kinds": ["glossary", "guide"],
        "scan": True,
        "include": "*.pdf, *.docx",
    }
    answers = tmp_path / "answers.json"
    answers.write_text(json.dumps({"slug": "sales-ontology", "documents": [entry]}))

    done = CliRunner().invoke(
        cli, ["factory", "run", "ontology", "--answers", str(answers)]
    )

    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "sales-ontology" / "system.yaml").read_text())
    assert doc["requirements"]["documents"] == [entry]
    assert [p["key"] for p in doc["factory"]["phases"]] == [
        "reqs",
        "env",
        "models",
        "app",
        "sources",
        "documents",
        "compile",
        "verify",
    ]


def test_the_skill_docs_name_every_built_in():
    docs = (
        Path(factory_spec.__file__).resolve().parents[1]
        / "skills/platform/hops-factory"
    )
    for text in (
        (docs / "SKILL.md").read_text(encoding="utf-8"),
        (docs / "references/definition.md").read_text(encoding="utf-8"),
    ):
        assert [n for n in factory_spec.BUILTINS if f"`{n}`" not in text] == []


@pytest.mark.parametrize("name", factory_spec.BUILTINS)
def test_the_shipped_built_ins_are_valid(name):
    resources = (
        Path(__file__).resolve().parents[4]
        / "hopsworks-ee/hopsworks-common/src/main/resources/factories"
    )
    if not resources.is_dir():
        pytest.skip("hopsworks-ee is not beside this checkout")
    assert factory_spec.text_problems((resources / f"{name}.yaml").read_text()) == []


# endregion

# region Managing factories


def test_list_shows_built_in_and_project_factories(monkeypatch, logged_in):
    monkeypatch.setattr(
        factory_api,
        "_list",
        lambda: [
            {
                "name": "mlsystem",
                "title": "ML system",
                "builtin": True,
                "currentVersion": 1,
                "systems": 3,
                "enabled": True,
            },
            {
                "name": "churn-review",
                "title": "Churn review",
                "builtin": False,
                "currentVersion": 2,
                "systems": 0,
                "enabled": False,
            },
        ],
    )
    done = CliRunner().invoke(cli, ["factory", "list"])
    assert done.exit_code == 0, done.output
    rows = [line.split() for line in done.output.splitlines()]
    assert ["mlsystem", "ML", "system", "built-in", "1", "3", "yes"] in rows
    assert ["churn-review", "Churn", "review", "project", "2", "0", "no"] in rows


def test_factory_help_lists_run_and_the_system_commands():
    listed = CliRunner().invoke(cli, ["factory", "--help"])
    for command in ("list", "import", "export", "clone", "delete", "run", "system"):
        assert f"  {command} " in listed.output
    assert "  create " not in listed.output
    for name in ("mlsystem", "analytics", "create"):
        assert factory.factory_group.get_command(None, name) is None
    for name in ("mlsystem", "analytics", "build"):
        assert CliRunner().invoke(cli, [name, "--help"]).exit_code != 0


def test_validate_runs_without_a_cluster(tmp_path):
    good = tmp_path / "good.yaml"
    good.write_text(REVIEW)
    bad = tmp_path / "bad.yaml"
    bad.write_text(REVIEW.replace("kind: Factory", "kind: Job"))
    assert CliRunner().invoke(cli, ["factory", "validate", str(good)]).exit_code == 0
    refused = CliRunner().invoke(cli, ["factory", "validate", str(bad)])
    assert refused.exit_code != 0 and "kind must be Factory" in refused.output


def test_import_reviews_the_instructions_then_creates(tmp_path, monkeypatch, logged_in):
    path = tmp_path / "review.yaml"
    path.write_text(REVIEW)
    created = []
    monkeypatch.setattr(
        factory_api,
        "_create",
        lambda text, name=None: (
            created.append((text, name))
            or {"name": name or "churn-review", "currentVersion": 1}
        ),
    )
    declined = CliRunner().invoke(cli, ["factory", "import", str(path)], input="n\n")
    assert "Claude Code will follow these instructions" in declined.output
    assert "Build a {dashboard}" in declined.output
    assert created == []
    done = CliRunner().invoke(
        cli, ["factory", "import", str(path), "--name", "q-review"], input="y\n"
    )
    assert done.exit_code == 0, done.output
    assert created == [(REVIEW, "q-review")]


def test_clone_renames_and_retitles_the_source(monkeypatch, logged_in):
    monkeypatch.setattr(factory_api, "_get", lambda name, version=None: _definition())
    created = []
    monkeypatch.setattr(
        factory_api,
        "_create",
        lambda text, name=None: created.append((text, name)) or {"name": name},
    )
    done = CliRunner().invoke(
        cli, ["factory", "clone", "churn-review", "churn-review-2"]
    )
    assert done.exit_code == 0, done.output
    text, name = created[0]
    assert name == "churn-review-2"
    assert 'title: "Churn review (copy)"' in text
    assert text.replace('title: "Churn review (copy)"', "title: Churn review") == REVIEW


def test_delete_reports_what_the_cluster_refuses(monkeypatch, logged_in):
    from hopsworks_common.client.exceptions import RestAPIError

    response = mock.Mock(status_code=409, content=b"x")
    response.json.return_value = {
        "errorCode": 150109,
        "usrMsg": "Delete these systems first: q3-review",
    }

    def refuse(name):
        raise RestAPIError("url", response)

    monkeypatch.setattr(factory_api, "_delete", refuse)
    done = CliRunner().invoke(cli, ["factory", "delete", "churn-review", "--yes"])
    assert done.exit_code != 0
    assert "q3-review" in done.output


# endregion

# region Running a factory


def _recording(monkeypatch, tmp_path):
    """Run factories in tmp_path, recording registrations and launches."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(factory_api, "_get", lambda name, version=None: _definition())
    registered, launched = [], []
    monkeypatch.setattr(
        mlsystem,
        "register",
        lambda ctx, target, name=None, factory=None: (
            registered.append((target.name, name, factory)) or {}
        ),
    )
    monkeypatch.setattr(
        analytics,
        "_launch",
        lambda target, launch, request=None: launched.append(request),
    )
    return registered, launched


def test_run_asks_each_question_then_resumes_from_system_yaml(
    tmp_path, monkeypatch, logged_in
):
    registered, launched = _recording(monkeypatch, tmp_path)
    typed = [
        "",  # the name is required, so it is asked again
        "q3-review",
        "why",
        "",  # cadence: the default, weekly
        "4",
        "y",  # add a table
        "orders:2",
        "daily",
        "n",
    ]
    done = CliRunner().invoke(
        cli, ["factory", "run", "churn-review"], input="\n".join(typed) + "\n"
    )
    assert done.exit_code == 0, done.output
    assert "Name is required" in done.output
    doc = yaml.safe_load((tmp_path / "q3-review" / "system.yaml").read_text())
    assert doc["requirements"] == {
        "name": "q3-review",
        "question": "why",
        "cadence": "weekly",
        "compare": {"weeks": 4},
        "tables": [{"table": {"name": "orders", "version": 2}, "cadence": "daily"}],
    }
    # A recorded system is resumed from its system.yaml: no answers, nothing asked.
    again = CliRunner().invoke(cli, ["factory", "run", "churn-review", "q3-review"])
    assert again.exit_code == 0, again.output
    assert "Resuming q3-review" in again.output
    assert launched == ["/hops-factory-churn-review q3-review"] * 2
    assert registered == [("q3-review", "q3-review", "churn-review")]
    other = REVIEW.replace("name: churn-review", "name: other-review")
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(other)
    )
    refused = CliRunner().invoke(cli, ["factory", "run", "other-review", "q3-review"])
    assert refused.exit_code != 0
    assert "hops factory run churn-review q3-review" in refused.output
    unknown = CliRunner().invoke(cli, ["factory", "run", "churn-review", "nope"])
    assert unknown.exit_code != 0 and "no system 'nope'" in unknown.output
    preset = CliRunner().invoke(
        cli, ["factory", "run", "churn-review", "--preset", "q4"]
    )
    assert preset.exit_code != 0 and "this factory has none" in preset.output


LANGUAGE = """\
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: wwi-language
title: Order desk app
form:
  sections:
    - id: basics
      title: Basics
      fields:
        - {id: slug, type: slug, label: Name, required: true}
        - {id: ui_language, type: choice, label: UI language, default: en, default_from: browser_language, options: [en, fr, es, de, it]}
phases:
  - {key: build, label: Build}
build:
  instructions: Build it.
"""


def test_run_offers_the_default_of_a_field_chosen_from_the_browser_language(
    tmp_path, monkeypatch, logged_in
):
    _recording(monkeypatch, tmp_path)
    for name in ("LANG", "LC_ALL", "LANGUAGE"):
        monkeypatch.setenv(name, "fr_FR.UTF-8")
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(LANGUAGE)
    )
    typed = ["wwi-orders", ""]

    done = CliRunner().invoke(
        cli, ["factory", "run", "wwi-language"], input="\n".join(typed) + "\n"
    )

    assert done.exit_code == 0, done.output
    assert "UI language (en, fr, es, de, it) [en]" in done.output
    doc = yaml.safe_load((tmp_path / "wwi-orders" / "system.yaml").read_text())
    assert doc["requirements"]["ui_language"] == "en"


LLM_PICK = """\
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: llm-pick
title: An agent on the LLM gateway
form:
  sections:
    - id: basics
      title: Basics
      fields:
        - {id: slug, type: slug, label: Name, required: true}
        - {id: model, type: llm, label: Model, required: true}
phases:
  - {key: build, label: Build}
build:
  instructions: Build it.
"""

CHAT = {"chat": True, "messages": True, "responses": False}
# A model of a provider the project's policy blocks, as the backend lists it.
BLOCKED = {
    "source": "EXTERNAL",
    "id": "acme/big",
    "name": "big",
    "apis": CHAT,
    "status": "UNAVAILABLE",
    "reason": "PROJECT_PROVIDERS_BLOCKED",
}
STOPPED = {
    "source": "PROJECT",
    "id": "qwen",
    "name": "qwen",
    "apis": CHAT,
    "status": "STOPPED",
}
SHARED = {
    "source": "SHARED",
    "id": "other/llama",
    "name": "llama",
    "owner": "other",
    "apis": CHAT,
    "status": "RUNNING",
}


def test_an_llm_field_is_refused_inside_a_list():
    nested = REVIEW.replace(
        "- {id: table, type: feature_group, label: Table, required: true}",
        "- {id: table, type: feature_group, label: Table, required: true}\n"
        "            - {id: model, type: llm, label: Model}",
    )
    assert factory_spec.text_problems(LLM_PICK) == []
    assert any(
        "cannot be a llm inside a list" in p for p in factory_spec.text_problems(nested)
    )


def _llm_pick_run(tmp_path, monkeypatch, models, *args, typed=()):
    _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(LLM_PICK)
    )
    monkeypatch.setattr(build, "llm_models", lambda ctx: models)
    return CliRunner().invoke(
        cli,
        ["factory", "run", "llm-pick", "--no-launch", *args],
        input="".join(f"{t}\n" for t in typed),
    )


def test_run_asks_an_llm_field_from_the_projects_chat_models(
    tmp_path, monkeypatch, logged_in
):
    done = _llm_pick_run(tmp_path, monkeypatch, llm_models(), typed=["bot", "2"])
    assert done.exit_code == 0, done.output
    assert "gpt-5.4" in done.output and "text-embedding" not in done.output
    doc = yaml.safe_load((tmp_path / "bot" / "system.yaml").read_text())
    assert doc["requirements"]["model"] == {
        "source": "EXTERNAL",
        "id": "openai/gpt-5.4",
    }


@pytest.mark.parametrize(
    ("models", "pick", "said"),
    [
        (
            llm_models(default_routable=False),
            {"source": "DEFAULT"},
            "default LLM, openai/gpt-5.4, cannot be called now",
        ),
        (llm_models(default_model=None), {"source": "DEFAULT"}, "no default LLM"),
        (
            llm_models(),
            {"source": "EXTERNAL", "id": "openai/text-embedding-3-small"},
            "does not serve the chat API",
        ),
        (
            llm_models(),
            {"source": "EXTERNAL", "id": "acme/big"},
            "not one of the project's models",
        ),
        (
            llm_models(available=False, reason="switched off"),
            {"source": "PROJECT", "id": "qwen"},
            "a Data Owner switches it on",
        ),
    ],
)
def test_answers_picking_an_llm_the_project_cannot_call_create_nothing(
    tmp_path, monkeypatch, logged_in, models, pick, said
):
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(json.dumps({"slug": "bot", "model": pick}))
    done = _llm_pick_run(tmp_path, monkeypatch, models, "--answers", str(answers))
    assert done.exit_code != 0
    assert "Model: " in done.output and said in done.output
    assert not (tmp_path / "bot").exists()


def test_a_default_that_serves_no_chat_api_is_refused(tmp_path, monkeypatch, logged_in):
    models = llm_models(
        default_model={"source": "EXTERNAL", "id": "openai/text-embedding-3-small"}
    )
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(json.dumps({"slug": "bot", "model": {"source": "DEFAULT"}}))
    done = _llm_pick_run(tmp_path, monkeypatch, models, "--answers", str(answers))
    assert done.exit_code != 0
    assert (
        "default LLM, openai/text-embedding-3-small, does not serve the chat API"
        in done.output
    )
    assert not (tmp_path / "bot").exists()


def test_answers_leaving_a_required_llm_out_take_the_project_default(
    tmp_path, monkeypatch, logged_in
):
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(json.dumps({"slug": "bot"}))
    done = _llm_pick_run(tmp_path, monkeypatch, llm_models(), "--answers", str(answers))
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "bot" / "system.yaml").read_text())
    assert doc["requirements"]["model"] == {"source": "DEFAULT"}


def test_answers_leaving_a_required_llm_out_start_at_a_configured_model_without_a_default(
    tmp_path, monkeypatch, logged_in
):
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(json.dumps({"slug": "bot"}))
    done = _llm_pick_run(
        tmp_path,
        monkeypatch,
        llm_models(default_model=None),
        "--answers",
        str(answers),
    )
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "bot" / "system.yaml").read_text())
    # The running model, before the stopped one the list holds too.
    assert doc["requirements"]["model"] == {
        "source": "EXTERNAL",
        "id": "openai/gpt-5.4",
    }


def test_answers_leaving_a_required_llm_out_need_a_default_or_a_model(
    tmp_path, monkeypatch, logged_in
):
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(json.dumps({"slug": "bot"}))
    done = _llm_pick_run(
        tmp_path,
        monkeypatch,
        llm_models(default_model=None, models=[]),
        "--answers",
        str(answers),
    )
    assert done.exit_code != 0
    assert "Model: " in done.output and "no default LLM" in done.output
    assert not (tmp_path / "bot").exists()


def test_an_llm_field_starts_at_the_default_else_the_first_configured_model():
    assert factory_spec.llm_start(llm_models()) == {"source": "DEFAULT"}
    stopped_first = llm_models(default_model=None)
    stopped_first["models"].reverse()
    assert factory_spec.llm_start(stopped_first) == {
        "source": "EXTERNAL",
        "id": "openai/gpt-5.4",
    }
    only_stopped = llm_models(default_model=None)
    only_stopped["models"] = [
        m for m in only_stopped["models"] if m["status"] != "RUNNING"
    ]
    assert factory_spec.llm_start(only_stopped) == {"source": "PROJECT", "id": "qwen"}
    unusable = llm_models(default_routable=False)
    assert factory_spec.llm_start(unusable) == {
        "source": "EXTERNAL",
        "id": "openai/gpt-5.4",
    }
    assert factory_spec.llm_start(llm_models(default_model=None, models=[])) == {
        "source": "DEFAULT"
    }
    assert factory_spec.llm_start(llm_models(available=False)) == {"source": "DEFAULT"}


def test_a_routable_default_missing_from_the_list_is_accepted():
    models = llm_models(default_model={"source": "SHARED", "id": "other/qwen"})
    assert factory_spec.llm_problem({"source": "DEFAULT"}, models) is None


@pytest.mark.parametrize("empty", ["", [], {}])
def test_an_empty_llm_answer_is_refused_even_when_optional(empty):
    field = {"id": "model", "type": "llm", "label": "Model"}
    assert factory_spec._field_problems(field, empty, "Model")
    assert factory_spec._field_problems(field, None, "Model") == []


OPTIONAL_LLM = LLM_PICK.replace(
    "- {id: model, type: llm, label: Model, required: true}",
    "- {id: mode, type: choice, label: Mode, default: local, options: [gateway, local]}\n"
    "        - {id: model, type: llm, label: Model}",
)


def _optional_llm_run(tmp_path, monkeypatch, models, *args, typed=()):
    _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(OPTIONAL_LLM)
    )
    monkeypatch.setattr(build, "llm_models", lambda ctx: models)
    return CliRunner().invoke(
        cli,
        ["factory", "run", "llm-pick", "--no-launch", *args],
        input="".join(f"{t}\n" for t in typed),
    )


def test_an_optional_llm_left_at_the_default_needs_no_gateway(
    tmp_path, monkeypatch, logged_in
):
    models = llm_models(available=False, reason="switched off", models=[])
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(
        json.dumps({"slug": "bot", "mode": "local", "model": {"source": "DEFAULT"}})
    )
    done = _optional_llm_run(tmp_path, monkeypatch, models, "--answers", str(answers))
    assert done.exit_code == 0, done.output
    (tmp_path / "asked").mkdir()
    asked = _optional_llm_run(
        tmp_path / "asked", monkeypatch, models, typed=["bot", "local", "1"]
    )
    assert asked.exit_code == 0, asked.output
    doc = yaml.safe_load((tmp_path / "asked" / "bot" / "system.yaml").read_text())
    assert doc["requirements"]["model"] == {"source": "DEFAULT"}


def test_an_optional_llm_picking_a_model_is_still_checked(
    tmp_path, monkeypatch, logged_in
):
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(
        json.dumps(
            {
                "slug": "bot",
                "mode": "gateway",
                "model": {"source": "EXTERNAL", "id": "acme/big"},
            }
        )
    )
    done = _optional_llm_run(
        tmp_path, monkeypatch, llm_models(), "--answers", str(answers)
    )
    assert done.exit_code != 0 and "not one of the project's models" in done.output


def test_an_optional_llm_left_out_starts_where_the_page_starts_it(
    tmp_path, monkeypatch, logged_in
):
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(json.dumps({"slug": "bot", "mode": "local"}))
    done = _optional_llm_run(
        tmp_path, monkeypatch, llm_models(default_model=None), "--answers", str(answers)
    )
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "bot" / "system.yaml").read_text())
    assert doc["requirements"]["model"] == {
        "source": "EXTERNAL",
        "id": "openai/gpt-5.4",
    }


def test_an_optional_llm_left_out_stays_at_the_default_when_the_models_cannot_be_listed(
    tmp_path, monkeypatch, logged_in
):
    def unlisted(ctx):
        raise click.ClickException(
            "Could not list the models of the project's LLM gateway"
        )

    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(json.dumps({"slug": "bot", "mode": "local"}))
    _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(OPTIONAL_LLM)
    )
    monkeypatch.setattr(build, "llm_models", unlisted)
    done = CliRunner().invoke(
        cli, ["factory", "run", "llm-pick", "--no-launch", "--answers", str(answers)]
    )
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "bot" / "system.yaml").read_text())
    assert doc["requirements"]["model"] == {"source": "DEFAULT"}


# The models section of the ontology factory: each LLM role on the gateway, the default, or local.
ONTOLOGY_MODELS = """\
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: ontology
title: Ontology
form:
  sections:
    - id: basics
      title: Basics
      fields:
        - {id: slug, type: slug, label: Name, required: true}
    - id: models
      title: Models
      collapsed: true
      fields:
        - {id: llm_mode, type: choice, label: LLM, default: gateway, options: [gateway, local]}
        - id: llm_gateway_model
          type: llm
          label: LLM on the LLM gateway
          required_when: {field: llm_mode, equals: gateway}
          sources: [PROJECT, EXTERNAL]
        - {id: llm_fast_mode, type: choice, label: Fast LLM, default: gateway, options: [gateway, local]}
        - id: llm_fast_gateway_model
          type: llm
          label: Fast LLM on the LLM gateway
          required_when: {field: llm_fast_mode, equals: gateway}
          sources: [PROJECT, EXTERNAL]
phases:
  - {key: build, label: Build}
build:
  instructions: Follow hops-ontology/references/auto_ontology/README.md.
"""

# No default, and only a model the ontology refuses and one the project cannot call.
NO_USABLE_MODEL = llm_models(default_model=None, models=[SHARED, BLOCKED])


def _ontology_run(tmp_path, monkeypatch, models, answers: dict):
    _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(ONTOLOGY_MODELS)
    )
    monkeypatch.setattr(build, "llm_models", lambda ctx: models)
    path = tmp_path.parent / f"{tmp_path.name}-answers.json"
    path.write_text(json.dumps({"slug": "onto", **answers}))
    return CliRunner().invoke(
        cli, ["factory", "run", "ontology", "--no-launch", "--answers", str(path)]
    )


def test_an_ontology_on_the_gateway_by_default_needs_a_usable_model_before_anything_is_created(
    tmp_path, monkeypatch, logged_in
):
    assert factory_spec.text_problems(ONTOLOGY_MODELS) == []
    done = _ontology_run(tmp_path, monkeypatch, NO_USABLE_MODEL, {})
    assert done.exit_code != 0
    assert "LLM on the LLM gateway: The project has no default LLM" in done.output
    assert not (tmp_path / "onto").exists()


def test_an_ontology_with_one_role_local_checks_only_the_gateway_one(
    tmp_path, monkeypatch, logged_in
):
    done = _ontology_run(tmp_path, monkeypatch, NO_USABLE_MODEL, {"llm_mode": "local"})
    assert done.exit_code != 0
    assert (
        "Error: Fast LLM on the LLM gateway: The project has no default" in done.output
    )
    assert "Error: LLM on the LLM gateway" not in done.output
    assert not (tmp_path / "onto").exists()
    (tmp_path / "fast").mkdir()
    usable = llm_models(default_model=None, models=[SHARED, BLOCKED, STOPPED])
    fast_local = _ontology_run(
        tmp_path / "fast",
        monkeypatch,
        usable,
        {"llm_fast_mode": "local", "llm_fast_gateway_model": {"source": "DEFAULT"}},
    )
    assert fast_local.exit_code == 0, fast_local.output
    doc = yaml.safe_load((tmp_path / "fast" / "onto" / "system.yaml").read_text())
    assert doc["requirements"]["llm_gateway_model"] == {
        "source": "PROJECT",
        "id": "qwen",
    }
    assert doc["requirements"]["llm_fast_gateway_model"] == {"source": "DEFAULT"}


def test_an_all_local_ontology_needs_no_model(tmp_path, monkeypatch, logged_in):
    local = {"llm_mode": "local", "llm_fast_mode": "local"}
    done = _ontology_run(tmp_path, monkeypatch, NO_USABLE_MODEL, local)
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "onto" / "system.yaml").read_text())
    assert doc["requirements"]["llm_gateway_model"] == {"source": "DEFAULT"}
    assert doc["requirements"]["llm_fast_gateway_model"] == {"source": "DEFAULT"}
    (tmp_path / "off").mkdir()
    off = llm_models(available=False, reason="switched off", models=[])
    assert _ontology_run(tmp_path / "off", monkeypatch, off, local).exit_code == 0


def test_the_definitions_own_llm_answer_is_the_one_checked(
    tmp_path, monkeypatch, logged_in
):
    fixed = LLM_PICK.replace(
        "build:\n  instructions: Build it.",
        "build:\n  instructions: Build it.\n  answers:\n    model: {source: EXTERNAL, id: acme/big}",
    )
    _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(fixed)
    )
    monkeypatch.setattr(build, "llm_models", lambda ctx: llm_models())
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(json.dumps({"slug": "bot", "model": {"source": "DEFAULT"}}))
    done = CliRunner().invoke(
        cli, ["factory", "run", "llm-pick", "--no-launch", "--answers", str(answers)]
    )
    assert (
        done.exit_code != 0
        and "acme/big is not one of the project's models" in done.output
    )
    assert not (tmp_path / "bot").exists()


def test_a_retry_of_a_recorded_system_does_not_check_its_picks_again(
    tmp_path, monkeypatch, logged_in
):
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(
        json.dumps({"slug": "bot", "model": {"source": "PROJECT", "id": "qwen"}})
    )
    first = _llm_pick_run(
        tmp_path, monkeypatch, llm_models(), "--answers", str(answers)
    )
    assert first.exit_code == 0, first.output
    gone = llm_models(models=[m for m in llm_models()["models"] if m["id"] != "qwen"])
    again = _llm_pick_run(tmp_path, monkeypatch, gone, "--answers", str(answers))
    assert "not one of the project's models" not in again.output


def test_answers_picking_a_stopped_model_are_accepted(tmp_path, monkeypatch, logged_in):
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(
        json.dumps({"slug": "bot", "model": {"source": "PROJECT", "id": "qwen"}})
    )
    done = _llm_pick_run(tmp_path, monkeypatch, llm_models(), "--answers", str(answers))
    assert done.exit_code == 0, done.output


def test_an_unavailable_model_is_neither_started_on_nor_accepted_but_a_stopped_one_is():
    only_blocked = llm_models(default_model=None, models=[BLOCKED])
    assert factory_spec.llm_start(only_blocked) == {"source": "DEFAULT"}
    assert factory_spec.llm_problem(
        {"source": "EXTERNAL", "id": "acme/big"}, only_blocked
    ) == (
        "The LLM acme/big is unavailable (PROJECT_PROVIDERS_BLOCKED): pick another model."
    )
    with_stopped = llm_models(default_model=None, models=[BLOCKED, STOPPED])
    assert factory_spec.llm_start(with_stopped) == {"source": "PROJECT", "id": "qwen"}
    assert (
        factory_spec.llm_problem({"source": "PROJECT", "id": "qwen"}, with_stopped)
        is None
    )


def test_answers_leaving_out_or_picking_an_unavailable_only_model_create_nothing(
    tmp_path, monkeypatch, logged_in
):
    models = llm_models(default_model=None, models=[BLOCKED])
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(json.dumps({"slug": "bot"}))
    left_out = _llm_pick_run(tmp_path, monkeypatch, models, "--answers", str(answers))
    assert left_out.exit_code != 0 and "no default LLM" in left_out.output
    answers.write_text(
        json.dumps({"slug": "bot", "model": {"source": "EXTERNAL", "id": "acme/big"}})
    )
    picked = _llm_pick_run(tmp_path, monkeypatch, models, "--answers", str(answers))
    assert picked.exit_code != 0
    assert "acme/big is unavailable (PROJECT_PROVIDERS_BLOCKED)" in picked.output
    assert not (tmp_path / "bot").exists()


def test_asking_shows_an_unavailable_model_with_its_reason_and_refuses_it(
    tmp_path, monkeypatch, logged_in
):
    models = llm_models(default_model=None, models=[BLOCKED, STOPPED])
    # Without a default to follow, 1 is the unavailable model and 2 the stopped qwen.
    done = _llm_pick_run(tmp_path, monkeypatch, models, typed=["bot", "1", "2"])
    assert done.exit_code == 0, done.output
    assert "unavailable: PROJECT_PROVIDERS_BLOCKED" in done.output
    assert "acme/big is unavailable" in done.output
    doc = yaml.safe_load((tmp_path / "bot" / "system.yaml").read_text())
    assert doc["requirements"]["model"] == {"source": "PROJECT", "id": "qwen"}


RUNNING = {
    "source": "EXTERNAL",
    "id": "openai/gpt-5.4",
    "name": "gpt-5.4",
    "apis": CHAT,
    "status": "RUNNING",
}
GPT = {"source": "EXTERNAL", "id": "openai/gpt-5.4"}
QWEN = {"source": "PROJECT", "id": "qwen"}
DEFAULT = {"source": "DEFAULT"}


def _enter(models: dict, **kwargs) -> tuple[dict, str]:
    """Answer the LLM question with Enter, and return the pick and what was shown."""
    with CliRunner().isolation(input="\n") as (out, _err, _both):
        pick = build.ask_llm(models, **kwargs)
    return pick, out.getvalue().decode()


@pytest.mark.parametrize(
    ("models", "kwargs", "expected"),
    [
        # A stopped project model listed before a running external one, no default.
        (llm_models(default_model=None, models=[STOPPED, RUNNING]), {}, GPT),
        (
            llm_models(default_model=None, models=[STOPPED, RUNNING]),
            {"required": False},
            GPT,
        ),
        (llm_models(), {}, DEFAULT),
        (llm_models(), {"default": QWEN}, QWEN),
        (
            llm_models(default_model=None, models=[STOPPED, RUNNING]),
            {"default": DEFAULT},
            GPT,
        ),
        (
            llm_models(default_model=None, models=[STOPPED, RUNNING]),
            {"default": {"source": "EXTERNAL", "id": "acme/big"}},
            GPT,
        ),
        (
            llm_models(default_model=None, models=[SHARED, STOPPED, RUNNING]),
            {"sources": ("PROJECT",)},
            QWEN,
        ),
    ],
)
def test_enter_takes_a_usable_preset_else_the_pick_the_page_starts_on(
    models, kwargs, expected
):
    pick, shown = _enter(models, **kwargs)
    assert pick == expected
    sources = kwargs.get("sources", factory_spec.LLM_SOURCES)
    if kwargs.get("default") != expected:
        assert pick == factory_spec.llm_start(models, sources)
    followable = factory_spec.llm_problem(DEFAULT, models) is None
    assert ("The project default model" in shown) == followable
    if "SHARED" not in sources:
        assert "other/llama" not in shown


def test_an_optional_llm_with_nothing_to_pick_stays_at_the_default_unasked():
    models = llm_models(default_model=None, models=[BLOCKED])
    pick, shown = _enter(models, required=False, question="Model")
    assert pick == DEFAULT
    assert "Choose" not in shown and "left at the project default" in shown
    with pytest.raises(click.ClickException, match="no default LLM"):
        _enter(models, question="Model")


def test_enter_in_the_factory_form_picks_what_an_answers_file_would(
    tmp_path, monkeypatch, logged_in
):
    models = llm_models(default_model=None, models=[STOPPED, RUNNING])
    done = _llm_pick_run(tmp_path, monkeypatch, models, typed=["bot", ""])
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "bot" / "system.yaml").read_text())
    assert doc["requirements"]["model"] == GPT
    (tmp_path / "optional").mkdir()
    optional = _optional_llm_run(
        tmp_path / "optional", monkeypatch, models, typed=["bot", "local", ""]
    )
    assert optional.exit_code == 0, optional.output
    assert "The project default model" not in optional.output
    doc = yaml.safe_load((tmp_path / "optional" / "bot" / "system.yaml").read_text())
    assert doc["requirements"]["model"] == GPT


OWN_MODELS = LLM_PICK.replace(
    "label: Model, required: true}",
    "label: Model, required: true, sources: [PROJECT, EXTERNAL]}",
)


def test_sources_limit_listing_start_and_validation_while_a_shared_default_is_followed():
    own = ("PROJECT", "EXTERNAL")
    models = llm_models(default_model=None, models=[SHARED, STOPPED])
    assert [m["id"] for m in factory_spec.llm_choices(models, own)] == ["qwen"]
    assert factory_spec.llm_start(models, own) == {"source": "PROJECT", "id": "qwen"}
    assert factory_spec.llm_start(models) == {"source": "SHARED", "id": "other/llama"}
    field = yaml.safe_load(OWN_MODELS)["form"]["sections"][0]["fields"][1]
    assert factory_spec._field_problems(
        field, {"source": "SHARED", "id": "other/llama"}, "Model"
    ) == [
        "Model: other/llama is a SHARED model; pick the project default or a PROJECT or EXTERNAL model."
    ]
    followed = llm_models(
        default_model={"source": "SHARED", "id": "other/llama"}, models=[SHARED]
    )
    assert factory_spec.llm_start(followed, own) == {"source": "DEFAULT"}
    assert factory_spec._field_problems(field, {"source": "DEFAULT"}, "Model") == []
    assert factory_spec.llm_problem({"source": "DEFAULT"}, followed) is None


def _own_models_run(tmp_path, monkeypatch, models, *args, typed=()):
    _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(OWN_MODELS)
    )
    monkeypatch.setattr(build, "llm_models", lambda ctx: models)
    return CliRunner().invoke(
        cli,
        ["factory", "run", "llm-pick", "--no-launch", *args],
        input="".join(f"{t}\n" for t in typed),
    )


def test_a_field_limited_to_its_projects_models_never_offers_or_takes_a_shared_one(
    tmp_path, monkeypatch, logged_in
):
    followed = llm_models(
        default_model={"source": "SHARED", "id": "other/llama"}, models=[SHARED]
    )
    asked = _own_models_run(tmp_path, monkeypatch, followed, typed=["bot", ""])
    assert asked.exit_code == 0, asked.output
    assert "shared other/llama" not in asked.output
    doc = yaml.safe_load((tmp_path / "bot" / "system.yaml").read_text())
    assert doc["requirements"]["model"] == {"source": "DEFAULT"}
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(
        json.dumps({"slug": "bot2", "model": {"source": "SHARED", "id": "other/llama"}})
    )
    refused = _own_models_run(
        tmp_path, monkeypatch, followed, "--answers", str(answers)
    )
    assert refused.exit_code != 0
    assert "other/llama is a SHARED model" in refused.output
    assert not (tmp_path / "bot2").exists()
    no_default = llm_models(default_model=None, models=[SHARED])
    answers.write_text(json.dumps({"slug": "bot3"}))
    left_out = _own_models_run(
        tmp_path, monkeypatch, no_default, "--answers", str(answers)
    )
    assert left_out.exit_code != 0 and "no default LLM" in left_out.output
    assert not (tmp_path / "bot3").exists()


def test_a_clone_keeping_the_llm_in_account_variables_is_refused_before_asking(
    tmp_path, monkeypatch, logged_in
):
    from hopsworks_common.core import env_var_api

    def no_account(*args, **kwargs):
        raise AssertionError("an account variable was asked for")

    monkeypatch.setattr(env_var_api, "EnvVarsApi", no_account)
    clone = """\
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: my-agent
title: My agent
form:
  sections:
    - id: system
      title: System
      fields:
        - {id: slug, type: slug, label: Name, required: true}
        - {id: llm_api_key, type: account_env, env: LLM_API_KEY, secret: true, label: API key}
phases:
  - {key: requirements, label: Requirements}
build:
  builtin: mlsystem
  answers: {system_type: agent, llm: account}
"""
    _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(clone)
    )
    done = CliRunner().invoke(
        cli, ["factory", "run", "my-agent", "--no-launch"], input="bot\nkey\n"
    )
    assert done.exit_code != 0
    assert "clone the current ml-agent factory" in done.output
    assert "API key" not in done.output
    assert not (tmp_path / "bot").exists()


def test_a_clone_of_the_earlier_semantic_factory_is_refused_before_asking(
    tmp_path, monkeypatch, logged_in
):
    """Its form saves an LLM address, model and key in the account, which the built app no longer reads."""
    from hopsworks_common.core import env_var_api

    def no_account(*args, **kwargs):
        raise AssertionError("an account variable was asked for")

    monkeypatch.setattr(env_var_api, "EnvVarsApi", no_account)
    clone = """\
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: my-semantic
title: My semantic layer
form:
  sections:
    - id: layer
      title: Layer
      fields:
        - {id: slug, type: slug, label: Name, required: true}
    - id: llm
      title: LLM
      fields:
        - {id: llm_url, type: account_env, env: LLM_URL, label: LLM address}
        - {id: llm_model, type: account_env, env: LLM_MODEL, label: LLM model}
        - {id: llm_api_key, type: account_env, env: LLM_API_KEY, secret: true, label: API key}
phases:
  - {key: requirements, label: Requirements}
build:
  builtin: analytics-semantic
"""
    _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(clone)
    )
    done = CliRunner().invoke(
        cli, ["factory", "run", "my-semantic", "--no-launch"], input="shop\nu\nm\nk\n"
    )
    assert done.exit_code != 0
    assert "clone the current analytics-semantic factory" in done.output
    assert "LLM address" not in done.output and "API key" not in done.output
    assert not (tmp_path / "shop").exists()


PICKER = """\
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: doc-picker
title: Documents and a semantic project
form:
  sections:
    - id: basics
      title: Basics
      fields:
        - {id: slug, type: slug, label: Name, required: true}
        - {id: documents, type: files, label: Documents, options: [glossary, guide, both, other]}
        - {id: semantic_project, type: semantic_project, label: Semantic project}
phases:
  - {key: build, label: Build}
build:
  instructions: Build it.
"""


def test_run_leaves_a_file_without_a_kind_for_the_system_to_classify(
    tmp_path, monkeypatch, logged_in
):
    _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(PICKER)
    )
    typed = [
        "wwi-docs",
        "y",  # add a file or directory
        "Resources/wwi_documents/wwi_order_desk_training.pptx",
        "manual",  # not an option, so asked again
        "",  # none: the system classifies it
        "",  # a directory? no, the name ends in a format the documents job reads
        "n",  # no second item
        "",  # a new semantic project
        "",  # named after the system
    ]

    done = CliRunner().invoke(
        cli, ["factory", "run", "doc-picker"], input="\n".join(typed) + "\n"
    )

    assert done.exit_code == 0, done.output
    assert (
        "Choose one of glossary, guide, both, other, or leave it empty." in done.output
    )
    doc = yaml.safe_load((tmp_path / "wwi-docs" / "system.yaml").read_text())
    assert doc["requirements"]["documents"] == [
        {"path": "Resources/wwi_documents/wwi_order_desk_training.pptx"}
    ]


def test_run_asks_for_files_and_a_semantic_project(tmp_path, monkeypatch, logged_in):
    _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(PICKER)
    )
    typed = [
        "wwi-docs",
        "y",  # add a file or directory
        "Resources/wwi_documents/wwi_glossary.pdf",
        "glossary",
        "",  # a directory? no, the name has an extension
        "y",
        "Resources/wwi_documents/notices",
        "other",
        "",  # a directory? yes
        "n",  # without its subdirectories
        "*.pdf",
        "*draft*, drafts/*",
        "n",
        "n",  # not a new semantic project
        "sales_semantic",
        "2052",
    ]
    done = CliRunner().invoke(
        cli, ["factory", "run", "doc-picker"], input="\n".join(typed) + "\n"
    )
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "wwi-docs" / "system.yaml").read_text())
    assert doc["requirements"] == {
        "slug": "wwi-docs",
        "documents": [
            {"path": "Resources/wwi_documents/wwi_glossary.pdf", "kind": "glossary"},
            {
                "path": "Resources/wwi_documents/notices",
                "kind": "other",
                "dir": True,
                "recursive": False,
                "include": ["*.pdf"],
                "exclude": ["*draft*", "drafts/*"],
            },
        ],
        "semantic_project": {"create": False, "name": "sales_semantic", "id": 2052},
    }
    new = CliRunner().invoke(
        cli,
        ["factory", "run", "doc-picker"],
        input="\n".join(["wwi-orders", "n", "y", "orders_semantic"]) + "\n",
    )
    assert new.exit_code == 0, new.output
    doc = yaml.safe_load((tmp_path / "wwi-orders" / "system.yaml").read_text())
    assert doc["requirements"] == {
        "slug": "wwi-orders",
        "semantic_project": {"create": True, "name": "orders_semantic"},
    }


def test_a_factory_can_require_platform_intelligence():
    needs = PICKER.replace("title:", "requires: [platform_intelligence]\ntitle:", 1)
    assert factory_spec.text_problems(needs) == []
    for wrong in ("[github]", "platform_intelligence"):
        assert any(
            "requires must be a list" in p
            for p in factory_spec.text_problems(
                needs.replace("[platform_intelligence]", wrong)
            )
        )


NO_DEFAULT = (
    "No LLM is configured for this project: ask a Data Owner of the project to set the "
    "project default model in Project settings > LLM Gateway, or a cluster admin to set "
    "the cluster default model."
)


@pytest.mark.parametrize(
    ("availability", "refused"),
    [
        ({"available": False, "mode": "GATEWAY", "reason": NO_DEFAULT}, True),
        ({"available": True, "mode": "GATEWAY", "model": "wwiprov/wwi-chat"}, False),
    ],
)
def test_a_factory_that_needs_platform_intelligence_runs_only_where_the_project_can_use_it(
    tmp_path, monkeypatch, logged_in, availability, refused
):
    _recording(monkeypatch, tmp_path)
    needs = PICKER.replace("title:", "requires: [platform_intelligence]\ntitle:", 1)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(needs)
    )
    asked = []
    monkeypatch.setattr(
        factory_api,
        "_platform_intelligence",
        lambda: asked.append("availability") or availability,
    )

    done = CliRunner().invoke(
        cli,
        ["factory", "run", "doc-picker", "--no-launch"],
        input="\n".join(["wwi-docs", "n", "y", ""]) + "\n",
    )

    assert asked == ["availability"]
    if refused:
        assert done.exit_code != 0
        assert (
            "the factory doc-picker needs Platform Intelligence, which this project "
            "cannot use: No LLM is configured for this project" in done.output
        )
        assert "Name" not in done.output
        assert not (tmp_path / "wwi-docs").exists()
    else:
        assert done.exit_code == 0, done.output
        assert (tmp_path / "wwi-docs" / "system.yaml").is_file()


def test_a_hopsworks_without_the_availability_endpoint_decides_at_registration(
    tmp_path, monkeypatch, logged_in
):
    from hopsworks_common.client.exceptions import RestAPIError

    _recording(monkeypatch, tmp_path)
    needs = PICKER.replace("title:", "requires: [platform_intelligence]\ntitle:", 1)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(needs)
    )
    response = mock.Mock(status_code=404, reason="Not Found", content=b"x")
    response.json.return_value = {"errorCode": 160000, "usrMsg": "not found"}

    def unknown():
        raise RestAPIError("url", response)

    monkeypatch.setattr(factory_api, "_platform_intelligence", unknown)

    done = CliRunner().invoke(
        cli,
        ["factory", "run", "doc-picker", "--no-launch"],
        input="\n".join(["wwi-docs", "n", "y", ""]) + "\n",
    )

    assert done.exit_code == 0, done.output
    assert (tmp_path / "wwi-docs" / "system.yaml").is_file()


def test_the_availability_is_asked_of_the_project(monkeypatch):
    from hopsworks_common import client

    answer = {"available": True, "mode": "GATEWAY", "model": "wwiprov/wwi-chat"}
    sent = mock.Mock(_project_id=119)
    sent._send_request.return_value = answer
    monkeypatch.setattr(client, "_get_instance", lambda: sent)

    assert factory_api._platform_intelligence() == answer
    sent._send_request.assert_called_once_with(
        "GET", ["project", 119, "platformIntelligence"]
    )


def _refusing(monkeypatch, status, code, message):
    from hopsworks_common.client.exceptions import RestAPIError

    response = mock.Mock(status_code=status, reason="refused", content=b"x")
    response.json.return_value = {"errorCode": code, "usrMsg": message}

    def refuse(ctx, target, name=None, factory=None):
        raise RestAPIError("url", response)

    monkeypatch.setattr(mlsystem, "register", refuse)


@pytest.mark.parametrize("existing", [False, True])
def test_hopsworks_refusing_the_registration_is_said_in_plain_words(
    tmp_path, monkeypatch, logged_in, existing
):
    _, launched = _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(PICKER)
    )
    _refusing(
        monkeypatch,
        403,
        factory.NEEDS_PLATFORM_INTELLIGENCE,
        "The factory doc-picker needs Platform Intelligence, which this project cannot "
        f"use: {NO_DEFAULT}",
    )
    if existing:
        (tmp_path / "wwi-docs" / "notes").mkdir(parents=True)

    done = CliRunner().invoke(
        cli,
        ["factory", "run", "doc-picker"],
        input="\n".join(["wwi-docs", "n", "y", ""]) + "\n",
    )

    assert done.exit_code != 0
    assert (
        "the factory doc-picker needs Platform Intelligence, which this project cannot "
        f"use: {NO_DEFAULT}" in done.output
    )
    assert "Metadata operation error" not in done.output
    assert launched == []
    # Nothing is left for a retry to resume past the registry's check.
    assert not (tmp_path / "wwi-docs" / "system.yaml").exists()
    assert (tmp_path / "wwi-docs" / "notes").is_dir() is existing
    again = CliRunner().invoke(cli, ["factory", "run", "doc-picker", "wwi-docs"])
    assert again.exit_code != 0
    assert "no system 'wwi-docs'" in again.output


def test_any_refusal_of_the_registration_leaves_nothing_recorded(
    tmp_path, monkeypatch, logged_in
):
    _, launched = _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(PICKER)
    )
    _refusing(
        monkeypatch,
        400,
        150111,
        "The factory version or definition digest does not match a stored definition",
    )

    done = CliRunner().invoke(
        cli,
        ["factory", "run", "doc-picker"],
        input="\n".join(["wwi-docs", "n", "y", ""]) + "\n",
    )

    assert done.exit_code != 0
    assert (
        "Hopsworks refused to register wwi-docs, so it is not recorded: "
        "The factory version or definition digest does not match"
    ) in done.output
    assert launched == []
    assert not (tmp_path / "wwi-docs").exists()


def test_a_registration_that_could_not_be_made_keeps_the_system_recorded(
    tmp_path, monkeypatch, logged_in
):
    _, launched = _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(PICKER)
    )

    def unplaced(ctx, target, name=None, factory=None):
        raise click.ClickException(
            f"{target} is neither in the project's HopsFS nor in a Git repository with an origin"
        )

    monkeypatch.setattr(mlsystem, "register", unplaced)
    done = CliRunner().invoke(
        cli,
        ["factory", "run", "doc-picker"],
        input="\n".join(["wwi-docs", "n", "y", ""]) + "\n",
    )

    assert done.exit_code == 0, done.output
    assert "hops factory system register" in done.output
    assert (tmp_path / "wwi-docs" / "system.yaml").is_file()
    assert launched == ["/hops-factory-doc-picker wwi-docs"]


OLDER = {
    "slug": "wwi-docs",
    "documents": [
        {
            "path": "Resources/wwi_documents",
            "kinds": ["glossary", "guide"],
            "scan": True,
            "include": "*.pdf, *.docx",
            "exclude": "drafts/*",
            "language": "en",
            "role_addresses": ["planering"],
        },
        {
            "path": "Resources/wwi_documents/wwi_codes.xlsx",
            "kinds": ["glossary"],
            "scan": False,
            "include": "*.xlsx",
            "language": "sv",
            "role_addresses": ["lager"],
        },
        {
            "path": "Resources/wwi/orders.v2",
            "kinds": ["other"],
            "recursive": False,
            "include": "*.md",
            "exclude": "",
        },
    ],
}


@pytest.mark.parametrize(
    ("semantic_project", "expected"),
    [
        ("sales_semantic", {"create": False, "name": "sales_semantic", "id": 2052}),
        ("orders_semantic", {"create": True, "name": "orders_semantic"}),
    ],
)
def test_reopening_older_answers_keeps_what_is_not_asked(
    tmp_path, monkeypatch, semantic_project, expected
):
    _recording(monkeypatch, tmp_path)
    older = {**OLDER, "semantic_project": semantic_project}
    picker = (
        PICKER
        + f"presets:\n  - id: older\n    label: Older answers\n    answers: {json.dumps(older)}\n"
    )
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(picker)
    )
    project = mock.Mock()
    project.get_semantic_layer_api.return_value.get_project.side_effect = lambda name: (
        SimpleNamespace(id=2052, name=name) if name == "sales_semantic" else None
    )
    monkeypatch.setattr(session, "get_project", lambda ctx: project)

    # Every question taken at the preset's answer.
    done = CliRunner().invoke(
        cli, ["factory", "run", "doc-picker", "--preset", "older"], input="\n" * 30
    )

    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "wwi-docs" / "system.yaml").read_text())
    assert doc["requirements"]["documents"] == [
        {
            "path": "Resources/wwi_documents",
            "kind": "both",
            "dir": True,
            "scan": True,
            "include": ["*.pdf", "*.docx"],
            "exclude": ["drafts/*"],
            "language": "en",
            "role_addresses": ["planering"],
        },
        {
            "path": "Resources/wwi_documents/wwi_codes.xlsx",
            "kind": "glossary",
            "scan": False,
            "language": "sv",
            "role_addresses": ["lager"],
        },
        {
            "path": "Resources/wwi/orders.v2",
            "kind": "other",
            "dir": True,
            "recursive": False,
            "include": ["*.md"],
        },
    ]
    assert doc["requirements"]["semantic_project"] == expected


@pytest.mark.parametrize(
    ("typed", "expected"),
    [
        (["", "", "", "", ""], None),
        (
            ["", "", "n", "", "2052"],
            {"create": False, "name": "sales_semantic", "id": 2052},
        ),
        (["", "", "y", ""], {"create": True, "name": "sales_semantic"}),
    ],
    ids=["defaults", "the-projects-own", "new"],
)
def test_an_older_semantic_project_name_stays_unresolved_when_the_lookup_fails(
    tmp_path, monkeypatch, typed, expected
):
    from hopsworks_common.client.exceptions import RestAPIError

    _recording(monkeypatch, tmp_path)
    older = {"slug": "wwi-docs", "documents": [], "semantic_project": "sales_semantic"}
    picker = (
        PICKER
        + f"presets:\n  - id: older\n    label: Older answers\n    answers: {json.dumps(older)}\n"
    )
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(picker)
    )
    response = mock.Mock(status_code=503, reason="unavailable", content=b"x")
    response.json.return_value = {"errorCode": 590000, "usrMsg": "try again"}

    def unavailable(name):
        raise RestAPIError("url", response)

    project = mock.Mock()
    project.get_semantic_layer_api.return_value.get_project.side_effect = unavailable
    monkeypatch.setattr(session, "get_project", lambda ctx: project)

    done = CliRunner().invoke(
        cli,
        ["factory", "run", "doc-picker", "--preset", "older"],
        input="\n".join(typed) + "\n",
    )

    assert "Could not look up the semantic project sales_semantic" in done.output
    written = tmp_path / "wwi-docs" / "system.yaml"
    if expected is None:
        assert done.exit_code != 0, done.output
        assert not written.exists()
        return
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load(written.read_text())
    assert doc["requirements"]["semantic_project"] == expected


@pytest.mark.parametrize(
    ("item", "directory"),
    [
        ({"path": "Resources/wwi/orders.v2"}, True),
        ({"path": "Resources/wwi/orders"}, True),
        ({"path": "Resources/wwi/orders.csv"}, True),
        ({"path": "Resources/wwi/orders.PDF"}, False),
        ({"path": "Resources/wwi/orders.markdown"}, False),
        ({"path": "Resources/wwi/order_desk_training.pptx"}, False),
        ({"path": "Resources/wwi/orders.v2", "dir": False}, False),
        ({"path": "Resources/wwi/orders.md", "dir": True}, True),
    ],
)
def test_an_item_without_dir_is_a_directory_unless_a_read_format_ends_its_name(
    item, directory
):
    assert factory_spec.file_is_directory(item) is directory


def test_a_preset_directory_made_a_file_loses_its_directory_settings_only(
    tmp_path, monkeypatch, logged_in
):
    _recording(monkeypatch, tmp_path)
    shared = {"scan": True, "language": "sv", "role_addresses": ["lager"]}
    listed = {
        "slug": "wwi-docs",
        "documents": [
            {
                "path": "Resources/wwi_documents",
                "kind": "both",
                "dir": True,
                "recursive": False,
                "include": ["report,final.pdf"],
                "exclude": ["drafts/*"],
                **shared,
            },
            {
                "path": "Resources/wwi_documents/handbooks",
                "kind": "guide",
                "dir": True,
                "recursive": False,
                "include": ["*.pdf"],
                "exclude": ["drafts/*"],
                **shared,
            },
        ],
        "semantic_project": {"create": True},
    }
    picker = (
        PICKER
        + f"presets:\n  - id: listed\n    label: Listed\n    answers: {json.dumps(listed)}\n"
    )
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(picker)
    )
    typed = [
        "",  # the name
        *[""] * 7,  # the first directory, every answer the preset's
        "",  # a second item
        "Resources/notes.txt",
        "",  # what it is: guide
        "n",  # not a directory
        "",  # no third item
        "",  # a new semantic project
        "",  # named after the system
    ]

    done = CliRunner().invoke(
        cli,
        ["factory", "run", "doc-picker", "--preset", "listed", "--no-launch"],
        input="\n".join(typed) + "\n",
    )

    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "wwi-docs" / "system.yaml").read_text())
    assert doc["requirements"]["documents"] == [
        listed["documents"][0],
        {"path": "Resources/notes.txt", "kind": "guide", **shared},
    ]


@pytest.mark.parametrize(
    ("pattern", "problem"),
    [
        ("drafts/*", None),
        ("orders..pdf", None),
        ("x" * factory_spec.MAX_PATTERN, None),
        ("\U0001f4e6" * factory_spec.MAX_PATTERN, None),
        ("", "is empty"),
        (" ", "is empty"),
        ("\u00a0", "is empty"),
        ("\t\t", "is empty"),
        (" *.md", "starts or ends with a space"),
        ("*.md ", "starts or ends with a space"),
        ("\t*.md", "starts or ends with a space"),
        ("*.md\t", "starts or ends with a space"),
        ("\u00a0*.md", "starts or ends with a space"),
        ("*.md\u00a0", "starts or ends with a space"),
        ("*.md\u202f", "starts or ends with a space"),
        ("\n*.md", "starts or ends with a space"),
        ("*.md\x85", "starts or ends with a space"),
        ("\x1c*.md", "starts or ends with a space"),
        ("wwi order guide*.md", None),
        ("wwi\u00a0orders/*.md", None),
        ("\ufeff*.md", None),
        ("x" * (factory_spec.MAX_PATTERN + 1), "longer than 200 characters"),
        ("\U0001f4e6" * (factory_spec.MAX_PATTERN + 1), "longer than 200 characters"),
        ("x" * 100 + " " + "x" * 100, "longer than 200 characters"),
        ("a\tb", "control character"),
        ("a\x7fb", "control character"),
        ("a\x85b", "control character"),
        ("/Projects/sales/*", "is absolute"),
        ("../*", "leaves the directory"),
        ("orders/../../x", "leaves the directory"),
    ],
    ids=[
        "plain",
        "dots-in-a-name",
        "200-characters",
        "200-emoji",
        "empty",
        "blank",
        "no-break-space-alone",
        "tabs-alone",
        "space-first",
        "space-last",
        "tab-first",
        "tab-last",
        "no-break-space-first",
        "no-break-space-last",
        "narrow-no-break-space-last",
        "newline-first",
        "next-line-last",
        "file-separator-first",
        "space-inside",
        "no-break-space-inside",
        "zero-width-no-break-space-first",
        "201-characters",
        "201-emoji",
        "201-characters-with-a-space-inside",
        "tab",
        "delete",
        "c1-control",
        "absolute",
        "climbs-out",
        "climbs-out-inside",
    ],
)
def test_a_pattern_is_refused_as_the_backend_refuses_it(pattern, problem):
    item = {"path": "Resources/wwi_documents", "dir": True, "kind": "guide"}
    found = factory_spec.files_problems(
        [{**item, "include": [pattern]}], ["guide"], "Documents"
    )
    if problem is None:
        assert found == []
    else:
        assert len(found) == 1 and problem in found[0], found
        assert "\t" not in found[0] and "\x85" not in found[0]


@pytest.mark.parametrize(
    ("path", "problem"),
    [
        ("Users", "Users holds every member's home: choose a directory in your own."),
        ("Users/", "Users holds every member's home: choose a directory in your own."),
        ("Users/meb10000/wwi_handbooks", None),
        (
            "Resources/wwi_documents/wwi_50%_discounts.md",
            "not a path in the project as its datasets name it",
        ),
        (
            "Resources/wwi_documents/q1:returns",
            "not a path in the project as its datasets name it",
        ),
        (
            "Resources\\wwi_documents",
            "not a path in the project as its datasets name it",
        ),
        (
            "Resources/wwi\tdocuments",
            "not a path in the project as its datasets name it",
        ),
        (
            "Projects/other/Resources",
            "not a path in the project as its datasets name it",
        ),
        (
            "Resources//wwi_documents",
            "not a path in the project as its datasets name it",
        ),
        (
            "Resources/./wwi_documents",
            "not a path in the project as its datasets name it",
        ),
        ("Resources/wwi_documents/", None),
    ],
)
def test_a_path_the_ontology_app_refuses_is_refused_with_its_reason(path, problem):
    found = factory_spec.files_problems(
        [{"path": path, "dir": True, "kind": "guide"}], ["guide"], "Documents"
    )
    if problem is None:
        assert found == []
    else:
        assert len(found) == 1 and problem in found[0], found
        assert "\t" not in found[0]


def test_create_writes_the_system_and_its_build_command(
    tmp_path, monkeypatch, logged_in
):
    registered, launched = _recording(monkeypatch, tmp_path)
    answers = tmp_path / "answers.json"
    answers.write_text(
        json.dumps(
            {
                "name": "q3-review",
                "question": "why",
                "cadence": "daily",
                "compare": {"weeks": 9},
            }
        )
    )
    done = CliRunner().invoke(
        cli, ["factory", "run", "churn-review", "--answers", str(answers)]
    )
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "q3-review" / "system.yaml").read_text())
    assert doc["factory"]["name"] == "churn-review"
    assert doc["factory"]["version"] == 2
    assert [p["key"] for p in doc["factory"]["phases"]] == ["build", "verify"]
    assert doc["requirements"] == {
        "name": "q3-review",
        "question": "why",
        "cadence": "daily",
        "compare": {"weeks": 9},
    }
    assert doc["build"] == {"status": "pending"} and doc["verify"] == {
        "status": "pending"
    }
    command = (
        tmp_path / "q3-review" / ".claude" / "commands" / "hops-factory-churn-review.md"
    ).read_text()
    assert "Build a {dashboard} over the chosen tables." in command
    assert "**hops-superset**" in command and "`build` (Build)" in command
    assert registered == [("q3-review", "q3-review", "churn-review")]
    assert launched == ["/hops-factory-churn-review q3-review"]


def test_a_blueprints_phase_minutes_replace_the_factorys_estimates(
    tmp_path, monkeypatch, logged_in
):
    _recording(monkeypatch, tmp_path)
    answers = tmp_path / "answers.json"
    answers.write_text(
        json.dumps(
            {
                "name": "q3-review",
                "question": "why",
                "cadence": "daily",
                "compare": {"weeks": 9},
                # As a preset's fixed answers send them.
                "phase_minutes": {"build": 3},
            }
        )
    )
    done = CliRunner().invoke(
        cli, ["factory", "run", "churn-review", "--answers", str(answers)]
    )
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "q3-review" / "system.yaml").read_text())
    assert doc["factory"]["phases"] == [
        {"key": "build", "label": "Build", "minutes": 3},
        {"key": "verify", "label": "Verify"},
    ]
    assert "phase_minutes" not in doc["requirements"]


def test_the_finetune_factory_writes_its_lora_requirements(
    tmp_path, monkeypatch, logged_in
):
    resources = (
        Path(__file__).resolve().parents[4]
        / "hopsworks-ee/hopsworks-common/src/main/resources/factories"
    )
    if not resources.is_dir():
        pytest.skip("hopsworks-ee is not beside this checkout")
    registered, launched = _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(build, "llm_models", lambda ctx: llm_models())
    text = (resources / "ml-finetune.yaml").read_text()
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(text, version=1)
    )
    answers = tmp_path / "answers.json"
    answers.write_text(
        json.dumps(
            {
                "slug": "support-qwen",
                "description": "answer support tickets in our tone",
                "model": {"base": "Qwen/Qwen2.5-7B-Instruct"},
                "data": {"source": "files", "dataset": "Resources/tickets.jsonl"},
                "compute": {"runtime": "ray", "workers": 2, "gpus_per_worker": 4},
                "lora": {"quantization": "nf4", "r": 32, "alpha": 64},
            }
        )
    )
    done = CliRunner().invoke(
        cli, ["factory", "run", "ml-finetune", "--answers", str(answers)]
    )
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "support-qwen" / "system.yaml").read_text())
    requirements = doc["requirements"]
    assert requirements["model"]["base"] == "Qwen/Qwen2.5-7B-Instruct"
    assert requirements["compute"]["runtime"] == "ray"
    assert requirements["lora"]["quantization"] == "nf4"
    assert requirements["lora"]["r"] == 32
    assert [p["key"] for p in doc["factory"]["phases"]] == [
        "reqs",
        "data",
        "baseline",
        "training",
        "evaluation",
        "serving",
        "app",
        "verify",
    ]
    command = (
        tmp_path
        / "support-qwen"
        / ".claude"
        / "commands"
        / "hops-factory-ml-finetune.md"
    ).read_text()
    assert "**hops-online-inference**" in command
    assert "ray-torch-training-pipeline" in command
    assert launched == ["/hops-factory-ml-finetune support-qwen"]
    assert registered == [("support-qwen", "support-qwen", "ml-finetune")]


def test_the_rag_factory_writes_its_directories_and_retrieval(
    tmp_path, monkeypatch, logged_in
):
    resources = (
        Path(__file__).resolve().parents[4]
        / "hopsworks-ee/hopsworks-common/src/main/resources/factories"
    )
    if not resources.is_dir():
        pytest.skip("hopsworks-ee is not beside this checkout")
    registered, launched = _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(build, "llm_models", lambda ctx: llm_models())
    text = (resources / "ml-rag.yaml").read_text()
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(text, version=1)
    )
    answers = tmp_path / "answers.json"
    answers.write_text(
        json.dumps(
            {
                "slug": "policy-search",
                "description": "answer staff questions about our HR policies",
                "documents": {"directories": ["Resources/policies", "Resources/hr"]},
                "embedding": {"model": "BAAI/bge-m3"},
                "retrieval": {"k": "auto"},
                "serving": {"architecture": "one_app"},
            }
        )
    )
    done = CliRunner().invoke(
        cli, ["factory", "run", "ml-rag", "--answers", str(answers)]
    )
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "policy-search" / "system.yaml").read_text())
    requirements = doc["requirements"]
    assert requirements["documents"]["directories"] == [
        "Resources/policies",
        "Resources/hr",
    ]
    assert requirements["embedding"]["model"] == "BAAI/bge-m3"
    assert requirements["serving"]["architecture"] == "one_app"
    assert [p["key"] for p in doc["factory"]["phases"]] == [
        "reqs",
        "survey",
        "index",
        "retrieval",
        "agent",
        "app",
        "verify",
    ]
    command = (
        tmp_path / "policy-search" / ".claude" / "commands" / "hops-factory-ml-rag.md"
    ).read_text()
    assert "**hops-agent-deployment**" in command
    assert "find_neighbors" in command
    assert launched == ["/hops-factory-ml-rag policy-search"]
    assert registered == [("policy-search", "policy-search", "ml-rag")]


def test_the_custom_factory_records_the_new_factory_and_its_checks(
    tmp_path, monkeypatch, logged_in
):
    resources = (
        Path(__file__).resolve().parents[4]
        / "hopsworks-ee/hopsworks-common/src/main/resources/factories"
    )
    if not resources.is_dir():
        pytest.skip("hopsworks-ee is not beside this checkout")
    registered, launched = _recording(monkeypatch, tmp_path)
    text = (resources / "custom-factory.yaml").read_text()
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(text, version=1)
    )
    answers = tmp_path / "answers.json"
    answers.write_text(
        json.dumps(
            {
                "slug": "churn-models",
                "description": "predict which customers churn next month",
                "new_factory": {"title": "Churn models", "purpose": ["ml"]},
            }
        )
    )
    done = CliRunner().invoke(
        cli, ["factory", "run", "custom-factory", "--answers", str(answers)]
    )
    assert done.exit_code == 0, done.output
    doc = yaml.safe_load((tmp_path / "churn-models" / "system.yaml").read_text())
    requirements = doc["requirements"]
    assert requirements["system_type"] == "factory"
    assert requirements["new_factory"]["purpose"] == ["ml"]
    assert [p["key"] for p in doc["factory"]["phases"]] == [
        "reqs",
        "design",
        "write",
        "publish",
        "verify",
    ]
    command = (
        tmp_path
        / "churn-models"
        / ".claude"
        / "commands"
        / "hops-factory-custom-factory.md"
    ).read_text()
    assert "**hops-factory**" in command
    assert "hops factory validate factory.yaml" in command
    assert launched == ["/hops-factory-custom-factory churn-models"]
    assert registered == [("churn-models", "churn-models", "custom-factory")]


@pytest.mark.parametrize(
    ("value", "ok"),
    [
        (["Resources/docs", "Jupyter/papers/"], True),
        (["/Projects/p/Resources/docs"], False),
        (["Resources/../../etc"], False),
        (["/"], False),
        ("Resources/docs", False),
    ],
)
def test_a_directories_answer_names_directories_in_the_project(value, ok):
    field = {"id": "dirs", "type": "directories", "label": "Directories"}
    assert (factory_spec._field_problems(field, value, "Directories") == []) == ok


def test_rerunning_the_answers_resumes_with_the_recorded_version(
    tmp_path, monkeypatch, logged_in
):
    registered, launched = _recording(monkeypatch, tmp_path)
    answers = tmp_path / "answers.json"
    answers.write_text(json.dumps({"name": "q3-review", "question": "why"}))
    run = ["factory", "run", "churn-review", "--answers", str(answers)]
    assert CliRunner().invoke(cli, run).exit_code == 0
    newer = REVIEW.replace(
        "Build a {dashboard} over the chosen tables.", "Build something else."
    )
    asked = []

    def get(name, version=None):
        asked.append(version)
        return _definition() if version == 2 else _definition(newer, 3)

    monkeypatch.setattr(factory_api, "_get", get)
    again = CliRunner().invoke(cli, run)
    assert again.exit_code == 0, again.output
    assert 2 in asked
    command = (
        tmp_path / "q3-review" / ".claude" / "commands" / "hops-factory-churn-review.md"
    ).read_text()
    assert "Build a {dashboard} over the chosen tables." in command
    doc = yaml.safe_load((tmp_path / "q3-review" / "system.yaml").read_text())
    assert doc["factory"]["version"] == 2
    assert len(registered) == 1


def test_create_refuses_answers_the_form_would_refuse(tmp_path, monkeypatch, logged_in):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(factory_api, "_get", lambda name, version=None: _definition())
    answers = tmp_path / "answers.json"
    answers.write_text(json.dumps({"name": "Bad Name"}))
    done = CliRunner().invoke(
        cli, ["factory", "run", "churn-review", "--answers", str(answers)]
    )
    assert done.exit_code != 0 and "Name must be lowercase" in done.output
    assert not (tmp_path / "Bad Name").exists()


CHANGED = (
    REVIEW
    + """\
changes:
  - id: drop-week
    label: Drop a week
    instructions: Remove the week from the review and rebuild the dashboard.
    form:
      sections:
        - id: pick
          title: Week
          fields:
            - {id: week, type: entry, label: Week, from: outputs.weeks, value: name, fill: true}
            - {id: note, type: text, label: Note}
"""
)


def test_a_change_is_recorded_as_a_pending_request_then_the_build_resumes(
    tmp_path, monkeypatch, logged_in
):
    registered, launched = _recording(monkeypatch, tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(CHANGED)
    )
    system = tmp_path / "q3-review"
    system.mkdir()
    (system / "system.yaml").write_text(
        yaml.safe_dump(
            {
                "factory": {"name": "churn-review", "version": 2},
                "system": {"slug": "q3-review"},
                "outputs": {"weeks": [{"name": "w1", "note": "old"}, {"name": "w2"}]},
            }
        )
    )
    run = ["factory", "run", "churn-review", "q3-review", "--change"]
    # The entry's own values are the defaults of the questions after it.
    done = CliRunner().invoke(cli, [*run, "drop-week"], input="w1\n\n")
    assert done.exit_code == 0, done.output
    [request] = yaml.safe_load((system / "system.yaml").read_text())["changes"]
    assert request.pop("at")
    assert request == {
        "id": "drop-week",
        "label": "Drop a week",
        "answers": {"week": "w1", "note": "old"},
        "instructions": "Remove the week from the review and rebuild the dashboard.",
        "status": "pending",
    }
    assert launched == ["/hops-factory-churn-review q3-review"]

    answers = tmp_path / "answers.json"
    answers.write_text(json.dumps({"week": "w9"}))
    wrong = CliRunner().invoke(cli, [*run, "drop-week", "--answers", str(answers)])
    assert wrong.exit_code != 0 and "w9 is not in system.yaml" in wrong.output
    unknown = CliRunner().invoke(cli, [*run, "rename"])
    assert unknown.exit_code != 0 and "this factory has drop-week" in unknown.output
    nowhere = CliRunner().invoke(
        cli, ["factory", "run", "churn-review", "--change", "drop-week"]
    )
    assert nowhere.exit_code != 0 and "a recorded system" in nowhere.output
    assert len(yaml.safe_load((system / "system.yaml").read_text())["changes"]) == 1


def test_a_change_form_is_checked_as_a_change():
    assert factory_spec.text_problems(CHANGED) == []
    found = factory_spec.text_problems(
        CHANGED.replace(
            "    instructions: Remove the week from the review and rebuild the dashboard.\n",
            "",
        )
    )
    assert any("instructions are required" in p for p in found)
    # An entry picks from a system that exists, so a create form cannot have one.
    found = factory_spec.text_problems(
        REVIEW.replace(
            "{id: question, type: textarea,",
            "{id: week, type: entry, label: Week, from: outputs.weeks}\n        - {id: question, type: textarea,",
        )
    )
    assert any("cannot be an entry" in p for p in found)
    assert factory_spec.items_at(
        {"marts": [{"jobs": [{"name": "a"}]}, {"jobs": [{"name": "b"}]}]}, "marts.jobs"
    ) == [{"name": "a"}, {"name": "b"}]


CLONE = """\
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: fraud-ml
title: Fraud ML system
form:
  sections:
    - id: system
      title: System
      fields:
        - {id: slug, type: slug, label: Name, required: true}
        - {id: description, type: textarea, label: "What should it predict?", required: true}
        - {id: regulator, type: text, label: Regulator to report to}
phases:
  - {key: requirements, label: Requirements}
build:
  builtin: mlsystem
  answers: {system_type: batch, repo: new}
  instructions: Write a model card for the regulator.
"""


def test_a_clone_of_a_built_in_builds_with_it_and_records_itself(
    tmp_path, monkeypatch, logged_in
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(CLONE, version=3)
    )
    seen = {}

    def built_in(ctx, answers, launch):
        seen["answers"] = answers
        seen["no_launch"] = not launch
        target = tmp_path / "fraud"
        target.mkdir()
        (target / "system.yaml").write_text(
            yaml.safe_dump(
                {"system": {"slug": "fraud"}, "requirements": {"status": "pending"}}
            )
        )
        factory_spec.record_factory(ctx.meta.get(factory_spec.META), target)
        seen["factory"] = factory_spec.factory_name(ctx, "ml-batch")

    monkeypatch.setattr(factory.build, "create", built_in)
    answers = tmp_path / "answers.json"
    answers.write_text(
        json.dumps(
            {
                "slug": "fraud",
                "description": "which payments are fraud",
                "regulator": "FI",
            }
        )
    )
    done = CliRunner().invoke(
        cli, ["factory", "run", "fraud-ml", "--answers", str(answers), "--no-launch"]
    )
    assert done.exit_code == 0, done.output
    assert seen["answers"] == {
        "slug": "fraud",
        "description": "which payments are fraud",
        "system_type": "batch",
        "repo": "new",
    }
    assert seen["no_launch"] is True
    assert seen["factory"] == "fraud-ml"
    doc = yaml.safe_load((tmp_path / "fraud" / "system.yaml").read_text())
    # The digest of the definition text fetched, which registration sends with the version.
    assert doc["factory"] == {
        "name": "fraud-ml",
        "version": 3,
        "digest": hashlib.sha256(CLONE.encode()).hexdigest(),
        "instructions": "Write a model card for the regulator.",
    }
    assert doc["requirements"] == {"status": "pending", "extra": {"regulator": "FI"}}


def test_the_streaming_factorys_example_builds_with_its_engines(
    tmp_path, monkeypatch, logged_in
):
    resources = (
        Path(__file__).resolve().parents[4]
        / "hopsworks-ee/hopsworks-common/src/main/resources/factories"
    )
    if not resources.is_dir():
        pytest.skip("hopsworks-ee is not beside this checkout")
    text = (resources / "ml-streaming.yaml").read_text()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(text, version=1)
    )
    seen = {}

    def built_in(ctx, answers, launch):
        seen["answers"] = answers
        target = tmp_path / answers["slug"]
        target.mkdir()
        (target / "system.yaml").write_text(
            yaml.safe_dump({"system": {"slug": answers["slug"]}, "requirements": {}})
        )
        factory_spec.record_factory(ctx.meta.get(factory_spec.META), target)

    monkeypatch.setattr(factory.build, "create", built_in)
    done = CliRunner().invoke(
        cli,
        [
            "factory",
            "run",
            "ml-streaming",
            "--preset",
            "debitcard-example",
            "--no-launch",
        ],
        # Every question offers the preset's answer as its default.
        input="\n" * 40,
    )
    assert done.exit_code == 0, done.output
    answers = seen["answers"]
    assert answers["example"] == "debitcard-example"
    assert answers["system_type"] == "realtime"
    assert answers["reference_code"].endswith("/references/debitcard")
    doc = yaml.safe_load((tmp_path / "debitcard-example" / "system.yaml").read_text())
    assert doc["requirements"]["extra"]["pipelines"] == {
        "batch_cadence": "daily",
        "window_minutes": 60,
    }
    instructions = doc["factory"]["instructions"]
    assert "dbt" in instructions and "Structured Streaming" in instructions


# endregion


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2025-01-01", "2025-01-01T00:00Z"),
        ("2025-01-01T06:30Z", "2025-01-01T06:30Z"),
        ("2025-01-01T08:30+02:00", "2025-01-01T06:30Z"),
        ("2025-01-01 06:30", "2025-01-01T06:30Z"),
        ("yesterday", None),
        ("", None),
    ],
)
def test_a_datetime_answer_is_an_instant_in_utc(value, expected):
    assert factory_spec.utc_instant(value) == expected
    field = {"id": "start", "type": "datetime", "label": "Start"}
    problems = factory_spec._field_problems(field, value or None, "Start")
    assert bool(problems) == (bool(value) and expected is None)


@pytest.mark.parametrize("recorded", ["ml-streaming", "churn-review"])
def test_a_resumed_build_registers_with_the_factory_its_system_yaml_records(
    tmp_path, monkeypatch, recorded
):
    from hopsworks.cli.commands import build

    (tmp_path / "system.yaml").write_text(
        yaml.safe_dump(
            {
                "factory": {"name": recorded, "version": 3, "digest": "d"},
                "system": {"name": "Fraud"},
                "requirements": {"system_type": "realtime"},
            }
        ),
        encoding="utf-8",
    )
    registered = []
    monkeypatch.setattr(
        mlsystem, "register", lambda ctx, path, name, f: registered.append(f)
    )
    # A resumed build has no `hops factory run` context.
    build._register(mock.Mock(meta={}), build._System(tmp_path))
    assert registered == [recorded]


def test_without_a_recorded_factory_the_built_in_name_is_used(tmp_path):
    assert factory_spec.factory_name(None, "ml-batch", tmp_path) == "ml-batch"


def test_trust_records_a_directory_once(tmp_path, monkeypatch):
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path))
    system = tmp_path / "fraud"
    system.mkdir()
    factory_spec.trust(system)
    factory_spec.trust(system)
    listing = tmp_path / ".hops" / "claude-trusted-dirs"
    assert listing.read_text().splitlines() == [str(system.resolve())]


@pytest.mark.parametrize(
    ("answer", "new"),
    [
        (None, True),
        ({"create": True}, True),
        ({"create": False, "url": "https://github.com/acme/thirdparty"}, False),
        ("https://github.com/acme/thirdparty", False),
    ],
)
def test_only_a_new_repository_counts_as_created(answer, new):
    assert factory_spec.creates_repo(answer) is new


@pytest.mark.parametrize(
    ("answer", "trusted"),
    [
        (None, True),
        ({"create": False, "url": "https://github.com/acme/thirdparty"}, False),
    ],
)
def test_a_layer_trusts_only_a_work_tree_it_created(
    tmp_path, monkeypatch, answer, trusted
):
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path))
    repo = tmp_path / "hops-sales"
    analytics._trust_new(repo, {"repo": answer} if answer else {}, fresh=True)
    listing = tmp_path / ".hops" / "claude-trusted-dirs"
    assert listing.exists() is trusted
    # A work tree that was already there is never added.
    analytics._trust_new(tmp_path / "old", {}, fresh=False)
    assert not listing.exists() or str((tmp_path / "old").resolve()) not in (
        listing.read_text()
    )


@pytest.mark.parametrize(
    ("typed", "expected"),
    [
        ("local", {"create": False, "local": True}),
        ("", {"create": False, "local": True}),
        (
            "https://gitlab.com/acme/churn.git",
            {"create": False, "url": "https://gitlab.com/acme/churn.git"},
        ),
    ],
)
def test_the_repository_prompt_keeps_code_in_hopsworks_on_local(
    monkeypatch, typed, expected
):
    monkeypatch.setattr(factory.click, "confirm", lambda *a, **k: False)
    monkeypatch.setattr(factory.click, "prompt", lambda *a, **k: typed)
    field = {"id": "repo", "type": "repository"}
    assert factory._prompt(field, {"create": False, "local": True}, "Repo") == expected


def test_ml_answers_retry_preserves_original_factory_version_and_rejects_reassignment(
    tmp_path, monkeypatch
):
    home = tmp_path / "Users" / "owner"
    home.mkdir(parents=True)
    monkeypatch.chdir(home)
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(home))
    monkeypatch.setenv("HOPS_NO_INPUT", "1")
    project = mock.Mock()
    project.name = "demo"
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    registrations = []

    def register(location, name, factory_name, **metadata):
        registrations.append((factory_name, metadata))
        return {}

    monkeypatch.setattr(ml_system_api, "_register", register)
    published = {"version": 1}

    def get(name, version=None):
        revision = version or published["version"]
        text = (
            CLONE.replace("name: fraud-ml", f"name: {name}")
            + f"\n# revision {revision}\n"
        )
        return _definition(text, revision)

    monkeypatch.setattr(factory_api, "_get", get)
    answers = home / "answers.json"
    answers.write_text(
        json.dumps(
            {
                "slug": "fraud",
                "description": "Predict daily risk",
                "repo": {"create": True},
            }
        )
    )

    def run(name):
        return CliRunner().invoke(
            cli, ["factory", "run", name, "--answers", str(answers), "--no-launch"]
        )

    first = run("fraud-ml")
    assert first.exit_code == 0, first.output
    target = home / "fraud" / "system.yaml"
    original = yaml.safe_load(target.read_text())["factory"]
    published["version"] = 2
    again = run("fraud-ml")
    assert again.exit_code == 0, again.output
    refused = run("other-ml")
    assert refused.exit_code != 0
    assert "was built by the factory fraud-ml" in refused.output
    assert yaml.safe_load(target.read_text())["factory"] == original
    registration = (
        "fraud-ml",
        {"factory_version": 1, "factory_digest": original["digest"]},
    )
    assert registrations == [registration, registration]


def test_ml_answers_retry_uses_the_same_fixed_slug_as_creation(
    tmp_path, monkeypatch, logged_in
):
    monkeypatch.chdir(tmp_path)
    text = CLONE.replace(
        "answers: {system_type:", "answers: {slug: official, system_type:"
    )
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: _definition(text, 1)
    )
    answers = tmp_path / "answers.json"
    answers.write_text(json.dumps({"slug": "sandbox", "description": "Predict risk"}))
    built = "system: {}\nfactory: {name: fraud-ml, version: 1}\n"
    opened = []

    def create(ctx, data, launch):
        target = tmp_path / data["slug"]
        target.mkdir()
        (target / "system.yaml").write_text(built)
        return target

    monkeypatch.setattr(factory.build, "create", create)
    monkeypatch.setattr(
        factory.build, "resume", lambda ctx, target, launch: opened.append(target.name)
    )
    args = ["factory", "run", "fraud-ml", "--answers", str(answers), "--no-launch"]
    runner = CliRunner()
    first = runner.invoke(cli, args)
    assert first.exit_code == 0, first.output
    assert (tmp_path / "official" / "system.yaml").exists(), first.output
    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    (sandbox / "system.yaml").write_text(built)
    again = runner.invoke(cli, args)
    assert again.exit_code == 0, again.output
    assert opened == ["official"]


@pytest.mark.parametrize("launch", [True, False])
def test_answer_file_resume_checks_lease_before_resuming(tmp_path, monkeypatch, launch):
    monkeypatch.chdir(tmp_path)
    target = tmp_path / "churn"
    target.mkdir()
    (target / "system.yaml").write_text("system: {slug: churn}")
    system_doc.acquire(target, token="other-build")
    resume = mock.Mock()
    monkeypatch.setattr(factory, "_resume", resume)
    definition = {"spec": {"build": {"builtin": "mlsystem"}}}
    with pytest.raises(system_doc.LeaseHeld):
        factory.create_system(None, definition, {"slug": "churn"}, launch=launch)
    resume.assert_not_called()
