"""What a factory definition and its answers may say, rule by rule, and what a factory records about the systems it builds."""

from __future__ import annotations

import copy

import pytest
import yaml
from hopsworks.cli import factory_spec, system_doc


def _definition() -> dict:
    return {
        "apiVersion": factory_spec.API_VERSION,
        "kind": "Factory",
        "name": "weekly-review",
        "title": "Weekly review",
        "form": {
            "sections": [
                {
                    "id": "basics",
                    "title": "Basics",
                    "fields": [
                        {"id": "slug", "type": "slug", "label": "Name"},
                        {
                            "id": "cadence",
                            "type": "choice",
                            "label": "Cadence",
                            "options": ["daily", "weekly"],
                        },
                    ],
                }
            ]
        },
        "phases": [{"key": "build", "label": "Build"}],
        "build": {"instructions": "Build it."},
    }


def _change() -> dict:
    return {
        "id": "drop-week",
        "label": "Drop a week",
        "instructions": "Drop it.",
        "form": {
            "sections": [
                {
                    "id": "week",
                    "title": "Week",
                    "fields": [
                        {
                            "id": "week",
                            "type": "entry",
                            "label": "Week",
                            "from": "outputs.weeks",
                        }
                    ],
                }
            ]
        },
    }


def _field(**overrides) -> dict:
    return {"id": "extra", "type": "text", "label": "Extra", **overrides}


def _with_field(doc: dict, field) -> None:
    doc["form"]["sections"][0]["fields"].append(field)


def _set(path: str, value):
    def change(doc: dict) -> None:
        *parents, last = path.split(".")
        node = doc
        for part in parents:
            node = node[int(part)] if isinstance(node, list) else node[part]
        node[int(last) if isinstance(node, list) else last] = value

    return change


def _drop(key: str):
    return lambda doc: doc.pop(key)


def test_the_base_definition_is_valid():
    assert factory_spec.problems(_definition()) == []
    doc = _definition()
    doc["changes"] = [_change()]
    doc["presets"] = [{"id": "q4", "label": "Q4", "answers": {"cadence": "daily"}}]
    assert factory_spec.problems(doc) == []


@pytest.mark.parametrize("text", ["", "   \n"])
def test_an_empty_definition_is_refused(text):
    assert factory_spec.text_problems(text) == ["The definition is empty."]


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        (_set("apiVersion", "v0"), "apiVersion must be"),
        (_set("kind", "Plant"), "kind must be Factory"),
        (_drop("title"), "title must be text"),
        (_set("title", "x" * 256), "title must be text"),
        (_set("description", 3), "description must be text"),
        (_set("tags", "Spark"), "tags must be a list of at most 8 labels"),
        (_set("tags", ["Spark", 3]), "tags must be a list"),
        (_set("tags", [" "]), "tags must be a list"),
        (_set("tags", ["x" * 33]), "of at most 32 characters each"),
        (_set("tags", list("abcdefghi")), "tags must be a list of at most 8 labels"),
        # Counted as the cluster counts: two units for a character outside the basic plane.
        (_set("tags", ["\U0001f680" * 17]), "tags must be a list"),
        (_set("languages", "Python"), "languages must be a list of at most 8 labels"),
        (_set("languages", ["x" * 33]), "languages must be a list"),
        (
            _set(
                "presets",
                [{"id": "quick", "label": "Quick", "tags": "Spark", "answers": {}}],
            ),
            "presets[0].tags must be a list",
        ),
        (
            _set(
                "presets",
                [{"id": "quick", "label": "Quick", "languages": [""], "answers": {}}],
            ),
            "presets[0].languages must be a list",
        ),
        (_drop("form"), "form.sections must be a non-empty list"),
        (_set("form", {"sections": []}), "form.sections must be a non-empty list"),
        (_set("form.sections.0", "basics"), "sections[0] must be a mapping"),
        (_set("form.sections.0.id", "Basics"), "sections[0].id must be a unique"),
        (_set("form.sections.0.title", " "), "sections[0].title is required"),
        (_set("form.sections.0.collapsed", "yes"), "collapsed must be true or false"),
        (_set("form.sections.0.fields", []), "fields must be a non-empty list"),
        (_drop("phases"), "phases must be a non-empty list"),
        (_set("phases", ["build"]), "phases[0].key must be a unique"),
        (_set("phases.0.label", ""), "phases[0].label is required"),
        (_set("phases.0.minutes", True), "phases[0].minutes must be a number"),
        (_set("build", "instructions"), "build is required"),
        (_set("build", {"builtin": "ml"}), "build.builtin must be one of"),
        (
            _set("build", {"builtin": "mlsystem", "instructions": 3}),
            "build.instructions must be text",
        ),
        (
            _set("build", {"builtin": "mlsystem", "answers": ["slug"]}),
            "build.answers must be a mapping",
        ),
        (
            _set("build", {"builtin": "mlsystem", "skills": ["Hops Superset"]}),
            "build.skills must be a list of skill names",
        ),
        (_set("list", {"columns": "cadence"}), "list.columns must be a list"),
        (_set("list", ["cadence"]), "list.columns must be a list"),
        (_set("list", {"columns": ["cadence"]}), "list.columns[0] needs a label"),
        (_set("presets", {"q4": {}}), "presets must be a list"),
        (_set("presets", ["q4"]), "presets[0].id must be a unique"),
        (
            _set("presets", [{"id": "q4", "answers": {}}]),
            "presets[0].label is required",
        ),
        (
            _set("presets", [{"id": "q4", "label": "Q4", "answers": []}]),
            "presets[0].answers must be a mapping",
        ),
        (
            _set("presets", [{"id": "q4", "label": "Q4", "answers": {"weeks": 4}}]),
            "presets[0].answers names weeks",
        ),
        (
            _set(
                "presets",
                [
                    {"id": "q4", "label": "Q4", "answers": {}},
                    {"id": "q4", "label": "Again", "answers": {}},
                ],
            ),
            "presets[1].id must be a unique",
        ),
        (_set("changes", {"drop-week": {}}), "changes must be a list"),
        (_set("changes", ["drop-week"]), "changes[0] must be a mapping"),
        (_set("changes", [{**_change(), "id": "Drop"}]), "changes[0].id must be"),
        (_set("changes", [{**_change(), "label": ""}]), "changes[0].label is required"),
        (
            _set("changes", [{**_change(), "description": 1}]),
            "changes[0].description must be text",
        ),
        (
            _set("changes", [_change(), _change()]),
            "changes[1].id must be a unique",
        ),
    ],
)
def test_each_definition_rule_names_what_is_wrong(change, problem):
    doc = _definition()
    change(doc)
    found = factory_spec.problems(doc)
    assert any(problem in p for p in found), found


def test_tags_and_languages_are_a_few_short_labels():
    doc = _definition()
    doc["tags"] = ["Spark", "x" * 32, "\U0001f680" * 16]
    doc["languages"] = ["Python", "SQL"]
    doc["presets"] = [
        {
            "id": "quick",
            "label": "Quick",
            "tags": ["DuckDB"],
            "languages": ["SQL"],
            "answers": {},
        }
    ]
    assert factory_spec.problems(doc) == []
    # Absent or empty is no label at all.
    doc["tags"] = None
    doc["languages"] = []
    assert factory_spec.problems(doc) == []


def test_a_duplicate_phase_key_is_refused():
    doc = _definition()
    doc["phases"].append({"key": "build", "label": "Again"})
    assert "phases[1].key must be a unique lowercase identifier." in (
        factory_spec.problems(doc)
    )


@pytest.mark.parametrize(
    ("field", "problem"),
    [
        ("extra", "fields[2] must be a mapping"),
        (_field(label=""), "fields[2].label is required"),
        (_field(required="yes"), "fields[2].required must be true or false"),
        (_field(key="Extra.Path"), "fields[2].key must be a dotted path"),
        (_field(id=None), "fields[2].id must be a unique"),
        (_field(min="1"), "fields[2].min must be a number"),
        (_field(max_items=True), "fields[2].max_items must be a number"),
        (_field(type="account_env", env="lower"), "fields[2].env must name"),
        (
            _field(type="account_env", env="TOKEN", secret="yes"),
            "fields[2].secret must be true or false",
        ),
        (
            _field(
                type="list",
                fields=[
                    {"id": "token", "type": "account_env", "label": "T", "env": "T"}
                ],
            ),
            "cannot be an account_env inside a list",
        ),
        (
            _field(type="list", fields=[{"id": "s", "type": "secrets", "label": "S"}]),
            "cannot be a secrets inside a list",
        ),
        (
            _field(type="entry", **{"from": "outputs.weeks"}),
            "cannot be an entry outside the top level of a change's form",
        ),
    ],
)
def test_each_field_rule_names_what_is_wrong(field, problem):
    doc = _definition()
    _with_field(doc, field)
    found = factory_spec.problems(doc)
    assert any(problem in p for p in found), found


@pytest.mark.parametrize(
    ("overrides", "problem"),
    [
        ({"from": "outputs weeks"}, ".from must be a dotted path into system.yaml"),
        ({"value": "Name"}, ".value must be a key of the entries"),
        ({"show": 3}, ".show must be a key of the entries"),
        ({"fill": "yes"}, ".fill must be true or false"),
    ],
)
def test_each_entry_rule_of_a_change_names_what_is_wrong(overrides, problem):
    doc = _definition()
    change = _change()
    change["form"]["sections"][0]["fields"][0].update(overrides)
    doc["changes"] = [change]
    found = factory_spec.problems(doc)
    assert any(problem in p for p in found), found


@pytest.mark.parametrize(
    ("field", "value", "problem"),
    [
        ({"type": "number"}, "four", "must be a number"),
        ({"type": "number", "max": 3}, 4, "out of range"),
        ({"type": "boolean"}, "yes", "must be true or false"),
        ({"type": "multichoice", "options": ["a", "b"]}, ["c"], "must be some of a, b"),
        ({"type": "feature_group"}, {"version": 1}, "must be a feature group"),
        (
            {"type": "feature_groups"},
            [{"name": ""}],
            "must be a list of feature groups",
        ),
        ({"type": "repository"}, {"create": "no"}, "must say whether"),
        ({"type": "list", "fields": []}, {"a": 1}, "must be a list"),
        (
            {"type": "list", "min_items": 2, "fields": []},
            [{}],
            "needs at least 2",
        ),
        ({"type": "datetime"}, "soon", "must be a date or time"),
    ],
)
def test_each_answer_rule_names_what_is_wrong(field, value, problem):
    spec = {"form": {"sections": [{"fields": [{"id": "x", "label": "X", **field}]}]}}
    [found] = factory_spec.answer_problems(spec, {"x": value})
    assert problem in found


def test_a_list_item_that_is_not_a_mapping_is_checked_as_empty():
    field = {
        "id": "x",
        "label": "X",
        "type": "list",
        "fields": [{"id": "name", "type": "text", "label": "Name", "required": True}],
    }
    spec = {"form": {"sections": [{"fields": [field]}]}}
    assert factory_spec.answer_problems(spec, {"x": ["orders"]}) == [
        "X 1: Name is required."
    ]


def test_an_account_env_field_is_never_in_the_answers():
    spec = {
        "form": {
            "sections": [
                {
                    "fields": [
                        {
                            "id": "token",
                            "type": "account_env",
                            "label": "Token",
                            "env": "TOKEN",
                            "required": True,
                        }
                    ]
                }
            ]
        }
    }
    assert factory_spec.answer_problems(spec, {}) == []


def test_items_at_walks_through_lists_and_skips_what_does_not_match():
    doc = {
        "marts": [
            {"jobs": [{"slug": "a"}, {"slug": "b"}]},
            {"name": "no jobs"},
            "not a mart",
            {"jobs": {"slug": "c"}},
        ]
    }
    assert factory_spec.items_at(doc, "marts.jobs") == [
        {"slug": "a"},
        {"slug": "b"},
        {"slug": "c"},
    ]


def test_the_slug_is_the_answer_to_the_slug_field_wherever_it_is():
    doc = _definition()
    doc["form"]["sections"][0]["fields"].reverse()
    assert factory_spec.slug_of(doc, {"slug": "q3"}) == "q3"
    doc["form"]["sections"][0]["fields"].pop()
    assert factory_spec.slug_of(doc, {"slug": "q3"}) is None


def _system(tmp_path, **doc):
    target = tmp_path / "q3-review"
    target.mkdir()
    (target / "system.yaml").write_text(yaml.safe_dump(doc), encoding="utf-8")
    return target


def test_record_factory_writes_only_what_the_run_knows(tmp_path):
    target = _system(tmp_path, system={"slug": "q3-review"})
    factory_spec.record_factory({"name": "weekly-review", "version": 3}, target)
    doc, _ = system_doc.read(target)
    assert doc["factory"] == {"name": "weekly-review", "version": 3}
    assert "requirements" not in doc


def test_record_factory_without_a_run_leaves_the_system_alone(tmp_path):
    target = _system(tmp_path, system={"slug": "q3-review"})
    before = (target / "system.yaml").read_text(encoding="utf-8")
    factory_spec.record_factory(None, target)
    assert (target / "system.yaml").read_text(encoding="utf-8") == before


def test_trust_is_silent_when_the_listing_cannot_be_written(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    # A file where the listing's directory goes makes every write fail.
    (home / ".hops").write_text("", encoding="utf-8")
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(home))
    factory_spec.trust(tmp_path)
    assert (home / ".hops").is_file()


@pytest.mark.parametrize(
    "recorded",
    [{}, {"factory": "weekly-review"}, {"factory": {"version": 2}}],
    ids=["none", "not-a-mapping", "no-name"],
)
def test_a_system_without_a_recorded_factory_name_registers_with_the_built_in(
    tmp_path, recorded
):
    target = _system(tmp_path, system={"slug": "q3-review"}, **copy.deepcopy(recorded))
    assert factory_spec.factory_name(None, "ml-batch", target) == "ml-batch"


def test_without_a_run_or_a_system_the_built_in_name_is_used():
    assert factory_spec.factory_name(None, "ml-batch") == "ml-batch"
