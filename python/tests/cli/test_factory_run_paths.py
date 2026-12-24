"""`hops factory run`: each kind of question asked here, presets, changes, and the resumes of built-in builds."""

from __future__ import annotations

import json
from unittest import mock

import pytest
import yaml
from click.testing import CliRunner
from hopsworks.cli import session, teardown
from hopsworks.cli.commands import analytics, mlsystem
from hopsworks.cli.commands import factory as factory_command
from hopsworks.cli.main import cli
from hopsworks_common.core import env_var_api, factory_api

from tests.cli.helpers import run_git, without_git


def _definition(fields: list, **extra) -> dict:
    spec = {
        "apiVersion": "hopsworks.ai/factory/v1",
        "kind": "Factory",
        "name": "every-field",
        "title": "Every field",
        "form": {"sections": [{"id": "basics", "title": "Basics", "fields": fields}]},
        "phases": [{"key": "build", "label": "Build"}],
        "build": {"instructions": "Build it."},
        **extra,
    }
    return {
        "name": spec["name"],
        "version": 1,
        "currentVersion": 1,
        "definition": yaml.safe_dump(spec),
        "spec": spec,
    }


SLUG = {"id": "slug", "type": "slug", "label": "Name", "help": "Its directory."}
REAL_SEMANTIC_ACCESS_CHECK = factory_command._check_semantic_access


@pytest.fixture
def factory(tmp_path, monkeypatch):
    """Run factories in tmp_path, recording registrations and launches; set `.definition` to the factory."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path / "home"))
    monkeypatch.setattr(session, "get_project", lambda ctx: mock.Mock())
    state = mock.Mock()
    state.definition = _definition([SLUG])
    state.registered, state.launched = [], []
    monkeypatch.setattr(
        factory_api, "_get", lambda name, version=None: state.definition
    )
    monkeypatch.setattr(
        mlsystem,
        "register",
        lambda ctx, target, name=None, factory=None: state.registered.append(
            target.name
        ),
    )
    monkeypatch.setattr(
        analytics,
        "_launch",
        lambda target, launch, request=None: state.launched.append(request),
    )
    return state


@pytest.fixture
def account(monkeypatch):
    """The account's environment variables, as EnvVarsApi serves them."""
    api = mock.Mock(spec=env_var_api.EnvVarsApi)
    api.get_env_vars.return_value = []
    monkeypatch.setattr(env_var_api, "EnvVarsApi", lambda: api)
    return api


def _run(*args, typed=()):
    return CliRunner().invoke(
        cli,
        ["factory", "run", "every-field", *args],
        input="".join(f"{t}\n" for t in typed),
    )


def _requirements(tmp_path, slug="every") -> dict:
    return yaml.safe_load((tmp_path / slug / "system.yaml").read_text())["requirements"]


def test_each_kind_of_question_is_asked_and_its_answer_shaped(
    tmp_path, factory, account
):
    factory.definition = _definition(
        [
            SLUG,
            {"id": "live", "type": "boolean", "label": "Live"},
            {"id": "ratio", "type": "number", "label": "Ratio"},
            {"id": "start", "type": "datetime", "label": "Start"},
            {
                "id": "tags",
                "type": "multichoice",
                "label": "Tags",
                "options": ["a", "b", "c"],
                "default": ["a"],
            },
            {"id": "tables", "type": "feature_groups", "label": "Tables"},
            {
                "id": "labels",
                "type": "feature_group",
                "label": "Labels",
                "default": {"name": "labels", "version": 2},
            },
            {
                "id": "dirs",
                "type": "directories",
                "label": "Docs",
                "default": ["Resources/docs"],
            },
            {"id": "repo", "type": "repository", "label": "Repo"},
            {
                "id": "token",
                "type": "account_env",
                "label": "Token",
                "env": "SVC_TOKEN",
                "secret": True,
                "required": True,
            },
            {
                "id": "items",
                "type": "list",
                "label": "Items",
                "fields": [{"id": "note", "type": "text", "label": "Note"}],
            },
            {"id": "comment", "type": "text", "label": "Comment"},
        ]
    )
    typed = [
        "every",
        "y",  # live
        "a lot",  # not a number: asked again
        "0.5",
        "2025-01-01T06:00+02:00",
        "b,c",
        "orders:2, users",
        "",  # labels: the default, labels:2
        "Resources/docs/, Data",
        "y",  # create a new GitHub repository
        "",  # the token is required: asked again
        "tok-123",
        "y",  # add an item
        "",  # its note is optional
        "n",
        "",  # no comment
    ]
    result = _run(typed=typed)
    assert result.exit_code == 0, result.output
    assert "Its directory." in result.output
    assert "Ratio must be a number." in result.output
    assert "Token is required." in result.output
    account.set_env_var.assert_called_once_with(
        "SVC_TOKEN", "tok-123", visibility="PRIVATE"
    )
    assert _requirements(tmp_path) == {
        "slug": "every",
        "live": True,
        "ratio": 0.5,
        "start": "2025-01-01T04:00Z",
        "tags": ["b", "c"],
        "tables": [{"name": "orders", "version": 2}, {"name": "users", "version": 1}],
        "labels": {"name": "labels", "version": 2},
        "dirs": ["Resources/docs", "Data"],
        "repo": {"create": True},
        "items": [{}],
    }
    assert "tok-123" not in (tmp_path / "every" / "system.yaml").read_text()
    # A repository the build creates is trusted by the terminal's Claude Code.
    trusted = (tmp_path / "home" / ".hops" / "claude-trusted-dirs").read_text()
    assert trusted.splitlines() == [str((tmp_path / "every").resolve())]
    assert factory.launched == ["/hops-factory-every-field every"]


ACCOUNT_ENV = {
    "id": "token",
    "type": "account_env",
    "label": "Token",
    "env": "SVC_TOKEN",
    "default": "dflt",
}


def test_an_account_variable_already_saved_is_not_asked(tmp_path, factory, account):
    factory.definition = _definition([SLUG, ACCOUNT_ENV])
    saved = mock.Mock()
    saved.name = "SVC_TOKEN"
    account.get_env_vars.return_value = [saved]
    result = _run(typed=["every"])
    assert result.exit_code == 0, result.output
    assert "Token: SVC_TOKEN is saved in your account." in result.output
    account.set_env_var.assert_not_called()


def test_an_optional_account_variable_left_empty_is_not_saved(
    tmp_path, factory, account
):
    factory.definition = _definition([SLUG, {**ACCOUNT_ENV, "default": None}])
    result = _run(typed=["every", ""])
    assert result.exit_code == 0, result.output
    account.set_env_var.assert_not_called()


def test_unreadable_account_variables_are_left_for_the_build(
    tmp_path, factory, monkeypatch
):
    factory.definition = _definition([SLUG, ACCOUNT_ENV])

    def offline():
        raise ConnectionError("cluster unreachable")

    monkeypatch.setattr(env_var_api, "EnvVarsApi", offline)
    result = _run(typed=["every"])
    assert result.exit_code == 0, result.output
    assert "Could not read your account environment variables" in result.output
    assert "set SVC_TOKEN in Account settings" in result.output


def test_secrets_are_asked_until_each_has_a_value_and_named_once(
    tmp_path, factory, account
):
    factory.definition = _definition(
        [SLUG, {"id": "creds", "type": "secrets", "label": "Creds", "help": "Keys."}]
    )
    account.get_env_vars.side_effect = ConnectionError("cluster unreachable")
    typed = ["every", "API_KEY", "", "API_KEY", "v1", "API_KEY", "v2", ""]
    result = _run(typed=typed)
    assert result.exit_code == 0, result.output
    assert "Keys." in result.output
    assert "Could not read your account environment variables" in result.output
    assert "API_KEY needs a value" in result.output
    assert [c.args[:2] for c in account.set_env_var.call_args_list] == [
        ("API_KEY", "v1"),
        ("API_KEY", "v2"),
    ]
    assert _requirements(tmp_path)["creds"] == ["API_KEY"]


def test_an_existing_repository_is_not_trusted(tmp_path, factory):
    factory.definition = _definition(
        [SLUG, {"id": "repo", "type": "repository", "label": "Repo"}]
    )
    url = "https://gitlab.com/acme/every.git"
    result = _run(typed=["every", "n", url])
    assert result.exit_code == 0, result.output
    assert _requirements(tmp_path)["repo"] == {"create": False, "url": url}
    assert not (tmp_path / "home" / ".hops" / "claude-trusted-dirs").exists()


def test_a_failed_registration_keeps_the_system_and_says_how_to_register(
    tmp_path, factory, monkeypatch
):
    def refuse(ctx, target, name=None, factory=None):
        raise RuntimeError("registry unavailable")

    monkeypatch.setattr(mlsystem, "register", refuse)
    result = _run(typed=["every"])
    assert result.exit_code == 0, result.output
    assert "Not registered in the project's Factory (registry unavailable)" in (
        result.output
    )
    assert "--factory every-field" in result.output
    assert (tmp_path / "every" / "system.yaml").is_file()


def test_a_preset_fills_the_defaults_and_fixes_its_answers(tmp_path, factory):
    factory.definition = _definition(
        [
            SLUG,
            {
                "id": "cadence",
                "type": "choice",
                "label": "Cadence",
                "options": ["daily", "weekly"],
            },
        ],
        presets=[
            {"id": "daily", "label": "Daily", "answers": {"cadence": "daily"}},
            {
                "id": "weekly",
                "label": "Weekly",
                "answers": {"slug": "weekly-run", "cadence": "weekly"},
                "fixed": {"phase_minutes": {"build": 5}},
            },
        ],
    )
    result = _run("--preset", "weekly", typed=["", ""])
    assert result.exit_code == 0, result.output
    doc = yaml.safe_load((tmp_path / "weekly-run" / "system.yaml").read_text())
    assert doc["requirements"] == {"slug": "weekly-run", "cadence": "weekly"}
    assert doc["factory"]["phases"] == [
        {"key": "build", "label": "Build", "minutes": 5}
    ]


@pytest.mark.parametrize(
    ("text", "message"),
    [("{not json", "--answers"), ("[1, 2]", "must be a JSON object")],
)
def test_an_answers_file_that_is_not_an_object_is_refused(
    tmp_path, factory, text, message
):
    path = tmp_path / "answers.json"
    path.write_text(text)
    result = _run("--answers", str(path))
    assert result.exit_code != 0
    assert message in result.output


def test_a_disabled_factory_does_not_run(factory):
    factory.definition["enabled"] = False
    result = _run(typed=["every"])
    assert result.exit_code != 0
    assert "`hops factory enable every-field` turns it on" in result.output


def _recorded(tmp_path, slug="every", **doc):
    target = tmp_path / slug
    target.mkdir()
    (target / "system.yaml").write_text(
        yaml.safe_dump({"system": {"slug": slug}, **doc})
    )
    return target


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (
            ["--preset", "weekly"],
            "is already recorded; its answers are in its system.yaml",
        ),
        (["--answers", "{answers}"], "pass --change with --answers to change it"),
    ],
)
def test_a_recorded_system_takes_no_new_answers(tmp_path, factory, args, message):
    _recorded(tmp_path)
    answers = tmp_path / "answers.json"
    answers.write_text("{}")
    args = [a.replace("{answers}", str(answers)) for a in args]
    result = _run("every", *args)
    assert result.exit_code != 0
    assert message in result.output


def test_a_directory_that_is_not_a_slug_is_not_resumed(tmp_path, factory, monkeypatch):
    target = _recorded(tmp_path, slug="Every_Field")
    monkeypatch.chdir(target)
    result = _run()
    assert result.exit_code != 0
    assert "'Every_Field' is not a system slug" in result.output


@pytest.mark.parametrize(
    ("builtin", "command"),
    [
        ("analytics-bronze", "/hops-bronze every"),
        ("analytics-gold", "/hops-gold every"),
        ("analytics-semantic", "/hops-semantic-layer every"),
    ],
)
def test_an_analytics_layer_resumes_with_its_own_command(
    tmp_path, factory, builtin, command
):
    factory.definition = _definition([SLUG], build={"builtin": builtin})
    _recorded(tmp_path)
    result = _run("every", "--no-launch")
    assert result.exit_code == 0, result.output
    assert factory.launched == [command]


SEMANTIC_ACCESS_BUILDS = {
    "analytics_semantic": {"builtin": "analytics-semantic"},
    "ontology": {"instructions": "Build it.", "answers": {"system_type": "ontology"}},
}


@pytest.fixture
def role(factory, monkeypatch):
    """The caller's role in the project `shop`, which the semantic access check reads; a Data scientist unless set."""
    monkeypatch.setattr(
        factory_command, "_check_semantic_access", REAL_SEMANTIC_ACCESS_CHECK
    )
    project = mock.Mock(id=119)
    project.name = "shop"
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    state = mock.Mock(role="Data scientist", asked=[])

    def project_role(asked):
        state.asked.append(asked)
        return state.role

    monkeypatch.setattr(teardown, "project_role", project_role)
    return state


@pytest.mark.parametrize(
    "build", SEMANTIC_ACCESS_BUILDS.values(), ids=SEMANTIC_ACCESS_BUILDS.keys()
)
@pytest.mark.parametrize("caller", ["Data scientist", "Observer", None])
def test_a_factory_whose_app_has_semantic_access_refuses_all_but_a_data_owner(
    tmp_path, factory, role, build, caller
):
    factory.definition = _definition([SLUG], build=build)
    role.role = caller

    result = _run(typed=["every"])

    assert result.exit_code != 0
    assert (
        "the factory every-field sets up an app that queries the semantic layer as "
        "each member who opens it, which only a Data owner of the project shop can do"
    ) in result.output
    assert f"your role there is {caller or 'unknown'}" in result.output
    assert "Name" not in result.output, "refused before the first question"
    assert not (tmp_path / "every").exists()
    assert (factory.registered, factory.launched) == ([], [])


@pytest.mark.parametrize(
    "build", SEMANTIC_ACCESS_BUILDS.values(), ids=SEMANTIC_ACCESS_BUILDS.keys()
)
def test_a_system_whose_app_has_semantic_access_is_resumed_only_by_a_data_owner(
    tmp_path, factory, role, build
):
    factory.definition = _definition([SLUG], build=build)
    _recorded(tmp_path)

    refused = _run("every", "--no-launch")
    role.role = "Data owner"
    resumed = _run("every", "--no-launch")

    assert refused.exit_code != 0
    assert "only a Data owner of the project shop" in refused.output
    assert resumed.exit_code == 0, resumed.output


def test_a_data_owner_builds_a_system_whose_app_has_semantic_access(
    tmp_path, factory, role
):
    factory.definition = _definition([SLUG], build=SEMANTIC_ACCESS_BUILDS["ontology"])
    role.role = "Data owner"

    result = _run(typed=["every"])

    assert result.exit_code == 0, result.output
    assert factory.registered == ["every"]
    assert [project.name for project in role.asked] == ["shop"]


def test_another_factory_does_not_read_the_callers_role(tmp_path, factory, role):
    result = _run(typed=["every"])

    assert result.exit_code == 0, result.output
    assert role.asked == []


def test_the_callers_role_is_that_of_the_project(monkeypatch):
    from hopsworks_common.core import project_api

    monkeypatch.setattr(
        project_api.ProjectApi,
        "_get_project_teams",
        lambda self: [
            {"project": {"id": 3}, "teamRole": "Data owner"},
            {"project": {"id": 119}, "teamRole": "Data scientist"},
        ],
    )

    assert teardown.project_role(mock.Mock(id=119)) == "Data scientist"
    assert teardown.project_role(mock.Mock(id=7)) is None


CHANGE = {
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
                        "value": "name",
                    },
                    {"id": "note", "type": "text", "label": "Note"},
                ],
            }
        ]
    },
}


def test_a_change_in_a_git_work_tree_is_committed(tmp_path, factory, monkeypatch):
    for key in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{key}_NAME", "t")
        monkeypatch.setenv(f"GIT_{key}_EMAIL", "t@t")
    factory.definition = _definition([SLUG], changes=[CHANGE])
    target = _recorded(tmp_path, outputs={"weeks": [{"name": "w1"}, {"name": "w2"}]})
    run_git(target, "init", "-q")
    run_git(target, "add", "system.yaml")
    run_git(target, "commit", "-qm", "init")
    result = _run("every", "--change", "drop-week", typed=["w2", ""])
    assert result.exit_code == 0, result.output
    [request] = yaml.safe_load((target / "system.yaml").read_text())["changes"]
    # The entry has no fill, and the note was left empty.
    assert request["answers"] == {"week": "w2"}
    log = run_git(target, "log", "--format=%s", "-1").strip()
    assert log == "[every] request: Drop a week"
    status = run_git(target, "status", "--porcelain", "system.yaml")
    assert status == ""


def test_a_change_with_nothing_to_choose_from_says_so(tmp_path, factory):
    factory.definition = _definition([SLUG], changes=[CHANGE])
    _recorded(tmp_path)
    result = _run("every", "--change", "drop-week")
    assert result.exit_code != 0
    assert "Week: system.yaml has nothing at outputs.weeks to choose from" in (
        result.output
    )


@pytest.mark.parametrize("git", [True, False], ids=["git", "no-git"])
def test_an_answers_file_change_skips_the_questions(
    tmp_path, factory, monkeypatch, git
):
    if not git:
        without_git(monkeypatch, tmp_path)
    factory.definition = _definition([SLUG], changes=[CHANGE])
    target = _recorded(tmp_path, outputs={"weeks": [{"name": "w1"}]})
    answers = tmp_path / "answers.json"
    answers.write_text(json.dumps({"week": "w1", "note": "gone"}))
    result = _run("every", "--change", "drop-week", "--answers", str(answers))
    assert result.exit_code == 0, result.output
    [request] = yaml.safe_load((target / "system.yaml").read_text())["changes"]
    assert request["answers"] == {"week": "w1", "note": "gone"}
