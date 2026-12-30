"""An ML system built with `hops factory run`: its answers written to system.yaml, what they leave out asked, then the build."""

from __future__ import annotations

import io
import json
import shlex
import subprocess
import sys
import threading
from typing import TYPE_CHECKING

import click
import pytest
from click.testing import CliRunner
from hopsworks.cli import auth, session
from hopsworks.cli.commands import analytics, build, mlsystem
from hopsworks.cli.main import cli
from hopsworks_common.core import factory_api

from tests.cli.helpers import llm_models, without_git


if TYPE_CHECKING:
    from pathlib import Path


yaml = pytest.importorskip("yaml")


@pytest.fixture
def quiet(monkeypatch):
    """No login, no project listing, no model call, no Claude Code; registrations are recorded."""
    monkeypatch.setattr(build._Prefetch, "run", lambda self: None)
    monkeypatch.setattr(analytics.shutil, "which", lambda name: None)
    monkeypatch.delenv("TMUX", raising=False)
    registered = []
    monkeypatch.setattr(
        mlsystem,
        "register",
        lambda ctx, path, name=None, factory=None: registered.append((path, name)),
    )
    return registered


# A factory whose only question is the slug, so every answer reaches the ML system build.
FACTORY = """\
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: ml-test
title: ML test
form:
  sections:
    - id: system
      title: System
      fields:
        - {id: slug, type: slug, label: Name, required: true}
phases:
  - {key: reqs, label: Requirements}
build:
  builtin: mlsystem
"""


def _run(tmp_path: Path, monkeypatch, answers: list[str], *args: str):
    """`hops factory run ml-test --no-launch ARGS`, typing `answers` at the prompts."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        factory_api,
        "_get",
        lambda name, version=None: {
            "name": name,
            "version": 1,
            "enabled": True,
            "definition": FACTORY,
            "spec": yaml.safe_load(FACTORY),
        },
    )
    monkeypatch.setattr(session, "get_project", lambda ctx: None)
    return CliRunner().invoke(
        cli,
        ["factory", "run", "ml-test", "--no-launch", *args],
        input="\n".join(answers) + "\n",
    )


def _example(tmp_path: Path, monkeypatch, answers: list[str], name: str):
    """An example system, as the Factory's presets start one."""
    return _run(
        tmp_path,
        monkeypatch,
        answers,
        "--answers",
        _answers(tmp_path, slug=name, example=name),
    )


def _doc(target: Path) -> dict:
    return yaml.safe_load((target / "system.yaml").read_text(encoding="utf-8"))


@pytest.mark.parametrize("git", [True, False], ids=["git", "no-git"])
def test_an_example_asks_only_where_the_code_goes(tmp_path, monkeypatch, quiet, git):
    if not git:
        without_git(monkeypatch, tmp_path)
    done = _example(tmp_path, monkeypatch, ["1"], "churn-example")
    assert done.exit_code == 0, done.output
    doc = _doc(tmp_path / "churn-example")
    assert doc["system"]["example"] == "churn-example"
    assert doc["app"]["wanted"] is True
    assert {s["kind"] for s in doc["requirements"]["data_sources"]} == {"synthetic"}
    assert doc["system"]["repo"] == {"url": "new"}
    assert (
        "Which data" not in done.output and "How are the predictions" not in done.output
    )
    assert "hops factory launch -- '/hops-build churn-example'" in done.output


def test_the_helpdesk_example_picks_a_model_of_the_llm_gateway(
    tmp_path, monkeypatch, quiet
):
    """No key is asked, saved or recorded: the agent calls the gateway with its own serving key."""
    from hopsworks_common.core import env_var_api

    def no_account(*args, **kwargs):
        raise AssertionError("the account variables were touched")

    monkeypatch.setattr(env_var_api, "EnvVarsApi", no_account)
    monkeypatch.setattr(build, "llm_models", lambda ctx: llm_models())
    # 1 is the project default, 2 gpt-5.4, 3 the stopped qwen; then where the code goes.
    done = _example(tmp_path, monkeypatch, ["3", "1"], "helpdesk-example")
    assert done.exit_code == 0, done.output
    assert "text-embedding" not in done.output and "API key" not in done.output
    agent = _doc(tmp_path / "helpdesk-example")["inference"]["agent"]
    assert agent["deployment"] == "helpdeskagent"
    assert agent["llm"] == {"source": "PROJECT", "id": "qwen"}


def test_an_agent_cannot_be_asked_for_an_llm_the_project_lacks(
    tmp_path, monkeypatch, quiet
):
    monkeypatch.setattr(
        build,
        "llm_models",
        lambda ctx: llm_models(available=False, reason="not published", models=[]),
    )
    done = _example(tmp_path, monkeypatch, ["1"], "helpdesk-example")
    assert done.exit_code != 0
    assert "LLM gateway is not available (not published)" in done.output
    assert "cluster administrator" in done.output


def test_a_system_recorded_with_account_variables_resumes_as_it_is(
    tmp_path, monkeypatch, quiet
):
    monkeypatch.setattr(build, "llm_models", lambda ctx: llm_models())
    first = _example(tmp_path, monkeypatch, ["1", "1"], "helpdesk-example")
    assert first.exit_code == 0, first.output
    target = tmp_path / "helpdesk-example"
    doc = _doc(target)
    legacy = {
        "endpoint_env": "LLM_URL",
        "api_key_env": "LLM_API_KEY",
        "model_env": "LLM_MODEL",
    }
    doc["inference"]["agent"]["llm"] = legacy
    doc["requirements"]["status"] = "pending"
    (target / "system.yaml").write_text(yaml.safe_dump(doc), encoding="utf-8")

    def not_listed(ctx):
        raise AssertionError("a recorded LLM is asked again")

    monkeypatch.setattr(build, "llm_models", not_listed)
    done = _run(tmp_path, monkeypatch, ["1"], "helpdesk-example")
    assert done.exit_code == 0, done.output
    assert _doc(target)["inference"]["agent"]["llm"] == legacy


def test_a_hopsworks_home_is_never_the_repository(tmp_path, monkeypatch, quiet):
    """Each system in a home is a repository of its own, even in a home an older build made a work tree."""
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(tmp_path),
            "remote",
            "add",
            "origin",
            "https://github.com/o/home",
        ],
        check=True,
    )
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path))
    done = _example(tmp_path, monkeypatch, [], "churn-example")
    assert done.exit_code == 0, done.output
    assert "Where should the code go?" not in done.output
    assert _doc(tmp_path / "churn-example")["system"]["repo"] == {"url": "new"}


def test_the_build_starts_in_the_system_directory(tmp_path, monkeypatch, quiet):
    """Claude Code starts in <slug>/, so it reads the AGENTS.md the template put there."""
    assert _example(tmp_path, monkeypatch, ["1"], "churn-example").exit_code == 0
    windows = []
    real_run = subprocess.run
    monkeypatch.setenv("TMUX", "/tmp/tmux-1/default,1,0")
    monkeypatch.setattr(analytics.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(
        build.subprocess,
        "run",
        lambda cmd, **kw: (
            windows.append(cmd) if cmd[0] == "tmux" else real_run(cmd, **kw)
        ),
    )
    done = CliRunner().invoke(cli, ["factory", "run", "ml-test", "churn-example"])
    assert done.exit_code == 0, done.output
    [window] = windows
    assert window[window.index("-c") + 1] == str(tmp_path / "churn-example")
    # The window adopts the lease the run took, and opens the agent on it.
    lease = json.loads((tmp_path / "churn-example" / ".hops.lock").read_text())
    assert window[-1] == shlex.join(
        [
            "env",
            f"HOPS_LEASE_TOKEN={lease['token']}",
            "/usr/bin/hops",
            "factory",
            "launch",
            "--dir",
            str(tmp_path / "churn-example"),
            "--",
            "/hops-build churn-example",
        ]
    )
    again = CliRunner(env={"HOPS_LEASE_TOKEN": ""}).invoke(
        cli, ["factory", "run", "ml-test", "churn-example"]
    )
    assert again.exit_code == 4 and "is being built by" in again.output
    agents = (tmp_path / "churn-example" / "AGENTS.md").read_text(encoding="utf-8")
    # Every change, a fix or maintenance included, keeps system.yaml current.
    assert "must always reflect the current state of the ML system" in agents
    # Logs stay out of the system's repository.
    assert "Logs/factory/<slug>/" in agents
    ignored = (tmp_path / "churn-example" / ".gitignore").read_text(encoding="utf-8")
    assert "logs-*/" in ignored.splitlines() and "*.log" in ignored.splitlines()


def test_the_ui_starts_an_example_by_name_and_resumes_it(tmp_path, monkeypatch, quiet):
    done = _example(tmp_path, monkeypatch, ["1"], "recs-example")
    assert done.exit_code == 0, done.output
    assert _doc(tmp_path / "recs-example")["system"]["repo"] == {"url": "new"}
    again = _example(tmp_path, monkeypatch, [], "recs-example")
    assert again.exit_code == 0, again.output
    assert "Where should the code go?" not in again.output
    assert "hops factory launch -- '/hops-build recs-example'" in again.output
    unknown = _example(tmp_path, monkeypatch, [], "fraud")
    assert unknown.exit_code != 0 and "churn-example" in unknown.output


def _answers(tmp_path: Path, **answers) -> str:
    path = tmp_path.parent / f"{tmp_path.name}-answers.json"
    path.write_text(json.dumps(answers), encoding="utf-8")
    return str(path)


def test_the_uis_answers_leave_nothing_to_ask(tmp_path, monkeypatch, quiet):
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path))
    path = _answers(
        tmp_path,
        slug="late-orders",
        description="which orders will ship late",
        system_type="batch",
        sla={"batch": {"cadence": "daily"}},
        consumers="ui",
        data_sources=[
            {
                "name": "orders",
                "kind": "synthetic",
                "shape": "events",
                "story": "10k orders",
            }
        ],
        app={"wanted": True, "kind": "dashboard", "description": "ops reads it"},
        repo={"create": False, "url": "https://gitlab.com/acme/late-orders.git"},
        reference_code="https://github.com/acme/late-orders-demo",
        monitoring={"feature_logging": True, "watch": " drift in order value "},
    )
    done = _run(tmp_path, monkeypatch, [], "--answers", path)
    assert done.exit_code == 0, done.output
    assert "?" not in done.output.replace("Where should the code go?", "")
    doc = _doc(tmp_path / "late-orders")
    assert doc["system"]["repo"] == {
        "url": "https://gitlab.com/acme/late-orders.git",
        "provider": "gitlab",
    }
    req = doc["requirements"]
    assert req["reference_code"] == "https://github.com/acme/late-orders-demo"
    assert req["monitoring"] == {
        "feature_logging": True,
        "watch": "drift in order value",
    }
    # A daily run fires at the UI's default time when the answers name none.
    assert (req["system_type"], req["sla"]) == (
        "batch",
        {"batch": {"cadence": "daily", "at": "02:00"}},
    )
    assert req["data_sources"] == [
        {
            "name": "orders",
            "kind": "synthetic",
            "shape": "events",
            "status": "needs_generation",
        }
    ]
    assert doc["data"]["orders"]["generator"]["story"] == "10k orders"
    assert doc["app"] == {
        "kind": "dashboard",
        "description": "ops reads it",
        "wanted": True,
        "status": "pending",
    }
    assert doc["system"]["version"] == "0.1.0"
    assert quiet == [(tmp_path / "late-orders", "Late orders")]


def test_the_factory_ui_is_never_asked_in_the_terminal(tmp_path, monkeypatch, quiet):
    # The Factory runs the create in a Terminal tab no one sees until the system is registered.
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path))
    monkeypatch.setenv("HOPS_NO_INPUT", "1")
    path = _answers(
        tmp_path,
        slug="live-recs",
        description="recommend articles while a customer browses",
        system_type="realtime",
    )
    done = _run(tmp_path, monkeypatch, [], "--answers", path)
    assert done.exit_code == 0, done.output
    assert "Which data" not in done.output and "Latency" not in done.output
    doc = _doc(tmp_path / "live-recs")
    assert "data_sources" not in doc["requirements"]
    assert "app" not in doc
    # A Hopsworks home is always a new repository; nothing to ask.
    assert doc["system"]["repo"] == {"url": "new"}
    assert quiet == [(tmp_path / "live-recs", "Live recs")]


def test_the_uis_answers_override_an_example(tmp_path, monkeypatch, quiet):
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path))
    path = _answers(
        tmp_path,
        slug="my-helpdesk",
        example="helpdesk-example",
        description="answers questions about our returns policy",
        data_sources=[
            {"name": "docs", "kind": "file"},
            {
                "name": "user_events",
                "kind": "synthetic",
                "shape": "events",
                "story": "50 users",
            },
        ],
        llm={"source": "DEFAULT"},
    )
    done = _run(tmp_path, monkeypatch, [], "--answers", path)
    assert done.exit_code == 0, done.output
    assert "Which LLM" not in done.output
    doc = _doc(tmp_path / "my-helpdesk")
    assert doc["system"]["example"] == "helpdesk-example"
    assert doc["requirements"]["description"].startswith("answers questions about")
    assert doc["inference"]["agent"]["deployment"] == "helpdeskagent"
    assert doc["inference"]["agent"]["llm"] == {"source": "DEFAULT"}
    docs, events = doc["requirements"]["data_sources"]
    assert docs == {"name": "docs", "kind": "file", "status": "needs_download"}
    assert doc["data"]["user_events"]["generator"]["story"] == "50 users"
    assert doc["data"]["user_events"]["writes"]["feature_group"] == "user_events"
    # A second Create resumes the system rather than failing on it.
    again = _run(tmp_path, monkeypatch, [], "--answers", path)
    assert again.exit_code == 0
    assert "Resuming my-helpdesk" in again.output


def test_answers_are_checked(tmp_path, monkeypatch, quiet):
    bad = _run(
        tmp_path, monkeypatch, [], "--answers", _answers(tmp_path, slug="Has Space")
    )
    assert bad.exit_code != 0 and "lowercase" in bad.output
    agent = _run(
        tmp_path,
        monkeypatch,
        [],
        "--answers",
        _answers(
            tmp_path,
            slug="helper",
            system_type="agent",
            monitoring={"feature_logging": True},
        ),
    )
    assert agent.exit_code != 0 and "batch or realtime" in agent.output


def test_a_resumed_interview_skips_what_is_answered(tmp_path, monkeypatch, quiet):
    first = _example(tmp_path, monkeypatch, ["1"], "recs-example")
    assert first.exit_code == 0, first.output
    done = _run(tmp_path, monkeypatch, [], "recs-example")
    assert done.exit_code == 0, done.output
    assert "Latency" not in done.output and "Which data" not in done.output


def test_a_finished_interview_registers_the_system_once(tmp_path, monkeypatch, quiet):
    done = _example(tmp_path, monkeypatch, ["1"], "churn-example")
    assert done.exit_code == 0, done.output
    assert quiet == [(tmp_path / "churn-example", "Churn next month")]


def test_a_failed_registration_does_not_lose_the_interview(
    tmp_path, monkeypatch, quiet
):
    def refuse(ctx, path, name=None, factory=None):
        raise RuntimeError("registry unavailable")

    monkeypatch.setattr(mlsystem, "register", refuse)
    done = _example(tmp_path, monkeypatch, ["1"], "churn-example")
    assert done.exit_code == 0, done.output
    assert "Not registered in the project's ML systems" in done.output
    assert (tmp_path / "churn-example" / "system.yaml").exists()


def test_code_in_the_hopsfs_mount_is_registered_by_its_project_path(
    tmp_path, monkeypatch
):
    home = tmp_path / "hopsfs" / "Users" / "meb10000"
    (home / "churn-example").mkdir(parents=True)
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(home))
    assert (
        mlsystem.code_location(home / "churn-example", "churndemo")
        == "/Projects/churndemo/Users/meb10000/churn-example"
    )


def test_code_outside_hopsfs_is_registered_by_its_repository(tmp_path, monkeypatch):
    monkeypatch.delenv("HOPSFS_USER_HOME_DIR", raising=False)
    repo = tmp_path / "laptop"
    (repo / "churn-example").mkdir(parents=True)
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(repo),
            "remote",
            "add",
            "origin",
            "git@github.com:o/churn.git",
        ],
        check=True,
    )
    assert (
        mlsystem.code_location(repo / "churn-example")
        == "git@github.com:o/churn.git#hopsworks-path=/churn-example"
    )
    assert mlsystem.code_location(repo) == "git@github.com:o/churn.git"
    (tmp_path / "loose").mkdir()
    with pytest.raises(click.ClickException):
        mlsystem.code_location(tmp_path / "loose")


def test_the_login_banner_is_silenced_for_its_own_thread_only(monkeypatch):
    real = io.StringIO()
    monkeypatch.setattr(sys, "stdout", real)

    in_login = threading.Event()
    prompted = threading.Event()

    class FakeSdk:
        @staticmethod
        def login(**kwargs):
            in_login.set()
            prompted.wait(30)
            print("Logged in to project")
            return "project"

    thread = threading.Thread(target=auth._quiet_login, args=(FakeSdk, {}))
    thread.start()
    in_login.wait(30)
    print("a prompt")
    prompted.set()
    thread.join()
    written = real.getvalue()
    assert "a prompt" in written
    assert "Logged in" not in written


def test_a_system_from_an_older_template_still_resumes(tmp_path, monkeypatch, quiet):
    first = _example(tmp_path, monkeypatch, ["1"], "recs-example")
    assert first.exit_code == 0, first.output
    (tmp_path / "recs-example" / "set.py").unlink()
    done = _run(tmp_path, monkeypatch, [], "recs-example")
    assert done.exit_code == 0, done.output


def test_an_agent_with_data_sources_records_the_uis_llm_pick(
    tmp_path, monkeypatch, quiet
):
    path = _answers(
        tmp_path,
        slug="faq-agent",
        system_type="agent",
        description="answers questions about our products",
        data_sources=[{"name": "products", "kind": "feature_group", "version": 2}],
        llm={"source": "EXTERNAL", "id": "openai/gpt-5.4"},
    )
    done = _run(tmp_path, monkeypatch, [], "--answers", path)
    assert done.exit_code == 0, done.output
    doc = _doc(tmp_path / "faq-agent")
    # The answers picked the model, so the CLI never asks for one.
    assert "Which LLM" not in done.output
    assert doc["inference"]["agent"]["llm"] == {
        "source": "EXTERNAL",
        "id": "openai/gpt-5.4",
    }
    assert doc["requirements"]["data_sources"][0]["kind"] == "feature_group"


@pytest.mark.parametrize(
    ("llm", "said"),
    [
        ("account", "clone the current ml-agent factory"),
        ({"source": "EXTERNAL"}, "source one of"),
        ({"source": "EXTERNAL", "id": " "}, "its id is empty"),
        ({"source": "VENDOR", "id": "gpt"}, "source one of"),
        ({"source": "DEFAULT", "id": "gpt"}, "source one of"),
        ({"source": "EXTERNAL", "id": "gpt", "api_key": "x"}, "source one of"),
    ],
)
def test_an_llm_answer_that_is_not_a_pick_creates_nothing(
    tmp_path, monkeypatch, quiet, llm, said
):
    answers = {
        "slug": "faq-agent",
        "system_type": "agent",
        "description": "faq",
        "data_sources": [{"name": "products", "kind": "feature_group", "version": 2}],
    }
    done = _run(
        tmp_path, monkeypatch, [], "--answers", _answers(tmp_path, **answers, llm=llm)
    )
    assert done.exit_code != 0
    assert said in done.output
    assert not (tmp_path / "faq-agent").exists()
    # The corrected answers create the system: nothing of the refused run was recorded.
    fixed = _answers(tmp_path, **answers, llm={"source": "PROJECT", "id": "qwen"})
    again = _run(tmp_path, monkeypatch, [], "--answers", fixed)
    assert again.exit_code == 0, again.output
    assert _doc(tmp_path / "faq-agent")["inference"]["agent"]["llm"]["id"] == "qwen"


def test_a_factory_forms_answers_are_normalized():
    answers = build._normalized(
        {
            "sources": {
                "feature_groups": [{"name": "orders", "version": 2}],
                "synthetic": [
                    {
                        "shape": "events",
                        "story": "Clickstream for a web shop: 5,000 visitors",
                    },
                    {"name": "customers", "story": "5k customers"},
                ],
                "files": [{"name": "docs"}],
            },
            "app": {"kind": "none", "description": "unused"},
            "sla": {"batch": {"cadence": "hourly", "at": "02:00"}},
            "monitoring": {"feature_logging": False, "watch": " "},
        },
        "batch",
    )
    assert answers["data_sources"] == [
        {"name": "orders", "kind": "feature_group", "version": 2},
        {
            "name": "clickstream_web_shop",
            "kind": "synthetic",
            "shape": "events",
            "story": "Clickstream for a web shop: 5,000 visitors",
        },
        {
            "name": "customers",
            "kind": "synthetic",
            "shape": "batch",
            "story": "5k customers",
        },
        {"name": "docs", "kind": "file"},
    ]
    assert answers["app"] == {"wanted": False}
    assert answers["consumers"] == "api"
    # 02:00 is a daily time; an hourly run fires on the hour unless told a minute.
    assert answers["sla"]["batch"]["at"] == ":00"
    assert "monitoring" not in answers and "sources" not in answers


def test_a_typed_source_name_becomes_an_identifier():
    answers = build._normalized(
        {
            "sources": {
                "synthetic": [
                    {"name": "Clickstream data", "story": "clicks on a retail website"},
                    {"name": "2024 orders", "story": "orders"},
                ],
                "files": [{"name": "Help desk docs"}, {}],
            }
        },
        "agent",
    )
    assert [s["name"] for s in answers["data_sources"]] == [
        "clickstream_data",
        "s_2024_orders",
        "help_desk_docs",
        "files_2",
    ]


def test_a_realtime_systems_tracing_is_recorded_as_asked(tmp_path, monkeypatch, quiet):
    path = _answers(
        tmp_path,
        slug="fraud-live",
        description="whether a transaction is fraud",
        system_type="realtime",
        sla={"realtime": {"p99_ms": 100, "throughput_qps": 10}},
        consumers="api",
        data_sources=[{"name": "tx", "kind": "synthetic", "story": "10k tx"}],
        app={"wanted": False},
        repo={"create": False, "url": "https://gitlab.com/acme/fraud-live.git"},
        monitoring={
            "feature_logging": False,
            "tracing": {
                "enabled": True,
                "sampling_percentage": "0.1",
                "duration_days": 14,
            },
        },
    )
    done = _run(tmp_path, monkeypatch, [], "--answers", path)
    assert done.exit_code == 0, done.output
    assert _doc(tmp_path / "fraud-live")["requirements"]["monitoring"] == {
        "feature_logging": False,
        "tracing": {"sampling_percentage": 0.1, "duration_days": 14},
    }


def test_tracing_switched_off_in_the_form_asks_for_nothing():
    answers = build._normalized(
        {
            "monitoring": {
                "feature_logging": False,
                "watch": "",
                "tracing": {
                    "enabled": False,
                    "sampling_percentage": "10",
                    "duration_days": 7,
                },
            },
        },
        "realtime",
    )
    assert "monitoring" not in answers


@pytest.mark.parametrize(
    ("kind", "tracing", "message"),
    [
        ("batch", {"enabled": True}, "for a realtime system"),
        ("realtime", {"enabled": True, "sampling_percentage": 101}, "0 to 100"),
        ("realtime", {"enabled": True, "duration_days": 0}, "at least 1"),
        (
            "realtime",
            {"enabled": True, "duration_days": "a week"},
            "monitoring.tracing",
        ),
    ],
)
def test_a_tracing_answer_outside_its_range_is_refused(kind, tracing, message):
    with pytest.raises(click.BadParameter, match=message):
        build._tracing_record(tracing, kind)
