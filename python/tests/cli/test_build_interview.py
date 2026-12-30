"""The ML system interview `hops factory run` asks in the terminal: what each answer records, and how the background listing behaves."""

from __future__ import annotations

import json
import subprocess
import threading
from types import SimpleNamespace
from unittest import mock

import click
import pytest
import yaml
from click.testing import CliRunner
from hopsworks.cli import session
from hopsworks.cli.commands import build, mlsystem
from hopsworks.cli.main import cli
from hopsworks_common.core import factory_api
from hsfs import feature_group, feature_store

from tests.cli.helpers import llm_models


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


def _group(name: str, version: int):
    group = mock.Mock(spec=feature_group.FeatureGroup)
    group.name, group.version = name, version
    return group


@pytest.fixture
def cluster(tmp_path, monkeypatch, authed_config):
    """The project the interview lists, the commands it runs, and the registrations it makes.

    `hops` subcommands the interview runs are recorded and answered with `.returncode`; other subprocesses run.
    """
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("HOPS_NO_INPUT", raising=False)
    monkeypatch.delenv("HOPSFS_USER_HOME_DIR", raising=False)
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
    state = SimpleNamespace(groups=[], shared=[], error=None, commands=[], returncode=0)
    project = mock.Mock()
    project.name = "demo"

    store = mock.Mock(spec=feature_store.FeatureStore)
    store.get_feature_groups.side_effect = lambda: state.groups

    def stores(ctx):
        if state.error:
            raise state.error
        return [store, *state.shared]

    monkeypatch.setattr(session, "require_auth", lambda ctx: None)
    monkeypatch.setattr(session, "get_project", lambda ctx: project)
    monkeypatch.setattr(session, "get_accessible_feature_stores", stores)
    monkeypatch.setattr(
        mlsystem, "register", lambda ctx, path, name=None, factory=None: None
    )
    real_run = subprocess.run

    def run(cmd, **kwargs):
        if cmd[0] != "hops":
            return real_run(cmd, **kwargs)
        state.commands.append((cmd, kwargs.get("env")))
        return subprocess.CompletedProcess(cmd, state.returncode)

    monkeypatch.setattr(build.subprocess, "run", run)
    return state


def _interview(tmp_path, typed, **answers):
    path = tmp_path.parent / f"{tmp_path.name}-answers.json"
    path.write_text(json.dumps(answers), encoding="utf-8")
    return CliRunner().invoke(
        cli,
        ["factory", "run", "ml-test", "--no-launch", "--answers", str(path)],
        input="".join(f"{t}\n" for t in typed),
    )


def _doc(tmp_path, slug: str) -> dict:
    return yaml.safe_load((tmp_path / slug / "system.yaml").read_text(encoding="utf-8"))


# Everything a batch system needs but its data, so only the data is asked.
ONLY_DATA = {
    "system_type": "batch",
    "sla": {"batch": {"cadence": "daily"}},
    "app": {"wanted": False},
    "repo": {"create": True},
}


def test_an_interactive_build_records_the_project_selected_at_login(
    tmp_path, cluster, authed_config, monkeypatch
):
    authed_config.project = ""
    monkeypatch.setattr(session, "get_config", lambda ctx: authed_config)
    catalog = mock.Mock()
    monkeypatch.setattr(session, "get_accessible_feature_stores", catalog)
    result = _interview(tmp_path, ["1"], slug="sales", example="churn-example")
    assert result.exit_code == 0, result.output
    assert _doc(tmp_path, "sales")["system"]["target"]["project"] == "demo"
    catalog.assert_not_called()


def test_a_batch_interview_records_every_kind_of_source(tmp_path, cluster):
    cluster.groups = [_group("orders", 1), _group("users", 2)]
    data = tmp_path / "returns-2024.csv"
    data.write_text("id\n1\n")
    typed = [
        "4",  # another cadence
        "every 6 hours",
        "9",  # not in the list: asked again
        "one",  # not a number: asked again
        "1,3,4,5",
        str(data),
        "",  # its name: the file's stem
        "2",  # events
        "Click Stream",  # not an identifier: asked again
        "clicks",
        "1k visitors click on products",
        "",  # the system holding the data: sql, the default
        "crm_db",
        "MYSQL",
        "3306",
        "crm",
        "s3cret",  # the password, hidden
        "",  # no wallet password
        "orders",
        "1",  # a dashboard
        "ops reads it every morning",
        "",  # a new repository, the only choice outside a git work tree
    ]
    result = _interview(tmp_path, typed, slug="late-orders", system_type="batch")
    assert result.exit_code == 0, result.output
    assert "Pick numbers from the list." in result.output
    assert "  1. orders v1" in result.output
    assert "  2. users v2" in result.output
    assert "lowercase letters, digits and underscores" in result.output
    assert "s3cret" not in result.output
    (mkdir, _), (upload, _), (create, env) = cluster.commands
    location = "Resources/late-orders/data/"
    assert mkdir == ["hops", "files", "mkdir", location]
    assert upload == ["hops", "files", "upload", str(data), location]
    assert create[:5] == ["hops", "datasource", "create", "sql", "crm_db"]
    assert "--database-type" in create
    assert "s3cret" not in create
    assert env["HOPSWORKS_DS_SQL_PASSWORD"] == "s3cret"
    assert "HOPSWORKS_DS_SQL_WALLET_PASSWORD" not in env
    doc = _doc(tmp_path, "late-orders")
    req = doc["requirements"]
    assert req["sla"] == {"batch": {"cadence": "every 6 hours"}}
    assert req["data_sources"] == [
        {"name": "orders", "kind": "feature_group", "version": 1, "status": "present"},
        {
            "name": "returns_2024",
            "kind": "file",
            "location": location,
            "status": "present",
        },
        {
            "name": "clicks",
            "kind": "synthetic",
            "shape": "events",
            "status": "needs_generation",
        },
        {
            "name": "crm_db",
            "kind": "datasource",
            "type": "sql",
            "connector": "crm_db",
            "status": "connected",
            "table": "orders",
        },
    ]
    assert doc["data"]["clicks"]["generator"]["story"] == (
        "1k visitors click on products"
    )
    assert req["consumers"] == "ui"
    assert doc["app"] == {
        "wanted": True,
        "kind": "dashboard",
        "description": "ops reads it every morning",
        "status": "pending",
    }
    assert doc["system"]["repo"] == {"url": "new"}
    assert doc["system"]["target"]["project"] == "demo"


@pytest.mark.parametrize(
    ("typed", "consumers", "app"),
    [
        (
            ["", "2", "a search page"],
            "ui",
            {
                "wanted": True,
                "kind": "query_ui",
                "description": "a search page",
                "status": "pending",
            },
        ),
        (["", "3"], "api", {"wanted": False, "status": "skipped"}),
    ],
    ids=["query-ui", "api"],
)
def test_how_batch_predictions_are_used_decides_the_app(
    tmp_path, cluster, typed, consumers, app
):
    result = _interview(
        tmp_path,
        typed,
        slug="late-orders",
        system_type="batch",
        repo={"create": True},
        data_sources=[{"name": "orders", "kind": "file"}],
    )
    assert result.exit_code == 0, result.output
    doc = _doc(tmp_path, "late-orders")
    assert doc["requirements"]["sla"] == {"batch": {"cadence": "daily"}}
    assert doc["requirements"]["consumers"] == consumers
    assert doc["app"] == app


def test_a_file_in_the_hopsfs_mount_is_recorded_where_it_is(
    tmp_path, cluster, monkeypatch
):
    home = tmp_path / "hopsfs" / "Users" / "me"
    home.mkdir(parents=True)
    data = tmp_path / "hopsfs" / "Resources" / "orders.csv"
    data.parent.mkdir()
    data.write_text("id\n")
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(home))
    result = _interview(tmp_path, ["1", str(data), ""], slug="late-orders", **ONLY_DATA)
    assert result.exit_code == 0, result.output
    assert cluster.commands == []
    [source] = _doc(tmp_path, "late-orders")["requirements"]["data_sources"]
    assert source["location"] == "Resources/orders.csv"


def test_a_failed_upload_stops_the_interview(tmp_path, cluster):
    cluster.returncode = 1
    data = tmp_path / "orders.csv"
    data.write_text("id\n")
    result = _interview(tmp_path, ["1", str(data), ""], slug="late-orders", **ONLY_DATA)
    assert result.exit_code != 0
    assert f"uploading {data} failed" in result.output


def test_a_feature_group_of_a_shared_store_is_recorded_with_its_store(
    tmp_path, cluster
):
    cluster.groups = [_group("customers", 1)]
    shared = mock.Mock(spec=feature_store.FeatureStore)
    shared.name = "partners_featurestore"
    shared.get_feature_groups.return_value = [_group("customers", 1)]
    cluster.shared = [shared]
    result = _interview(tmp_path, ["2"], slug="churn", **ONLY_DATA)
    assert result.exit_code == 0, result.output
    assert "  1. customers v1\n" in result.output
    assert "  2. customers v1 in partners_featurestore" in result.output
    assert _doc(tmp_path, "churn")["requirements"]["data_sources"] == [
        {
            "name": "customers",
            "kind": "feature_group",
            "version": 1,
            "feature_store": "partners_featurestore",
            "status": "present",
        }
    ]


def test_a_data_source_that_is_not_created_is_left_out(tmp_path, cluster):
    cluster.returncode = 1
    typed = ["3", "", "crm_db", "MYSQL", "3306", "crm", "", ""]
    result = _interview(tmp_path, typed, slug="late-orders", **ONLY_DATA)
    assert result.exit_code == 0, result.output
    assert "The data source was not created; continuing without it." in result.output
    assert "data_sources" not in _doc(tmp_path, "late-orders")["requirements"]


def test_a_data_source_without_a_table_leaves_the_table_to_choose_later(
    tmp_path, cluster
):
    typed = ["3", "", "crm_db", "MYSQL", "3306", "crm", "", "", ""]
    result = _interview(tmp_path, typed, slug="late-orders", **ONLY_DATA)
    assert result.exit_code == 0, result.output
    [source] = _doc(tmp_path, "late-orders")["requirements"]["data_sources"]
    assert source["status"] == "connected"
    assert "table" not in source


def test_without_input_outside_a_hopsworks_home_the_build_asks_where_the_code_goes(
    tmp_path, cluster, monkeypatch
):
    monkeypatch.setenv("HOPS_NO_INPUT", "1")
    result = _interview(tmp_path, [], slug="late-orders", system_type="batch")
    assert result.exit_code == 0, result.output
    assert "Where should the code go?" not in result.output
    assert "repo" not in _doc(tmp_path, "late-orders")["system"]


def test_a_realtime_interview_asks_the_latency_and_throughput(tmp_path, cluster):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    origin = "https://github.com/acme/ml.git"
    subprocess.run(
        ["git", "-C", str(tmp_path), "remote", "add", "origin", origin], check=True
    )
    cluster.error = RuntimeError("feature stores unavailable")
    typed = [
        "",  # synthetic data, the default without feature groups
        "",  # tables
        "tx",
        "10k card transactions",
        "n",  # no app
        "4",  # another latency
        "250",
        "4",  # another throughput
        "12.5",
        "1",  # this repository
    ]
    result = _interview(tmp_path, typed, slug="fraud-live", system_type="realtime")
    assert result.exit_code == 0, result.output
    assert "Could not list the project (feature stores unavailable)" in result.output
    doc = _doc(tmp_path, "fraud-live")
    assert doc["requirements"]["sla"] == {
        "realtime": {"p99_ms": 250, "throughput_qps": 12.5}
    }
    assert doc["requirements"]["consumers"] == "api"
    assert doc["app"] == {"wanted": False, "kind": "query_ui", "status": "skipped"}
    [source] = doc["requirements"]["data_sources"]
    assert (source["name"], source["shape"]) == ("tx", "batch")
    assert doc["system"]["repo"] == {"url": origin}


@pytest.mark.parametrize(
    ("latency", "throughput", "sla"),
    [("1", "3", (50, 1000)), ("", "", (100, 100))],
)
def test_a_listed_latency_and_throughput_are_recorded(
    tmp_path, cluster, latency, throughput, sla
):
    answers = {
        "system_type": "realtime",
        "data_sources": [{"name": "tx", "kind": "file"}],
        "app": {"wanted": True},
        "repo": {"create": True},
    }
    result = _interview(tmp_path, [latency, throughput], slug="fraud-live", **answers)
    assert result.exit_code == 0, result.output
    assert _doc(tmp_path, "fraud-live")["requirements"]["sla"] == {
        "realtime": {"p99_ms": sla[0], "throughput_qps": sla[1]}
    }


def test_an_agent_interview_picks_a_model_of_the_llm_gateway(
    tmp_path, cluster, monkeypatch
):
    monkeypatch.setattr(build, "llm_models", lambda ctx: llm_models())
    # No sources, an app, the project default model, where the code goes.
    typed = ["none", "y", "", ""]
    result = _interview(tmp_path, typed, slug="helper", system_type="agent")
    assert result.exit_code == 0, result.output
    assert "openai/gpt-5.4" in result.output
    doc = _doc(tmp_path, "helper")
    assert "data_sources" not in doc["requirements"]
    assert doc["app"] == {"wanted": True, "kind": "chat", "status": "pending"}
    assert doc["requirements"]["sla"] == {
        "agent": {"p99_ms": 5000, "throughput_qps": 2}
    }
    assert doc["inference"] == {
        "mode": "agent",
        "agent": {"llm": {"source": "DEFAULT"}},
        "status": "pending",
    }


def test_a_default_the_project_cannot_call_is_not_offered(
    tmp_path, cluster, monkeypatch
):
    models = llm_models(default_routable=False)
    monkeypatch.setattr(build, "llm_models", lambda ctx: models)
    # Enter takes the running gpt-5.4, the model an answers file starts on.
    typed = ["none", "n", "", ""]
    result = _interview(tmp_path, typed, slug="helper", system_type="agent")
    assert result.exit_code == 0, result.output
    assert "The project default model" not in result.output
    assert _doc(tmp_path, "helper")["inference"]["agent"]["llm"] == {
        "source": "EXTERNAL",
        "id": "openai/gpt-5.4",
    }


def test_an_agent_interview_stops_when_the_models_cannot_be_listed(
    tmp_path, cluster, monkeypatch
):
    project = session.get_project(None)
    project.get_model_serving.return_value.get_llm_models.side_effect = ConnectionError(
        "cluster unreachable"
    )
    result = _interview(tmp_path, ["none", "n"], slug="helper", system_type="agent")
    assert result.exit_code != 0
    assert (
        "Could not list the models of the project's LLM gateway: cluster unreachable"
        in result.output
    )


def test_a_system_whose_requirements_are_met_goes_straight_to_the_build(
    tmp_path, cluster, monkeypatch
):
    answers = {"slug": "churn-example", "example": "churn-example"}
    first = _interview(tmp_path, [""], **answers)
    assert first.exit_code == 0, first.output
    spec = tmp_path / "churn-example" / "system.yaml"
    doc = yaml.safe_load(spec.read_text(encoding="utf-8"))
    doc["requirements"]["status"] = "met"
    del doc["system"]["repo"]
    spec.write_text(yaml.safe_dump(doc), encoding="utf-8")
    catalog = mock.Mock(side_effect=ConnectionError("catalog offline"))
    monkeypatch.setattr(session, "get_accessible_feature_stores", catalog)
    register = mock.Mock()
    monkeypatch.setattr(mlsystem, "register", register)
    again = CliRunner().invoke(
        cli, ["factory", "run", "ml-test", "churn-example", "--no-launch"]
    )
    assert again.exit_code == 0, again.output
    assert "Where should the code go?" not in again.output
    assert "hops factory launch -- '/hops-build churn-example'" in again.output
    assert _doc(tmp_path, "churn-example")["requirements"] == doc["requirements"]
    catalog.assert_not_called()
    register.assert_called_once()
    assert register.call_args.args[1] == spec.parent


def test_an_interview_with_recorded_sources_skips_the_catalog(
    tmp_path, cluster, monkeypatch
):
    catalog = mock.Mock(side_effect=ConnectionError("catalog offline"))
    monkeypatch.setattr(session, "get_accessible_feature_stores", catalog)
    source = {"name": "customers", "kind": "feature_group", "version": 4}
    result = _interview(
        tmp_path,
        ["3"],
        slug="churn",
        system_type="batch",
        data_sources=[source],
        sla={"batch": {"cadence": "daily"}},
        repo={"create": True},
    )
    assert result.exit_code == 0, result.output
    assert "Which data should it learn from?" not in result.output
    doc = _doc(tmp_path, "churn")
    assert doc["requirements"]["data_sources"] == [{**source, "status": "present"}]
    assert doc["app"] == {"wanted": False, "status": "skipped"}
    catalog.assert_not_called()


@pytest.mark.parametrize(
    ("answers", "message"),
    [
        ({"system_type": "streaming"}, "system_type 'streaming' is not one of"),
        ({"example": "fraud"}, "'fraud' is not one of"),
    ],
)
def test_answers_the_build_does_not_know_are_refused(
    tmp_path, cluster, answers, message
):
    result = _interview(tmp_path, [], slug="late-orders", **answers)
    assert result.exit_code != 0
    assert message in result.output


def _prefetch(host="https://c.example", project="demo"):
    prefetch = mock.Mock(spec=build._Prefetch)
    prefetch.host, prefetch.project = host, project
    return prefetch


def test_the_build_refuses_answer_keys_it_does_not_read(tmp_path):
    with pytest.raises(click.BadParameter, match="unknown keys colour, size"):
        build._from_answers(
            _prefetch(), tmp_path, {"slug": "x", "size": 1, "colour": "red"}
        )


def test_the_build_resumes_a_slug_already_recorded_without_applying_the_answers(
    tmp_path, capsys
):
    first = build._from_answers(
        _prefetch(), tmp_path, {"slug": "late-orders", "system_type": "batch"}
    )
    again = build._from_answers(
        _prefetch(), tmp_path, {"slug": "late-orders", "system_type": "realtime"}
    )
    assert again.target == first.target
    assert again.requirements["system_type"] == "batch"
    assert "late-orders already exists here; resuming it." in capsys.readouterr().err


@pytest.mark.parametrize(
    ("slug", "message"),
    [("late-orders", "already holds a system"), ("Late", "is not a slug")],
)
def test_a_system_is_created_only_in_a_free_directory_with_a_slug(
    tmp_path, slug, message
):
    build._from_answers(_prefetch(), tmp_path, {"slug": "late-orders"})
    with pytest.raises(click.ClickException, match=message):
        build._create(tmp_path, slug)


def test_a_slug_with_capitals_or_spaces_is_refused():
    with pytest.raises(
        click.BadParameter, match="lowercase letters, digits and hyphens"
    ):
        build._slug("Late Orders")


def test_synthetic_sources_with_the_same_story_get_numbered_names():
    answers = build._normalized(
        {
            "sources": {
                "synthetic": [
                    {"story": "Clicks on the web shop"},
                    {"story": "Clicks on the web shop, by hour"},
                ]
            }
        },
        "batch",
    )
    assert [s["name"] for s in answers["data_sources"]] == [
        "clicks_web_shop",
        "clicks_web_shop_2",
    ]


def test_a_form_with_no_sources_records_none():
    assert "data_sources" not in build._normalized(
        {"sources": {"feature_groups": [], "synthetic": [], "files": []}}, "batch"
    )


def test_a_synthetic_source_without_a_story_records_no_generator(tmp_path):
    system = build._from_answers(
        _prefetch(),
        tmp_path,
        {
            "slug": "late-orders",
            "system_type": "batch",
            "data_sources": [{"name": "orders", "kind": "synthetic"}],
        },
    )
    assert "generator" not in (system.doc.get("data") or {}).get("orders", {})
    assert system.doc["data"]["status"] == "pending"


def _blocked_prefetch(monkeypatch):
    """A prefetch whose login waits until `release` is set."""
    release = threading.Event()
    monkeypatch.setattr(
        session,
        "get_config",
        lambda ctx: SimpleNamespace(host="https://c.example", project="demo"),
    )
    monkeypatch.setattr(session, "require_auth", lambda ctx: release.wait(30))
    monkeypatch.setattr(session, "get_project", lambda ctx: None)
    monkeypatch.setattr(session, "get_accessible_feature_stores", lambda ctx: [])
    prefetch = build._Prefetch(mock.Mock(spec=click.Context))
    prefetch.start()
    return prefetch, release


def test_ready_waits_for_a_listing_still_running(monkeypatch, capsys):
    prefetch, release = _blocked_prefetch(monkeypatch)
    real_join = prefetch.join

    def join(timeout=None):
        release.set()
        real_join(timeout)

    prefetch.join = join
    assert prefetch.ready().error is None
    assert "Waiting for the project listing..." in capsys.readouterr().err


def test_ready_gives_up_on_a_listing_that_does_not_answer(monkeypatch):
    prefetch, release = _blocked_prefetch(monkeypatch)
    prefetch.join = lambda timeout=None: None
    try:
        assert prefetch.ready().error == (
            "the project did not answer within 30 seconds"
        )
    finally:
        release.set()
        threading.Thread.join(prefetch, 5)
