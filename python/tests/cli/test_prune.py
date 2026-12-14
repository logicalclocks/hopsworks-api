"""``hops prune``: names, the dry run, what is kept, what blocks, and what is still listed."""

from __future__ import annotations

import json
from types import SimpleNamespace as NS

import pytest
from click.testing import CliRunner
from hopsworks.cli import prune, teardown
from hopsworks.cli.main import cli


ME = NS(username="meb10000", email="me@example.com", first_name="Me", last_name="B")
OTHER = NS(
    username="oth20000", email="other@example.com", first_name="Other", last_name="C"
)


# A colleague with the caller's first and last name.
TWIN = NS(username="twn30000", email="twin@example.com", first_name="Me", last_name="B")


def rest_user(user):
    """A user as the REST API returns one."""
    return {
        "username": user.username,
        "email": user.email,
        "firstname": user.first_name,
        "lastname": user.last_name,
    }


class Missing(Exception):
    response = NS(status_code=404)


class Item:
    """An asset in the fake project; delete removes it from its store unless told to stay."""

    def __init__(self, store, key, stays=False, fails=None, **fields):
        self._store, self._key, self._stays, self._fails = store, key, stays, fails
        self.calls = []
        self.__dict__.update(fields)

    def stop(self):
        self.calls.append("stop")

    def unschedule(self):
        self.calls.append("unschedule")

    def delete(self, force=None):
        self.calls.append(("delete", force))
        if self._fails:
            raise RuntimeError(self._fails)
        if not self._stays:
            del self._store[self._key]


class Project:
    id = 1
    name = "demo"

    def __init__(self):
        self.apps, self.deployments, self.jobs = {}, {}, {}
        self.models, self.views, self.groups = {}, {}, {}
        self.envs = {}
        self.view_creators = {}
        self.jupyter_env = "python-feature-pipeline"

    def get_environment_api(self):
        return NS(get_environment=self.envs.get)

    def env(self, name, creator=ME):
        self.envs[name] = Item(
            self.envs,
            name,
            name=name,
            creator=creator and creator.username,
            preinstalled=creator is None,
        )
        return self.envs[name]

    def get_app_api(self):
        return NS(get_app=self.apps.get, get_apps=lambda: list(self.apps.values()))

    def get_model_serving(self):
        return NS(
            get_deployment=self.deployments.get,
            get_deployments=lambda: list(self.deployments.values()),
        )

    def get_job_api(self):
        def get_job(name):
            if name not in self.jobs:
                raise Missing(name)
            return self.jobs[name]

        return NS(get_job=get_job, get_jobs=lambda: list(self.jobs.values()))

    def get_model_registry(self):
        return NS(get_model=lambda name, version: self.models.get((name, version)))

    def get_feature_store(self):
        return NS(
            get_feature_view=lambda name, version: self.views.get((name, version)),
            get_feature_group=lambda name, version: self.groups.get((name, version)),
        )

    # Builders.
    def app(self, name, creator=ME, **f):
        f = {"agent_deployment_id": None, **f}
        self.apps[name] = Item(
            self.apps, name, name=name, _creator=creator.username, **f
        )
        return self.apps[name]

    def deployment(self, name, creator=ME, **f):
        f = {
            "id": len(self.deployments) + 10,
            "version": 1,
            "model_name": None,
            "model_version": None,
            **f,
        }
        self.deployments[name] = Item(
            self.deployments,
            name,
            name=name,
            creator=f"{creator.first_name} {creator.last_name}",
            **f,
        )
        return self.deployments[name]

    def job(self, name, creator=ME, scheduled=False, **f):
        self.jobs[name] = Item(
            self.jobs,
            name,
            name=name,
            creator=rest_user(creator),
            job_schedule=NS(enabled=True) if scheduled else None,
            **f,
        )
        return self.jobs[name]

    def model(self, name, version, creator=ME, **f):
        key = (name, version)
        self.models[key] = Item(
            self.models,
            key,
            name=name,
            version=version,
            creator={"href": "https://h/users/1"},
            user=f"{creator.first_name} {creator.last_name}",
            **f,
        )
        return self.models[key]

    def view(self, name, version, creator=ME, models=(), configs=None, **f):
        key = (name, version)
        self.view_creators[key] = creator
        self.views[key] = Item(
            self.views,
            key,
            name=name,
            version=version,
            featurestore_id=67,
            get_feature_monitoring_configs=lambda name=None: (configs or {}).get(name),
            get_models=lambda: list(models),
            get_training_datasets=lambda: [1, 2],
            **f,
        )
        return self.views[key]

    def group(self, name, version, creator=ME, views=(), derived=(), configs=None, **f):
        f = {
            "get_feature_monitoring_configs": lambda name=None: (configs or {}).get(
                name
            ),
            **f,
        }
        key = (name, version)
        self.groups[key] = Item(
            self.groups,
            key,
            name=name,
            version=version,
            creator=creator,
            get_generated_feature_views=lambda: NS(
                accessible=list(views), inaccessible=[]
            ),
            get_generated_feature_groups=lambda: NS(
                accessible=list(derived), inaccessible=[]
            ),
            **f,
        )
        return self.groups[key]


@pytest.fixture
def project(monkeypatch):
    from hopsworks.cli import session
    from hopsworks_common.core import users_api

    made = Project()
    monkeypatch.setattr(session, "get_project", lambda ctx: made)
    monkeypatch.setattr(teardown, "require_data_owner", lambda project: None)
    monkeypatch.setattr(users_api.UsersApi, "_get_current_user", lambda self: ME)
    from hopsworks_common.core import rest

    def send(method, path, **kwargs):
        # The raw reads the verb makes: the caller's Jupyter settings, and a feature view for its creator.
        if path == ["jupyter", "settings"]:
            return {"environment": {"name": made.jupyter_env}}
        assert method == "GET" and path[:2] == ["featurestores", 67], path
        creator = made.view_creators[(path[3], path[5])]
        return {"creator": creator and rest_user(creator)}

    monkeypatch.setattr(rest, "_project_path", lambda *tail: list(tail))
    monkeypatch.setattr(rest, "_send_request", send)
    monkeypatch.setattr(prune, "POLL_SECONDS", 0)
    monkeypatch.setattr(prune, "GONE_SECONDS", {})
    monkeypatch.setattr(prune, "GONE_SECONDS_DEFAULT", 0)
    return made


def run(*args):
    return CliRunner().invoke(cli, ["prune", *args])


@pytest.mark.parametrize("flag", ["--model", "--fv", "--fg"])
@pytest.mark.parametrize("value", ["churn", "churn:", ":3", "churn:latest"])
def test_a_versioned_kind_without_its_version_is_a_usage_error(project, flag, value):
    project.model("churn", 1)
    result = run(flag, value, "--yes")
    assert result.exit_code == 2
    assert "NAME:VERSION" in result.output
    assert ("churn", 1) in project.models


def test_no_asset_named_is_a_usage_error(project):
    assert run("--yes").exit_code == 2


def test_the_dry_run_lists_in_order_and_deletes_nothing(project):
    project.group("sales", 1)
    project.view("sales_fv", 1)
    project.model("churn", 3)
    project.deployment("churndep", model_name="churn", model_version=3)
    project.app("dash")
    project.job("etl", scheduled=True)
    result = run(
        "--fg",
        "sales:1",
        "--fv",
        "sales_fv:1",
        "--model",
        "churn:3",
        "--deployment",
        "churndep",
        "--job",
        "etl",
        "--app",
        "dash",
    )
    assert result.exit_code == 0, result.output
    order = [
        result.output.index(s)
        for s in (
            "app dash",
            "deployment churndep",
            "job etl",
            "model churn v3",
            "feature view sales_fv v1",
            "feature group sales v1",
        )
    ]
    assert order == sorted(order)
    assert "serves churn v3" in result.output
    assert "schedule on" in result.output
    assert "with 2 training datasets" in result.output
    assert "Nothing was deleted" in result.output
    assert len(project.groups) + len(project.views) + len(project.models) == 3
    assert project.apps and project.deployments and project.jobs


def test_yes_deletes_downstream_first_and_reports_none_left(project):
    group, view = project.group("sales", 1), project.view("sales_fv", 1)
    model = project.model("churn", 3)
    dep = project.deployment("churndep", model_name="churn", model_version=3)
    app, job = project.app("dash"), project.job("etl", scheduled=True)
    result = run(
        "--fg",
        "sales:1",
        "--fv",
        "sales_fv:1",
        "--model",
        "churn:3",
        "--deployment",
        "churndep",
        "--job",
        "etl",
        "--app",
        "dash",
        "--yes",
    )
    assert result.exit_code == 0, result.output
    assert "Still listed in Hopsworks: none" in result.output
    assert app.calls == ["stop", ("delete", None)]
    assert job.calls == ["unschedule", ("delete", None)]
    assert dep.calls == [("delete", True)]
    assert [i.calls for i in (model, view, group)] == [[("delete", None)]] * 3
    assert not (project.apps or project.deployments or project.jobs)
    assert not (project.models or project.views or project.groups)


def test_a_colleagues_model_versions_are_kept(project):
    project.model("churn", 1, creator=OTHER)
    project.model("churn", 2, creator=OTHER)
    project.model("churn", 3)
    result = run(
        "--model", "churn:1", "--model", "churn:2", "--model", "churn:3", "--yes"
    )
    assert result.exit_code == 1, result.output
    assert set(project.models) == {("churn", 1), ("churn", 2)}
    assert (
        result.output.count("kept model churn v") == 4
    )  # Kept, and again under Still listed
    assert "created by Other C" in result.output


@pytest.mark.parametrize("kind", ["app", "deployment", "job", "model", "fv", "fg"])
def test_every_kind_keeps_what_another_member_created(project, kind):
    builders = {
        "app": lambda: (project.app("x", creator=OTHER), "x"),
        "deployment": lambda: (project.deployment("x", creator=OTHER), "x"),
        "job": lambda: (project.job("x", creator=OTHER), "x"),
        "model": lambda: (project.model("x", 1, creator=OTHER), "x:1"),
        "fv": lambda: (project.view("x", 1, creator=OTHER), "x:1"),
        "fg": lambda: (project.group("x", 1, creator=OTHER), "x:1"),
    }
    item, value = builders[kind]()
    result = run(f"--{kind}", value, "--yes")
    assert "Kept:" in result.output
    assert item.calls == []


def test_an_asset_without_a_creator_is_kept(project):
    item = project.model("churn", 1)
    item.user = None
    result = run("--model", "churn:1", "--yes")
    assert "Hopsworks names no creator" in result.output
    assert item.calls == []


def test_a_deployment_not_named_blocks_its_model_and_nothing_is_deleted(project):
    model = project.model("churn", 3)
    other = project.model("churn", 2)
    project.deployment("churndep", model_name="churn", model_version=3)
    result = run("--model", "churn:3", "--model", "churn:2", "--yes")
    assert result.exit_code == 2
    assert (
        "deployment churndep serves model churn v3, and is not being deleted"
        in result.output
    )
    assert model.calls == [] and other.calls == []


def test_an_app_bound_to_a_named_deployment_blocks(project):
    dep = project.deployment("bot")
    project.app("bot_chat", agent_deployment_id=dep.id)
    result = run("--deployment", "bot", "--yes")
    assert result.exit_code == 2
    assert "app bot_chat is the chat of deployment bot" in result.output
    assert dep.calls == []
    assert run("--deployment", "bot", "--app", "bot_chat", "--yes").exit_code == 0


def test_a_view_or_a_derived_group_not_named_blocks_its_group(project):
    view = project.view("sales_fv", 1)
    derived = project.group("sales_agg", 1)
    group = project.group("sales", 1, views=[view], derived=[derived])
    result = run("--fg", "sales:1", "--yes")
    assert result.exit_code == 2
    assert "feature view sales_fv v1 reads feature group sales v1" in result.output
    assert (
        "feature group sales_agg v1 is derived from feature group sales v1"
        in result.output
    )
    assert group.calls == []


def test_a_model_not_named_blocks_its_view(project):
    view = project.view("sales_fv", 1, models=[NS(name="churn", version=3)])
    result = run("--fv", "sales_fv:1", "--yes")
    assert result.exit_code == 2
    assert "model churn v3 was trained on feature view sales_fv v1" in result.output
    assert view.calls == []


def test_a_provenance_read_that_fails_blocks(project):
    def broken():
        raise RuntimeError("503")

    group = project.group("sales", 1)
    group.get_generated_feature_views = broken
    result = run("--fg", "sales:1", "--yes")
    assert result.exit_code == 2
    assert "could not read what reads feature group sales v1: 503" in result.output
    assert group.calls == []


def test_a_name_not_found_exits_3_and_the_rest_is_deleted(project):
    project.model("churn", 3)
    result = run("--model", "churn:3", "--model", "chrun:3", "--yes")
    assert result.exit_code == 3
    assert (
        "not found: model chrun v3: nothing was deleted under this name"
        in result.stderr
    )
    assert not project.models


def test_a_failed_delete_stops_the_run_and_names_what_is_left(project):
    dep = project.deployment("churndep", fails="backend said no")
    model = project.model("churn", 3)
    result = run("--deployment", "churndep", "--model", "churn:3", "--yes")
    assert result.exit_code == 1
    assert "deployment churndep: failed: backend said no" in result.output
    assert "model churn v3: not reached: an earlier delete failed" in result.output
    assert model.calls == [] and dep.calls == [("delete", True)]


def test_an_asset_still_listed_after_its_delete_fails_the_step(project):
    project.deployment("churndep", stays=True)
    result = run("--deployment", "churndep", "--yes")
    assert result.exit_code == 1
    assert "deleted, but Hopsworks still lists it after" in result.output
    assert "Still listed in Hopsworks: none" not in result.output


def test_a_views_own_logging_job_goes_with_it_and_scheduled_jobs_are_named(project):
    project.view("sales_fv", 1)
    log = project.job("sales_fv_1_log_7_offline_fg_materialization")
    project.job("nightly", scheduled=True)
    project.job("theirs", scheduled=True, creator=OTHER)
    result = run("--fv", "sales_fv:1")
    assert "job sales_fv_1_log_7_offline_fg_materialization" in result.output
    assert "Not checked:" in result.output and "  nightly" in result.output
    assert "theirs" not in result.output
    assert run("--fv", "sales_fv:1", "--yes").exit_code == 0
    assert log.calls[-1] == ("delete", None)
    assert "nightly" in project.jobs


def test_another_members_job_of_a_named_view_blocks_it(project):
    view = project.view("sales_fv", 1)
    log = project.job("sales_fv_1_log_7_offline_fg_materialization", creator=OTHER)
    result = run("--fv", "sales_fv:1", "--yes")
    assert result.exit_code == 2
    assert (
        "belongs to feature view sales_fv v1 and was created by oth20000"
        in result.output
    )
    assert view.calls == [] and log.calls == []


def test_a_monitoring_job_is_deleted_through_its_configuration(project):
    name = "sales_fv_1_run_fm_drift"
    job = project.job(name)
    job._fails = "Hopsworks refuses to delete a feature monitoring job"

    class Config:
        job_name = name
        description = None
        deleted = False

        def delete(self):
            self.deleted = True
            del project.jobs[name]

    config = Config()
    view = project.view("sales_fv", 1, configs={"drift": config})
    result = run("--fv", "sales_fv:1", "--yes")
    assert result.exit_code == 0, result.output
    assert config.deleted and job.calls == []
    assert view.calls == [("delete", None)]


def test_a_monitoring_job_named_without_its_owner_blocks(project):
    job = project.job("sales_fv_1_run_fm_drift")
    project.view("sales_fv", 1)
    result = run("--job", "sales_fv_1_run_fm_drift", "--yes")
    assert result.exit_code == 2
    assert (
        "job sales_fv_1_run_fm_drift is a feature monitoring job: delete its feature view or group"
        in result.output
    )
    assert job.calls == []


def test_an_external_group_says_its_data_stays(project):
    class ExternalFeatureGroup(Item):
        pass

    project.group("crm", 1)
    project.groups[("crm", 1)].__class__ = ExternalFeatureGroup
    assert "metadata only: the data at its source stays" in run("--fg", "crm:1").output


def test_json_carries_every_section(project):
    project.model("churn", 3)
    result = CliRunner().invoke(cli, ["--json", "prune", "--model", "churn:3", "--yes"])
    body = json.loads(result.stdout)
    assert body["order"][0]["asset"] == "model churn v3"
    assert (
        body["still_listed"] == [] and body["blocks"] == [] and body["not_found"] == []
    )
    assert body["steps"][0]["outcome"] == "deleted: Hopsworks no longer lists it"


def test_an_environment_goes_last_and_a_built_in_one_is_kept(project):
    env = project.env("glider-app-env")
    project.env("python-app-pipeline", creator=None)
    app = project.app("glider", environment_name="glider-app-env")
    result = run(
        "--env",
        "glider-app-env",
        "--env",
        "python-app-pipeline",
        "--app",
        "glider",
        "--yes",
    )
    assert result.exit_code == 1, result.output
    assert result.output.index("app glider") < result.output.index(
        "environment glider-app-env"
    )
    assert (
        "kept environment python-app-pipeline: it is one of Hopsworks' own"
        in result.output
    )
    assert env.calls == [("delete", None)] and app.calls[-1] == ("delete", None)
    assert set(project.envs) == {"python-app-pipeline"}


def test_what_runs_in_a_named_environment_blocks_it(project):
    env = project.env("glider-app-env")
    project.app("glider", environment_name="glider-app-env")
    project.job("etl", config={"environmentName": "glider-app-env"})
    project.deployment("dep", predictor=NS(environment="glider-app-env"))
    project.env("theirs", creator=OTHER)
    result = run("--env", "glider-app-env", "--env", "theirs", "--yes")
    assert result.exit_code == 2
    for line in ("app glider", "job etl", "deployment dep"):
        assert (
            f"{line} runs in environment glider-app-env, and is not being deleted"
            in result.output
        )
    assert "kept environment theirs: created by oth20000" in result.output
    assert env.calls == []


@pytest.mark.parametrize(
    "theirs, mine, flags, line",
    [
        (
            lambda p: p.view("v", 1, creator=OTHER),
            lambda p, d: p.group("g", 1, views=[d]),
            ["--fv", "v:1", "--fg", "g:1"],
            "feature view v v1 reads feature group g v1",
        ),
        (
            lambda p: p.deployment("d", creator=OTHER, model_name="m", model_version=1),
            lambda p, d: p.model("m", 1),
            ["--deployment", "d", "--model", "m:1"],
            "deployment d serves model m v1",
        ),
        (
            lambda p: p.app("a", creator=OTHER, agent_deployment_id=10),
            lambda p, d: p.deployment("bot"),
            ["--app", "a", "--deployment", "bot"],
            "app a is the chat of deployment bot",
        ),
        (
            lambda p: p.job("j", creator=OTHER, config={"environmentName": "e"}),
            lambda p, d: p.env("e"),
            ["--job", "j", "--env", "e"],
            "job j runs in environment e",
        ),
    ],
)
def test_a_named_dependant_that_is_kept_still_blocks(
    project, theirs, mine, flags, line
):
    dependant = theirs(project)
    own = mine(project, dependant)
    result = run(*flags, "--yes")
    assert result.exit_code == 2, result.output
    assert f"{line}, and is not being deleted" in result.output
    assert "Kept:" in result.output
    assert own.calls == [] and dependant.calls == []


@pytest.mark.parametrize(
    "build, flag",
    [
        (lambda p: p.app("x", creator=TWIN), ["--app", "x"]),
        (lambda p: p.job("x", creator=TWIN), ["--job", "x"]),
        (lambda p: p.env("x", creator=TWIN), ["--env", "x"]),
        (lambda p: p.view("x", 1, creator=TWIN), ["--fv", "x:1"]),
        (lambda p: p.group("x", 1, creator=TWIN), ["--fg", "x:1"]),
    ],
)
def test_a_colleague_with_the_callers_full_name_keeps_theirs(project, build, flag):
    item = build(project)
    result = run(*flag, "--yes")
    assert result.exit_code == 1, result.output
    assert "kept" in result.output and item.calls == []


def test_yes_exits_1_when_everything_named_was_kept(project):
    project.job("theirs", creator=OTHER)
    result = run("--job", "theirs", "--yes")
    assert result.exit_code == 1
    assert (
        "Still listed in Hopsworks:\n  kept job theirs: created by oth20000"
        in result.output
    )


def test_the_callers_jupyter_and_a_transformer_block_an_environment(project):
    env = project.env("e")
    project.jupyter_env = "e"
    project.deployment("dep", transformer=NS(environment="e"))
    result = run("--env", "e", "--yes")
    assert result.exit_code == 2
    assert "your Jupyter server is set to run in environment e" in result.output
    assert "deployment dep runs in environment e" in result.output
    assert env.calls == []


# A feature group and a feature view of one name and version: the job names do not say which owns them.
def test_the_jobs_of_an_unnamed_view_stay_when_a_group_of_its_name_is_named(project):
    class Config:
        job_name = "transactions_1_run_fm_drift"
        deleted = False

        def delete(self):
            self.deleted = True

    config = Config()
    project.view("transactions", 1, configs={"drift": config})
    monitor = project.job("transactions_1_run_fm_drift")
    log = project.job("transactions_1_log_3_offline_fg_materialization")
    group = project.group("transactions", 1)
    result = run("--fg", "transactions:1", "--yes")
    assert result.exit_code == 0, result.output
    assert group.calls == [("delete", None)]
    assert not config.deleted and monitor.calls == [] and log.calls == []
    assert "run_fm_drift" not in result.output and "_log_3_" not in result.output
    assert set(project.views) == {("transactions", 1)}


def test_a_groups_own_monitoring_job_goes_with_it_beside_a_view_of_its_name(project):
    class Config:
        job_name = "transactions_1_run_fm_drift"
        deleted = False

        def delete(self):
            self.deleted = True
            del project.jobs[self.job_name]

    config = Config()
    project.view("transactions", 1)
    project.job("transactions_1_run_fm_drift")
    project.group("transactions", 1, configs={"drift": config})
    result = run("--fg", "transactions:1", "--yes")
    assert result.exit_code == 0, result.output
    assert config.deleted and set(project.views) == {("transactions", 1)}


def test_a_monitoring_read_that_fails_blocks(project):
    def broken(name=None):
        raise RuntimeError("503")

    project.job("transactions_1_run_fm_drift")
    group = project.group("transactions", 1, get_feature_monitoring_configs=broken)
    result = run("--fg", "transactions:1", "--yes")
    assert result.exit_code == 2
    assert (
        "could not read whether job transactions_1_run_fm_drift monitors"
        in result.output
    )
    assert group.calls == []
