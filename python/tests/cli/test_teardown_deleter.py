"""What ``hops factory system delete`` does with each kind of asset, and with the system's repository and code."""

from __future__ import annotations

import subprocess
from unittest import mock

import click
import hopsworks  # noqa: F401 - loads hsml in the order its modules need
import pytest
import requests
from hopsworks.cli import teardown
from hopsworks.cli.commands import git as git_cmd
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.core import rest
from hsfs import feature_store

from tests.cli.helpers import completed, rest_error, set_outcome


NOT_FOUND = rest_error(404, {"errorMsg": "failed"})
BROKEN = rest_error(500, {"errorMsg": "failed"})


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (NOT_FOUND, True),
        (RuntimeError("Feature view Not Found"), True),
        (BROKEN, False),
    ],
)
def test_what_counts_as_already_gone(exc, expected):
    assert teardown._missing(exc) is expected


# region inventory


@pytest.mark.parametrize("kind", ["bronze", "gold"])
def test_a_table_version_another_layer_cannot_state_stops_the_delete(kind):
    """A hand-edited peer must not be read as owning nothing, and must not end in a traceback."""
    table = {"name": "orders", "version": None}
    if kind == "gold":
        doc = {"layer": {"kind": "gold"}, "marts": [{"slug": "m", "tables": [table]}]}
    else:
        doc = {"layer": {"kind": "bronze"}, "outputs": {"tables": [table]}}
    with pytest.raises(click.ClickException) as refused:
        teardown.claims({"orders-bronze": doc})
    assert refused.value.message == (
        "Cannot verify the assets of orders-bronze: "
        "Table orders records version None, which is not a whole number of at least 1."
    )


def test_the_inventory_names_each_asset_once_and_reads_models_named_with_a_version():
    doc = {
        "training": {
            "model": "churn_model v2",
            "pipeline": {"job": "train"},
            "evaluation": {"model": "the best one"},
        },
        "inference": {"batch": {"job": "train"}},
    }
    assert [str(a) for a in teardown.inventory(doc, "churn")] == [
        "job train",
        "jobs churn-* (any not named above)",
        "model churn_model",
        "directory Resources/churn",
    ]


def test_a_layer_references_only_sources_given_as_mappings():
    doc = {
        "layer": {"kind": "silver"},
        "sources": ["raw_orders v1", {"name": "orders", "version": 2}],
    }
    assert teardown.Asset("feature group", "orders", 2) in teardown._references(doc)


@pytest.mark.parametrize(
    "peer",
    [
        {"ingestion": {"sources": [{"name": "crm", "reused": True}]}},
        {"data": {"connector": {"name": "crm", "created": False}}},
        {"requirements": {"data_sources": [{"name": "leads", "connector": "crm"}]}},
        {"features": {"pipelines": [{"reads": [{"data_source": "crm"}]}]}},
    ],
    ids=["reused-ingestion-source", "connector", "chosen-connector", "pipeline-input"],
)
def test_a_data_source_another_system_reads_is_kept(peer):
    doc = {"ingestion": {"sources": [{"name": "crm", "reused": False}]}}
    planned, kept = teardown.plan(doc, "sales", {"reporting": peer})
    assert "data source crm" not in [str(a) for a in planned]
    assert "kept data source crm: reporting names it too" in kept


def test_a_system_whose_system_yaml_cannot_be_read_keeps_what_it_may_use():
    doc = {
        "app": {"name": "sales-app"},
        "data": {"feature_group": "sales_orders", "version": 1},
        "ingestion": {"sources": [{"name": "crm", "reused": False}]},
    }
    planned, kept = teardown.plan(doc, "sales", {"reporting": None, "billing": {}})
    assert [str(a) for a in planned] == [
        "app sales-app",
        "jobs sales-* (any not named above)",
        "directory Resources/sales",
    ]
    assert kept == [
        f"kept {asset}: cannot read the system.yaml of reporting, which may use it"
        for asset in [
            "feature group sales_orders v1",
            "feature group sales_orders (every other version sales made)",
            "data source crm",
        ]
    ]


def _pipeline(reads, writes):
    return {"features": {"pipelines": [{"reads": reads, "writes": writes}]}}


def test_pipeline_teardown_deletes_only_written_versions_and_export_paths(project):
    doc = _pipeline(
        [
            {"feature_group": "orders_daily", "version": 1},
            {"path": "Resources/landing/orders"},
        ],
        [
            {"feature_group": "orders_daily", "version": 2},
            {"path": "Resources/exports/orders_daily"},
        ],
    )
    plan, kept = teardown.plan(doc, "orders", {})
    assert not kept
    deleter = teardown.Deleter(project)
    for asset in plan:
        if asset.kind in {"feature group", "directory"}:
            deleter.delete(asset)
    fs = project.get_feature_store.return_value
    fs.get_feature_group.assert_called_once_with("orders_daily", 2)
    fs.get_feature_group.return_value.delete.assert_called_once()
    fs.get_feature_groups.assert_not_called()
    paths = [
        call.args[0]
        for call in project.get_dataset_api.return_value.remove.call_args_list
    ]
    assert set(paths) == {"Resources/orders", "Resources/exports/orders_daily"}


@pytest.mark.parametrize(
    "peer_path",
    [
        "Resources/exports",
        "Resources/exports/orders_daily",
        "Resources/exports/orders_daily/part",
    ],
)
def test_a_shared_export_path_survives_teardown(peer_path):
    export = "Resources/exports/orders_daily"
    doc = _pipeline([], [{"path": export}])
    for peers in (
        {"consumer": _pipeline([{"path": peer_path}], [])},
        {"unreadable": None},
    ):
        plan, kept = teardown.plan(doc, "orders", peers)
        assert all(asset.name != export for asset in plan)
        assert any(export in reason for reason in kept)


def test_partial_cleanup_refuses_a_pipeline_input_even_if_its_name_matches_the_system():
    from hopsworks.cli.commands import mlsystem

    doc = _pipeline(
        [{"feature_group": "orders_daily", "version": 1}],
        [{"feature_group": "orders_daily", "version": 2}],
    )
    check = mlsystem._owned_check(doc, "orders", {})
    with pytest.raises(click.ClickException, match="not recorded"):
        check("feature group", "orders_daily", version=1)
    check("feature group", "orders_daily", version=2)


def test_an_export_cannot_remove_a_pipeline_input_or_its_parent():
    doc = _pipeline(
        [{"path": "Resources/exports/results/raw"}],
        [{"path": "Resources/exports/results"}],
    )
    plan, kept = teardown.plan(doc, "orders", {})
    assert "Resources/exports/results" not in [asset.name for asset in plan]
    assert "kept directory Resources/exports/results: overlaps a pipeline input" in kept


def test_a_versionless_pipeline_output_or_unsafe_path_is_not_an_owned_asset():
    doc = _pipeline(
        [{"feature_group": "orders_daily", "version": 1}],
        [
            {"feature_group": "orders_daily"},
            {"path": "Resources/../Logs"},
            {"path": "Resources"},
        ],
    )
    plan, _ = teardown.plan(doc, "orders", {})
    assert [a.name for a in plan] == ["orders-*", "Resources/orders"]


# endregion

# region deleter


@pytest.fixture
def project():
    project = mock.Mock(name="Project")
    project.get_feature_store.return_value = mock.Mock(spec=feature_store.FeatureStore)
    return project


def _fs(project):
    return project.get_feature_store.return_value


def _item(description=""):
    item = mock.Mock()
    item.description = description
    return item


def test_a_deployment_is_deleted_by_force(project):
    deployment = _item()
    project.get_model_serving.return_value.get_deployment.return_value = deployment
    assert teardown.Deleter(project).delete(teardown.Asset("deployment", "d")) == (
        "deleted"
    )
    deployment.delete.assert_called_once_with(force=True)


@pytest.mark.parametrize(
    ("models", "outcome"), [([_item()], "deleted"), (None, "gone")]
)
def test_every_version_of_a_model_is_deleted(project, models, outcome):
    project.get_model_registry.return_value.get_models.return_value = models
    assert teardown.Deleter(project).delete(teardown.Asset("model", "m")) == outcome


@pytest.mark.parametrize(
    ("kind", "lookup"),
    [
        ("job", lambda p: p.get_job_api.return_value.get_job),
        ("feature view", lambda p: _fs(p).get_feature_views),
        ("feature group", lambda p: _fs(p).get_feature_group),
    ],
)
def test_a_lookup_that_finds_nothing_is_gone_and_one_that_fails_raises(
    project, kind, lookup
):
    asset = teardown.Asset(kind, "a", 1 if kind == "feature group" else None)
    lookup(project).side_effect = NOT_FOUND
    assert teardown.Deleter(project).delete(asset) == "gone"
    lookup(project).side_effect = BROKEN
    with pytest.raises(RestAPIError):
        teardown.Deleter(project).delete(asset)


def test_feature_views_and_a_versioned_group_are_deleted(project):
    view, group = _item(), _item()
    _fs(project).get_feature_views.return_value = [view]
    _fs(project).get_feature_group.return_value = group
    deleter = teardown.Deleter(project)
    assert deleter.delete(teardown.Asset("feature view", "v")) == "deleted"
    assert deleter.delete(teardown.Asset("feature group", "g", 3)) == "deleted"
    _fs(project).get_feature_group.assert_called_once_with("g", 3)
    view.delete.assert_called_once_with()
    group.delete.assert_called_once_with()


LOGGING_JOB = "fraud_fv_1_log_1_offline_fg_materialization"


def _logging_job(project, view) -> mock.Mock:
    """A feature logging job whose feature view lookup answers `view`, a view or an error."""
    job = _item()
    project.get_job_api.return_value.get_job.return_value = job
    set_outcome(_fs(project).get_feature_view, view)
    return job


@pytest.mark.parametrize(
    "view", [NOT_FOUND, _item("built by churn")], ids=["view-gone", "own-view"]
)
def test_a_logging_job_goes_with_its_own_or_a_missing_view(project, view):
    job = _logging_job(project, view)
    asset = teardown.Asset("job", LOGGING_JOB, owned_by="churn")
    assert teardown.Deleter(project).delete(asset).startswith("deleted")
    assert job.delete.called


def test_a_logging_job_of_another_systems_view_is_kept(project):
    job = _logging_job(project, _item("built by others"))
    asset = teardown.Asset("job", LOGGING_JOB, owned_by="churn")
    assert teardown.Deleter(project).delete(asset).startswith("kept job")
    job.delete.assert_not_called()


def test_a_logging_job_whose_view_cannot_be_read_is_kept(project):
    project.get_job_api.return_value.get_job.return_value = _item()
    _fs(project).get_feature_view.side_effect = BROKEN
    with pytest.raises(RestAPIError):
        teardown.Deleter(project).delete(
            teardown.Asset("job", LOGGING_JOB, owned_by="churn")
        )


MONITORING_JOB = "orders_1_run_fm_drift"


def test_a_monitoring_job_without_a_readable_configuration_is_deleted_itself(project):
    job = _item()
    project.get_job_api.return_value.get_job.return_value = job
    _fs(project).get_feature_view.side_effect = NOT_FOUND
    group = _fs(project).get_feature_group.return_value
    group.get_feature_monitoring_configs.side_effect = NOT_FOUND
    assert teardown.Deleter(project).delete(teardown.Asset("job", MONITORING_JOB)) == (
        "deleted"
    )
    job.delete.assert_called_once_with()


@pytest.mark.parametrize("failing", ["owner", "configs"])
def test_a_monitoring_lookup_that_fails_stops_the_delete(project, failing):
    project.get_job_api.return_value.get_job.return_value = _item()
    view = _fs(project).get_feature_view
    if failing == "owner":
        view.side_effect = BROKEN
    else:
        view.return_value.get_feature_monitoring_configs.side_effect = BROKEN
    with pytest.raises(RestAPIError):
        teardown.Deleter(project).delete(teardown.Asset("job", MONITORING_JOB))


@pytest.fixture
def storage_connectors(monkeypatch):
    """The backend with data source s3 of id 5 and no feature group on it: its answers by method and last path part in `answers`."""
    send = mock.Mock()
    send.answers = {
        ("GET", "s3"): {"id": 5, "name": "s3"},
        ("GET", "featuregroups"): [],
        ("DELETE", "s3"): None,
    }

    def answer(method, path, **_):
        outcome = send.answers[(method, path[-1])]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    send.side_effect = answer
    monkeypatch.setattr(rest, "_send_request", send)
    monkeypatch.setattr(rest, "_project_path", lambda *tail: ["project", 119, *tail])
    return send


S3 = ["project", 119, "featurestores", 67, "storageconnectors", "s3"]
GROUPS = ["project", 119, "featurestores", 67, "featuregroups"]


def _group(name, connector):
    return {"name": name, "version": 1, "dataSource": {"storageConnector": connector}}


def _sent(send):
    return [(call.args[0], call.args[1]) for call in send.call_args_list]


def test_a_created_data_source_is_deleted(project, storage_connectors):
    _fs(project).id = 67
    # A feature group on another data source, and one on none.
    storage_connectors.answers["GET", "featuregroups"] = [
        _group("other", {"id": 6}),
        _group("plain", None),
    ]
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "deleted"
    )
    assert _sent(storage_connectors) == [("GET", S3), ("GET", GROUPS), ("DELETE", S3)]


def test_a_data_source_with_an_owner_to_prove_is_kept(project, storage_connectors):
    asset = teardown.Asset("data source", "s3", owned_by="churn")
    assert teardown.Deleter(project).delete(asset).startswith("kept data source s3")
    storage_connectors.assert_not_called()


@pytest.mark.parametrize("items", [False, True], ids=["list", "items"])
def test_a_data_source_feature_groups_still_use_is_kept(
    project, storage_connectors, items
):
    """Hopsworks deletes every feature group made from a data source with it."""
    _fs(project).id = 67
    groups = [
        _group("orders", {"id": 5}),
        _group("other", {"id": 6}),
        _group("visits", {"id": 5}),
    ]
    storage_connectors.answers["GET", "featuregroups"] = (
        {"items": groups} if items else groups
    )
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "kept data source s3: orders v1, visits v1 use it"
    )
    storage_connectors.answers["GET", "featuregroups"] = groups[:2]
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "kept data source s3: orders v1 uses it"
    )
    assert ("DELETE", S3) not in _sent(storage_connectors)


def test_a_data_source_whose_feature_groups_cannot_be_listed_is_kept(
    project, storage_connectors
):
    _fs(project).id = 67
    storage_connectors.answers["GET", "featuregroups"] = BROKEN
    outcome = teardown.Deleter(project).delete(teardown.Asset("data source", "s3"))
    assert outcome.startswith(
        "kept data source s3: could not list the feature groups made from it: "
    )
    assert ("DELETE", S3) not in _sent(storage_connectors)


@pytest.mark.parametrize(
    "group",
    [
        {"name": "orders", "version": 1},
        {"name": "orders", "version": 1, "dataSource": None},
        _group("orders", {"name": "s3"}),
        _group("orders", {"id": "5"}),
        _group("orders", "s3"),
    ],
    ids=["no-source", "null-source", "no-id", "text-id", "text-connector"],
)
def test_a_feature_group_whose_data_source_cannot_be_read_keeps_the_data_source(
    project, storage_connectors, group
):
    """A feature group the answer does not place is not read as one on another data source."""
    _fs(project).id = 67
    storage_connectors.answers["GET", "featuregroups"] = [
        _group("other", {"id": 6}),
        group,
    ]
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "kept data source s3: could not read the data source of orders v1"
    )
    assert ("DELETE", S3) not in _sent(storage_connectors)


def test_a_counted_answer_without_its_feature_groups_keeps_the_data_source(
    project, storage_connectors
):
    _fs(project).id = 67
    storage_connectors.answers["GET", "featuregroups"] = {"count": 2}
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "kept data source s3: could not read the feature store's 2 feature groups"
    )
    assert ("DELETE", S3) not in _sent(storage_connectors)
    storage_connectors.answers["GET", "featuregroups"] = {"count": 0}
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "deleted"
    )


def test_a_data_source_whose_own_id_cannot_be_read_is_kept(project, storage_connectors):
    _fs(project).id = 67
    storage_connectors.answers["GET", "s3"] = {"name": "s3"}
    storage_connectors.answers["GET", "featuregroups"] = [_group("other", {"id": 6})]
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "kept data source s3: could not read the data source of other v1"
    )
    assert ("DELETE", S3) not in _sent(storage_connectors)


def test_a_data_source_that_is_gone_is_not_deleted_again(project, storage_connectors):
    _fs(project).id = 67
    storage_connectors.answers["GET", "s3"] = NOT_FOUND
    assert teardown.Deleter(project).delete(teardown.Asset("data source", "s3")) == (
        "gone"
    )
    assert _sent(storage_connectors) == [("GET", S3)]


def test_a_data_source_read_or_delete_that_fails_raises_unless_it_is_gone(
    project, storage_connectors
):
    asset = teardown.Asset("data source", "s3")
    storage_connectors.answers["DELETE", "s3"] = NOT_FOUND
    assert teardown.Deleter(project).delete(asset) == "gone"
    storage_connectors.answers["DELETE", "s3"] = BROKEN
    with pytest.raises(RestAPIError):
        teardown.Deleter(project).delete(asset)
    storage_connectors.answers["GET", "s3"] = BROKEN
    with pytest.raises(RestAPIError):
        teardown.Deleter(project).delete(asset)


@pytest.mark.parametrize("present", [True, False])
def test_environments_and_directories_are_deleted_when_present(project, present):
    env_api = project.get_environment_api.return_value
    env_api.get_environment.return_value = _item() if present else None
    project.get_dataset_api.return_value.exists.return_value = present
    deleter = teardown.Deleter(project)
    expected = "deleted" if present else "gone"
    assert deleter.delete(teardown.Asset("environment", "churn-env")) == expected
    assert deleter.delete(teardown.Asset("directory", "Resources/churn")) == expected
    assert project.get_dataset_api.return_value.remove.called is present


# endregion

# region repository


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://[broken/o/r", None),
        ("https://github.com/o/r/extra", None),
        ("https://github.com/o/..", None),
        ("ssh://git@-host/o/r", None),
        ("ssh://us%20er@host/o/r", None),
        ("https://ghe.example:8443/o/r.git", ("ghe.example:8443", "o", "r")),
        (
            "https://ghe.example/Eng/Hops-Forecast.git",
            ("ghe.example", "Eng", "Hops-Forecast"),
        ),
        ("ssh://git@ghe.example:2222/o/r", ("ssh://ghe.example:2222", "o", "r")),
    ],
)
def test_repository_identity(monkeypatch, url, expected):
    monkeypatch.setattr(teardown.shutil, "which", lambda name: None)
    assert teardown.git_repository(url) == expected


def test_an_ssh_configuration_that_cannot_be_read_stops_the_delete(monkeypatch):
    monkeypatch.setattr(teardown.shutil, "which", lambda name: "/bin/ssh")
    monkeypatch.setattr(
        teardown.subprocess,
        "run",
        mock.Mock(side_effect=subprocess.CalledProcessError(255, "ssh")),
    )
    with pytest.raises(click.ClickException, match="Cannot resolve the SSH"):
        teardown.git_repository("git@work:o/r.git")


@pytest.fixture
def github(monkeypatch, tmp_path):
    """No gh, no token in the environment and no git credential, unless a test adds one."""
    monkeypatch.delenv("GH_TOKEN", raising=False)
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    monkeypatch.delenv("GH_HOST", raising=False)
    monkeypatch.setenv("GH_CONFIG_DIR", str(tmp_path))
    monkeypatch.setattr(git_cmd, "find_provider", lambda provider, host: None)
    monkeypatch.setattr(teardown.shutil, "which", lambda name: None)
    run = mock.Mock(return_value=completed())
    monkeypatch.setattr(teardown.subprocess, "run", run)
    response = mock.Mock(spec=requests.Response)
    response.status_code, response.content = 204, b""
    send = mock.Mock(return_value=response)
    monkeypatch.setattr(requests, "request", send)
    return run, send


@pytest.mark.parametrize(
    ("stdout", "expected"),
    [
        # gh's CRLF header lines, as text mode reads them.
        ("HTTP/2.0 204 No Content\nX: y\n\n", (204, None)),
        ('HTTP/2.0 200 OK\n\n{"full_name": "o/r"}', (200, {"full_name": "o/r"})),
    ],
)
def test_github_through_gh(github, monkeypatch, stdout, expected):
    run, send = github
    monkeypatch.setattr(teardown.shutil, "which", lambda name: "/bin/gh")
    run.return_value = completed(stdout=stdout)
    assert teardown._github("github.com", "DELETE", "repos/o/r") == expected
    assert run.call_args.args[0][:3] == ["gh", "api", "--hostname"]
    send.assert_not_called()


def test_github_with_a_token_when_gh_is_not_logged_in(github, monkeypatch):
    run, send = github
    monkeypatch.setattr(teardown.shutil, "which", lambda name: "/bin/gh")
    run.return_value = completed(stdout="")
    monkeypatch.setenv("GH_TOKEN", "fixture-token")
    assert teardown._github("github.com", "DELETE", "repos/o/r") == (204, None)
    assert send.call_args.args == ("DELETE", "https://api.github.com/repos/o/r")
    assert send.call_args.kwargs["headers"]["Authorization"] == "Bearer fixture-token"


@pytest.mark.parametrize("configured_by", ["GH_HOST", "gh login", "Account Settings"])
def test_github_enterprise_with_the_git_credential(
    github, monkeypatch, tmp_path, configured_by
):
    run, send = github
    host = "ghe.example:8443"
    if configured_by == "GH_HOST":
        monkeypatch.setenv("GH_HOST", host.upper())
    elif configured_by == "gh login":
        (tmp_path / "hosts.yml").write_text(f"{host}:\n  user: fixture\n")
    else:
        monkeypatch.setattr(
            git_cmd,
            "find_provider",
            lambda provider, h: provider == "GitHub" and h == host,
        )
    run.return_value = completed(stdout=f"protocol=https\nhost={host}\npassword=cred\n")
    send.return_value.status_code, send.return_value.content = 200, b"{}"
    send.return_value.json.return_value = {"ok": True}
    assert teardown._github(host, "GET", "repos/o/r") == (200, {"ok": True})
    assert send.call_args.args[1] == f"https://{host}/api/v3/repos/o/r"
    assert run.call_args.args[0] == ["git", "credential", "fill"]
    assert run.call_args.kwargs["input"] == f"protocol=https\nhost={host}\n\n"


@pytest.mark.parametrize(
    ("host", "credential"),
    [
        ("other.example", "gh"),
        ("github.com.example", "GH_TOKEN"),
        ("ghe.example:8443", "GITHUB_TOKEN"),
        ("other.example", "git credential"),
    ],
)
def test_unconfigured_hosts_are_refused_before_any_github_credentials_are_used(
    github, monkeypatch, host, credential
):
    run, send = github
    monkeypatch.setenv("GH_HOST", "ghe.example")
    if credential == "gh":
        monkeypatch.setattr(teardown.shutil, "which", lambda name: "/bin/gh")
    elif credential == "git credential":
        run.return_value = completed(stdout="password=fixture-token\n")
    else:
        monkeypatch.setenv(credential, "fixture-token")
    with pytest.raises(RuntimeError, match="configured GitHub host"):
        teardown._github(host, "GET", "repos/o/r")
    run.assert_not_called()
    send.assert_not_called()


def test_git_installs_the_gh_helper_only_for_configured_hosts(github, monkeypatch):
    run, _ = github
    monkeypatch.setenv("GH_HOST", "ghe.example")
    monkeypatch.setattr(teardown.shutil, "which", lambda name: "/bin/gh")
    for host in ("other.example", "ghe.example", "github.com"):
        teardown._git(None, "ls-remote", f"https://{host}/o/r", host=host)
        assert ("-c" in run.call_args.args[0]) == (host != "other.example")


def test_github_without_any_access_says_how_to_get_it(github):
    with pytest.raises(RuntimeError, match="gh auth login"):
        teardown._github("github.com", "DELETE", "repos/o/r")


ALONE = {
    "system": {
        "repo": {"url": "https://github.com/o/hops-churn", "branch": "hops/churn"}
    }
}


@pytest.fixture
def remote(monkeypatch):
    git = mock.Mock(return_value=completed())
    monkeypatch.setattr(teardown, "_git", git)
    return git


def test_a_repository_that_is_not_found_is_gone(remote):
    remote.return_value = completed(
        returncode=128, stderr="ERROR: Repository not found."
    )
    assert teardown.delete_repo(ALONE, "churn", "p") == "gone"


def test_a_repository_that_cannot_be_listed_stops_the_delete(remote):
    remote.return_value = completed(returncode=128, stderr="Permission denied")
    with pytest.raises(RuntimeError, match="could not read o/hops-churn"):
        teardown.delete_repo(ALONE, "churn", "p")


def test_a_branch_that_cannot_be_deleted_stops_the_delete(remote):
    remote.side_effect = [
        completed(stdout="a\trefs/heads/hops/churn\nb\trefs/heads/hops/other\n"),
        completed(returncode=1, stderr="protected branch"),
    ]
    with pytest.raises(RuntimeError, match="could not delete hops/churn: protected"):
        teardown.delete_repo(ALONE, "churn", "p")


def test_an_unrelated_peer_does_not_keep_the_repository(remote, monkeypatch):
    monkeypatch.setattr(teardown, "_github", lambda *args: (204, None))
    peers = [("https://github.com/o/elsewhere", {"system": {}})]
    assert teardown.delete_repo(ALONE, "churn", "p", peers=peers) == "deleted"


def test_a_repository_github_no_longer_has_is_gone(remote, monkeypatch):
    monkeypatch.setattr(teardown, "_github", lambda *args: (404, None))
    assert teardown.delete_repo(ALONE, "churn", "p") == "gone"


@pytest.mark.parametrize(
    ("status", "message"), [(403, "delete_repo scope"), (500, "HTTP 500")]
)
def test_github_refusing_a_repository_delete_stops_it(
    remote, monkeypatch, status, message
):
    monkeypatch.setattr(teardown, "_github", lambda *args: (status, None))
    with pytest.raises(RuntimeError, match=message):
        teardown.delete_repo(ALONE, "churn", "p")


def test_a_repository_on_a_custom_ssh_port_is_not_deleted_through_the_api(
    remote, monkeypatch
):
    monkeypatch.setattr(teardown.shutil, "which", lambda name: None)
    doc = {"system": {"repo": {"url": "ssh://git@github.com:2222/o/hops-churn"}}}
    with pytest.raises(RuntimeError, match="nonstandard SSH port"):
        teardown.delete_repo(doc, "churn", "p")
    assert remote.call_args.args[-1] == "ssh://git@github.com:2222/o/hops-churn"


def test_a_repository_with_a_differently_capitalized_name_is_kept(remote, monkeypatch):
    github = mock.Mock(return_value=(204, None))
    monkeypatch.setattr(teardown, "_github", github)
    remote.return_value = completed(stdout="a\trefs/heads/main\n")
    doc = {"system": {"repo": {"url": "https://github.com/o/Hops-Demo"}}}

    teardown.delete_repo(doc, "demo", "p")

    github.assert_not_called()


def test_a_repository_named_after_a_project_with_capitals_is_deleted(
    remote, monkeypatch
):
    calls = []

    def github(host, method, route):
        calls.append((method, route))
        return 204, None

    monkeypatch.setattr(teardown, "_github", github)
    doc = {"system": {"repo": {"url": "https://github.com/Robin/hops-churn-MyProj"}}}
    assert teardown.delete_repo(doc, "churn", "MyProj") == "deleted"
    assert calls == [("DELETE", "repos/Robin/hops-churn-MyProj")]


@pytest.mark.parametrize("port", ["443", "22"])
def test_github_ssh_over_https_port_is_github(monkeypatch, port):
    """GitHub documents `Hostname ssh.github.com` and `Port 443` for networks that block port 22."""
    monkeypatch.setattr(teardown.shutil, "which", lambda name: "/bin/ssh")
    resolved = completed(stdout=f"user git\nhostname ssh.github.com\nport {port}\n")
    monkeypatch.setattr(teardown.subprocess, "run", mock.Mock(return_value=resolved))
    assert teardown.git_repository("git@github.com:Owner/Repo.git") == (
        "github.com",
        "Owner",
        "Repo",
    )


def test_a_peer_whose_remote_differs_in_case_keeps_the_repository(monkeypatch):
    # GitHub Enterprise Server ignores the case of owner and repository names.
    monkeypatch.setattr(teardown.shutil, "which", lambda name: None)
    url = "https://ghe.example/Team/hops-costs.git"
    doc = {"system": {"repo": {"url": url, "branch": "hops/costs"}}}
    peers = [("https://ghe.example/team/hops-costs.git", None)]

    outcome = teardown.delete_repo(doc, "costs", "demo", peers=peers)

    assert outcome.startswith("kept Team/hops-costs; another registered system")


def test_no_code_directory_is_already_gone():
    assert teardown.delete_code(None) == "gone"


def test_a_failed_code_delete_that_kept_the_record_raises(tmp_path, monkeypatch):
    (tmp_path / "system.yaml").write_text("system: {}\n")
    (tmp_path / ".git").mkdir()
    monkeypatch.setattr(
        teardown.shutil, "rmtree", mock.Mock(side_effect=PermissionError("busy"))
    )
    with pytest.raises(PermissionError):
        teardown.delete_code(tmp_path)
    assert (tmp_path / "system.yaml").read_text() == "system: {}\n"


def test_a_code_delete_that_fails_part_way_keeps_the_checkout(tmp_path, monkeypatch):
    (tmp_path / "system.yaml").write_text("system: {}\n")
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "config").write_text('[remote "origin"]\n')
    (tmp_path / "pipelines").mkdir()
    (tmp_path / "README.md").write_text("churn\n")
    rmtree = teardown.shutil.rmtree

    def refuse_pipelines(path, *args, **kwargs):
        if path.name == "pipelines":
            raise PermissionError("busy")
        rmtree(path, *args, **kwargs)

    monkeypatch.setattr(teardown.shutil, "rmtree", refuse_pipelines)
    with pytest.raises(PermissionError):
        teardown.delete_code(tmp_path)
    assert (tmp_path / ".git" / "config").is_file()
    assert (tmp_path / "system.yaml").is_file()
    monkeypatch.setattr(teardown.shutil, "rmtree", rmtree)
    assert teardown.delete_code(tmp_path) == "deleted"
    assert not tmp_path.exists()


def test_no_build_starts_while_the_code_is_deleted(tmp_path, monkeypatch):
    """The build lease goes last, so no build writes into the directory while it is deleted."""
    from hopsworks.cli import system_doc

    (tmp_path / "system.yaml").write_text("system: {}\n")
    (tmp_path / ".git").mkdir()
    (tmp_path / "pipelines").mkdir()
    rmtree = teardown.shutil.rmtree
    builds = []

    def start_a_build_then_remove(path, *args, **kwargs):
        try:
            system_doc.acquire(tmp_path, token="")
            builds.append(f"started during {path.name}")
        except system_doc.LeaseHeld:
            builds.append(f"refused during {path.name}")
        rmtree(path, *args, **kwargs)

    monkeypatch.setattr(teardown.shutil, "rmtree", start_a_build_then_remove)
    with system_doc.holding(tmp_path):
        assert teardown.delete_code(tmp_path) == "deleted"
    assert sorted(builds) == ["refused during .git", "refused during pipelines"]


def test_a_file_written_during_the_delete_keeps_the_checkout_for_a_retry(
    tmp_path, monkeypatch
):
    (tmp_path / "system.yaml").write_text("system: {}\n")
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "config").write_text('[remote "origin"]\n')
    (tmp_path / "pipeline.py").write_text("x")
    remove = teardown._remove

    def remove_then_log(path):
        remove(path)
        if path.name == "pipeline.py":
            (tmp_path / "build.log").write_text("late")

    monkeypatch.setattr(teardown, "_remove", remove_then_log)
    with pytest.raises(OSError, match="holds build.log, written while it was deleted"):
        teardown.delete_code(tmp_path)
    assert (tmp_path / ".git" / "config").is_file()
    assert (tmp_path / "system.yaml").is_file()
    monkeypatch.setattr(teardown, "_remove", remove)
    assert teardown.delete_code(tmp_path) == "deleted"
    assert not tmp_path.exists()


# endregion
