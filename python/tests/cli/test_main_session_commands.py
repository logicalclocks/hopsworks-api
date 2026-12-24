"""Root-command edge cases and the ``login``, ``project`` and ``context`` commands."""

from __future__ import annotations

import importlib.util
import json
import sys
from unittest import mock

import hsml.deployment
import pytest
from click.testing import CliRunner
from hopsworks.cli import auth, config, main
from hopsworks.cli.commands import context as context_cmd
from hopsworks.cli.commands import project as project_cmd
from hopsworks.cli.main import _explain_rest_error, cli
from hopsworks_common import client, job
from hsfs.core.feature_group_api import FeatureGroupApi
from hsfs.feature import Feature

from tests.cli.helpers import rest_error


# region root command


def test_a_non_object_error_body_falls_back_to_the_reason():
    assert _explain_rest_error(
        rest_error(403, '"proxy said no"', reason="Forbidden")
    ) == ("Hopsworks refused the request (HTTP 403): Forbidden")


@pytest.mark.parametrize("field", ["error", "detail"])
def test_a_model_servers_plain_error_keeps_its_message(field):
    body = {field: "distance_km must be between 1 and 2000"}
    assert _explain_rest_error(rest_error(400, body, reason="Bad Request")) == (
        "Hopsworks refused the request (HTTP 400): distance_km must be between 1 and 2000"
    )


def test_a_missing_scope_error_without_scope_names_still_explains_the_fix():
    body = json.dumps({"errorCode": 320004, "usrMsg": "No valid scope found"})
    assert "needs an API key with a scope that yours does not have" in (
        _explain_rest_error(rest_error(403, body, reason="Forbidden"))
    )


def test_api_key_and_api_key_stdin_are_mutually_exclusive(tmp_home):
    result = CliRunner().invoke(
        cli, ["--api-key", "k", "--api-key-stdin", "project", "info"], input="k\n"
    )
    assert result.exit_code == 2
    assert "not both" in result.output


def test_a_command_run_without_the_root_ignores_the_verify_flag(tmp_home):
    command = cli.get_command(None, "logout")
    result = CliRunner().invoke(command, ["--verify"])
    assert result.exit_code == 0, result.output


def test_main_runs_the_cli_as_hops(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["hops", "--version"])
    with pytest.raises(SystemExit) as exited:
        main.main()
    assert exited.value.code == 0
    assert capsys.readouterr().out.startswith("hops, version ")


def test_version_falls_back_when_the_version_module_is_missing(monkeypatch):
    monkeypatch.setitem(sys.modules, "hopsworks_common.version", None)
    spec = importlib.util.spec_from_file_location("_hops_main_copy", main.__file__)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module._VERSION == "0.0.0+unknown"


# endregion

# region login


def test_login_options_on_the_subcommand_are_validated_and_saved(tmp_home, monkeypatch):
    project = mock.Mock()
    project.name = "reports"
    verify = mock.Mock(return_value=project)
    monkeypatch.setattr(auth, "verify", verify)
    result = CliRunner().invoke(
        cli,
        ["login", "--host", "http://h.example:8080", "--api-key", "k"]
        + ["--project", "reports", "--verify"],
    )
    assert result.exit_code == 0, result.output
    verify.assert_called_once_with(
        host="http://h.example:8080",
        api_key_value="k",
        project="reports",
        hostname_verification=True,
    )
    assert "Connected to h.example:8080 as reports" in result.output
    saved = config.load()
    assert (saved.host, saved.api_key, saved.project) == (
        "http://h.example:8080",
        "k",
        "reports",
    )
    assert saved.hostname_verification is True


def test_login_with_no_verify_saves_the_default(tmp_home, monkeypatch):
    """A saved false would count as an explicit choice, which turns verification off where the default verifies, as `hops setup` and `hops sql` do."""
    config.save(
        config.HopsConfig(
            host="https://h.example", api_key="k", saved_hostname_verification=True
        )
    )
    monkeypatch.setattr(auth, "verify", mock.Mock(return_value=None))
    args = ["login", "--host", "https://h.example", "--api-key", "k", "--no-verify"]
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output
    saved = config.load()
    assert (saved.hostname_verification, saved.hostname_verification_explicit) == (
        False,
        False,
    )
    assert "hostname_verification" not in config.CONFIG_PATH.read_text()


@pytest.mark.parametrize(
    "args",
    [
        ["--host", "https://b.example", "login"],
        ["login", "--host", "https://b.example"],
    ],
    ids=["root-host", "login-host"],
)
def test_login_to_another_host_never_sends_the_saved_key(tmp_home, monkeypatch, args):
    config.save(
        config.HopsConfig(
            host="https://a.example", api_key="a-key", project="sales", project_id=119
        )
    )
    project = mock.Mock()
    project.name = "reports"
    verify = mock.Mock(return_value=project)
    monkeypatch.setattr(auth, "verify", verify)

    result = CliRunner().invoke(cli, args, input="b-key\n")

    assert result.exit_code == 0, result.output
    verify.assert_called_once_with(
        host="https://b.example",
        api_key_value="b-key",
        project=None,
        hostname_verification=False,
    )
    saved = config.load()
    assert (saved.host, saved.api_key, saved.project, saved.project_id) == (
        "https://b.example",
        "b-key",
        "reports",
        None,
    )


@pytest.mark.parametrize(
    "args",
    [
        ["--host", "https://a.example", "login"],
        ["login", "--host", "https://a.example"],
    ],
    ids=["root-host", "login-host"],
)
def test_login_to_the_saved_host_uses_the_saved_key_whatever_the_environment_names(
    tmp_home, monkeypatch, args
):
    """The host flag replaces the host of HOPSWORKS_HOST wherever it is given."""
    config.save(config.HopsConfig(host="https://a.example", api_key="a-key"))
    monkeypatch.setenv("HOPSWORKS_HOST", "https://b.example")
    project = mock.Mock()
    project.name = "sales"
    verify = mock.Mock(return_value=project)
    monkeypatch.setattr(auth, "verify", verify)

    result = CliRunner().invoke(cli, args)

    assert result.exit_code == 0, result.output
    verify.assert_called_once_with(
        host="https://a.example",
        api_key_value="a-key",
        project=None,
        hostname_verification=False,
    )


def test_login_through_another_port_never_sends_the_saved_key(tmp_home, monkeypatch):
    """HOPSWORKS_PORT moves the SDK's connection off the port the key was saved for."""
    config.save(config.HopsConfig(host="https://a.example", api_key="a-key"))
    monkeypatch.setenv("HOPSWORKS_PORT", "444")
    project = mock.Mock()
    project.name = "sales"
    verify = mock.Mock(return_value=project)
    monkeypatch.setattr(auth, "verify", verify)

    result = CliRunner().invoke(cli, ["login"], input="b-key\n")

    assert result.exit_code == 0, result.output
    assert verify.call_args.kwargs["api_key_value"] == "b-key"
    saved = config.load()
    assert (saved.host, saved.api_key) == ("https://a.example:444", "b-key")


@pytest.mark.parametrize(
    ("args", "port", "named"),
    [
        (["--host", "https://b.example"], None, "https://b.example"),
        ([], "8181", "https://a.example:8181"),
    ],
    ids=["another-host", "another-port"],
)
def test_a_command_on_another_host_names_the_saved_login(
    tmp_home, monkeypatch, args, port, named
):
    config.save(config.HopsConfig(host="https://a.example", api_key="a-key"))
    if port:
        monkeypatch.setenv("HOPSWORKS_PORT", port)
    result = CliRunner().invoke(cli, [*args, "project", "info"])
    assert result.exit_code == 1
    assert f"The saved login is for https://a.example, not {named}." in result.output


# endregion

# region project


def test_project_use_reports_a_failed_switch(authed_config, monkeypatch):
    monkeypatch.setattr(auth, "login", mock.Mock(side_effect=RuntimeError("denied")))
    result = CliRunner().invoke(cli, ["project", "use", "other"])
    assert result.exit_code == 1
    assert "Could not switch to project 'other': denied" in result.output
    assert config.load().project == "demo"


def test_project_info_lists_the_active_project(mock_project, monkeypatch):
    lookup = mock.Mock(return_value=2176)
    monkeypatch.setattr(project_cmd, "_feature_store_id", lookup)
    monkeypatch.setattr(
        project_cmd,
        "_storage_quota_rows",
        mock.Mock(return_value=[["Project files", "1 of 10 GiB used"]]),
    )
    result = CliRunner().invoke(cli, ["--json", "project", "info"])
    assert result.exit_code == 0, result.output
    rows = {row["FIELD"]: row["VALUE"] for row in json.loads(result.stdout)}
    assert rows == {
        "Host": "https://c.app.hopsworks.ai",
        "Project": "demo",
        "Project ID": "119",
        "Feature store ID": "2176",
        "Mode": "external",
        "Project files": "1 of 10 GiB used",
    }
    lookup.assert_called_once_with(mock_project)


# endregion

# region context


def _feature_group(name, description, features):
    return {
        "type": "streamFeatureGroupDTO",
        "id": 5,
        "name": name,
        "version": 1,
        "onlineEnabled": True,
        "featurestoreId": 67,
        "description": description,
        "features": features,
    }


def _deployment():
    deployment = mock.Mock(spec=hsml.deployment.Deployment)
    deployment.name, deployment.model_name, deployment.model_version = (
        "fraud",
        "fraud_model",
        3,
    )
    return deployment


@pytest.fixture
def context_project(mock_project, monkeypatch):
    fs = mock_project.get_feature_store.return_value
    fs._feature_group_api._get_all_metadata.return_value = [
        _feature_group(
            "txn",
            "Card transactions",
            [
                {"name": "cc_num", "type": "bigint", "primary": True},
                {"name": "amount", "type": "double"},
            ],
        ),
        _feature_group("bare", "", []),
    ]
    monkeypatch.setattr(
        context_cmd.fv_cmd,
        "_list_feature_views",
        lambda fs: [
            {
                "name": "fraud_fv",
                "version": 2,
                "description": "Training view",
                "features": [{"name": "is_fraud", "label": True}, {"name": "amount"}],
            },
            {"name": "plain", "version": 1},
        ],
    )
    monkeypatch.setattr(
        context_cmd.model_cmd,
        "_list_models",
        lambda project: [{"name": "fraud_model", "version": 3, "framework": "SKLEARN"}],
    )
    spark_job = mock.Mock(spec=job.Job)
    spark_job.name, spark_job.job_type = "fraud_fp", "PYTHON"
    mock_project.get_job_api.return_value.get_jobs.return_value = [spark_job]
    mock_project.get_model_serving.return_value.get_deployments.return_value = [
        _deployment()
    ]
    return mock_project


def test_context_markdown_describes_every_resource(context_project, monkeypatch):
    monkeypatch.setattr(context_cmd.skills_cmd, "_skills_dir", lambda: None)
    result = CliRunner().invoke(cli, ["context"])
    assert result.exit_code == 0, result.output
    fs = context_project.get_feature_store.return_value
    # The plain listing carries no features, so the summary asks for them.
    fs._feature_group_api._get_all_metadata.assert_called_once_with(
        fs.id, with_features=True
    )
    for line in (
        "### txn v1 [online]",
        "Card transactions",
        "Schema: cc_num:bigint (PK), amount:double",
        "### fraud_fv v2",
        "Training view",
        "Labels: is_fraud",
        "## Jobs (1)",
        "- fraud_fp (PYTHON)",
        "- fraud_model v3 (SKLEARN)",
        "- fraud → fraud_model v3",
        "Run `hops skills list` to see available skills.",
    ):
        assert line in result.output
    assert "### bare v1 [online]\n\n" in result.output
    assert "### plain v1\n\n" in result.output


@pytest.mark.parametrize("singleton", [False, True])
def test_context_summarizes_the_expanded_response_without_hydrating_features(
    context_project, monkeypatch, singleton
):
    fs = context_project.get_feature_store.return_value
    fs._feature_group_api = FeatureGroupApi()
    dto = _feature_group(
        "ledger",
        "Ledger entries",
        [
            {"name": "Source ID", "type": "bigint", "primary": True},
            {"name": "amount", "type": "double"},
        ],
    )
    dto["onlineEnabled"] = False
    dto["embeddingIndex"] = {"indexName": "vectors", "features": []}
    transport = mock.Mock(_project_id=119)
    transport._send_request.return_value = (
        dto
        if singleton
        else {"items": [dto, {"name": "future_kind", "type": "newFeatureGroupDTO"}]}
    )
    monkeypatch.setattr(client, "_get_instance", lambda: transport)
    hydrate = mock.Mock(wraps=Feature.from_response_json)
    monkeypatch.setattr(Feature, "from_response_json", hydrate)
    result = CliRunner().invoke(cli, ["--json", "context"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["feature_groups"] == [
        {
            "name": "ledger",
            "version": 1,
            "online_enabled": True,
            "description": "Ledger entries",
            "features": [
                {"name": "source_id", "type": "bigint", "primary": True},
                {"name": "amount", "type": "double", "primary": False},
            ],
        }
    ]
    transport._send_request.assert_called_once_with(
        "GET",
        ["project", 119, "featurestores", fs.id, "featuregroups"],
        {"expand": ["features"]},
    )
    hydrate.assert_not_called()


@pytest.mark.parametrize("names", [[], ["description"], ["description", "description"]])
def test_context_preserves_spine_online_and_description_defaults(
    context_project, names
):
    # A spine exposes a unique feature called "description" through SDK attribute access.
    # Its wire description is not the value that older context output displays.
    features = [{"name": name, "type": "string"} for name in names]
    group = {
        "type": "onDemandFeaturegroupDTO",
        "spine": True,
        "id": 5,
        "name": "sample",
        "version": 1,
        "featurestoreId": 67,
        "description": "wire description",
        "features": features,
    }
    fs = context_project.get_feature_store.return_value
    fs._feature_group_api._get_all_metadata.return_value = [group]
    result = CliRunner().invoke(cli, ["--json", "context"])
    assert result.exit_code == 0, result.output
    summary = json.loads(result.stdout)["feature_groups"][0]
    assert summary["online_enabled"] is True
    assert summary["description"] == (
        str(Feature.from_response_json(features[0])) if len(names) == 1 else None
    )


def test_context_skips_sections_it_could_not_read(context_project, monkeypatch):
    context_project.get_job_api.return_value.get_jobs.side_effect = RuntimeError
    context_project.get_model_serving.side_effect = RuntimeError
    monkeypatch.setattr(context_cmd.model_cmd, "_list_models", lambda project: [])
    result = CliRunner().invoke(cli, ["context"])
    assert result.exit_code == 0, result.output
    assert "## Jobs" not in result.output
    assert "## Models" not in result.output
    assert "## Deployments" not in result.output
    assert "## Feature Groups (2)" in result.output


# endregion
