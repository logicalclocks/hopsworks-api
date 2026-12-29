"""CliRunner tests for every Phase 1 read command.

Each test mocks the SDK surface through the shared ``mock_project`` fixture
and asserts that the command renders the right data in both table and JSON
modes. No network, no real SDK.
"""

from __future__ import annotations

import json
from unittest import mock

from click.testing import CliRunner
from hopsworks.cli.commands import context as context_cmd
from hopsworks.cli.commands import datasource as datasource_cmd
from hopsworks.cli.commands import fv as fv_cmd
from hopsworks.cli.commands import model as model_cmd
from hopsworks.cli.main import cli


def _feature(name, type_, primary=False, partition=False, description=None):
    f = mock.MagicMock()
    f.name = name
    f.type = type_
    f.primary = primary
    f.partition = partition
    f.description = description
    return f


def _feature_group(name, version=1, online=False, features=None, primary_key=None):
    fg = mock.MagicMock()
    fg.id = 100 + version
    fg.name = name
    fg.version = version
    fg.online_enabled = online
    fg.features = features or []
    fg.primary_key = primary_key or []
    fg.event_time = None
    fg.description = ""
    fg.stream = False
    return fg


# --- fg --------------------------------------------------------------------
# (The old ``hops fs list`` group was removed; project-level FS info is now
# surfaced via ``hops project info``, which test_project covers.)


def test_fg_list_table(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.get_feature_groups.return_value = [
        _feature_group("transactions", 1, online=True),
        _feature_group("products", 2),
    ]
    result = CliRunner().invoke(cli, ["fg", "list"])
    assert result.exit_code == 0, result.output
    assert "transactions" in result.output
    assert "products" in result.output


def test_fg_list_json(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.get_feature_groups.return_value = [_feature_group("transactions", 1)]
    result = CliRunner().invoke(cli, ["--json", "fg", "list"])
    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload[0]["NAME"] == "transactions"


def test_fg_info_renders_fields(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.get_feature_group.return_value = _feature_group(
        "transactions",
        version=3,
        online=True,
        primary_key=["id"],
        features=[_feature("id", "bigint", primary=True)],
    )
    result = CliRunner().invoke(cli, ["fg", "info", "transactions", "--version", "3"])
    assert result.exit_code == 0, result.output
    fs.get_feature_group.assert_called_with("transactions", version=3)
    assert "transactions" in result.output
    assert "id" in result.output


def test_fg_info_not_found(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.get_feature_group.side_effect = RuntimeError("missing")
    result = CliRunner().invoke(cli, ["fg", "info", "absent"])
    assert result.exit_code != 0
    assert "absent" in result.output


def test_fg_features_table(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.get_feature_group.return_value = _feature_group(
        "transactions",
        features=[
            _feature("id", "bigint", primary=True),
            _feature("amount", "double"),
        ],
    )
    result = CliRunner().invoke(cli, ["fg", "features", "transactions"])
    assert result.exit_code == 0, result.output
    assert "id" in result.output
    assert "amount" in result.output


def test_fg_preview(mock_project):
    import pandas as pd

    fs = mock_project.get_feature_store.return_value
    fg = _feature_group("transactions", features=[_feature("id", "bigint")])
    fg.select_all.return_value.show.return_value = pd.DataFrame({"id": [1, 2, 3]})
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["fg", "preview", "transactions", "--n", "3"])
    assert result.exit_code == 0, result.output
    # A bounded read: the limit goes to the query, never a whole-table read.
    fg.select_all.return_value.show.assert_called_with(3, online=False)
    fg.read.assert_not_called()
    assert "id" in result.output


def test_fg_preview_online(mock_project):
    import pandas as pd

    fs = mock_project.get_feature_store.return_value
    fg = _feature_group("transactions", features=[_feature("id", "bigint")])
    fg.select_all.return_value.show.return_value = pd.DataFrame({"id": [1]})
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["fg", "preview", "transactions", "--online"])
    assert result.exit_code == 0, result.output
    fg.select_all.return_value.show.assert_called_with(10, online=True)


def test_fg_preview_names_the_columns_of_plain_rows(mock_project):
    from types import SimpleNamespace

    fs = mock_project.get_feature_store.return_value
    fg = _feature_group("docs", features=[_feature("id", "bigint")])
    # The online vector-index path returns rows, not a DataFrame.
    query = fg.select_all.return_value
    query.show.return_value = [[1, "a"], [2, "b"]]
    query._left_features = [SimpleNamespace(name="id"), SimpleNamespace(name="text")]
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["--json", "fg", "preview", "docs", "--online"])
    assert result.exit_code == 0, result.output
    assert '"text": "a"' in result.output


def test_fg_preview_truncates_wide_columns(mock_project):
    import pandas as pd

    fs = mock_project.get_feature_store.return_value
    fg = _feature_group("transactions", features=[_feature("id", "bigint")])
    fg.select_all.return_value.show.return_value = pd.DataFrame(
        {"id": [1], "emb": [[0.1] * 1536]}
    )
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(cli, ["fg", "preview", "transactions"])
    assert result.exit_code == 0, result.output
    # wide embedding collapsed, not dumped in full
    assert "len=1536" in result.output


def test_fg_preview_columns_projection(mock_project):
    import pandas as pd

    fs = mock_project.get_feature_store.return_value
    fg = _feature_group(
        "transactions",
        features=[_feature("id", "bigint"), _feature("emb", "array<double>")],
    )
    # The online vector-index read returns every column whatever was selected.
    fg.select.return_value.show.return_value = pd.DataFrame(
        {"id": [1, 2], "emb": [[0.1], [0.2]]}
    )
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(
        cli, ["fg", "preview", "transactions", "--columns", "id", "--online"]
    )
    assert result.exit_code == 0, result.output
    fg.select.assert_called_with(["id"])
    assert "id" in result.output
    assert "emb" not in result.output  # projected out


def test_fg_preview_bad_column_errors(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = _feature_group("transactions", features=[_feature("id", "bigint")])
    fs.get_feature_group.return_value = fg
    result = CliRunner().invoke(
        cli, ["fg", "preview", "transactions", "--columns", "nope"]
    )
    assert result.exit_code != 0
    assert "nope" in result.output
    fg.select.assert_not_called()


def test_fg_preview_rejects_repeated_columns_before_reading(mock_project):
    fg = _feature_group("transactions", features=[_feature("id", "bigint")])
    mock_project.get_feature_store.return_value.get_feature_group.return_value = fg

    result = CliRunner().invoke(
        cli, ["--json", "fg", "preview", "transactions", "--columns", "id, id"]
    )

    assert result.exit_code == 2
    assert "--columns" in result.stderr
    assert "unique" in result.stderr
    assert result.stdout == ""
    fg.select.assert_not_called()


# --- fv --------------------------------------------------------------------


def test_fv_deploy_uses_model_serving_and_keeps_stdout_machine_readable(mock_project):
    view = mock_project.get_feature_store.return_value.get_feature_view.return_value
    serving = mock_project.get_model_serving.return_value
    predictor = serving.create_feature_view_predictor.return_value
    deployment = mock.Mock(schema=None, schema_id=17)
    deployment.name = "transactions-endpoint"

    def deploy():
        print("Deployment created")
        return deployment

    predictor.deploy.side_effect = deploy
    result = CliRunner().invoke(
        cli,
        [
            "--json",
            "fv",
            "deploy",
            "transactions",
            "--version",
            "1",
            "--deployment-name",
            "transactions-endpoint",
            "--passed-feature",
            "amount",
        ],
    )

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "name": "transactions-endpoint",
        "schema_id": 17,
        "unresolved": [],
    }
    assert "Deployment created" in result.stderr
    serving.create_feature_view_predictor.assert_called_once_with(
        view,
        name="transactions-endpoint",
        description=None,
        training_dataset_version=None,
        passed_features=["amount"],
        script_file=None,
        environment=None,
    )


def test_fv_list_hits_rest_endpoint(mock_project):
    fake_items = [
        {
            "id": 11,
            "name": "fraud_fv",
            "version": 1,
            "labels": ["fraud"],
            "description": "",
        },
    ]
    with mock.patch.object(fv_cmd, "_list_feature_views", return_value=fake_items):
        result = CliRunner().invoke(cli, ["fv", "list"])
    assert result.exit_code == 0, result.output
    assert "fraud_fv" in result.output


def test_fv_preview_reads_the_preview_endpoint(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.id = 7
    fv = mock.MagicMock()
    fv.name, fv.version = "fraud_fv", 2
    fs.get_feature_view.return_value = fv
    payload = {
        "items": [
            {
                "row": [
                    {"columnName": "id", "columnValue": "1"},
                    {"columnName": "amount", "columnValue": "9.5"},
                ]
            }
        ]
    }
    with (
        mock.patch(
            "hopsworks_common.core.rest._project_path",
            side_effect=lambda *tail: ["project", 1, *tail],
        ),
        mock.patch(
            "hopsworks_common.core.rest._send_request", return_value=payload
        ) as send,
    ):
        result = CliRunner().invoke(
            cli,
            [
                "--json",
                "fv",
                "preview",
                "fraud_fv",
                "--limit",
                "5",
                "--td-version",
                "3",
            ],
        )
    assert result.exit_code == 0, result.output
    assert send.call_args.args[1][-7:] == [
        "featurestores",
        7,
        "featureview",
        "fraud_fv",
        "version",
        2,
        "preview",
    ]
    assert send.call_args.kwargs["query_params"] == {"limit": 5, "td_version": 3}
    assert json.loads(result.output) == [{"id": "1", "amount": "9.5"}]


def test_fv_info(mock_project):
    fs = mock_project.get_feature_store.return_value
    fv = mock.MagicMock()
    fv.id, fv.name, fv.version = 11, "fraud_fv", 1
    fv.labels, fv.description, fv.features = ["fraud"], "", []
    fv.transformation_functions = []
    fs.get_feature_view.return_value = fv
    result = CliRunner().invoke(cli, ["fv", "info", "fraud_fv"])
    assert result.exit_code == 0, result.output
    assert "fraud_fv" in result.output


def test_fv_info_shows_transformations(mock_project):
    """Post-transform output and dropped columns surface in fv info."""
    fs = mock_project.get_feature_store.return_value
    fv = mock.MagicMock()
    fv.id, fv.name, fv.version = 11, "fraud_fv", 1
    fv.labels, fv.description, fv.features = ["fraud"], "", []
    tf = mock.MagicMock()
    tf.output_column_names = ["zscore_scaler_amount_"]
    feat = mock.MagicMock()
    feat.feature_name = "amount"
    tf.hopsworks_udf.function_name = "zscore_scaler"
    tf.hopsworks_udf.transformation_features = [feat]
    tf.hopsworks_udf.dropped_features = ["amount"]
    fv.transformation_functions = [tf]
    fs.get_feature_view.return_value = fv
    result = CliRunner().invoke(cli, ["fv", "info", "fraud_fv"])
    assert result.exit_code == 0, result.output
    assert "zscore_scaler_amount_" in result.output
    assert "zscore_scaler" in result.output


# --- datasource ------------------------------------------------------------
# Group was renamed from ``connector`` to ``datasource`` to align with the
# SDK terminology; the underlying ``_list_connectors`` helper kept its name.


def test_datasource_list(mock_project):
    items = [
        {
            "id": 1,
            "name": "my_sf",
            "storageConnectorType": "SNOWFLAKE",
            "description": "",
        }
    ]
    with mock.patch.object(datasource_cmd, "_list_connectors", return_value=items):
        result = CliRunner().invoke(cli, ["datasource", "list"])
    assert result.exit_code == 0, result.output
    assert "my_sf" in result.output


def test_datasource_info(mock_project):
    fs = mock_project.get_feature_store.return_value
    sc = mock.MagicMock()
    sc.id, sc.name, sc.description = 1, "my_sf", ""
    ds = mock.MagicMock()
    ds.storage_connector = sc
    fs.get_data_source.return_value = ds
    result = CliRunner().invoke(cli, ["datasource", "info", "my_sf"])
    assert result.exit_code == 0, result.output
    assert "my_sf" in result.output


def test_datasource_infer_metadata(mock_project):
    fs = mock_project.get_feature_store.return_value
    target_table = mock.MagicMock()
    target_table.table = "users"
    inferred = mock.MagicMock()
    inferred_feature = mock.MagicMock()
    inferred_feature.original_name = "USER_ID"
    inferred_feature.new_name = "user_id"
    inferred_feature.type = "bigint"
    inferred_feature.description = "Unique user identifier."
    inferred.features = [inferred_feature]
    inferred.suggested_primary_key = ["user_id"]
    inferred.suggested_event_time = None
    inferred.suggested_description = "User events, one row per event."
    target_table.infer_metadata.return_value = inferred

    other_table = mock.MagicMock()
    other_table.table = "events"

    ds = mock.MagicMock()
    ds.get_tables.return_value = [other_table, target_table]
    fs.get_data_source.return_value = ds

    result = CliRunner().invoke(
        cli, ["datasource", "infer-metadata", "my_sf", "users", "--database", "DB"]
    )

    assert result.exit_code == 0, result.output
    ds.get_tables.assert_called_with(database="DB")
    target_table.infer_metadata.assert_called_once()
    assert "user_id" in result.output
    assert "USER_ID" in result.output
    assert "bigint" in result.output
    assert "Suggested primary key" in result.output
    assert "Suggested description: User events, one row per event." in result.output


def test_datasource_infer_metadata_table_not_found(mock_project):
    fs = mock_project.get_feature_store.return_value
    ds = mock.MagicMock()
    ds.get_tables.return_value = []
    fs.get_data_source.return_value = ds

    result = CliRunner().invoke(
        cli, ["datasource", "infer-metadata", "my_sf", "missing"]
    )

    assert result.exit_code != 0
    assert "not found" in result.output.lower()


def test_datasource_infer_metadata_platform_intelligence_disabled(mock_project):
    from hopsworks_common.client.exceptions import PlatformIntelligenceException

    fs = mock_project.get_feature_store.return_value
    target_table = mock.MagicMock()
    target_table.table = "users"
    target_table.infer_metadata.side_effect = PlatformIntelligenceException(
        PlatformIntelligenceException.NOT_CONFIGURED,
        "Platform intelligence is not enabled on this Hopsworks cluster.",
    )

    ds = mock.MagicMock()
    ds.get_tables.return_value = [target_table]
    fs.get_data_source.return_value = ds

    result = CliRunner().invoke(cli, ["datasource", "infer-metadata", "my_sf", "users"])

    assert result.exit_code != 0
    assert "not enabled" in result.output.lower()


def test_datasource_platform_intelligence_says_whether_it_is_on(mock_project):
    for answer, printed in (
        ("true", "enabled"),
        ("false", "disabled"),
        ("", "disabled"),
    ):
        with mock.patch(
            "hopsworks_common.core.variable_api.VariableApi._get_variable",
            return_value=answer,
        ) as get_variable:
            result = CliRunner().invoke(cli, ["datasource", "platform-intelligence"])

        assert result.exit_code == 0
        assert result.output.strip() == printed
        get_variable.assert_called_once_with("platformIntelligenceEnabled")


def test_datasource_platform_intelligence_reports_a_failed_request(mock_project):
    with mock.patch(
        "hopsworks_common.core.variable_api.VariableApi._get_variable",
        side_effect=RuntimeError("503"),
    ):
        result = CliRunner().invoke(cli, ["datasource", "platform-intelligence"])

    assert result.exit_code != 0
    assert "could not read the platform intelligence setting" in result.output.lower()


# --- td --------------------------------------------------------------------


def test_td_list(mock_project):
    fs = mock_project.get_feature_store.return_value
    fv = mock.MagicMock()
    td = mock.MagicMock()
    td.version, td.data_format, td.coalesce, td.train_split = 1, "parquet", 4, "train"
    fv.get_training_datasets.return_value = [td]
    fs.get_feature_view.return_value = fv
    result = CliRunner().invoke(cli, ["td", "list", "fraud_fv"])
    assert result.exit_code == 0, result.output
    assert "parquet" in result.output


# --- model -----------------------------------------------------------------


def test_model_list(mock_project):
    items = [
        {
            "name": "fraud_detector",
            "version": 1,
            "framework": "sklearn",
            "metrics": {"auc": 0.91},
        }
    ]
    with mock.patch.object(model_cmd, "_list_models", return_value=items):
        result = CliRunner().invoke(cli, ["model", "list"])
    assert result.exit_code == 0, result.output
    assert "fraud_detector" in result.output


def test_model_info_specific_version(mock_project):
    mr = mock.MagicMock()
    model = mock.MagicMock()
    model.name, model.version, model.framework = "fraud_detector", 2, "sklearn"
    model.training_metrics = {"auc": 0.92}
    model.created, model.description = "2026-04-01", ""
    mr.get_model.return_value = model
    mock_project.get_model_registry.return_value = mr
    result = CliRunner().invoke(
        cli, ["model", "info", "fraud_detector", "--version", "2"]
    )
    assert result.exit_code == 0, result.output
    mr.get_model.assert_called_with("fraud_detector", version=2)


# --- deployment ------------------------------------------------------------


def test_deployment_list_shows_live_status(mock_project):
    # list must show the live state from get_state(), not the empty cached
    # attributes that used to render "-" (#10). No cached status is set here.
    ms = mock.MagicMock()
    d = mock.MagicMock(
        spec=["id", "name", "model_name", "model_version", "serving_tool", "get_state"]
    )
    d.id, d.name = 1, "fraud_predict"
    d.model_name, d.model_version = "fraud_detector", 1
    d.serving_tool = "KSERVE"
    d.get_state.return_value.status = "Running"
    ms.get_deployments.return_value = [d]
    mock_project.get_model_serving.return_value = ms
    result = CliRunner().invoke(cli, ["deployment", "list"])
    assert result.exit_code == 0, result.output
    assert "fraud_predict" in result.output
    assert "Running" in result.output


def test_deployment_list_falls_back_when_state_errors(mock_project):
    # When the live state call fails, fall back to a cached status attribute
    # rather than crashing the whole list.
    ms = mock.MagicMock()
    d = mock.MagicMock(
        spec=[
            "id",
            "name",
            "model_name",
            "model_version",
            "serving_tool",
            "get_state",
            "status",
        ]
    )
    d.id, d.name = 2, "churn_predict"
    d.model_name, d.model_version = "churn_model", 1
    d.serving_tool = "KSERVE"
    d.get_state.side_effect = RuntimeError("backend down")
    d.status = "Stopped"
    ms.get_deployments.return_value = [d]
    mock_project.get_model_serving.return_value = ms
    result = CliRunner().invoke(cli, ["deployment", "list"])
    assert result.exit_code == 0, result.output
    assert "Stopped" in result.output


def test_deployment_info_not_found(mock_project):
    ms = mock.MagicMock()
    ms.get_deployment.return_value = None
    mock_project.get_model_serving.return_value = ms
    result = CliRunner().invoke(cli, ["deployment", "info", "missing"])
    assert result.exit_code != 0
    assert "missing" in result.output


# --- job -------------------------------------------------------------------


def test_job_list(mock_project):
    api = mock.MagicMock()
    j = mock.MagicMock()
    j.id, j.name = 7, "train_job"
    j.job_type, j.creator, j.creation_time = "PYTHON", "jim", "2026-04-01"
    api.get_jobs.return_value = [j]
    mock_project.get_job_api.return_value = api
    result = CliRunner().invoke(cli, ["job", "list"])
    assert result.exit_code == 0, result.output
    assert "train_job" in result.output


def test_job_info_not_found(mock_project):
    api = mock.MagicMock()
    api.get_job.return_value = None
    mock_project.get_job_api.return_value = api
    result = CliRunner().invoke(cli, ["job", "info", "missing"])
    assert result.exit_code != 0


# --- context ---------------------------------------------------------------


def test_context_markdown(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs._feature_group_api._get_all_metadata.return_value = [
        {
            "type": "cachedFeaturegroupDTO",
            "name": "txn",
            "version": 1,
            "features": [{"name": "id", "type": "bigint", "primary": True}],
        }
    ]
    with (
        mock.patch.object(context_cmd.fv_cmd, "_list_feature_views", return_value=[]),
        mock.patch.object(context_cmd.model_cmd, "_list_models", return_value=[]),
    ):
        mock_project.get_job_api.return_value.get_jobs.return_value = []
        mock_project.get_model_serving.return_value.get_deployments.return_value = []
        result = CliRunner().invoke(cli, ["context"])
    assert result.exit_code == 0, result.output
    assert "# Hopsworks Project" in result.output
    assert "Feature Groups (1)" in result.output


def test_context_json(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs._feature_group_api._get_all_metadata.return_value = [
        {"type": "cachedFeaturegroupDTO", "name": "txn", "version": 1}
    ]
    with (
        mock.patch.object(context_cmd.fv_cmd, "_list_feature_views", return_value=[]),
        mock.patch.object(context_cmd.model_cmd, "_list_models", return_value=[]),
    ):
        mock_project.get_job_api.return_value.get_jobs.return_value = []
        mock_project.get_model_serving.return_value.get_deployments.return_value = []
        result = CliRunner().invoke(cli, ["--json", "context"])
    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload["project"]["name"] == "demo"
    assert payload["feature_groups"][0]["name"] == "txn"


# --- unauthenticated -------------------------------------------------------


def test_unauthenticated_command_suggests_setup(tmp_home):
    result = CliRunner().invoke(cli, ["fg", "list"])
    assert result.exit_code != 0
    assert "hops setup" in result.output


# --- trino ----------------------------------------------------------------


def test_trino_sql_alias_registered():
    # `hops trino sql ...` is a natural guess; without the alias it failed with
    # a bare "No such command 'sql'" (#3). Both names must resolve.
    from hopsworks.cli.commands.trino import trino_group

    assert "sql" in trino_group.commands
    assert "query" in trino_group.commands
    assert trino_group.commands["sql"] is trino_group.commands["query"]


# --- stdout hygiene -------------------------------------------------------


def test_login_banner_does_not_pollute_stdout(authed_config, capsys):
    # hopsworks.login() prints a "Logged in to project ..." banner; the CLI
    # swallows it so --json output and pipes stay parseable (#6).
    import click
    import hopsworks
    from hopsworks.cli import session

    def fake_login(**kwargs):
        print("Logged in to project, explore it here http://x")
        project = mock.MagicMock()
        project.name = kwargs["project"]
        return project

    ctx = click.Context(click.Command("x"))
    with mock.patch.object(hopsworks, "login", side_effect=fake_login):
        session.get_project(ctx)

    captured = capsys.readouterr()
    assert "Logged in to project" not in captured.out
    assert "Logged in to project" not in captured.err


def test_fg_list_shows_the_access_state_of_provided_external_feature_groups(
    mock_project,
):
    fs = mock_project.get_feature_store.return_value
    external = _feature_group("sales_external", 1)
    external.data_source_access = {"status": "NO_ACCESS", "error_code": "ORA-00942"}
    plain = _feature_group("transactions", 1)
    plain.data_source_access = None
    fs.get_feature_groups.return_value = [external, plain]

    result = CliRunner().invoke(cli, ["--json", "fg", "list"])

    assert result.exit_code == 0, result.output
    access = {row["NAME"]: row["ACCESS"] for row in json.loads(result.stdout)}
    assert access == {"sales_external": "no_access", "transactions": "-"}


def test_fg_test_access_runs_the_check_and_prints_the_state(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = _feature_group("sales_external", 1)
    fg.test_data_source_access.return_value = {
        "status": "INVALID_CREDENTIALS",
        "error_code": "ORA-01017",
        "message": "invalid username/password; logon denied",
        "checked_at": "2026-10-07T10:00:00Z",
    }
    fs.get_feature_group.return_value = fg

    result = CliRunner().invoke(cli, ["fg", "test-access", "sales_external"])

    assert result.exit_code == 0, result.output
    fg.test_data_source_access.assert_called_once_with()
    assert "INVALID_CREDENTIALS" in result.output
    assert "ORA-01017" in result.output


def test_fg_test_access_refuses_a_cached_feature_group(mock_project):
    fs = mock_project.get_feature_store.return_value
    fg = mock.NonCallableMagicMock(spec=["id", "name", "version"])
    fs.get_feature_group.return_value = fg

    result = CliRunner().invoke(cli, ["fg", "test-access", "transactions"])

    assert result.exit_code == 1, result.output
    assert "not an external feature group" in result.output
