"""CliRunner tests for the ``hops datasource`` read, delete, sync and SharePoint paths beyond test_datasource."""

from __future__ import annotations

import json
from unittest import mock

import pytest
from hopsworks.cli.commands import datasource as ds
from hopsworks_common import client
from hopsworks_common.client.exceptions import PlatformIntelligenceException
from hopsworks_common.core import rest
from hsfs import storage_connector as sc_mod
from hsfs.core import storage_connector_api
from hsfs.core.data_source import DataSource
from hsfs.core.data_source_data import DataSourceData
from hsfs.core.files_ingestion import FilesIngestionJob
from hsfs.core.inferred_metadata import InferredMetadata
from hsfs.core.sharepoint_sync import SharePointSync

from tests.cli.helpers import invoke, rest_error, set_outcome


@pytest.fixture
def data_source(fs):
    source = mock.create_autospec(DataSource, instance=True)
    fs.get_data_source.return_value = source
    return source


def _connector(data_source, cls, type_=None):
    sc = mock.create_autospec(cls, instance=True)
    if type_:
        sc.type = type_
    data_source.storage_connector = sc
    return sc


@pytest.fixture
def send(monkeypatch):
    """The REST transport; a test sets its return value or side effect."""
    request = mock.Mock(return_value={})
    monkeypatch.setattr(rest, "_send_request", request)
    monkeypatch.setattr(rest, "_project_path", lambda *parts: list(parts))
    return request


# region list and info


@pytest.mark.parametrize(
    ("payload", "names"),
    [
        ([{"name": "a"}], ["a"]),
        ({"items": [{"name": "b"}], "count": 1}, ["b"]),
        ({"count": 0}, []),
        (None, []),
    ],
)
def test_list_reads_any_envelope(fs, send, payload, names):
    send.return_value = payload
    result = invoke("--json", "datasource", "list")
    assert result.exit_code == 0, result.output
    assert [row["NAME"] for row in json.loads(result.stdout)] == names
    assert send.call_args.args == (
        "GET",
        ["featurestores", 67, "storageconnectors"],
    )


def test_list_without_a_feature_store_id_is_empty(fs, send):
    fs.id = None
    result = invoke("--json", "datasource", "list")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == []
    send.assert_not_called()


def test_list_reports_a_failed_request(fs, send):
    send.side_effect = RuntimeError("503")
    result = invoke("datasource", "list")
    assert result.exit_code == 1
    assert "Could not list connectors: 503" in result.output


# Every command that looks up a data source by name, asking for `nope`.
LOOKUPS = [
    ["info", "nope"],
    ["databases", "nope"],
    ["tables", "nope"],
    ["preview", "nope", "users"],
    ["infer-metadata", "nope", "users"],
    ["labels", "nope"],
    ["sync-jobs", "nope"],
    ["files-jobs", "nope"],
    ["credentials", "show", "nope"],
]


@pytest.mark.parametrize("args", LOOKUPS, ids=lambda args: args[0])
def test_an_unknown_data_source_is_not_found(fs, send, args):
    """The SDK answers an unknown name with a data source without a connector."""
    fs.get_data_source.return_value = DataSource(storage_connector=None)
    result = invoke("datasource", *args)
    assert result.exit_code == 1
    assert "Data source 'nope' not found." in result.output
    send.assert_not_called()


@pytest.mark.parametrize("args", LOOKUPS, ids=lambda args: args[0])
def test_a_failed_lookup_names_the_data_source(fs, send, args):
    fs.get_data_source.side_effect = RuntimeError("no such connector")
    result = invoke("datasource", *args)
    assert result.exit_code == 1
    assert "Data source 'nope' not found: no such connector" in result.output
    send.assert_not_called()


def test_info_json_of_a_connector_without_to_dict_shows_its_basic_fields(fs):
    plain = mock.Mock(spec=["id", "name", "description"])
    plain.id, plain.name, plain.description = 3, "x", "d"
    fs.get_data_source.return_value = mock.Mock(storage_connector=plain)
    result = invoke("--json", "datasource", "info", "x")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "id": 3,
        "name": "x",
        "type": "Mock",
        "description": "d",
    }


# region delete


@pytest.fixture
def stored(monkeypatch):
    """The backend's connector of the name, as it sends it; a test sets its return value or side effect."""
    get = mock.Mock(return_value={"name": "s3_src", "storageConnectorType": "S3"})
    monkeypatch.setattr(storage_connector_api.StorageConnectorApi, "_get_response", get)
    return get


@pytest.mark.parametrize(
    ("args", "stdin"), [(["--yes"], None), ([], "y\n"), (["--json"], None)]
)
def test_delete_sends_the_delete_request(fs, send, stored, args, stdin):
    result = invoke("datasource", "delete", "s3_src", *args, input=stdin)
    assert result.exit_code == 0, result.output
    send.assert_called_once_with(
        "DELETE", ["featurestores", 67, "storageconnectors", "s3_src"]
    )


def test_delete_looks_the_source_up_without_its_credentials(fs, send, stored):
    """Vending them assumes the source's IAM role, which the user may not be allowed to, and the delete does not need them."""
    result = invoke("datasource", "delete", "s3_src", "--yes")
    assert result.exit_code == 0, result.output
    stored.assert_called_once_with(67, "s3_src", temporary_credentials=False)


def test_delete_declined_sends_nothing(fs, send, stored):
    result = invoke("datasource", "delete", "s3_src", input="n\n")
    assert result.exit_code == 1
    send.assert_not_called()


def test_delete_reports_a_failed_request(fs, send, stored):
    send.side_effect = RuntimeError("in use")
    result = invoke("datasource", "delete", "s3_src", "--yes")
    assert result.exit_code == 1
    assert "Delete failed: in use" in result.output


def test_delete_of_an_unknown_name_sends_nothing(fs, send, stored):
    """The backend answers the delete of an unknown name as a success, so the CLI looks it up first."""
    stored.return_value = None
    result = invoke("datasource", "delete", "nope", "--yes")
    assert result.exit_code == 1
    assert "Data source 'nope' not found." in result.output
    send.assert_not_called()


def test_delete_of_a_connector_type_this_client_cannot_read_goes_ahead(
    fs, send, stored
):
    stored.return_value = {"name": "newconn", "storageConnectorType": "NEW_TYPE"}
    result = invoke("datasource", "delete", "newconn", "--yes")
    assert result.exit_code == 0, result.output
    send.assert_called_once_with(
        "DELETE", ["featurestores", 67, "storageconnectors", "newconn"]
    )


def test_delete_reports_a_failed_lookup(fs, send, stored):
    stored.side_effect = RuntimeError("timed out")
    result = invoke("datasource", "delete", "s3_src", "--yes")
    assert result.exit_code == 1
    assert "Could not look up data source 's3_src': timed out" in result.output
    send.assert_not_called()


# region databases, tables, preview


def test_databases_lists_them(data_source):
    data_source.get_databases.return_value = ["SALES", "HR"]
    result = invoke("datasource", "databases", "sf")
    assert result.exit_code == 0, result.output
    assert "DATABASE" in result.stdout
    assert "SALES" in result.stdout


def test_databases_lists_them_as_json(data_source):
    data_source.get_databases.return_value = ["SALES", "HR"]
    result = invoke("--json", "datasource", "databases", "sf")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == ["SALES", "HR"]


@pytest.mark.parametrize(
    ("command", "method", "message"),
    [
        ("databases", "get_databases", "Could not list databases: denied"),
        ("tables", "get_tables", "Could not list tables: denied"),
    ],
)
def test_reads_report_failures(data_source, command, method, message):
    getattr(data_source, method).side_effect = RuntimeError("denied")
    result = invoke("datasource", command, "sf")
    assert result.exit_code == 1
    assert message in result.output


def test_tables_fall_back_to_the_requested_database(data_source):
    data_source.get_tables.return_value = [
        DataSource(table="orders", database="SALES"),
        DataSource(table="users"),
        DataSource(),
    ]
    result = invoke("--json", "datasource", "tables", "sf", "--database", "DB")
    assert result.exit_code == 0, result.output
    data_source.get_tables.assert_called_once_with(database="DB")
    assert [(r["TABLE"], r["DATABASE"]) for r in json.loads(result.stdout)] == [
        ("orders", "SALES"),
        ("users", "DB"),
        ("?", "DB"),
    ]


def test_tables_without_a_database_show_a_dash(data_source):
    data_source.get_tables.return_value = [DataSource(table="users")]
    result = invoke("datasource", "tables", "sf")
    assert result.exit_code == 0, result.output
    assert result.output.splitlines()[2].split() == ["users", "-"]


def _listed(data_source, *tables):
    """Tables the data source lists, each read back as *data*."""
    listed = []
    for name, data in tables:
        table = mock.create_autospec(DataSource, instance=True)
        # As a database lists a table: by name, with no path.
        table.table, table.path = name, None
        table.get_data.return_value = data
        listed.append(table)
    data_source.get_tables.return_value = listed
    return listed


# The backend's reply: its preview object holds rows of column and value pairs, a null as "".
PREVIEW = {
    "features": [{"name": "id", "type": "bigint"}, {"name": "city", "type": "string"}],
    "preview": {
        "preview": [
            {
                "values": [
                    {"value0": "id", "value1": "1"},
                    {"value0": "city", "value1": "Oslo"},
                ]
            },
            {
                "values": [
                    {"value0": "id", "value1": "2"},
                    {"value0": "city", "value1": ""},
                ]
            },
        ]
    },
}


def test_preview_reads_the_named_table(data_source):
    _, users = _listed(
        data_source,
        ("orders", None),
        ("users", DataSourceData.from_response_json(PREVIEW)),
    )
    result = invoke(
        "--json", "datasource", "preview", "sf", "users", "--database", "DB"
    )
    assert result.exit_code == 0, result.output
    data_source.get_tables.assert_called_once_with(database="DB")
    users.get_data.assert_called_once_with()
    assert json.loads(result.stdout) == {
        "features": [
            {"name": "id", "type": "bigint"},
            {"name": "city", "type": "string"},
        ],
        "rows": [{"id": "1", "city": "Oslo"}, {"id": "2", "city": ""}],
    }


def test_preview_json_rows_use_the_feature_names(data_source):
    """The backend sends a column's name as it is in the features, and lowercased in the rows."""
    reply = {
        "features": [
            {"name": "CUSTOMER_ID", "type": "bigint"},
            {"name": "Order Date", "type": "date"},
        ],
        "preview": {
            "preview": [
                {
                    "values": [
                        {"value0": "customer_id", "value1": "7"},
                        {"value0": "order date", "value1": "2024-01-02"},
                    ]
                }
            ]
        },
    }
    _listed(data_source, ("orders", DataSourceData.from_response_json(reply)))
    result = invoke("--json", "datasource", "preview", "sf", "orders")
    assert result.exit_code == 0, result.output
    shown = json.loads(result.stdout)
    assert [f["name"] for f in shown["features"]] == ["customer_id", "order_date"]
    assert shown["rows"] == [{"customer_id": "7", "order_date": "2024-01-02"}]


def test_preview_shows_the_rows_as_a_table(data_source):
    _listed(data_source, ("users", DataSourceData.from_response_json(PREVIEW)))
    result = invoke("datasource", "preview", "sf", "users")
    assert result.exit_code == 0, result.output
    lines = result.output.splitlines()
    assert lines[0].split() == ["id", "city"]
    assert lines[2].split() == ["1", "Oslo"]


def test_preview_table_matches_each_cell_to_its_column(data_source):
    """A document store's row holds only its own fields, in its own order."""
    reply = {
        "features": [
            {"name": "id", "type": "bigint"},
            {"name": "status", "type": "string"},
        ],
        "preview": {
            "preview": [
                {
                    "values": [
                        {"value0": "status", "value1": "active"},
                        {"value0": "id", "value1": "17"},
                    ]
                },
                {"values": [{"value0": "status", "value1": "closed"}]},
            ]
        },
    }
    _listed(data_source, ("docs", DataSourceData.from_response_json(reply)))
    result = invoke("datasource", "preview", "sf", "docs")
    assert result.exit_code == 0, result.output
    lines = result.output.splitlines()
    assert lines[2].split() == ["17", "active"]
    assert lines[3].split() == ["closed"]
    assert lines[3].index("closed") == lines[0].index("status")


def test_preview_table_keeps_other_columns_in_place_beside_columns_of_one_name(
    data_source,
):
    reply = {
        "features": [
            {"name": "Order Date", "type": "string"},
            {"name": "order_date", "type": "string"},
            {"name": "amount", "type": "string"},
        ],
        "preview": {
            "preview": [
                {
                    "values": [
                        {"value0": "order date", "value1": "A"},
                        {"value0": "order_date", "value1": "B"},
                        {"value0": "amount", "value1": "5"},
                    ]
                },
                {
                    "values": [
                        {"value0": "amount", "value1": "9"},
                        {"value0": "order_date", "value1": "D"},
                    ]
                },
            ]
        },
    }
    _listed(data_source, ("docs", DataSourceData.from_response_json(reply)))
    result = invoke("datasource", "preview", "sf", "docs")
    assert result.exit_code == 0, result.output
    lines = result.output.splitlines()
    assert lines[2].split() == ["A", "B", "5"]
    assert lines[3].index("9") == lines[0].index("amount")


def test_preview_of_an_empty_reply_has_no_rows(data_source):
    _listed(data_source, ("users", None))
    result = invoke("--json", "datasource", "preview", "sf", "users")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"features": [], "rows": []}


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["absent"], "Table 'absent' not found in connector 'sf'"),
        (
            ["absent", "--database", "DB"],
            "Table 'absent' not found in connector 'sf' / database 'DB'",
        ),
    ],
)
def test_preview_of_an_unknown_table_names_it(data_source, args, message):
    _listed(data_source, ("users", None))
    result = invoke("datasource", "preview", "sf", *args)
    assert result.exit_code == 1
    assert message in result.output


def _in_schemas(data_source, *schemas):
    """A table named orders in each of `schemas` of the database proj, each read back as its own rows."""
    listed = _listed(
        data_source,
        *[
            ("orders", DataSourceData.from_response_json(_one_row("v", schema)))
            for schema in schemas
        ],
    )
    for table, schema in zip(listed, schemas, strict=True):
        table.database, table.group = "proj", schema
    return listed


def _one_row(column, value):
    return {
        "features": [{"name": column, "type": "string"}],
        "preview": {"preview": [{"values": [{"value0": column, "value1": value}]}]},
    }


def test_preview_refuses_a_table_name_several_schemas_hold(data_source):
    _in_schemas(data_source, "daily", "archive")
    result = invoke("datasource", "preview", "sf", "orders")
    assert result.exit_code == 1
    assert (
        "Several tables are named 'orders' in connector 'sf': "
        "proj.archive.orders, proj.daily.orders. Choose one with --schema."
    ) in result.output


def test_preview_reads_the_table_of_the_named_schema(data_source):
    _in_schemas(data_source, "daily", "archive")
    result = invoke(
        "--json", "datasource", "preview", "sf", "orders", "--schema", "archive"
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["rows"] == [{"v": "archive"}]


@pytest.fixture
def bigquery_orders(fs, monkeypatch):
    """The same BigQuery table name occurs in two datasets outside the configured project."""
    connector = sc_mod.BigQueryConnector(
        3,
        "warehouse",
        fs.id,
        query_project="sandbox",
        dataset="daily",
        query_table="drafts",
    )
    fs.get_data_source.return_value = DataSource(storage_connector=connector)
    tables = [
        {"database": "billing", "group": dataset, "table": "orders"}
        for dataset in ("daily", "archive")
    ]

    def request(method, path, params=None, **kwargs):
        if method == "GET" and path[-1] == "tables":
            return {"items": [t for t in tables if t["database"] == params["database"]]}
        if method == "GET" and path[-1] == "data":
            selection = {k: params[k] for k in ("database", "group", "table")}
            table = ".".join(selection.values())
            if selection not in tables:
                return {
                    "schemaFetchFailed": True,
                    "schemaFetchLogs": f"Table {table} not found",
                }
            return _one_row("source", table)
        assert (method, path[-1]) == ("POST", "infer-metadata")
        [column] = json.loads(kwargs["data"])["columns"]
        return {"suggestedDescription": column["values"][0], "features": []}

    transport = mock.Mock(_project_id=1)
    transport._send_request.side_effect = request
    monkeypatch.setattr(client, "_get_instance", lambda: transport)
    return transport._send_request


@pytest.mark.parametrize("command", ["preview", "infer-metadata"])
def test_qualified_bigquery_table_overrides_the_saved_selection(
    bigquery_orders, command
):
    result = invoke(
        "--json",
        "datasource",
        command,
        "warehouse",
        "orders",
        "--database",
        "billing",
        "--schema",
        "archive",
    )
    assert result.exit_code == 0, result.output
    reply = json.loads(result.stdout)
    endpoints = [call.args[1][-1] for call in bigquery_orders.call_args_list]
    if command == "preview":
        assert reply["rows"] == [{"source": "billing.archive.orders"}]
        assert endpoints == ["data"]
    else:
        assert reply["suggestedDescription"] == "billing.archive.orders"
        assert endpoints == ["data", "infer-metadata"]


def test_bigquery_requests_a_dataset_when_two_hold_the_requested_name(bigquery_orders):
    result = invoke(
        "datasource", "preview", "warehouse", "orders", "--database", "billing"
    )
    assert result.exit_code == 1
    assert (
        "billing.archive.orders, billing.daily.orders. Choose one with --schema."
        in result.output
    )


def test_qualified_bigquery_patterns_keep_literal_table_semantics(bigquery_orders):
    result = invoke(
        "datasource",
        "preview",
        "warehouse",
        "order*",
        "--database",
        "billing",
        "--schema",
        "archive",
    )
    assert result.exit_code == 1
    assert "Table 'order*' not found" in result.output
    assert [call.args[1][-1] for call in bigquery_orders.call_args_list] == ["tables"]


@pytest.mark.parametrize("command", ["preview", "infer-metadata"])
def test_missing_qualified_bigquery_table_reports_the_connector_error(
    bigquery_orders, command
):
    result = invoke(
        "datasource",
        command,
        "warehouse",
        "absent",
        "--database",
        "billing",
        "--schema",
        "archive",
    )
    assert result.exit_code == 1
    assert "Table billing.archive.absent not found" in result.output
    assert [call.args[1][-1] for call in bigquery_orders.call_args_list] == ["data"]


def _files(data_source, *paths):
    """A file named orders at each of `paths`, as an object store lists it: no database or schema."""
    listed = _listed(
        data_source,
        *[
            ("orders", DataSourceData.from_response_json(_one_row("v", path)))
            for path in paths
        ],
    )
    for table, path in zip(listed, paths, strict=True):
        table.path, table.database, table.group = path, None, None
    return listed


def test_preview_names_the_paths_of_files_that_share_a_name(data_source):
    _files(data_source, "south/orders.csv", "north/orders.csv")
    result = invoke("datasource", "preview", "s3", "orders")
    assert result.exit_code == 1
    assert (
        "Several tables are named 'orders' in connector 's3': "
        "north/orders.csv, south/orders.csv. Name one by its path."
    ) in result.output


def test_preview_and_infer_metadata_read_the_file_at_the_path_given(data_source):
    north, south = _files(data_source, "north/orders.csv", "south/orders.csv")
    result = invoke("--json", "datasource", "preview", "s3", "south/orders.csv")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["rows"] == [{"v": "south/orders.csv"}]
    invoke("datasource", "infer-metadata", "s3", "south/orders.csv")
    # The SDK takes the rows the backend nests, each with a cell per feature.
    preview = south.infer_metadata.call_args.kwargs["preview_data"]
    assert preview.preview == [
        {"values": [{"value0": "v", "value1": "south/orders.csv"}]}
    ]
    north.infer_metadata.assert_not_called()


def test_infer_metadata_reads_the_table_of_the_named_schema(data_source):
    daily, archive = _in_schemas(data_source, "daily", "archive")
    invoke("datasource", "infer-metadata", "sf", "orders", "--schema", "archive")
    archive.infer_metadata.assert_called_once()
    daily.infer_metadata.assert_not_called()


@pytest.mark.parametrize(
    "first",
    [
        [
            {"value0": "order date", "value1": "A"},
            {"value0": "order_date", "value1": "B"},
        ],
        # A document store's row holds only its own fields.
        [{"value0": "id", "value1": "1"}],
    ],
    ids=["first-row", "later-row"],
)
def test_preview_json_refuses_columns_that_read_as_one_name(data_source, first):
    """Rows key a value by the SDK's feature name, so the second column would hide the first."""
    reply = {
        "features": [
            {"name": "id", "type": "string"},
            {"name": "Order Date", "type": "string"},
            {"name": "order_date", "type": "string"},
        ],
        "preview": {
            "preview": [
                {"values": first},
                {
                    "values": [
                        {"value0": "order date", "value1": "C"},
                        {"value0": "order_date", "value1": "D"},
                    ]
                },
            ]
        },
    }
    _listed(data_source, ("orders", DataSourceData.from_response_json(reply)))
    result = invoke("--json", "datasource", "preview", "sf", "orders")
    assert result.exit_code == 1
    assert (
        "Columns 'order date' and 'order_date' have the same name in JSON rows"
    ) in result.output


def test_preview_json_refuses_columns_whose_names_differ_only_by_case(data_source):
    """The backend lowercases both names in the rows, so a row holds two cells of one name."""
    reply = {
        "features": [{"name": "ID", "type": "int"}, {"name": "id", "type": "int"}],
        "preview": {
            "preview": [
                {
                    "values": [
                        {"value0": "id", "value1": "1"},
                        {"value0": "id", "value1": "2"},
                    ]
                }
            ]
        },
    }
    _listed(data_source, ("orders", DataSourceData.from_response_json(reply)))
    result = invoke("--json", "datasource", "preview", "sf", "orders")
    assert result.exit_code == 1
    assert "Columns 'id' and 'id' have the same name in JSON rows" in result.output
    table = invoke("datasource", "preview", "sf", "orders")
    assert table.exit_code == 0, table.output
    assert table.stdout.split()[-2:] == ["1", "2"]


# Two documents, each with one of two fields whose names read as one feature name.
SPARSE_CLASH = {
    "features": [
        {"name": "customer id", "type": "string"},
        {"name": "customer_id", "type": "string"},
    ],
    "preview": {
        "preview": [
            {"values": [{"value0": "customer id", "value1": "A"}]},
            {"values": [{"value0": "customer_id", "value1": "B"}]},
        ]
    },
}


def test_preview_json_refuses_columns_of_one_name_in_different_rows(data_source):
    _listed(data_source, ("docs", DataSourceData.from_response_json(SPARSE_CLASH)))
    result = invoke("--json", "datasource", "preview", "sf", "docs")
    assert result.exit_code == 1
    assert (
        "Columns 'customer id' and 'customer_id' have the same name in JSON rows"
    ) in result.output


def test_preview_table_shows_no_cell_it_cannot_place_under_its_column(data_source):
    """Either feature could be the one a document's field is of."""
    _listed(data_source, ("docs", DataSourceData.from_response_json(SPARSE_CLASH)))
    result = invoke("datasource", "preview", "sf", "docs")
    assert result.exit_code == 0, result.output
    assert "A" not in result.stdout.split() and "B" not in result.stdout.split()
    assert (
        "Columns 'customer id' and 'customer_id' have one feature name; "
        "a row that holds only some of them shows none."
    ) in " ".join(result.stderr.split())


@pytest.mark.parametrize(
    ("failing", "message"),
    [
        ("get_tables", "Could not list tables: denied"),
        ("get_data", "Preview failed: denied"),
    ],
)
def test_preview_reports_failures(data_source, failing, message):
    (users,) = _listed(data_source, ("users", None))
    target = data_source if failing == "get_tables" else users
    getattr(target, failing).side_effect = RuntimeError("denied")
    result = invoke("datasource", "preview", "sf", "users")
    assert result.exit_code == 1
    assert message in result.output


# region infer-metadata


def _table_with(inferred=None, error=None):
    table = mock.create_autospec(DataSource, instance=True)
    table.table = "users"
    if error:
        table.infer_metadata.side_effect = error
    else:
        table.infer_metadata.return_value = inferred
    return table


def test_infer_metadata_reports_a_failed_listing(data_source):
    data_source.get_tables.side_effect = RuntimeError("timeout")
    result = invoke("datasource", "infer-metadata", "sf", "users")
    assert result.exit_code == 1
    assert "Could not list tables: timeout" in result.output


def test_infer_metadata_names_the_database_of_a_missing_table(data_source):
    data_source.get_tables.return_value = None
    result = invoke("datasource", "infer-metadata", "sf", "users", "--database", "DB")
    assert result.exit_code == 1
    assert "Table 'users' not found in connector 'sf' / database 'DB'" in result.output


def test_infer_metadata_reports_a_failed_inference(data_source):
    data_source.get_tables.return_value = [_table_with(error=RuntimeError("llm down"))]
    result = invoke("datasource", "infer-metadata", "sf", "users")
    assert result.exit_code == 1
    assert "Infer metadata failed: llm down" in result.output


def test_infer_metadata_json_prints_the_suggestion(data_source):
    inferred = InferredMetadata(
        features=[{"original_name": "ID", "new_name": "id", "type": "bigint"}],
        suggested_event_time="ts",
    )
    data_source.get_tables.return_value = [_table_with(inferred)]
    result = invoke("--json", "datasource", "infer-metadata", "sf", "users")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == inferred.to_dict()


@pytest.mark.parametrize(
    ("inferred", "lines"),
    [
        (
            InferredMetadata(suggested_event_time="ts"),
            ["Suggested event time: ts"],
        ),
        (InferredMetadata(), []),
    ],
)
def test_infer_metadata_prints_only_the_suggestions_made(data_source, inferred, lines):
    data_source.get_tables.return_value = [_table_with(inferred)]
    result = invoke("datasource", "infer-metadata", "sf", "users")
    assert result.exit_code == 0, result.output
    suggestions = [
        line for line in result.output.splitlines() if line.startswith("Suggested")
    ]
    assert suggestions == lines


def test_infer_metadata_disabled_platform_intelligence_is_one_line(data_source):
    error = PlatformIntelligenceException(
        PlatformIntelligenceException.NOT_CONFIGURED, "not enabled here"
    )
    data_source.get_tables.return_value = [_table_with(error=error)]
    result = invoke("datasource", "infer-metadata", "sf", "users")
    assert result.exit_code == 1
    assert "not enabled here" in result.output


# region Gmail and Outlook


def test_sync_of_gmail_passes_the_query_and_labels(data_source):
    sc = _connector(data_source, sc_mod.GmailConnector)
    data_source.sync.return_value = mock.Mock(spec=["name"])
    data_source.sync.return_value.name = "mail_gmail_sync"
    result = invoke(
        "datasource",
        "sync",
        "mail",
        "--query",
        "from:boss",
        "--label",
        "INBOX",
        "--strategy",
        "full_load",
        "--schedule",
        "daily",
    )
    assert result.exit_code == 0, result.output
    assert sc is data_source.storage_connector
    kwargs = data_source.sync.call_args.kwargs
    assert kwargs["query"] == "from:boss"
    assert kwargs["labels"] == ["INBOX"]
    assert kwargs["loading_strategy"] == "FULL_LOAD"
    assert (
        "Sync job mail_gmail_sync saved and running, scheduled daily" in result.output
    )


def test_sync_json_reports_the_job(data_source):
    _connector(data_source, sc_mod.GmailConnector)
    data_source.sync.return_value = mock.Mock(spec=["name"])
    data_source.sync.return_value.name = "j"
    result = invoke("--json", "datasource", "sync", "mail", "--no-start")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"job": "j", "started": False, "schedule": None}


def test_sync_without_start_or_schedule_only_saves(data_source):
    _connector(data_source, sc_mod.GmailConnector)
    data_source.sync.return_value = mock.Mock(spec=["name"])
    data_source.sync.return_value.name = "j"
    result = invoke("datasource", "sync", "mail", "--no-start")
    assert result.exit_code == 0, result.output
    assert "Sync job j saved" in result.output
    assert "running" not in result.output


def test_sync_reports_a_failed_setup(data_source):
    _connector(data_source, sc_mod.GmailConnector)
    data_source.sync.side_effect = RuntimeError("no environment")
    result = invoke("datasource", "sync", "mail")
    assert result.exit_code == 1
    assert "Could not set up the sync job: no environment" in result.output


def test_labels_json_prints_the_mapping(data_source):
    sc = _connector(data_source, sc_mod.GmailConnector)
    sc.get_labels.return_value = {"INBOX": "Inbox"}
    result = invoke("--json", "datasource", "labels", "mail")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"INBOX": "Inbox"}


@pytest.mark.parametrize(
    ("command", "kinds"),
    [("labels", "Gmail or Outlook"), ("sync-jobs", "Gmail, Outlook or Confluence")],
)
def test_mail_commands_refuse_another_type_of_data_source(data_source, command, kinds):
    _connector(data_source, sc_mod.S3Connector)
    result = invoke("datasource", command, "s3_src")
    assert result.exit_code == 1
    assert f"s3_src is not a {kinds} data source" in result.output


@pytest.mark.parametrize(
    ("command", "method", "message"),
    [
        ("labels", "get_labels", "Could not list labels: 401"),
        ("sync-jobs", "list_sync_jobs", "Could not list sync jobs: 401"),
    ],
)
def test_mail_commands_report_failures(data_source, command, method, message):
    sc = _connector(data_source, sc_mod.GmailConnector)
    getattr(sc, method).side_effect = RuntimeError("401")
    result = invoke("datasource", command, "mail")
    assert result.exit_code == 1
    assert message in result.output


_SYNC_JOB = sc_mod.MailSyncJobConfig(
    "mail_gmail_sync",
    "mail_gmails",
    "Resources/gmail/mail_gmails",
    loading_strategy="INCREMENTAL_TIMESTAMP",
)


def test_sync_jobs_lists_the_jobs(data_source):
    sc = _connector(data_source, sc_mod.OutlookConnector)
    sc.list_sync_jobs.return_value = [_SYNC_JOB]
    result = invoke("datasource", "sync-jobs", "mail")
    assert result.exit_code == 0, result.output
    assert "mail_gmail_sync" in result.stdout
    assert "Resources/gmail/mail_gmails" in result.stdout


def test_sync_jobs_lists_the_jobs_as_json(data_source):
    sc = _connector(data_source, sc_mod.OutlookConnector)
    sc.list_sync_jobs.return_value = [_SYNC_JOB]
    result = invoke("--json", "datasource", "sync-jobs", "mail")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [
        {
            "job": "mail_gmail_sync",
            "featureGroup": "mail_gmails",
            "attachments": "Resources/gmail/mail_gmails",
            "strategy": "INCREMENTAL_TIMESTAMP",
        }
    ]


# region Files ingestion


@pytest.mark.parametrize(
    ("found", "message"),
    [
        (RuntimeError("gone"), "Data source 's' not found: gone"),
        (None, "Data source 's' not found."),
    ],
)
@pytest.mark.parametrize("command", ["files-jobs", "sharepoint drives"])
def test_a_missing_data_source_is_reported(fs, data_source, found, message, command):
    if isinstance(found, Exception):
        fs.get_data_source.side_effect = found
    else:
        data_source.storage_connector = None
    result = invoke("datasource", *command.split(), "s")
    assert result.exit_code == 1
    assert message in result.output


def test_files_jobs_json_lists_each_job(data_source):
    sc = _connector(data_source, sc_mod.S3Connector, "S3")
    sc.get_files_ingestion_jobs.return_value = [
        FilesIngestionJob(None, "docs", name="docs_job", prefix="h/")
    ]
    result = invoke("--json", "datasource", "files-jobs", "s3_src")
    assert result.exit_code == 0, result.output
    (job,) = json.loads(result.stdout)
    assert job["job"] == "docs_job"
    assert job["prefix"] == "h/"
    assert "executionId" not in job


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--index-name", " "], "--index-name must not be empty."),
        (["--max-file-size-mb", "-1"], "--max-file-size-mb must be 0 or more."),
    ],
)
def test_ingest_files_refuses_bad_values(data_source, args, message):
    sc = _connector(data_source, sc_mod.S3Connector, "S3")
    result = invoke("datasource", "ingest-files", "s3_src", "--dataset", "docs", *args)
    assert result.exit_code == 1
    assert message in result.output
    sc.ingest_files.assert_not_called()


# region SharePoint


@pytest.fixture
def sharepoint(data_source):
    sc = _connector(data_source, sc_mod.SharePointConnector, "SHAREPOINT")
    sc.script_path = None
    return sc


def _sync(monkeypatch, **methods):
    sync = SharePointSync(
        id=5,
        dataset_name="sharepoint",
        drive_name="Documents",
        folder_path="Reports",
        state="IDLE",
        files_total=3,
        bytes_total=30,
    )
    for name, value in methods.items():
        monkeypatch.setattr(sync, name, mock.Mock(return_value=value))
    return sync


def test_sync_of_an_unknown_id_is_reported(sharepoint):
    sharepoint.get_sync.side_effect = RuntimeError("404")
    result = invoke("datasource", "sharepoint", "sync", "status", "n", "9")
    assert result.exit_code == 1
    assert "Sync 9 of 'n': 404" in result.output


def test_sync_list_json_prints_each_sync(sharepoint, monkeypatch):
    sharepoint.get_syncs.return_value = [_sync(monkeypatch)]
    result = invoke("--json", "datasource", "sharepoint", "sync", "list", "n")
    assert result.exit_code == 0, result.output
    (sync,) = json.loads(result.stdout)
    assert sync["id"] == 5
    assert sync["datasetName"] == "sharepoint"


def test_sync_status_json_prints_the_status(sharepoint, monkeypatch):
    sharepoint.get_sync.return_value = _sync(
        monkeypatch, status={"state": "RUNNING", "files": 2}
    )
    result = invoke("--json", "datasource", "sharepoint", "sync", "status", "n", "5")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"state": "RUNNING", "files": 2}


def test_copy_json_prints_the_new_sync(sharepoint, monkeypatch):
    sharepoint.copy_folder.return_value = _sync(monkeypatch)
    result = invoke("--json", "datasource", "sharepoint", "copy", "n", "--drive", "b!1")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["id"] == 5


@pytest.mark.parametrize(
    ("returned", "expected"), [(None, None), ({"executionId": 3}, {"executionId": 3})]
)
def test_sync_action_json_passes_a_plain_result_through(
    sharepoint, monkeypatch, returned, expected
):
    sharepoint.get_sync.return_value = _sync(monkeypatch, run=returned)
    result = invoke("--json", "datasource", "sharepoint", "sync", "run", "n", "5")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == expected


def test_sync_action_json_prints_a_returned_sync(sharepoint, monkeypatch):
    sync = _sync(monkeypatch)
    monkeypatch.setattr(sync, "pause", mock.Mock(return_value=sync))
    sharepoint.get_sync.return_value = sync
    result = invoke("--json", "datasource", "sharepoint", "sync", "pause", "n", "5")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["id"] == 5


def test_a_click_error_inside_an_sdk_call_is_shown_as_it_is(sharepoint):
    sharepoint.list_drives.side_effect = ds.click.ClickException("token expired")
    result = invoke("datasource", "sharepoint", "drives", "n")
    assert result.exit_code == 1
    assert result.output == "Error: token expired\n"


@pytest.mark.parametrize(("stdin", "reset"), [("y\n", True), ("n\n", False)])
def test_reset_script_asks_first(sharepoint, stdin, reset):
    result = invoke("datasource", "sharepoint", "reset-script", "n", input=stdin)
    assert "Overwrite the sync script, discarding its edits?" in result.output
    assert sharepoint.reset_script.called is reset
    assert (result.exit_code == 0) is reset


# region create and test


def test_create_reports_a_failed_request(fs, send):
    send.side_effect = RuntimeError("name taken")
    result = invoke("datasource", "create", "s3", "src", "--bucket", "b")
    assert result.exit_code == 1
    assert "Create failed: name taken" in result.output


def test_create_posts_the_body(fs, send):
    send.return_value = {"name": "src"}
    result = invoke("datasource", "create", "s3", "src", "--bucket", "b")
    assert result.exit_code == 0, result.output
    method, path = send.call_args.args
    assert (method, path) == ("POST", ["featurestores", 67, "storageconnectors"])
    assert send.call_args.kwargs["json_body"]["bucket"] == "b"
    assert "Created connector src" in result.output


@pytest.mark.parametrize(
    ("response", "exit_code", "message"),
    [
        (RuntimeError("unreachable"), 1, "Connection test failed: unreachable"),
        ("not a dict", 1, "Connection test failed: no output"),
        ({"statusCode": 200}, 0, "Connection to src works\n"),
    ],
)
def test_test_connection_outcomes(fs, send, response, exit_code, message):
    set_outcome(send, response)
    result = invoke(
        *["datasource", "create", "elasticsearch", "src"],
        *["--host", "h", "--api-key", "k", "--test"],
    )
    assert result.exit_code == exit_code, result.output
    assert message in result.output


# The types whose connection the backend tests; it refuses the others as not yet supported.
TESTABLE = {
    "confluence",
    "elasticsearch",
    "gmail",
    "google-drive",
    "hopsworks",
    "outlook",
    "sftp",
    "sharepoint",
    "sql",
    "unity-catalog",
}


@pytest.mark.parametrize("command", sorted(ds._SPECS))
def test_only_types_the_backend_can_test_offer_test(command):
    result = invoke("datasource", "create", command, "--help")
    assert result.exit_code == 0, result.output
    assert ("--test" in result.output) is (command in TESTABLE)


def test_jdbc_sends_user_and_password_as_arguments(fs, send):
    result = invoke(
        "datasource",
        "create",
        "jdbc",
        "db",
        "--url",
        "jdbc:mysql://h/db",
        "--user",
        "u",
        "--password",
        "-",
        input="pw\n",
    )
    assert result.exit_code == 0, result.output
    assert send.call_args.kwargs["json_body"]["arguments"] == [
        {"name": "user", "value": "u"},
        {"name": "password", "value": "pw"},
    ]


def test_an_empty_stdin_secret_is_refused(fs, send):
    result = invoke(
        "datasource",
        "create",
        "jdbc",
        "db",
        "--url",
        "u",
        "--password",
        "-",
        input="\n",
    )
    assert result.exit_code == 2
    assert "stdin was empty" in result.output
    send.assert_not_called()


def test_snowflake_sends_the_role_when_given(fs, send):
    result = invoke(
        "datasource",
        "create",
        "snowflake",
        "sf",
        "--url",
        "u",
        "--user",
        "u",
        "--password",
        "p",
        "--database",
        "d",
        "--schema",
        "s",
        "--warehouse",
        "w",
        "--role",
        "analyst",
    )
    assert result.exit_code == 0, result.output
    assert send.call_args.kwargs["json_body"]["role"] == "analyst"


SNOWFLAKE_CREATE = (
    "datasource",
    "create",
    "snowflake",
    "sf",
    "--url",
    "u",
    "--user",
    "u",
    "--database",
    "db",
    "--schema",
    "sc",
    "--warehouse",
    "w",
)


@pytest.mark.parametrize("encrypted", [False, True])
def test_snowflake_key_pair_is_sent_without_a_password(
    fs, send, monkeypatch, encrypted
):
    key = "-----BEGIN PRIVATE KEY-----\nfixture\n-----END PRIVATE KEY-----\n"
    if encrypted:
        monkeypatch.setenv("HOPSWORKS_DS_SNOWFLAKE_PASSPHRASE", "fixture-passphrase")
    result = invoke(*SNOWFLAKE_CREATE, "--private-key", "-", input=key)
    assert result.exit_code == 0, result.output
    body = send.call_args.kwargs["json_body"]
    assert body["privateKey"] == key
    assert "password" not in body
    assert body.get("passphrase") == ("fixture-passphrase" if encrypted else None)
    assert "fixture" not in result.output


@pytest.mark.parametrize(
    "options",
    [(), ("--password", "pw", "--private-key", "pem"), ("--passphrase", "secret")],
)
def test_snowflake_requires_one_authentication_mode(fs, send, options):
    result = invoke(*SNOWFLAKE_CREATE, *options)
    assert result.exit_code == 2
    send.assert_not_called()


@pytest.mark.parametrize("flags", [(), ("--json",)], ids=["text", "json"])
def test_snowflake_creation_failure_hides_the_key_pair(fs, send, monkeypatch, flags):
    monkeypatch.setenv("HOPSWORKS_DS_SNOWFLAKE_PRIVATE_KEY", "sensitive-pem")
    monkeypatch.setenv("HOPSWORKS_DS_SNOWFLAKE_PASSPHRASE", "sensitive-passphrase")
    send.side_effect = rest_error(
        400, {"usrMsg": "request failed with sensitive-pem and sensitive-passphrase"}
    )
    result = invoke(*flags, *SNOWFLAKE_CREATE)
    assert result.exit_code == 1
    assert "Snowflake connector creation failed" in result.output
    assert "sensitive" not in result.stdout
    assert "sensitive" not in result.stderr


def test_kafka_sasl_ssl_takes_the_ssl_stores_as_optional(fs, send):
    result = invoke(
        "datasource",
        "create",
        "kafka",
        "k",
        "--bootstrap-servers",
        "b:9093",
        "--security-protocol",
        "SASL_SSL",
    )
    assert result.exit_code == 0, result.output
    assert send.call_args.kwargs["json_body"]["securityProtocol"] == "SASL_SSL"


def test_elasticsearch_with_an_api_key_uses_api_key_auth(fs, send):
    result = invoke(
        "datasource", "create", "elasticsearch", "es", "--host", "h", "--api-key", "k"
    )
    assert result.exit_code == 0, result.output
    assert send.call_args.kwargs["json_body"]["apiKey"] == "k"


# region Google Drive key upload


_SA_KEY = {"client_email": "sa@p.iam.gserviceaccount.com", "private_key": "k"}


def test_a_failed_key_upload_removes_what_it_created(mock_project, fs, send, tmp_path):
    key = tmp_path / "sa.json"
    key.write_text(json.dumps(_SA_KEY))
    datasets = mock_project.get_dataset_api.return_value
    datasets.exists.return_value = False
    datasets.upload.side_effect = RuntimeError("quota")
    datasets.remove.side_effect = RuntimeError("busy")
    result = invoke(
        "datasource",
        "create",
        "google-drive",
        "gd",
        "--key-file",
        str(key),
        "--folder-id",
        "abc",
    )
    assert result.exit_code == 1
    assert "Key upload failed: quota" in result.output
    datasets.remove.assert_called_once_with("Resources/datasources/gd")
    assert (
        "Could not remove the uploaded Resources/datasources/gd: busy" in result.output
    )
    send.assert_not_called()


def test_preview_uses_the_connectors_saved_selection(data_source):
    preview = mock.Mock()
    preview.to_dict.return_value = PREVIEW
    data_source.get_data.return_value = preview
    result = invoke("--json", "datasource", "preview", "sf")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == PREVIEW
    assert str(preview) in invoke("datasource", "preview", "sf").stdout
    data_source.get_tables.assert_not_called()

    data_source.get_data.side_effect = ValueError("no table configured")
    result = invoke("datasource", "preview", "sf")
    assert result.exit_code == 1
    assert "no table configured" in result.output
