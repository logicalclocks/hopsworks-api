"""``hops datasource rows``: a table's row estimate from the source's own statistics.

The metadata answers are recorded catalog rows served by a real local HTTP
server to the real REST client. The busy case is a server that accepts the
connection and never answers, so the real ``requests`` timeout fires.
"""

from __future__ import annotations

import json
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

import pytest
import requests
from click.testing import CliRunner
from hopsworks.cli import output
from hopsworks.cli.commands import datasource as ds
from hopsworks.cli.main import cli
from hopsworks_common import client
from hopsworks_common.client import auth
from hopsworks_common.client.base import Client
from hsfs import storage_connector as sc_module


# The backend returns the catalog row of the source, one row per table.
_ANSWERS = {
    "BIGQUERY": ({"row_count": "1200"}, 1200, "row_count"),
    "REDSHIFT": ({"tbl_rows": "88"}, 88, "tbl_rows"),
    "SNOWFLAKE": ({"ROW_COUNT": "60000"}, 60000, "ROW_COUNT"),
    "ORACLE": ({"NUM_ROWS": "5"}, 5, "NUM_ROWS"),
    "POSTGRESQL": (
        {
            "n_live_tup": "60000",
            "last_analyze": None,
            "last_autoanalyze": "2026-11-05T13:25:43.634891Z",
        },
        60000,
        "n_live_tup",
    ),
    "CLICKHOUSE": ({"total_rows": "7000000"}, 7000000, "total_rows"),
    "MYSQL": ({"TABLE_ROWS": "42"}, 42, "TABLE_ROWS"),
}


def _connector(source_type: str) -> sc_module.StorageConnector:
    if source_type == "BIGQUERY":
        return sc_module.BigQueryConnector(id=1, name="src", featurestore_id=67)
    if source_type == "REDSHIFT":
        return sc_module.RedshiftConnector(id=1, name="src", featurestore_id=67)
    if source_type == "SNOWFLAKE":
        return sc_module.SnowflakeConnector(id=1, name="src", featurestore_id=67)
    if source_type == "S3":
        return sc_module.S3Connector(id=1, name="src", featurestore_id=67)
    return sc_module.SqlConnector(
        id=1, name="src", featurestore_id=67, database_type=source_type
    )


class _Server:
    """A local server for the data source metadata endpoint."""

    def __init__(self, answers: dict[str, object]):
        self.answers = answers
        self.queries: list[dict[str, list[str]]] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                from urllib.parse import parse_qs, urlparse

                url = urlparse(self.path)
                query = parse_qs(url.query)
                outer.queries.append(query)
                body = json.dumps(outer.answers.get(query["table"][0], [])).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.httpd.server_address[1]
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


class _Silent:
    """A server that accepts connections and never answers."""

    def __init__(self):
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(8)
        self.port = self.sock.getsockname()[1]
        self.accepted: list[socket.socket] = []
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            self.accepted.append(conn)

    def close(self):
        self.sock.close()
        for conn in self.accepted:
            conn.close()


def _install_client(port: int):
    rest = Client.__new__(Client)
    rest._base_url = f"http://127.0.0.1:{port}"
    rest._auth = auth.ApiKeyAuth("test")
    rest._session = requests.session()
    rest._verify = False
    rest._connected = True
    rest._project_id = 119
    client._client = rest
    return rest


@pytest.fixture
def source(mock_project):
    """Wire ``fs.get_data_source`` to a connector of the given type."""

    def wire(source_type: str):
        fs = mock_project.get_feature_store.return_value
        data_source = mock.MagicMock()
        data_source.storage_connector = _connector(source_type)
        fs.get_data_source.return_value = data_source

    yield wire
    client._client = None


@pytest.fixture
def server():
    started: list = []

    def start(answers):
        srv = _Server(answers)
        started.append(srv)
        _install_client(srv.port)
        return srv

    yield start
    for srv in started:
        srv.close()


@pytest.fixture(autouse=True)
def _json_off():
    yield
    output.set_json_mode(False)


def _run(*args: str):
    return CliRunner().invoke(cli, ["datasource", "rows", *args])


@pytest.mark.parametrize("source_type", sorted(_ANSWERS))
def test_rows_field_per_source_type(source, server, source_type):
    entry, rows, field = _ANSWERS[source_type]
    source(source_type)
    server({"t": [entry]})
    result = _run("src", "t")
    assert result.exit_code == 0, result.output
    assert result.output.startswith(f"t: about {rows} rows ({field} from")


def test_rows_field_is_case_insensitive(source, server):
    source("SNOWFLAKE")
    server({"t": [{"row_count": "9"}]})
    result = _run("src", "t")
    assert "t: about 9 rows" in result.output


@pytest.mark.parametrize("kind", ["snowflake", "Snowflake", "SNOWFLAKE"])
def test_source_type_is_case_insensitive(kind):
    assert ds._source_type(mock.Mock(type=kind)) == "SNOWFLAKE"


def test_rows_postgres_reports_when_analyzed(source, server):
    source("POSTGRESQL")
    server({"t": [_ANSWERS["POSTGRESQL"][0]]})
    result = _run("src", "t")
    assert "as of 2026-11-05T13:25:43.634891Z" in result.output


def test_rows_postgres_never_analyzed_is_unknown(source, server):
    source("POSTGRESQL")
    server({"t": [{"n_live_tup": "0", "last_analyze": None, "last_autoanalyze": ""}]})
    result = _run("src", "t")
    assert result.exit_code == 0, result.output
    assert result.output == "t: row count unknown\n"


def test_rows_missing_field_is_unknown(source, server):
    source("ORACLE")
    server({"t": [{"OTHER": "1"}]})
    result = _run("src", "t")
    assert result.exit_code == 0, result.output
    assert result.output == "t: row count unknown\n"


@pytest.mark.parametrize("value", ["", "12.5", "many", None])
def test_rows_non_integer_is_unknown(source, server, value):
    source("SNOWFLAKE")
    server({"t": [{"ROW_COUNT": value}]})
    result = _run("src", "t")
    assert result.exit_code == 0, result.output
    assert result.output == "t: row count unknown\n"


def test_rows_not_found_exits_non_zero(source, server):
    source("POSTGRESQL")
    server({})
    result = _run("src", "nope")
    assert result.exit_code == 1
    assert "nope: not found in src" in result.output


def test_rows_source_type_not_in_table_is_unknown_and_names_type(source, server):
    source("S3")
    srv = server({})
    result = _run("src", "t")
    assert result.exit_code == 0, result.output
    assert "t: row count unknown (source type S3" in result.output
    assert srv.queries == []


def test_rows_one_call_per_table_and_database_and_schema(source, server):
    source("POSTGRESQL")
    srv = server({"orders": [_ANSWERS["POSTGRESQL"][0]], "users": []})
    result = _run("src", "public.orders", "users", "--database", "shop")
    assert result.exit_code == 1
    assert [q["table"] for q in srv.queries] == [["orders"], ["users"]]
    assert srv.queries[0]["group"] == ["public"]
    assert "group" not in srv.queries[1]
    assert srv.queries[0]["database"] == ["shop"]
    assert "public.orders: about 60000 rows" in result.output
    assert "users: not found in src" in result.output


def test_rows_caps_tables_before_any_call(source, server):
    source("POSTGRESQL")
    srv = server({})
    result = _run("src", *[f"t{i}" for i in range(6)])
    assert result.exit_code == 2
    assert "At most 5 tables" in result.output
    assert srv.queries == []


def test_rows_five_tables_are_allowed(source, server):
    source("ORACLE")
    answers = {f"t{i}": [{"NUM_ROWS": str(i)}] for i in range(5)}
    srv = server(answers)
    result = _run("src", *answers)
    assert result.exit_code == 0, result.output
    assert len(srv.queries) == 5


def test_rows_json_one_table(source, server):
    source("POSTGRESQL")
    server({"t": [_ANSWERS["POSTGRESQL"][0]]})
    result = CliRunner().invoke(cli, ["--json", "datasource", "rows", "src", "t"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == {
        "table": "t",
        "rows": 60000,
        "field": "n_live_tup",
        "source_type": "POSTGRESQL",
    }


def test_rows_json_unknown_is_null(source, server):
    source("S3")
    server({})
    result = CliRunner().invoke(cli, ["--json", "datasource", "rows", "src", "t"])
    assert json.loads(result.output) == {
        "table": "t",
        "rows": None,
        "field": None,
        "source_type": "S3",
    }


def test_rows_json_several_tables_is_a_list(source, server):
    source("ORACLE")
    server({"a": [{"NUM_ROWS": "1"}], "b": [{"NUM_ROWS": "2"}]})
    result = CliRunner().invoke(cli, ["--json", "datasource", "rows", "src", "a", "b"])
    assert [r["rows"] for r in json.loads(result.output)] == [1, 2]


def test_rows_timeout_is_busy_and_exits_non_zero(source, monkeypatch):
    monkeypatch.setattr(ds, "_ROWS_TIMEOUT_SECONDS", 0.5)
    source("POSTGRESQL")
    silent = _Silent()
    try:
        _install_client(silent.port)
        result = _run("src", "slow", "other")
    finally:
        silent.close()
    assert result.exit_code == 1
    assert result.output == (
        "slow: row count unknown (Flight busy)\nother: not read (Flight busy)\n"
    )
    assert len(silent.accepted) == 1


def test_rows_timeout_json_lists_every_table(source, monkeypatch):
    monkeypatch.setattr(ds, "_ROWS_TIMEOUT_SECONDS", 0.5)
    source("POSTGRESQL")
    silent = _Silent()
    try:
        _install_client(silent.port)
        result = CliRunner().invoke(
            cli, ["--json", "datasource", "rows", "src", "slow", "other"]
        )
    finally:
        silent.close()
    assert result.exit_code == 1
    assert [(r["table"], r["rows"]) for r in json.loads(result.output)] == [
        ("slow", None),
        ("other", None),
    ]
    assert len(silent.accepted) == 1


def test_rows_timeout_default_is_twenty_seconds():
    assert ds._ROWS_TIMEOUT_SECONDS == 20
