"""CliRunner tests for the ``hops trino`` commands, with a fake DBAPI connection."""

from __future__ import annotations

import json
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.commands import trino
from hopsworks.cli.main import cli
from hopsworks_common.core.trino_api import TrinoApi
from trino.exceptions import Http503Error, TrinoUserError


class _Cursor:
    """A DBAPI cursor that serves one result set in fetchmany pages."""

    def __init__(self, description, rows, rowcount=-1):
        self.description = description
        self._rows = list(rows)
        self.rowcount = rowcount
        self.executed = []

    def execute(self, sql):
        self.executed.append(sql)

    def fetchmany(self, size):
        page, self._rows = self._rows[:size], self._rows[size:]
        return page


@pytest.fixture
def trino_api(mock_project):
    api = mock.Mock(spec=TrinoApi)
    mock_project.get_trino_api.return_value = api
    return api


def _serve(trino_api, description=(("n",),), rows=(), rowcount=-1):
    cursor = _Cursor(description and list(description), rows, rowcount)
    trino_api.connect.return_value.cursor.return_value = cursor
    return cursor


def test_query_renders_a_table_and_closes_the_connection(trino_api):
    cursor = _serve(trino_api, (("name",), ("size",)), [("a", None), ("b", 2)])
    result = CliRunner().invoke(cli, ["trino", "query", "select 1;"])
    assert result.exit_code == 0, result.output
    assert cursor.executed == ["select 1"]
    assert "NAME" in result.output
    assert "SIZE" in result.output
    assert "b" in result.output
    trino_api.connect.return_value.close.assert_called_once()


@pytest.mark.parametrize(
    ("verify_args", "verify"), [([], True), (["--no-verify"], False)]
)
def test_query_verifies_tls_unless_told_not_to(trino_api, verify_args, verify):
    _serve(trino_api)
    result = CliRunner().invoke(cli, [*verify_args, "trino", "query", "select 1"])
    assert result.exit_code == 0, result.output
    assert trino_api.connect.call_args.kwargs["verify"] is verify


@pytest.mark.parametrize(
    ("bundle", "verify_args", "verify"),
    [
        (None, [], "/cluster/ca.pem"),
        ("/enterprise/ca.pem", [], "/enterprise/ca.pem"),
        ("/enterprise/ca.pem", ["--no-verify"], False),
    ],
    ids=["cluster-ca", "requests-ca-bundle", "no-verify"],
)
def test_query_verifies_with_requests_ca_bundle_unless_told_not_to(
    trino_api, monkeypatch, bundle, verify_args, verify
):
    """Requests lets the variable replace a session's verify, and the Trino client sets only that."""
    monkeypatch.delenv("CURL_CA_BUNDLE", raising=False)
    if bundle is None:
        monkeypatch.delenv("REQUESTS_CA_BUNDLE", raising=False)
    else:
        monkeypatch.setenv("REQUESTS_CA_BUNDLE", bundle)
    trino_api._get_ca_chain_path.side_effect = lambda given: (
        "/cluster/ca.pem" if given is True else given
    )
    _serve(trino_api)
    result = CliRunner().invoke(cli, [*verify_args, "trino", "query", "select 1"])
    assert result.exit_code == 0, result.output
    http = trino_api.connect.call_args.kwargs["http_session"]
    sent = http.merge_environment_settings(
        "https://trino.invalid", {}, None, None, None
    )
    assert sent["verify"] == verify


def test_query_reads_sql_from_a_file(trino_api, tmp_path):
    cursor = _serve(trino_api)
    sql_file = tmp_path / "q.sql"
    sql_file.write_text("select 2\n")
    result = CliRunner().invoke(cli, ["trino", "query", "-f", str(sql_file)])
    assert result.exit_code == 0, result.output
    assert cursor.executed == ["select 2"]


def test_query_reads_sql_from_stdin(trino_api):
    cursor = _serve(trino_api)
    result = CliRunner().invoke(cli, ["trino", "sql", "-i"], input="select 3;\n")
    assert result.exit_code == 0, result.output
    assert cursor.executed == ["select 3"]


@pytest.mark.parametrize(
    "sql",
    [
        "-- cities by size\nselect 1",
        "--cities\nselect 1",
        "--limit is not set\nselect 1",
        "--a=b\nselect 1",
    ],
)
@pytest.mark.parametrize("command", [["sql"], ["trino", "query"]])
def test_query_takes_sql_that_begins_with_a_comment(trino_api, command, sql):
    cursor = _serve(trino_api)
    result = CliRunner().invoke(cli, [*command, "--limit", "5", sql, "--schema=a b"])
    assert result.exit_code == 0, result.output
    assert cursor.executed == [sql]
    assert trino_api.connect.call_args.kwargs["schema"] == "a b"


@pytest.mark.parametrize(
    "args",
    [["select 1", "--limt", "5"], ["--limit 5"], ["--project x"], ["--limt=5\n"]],
    ids=["mistyped", "quoted-with-value", "of-another-command", "mistyped-newline"],
)
def test_query_still_refuses_what_is_no_comment(trino_api, args):
    result = CliRunner().invoke(cli, ["trino", "query", *args])
    assert result.exit_code == 2
    assert "No such option" in result.output
    trino_api.connect.assert_not_called()


@pytest.mark.parametrize("args", [[], ["select 1", "-i"]])
def test_query_needs_exactly_one_sql_source(trino_api, args):
    result = CliRunner().invoke(cli, ["trino", "query", *args])
    assert result.exit_code == 2
    assert "exactly one of" in result.output


def test_query_rejects_empty_sql(trino_api):
    result = CliRunner().invoke(cli, ["trino", "query", " ; "])
    assert result.exit_code == 1
    assert "Empty SQL." in result.output
    trino_api.connect.assert_not_called()


def test_query_reports_a_connect_failure(trino_api):
    trino_api.connect.side_effect = RuntimeError("refused")
    result = CliRunner().invoke(cli, ["trino", "query", "select 1"])
    assert result.exit_code == 1
    assert "Trino connect failed: refused" in result.output


@pytest.mark.parametrize(
    ("json_args", "expected"),
    [([], "OK (affected rows: 4)"), (["--json"], '"affected_rows": 4')],
)
def test_statement_without_rowset_reports_affected_rows(trino_api, json_args, expected):
    _serve(trino_api, description=None, rowcount=4)
    result = CliRunner().invoke(cli, [*json_args, "trino", "query", "insert x"])
    assert result.exit_code == 0, result.output
    assert expected in result.output


def test_query_truncates_at_the_limit_and_warns(trino_api):
    _serve(trino_api, rows=[(i,) for i in range(5)])
    result = CliRunner().invoke(cli, ["trino", "query", "select n", "--limit", "2"])
    assert result.exit_code == 0, result.output
    assert "Output truncated to 2 rows" in result.output
    assert " 2\n" not in result.output


def test_query_json_truncates_silently(trino_api):
    _serve(trino_api, rows=[(i,) for i in range(5)])
    result = CliRunner().invoke(
        cli, ["--json", "trino", "query", "select n", "--limit", "2"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [{"n": 0}, {"n": 1}]


def test_query_limit_zero_pulls_every_page(trino_api, monkeypatch):
    monkeypatch.setattr(trino, "_FETCH_BATCH", 2)
    _serve(trino_api, rows=[(i,) for i in range(5)])
    result = CliRunner().invoke(
        cli, ["--json", "trino", "query", "select n", "--limit", "0"]
    )
    assert result.exit_code == 0, result.output
    assert len(json.loads(result.stdout)) == 5


def test_query_json_coerces_values(trino_api):
    _serve(
        trino_api,
        (("m",), ("t",), ("f",)),
        [({True: 1, b"\x01": 2, 3: 4}, (1, b"\xff"), 1.5)],
    )
    result = CliRunner().invoke(cli, ["--json", "trino", "query", "select m"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [
        {"m": {"true": 1, "01": 2, "3": 4}, "t": [1, "ff"], "f": 1.5}
    ]


def test_sql_json_preserves_array_types_and_nulls_across_pages(trino_api, monkeypatch):
    from trino.dbapi import ColumnDescription

    description = [
        ColumnDescription(name, kind, None, None, None, None, None)
        for name, kind in [
            ("ids", "array(integer)"),
            ("scores", "array(array(double))"),
            ("chunks", "array(varbinary)"),
            ("vector", "array(real)"),
        ]
    ]
    monkeypatch.setattr(trino, "_FETCH_BATCH", 1)
    _serve(
        trino_api,
        description,
        [
            ([], None, [], [None, 1.5, 0.0]),
            (
                [3, None, -7, 3],
                [[float("inf"), 0.25], [], [float("nan")]],
                [b"\x00\xff", None],
                [float("-inf"), None, 2.0, float("nan")],
            ),
            (None, [[float("-inf")]], [b""], None),
        ],
    )
    result = CliRunner().invoke(
        cli, ["--json", "sql", "select ids, scores, chunks, vector from samples"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [
        {"ids": [], "scores": None, "chunks": [], "vector": [None, 1.5, 0.0]},
        {
            "ids": [3, None, -7, 3],
            "scores": [[None, 0.25], [], [None]],
            "chunks": ["00ff", None],
            "vector": [None, None, 2.0, None],
        },
        {"ids": None, "scores": [[None]], "chunks": [""], "vector": None},
    ]


@pytest.mark.parametrize(
    ("error", "shown"),
    [
        (
            TrinoUserError(
                {"errorName": "SYNTAX_ERROR", "message": "line 1:8: no such thing"}
            ),
            "Error: SYNTAX_ERROR: line 1:8: no such thing\n",
        ),
        (Http503Error("busy"), "Error: Query failed: busy\n"),
    ],
)
def test_a_refused_query_is_one_line_not_a_traceback(trino_api, error, shown):
    cursor = _serve(trino_api)
    cursor.execute = mock.Mock(side_effect=error)
    result = CliRunner().invoke(cli, ["trino", "query", "select nothing"])
    assert result.exit_code == 1 and isinstance(result.exception, SystemExit)
    assert result.stderr == shown
    trino_api.connect.return_value.close.assert_called_once()


def test_a_close_failure_is_not_fatal(trino_api):
    _serve(trino_api)
    trino_api.connect.return_value.close.side_effect = RuntimeError("gone")
    result = CliRunner().invoke(cli, ["trino", "query", "select 1"])
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize(
    ("args", "sql"),
    [
        (["catalogs"], "SHOW CATALOGS"),
        (["schemas", "delta"], "SHOW SCHEMAS FROM delta"),
        (["tables", "delta.demo"], "SHOW TABLES FROM delta.demo"),
        (["tables", "demo"], "SHOW TABLES FROM demo"),
        (["describe", "demo.t_1"], "DESCRIBE demo.t_1"),
        (["describe", "delta.demo.t_1"], "DESCRIBE delta.demo.t_1"),
    ],
)
def test_discovery_shortcuts_run_their_statement(trino_api, args, sql):
    cursor = _serve(trino_api)
    result = CliRunner().invoke(cli, ["trino", *args])
    assert result.exit_code == 0, result.output
    assert cursor.executed == [sql]


@pytest.mark.parametrize("ref", ["t", "a.b.c.d"])
def test_describe_rejects_a_malformed_reference(trino_api, ref):
    result = CliRunner().invoke(cli, ["trino", "describe", ref])
    assert result.exit_code == 2
    assert "TABLE_REF must be" in result.output


@pytest.mark.parametrize(
    ("json_args", "check"),
    [
        ([], lambda out: "HOST" in out and "trino.local" in out and "8443" in out),
        (
            ["--json"],
            lambda out: (
                json.loads(out)
                == {"host": "trino.local", "port": 8443, "user": "demo__alice"}
            ),
        ),
    ],
)
def test_info_shows_connection_details(trino_api, json_args, check):
    trino_api.get_host.return_value = "trino.local"
    trino_api.get_port.return_value = 8443
    trino_api.get_basic_auth.return_value = ("demo__alice", "secret")
    result = CliRunner().invoke(cli, [*json_args, "trino", "info"])
    assert result.exit_code == 0, result.output
    assert check(result.stdout)
    assert "secret" not in result.output


def test_info_reports_a_failure(trino_api):
    trino_api.get_host.side_effect = RuntimeError("no service")
    result = CliRunner().invoke(cli, ["trino", "info"])
    assert result.exit_code == 1
    assert "Trino info failed: no service" in result.output
