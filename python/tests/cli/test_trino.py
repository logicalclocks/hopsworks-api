"""Tests for the ``hops trino`` / ``hops sql`` connection defaults."""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from itertools import islice
from unittest import mock

import click
import pytest
from click.testing import CliRunner
from hopsworks.cli import config, session
from hopsworks.cli.commands import trino
from hopsworks.cli.main import cli


def _connect_kwargs(catalog=None, schema=None):
    """Return the kwargs ``trino._connect`` passes to ``TrinoApi.connect``."""
    ctx = click.Context(cli)
    ctx.obj = {
        "config": config.HopsConfig(host="https://h", api_key="k", project="Sales")
    }
    fake_api = mock.MagicMock(name="TrinoApi")
    fake_project = mock.MagicMock(name="Project")
    fake_project.name = "Sales"
    fake_project.get_trino_api.return_value = fake_api
    fake_fs = mock.MagicMock(name="FeatureStore")
    fake_fs.name = "sales_featurestore"
    with (
        mock.patch.object(session, "get_project", return_value=fake_project),
        mock.patch.object(session, "get_feature_store", return_value=fake_fs),
    ):
        trino._connect(ctx, catalog=catalog, schema=schema)
    return fake_api.connect.call_args.kwargs


def test_defaults_to_the_feature_stores_delta_tables():
    # Feature groups are created as DELTA tables in <project>_featurestore, so a
    # bare ``hops sql "SELECT * FROM <fg>_1"`` must land there.
    kwargs = _connect_kwargs()
    assert kwargs["catalog"] == "delta"
    assert kwargs["schema"] == "sales_featurestore"


def test_explicit_catalog_and_schema_win():
    kwargs = _connect_kwargs(catalog="iceberg", schema="other")
    assert kwargs["catalog"] == "iceberg"
    assert kwargs["schema"] == "other"


def test_sql_json_rejects_duplicate_column_names(monkeypatch):
    conn = mock.Mock()
    cursor = conn.cursor.return_value
    cursor.description = [("id",), ("id",)]
    cursor.fetchmany.side_effect = [[(10, 19)], []]
    monkeypatch.setattr(trino, "_connect", lambda *args: conn)
    result = CliRunner().invoke(cli, ["--json", "sql", "select 10 as id, 19 as id"])
    assert result.exit_code != 0
    assert "alias" in result.output
    cursor.fetchmany.assert_not_called()
    cursor.close.assert_called_once()
    conn.close.assert_called_once()


def test_sql_json_serializes_typed_map_keys_and_nested_values(monkeypatch):
    conn = mock.Mock()
    cursor = conn.cursor.return_value
    cursor.description = [("by_day",), ("by_amount",)]
    cursor.fetchmany.side_effect = [
        [({date(2026, 3, 15): [b"hi", float("inf")]}, {Decimal("12.50"): 7})],
        [],
    ]
    monkeypatch.setattr(trino, "_connect", lambda *args: conn)
    result = CliRunner().invoke(
        cli, ["--json", "sql", "select by_day, by_amount from reports"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [
        {"by_day": {"2026-03-15": ["6869", None]}, "by_amount": {"12.50": 7}}
    ]


@pytest.mark.parametrize(("limit", "sizes"), [(1, [1]), (2, [2]), (3, [2, 1])])
def test_sql_fetches_only_remaining_rows_and_closes_cursor(monkeypatch, limit, sizes):
    conn = mock.Mock()
    cursor = conn.cursor.return_value
    cursor.description = [("n",)]
    rows = iter([(1,), (2,), (3,), (4,), (5,)])
    cursor.fetchmany.side_effect = lambda size: list(islice(rows, size))
    monkeypatch.setattr(trino, "_connect", lambda *args: conn)
    monkeypatch.setattr(trino, "_FETCH_BATCH", 2)
    result = CliRunner().invoke(
        cli, ["--json", "sql", "--limit", str(limit), "select n"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [{"n": n} for n in range(1, limit + 1)]
    assert cursor.fetchmany.call_args_list == [mock.call(size) for size in sizes]
    cursor.close.assert_called_once()
    conn.close.assert_called_once()


def test_sql_fetch_error_survives_cursor_cleanup_error(monkeypatch):
    conn = mock.Mock()
    cursor = conn.cursor.return_value
    cursor.description = [("n",)]
    cursor.fetchmany.side_effect = RuntimeError("fetch failed")
    cursor.close.side_effect = RuntimeError("query already gone")
    monkeypatch.setattr(trino, "_connect", lambda *args: conn)
    result = CliRunner().invoke(cli, ["sql", "select n"])
    assert result.exit_code != 0
    assert "fetch failed" in str(result.exception) or "fetch failed" in result.output
    cursor.close.assert_called_once()
    conn.close.assert_called_once()
