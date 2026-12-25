"""``hops trino`` — run SQL against the project's Trino coordinator.

Trino in Hopsworks is exposed via ``project.get_trino_api()``. That class
handles host resolution (internal service-discovery vs external loadbalancer),
fetches the per-project user's password from the Hopsworks Secrets storage,
and configures TLS, so the CLI just wraps the resulting DBAPI connection.

Defaults: ``--catalog delta`` (the format feature groups are created in) and
``--schema <project>_featurestore`` (the project's feature store), so
``hops sql "SELECT * FROM <fg>_<version>"`` reads a feature group. Override
per-command, e.g. ``--catalog iceberg`` for Iceberg feature groups, or
``--catalog hive`` / ``--catalog system`` for the built-in catalogs.
"""

from __future__ import annotations

import contextlib
import math
from typing import TYPE_CHECKING, Any

import click
import requests
from hopsworks.cli import output, session
from hopsworks.cli.sql_command import SqlCommand


if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


# Soft cap on rows pulled back into the terminal. ``--limit 0`` removes it.
_DEFAULT_LIMIT = 10_000

# The DBAPI cursor's fetchmany() page size; only affects internal pacing,
# not what the user sees.
_FETCH_BATCH = 1_000


@click.group("trino")
def trino_group() -> None:
    """Trino commands (query, catalogs, schemas, tables)."""


def _api(ctx: click.Context) -> Any:
    return session.get_project(ctx).get_trino_api()


def _featurestore_schema(ctx: click.Context) -> str:
    """The project's feature store, the Trino schema its feature groups live in."""
    return session.get_feature_store(ctx).name


def _connect(ctx: click.Context, catalog: str | None, schema: str | None) -> Any:
    """Open a DBAPI connection with CLI-friendly defaults applied."""
    api = _api(ctx)
    cat = catalog or "delta"
    sch = schema or _featurestore_schema(ctx)
    # hops sql verifies the Trino coordinator's TLS certificate by default,
    # independent of the REST/login default (which is off). An explicit
    # --verify/--no-verify or HOPSWORKS_HOSTNAME_VERIFICATION still wins, so a
    # cluster whose Trino load balancer serves a self-signed or IP-SAN-mismatched
    # certificate stays reachable with --no-verify (the trino driver otherwise
    # raises an SSL CERTIFICATE_VERIFY_FAILED). Forwarding it here matters because
    # the flag reaches hopsworks.login() but never the Trino connection on its own.
    cfg = session.get_config(ctx)
    verify = cfg.hostname_verification if cfg.hostname_verification_explicit else True
    try:
        http = _VerifyingSession()
        http.verify = api._get_ca_chain_path(verify)
        return api.connect(catalog=cat, schema=sch, verify=verify, http_session=http)
    except Exception as exc:  # noqa: BLE001 - SDK raises a mix of types
        raise click.ClickException(f"Trino connect failed: {exc}") from exc


class _VerifyingSession(requests.Session):
    """A session on which `--no-verify` wins over REQUESTS_CA_BUNDLE, as a request's `verify` does.

    The Trino client sets `verify` only on its session, and requests lets REQUESTS_CA_BUNDLE replace a session's `verify`, so `--no-verify` would verify again.
    While verifying, the variable's bundle replaces the cluster's CA, as requests has it.
    """

    def merge_environment_settings(self, url, proxies, stream, verify, cert):
        settings = super().merge_environment_settings(
            url, proxies, stream, verify, cert
        )
        if verify is None and self.verify is False:
            settings["verify"] = False
        return settings


def _column_converter(column: Any) -> Callable[[Any], Any] | None:
    """Choose the JSON conversion once using the type the driver reports for this column."""
    kind = getattr(column, "type_code", None)
    if not isinstance(kind, str):
        return _jsonable
    if kind in {"array(real)", "array(double)"}:
        return _float_array
    while kind.startswith("array(") and kind.endswith(")"):
        kind = kind[6:-1]
    if kind in {"boolean", "tinyint", "smallint", "integer", "bigint", "varchar"}:
        return None
    return _jsonable


def _float_array(values: list[float | None] | None) -> list[float | None] | None:
    """Reuse an ordinary vector and convert its nonfinite entries to JSON null when needed."""
    # Null and signed zero are already valid JSON, so only nonzero floats need a finiteness check.
    if values is None or all(map(math.isfinite, filter(None, values))):
        return values
    return _jsonable(values)


def _iter_rows(cursor: Any, limit: int) -> Iterator[tuple[Any, ...]]:
    """Yield rows up to ``limit`` (0 = unlimited)."""
    pulled = 0
    while limit == 0 or pulled < limit:
        size = min(_FETCH_BATCH, limit - pulled) if limit else _FETCH_BATCH
        batch = cursor.fetchmany(size)
        if not batch:
            return
        yield from batch
        pulled += len(batch)


def _render_rows(
    description: list, rows: Iterator[tuple[Any, ...]], limit: int
) -> None:
    """Print rows as a table, or a list-of-dicts when in JSON mode."""
    headers = [str(column[0]) for column in description]
    if output.JSON_MODE:
        if len(set(headers)) != len(headers):
            raise click.ClickException(
                "Duplicate result column names. Give each column a unique SQL alias for JSON output."
            )
        columns = [
            (name, _column_converter(col))
            for name, col in zip(headers, description, strict=True)
        ]
        output.print_json(
            [
                {
                    name: convert(value) if convert else value
                    for (name, convert), value in zip(columns, row, strict=False)
                }
                for row in rows
            ]
        )
        return
    text_rows = [[_stringify(v) for v in r] for r in rows]
    output.print_table([h.upper() for h in headers], text_rows)
    if limit and len(text_rows) >= limit:
        output.warn(f"Output truncated to {limit} rows. Pass --limit 0 for unlimited.")


def _jsonable(value: Any) -> Any:
    """Coerce DBAPI-returned scalars to JSON-friendly types.

    The trino driver returns Python scalars for most types, but Decimal
    serialises through the existing ``default=str`` of ``output.print_json``.
    Bytes don't, so we hex-encode them.
    """
    if isinstance(value, (bytes, bytearray)):
        return value.hex()
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            if isinstance(key, bool):
                key = str(key).lower()
            elif isinstance(key, (bytes, bytearray)):
                key = key.hex()
            result[str(key)] = _jsonable(item)
        return result
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    return value


def _stringify(value: Any) -> str:
    if value is None:
        return ""
    return str(value)


def _execute(
    ctx: click.Context,
    sql: str,
    catalog: str | None,
    schema: str | None,
    limit: int,
) -> None:
    """Run ``sql`` and render the result set."""
    sql = sql.strip().rstrip(";")
    if not sql:
        raise click.ClickException("Empty SQL.")
    conn = _connect(ctx, catalog, schema)
    # Installed when there is a connection: hopsworks needs trino to make one.
    from trino import exceptions as trino_errors  # noqa: PLC0415

    cur = None
    try:
        cur = conn.cursor()
        cur.execute(sql)
        description = cur.description
        if description is None:
            # Statement that returned no rowset (e.g. CREATE/INSERT). Most users
            # don't run these from the CLI, but report the rowcount if the
            # driver provides one.
            affected = getattr(cur, "rowcount", -1)
            if not output.JSON_MODE:
                output.success(f"OK (affected rows: {affected})")
            else:
                output.print_json({"affected_rows": affected})
            return
        _render_rows(description, _iter_rows(cur, limit), limit)
    except trino_errors.TrinoQueryError as exc:
        raise click.ClickException(f"{exc.error_name}: {exc.message}") from exc
    except (trino_errors.Error, trino_errors.HttpError) as exc:
        raise click.ClickException(f"Query failed: {exc}") from exc
    finally:
        # Closing the Trino cursor cancels outstanding pages. Closing the connection only closes HTTP.
        if cur is not None:
            with contextlib.suppress(Exception):
                cur.close()
        with contextlib.suppress(Exception):
            conn.close()


# region: query -----------------------------------------------------------


@trino_group.command("query", cls=SqlCommand)
@click.argument("sql", required=False)
@click.option(
    "-f",
    "--file",
    "sql_file",
    type=click.Path(exists=True, dir_okay=False, readable=True),
    help="Read SQL from a file.",
)
@click.option(
    "-i",
    "--stdin",
    "from_stdin",
    is_flag=True,
    help="Read SQL from standard input.",
)
@click.option(
    "--catalog",
    "catalog",
    default=None,
    help="Trino catalog (default: delta).",
)
@click.option(
    "--schema",
    "schema",
    default=None,
    help="Trino schema (default: the project's feature store).",
)
@click.option(
    "--limit",
    "limit",
    type=int,
    default=_DEFAULT_LIMIT,
    show_default=True,
    help="Soft cap on rows printed; 0 means unlimited.",
)
@click.pass_context
def trino_query(
    ctx: click.Context,
    sql: str | None,
    sql_file: str | None,
    from_stdin: bool,
    catalog: str | None,
    schema: str | None,
    limit: int,
) -> None:
    """Run an ad-hoc SQL query.

    Provide the SQL as a positional argument, or use ``-f`` to read from a
    file, or ``-i`` to read from stdin (useful in shell pipelines).

    Args:
        ctx: Click context.
        sql: SQL string passed positionally.
        sql_file: Path to a file containing SQL.
        from_stdin: Read SQL from standard input.
        catalog: Trino catalog override.
        schema: Trino schema override.
        limit: Soft cap on rows printed.
    """
    sources = [bool(sql), bool(sql_file), bool(from_stdin)]
    if sum(sources) != 1:
        raise click.UsageError(
            "Provide exactly one of: positional SQL, --file, or --stdin."
        )
    if sql_file:
        with open(sql_file, encoding="utf-8") as fh:
            sql = fh.read()
    elif from_stdin:
        sql = click.get_text_stream("stdin").read()
    assert sql is not None  # narrowed by the count-check above
    _execute(ctx, sql, catalog, schema, limit)


# ``hops trino sql ...`` is a natural guess (the skill calls it "Trino SQL",
# and the top-level alias is ``hops sql``). Without this it failed with a bare
# "No such command 'sql'". Register the same command under both names.
trino_group.add_command(trino_query, name="sql")


# region: discovery shortcuts ---------------------------------------------


@trino_group.command("catalogs")
@click.pass_context
def trino_catalogs(ctx: click.Context) -> None:
    """List Trino catalogs visible to the current user.

    Args:
        ctx: Click context.
    """
    _execute(ctx, "SHOW CATALOGS", catalog=None, schema=None, limit=0)


@trino_group.command("schemas")
@click.argument("catalog")
@click.pass_context
def trino_schemas(ctx: click.Context, catalog: str) -> None:
    """List schemas in CATALOG.

    Args:
        ctx: Click context.
        catalog: Trino catalog name.
    """
    _execute(ctx, f"SHOW SCHEMAS FROM {catalog}", catalog=None, schema=None, limit=0)


@trino_group.command("tables")
@click.argument("target")
@click.pass_context
def trino_tables(ctx: click.Context, target: str) -> None:
    """List tables in TARGET (``<catalog>.<schema>`` or just ``<schema>``).

    When TARGET has no dot the active project's default catalog is assumed.

    Args:
        ctx: Click context.
        target: ``<catalog>.<schema>`` or just ``<schema>``.
    """
    if "." in target:
        cat, sch = target.split(".", 1)
        sql = f"SHOW TABLES FROM {cat}.{sch}"
        _execute(ctx, sql, catalog=None, schema=None, limit=0)
        return
    sql = f"SHOW TABLES FROM {target}"
    _execute(ctx, sql, catalog=None, schema=None, limit=0)


@trino_group.command("describe")
@click.argument("table_ref")
@click.pass_context
def trino_describe(ctx: click.Context, table_ref: str) -> None:
    """Describe TABLE_REF (``<catalog>.<schema>.<table>`` or ``<schema>.<table>``).

    Output is one row per column with name, type, extra-info, and comment.

    Args:
        ctx: Click context.
        table_ref: ``<catalog>.<schema>.<table>`` or ``<schema>.<table>``.
    """
    parts = table_ref.split(".")
    if len(parts) not in (2, 3):
        raise click.UsageError(
            "TABLE_REF must be <catalog>.<schema>.<table> or <schema>.<table>."
        )
    _execute(ctx, f"DESCRIBE {table_ref}", catalog=None, schema=None, limit=0)


# region: connection info -------------------------------------------------


@trino_group.command("info")
@click.pass_context
def trino_info(ctx: click.Context) -> None:
    """Show the host/port/user the CLI would connect with.

    Args:
        ctx: Click context.
    """
    api = _api(ctx)
    try:
        host = api.get_host()
        port = api.get_port()
        user, _ = api.get_basic_auth()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Trino info failed: {exc}") from exc
    payload = {"host": host, "port": port, "user": user}
    if output.JSON_MODE:
        output.print_json(payload)
        return
    output.print_table(
        ["FIELD", "VALUE"],
        [[k.upper(), str(v)] for k, v in payload.items()],
    )
