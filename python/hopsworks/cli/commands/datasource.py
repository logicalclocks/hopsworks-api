"""``hops datasource`` — storage connector read + write commands.

The SDK does not expose a ``create_storage_connector``; we POST straight to
``/featurestores/{id}/storageconnectors`` via the authenticated REST client.
The connector DTO is deserialized polymorphically (Jackson ``@JsonTypeInfo``
keyed on a ``type`` property), so every create body must carry the subtype
discriminator (e.g. ``"type": "featurestoreJdbcConnectorDTO"``). Omitting it
deserializes into the base DTO and the backend 500s with a class-cast error.
``databases``/``tables``/``preview`` delegate to the SDK's ``DataSource``
methods where available.
"""

from __future__ import annotations

import ipaddress
import json
import os
import re
import shutil
import sys
import tempfile
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import click
from click.core import ParameterSource
from hopsworks.cli import output, session
from hopsworks.cli.commands import job as job_cmd
from hopsworks.cli.redact import redact


if TYPE_CHECKING:
    from collections.abc import Callable


@click.group("datasource")
def datasource_group() -> None:
    """Data source (storage connector) commands."""


@datasource_group.command("list")
@click.pass_context
def connector_list(ctx: click.Context) -> None:
    """List all storage connectors in the active project.

    Args:
        ctx: Click context.
    """
    fs = session.get_feature_store(ctx)
    items = _list_connectors(fs)
    rows = []
    for c in items:
        rows.append(
            [
                c.get("id", "?"),
                c.get("name", "?"),
                c.get("storageConnectorType", c.get("connectorType", "?")),
                _credentials_label(c),
                output.first_line(c.get("description"), empty=""),
            ]
        )
    output.print_table(["ID", "NAME", "TYPE", "CREDENTIALS", "DESCRIPTION"], rows)


def _credentials_label(connector: dict[str, Any]) -> str:
    if connector.get("credentialsMode", "SHARED") != "PROVIDED":
        return "shared"
    status = (connector.get("userCredentials") or {}).get("status")
    return {
        "VALID": "provided: yours set",
        "INCOMPLETE": "provided: incomplete",
    }.get(status, "provided: missing")


@datasource_group.command("info")
@click.argument("name")
@click.pass_context
def connector_info(ctx: click.Context, name: str) -> None:
    """Show details for a single storage connector.

    Args:
        ctx: Click context.
        name: Connector name.
    """
    fs = session.get_feature_store(ctx)
    try:
        ds = fs.get_data_source(name)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Connector '{name}' not found: {exc}") from exc

    sc = getattr(ds, "storage_connector", ds)
    if output.JSON_MODE:
        to_dict = getattr(sc, "to_dict", None)
        payload = to_dict() if callable(to_dict) else _connector_to_dict(sc)
        output.print_json(redact(payload))
        return

    rows = [
        ["ID", getattr(sc, "id", "?")],
        ["Name", getattr(sc, "name", "?")],
        ["Type", type(sc).__name__],
        ["Description", output.first_line(getattr(sc, "description", ""))],
    ]
    for label, attr in _INFO_FIELDS.get(getattr(sc, "type", None), ()):
        value = getattr(sc, attr, None)
        rows.append([label, "-" if value is None else value])
    output.print_table(["FIELD", "VALUE"], rows)


# The fields of a files-only data source, which has no tables to browse, so
# ``info`` is where its settings are read; the credentials are never among them.
_INFO_FIELDS: dict[str, tuple[tuple[str, str], ...]] = {
    "SFTP": (
        ("Host", "host"),
        ("Port", "port"),
        ("Username", "username"),
        ("Root path", "path"),
        ("Auth type", "auth_type"),
        ("Credentials set", "credentials_set"),
    ),
    "GOOGLE_DRIVE": (
        ("Key path", "key_path"),
        ("Folder ID", "folder_id"),
        ("Folder name", "folder_name"),
        ("Service account", "service_account_email"),
    ),
}


def _existing_source(fs: Any, name: str) -> Any:
    """The data source `name`, or a clear error when the project has none by that name."""
    ds = fs.get_data_source(name)
    if getattr(ds, "storage_connector", None) is None:
        raise click.ClickException(
            f"Data source '{name}' does not exist in the project."
        )
    return ds


def _list_connectors(fs: Any) -> list[dict[str, Any]]:
    from hopsworks_common.core import rest

    fs_id = getattr(fs, "id", None)
    if fs_id is None:
        return []
    try:
        payload = rest._send_request(
            "GET", rest._project_path("featurestores", fs_id, "storageconnectors")
        )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not list connectors: {exc}") from exc
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        return payload.get("items") or []
    return []


def _connector_to_dict(sc: Any) -> dict[str, Any]:
    return {
        "id": getattr(sc, "id", None),
        "name": getattr(sc, "name", None),
        "type": type(sc).__name__,
        "description": getattr(sc, "description", None),
    }


# region Secret options
#
# A secret never has to travel on the command line.
# Every secret option also reads ``HOPSWORKS_DS_<CONNECTOR>_<OPTION>`` from the
# environment, scoped to the connector type so a variable exported for one
# connector cannot ride along on another.
# It also accepts ``-`` to read one line from stdin, and ``account:NAME`` to
# read the user's account variable NAME, so a credential saved there (as the
# Factory's forms do) reaches the data source without passing through a shell.
# When required and stdin is a terminal, it asks for the value without echo.

_SECRET_ENV_PREFIX = "HOPSWORKS_DS_"
_STDIN_SECRET_KEY = "hops.datasource.secret_from_stdin"
_ACCOUNT_SECRET_PREFIX = "account:"


def _dest(flag: str) -> str:
    """The keyword Click passes a ``--some-flag`` or ``--on/--off`` option under."""
    return flag.split("/")[0].lstrip("-").replace("-", "_")


def _env(connector: str, flag: str) -> str:
    return f"{_SECRET_ENV_PREFIX}{connector.upper().replace('-', '_')}_{_dest(flag).upper()}"


def _read_secret(
    ctx: click.Context, param: click.Parameter, value: str | None, required: bool
) -> str | None:
    """Resolve a secret option at parse time.

    ``-`` reads one line from stdin, once per command since stdin is consumed.
    A required secret that was not given is prompted for without echo when
    stdin is a terminal, and is a missing option otherwise, so a script or an
    agent gets an error instead of a hang.
    """
    flag = param.opts[0]
    if value and value.startswith(_ACCOUNT_SECRET_PREFIX):
        return _account_secret(ctx, param, value[len(_ACCOUNT_SECRET_PREFIX) :])
    if value == "-":
        taken = ctx.meta.get(_STDIN_SECRET_KEY)
        if taken:
            raise click.UsageError(
                f"Only one secret can be read from stdin; {taken} already was.", ctx
            )
        ctx.meta[_STDIN_SECRET_KEY] = flag
        value = sys.stdin.readline().rstrip("\r\n")
        if not value:
            raise click.BadParameter("stdin was empty", ctx=ctx, param=param)
    # An empty value (``--password ""`` or an empty env var) is missing, not a secret.
    if not value and required:
        if _interactive():
            value = click.prompt(flag.lstrip("-").replace("-", " "), hide_input=True)
        else:
            raise click.MissingParameter(ctx=ctx, param=param)
    return value


def _account_secret(ctx: click.Context, param: click.Parameter, name: str) -> str:
    """The value of the user's account variable `name`, for a secret option."""
    from hopsworks_common.core import env_var_api

    session.get_project(ctx)
    var = env_var_api.EnvVarsApi().get_env_var(name)
    if var is None or not var.value:
        raise click.BadParameter(
            f"your account has no variable {name}", ctx=ctx, param=param
        )
    return var.value


def _interactive() -> bool:
    return sys.stdin.isatty()


def _secret_option(
    connector: str, flag: str, help: str, required: bool = False
) -> Callable[[Any], Any]:
    """``click.option`` for a secret-bearing option of ``connector``."""

    def callback(ctx: click.Context, param: click.Parameter, value: str | None):
        return _read_secret(ctx, param, value, required)

    text = f"{help} Pass - to read it from stdin, or account:NAME to read your account variable NAME."
    if required:
        # Click cannot flag a callback-enforced secret as required, so say it here.
        text += "  [required]"
    return click.option(
        flag,
        envvar=_env(connector, flag),
        show_envvar=True,
        callback=callback,
        help=text,
    )


# endregion


# region Write commands


@datasource_group.group("create")
def connector_create() -> None:
    """Create a storage connector (subcommand per backend)."""


@connector_create.command("jdbc", help="Register a JDBC connector.")
@click.argument("name")
@click.option("--url", required=True, help="JDBC connection URL.")
@click.option("--user", help='Connection user, stored as "user".')
@_secret_option("jdbc", "--password", 'Connection password, stored as "password".')
@click.option("--description", default="", help="Free-form description.")
@click.pass_context
def connector_create_jdbc(
    ctx: click.Context,
    name: str,
    url: str,
    user: str | None,
    password: str | None,
    description: str,
) -> None:
    """Register a JDBC connector.

    Args:
        ctx: Click context.
        name: Connector name.
        url: JDBC connection URL.
        user: Optional user.
        password: Optional password.
        description: Description.
    """
    args = []
    if user:
        args.append({"name": "user", "value": user})
    if password:
        args.append({"name": "password", "value": password})
    body = {
        "type": "featurestoreJdbcConnectorDTO",
        "name": name,
        "storageConnectorType": "JDBC",
        "connectionString": url,
        "description": description,
        "arguments": args,
    }
    _create_connector(ctx, body)


@connector_create.command("s3", help="Register an S3 connector.")
@click.argument("name")
@click.option("--bucket", required=True, help="S3 bucket name.")
@click.option("--access-key", help="AWS access key ID.")
@_secret_option("s3", "--secret-key", "AWS secret access key.")
@click.option(
    "--region",
    help="AWS region. With --endpoint it defaults to us-east-1, which stores without regions accept.",
)
@click.option(
    "--endpoint",
    help="S3-compatible store as http(s)://host[:port], e.g. MinIO or Dell ECS. "
    "Needs --access-key and --secret-key.",
)
@click.option(
    "--path-style-access",
    is_flag=True,
    help="Name the bucket in the URL path instead of the host; most S3-compatible stores need it.",
)
@click.option("--description", default="", help="Free-form description.")
@click.pass_context
def connector_create_s3(
    ctx: click.Context,
    name: str,
    bucket: str,
    access_key: str | None,
    secret_key: str | None,
    region: str | None,
    endpoint: str | None,
    path_style_access: bool,
    description: str,
) -> None:
    """Register an S3 connector.

    Args:
        ctx: Click context.
        name: Connector name.
        bucket: S3 bucket.
        access_key: AWS access key.
        secret_key: AWS secret key.
        region: AWS region.
        endpoint: S3-compatible store, or None for AWS.
        path_style_access: Whether to address the bucket in the URL path.
        description: Description.
    """
    body = {
        "type": "featurestoreS3ConnectorDTO",
        "name": name,
        "storageConnectorType": "S3",
        "bucket": bucket,
        "description": description,
    }
    if access_key:
        body["accessKey"] = access_key
    if secret_key:
        body["secretKey"] = secret_key
    if region:
        body["region"] = region
    if endpoint:
        body["endpoint"] = endpoint
    if path_style_access:
        body["pathStyleAccess"] = True
    _create_connector(ctx, body)


_SNOWFLAKE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


def _snowflake_setup_sql(
    user: str,
    database: str,
    db_schema: str,
    warehouse: str,
    egress_ip: str,
    public_key: str,
) -> str:
    """The script that makes the Snowflake user and role a generated key pair signs in as."""
    return f"""-- Run in Snowsight as a role that can create roles, users and network policies.
create role if not exists {user};
grant usage on warehouse {warehouse} to role {user};
grant usage on database {database} to role {user};
grant usage on schema {database}.{db_schema} to role {user};
grant select on all tables in schema {database}.{db_schema} to role {user};
grant select on all views in schema {database}.{db_schema} to role {user};
grant select on future tables in schema {database}.{db_schema} to role {user};
grant select on future views in schema {database}.{db_schema} to role {user};
create network policy if not exists {user} allowed_ip_list = ('{egress_ip}');
create user if not exists {user} type = service rsa_public_key = '{public_key}' default_role = {user} default_warehouse = {warehouse} network_policy = {user};
grant role {user} to user {user};
"""


def _generate_snowflake_key() -> tuple[str, str]:
    """A fresh RSA 2048 pair: the PKCS8 PEM private key and the base64 body of the public key."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()
    public_pem = (
        key.public_key()
        .public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
        .decode()
    )
    public_body = "".join(
        line for line in public_pem.splitlines() if not line.startswith("-----")
    )
    return private_pem, public_body


@connector_create.command(
    "snowflake",
    help="""Register a Snowflake connector.

Give exactly one way to authenticate: --password, --token (an OAuth token),
--private-key-file (a PKCS8 PEM key, with --passphrase when it is encrypted), or
--generate-key. --generate-key makes an RSA 2048 key pair, keeps the private key in
the data source only (it is never written to disk or printed), and prints a Snowsight
script that creates the Snowflake role, network policy and service user (all named
after --user) holding the public key. Run that script as a Snowflake administrator.
It needs --egress-ip, the address Snowflake sees the Hopsworks cluster connect from.""",
)
@click.argument("name")
@click.option("--url", required=True, help="Snowflake account URL.")
@click.option("--user", required=True, help="User name.")
@_secret_option("snowflake", "--password", "Password.")
@_secret_option("snowflake", "--token", "OAuth token.")
@click.option(
    "--private-key-file",
    type=click.Path(dir_okay=False),
    help="PEM file with a PKCS8 private key for key-pair authentication.",
)
@_secret_option(
    "snowflake", "--passphrase", "Passphrase of an encrypted --private-key-file."
)
@click.option(
    "--generate-key",
    is_flag=True,
    help="Generate an RSA key pair and print the Snowflake setup script for its public key.",
)
@click.option(
    "--egress-ip",
    help="IPv4 address of the cluster's egress, for the network policy of --generate-key.",
)
@click.option("--database", required=True, help="Database name.")
@click.option("--schema", "db_schema", required=True, help="Schema name.")
@click.option("--warehouse", required=True, help="Warehouse name.")
@click.option("--role", help="Role to assume.")
@click.option("--description", default="", help="Free-form description.")
@click.pass_context
def connector_create_snowflake(
    ctx: click.Context,
    name: str,
    url: str,
    user: str,
    password: str | None,
    token: str | None,
    private_key_file: str | None,
    passphrase: str | None,
    generate_key: bool,
    egress_ip: str | None,
    database: str,
    db_schema: str,
    warehouse: str,
    role: str | None,
    description: str,
) -> None:
    """Register a Snowflake connector.

    Args:
        ctx: Click context.
        name: Connector name.
        url: Snowflake account URL.
        user: User.
        password: Password.
        token: OAuth token.
        private_key_file: PEM file with a PKCS8 private key.
        passphrase: Passphrase of the private key file.
        generate_key: Generate the key pair and print the Snowflake setup script.
        egress_ip: Egress IPv4 address for the network policy of the setup script.
        database: Database.
        db_schema: Schema.
        warehouse: Warehouse.
        role: Optional role.
        description: Description.
    """
    v = {
        "password": password,
        "token": token,
        "private_key_file": private_key_file,
        "generate_key": generate_key,
        "passphrase": passphrase,
        "egress_ip": egress_ip,
    }
    problem = _one_of(
        v, "snowflake", "--password", "--token", "--private-key-file", "--generate-key"
    )
    if (
        not problem
        and _given(v, "--passphrase")
        and not _given(v, "--private-key-file")
    ):
        problem = "--passphrase needs --private-key-file."
    if not problem and _given(v, "--egress-ip") and not generate_key:
        problem = "--egress-ip needs --generate-key."
    if not problem and generate_key and role:
        problem = "--generate-key creates the role, named after --user, so it does not take --role."
    if not problem and generate_key:
        problem = _needs(v, "--generate-key", "--egress-ip")
    if not problem and generate_key:
        for flag, value in (
            ("--user", user),
            ("--database", database),
            ("--schema", db_schema),
            ("--warehouse", warehouse),
        ):
            if not _SNOWFLAKE_IDENTIFIER.fullmatch(value):
                problem = f"{flag} must match [A-Za-z_][A-Za-z0-9_$]* to appear in the setup script."
                break
        else:
            try:
                ipaddress.IPv4Address(egress_ip)
            except ValueError:
                problem = "--egress-ip is not an IPv4 address."
    if not problem and private_key_file:
        problem = _pem_problem(private_key_file)
    if problem:
        raise click.UsageError(problem, ctx)

    body = {
        "type": "featurestoreSnowflakeConnectorDTO",
        "name": name,
        "storageConnectorType": "SNOWFLAKE",
        "url": url,
        "user": user,
        "database": database,
        "schema": db_schema,
        "warehouse": warehouse,
        "description": description,
    }
    if password:
        body["password"] = password
    if token:
        body["token"] = token
    if private_key_file:
        body["privateKey"] = _file_text(private_key_file)
        if passphrase:
            body["passphrase"] = passphrase
    public_key = ""
    if generate_key:
        body["privateKey"], public_key = _generate_snowflake_key()
    if generate_key:
        body["role"] = user
    elif role:
        body["role"] = role
    stored = _create_connector(ctx, body)
    if not generate_key:
        return
    sql = _snowflake_setup_sql(
        user, database, db_schema, warehouse, egress_ip or "", public_key
    )
    if output.JSON_MODE:
        output.print_json(
            {"name": name, "id": (stored or {}).get("id"), "setup_sql": sql}
        )
    else:
        click.echo(sql, nl=False)


# region Connector specs
#
# The four commands above are written out by hand; the fourteen below differ only in
# their fields, so they are declared and built rather than copied. Each entry names the
# DTO Jackson expects on ``type``, the ``storageConnectorType`` enum value, the options,
# whose ``json`` is the DTO property (dotted for the payloads that nest), and a check
# for the rules that hold between options, mirroring the backend's create validation
# so a bad combination is refused before anything is sent.


@dataclass(frozen=True)
class _Opt:
    """One CLI option and the connector property it fills.

    ``kind`` is ``str``, ``int``, ``flag`` (sent only when set), ``bool`` (an
    on/off pair, sent only when either is given), ``args`` (repeatable
    ``key=value``, sent as the connector's argument list), ``file`` (a local
    file whose text is sent, so a key never has to be pasted) or ``path`` (a
    local file the spec's ``prepare`` handles, not sent as a field).
    A ``secret`` option also reads ``HOPSWORKS_DS_<CONNECTOR>_<OPTION>`` and
    accepts ``-`` for stdin, so the value never has to be an argument.
    """

    flag: str
    json: str
    help: str
    required: bool = False
    kind: str = "str"
    choices: tuple[str, ...] = ()
    default: str | int | None = None
    secret: bool = False


@dataclass(frozen=True)
class _Spec:
    """A connector type: what to send, what to ask for, and what must go together."""

    dto: str
    connector_type: str
    summary: str
    opts: tuple[_Opt, ...]
    check: Callable[[dict[str, Any]], str | None] | None = None
    epilog: str = ""
    # Completes the body from the options once they are checked, e.g. by
    # uploading a file or deriving a field; returns how to undo what it did
    # outside the body, run when the connector is not created after all.
    prepare: (
        Callable[
            [click.Context, dict[str, Any], dict[str, Any]], Callable[[], None] | None
        ]
        | None
    ) = None


def _given(values: dict[str, Any], flag: str) -> bool:
    value = values.get(_dest(flag))
    return value is not None and value is not False and value != "" and value != ()


def _needs(values: dict[str, Any], context: str, *flags: str) -> str | None:
    missing = [f for f in flags if not _given(values, f)]
    return f"{context} needs {', '.join(missing)}." if missing else None


def _refuses(values: dict[str, Any], context: str, *flags: str) -> str | None:
    extra = [f for f in flags if _given(values, f)]
    return f"{context} does not take {', '.join(extra)}." if extra else None


def _one_of(values: dict[str, Any], context: str, *flags: str) -> str | None:
    if sum(_given(values, f) for f in flags) == 1:
        return None
    return f"{context} takes exactly one of {', '.join(flags)}."


def _check_redshift(v: dict[str, Any]) -> str | None:
    if _given(v, "--iam-role") and _given(v, "--password"):
        return "--iam-role and --password are alternatives; pass one."
    return (
        None
        if v.get("auto_create")
        else _needs(v, "redshift without --auto-create", "--user")
    )


def _check_adls(v: dict[str, Any]) -> str | None:
    if v["generation"] not in (1, 2):
        return "--generation must be 1 or 2."
    return (
        _needs(v, "--generation 2", "--container-name")
        if v["generation"] == 2
        else None
    )


_KAFKA_SSL_FLAGS = (
    "--ssl-truststore-location",
    "--ssl-truststore-password",
    "--ssl-keystore-location",
    "--ssl-keystore-password",
    "--ssl-key-password",
)


def _check_kafka(v: dict[str, Any]) -> str | None:
    protocol = v["security_protocol"]
    if protocol == "SSL":
        return _needs(
            v,
            "--security-protocol SSL",
            "--ssl-truststore-location",
            "--ssl-keystore-location",
            "--ssl-key-password",
        )
    if protocol.endswith("PLAINTEXT"):
        return _refuses(v, f"--security-protocol {protocol}", *_KAFKA_SSL_FLAGS)
    return None


def _check_gcs(v: dict[str, Any]) -> str | None:
    if not _given(v, "--algorithm"):
        return None
    return _needs(v, "--algorithm", "--encryption-key", "--encryption-key-hash")


_SQL_CREDENTIAL_FLAGS = ("--user", "--password", "--wallet-path", "--wallet-password")


def _check_sql(v: dict[str, Any]) -> str | None:
    if v["credentials_mode"] == "PROVIDED":
        if v["database_type"] != "ORACLE":
            return "--credentials-mode PROVIDED is supported for --database-type ORACLE only."
        return _refuses(v, "--credentials-mode PROVIDED", *_SQL_CREDENTIAL_FLAGS)
    problem = _needs(v, "--credentials-mode SHARED", "--user")
    if problem:
        return problem
    if v["database_type"] == "ORACLE":
        return _one_of(v, "--database-type ORACLE", "--host", "--wallet-path")
    context = f"--database-type {v['database_type']}"
    return _needs(v, context, "--host") or _refuses(
        v, context, "--wallet-path", "--wallet-password"
    )


_UC_OAUTH_FLAGS = (
    "--client-id",
    "--client-secret",
    "--oauth-endpoint",
    "--account-id",
    "--account-host",
)


def _check_unity_catalog(v: dict[str, Any]) -> str | None:
    if v["auth_method"] == "PAT":
        return _needs(v, "--auth-method PAT", "--access-token") or _refuses(
            v, "--auth-method PAT", *_UC_OAUTH_FLAGS
        )
    problem = _needs(
        v,
        "--auth-method OAUTH_M2M",
        "--oauth-endpoint",
        "--client-id",
        "--client-secret",
    ) or _refuses(v, "--auth-method OAUTH_M2M", "--access-token")
    if problem:
        return problem
    if v["oauth_endpoint"] == "WORKSPACE":
        return _refuses(
            v, "--oauth-endpoint WORKSPACE", "--account-id", "--account-host"
        )
    return _needs(v, "--oauth-endpoint ACCOUNT", "--account-id", "--account-host")


def _check_glue(v: dict[str, Any]) -> str | None:
    if _given(v, "--iam-role"):
        return _refuses(
            v, "--iam-role", "--access-key", "--secret-key", "--session-token"
        )
    if _given(v, "--access-key") or _given(v, "--secret-key"):
        return _needs(v, "AWS access keys", "--access-key", "--secret-key")
    if _given(v, "--session-token"):
        return _needs(v, "--session-token", "--access-key", "--secret-key")
    return None


# Required, then optional, per auth type; every other auth option is refused,
# so a credential meant for another mode (or another shell) is never stored.
_REST_AUTH_NEEDS = {
    "NONE": (),
    "API_KEY": ("--api-key",),
    "BEARER_TOKEN": ("--bearer-token",),
    "HTTP_BASIC": ("--user", "--password"),
    "OAUTH2_CLIENT": ("--access-token-url", "--client-id", "--client-secret"),
}
_REST_AUTH_OPTIONAL = {"OAUTH2_CLIENT": ("--access-token", "--token-timeout-minutes")}
_REST_AUTH_FLAGS = frozenset(
    f
    for flags in (*_REST_AUTH_NEEDS.values(), *_REST_AUTH_OPTIONAL.values())
    for f in flags
)


def _check_rest(v: dict[str, Any]) -> str | None:
    auth = v["auth_type"]
    allowed = {*_REST_AUTH_NEEDS[auth], *_REST_AUTH_OPTIONAL.get(auth, ())}
    return _needs(v, f"--auth-type {auth}", *_REST_AUTH_NEEDS[auth]) or _refuses(
        v, f"--auth-type {auth}", *sorted(_REST_AUTH_FLAGS - allowed)
    )


_CRM_NEEDS = {
    "HUBSPOT": ("--api-key",),
    "PIPEDRIVE": ("--api-key",),
    "SALESFORCE": ("--api-key", "--user", "--password"),
    "FRESHDESK": ("--api-key", "--domain"),
    "FACEBOOK_ADS": ("--api-key", "--account-id"),
    "GOOGLE_ANALYTICS": ("--key-path", "--property-id"),
    "GOOGLE_ADS": (
        "--key-path",
        "--dev-token",
        "--customer-id",
        "--impersonated-email",
        "--refresh-token",
    ),
    "SHOPIFY": ("--shop-url",),
}
# Shopify takes a private app password, or an app's client ID and secret (a token is
# minted at each run).
_SHOPIFY_AUTH = ("--private-app-password", "--client-id", "--client-secret")


_CRM_FLAGS = frozenset(
    f for flags in (*_CRM_NEEDS.values(), _SHOPIFY_AUTH) for f in flags
)


def _check_crm(v: dict[str, Any]) -> str | None:
    crm = v["crm_type"]
    allowed = set(_CRM_NEEDS[crm]) | (set(_SHOPIFY_AUTH) if crm == "SHOPIFY" else set())
    problem = _needs(v, f"--crm-type {crm}", *_CRM_NEEDS[crm]) or _refuses(
        v, f"--crm-type {crm}", *sorted(_CRM_FLAGS - allowed)
    )
    if problem or crm != "SHOPIFY":
        return problem
    if _given(v, "--client-id") or _given(v, "--client-secret"):
        return _needs(v, "--client-id", "--client-id", "--client-secret") or _refuses(
            v, "--client-id", "--private-app-password"
        )
    return _needs(v, f"--crm-type {crm}", "--private-app-password")


def _check_mongodb(v: dict[str, Any]) -> str | None:
    return _needs(v, "--password", "--user") if _given(v, "--password") else None


def _check_elasticsearch(v: dict[str, Any]) -> str | None:
    auth = (v.get(_dest("--auth-type")) or "").upper()
    if not auth:
        if _given(v, "--user"):
            auth = "BASIC"
        elif _given(v, "--api-key"):
            auth = "API_KEY"
        else:
            auth = "NONE"
    if auth == "BASIC":
        return _needs(v, "basic authentication", "--user", "--password") or _refuses(
            v, "basic authentication", "--api-key"
        )
    if auth == "API_KEY":
        return _needs(v, "--auth-type API_KEY", "--api-key") or _refuses(
            v, "--auth-type API_KEY", "--user", "--password"
        )
    return _refuses(v, "--auth-type NONE", "--user", "--password", "--api-key")


def _check_hopsworks(v: dict[str, Any]) -> str | None:
    host = v.get(_dest("--host")) or ""
    if "://" in host or "/" in host:
        return "--host takes the bare host name of the remote cluster, without scheme or path; pass the port as --port."
    return None


_GMAIL_AUTH_NEEDS = {
    "OAUTH": ("--client-id", "--client-secret", "--refresh-token"),
    "SERVICE_ACCOUNT": ("--key-path",),
}


def _check_gmail(v: dict[str, Any]) -> str | None:
    auth = v["auth_type"]
    others = [f for a, flags in _GMAIL_AUTH_NEEDS.items() if a != auth for f in flags]
    return _needs(v, f"--auth-type {auth}", *_GMAIL_AUTH_NEEDS[auth]) or _refuses(
        v, f"--auth-type {auth}", *others
    )


_OUTLOOK_TENANT_ALIASES = ("common", "consumers", "organizations")


def _check_outlook(v: dict[str, Any]) -> str | None:
    if v["auth_type"] == "OAUTH":
        return _needs(v, "--auth-type OAUTH", "--refresh-token")
    tenant = (v.get(_dest("--tenant-id")) or "").lower()
    if not tenant or tenant in _OUTLOOK_TENANT_ALIASES:
        return "--auth-type CLIENT_CREDENTIALS needs --tenant-id, the mailbox's tenant id or domain."
    return _needs(v, "--auth-type CLIENT_CREDENTIALS", "--client-secret") or _refuses(
        v, "--auth-type CLIENT_CREDENTIALS", "--refresh-token"
    )


def _check_bigquery(v: dict[str, Any]) -> str | None:
    if (
        _given(v, "--project-id")
        or _given(v, "--dataset")
        or _given(v, "--query-table")
    ):
        return None
    return _needs(
        v,
        "bigquery without a query project, dataset or table",
        "--materialization-dataset",
    )


def _pem_problem(path: str) -> str | None:
    first = next(
        (line for line in _file_text(path).splitlines() if line.strip()),
        "",
    )
    if not (first.startswith("-----BEGIN ") and first.endswith("PRIVATE KEY-----")):
        return "--private-key-file is not a PEM private key (-----BEGIN ... PRIVATE KEY-----)."
    return None


def _check_sftp(v: dict[str, Any]) -> str | None:
    host = v.get("host") or ""
    # The same rule as the backend: a host is neither a URL nor user@host:port.
    if "/" in host or "@" in host or ":" in host or any(c.isspace() for c in host):
        return "--host takes the bare host name or address, without a scheme, user, port or path."
    port = v.get("port")
    if port is not None and not 1 <= port <= 65535:
        return "--port is between 1 and 65535."
    path = v.get("path") or ""
    if not path.startswith("/") or ".." in path.split("/"):
        return "--path is an absolute path on the server, starting with / and without .. segments."
    problem = _one_of(v, "sftp", "--password", "--private-key-file")
    if problem:
        return problem
    if _given(v, "--passphrase") and not _given(v, "--private-key-file"):
        return "--passphrase needs --private-key-file."
    if _given(v, "--private-key-file"):
        return _pem_problem(v["private_key_file"])
    return None


def _prepare_sftp(ctx: click.Context, v: dict[str, Any], body: dict[str, Any]) -> None:
    body["authType"] = "PRIVATE_KEY" if _given(v, "--private-key-file") else "PASSWORD"


_DRIVE_FOLDER_ID = re.compile(r"^[A-Za-z0-9_-]+$")


def _check_google_drive(v: dict[str, Any]) -> str | None:
    if not _DRIVE_FOLDER_ID.match(v.get("folder_id") or ""):
        return "--folder-id is the folder's Drive ID, letters, digits, - and _ only; it is the last part of the folder's URL."
    problem = _one_of(v, "google-drive", "--key-file", "--key-path")
    if problem:
        return problem
    if _given(v, "--key-file"):
        return _service_account_key_problem(v["key_file"])
    return None


def _service_account_key_problem(local_path: str) -> str | None:
    try:
        key = json.loads(_file_text(local_path))
    except ValueError:
        return f"--key-file {local_path} is not JSON."
    if (
        not isinstance(key, dict)
        or not key.get("client_email")
        or not key.get("private_key")
    ):
        return f"--key-file {local_path} is not a service account key: it has no client_email and private_key."
    return None


def _prepare_google_drive(
    ctx: click.Context, v: dict[str, Any], body: dict[str, Any]
) -> Callable[[], None] | None:
    if not _given(v, "--key-file"):
        return None
    body["keyPath"], created = _upload_key_file(ctx, body["name"], v["key_file"])
    return lambda: _discard_upload(ctx, created)


def _file_text(local_path: str) -> str:
    try:
        with open(local_path, encoding="utf-8") as handle:
            return handle.read()
    except UnicodeDecodeError as exc:
        raise click.ClickException(
            f"{local_path} is not UTF-8 text; a key file is a PEM or JSON text file."
        ) from exc
    except OSError as exc:
        raise click.ClickException(f"Could not read {local_path}: {exc}") from exc


# The upload path is built from the connector name, so the name must not be able
# to walk out of Resources/datasources/.
_UPLOAD_NAME = re.compile(r"^[A-Za-z0-9_-]+$")


def _upload_key_file(
    ctx: click.Context, connector_name: str, local_path: str
) -> tuple[str, list[str]]:
    """Upload a key file to ``Resources/datasources/<connector>/`` of the project.

    A file already there belongs to an existing data source, so it is never replaced.

    Returns:
        The HopsFS path to send and the project-relative paths this call created, the file first, to undo it by.
    """
    if not _UPLOAD_NAME.match(connector_name):
        raise click.ClickException(
            f"--key-file needs a data source name of letters, digits, - and _, not {connector_name!r}; "
            "upload the key yourself and pass --key-path instead."
        )
    project = session.get_project(ctx)
    target_dir = f"Resources/datasources/{connector_name}"
    relative = f"{target_dir}/{os.path.basename(local_path)}"
    dataset_api = project.get_dataset_api()
    created: list[str] = []
    try:
        if dataset_api.exists(relative):
            raise click.ClickException(
                f"{relative} already exists in the project; pass --key-path "
                f"/Projects/{project.name}/{relative} to reuse it, or choose another name."
            )
        for directory in (os.path.dirname(target_dir), target_dir):
            if not dataset_api.exists(directory):
                dataset_api.mkdir(directory)
                if directory == target_dir:
                    created.append(directory)
        dataset_api.upload(local_path, target_dir, overwrite=False)
        created.insert(0, relative)
    except click.ClickException:
        _discard_upload(ctx, created)
        raise
    except Exception as exc:  # noqa: BLE001
        _discard_upload(ctx, created)
        raise click.ClickException(f"Key upload failed: {exc}") from exc
    output.info("Uploaded key to %s", relative)
    return f"/Projects/{project.name}/{relative}", created


def _discard_upload(ctx: click.Context, created: list[str]) -> None:
    """Remove what an upload created, the file before its directory."""
    dataset_api = session.get_project(ctx).get_dataset_api()
    for relative in created:
        try:
            dataset_api.remove(relative)
        except Exception as exc:  # noqa: BLE001
            output.warn("Could not remove the uploaded %s: %s", relative, exc)


_ARGS = _Opt(
    "--argument",
    "arguments",
    'Extra connector argument as "key=value". Repeat for several.',
    kind="args",
)
_OPTIONS = _Opt(
    "--option",
    "options",
    'Extra client property as "key=value". Repeat for several.',
    kind="args",
)
_KEY_PATH_HELP = (
    "Service-account key file, as a full HopsFS path "
    "(/Projects/<project>/Resources/key.json)."
)

_SPECS: dict[str, _Spec] = {
    "hopsfs": _Spec(
        "featurestoreHopsfsConnectorDTO",
        "HOPSFS",
        "Register a HopsFS connector over a project dataset.",
        (
            _Opt(
                "--dataset",
                "datasetName",
                "Dataset the connector reads and writes.",
                required=True,
            ),
        ),
    ),
    "redshift": _Spec(
        "featurestoreRedshiftConnectorDTO",
        "REDSHIFT",
        "Register an Amazon Redshift connector.",
        (
            _Opt(
                "--cluster-identifier",
                "clusterIdentifier",
                "Redshift cluster identifier.",
                required=True,
            ),
            _Opt(
                "--endpoint",
                "databaseEndpoint",
                "Cluster endpoint, without the port.",
                required=True,
            ),
            _Opt("--database", "databaseName", "Database name.", required=True),
            _Opt("--port", "databasePort", "Database port.", required=True, kind="int"),
            _Opt(
                "--user",
                "databaseUserName",
                "Database user. Required unless --auto-create.",
            ),
            _Opt(
                "--password",
                "databasePassword",
                "Database password. Not with --iam-role.",
                secret=True,
            ),
            _Opt("--iam-role", "iamRole", "IAM role to assume instead of a password."),
            _Opt("--group", "databaseGroup", "Database group."),
            _Opt("--driver", "databaseDriver", "JDBC driver class."),
            _Opt("--table", "tableName", "Default table."),
            _Opt(
                "--auto-create",
                "autoCreate",
                "Let Redshift create the user on connect.",
                kind="flag",
            ),
            _ARGS,
        ),
        check=_check_redshift,
    ),
    "adls": _Spec(
        "featurestoreADLSConnectorDTO",
        "ADLS",
        "Register an Azure Data Lake Storage connector.",
        (
            _Opt(
                "--account-name", "accountName", "Storage account name.", required=True
            ),
            _Opt(
                "--generation",
                "generation",
                "ADLS generation, 1 or 2.",
                required=True,
                kind="int",
            ),
            _Opt(
                "--container-name",
                "containerName",
                "Container name. Required for --generation 2.",
            ),
            _Opt(
                "--directory-id",
                "directoryId",
                "Azure AD directory (tenant) id.",
                required=True,
            ),
            _Opt(
                "--application-id",
                "applicationId",
                "Application (client) id.",
                required=True,
            ),
            _Opt(
                "--service-credential",
                "serviceCredential",
                "Service principal credential.",
                required=True,
                secret=True,
            ),
        ),
        check=_check_adls,
    ),
    "kafka": _Spec(
        "featureStoreKafkaConnectorDTO",
        "KAFKA",
        "Register an external Kafka connector.",
        (
            _Opt(
                "--bootstrap-servers",
                "bootstrapServers",
                "Comma-separated broker list.",
                required=True,
            ),
            _Opt(
                "--security-protocol",
                "securityProtocol",
                "Broker security protocol.",
                required=True,
                choices=("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"),
            ),
            _Opt(
                "--ssl-truststore-location",
                "sslTruststoreLocation",
                "Truststore, as a full HopsFS path. Required for SSL.",
            ),
            _Opt(
                "--ssl-truststore-password",
                "sslTruststorePassword",
                "Truststore password.",
                secret=True,
            ),
            _Opt(
                "--ssl-keystore-location",
                "sslKeystoreLocation",
                "Keystore, as a full HopsFS path. Required for SSL.",
            ),
            _Opt(
                "--ssl-keystore-password",
                "sslKeystorePassword",
                "Keystore password.",
                secret=True,
            ),
            _Opt(
                "--ssl-key-password",
                "sslKeyPassword",
                "Key password. Required for SSL.",
                secret=True,
            ),
            _Opt(
                "--ssl-endpoint-identification-algorithm",
                "sslEndpointIdentificationAlgorithm",
                'Endpoint identification algorithm. "" turns hostname verification off.',
                # The backend upper-cases this without a null check, so omitting it
                # answers 500 rather than a validation error.
                default="HTTPS",
                choices=("HTTPS", ""),
            ),
            _Opt(
                "--external",
                "externalKafka",
                "Cluster is outside Hopsworks.",
                kind="flag",
            ),
            _OPTIONS,
        ),
        check=_check_kafka,
    ),
    "gcs": _Spec(
        "featureStoreGcsConnectorDTO",
        "GCS",
        "Register a Google Cloud Storage connector.",
        (
            _Opt("--bucket", "bucket", "GCS bucket.", required=True),
            _Opt("--key-path", "keyPath", _KEY_PATH_HELP, required=True),
            _Opt(
                "--algorithm",
                "algorithm",
                "Customer-supplied encryption algorithm.",
                choices=("AES256",),
            ),
            _Opt(
                "--encryption-key",
                "encryptionKey",
                "Customer-supplied encryption key. Required with --algorithm.",
                secret=True,
            ),
            _Opt(
                "--encryption-key-hash",
                "encryptionKeyHash",
                "Hash of the encryption key. Required with --algorithm.",
            ),
        ),
        check=_check_gcs,
    ),
    "opensearch": _Spec(
        "featurestoreOpensearchConnectorDTO",
        "OPENSEARCH",
        "Register an OpenSearch connector.",
        (
            _Opt("--host", "host", "OpenSearch host.", required=True),
            _Opt("--port", "port", "OpenSearch port.", required=True, kind="int"),
            _Opt("--scheme", "scheme", "http or https.", choices=("http", "https")),
            _Opt("--user", "username", "User name."),
            _Opt("--password", "password", "Password.", secret=True),
            _Opt(
                "--truststore-path",
                "trustStorePath",
                "Truststore, as a full HopsFS path.",
            ),
            _Opt(
                "--truststore-password",
                "trustStorePassword",
                "Truststore password.",
                secret=True,
            ),
            _Opt(
                "--tls-verify/--no-tls-verify",
                "verify",
                "Verify the OpenSearch certificate; the server verifies when unset.",
                kind="bool",
            ),
            _ARGS,
        ),
    ),
    "elasticsearch": _Spec(
        "featurestoreElasticsearchConnectorDTO",
        "ELASTICSEARCH",
        "Register an Elasticsearch connector.",
        (
            _Opt(
                "--host",
                "host",
                "Elasticsearch host, without scheme or port.",
                required=True,
            ),
            _Opt("--port", "port", "HTTP port; 9200 when unset.", kind="int"),
            _Opt(
                "--scheme",
                "scheme",
                "http or https; https when unset.",
                choices=("http", "https"),
            ),
            _Opt(
                "--auth-type",
                "authType",
                "NONE, BASIC or API_KEY; when unset, BASIC with --user, API_KEY with only --api-key, else NONE.",
                choices=("NONE", "BASIC", "API_KEY"),
            ),
            _Opt("--user", "username", "User name for BASIC authentication."),
            _Opt(
                "--password",
                "password",
                "Password for BASIC authentication.",
                secret=True,
            ),
            _Opt(
                "--api-key",
                "apiKey",
                "Encoded API key for API_KEY authentication.",
                secret=True,
            ),
            _Opt(
                "--default-index",
                "defaultIndex",
                "Index, alias, data stream or pattern read when none is given.",
            ),
            _Opt(
                "--truststore-path",
                "trustStorePath",
                "JKS truststore with the cluster's CA, as a full HopsFS path.",
            ),
            _Opt(
                "--truststore-password",
                "trustStorePassword",
                "Truststore password.",
                secret=True,
            ),
            _Opt(
                "--tls-verify/--no-tls-verify",
                "verify",
                "Verify the server certificate and hostname; verified when unset.",
                kind="bool",
            ),
            _ARGS,
        ),
        check=_check_elasticsearch,
    ),
    "sql": _Spec(
        "featurestoreSqlConnectorDTO",
        "SQL",
        "Register a SQL database connector.",
        (
            _Opt(
                "--database-type",
                "databaseType",
                "Database engine.",
                required=True,
                choices=(
                    "MYSQL",
                    "POSTGRESQL",
                    "ORACLE",
                    "CLICKHOUSE",
                    "TERADATA",
                    "SQLSERVER",
                ),
            ),
            _Opt(
                "--credentials-mode",
                "credentialsMode",
                "SHARED stores one set of credentials on the data source for every member; "
                "PROVIDED (ORACLE only) stores none, and each member adds their own with "
                "`hops datasource credentials set`.",
                choices=("SHARED", "PROVIDED"),
                default="SHARED",
            ),
            _Opt(
                "--host",
                "host",
                "Database host. Required, except for ORACLE with --wallet-path or "
                "--credentials-mode PROVIDED.",
            ),
            _Opt(
                "--port",
                "port",
                "Database port; the HTTP interface port (8123) for CLICKHOUSE, 1025 for TERADATA, 1433 for SQLSERVER.",
                required=True,
                kind="int",
            ),
            _Opt(
                "--database",
                "database",
                "Database name; the service name, SID or TNS alias for ORACLE.",
                required=True,
            ),
            _Opt("--user", "user", "Database user. Required with SHARED credentials."),
            _Opt("--password", "password", "Database password.", secret=True),
            _Opt(
                "--wallet-path",
                "walletPath",
                "Oracle wallet, as a full HopsFS path. Replaces --host.",
            ),
            _Opt(
                "--wallet-password",
                "walletPassword",
                "Oracle wallet password.",
                secret=True,
            ),
            _ARGS,
        ),
        check=_check_sql,
    ),
    "sap-hana": _Spec(
        "featureStoreSapHanaConnectorDTO",
        "SAP_HANA",
        "Register an SAP HANA connector.",
        (
            _Opt("--host", "host", "HANA host.", required=True),
            _Opt("--port", "port", "HANA port.", kind="int"),
            _Opt("--database", "database", "Database name."),
            _Opt("--schema", "schema", "Schema name."),
            _Opt("--table", "table", "Default table."),
            _Opt("--user", "user", "User name.", required=True),
            _Opt("--password", "password", "Password.", required=True, secret=True),
            _Opt("--application", "application", "Application name reported to HANA."),
            _ARGS,
        ),
    ),
    "unity-catalog": _Spec(
        "featurestoreUnityCatalogConnectorDTO",
        "UNITY_CATALOG",
        "Register a Databricks Unity Catalog connector.",
        (
            _Opt(
                "--workspace-url",
                "workspaceUrl",
                "Databricks workspace URL.",
                required=True,
            ),
            _Opt(
                "--auth-method",
                "authMethod",
                "Authentication method.",
                default="PAT",
                choices=("PAT", "OAUTH_M2M"),
            ),
            _Opt(
                "--access-token",
                "accessToken",
                "Personal access token, for --auth-method PAT.",
                secret=True,
            ),
            _Opt(
                "--oauth-endpoint",
                "oauthEndpoint",
                "Where the service principal is registered, for --auth-method OAUTH_M2M.",
                choices=("WORKSPACE", "ACCOUNT"),
            ),
            _Opt(
                "--client-id",
                "clientId",
                "Service principal id, for --auth-method OAUTH_M2M.",
            ),
            _Opt(
                "--client-secret",
                "clientSecret",
                "Service principal secret, for --auth-method OAUTH_M2M.",
                secret=True,
            ),
            _Opt(
                "--account-id",
                "accountId",
                "Databricks account id (a UUID), for --oauth-endpoint ACCOUNT.",
            ),
            _Opt(
                "--account-host",
                "accountHost",
                "Databricks account host, for --oauth-endpoint ACCOUNT.",
            ),
            _Opt(
                "--default-catalog",
                "defaultCatalog",
                "Catalog used when a query names none.",
            ),
            _Opt("--aws-region", "awsRegion", "AWS region of the workspace."),
            _ARGS,
        ),
        check=_check_unity_catalog,
    ),
    "glue": _Spec(
        "featurestoreGlueConnectorDTO",
        "GLUE",
        "Register an AWS Glue Data Catalog connector.",
        (
            _Opt("--database", "database", "Glue database.", required=True),
            _Opt("--region", "region", "AWS region.", required=True),
            _Opt(
                "--catalog-id",
                "catalogId",
                "Glue catalog id; defaults to the account's.",
            ),
            _Opt("--iam-role", "iamRole", "IAM role to assume. Not with access keys."),
            _Opt("--access-key", "accessKey", "AWS access key id."),
            _Opt("--secret-key", "secretKey", "AWS secret access key.", secret=True),
            _Opt("--session-token", "sessionToken", "AWS session token.", secret=True),
            _ARGS,
        ),
        check=_check_glue,
    ),
    "google-sheets": _Spec(
        "featurestoreGoogleSheetsConnectorDTO",
        "GOOGLE_SHEETS",
        "Register a Google Sheets connector.",
        (
            _Opt(
                "--spreadsheet-id",
                "spreadsheetId",
                "Spreadsheet id from its URL. Optional; a feature group can set its own.",
            ),
            _Opt("--key-path", "keyPath", _KEY_PATH_HELP, required=True),
        ),
    ),
    "rest": _Spec(
        "featurestoreRESTConnectorDTO",
        "REST",
        "Register a REST API connector.",
        (
            _Opt(
                "--base-url",
                "clientConfig.baseUrl",
                "Base URL every request is built on.",
                required=True,
            ),
            _Opt(
                "--auth-type",
                "authConfig.authType",
                "How requests authenticate.",
                required=True,
                choices=tuple(_REST_AUTH_NEEDS),
            ),
            _Opt(
                "--api-key",
                "authConfig.apiKey",
                "API key, for --auth-type API_KEY.",
                secret=True,
            ),
            _Opt(
                "--bearer-token",
                "authConfig.bearerToken",
                "Token, for --auth-type BEARER_TOKEN.",
                secret=True,
            ),
            _Opt(
                "--user",
                "authConfig.username",
                "User name, for --auth-type HTTP_BASIC.",
            ),
            _Opt(
                "--password",
                "authConfig.password",
                "Password, for --auth-type HTTP_BASIC.",
                secret=True,
            ),
            _Opt(
                "--client-id",
                "authConfig.clientId",
                "Client id, for --auth-type OAUTH2_CLIENT.",
            ),
            _Opt(
                "--client-secret",
                "authConfig.clientSecret",
                "Client secret, for --auth-type OAUTH2_CLIENT.",
                secret=True,
            ),
            _Opt(
                "--access-token",
                "authConfig.accessToken",
                "Access token, for --auth-type OAUTH2_CLIENT.",
                secret=True,
            ),
            _Opt(
                "--access-token-url",
                "authConfig.accessTokenUrl",
                "Token endpoint, for --auth-type OAUTH2_CLIENT.",
            ),
            _Opt(
                "--token-timeout-minutes",
                "authConfig.defaultTokenTimeoutMinutes",
                "Minutes before a fetched token is refreshed.",
                kind="int",
            ),
        ),
        check=_check_rest,
        epilog="Example: hops datasource create rest weather --base-url https://api.example.com --auth-type API_KEY --api-key KEY",
    ),
    "crm": _Spec(
        "featurestoreCRMConnectorDTO",
        "CRM",
        "Register a CRM or analytics connector.",
        (
            _Opt(
                "--crm-type",
                "crmType",
                "Which service to connect to; it decides which other options apply.",
                required=True,
                choices=tuple(_CRM_NEEDS),
            ),
            _Opt(
                "--api-key",
                "apiKey",
                "API key or token. Required except for GOOGLE_ADS, GOOGLE_ANALYTICS and SHOPIFY.",
                secret=True,
            ),
            _Opt("--user", "username", "User name, for SALESFORCE."),
            _Opt("--password", "password", "Password, for SALESFORCE.", secret=True),
            _Opt("--account-id", "accountId", "Ad account id, for FACEBOOK_ADS."),
            _Opt("--domain", "domain", "Account domain, for FRESHDESK."),
            _Opt(
                "--key-path",
                "keyPath",
                "Service-account key file as a full HopsFS path, for GOOGLE_ADS and GOOGLE_ANALYTICS.",
            ),
            _Opt("--property-id", "propertyId", "Property id, for GOOGLE_ANALYTICS."),
            _Opt(
                "--dev-token",
                "devToken",
                "Developer token, for GOOGLE_ADS.",
                secret=True,
            ),
            _Opt("--customer-id", "customerId", "Customer id, for GOOGLE_ADS."),
            _Opt(
                "--impersonated-email",
                "impersonatedEmail",
                "Impersonated user, for GOOGLE_ADS.",
            ),
            _Opt(
                "--refresh-token",
                "refreshToken",
                "Refresh token, for GOOGLE_ADS.",
                secret=True,
            ),
            _Opt("--shop-url", "shopUrl", "Shop URL, for SHOPIFY."),
            _Opt(
                "--private-app-password",
                "privateAppPassword",
                "Private app password, for SHOPIFY. Or pass --client-id and --client-secret.",
                secret=True,
            ),
            _Opt(
                "--client-id",
                "clientId",
                "App client ID, for SHOPIFY: each run mints a token valid 24 h from issuance. "
                "The shop URL must then be https://<shop>.myshopify.com.",
            ),
            _Opt(
                "--client-secret",
                "clientSecret",
                "App client secret, for SHOPIFY with --client-id.",
                secret=True,
            ),
        ),
        check=_check_crm,
    ),
    "mongodb": _Spec(
        "featurestoreMongoConnectorDTO",
        "MONGODB",
        "Register a MongoDB connector.",
        (
            _Opt(
                "--connection-string",
                "connectionString",
                "mongodb:// or mongodb+srv:// URI without credentials; "
                "pass those as --user and --password.",
                required=True,
            ),
            _Opt("--database", "database", "Database name.", required=True),
            _Opt("--collection", "collection", "Default collection."),
            _Opt("--user", "user", "Database user."),
            _Opt(
                "--password",
                "password",
                "Database password, kept in the Hopsworks secret store.",
                secret=True,
            ),
            _Opt(
                "--auth-source", "authSource", "authSource URI parameter, e.g. admin."
            ),
            _Opt(
                "--auth-mechanism",
                "authMechanism",
                "authMechanism URI parameter, e.g. SCRAM-SHA-256.",
            ),
            _OPTIONS,
        ),
        check=_check_mongodb,
    ),
    "hopsworks": _Spec(
        "featurestoreHopsworksConnectorDTO",
        "HOPSWORKS",
        "Register a connector to a project on another Hopsworks cluster.",
        (
            _Opt(
                "--host",
                "host",
                "Host name or IP address of the remote cluster, without scheme or port.",
                required=True,
            ),
            _Opt("--port", "port", "HTTPS port; 443 when unset.", kind="int"),
            _Opt(
                "--project",
                "project",
                "Project on the remote cluster that the API key belongs to.",
                required=True,
            ),
            _Opt(
                "--api-key",
                "apiKey",
                "API key on the remote cluster with the PROJECT and FEATURESTORE scopes.",
                required=True,
                secret=True,
            ),
            _Opt(
                "--tls-verify/--no-tls-verify",
                "verify",
                "Verify the remote cluster's certificate and host name; verified when unset.",
                kind="bool",
            ),
        ),
        check=_check_hopsworks,
    ),
    "gmail": _Spec(
        "featurestoreGmailConnectorDTO",
        "GMAIL",
        "Register a Gmail mailbox. Copy it into a feature group with `hops datasource sync`.",
        (
            _Opt(
                "--mailbox", "mailbox", "Email address of the mailbox.", required=True
            ),
            _Opt(
                "--auth-type",
                "authType",
                "OAUTH for a refresh token granted by the mailbox owner, SERVICE_ACCOUNT for "
                "a Workspace service account with domain-wide delegation.",
                required=True,
                choices=tuple(_GMAIL_AUTH_NEEDS),
            ),
            _Opt("--client-id", "clientId", "OAuth client id, for --auth-type OAUTH."),
            _Opt(
                "--client-secret",
                "clientSecret",
                "OAuth client secret, for --auth-type OAUTH.",
                secret=True,
            ),
            _Opt(
                "--refresh-token",
                "refreshToken",
                "OAuth refresh token with the gmail.readonly scope, for --auth-type OAUTH.",
                secret=True,
            ),
            _Opt(
                "--key-path",
                "keyPath",
                "HopsFS path of the service account's JSON key, for --auth-type SERVICE_ACCOUNT. "
                "Hopsworks stores its contents, so the file can be deleted afterwards.",
            ),
        ),
        check=_check_gmail,
    ),
    "outlook": _Spec(
        "featurestoreOutlookConnectorDTO",
        "OUTLOOK",
        "Register an Outlook mailbox, read through Microsoft Graph. Copy it into a feature group with `hops datasource sync`.",
        (
            _Opt(
                "--mailbox", "mailbox", "Email address of the mailbox.", required=True
            ),
            _Opt(
                "--auth-type",
                "authType",
                "OAUTH for a refresh token granted by the mailbox owner, CLIENT_CREDENTIALS for "
                "an app with the Mail.Read application permission in the mailbox's tenant.",
                required=True,
                choices=("OAUTH", "CLIENT_CREDENTIALS"),
            ),
            _Opt(
                "--tenant-id",
                "tenantId",
                "Microsoft Entra tenant id or domain; defaults to common for --auth-type OAUTH.",
            ),
            _Opt(
                "--client-id",
                "clientId",
                "Application (client) id of the app registration.",
                required=True,
            ),
            _Opt(
                "--client-secret",
                "clientSecret",
                "Client secret; required for --auth-type CLIENT_CREDENTIALS, omitted for a public client.",
                secret=True,
            ),
            _Opt(
                "--refresh-token",
                "refreshToken",
                "Refresh token granted with Mail.Read offline_access, for --auth-type OAUTH.",
                secret=True,
            ),
        ),
        check=_check_outlook,
    ),
    "bigquery": _Spec(
        "featurestoreBigqueryConnectorDTO",
        "BIGQUERY",
        "Register a Google BigQuery connector.",
        (
            _Opt(
                "--parent-project",
                "parentProject",
                "GCP project billed for the query.",
                required=True,
            ),
            _Opt("--key-path", "keyPath", _KEY_PATH_HELP, required=True),
            _Opt("--project-id", "queryProject", "GCP project of the table to read."),
            _Opt("--dataset", "dataset", "Dataset that contains the table."),
            _Opt("--query-table", "queryTable", "Default table to read."),
            _Opt(
                "--materialization-dataset",
                "materializationDataset",
                "Dataset that materialized query results are written to. "
                "Required when no project, dataset or table is given.",
            ),
            _ARGS,
        ),
        check=_check_bigquery,
    ),
    "sharepoint": _Spec(
        "featurestoreSharePointConnectorDTO",
        "SHAREPOINT",
        "Register a SharePoint Online site, to copy or sync its library folders into datasets.",
        (
            _Opt(
                "--tenant-id",
                "tenantId",
                "Directory (tenant) id of the Microsoft Entra ID tenant.",
                required=True,
            ),
            _Opt(
                "--client-id",
                "clientId",
                "Application (client) id of the Entra ID app registration.",
                required=True,
            ),
            _Opt(
                "--client-secret",
                "clientSecret",
                "Client secret of the app registration.",
                required=True,
                secret=True,
            ),
            _Opt(
                "--site-url",
                "siteUrl",
                "Site URL, e.g. https://contoso.sharepoint.com/sites/Finance.",
                required=True,
            ),
            _Opt(
                "--site-id",
                "siteId",
                "Graph site id, for an app granted Sites.Selected that cannot look the site up by URL.",
            ),
            _Opt(
                "--cloud",
                "cloud",
                "Microsoft cloud of the tenant; GLOBAL when unset.",
                choices=("GLOBAL", "US_GOV", "CHINA"),
            ),
        ),
        epilog="Copy or sync folders with `hops datasource sharepoint`.",
    ),
    "sftp": _Spec(
        "featurestoreSftpConnectorDTO",
        "SFTP",
        "Register an SFTP server, to copy its files into datasets with `hops datasource ingest-files`.",
        (
            _Opt(
                "--host",
                "host",
                "Host name or address of the server, without a scheme or a path.",
                required=True,
            ),
            _Opt("--port", "port", "TCP port of the server.", kind="int", default=22),
            _Opt("--username", "username", "User to log in as.", required=True),
            _Opt(
                "--path",
                "path",
                "Absolute root path on the server; ingest-files prefixes are relative to it.",
                default="/",
            ),
            _Opt(
                "--password",
                "password",
                "Password of the user. Alternative to --private-key-file.",
                secret=True,
            ),
            _Opt(
                "--private-key-file",
                "privateKey",
                "Local PEM private key of the user, read and stored in Hopsworks. Alternative to --password.",
                kind="file",
            ),
            _Opt(
                "--passphrase",
                "passphrase",
                "Passphrase of an encrypted private key.",
                secret=True,
            ),
        ),
        check=_check_sftp,
        prepare=_prepare_sftp,
        epilog="Copy files with `hops datasource ingest-files`; the data source holds no tables.",
    ),
    "google-drive": _Spec(
        "featurestoreGoogleDriveConnectorDTO",
        "GOOGLE_DRIVE",
        "Register a Google Drive folder, to copy its files into datasets with `hops datasource ingest-files`.",
        (
            _Opt(
                "--key-file",
                "keyPath",
                "Local JSON key of the service account; uploaded to "
                "Resources/datasources/<name>/ in the project. Alternative to --key-path.",
                kind="path",
            ),
            _Opt(
                "--key-path",
                "keyPath",
                "Service-account key already in the project, as a full HopsFS path. "
                "Alternative to --key-file.",
            ),
            _Opt(
                "--folder-id",
                "folderId",
                "ID of the Drive folder shared with the service account, the last part of its URL.",
                required=True,
            ),
            _Opt("--folder-name", "folderName", "Display name of the folder."),
        ),
        check=_check_google_drive,
        prepare=_prepare_google_drive,
        epilog="Copy files with `hops datasource ingest-files`; the data source holds no tables.",
    ),
}


def _set_path(body: dict[str, Any], path: str, value: Any) -> None:
    """Assign ``value`` at a dotted ``path``, creating the objects it walks through."""
    keys = path.split(".")
    for key in keys[:-1]:
        body = body.setdefault(key, {})
    body[keys[-1]] = value


# Connector arguments are stored in a plain-text column and returned by the API,
# so a credential must not travel in one (Kafka's sasl.jaas.config is the usual
# offender); the connector's own secret options go to the secret store instead.
_CREDENTIAL_KEY = re.compile(
    r"(?i)(password|passwd|secret|token|credential|jaas|api[._-]?key|private[._-]?key)"
)


def _parse_arguments(flag: str, values: tuple[str, ...]) -> list[dict[str, str]]:
    """Turn repeated ``key=value`` options into the list of name/value pairs connectors take."""
    parsed = []
    for item in values:
        key, sep, value = item.partition("=")
        if not sep or not key:
            raise click.BadParameter(
                f'expected "key=value", got {item!r}', param_hint=flag
            )
        if _CREDENTIAL_KEY.search(key):
            raise click.BadParameter(
                f"{key!r} looks like a credential, and connector arguments are stored "
                f"and returned in plain text; use the connector's own secret options.",
                param_hint=flag,
            )
        parsed.append({"name": key, "value": value})
    return parsed


def _option(opt: _Opt, connector: str) -> Callable[[Any], Any]:
    """The ``click.option`` decorator for one spec option of ``connector``."""
    if opt.secret:
        return _secret_option(connector, opt.flag, opt.help, opt.required)
    kwargs: dict[str, Any] = {"help": opt.help}
    if opt.kind == "flag":
        return click.option(opt.flag, is_flag=True, **kwargs)
    if opt.kind == "bool":
        return click.option(opt.flag, default=None, **kwargs)
    if opt.kind == "args":
        return click.option(opt.flag, multiple=True, **kwargs)
    if opt.kind in ("file", "path"):
        return click.option(
            opt.flag, type=click.Path(exists=True, dir_okay=False), **kwargs
        )
    if opt.choices:
        kwargs["type"] = click.Choice(opt.choices, case_sensitive=False)
    elif opt.kind == "int":
        kwargs["type"] = int
    # Click 8.3 and later read an explicit ``default=None`` as "None is a valid
    # value" and stop enforcing ``required``, so the default is only passed when
    # there is one.
    if opt.default is not None:
        kwargs.update(default=opt.default, show_default=True)
    return click.option(opt.flag, required=opt.required, **kwargs)


def _build_create_command(name: str, spec: _Spec) -> click.Command:
    """Build the ``create <name>`` command for one connector type."""

    def run(
        ctx: click.Context,
        connector_name: str,
        description: str,
        test: bool,
        **values: Any,
    ) -> None:
        problem = spec.check(values) if spec.check else None
        if problem:
            # A refused credential that arrived from the environment is invisible
            # on the command line, so say where it came from.
            from_env = [
                f"{opt.flag} came from ${_env(name, opt.flag)}"
                for opt in spec.opts
                if opt.secret
                and opt.flag in problem
                and ctx.get_parameter_source(_dest(opt.flag))
                is ParameterSource.ENVIRONMENT
            ]
            if from_env:
                problem += " (" + "; ".join(from_env) + ")"
            raise click.UsageError(problem, ctx)
        body: dict[str, Any] = {
            "type": spec.dto,
            "name": connector_name,
            "storageConnectorType": spec.connector_type,
            "description": description,
        }
        for opt in spec.opts:
            value = values.get(_dest(opt.flag))
            if value is None or value == () or (opt.kind == "flag" and not value):
                continue
            if opt.kind == "path":
                continue
            if opt.kind == "args":
                value = _parse_arguments(opt.flag, value)
            elif opt.kind == "file":
                value = _file_text(value)
            _set_path(body, opt.json, value)
        undo = spec.prepare(ctx, values, body) if spec.prepare else None
        try:
            if test:
                _test_connector(ctx, body)
            else:
                _create_connector(ctx, body)
        except BaseException:
            if undo:
                undo()
            raise
        if test and undo:
            undo()

    # Click renders a command's docstring as its help, so the docstring is the
    # summary alone; the options carry their own help and the parameters are
    # generated, which leaves nothing for an Args section to say.
    run.__doc__ = spec.summary
    cmd = click.pass_context(run)
    cmd = click.option("--description", default="", help="Free-form description.")(cmd)
    cmd = click.option(
        "--test",
        is_flag=True,
        help="Only test the connection; create nothing. Exits 1 when it fails.",
    )(cmd)
    for opt in reversed(spec.opts):
        cmd = _option(opt, name)(cmd)
    cmd = click.argument("connector_name", metavar="NAME")(cmd)
    return click.command(name, short_help=spec.summary, epilog=spec.epilog or None)(cmd)


for _name, _spec in _SPECS.items():
    connector_create.add_command(_build_create_command(_name, _spec))

# endregion


# region Member credentials
#
# A data source created with ``--credentials-mode PROVIDED`` stores no credentials.
# Each member stores their own in their account and binds them to the data source,
# so every command here acts on the caller's binding only.


@datasource_group.group("credentials")
def connector_credentials() -> None:
    """Your own credentials for a data source with provided credentials."""


_CREDENTIAL_PAIRS = (
    ("--user", "--user-env-var"),
    ("--password", "--password-secret"),
    ("--wallet-password", "--wallet-password-secret"),
)


def _credential_options(command: Callable[..., Any]) -> Callable[..., Any]:
    """The options ``set`` and ``validate`` share: each credential by value or by account entry name."""
    options = (
        click.option(
            "--user", help="Database username; saved as an env var in your account."
        ),
        click.option(
            "--user-env-var",
            help="Name of an env var in your account holding the username, or to save it under. "
            "Default: the one already bound when --user is not given, else "
            "DS_<NAME>_<feature store id>_USER.",
        ),
        _secret_option(
            "credentials",
            "--password",
            "Database password; saved as a secret in your account.",
        ),
        click.option(
            "--password-secret",
            help="Name of a secret in your account holding the password, or to save it under. "
            "Default: the one already bound when --password is not given, else "
            "ds_<name>_<feature store id>_password.",
        ),
        click.option(
            "--wallet",
            type=click.Path(exists=True, dir_okay=False),
            help="Local Oracle wallet zip; uploaded as a new .datasources/<name>/wallet-<id>.zip "
            "in your home directory in the project, so the wallet you already use stays "
            "untouched until the new one is saved. Without it, the wallet already bound is "
            "kept.",
        ),
        _secret_option(
            "credentials",
            "--wallet-password",
            "Wallet password; saved as a secret in your account.",
        ),
        click.option(
            "--wallet-password-secret",
            help="Name of a secret in your account holding the wallet password, or to save it "
            "under. Default: the one already bound when --wallet-password is not given, else "
            "ds_<name>_<feature store id>_wallet_password.",
        ),
    )
    for option in reversed(options):
        command = option(command)
    return command


def _credential_arguments(
    ctx: click.Context, sc: Any, values: dict[str, Any]
) -> dict[str, Any]:
    """Turn the options into ``set_credentials`` keyword arguments, prompting for a missing password.

    An option not given keeps what is already bound, which ``set_credentials`` fills in.
    """
    for value_flag, name_flag in _CREDENTIAL_PAIRS:
        if _given(values, value_flag) and _given(values, name_flag):
            raise click.UsageError(
                f"{value_flag} and {name_flag} are alternatives; pass one.", ctx
            )
    bound = getattr(sc, "user_credentials", None) or {}
    if not _given(values, "--password") and not _given(values, "--password-secret"):
        if _interactive():
            values["password"] = click.prompt("password", hide_input=True)
        elif not bound.get("password_secret_name"):
            raise click.UsageError(
                "Pass --password (- reads it from stdin), --password-secret, or export "
                f"${_env('credentials', '--password')}.",
                ctx,
            )
    if (
        not _given(values, "--wallet")
        and not bound.get("wallet_path")
        and (
            _given(values, "--wallet-password")
            or _given(values, "--wallet-password-secret")
        )
    ):
        raise click.UsageError(
            "A wallet password needs --wallet, or a wallet already bound.", ctx
        )
    return {
        key: values.get(key) or None
        for key in (
            "user",
            "password",
            "wallet_password",
            "user_env_var",
            "password_secret",
            "wallet_password_secret",
        )
    }


def _provided_connector(ctx: click.Context, name: str) -> Any:
    fs = session.get_feature_store(ctx)
    try:
        ds = fs.get_data_source(name)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Data source '{name}' not found: {exc}") from exc
    sc = getattr(ds, "storage_connector", ds)
    mode = getattr(sc, "credentials_mode", None)
    if mode == "SHARED":
        raise click.ClickException(
            f"Data source '{name}' has shared credentials; its owner sets them on the "
            "data source itself."
        )
    # Only a data source with provided credentials binds a member's own; every
    # other type (SFTP, Gmail, ...) keeps its owner's credentials, set at
    # creation or with set_credentials() and update() in the SDK.
    if mode != "PROVIDED" or not hasattr(sc, "set_credentials"):
        raise click.ClickException(
            f"Data source '{name}' does not take member credentials; its owner sets "
            "them with `hops datasource create`, or with set_credentials() and "
            "update() in the SDK."
        )
    return sc


def _upload_wallet(ctx: click.Context, sc: Any, local_zip: str) -> tuple[str, str]:
    """Stage the wallet under a new name in the caller's own home, where the backend accepts it.

    Returns:
        The HopsFS path to bind and the project-relative path to remove it by.
    """
    import hopsworks

    project = session.get_project(ctx)
    try:
        username = hopsworks.get_users_api()._get_current_user().username
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not resolve your username: {exc}") from exc
    target_dir = f"Users/{username}/.datasources/{sc._env_name().lower()}"
    file_name = f"wallet-{uuid.uuid4().hex}.zip"
    dataset_api = project.get_dataset_api()
    try:
        for directory in (os.path.dirname(target_dir), target_dir):
            if not dataset_api.exists(directory):
                dataset_api.mkdir(directory)
        with tempfile.TemporaryDirectory() as tmp:
            staged = os.path.join(tmp, file_name)
            shutil.copyfile(local_zip, staged)
            dataset_api.upload(staged, target_dir)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Wallet upload failed: {exc}") from exc
    relative = f"{target_dir}/{file_name}"
    output.info("Uploaded wallet to %s", relative)
    return f"/Projects/{project.name}/{relative}", relative


def _discard_wallet(ctx: click.Context, relative: str | None) -> None:
    if not relative:
        return
    try:
        session.get_project(ctx).get_dataset_api().remove(relative)
    except Exception as exc:  # noqa: BLE001
        output.warn("Could not remove the uploaded wallet %s: %s", relative, exc)


def _validate(sc: Any, name: str, args: dict[str, Any]) -> dict[str, Any]:
    """The backend's verdict on the credentials, as a click error when they are rejected."""
    try:
        result = sc._validate_credentials(**args)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Validation failed: {exc}") from exc
    if not result.get("valid"):
        code = result.get("errorCode")
        detail = result.get("message") or "the data source rejected the credentials"
        raise click.ClickException(
            f"Data source '{name}' rejected the credentials"
            + (f" ({code})" if code else "")
            + f": {detail}"
        )
    return result


def _binding_rows(binding: dict[str, Any]) -> list[list[Any]]:
    return [
        ["Status", binding.get("status", "?")],
        ["Username env var", binding.get("username_env_var") or "-"],
        ["Password secret", binding.get("password_secret_name") or "-"],
        ["Wallet path", binding.get("wallet_path") or "-"],
        ["Wallet password secret", binding.get("wallet_password_secret_name") or "-"],
        ["Validated at", output.format_ts(binding.get("validated_at"))],
    ]


# D417 asks for an Args entry for **values, which docsig (ignore_kwargs) refuses.
@connector_credentials.command("set")
@click.argument("name")
@_credential_options
@click.pass_context
def credentials_set(ctx: click.Context, name: str, **values: Any) -> None:  # noqa: D417
    """Save your credentials for a data source to your account, once the data source accepts them.

    Nothing is saved when the data source rejects them.
    An option not given keeps what is already bound, so `--password` alone rotates the password and keeps the username and wallet.
    Each credential option is given by value or by account entry name.

    Args:
        ctx: Click context.
        name: Data source name.
    """
    sc = _provided_connector(ctx, name)
    args = _credential_arguments(ctx, sc, values)
    staged = None
    if values.get("wallet"):
        args["wallet_path"], staged = _upload_wallet(ctx, sc, values["wallet"])
    # Once saved, the backend owns the staged wallet and removes the one it replaced.
    try:
        binding = sc.set_credentials(**args)
    except Exception as exc:  # noqa: BLE001
        _discard_wallet(ctx, staged)
        raise click.ClickException(f"Could not save the credentials: {exc}") from exc
    except BaseException:
        _discard_wallet(ctx, staged)
        raise
    output.success("✓ Saved your credentials for %s", name)
    if output.JSON_MODE:
        output.print_json(redact(binding))
    else:
        output.print_table(["FIELD", "VALUE"], _binding_rows(binding))


@connector_credentials.command("validate")
@click.argument("name")
@_credential_options
@click.pass_context
def credentials_validate(ctx: click.Context, name: str, **values: Any) -> None:  # noqa: D417
    """Test your credentials against a data source without saving them.

    A wallet is uploaded under a new name for the test, which reads it from HopsFS,
    and removed again afterwards.
    Each credential option is given by value or by account entry name.

    Args:
        ctx: Click context.
        name: Data source name.
    """
    sc = _provided_connector(ctx, name)
    args = _credential_arguments(ctx, sc, values)
    staged = None
    if values.get("wallet"):
        args["wallet_path"], staged = _upload_wallet(ctx, sc, values["wallet"])
    try:
        result = _validate(sc, name, args)
    finally:
        _discard_wallet(ctx, staged)
    if output.JSON_MODE:
        output.print_json(redact(result))
        return
    output.success("✓ Data source %s accepted the credentials", name)


@connector_credentials.command("show")
@click.argument("name")
@click.pass_context
def credentials_show(ctx: click.Context, name: str) -> None:
    """Show your binding for a data source: status and account entry names, never values.

    Args:
        ctx: Click context.
        name: Data source name.
    """
    sc = _provided_connector(ctx, name)
    try:
        binding = sc.get_credentials()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not read your credentials: {exc}") from exc
    if output.JSON_MODE:
        output.print_json(redact(binding))
        return
    output.print_table(["FIELD", "VALUE"], _binding_rows(binding))


@connector_credentials.command("delete")
@click.argument("name")
@click.option("--yes", is_flag=True, help="Skip confirmation.")
@click.pass_context
def credentials_delete(ctx: click.Context, name: str, yes: bool) -> None:
    """Remove your binding for a data source, its wallet file and its default-named account entries.

    The default env var and secrets (DS_<NAME>_<feature store id>_USER, ds_<name>_<feature store id>_password and ds_<name>_<feature store id>_wallet_password) are deleted from your account; ones you named yourself stay.

    Args:
        ctx: Click context.
        name: Data source name.
        yes: Skip confirmation when True.
    """
    sc = _provided_connector(ctx, name)
    if not yes and not output.JSON_MODE:
        click.confirm(f"Remove your credentials for '{name}'?", abort=True)
    try:
        sc.delete_credentials()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not remove the credentials: {exc}") from exc
    output.success("✓ Removed your credentials for %s", name)


# endregion


@datasource_group.command("delete")
@click.argument("name")
@click.option("--yes", is_flag=True, help="Skip confirmation.")
@click.option(
    "--keep-data",
    is_flag=True,
    help="Keep the offline data its feature groups store on it. Needs Hopsworks 5.3 "
    "or later.",
)
@click.pass_context
def connector_delete(ctx: click.Context, name: str, yes: bool, keep_data: bool) -> None:
    """Delete a storage connector and the feature groups that use it.

    Args:
        ctx: Click context.
        name: Connector name.
        yes: Skip confirmation when True.
        keep_data: Keep the offline data of its feature groups on an S3, GCS or Glue data source.
    """
    fs = session.get_feature_store(ctx)
    if keep_data:
        from hopsworks_common import client

        backend_version = client._backend_before_5_3()
        if backend_version:
            raise click.ClickException(
                f"Hopsworks {backend_version} cannot keep the data of the feature "
                "groups of a deleted data source; it needs Hopsworks 5.3 or later."
            )
    if not yes and not output.JSON_MODE:
        kept = " Their offline data on it is kept." if keep_data else ""
        click.confirm(
            f"Delete connector '{name}' and the feature groups that use it?{kept}",
            abort=True,
        )

    from hopsworks_common.core import rest

    path = ["featurestores", getattr(fs, "id", None), "storageconnectors", name]
    if keep_data:
        # A path of its own, so that a backend without this option answers 404 instead of deleting the data.
        path.append("keepdata")
    try:
        rest._send_request("DELETE", rest._project_path(*path))
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Delete failed: {exc}") from exc
    output.success("✓ Deleted connector %s", name)


@datasource_group.command("databases")
@click.argument("name")
@click.pass_context
def connector_databases(ctx: click.Context, name: str) -> None:
    """List databases visible through a connector.

    Args:
        ctx: Click context.
        name: Connector name.
    """
    fs = session.get_feature_store(ctx)
    try:
        ds = _existing_source(fs, name)
        databases = ds.get_databases()
    except click.ClickException:
        raise
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not list databases: {exc}") from exc
    if output.JSON_MODE:
        output.print_json(databases)
        return
    output.print_table(["DATABASE"], [[db] for db in databases or []])


@datasource_group.command("sync")
@click.argument("name")
@click.option(
    "--feature-group",
    help="Feature group to upsert the emails into; defaults to one named after the mailbox, "
    "e.g. jane_doe_gmails for jane.doe@gmail.com or jane_doe_outlooks for jane.doe@outlook.com.",
)
@click.option(
    "--attachments-path",
    help="Directory inside a dataset for attachment files; defaults to Resources/gmail/<feature group> "
    "or Resources/outlook/<feature group>.",
)
@click.option(
    "--query", help="Gmail search query, as typed in the Gmail search box; Gmail only."
)
@click.option(
    "--label",
    "labels",
    multiple=True,
    help="Gmail label id, e.g. INBOX, or Outlook folder id; repeatable. A message in any of them is copied; "
    "'hops datasource labels' lists them.",
)
@click.option(
    "--strategy",
    type=click.Choice(["INCREMENTAL_TIMESTAMP", "FULL_LOAD"], case_sensitive=False),
    default="INCREMENTAL_TIMESTAMP",
    show_default=True,
    help="INCREMENTAL_TIMESTAMP adds new messages; FULL_LOAD copies them all again and removes the rest.",
)
@click.option("--start-date", help="Earliest receive time to copy, e.g. 2026-01-01.")
@click.option(
    "--schedule",
    type=click.Choice(["hourly", "daily"], case_sensitive=False),
    help="Run at the top of every hour, or daily at 00:00 UTC.",
)
@click.option(
    "--job-name",
    help="Job name; defaults to <data source>_gmail_sync or _outlook_sync.",
)
@click.option("--environment", help="Python environment for the job.")
@click.option(
    "--start/--no-start", default=True, show_default=True, help="Start a run now."
)
@click.pass_context
def connector_sync(
    ctx: click.Context,
    name: str,
    feature_group: str | None,
    attachments_path: str | None,
    query: str | None,
    labels: tuple[str, ...],
    strategy: str,
    start_date: str | None,
    schedule: str | None,
    job_name: str | None,
    environment: str | None,
    start: bool,
) -> None:
    """Create or update a job that copies a Gmail or Outlook data source into a Delta feature group.

    Args:
        ctx: Click context.
        name: Gmail or Outlook data source name.
        feature_group: Feature group name.
        attachments_path: Directory for attachment files.
        query: Gmail search query.
        labels: Gmail label ids or Outlook folder ids; a message in any of them is copied.
        strategy: INCREMENTAL_TIMESTAMP or FULL_LOAD.
        start_date: Earliest receive time to copy.
        schedule: hourly or daily.
        job_name: Job name.
        environment: Python environment for the job.
        start: Start a run now when True.
    """
    from hsfs.storage_connector import OutlookConnector

    fs = session.get_feature_store(ctx)
    try:
        data_source = fs.get_data_source(name)
        if isinstance(data_source.storage_connector, OutlookConnector):
            if query:
                raise click.ClickException(
                    "--query is Gmail only; select Outlook messages with --label folder ids"
                )
            selection = {"folders": list(labels)}
        else:
            selection = {"query": query, "labels": list(labels)}
        job = data_source.sync(
            feature_group_name=feature_group,
            attachments_path=attachments_path,
            **selection,
            loading_strategy=strategy.upper(),
            initial_value=start_date,
            schedule=schedule,
            job_name=job_name,
            environment=environment,
            start=start,
        )
    except click.ClickException:
        raise
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not set up the sync job: {exc}") from exc
    if output.JSON_MODE:
        output.print_json({"job": job.name, "started": start, "schedule": schedule})
        return
    output.success(
        f"Sync job {job.name} saved"
        + (" and running" if start else "")
        + (f", scheduled {schedule}" if schedule else "")
    )


@datasource_group.command("labels")
@click.argument("name")
@click.pass_context
def connector_labels(ctx: click.Context, name: str) -> None:
    """List the Gmail labels or Outlook folders of a data source's mailbox that a sync can select.

    Args:
        ctx: Click context.
        name: Gmail or Outlook data source name.
    """
    fs = session.get_feature_store(ctx)
    try:
        sc = fs.get_data_source(name).storage_connector
        lister = getattr(sc, "get_labels", None) or sc.get_folders
        labels = lister()
    except AttributeError as exc:
        raise click.ClickException(
            f"{name} is not a Gmail or Outlook data source"
        ) from exc
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not list labels: {exc}") from exc
    if output.JSON_MODE:
        output.print_json(labels)
        return
    output.print_table(["ID", "NAME"], [[i, n] for i, n in labels.items()])


@datasource_group.command("sync-jobs")
@click.argument("name")
@click.pass_context
def connector_sync_jobs(ctx: click.Context, name: str) -> None:
    """List the sync jobs of a Gmail or Outlook data source.

    Args:
        ctx: Click context.
        name: Gmail or Outlook data source name.
    """
    fs = session.get_feature_store(ctx)
    try:
        sc = fs.get_data_source(name).storage_connector
        jobs = sc.list_sync_jobs()
    except AttributeError as exc:
        raise click.ClickException(
            f"{name} is not a Gmail or Outlook data source"
        ) from exc
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not list sync jobs: {exc}") from exc
    if output.JSON_MODE:
        output.print_json(
            [
                {
                    "job": j.job_name,
                    "featureGroup": j.feature_group_name,
                    "attachments": j.path,
                    "strategy": j.loading_strategy,
                }
                for j in jobs
            ]
        )
        return
    output.print_table(
        ["JOB", "FEATURE GROUP", "ATTACHMENTS", "STRATEGY"],
        [[j.job_name, j.feature_group_name, j.path, j.loading_strategy] for j in jobs],
    )


@datasource_group.command("tables")
@click.argument("name")
@click.option("--database", help="Database to list tables from.")
@click.pass_context
def connector_tables(ctx: click.Context, name: str, database: str | None) -> None:
    """List tables in a database reachable through a connector.

    Args:
        ctx: Click context.
        name: Connector name.
        database: Database name.
    """
    fs = session.get_feature_store(ctx)
    try:
        ds = _existing_source(fs, name)
        tables = ds.get_tables(database=database)
    except click.ClickException:
        raise
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not list tables: {exc}") from exc

    rows = [
        [
            getattr(t, "table", None) or "?",
            getattr(t, "database", None) or database or "-",
        ]
        for t in tables or []
    ]
    output.print_table(["TABLE", "DATABASE"], rows)


@datasource_group.command("preview")
@click.argument("name")
@click.pass_context
def connector_preview(ctx: click.Context, name: str) -> None:
    """Fetch a small data preview through a connector.

    Args:
        ctx: Click context.
        name: Connector name.
    """
    fs = session.get_feature_store(ctx)
    try:
        ds = _existing_source(fs, name)
        data = ds.get_data()
    except click.ClickException:
        raise
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Preview failed: {exc}") from exc
    if output.JSON_MODE:
        to_dict = getattr(data, "to_dict", None)
        output.print_json(to_dict() if callable(to_dict) else str(data))
        return
    click.echo(str(data))


@datasource_group.command("infer-metadata")
@click.argument("name")
@click.argument("table")
@click.option("--database", help="Database the table lives in (connector-dependent).")
@click.pass_context
def connector_infer_metadata(
    ctx: click.Context, name: str, table: str, database: str | None
) -> None:
    """Use platform intelligence to infer feature metadata for a table.

    Calls the same LLM-backed endpoint as the "Infer metadata" button in the
    UI: suggests a renamed feature name, Hopsworks type, and description per
    column, plus a primary key and event time. Use this before mounting an
    external table as an external feature group, or before creating a new
    feature group from it.

    Args:
        ctx: Click context.
        name: Connector name.
        table: Table name to infer metadata for.
        database: Database that contains the table.
    """
    from hopsworks_common.client.exceptions import PlatformIntelligenceException

    fs = session.get_feature_store(ctx)
    try:
        ds = _existing_source(fs, name)
        tables = ds.get_tables(database=database) or []
    except click.ClickException:
        raise
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not list tables: {exc}") from exc

    match = next((t for t in tables if getattr(t, "table", None) == table), None)
    if match is None:
        raise click.ClickException(
            f"Table '{table}' not found in connector '{name}'"
            + (f" / database '{database}'" if database else "")
        )

    try:
        inferred = match.infer_metadata()
    except PlatformIntelligenceException as exc:
        raise click.ClickException(str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Infer metadata failed: {exc}") from exc

    if output.JSON_MODE:
        output.print_json(inferred.to_dict())
        return

    rows = [
        [f.original_name, f.new_name, f.type, output.first_line(f.description)]
        for f in inferred.features
    ]
    output.print_table(["ORIGINAL", "NEW", "TYPE", "DESCRIPTION"], rows)
    if inferred.suggested_primary_key:
        click.echo(
            f"Suggested primary key: {', '.join(inferred.suggested_primary_key)}"
        )
    if inferred.suggested_event_time:
        click.echo(f"Suggested event time: {inferred.suggested_event_time}")
    if inferred.suggested_description:
        click.echo(f"Suggested description: {inferred.suggested_description}")


@datasource_group.command("platform-intelligence")
@click.pass_context
def connector_platform_intelligence(ctx: click.Context) -> None:
    """Say whether platform intelligence is switched on in this cluster.

    Prints `enabled` or `disabled` and calls no model.
    `infer-metadata` needs it enabled.

    Args:
        ctx: Click context.
    """
    from hopsworks_common.core.variable_api import VariableApi

    session.get_project(ctx)
    try:
        answer = VariableApi()._get_variable("platformIntelligenceEnabled")
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(
            f"Could not read the platform intelligence setting: {exc}"
        ) from exc
    enabled = str(answer).strip().lower() == "true"
    if output.JSON_MODE:
        output.print_json({"enabled": enabled})
        return
    click.echo("enabled" if enabled else "disabled")


# region SharePoint
#
# A SharePoint data source is not read as tables: its syncs copy library folders
# into datasets, so it gets its own command group.


_FILES_SOURCE_TYPES = ("S3", "GCS", "ADLS", "SFTP", "GOOGLE_DRIVE")


def _files_source(ctx: click.Context, name: str) -> Any:
    fs = session.get_feature_store(ctx)
    try:
        sc = fs.get_data_source(name).storage_connector
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Data source '{name}' not found: {exc}") from exc
    if sc is None:
        raise click.ClickException(f"Data source '{name}' not found.")
    if getattr(sc, "type", None) not in _FILES_SOURCE_TYPES:
        raise click.ClickException(
            f"Data source '{name}' is {getattr(sc, 'type', None)}, not S3, GCS, "
            "ADLS, SFTP or Google Drive."
        )
    return sc


def _files_job_dict(job: Any, execution_id: Any = None) -> dict[str, Any]:
    result = {
        "job": job.name,
        "dataset": job.dataset_name,
        "prefix": job.prefix,
        "include": job.include,
        "exclude": job.exclude,
        "mirrorDeletions": job.mirror_deletions,
        "indexFeatureGroup": job.index_feature_group,
        "maxFileSizeMb": job.max_file_size_mb,
        "copyWorkers": job.copy_workers,
        "transformScript": job.transform_script,
        "keepOriginal": job.keep_original,
        "schedule": job.schedule,
    }
    if execution_id is not None:
        result["executionId"] = execution_id
    return result


_FILES_JOB_HEADERS = ["JOB", "DATASET", "PREFIX", "SCHEDULE", "MIRROR", "INDEX"]


def _files_job_rows(jobs: list[Any]) -> list[list[Any]]:
    return [
        [
            j.name,
            j.dataset_name,
            j.prefix or "/",
            j.schedule or "once",
            "yes" if j.mirror_deletions else "no",
            j.index_feature_group or "-",
        ]
        for j in jobs
    ]


@datasource_group.command("ingest-files")
@click.argument("name")
@click.option(
    "--dataset", required=True, help="Dataset the files are copied into (owned or new)."
)
@click.option(
    "--prefix",
    default="",
    help="Prefix inside the bucket, container, SFTP root path or Drive folder, relative to it; everything when unset.",
)
@click.option(
    "--include", multiple=True, help="Glob of files to copy. Repeat for several."
)
@click.option(
    "--exclude", multiple=True, help="Glob of files to skip. Repeat for several."
)
@click.option(
    "--mirror-deletions",
    is_flag=True,
    help="Delete files from the dataset that are gone from the source.",
)
@click.option(
    "--index",
    "index_files",
    is_flag=True,
    help="Keep an index feature group files_<dataset>, one row per file.",
)
@click.option("--index-name", help="Name of the index feature group. Implies --index.")
@click.option(
    "--max-file-size-mb", type=int, help="Skip larger files; unset or 0 for no limit."
)
@click.option(
    "--copy-workers",
    type=click.IntRange(1, 16),
    default=4,
    show_default=True,
    help="Files downloaded at the same time; 1 copies one file at a time.",
)
@click.option(
    "--transform-script",
    help="Path in the project of a .py file whose HopsFileTransformer runs on every file before it is stored, e.g. Resources/transform.py.",
)
@click.option(
    "--keep-original",
    is_flag=True,
    help="With --transform-script: also store each file as it is in the source; outputs go under _transformed/.",
)
@click.option(
    "--cron",
    help="Schedule, a Quartz cron expression in UTC, seconds first, e.g. '0 0 2 ? * *' for daily at 02:00.",
)
@click.option(
    "--name", "job_name", help="Job name; <source>_<dataset>_files when unset."
)
@click.option("--no-run", is_flag=True, help="Create the job without running it.")
@click.pass_context
def connector_ingest_files(
    ctx: click.Context,
    name: str,
    dataset: str,
    prefix: str,
    include: tuple[str, ...],
    exclude: tuple[str, ...],
    mirror_deletions: bool,
    index_files: bool,
    index_name: str | None,
    max_file_size_mb: int | None,
    copy_workers: int,
    transform_script: str | None,
    keep_original: bool,
    cron: str | None,
    job_name: str | None,
    no_run: bool,
) -> None:
    """Copy the files under a prefix of an S3, GCS, ADLS, SFTP or Google Drive data source into a dataset.

    Creates a files ingestion job and, unless --no-run, starts its first run.

    Args:
        ctx: Click context.
        name: Data source name.
        dataset: Dataset to copy into.
        prefix: Prefix inside the bucket or container.
        include: Include globs.
        exclude: Exclude globs.
        mirror_deletions: Whether deletions are mirrored.
        index_files: Whether to keep an index feature group.
        index_name: Name of the index feature group.
        max_file_size_mb: File size cap in MB.
        copy_workers: Number of files downloaded at the same time.
        transform_script: Project path of the script that transforms every file.
        keep_original: Whether the files are also stored as they are in the source.
        cron: Cron expression of the schedule.
        job_name: Name of the job.
        no_run: Whether to skip the first run.
    """
    if keep_original and not transform_script:
        raise click.ClickException("--keep-original needs --transform-script.")
    if index_name is not None and not index_name.strip():
        raise click.ClickException("--index-name must not be empty.")
    if max_file_size_mb is not None and max_file_size_mb < 0:
        raise click.ClickException("--max-file-size-mb must be 0 or more.")
    index: bool | str = index_name if index_name else index_files
    sc = _files_source(ctx, name)
    job = _call(
        "Create",
        lambda: sc.ingest_files(
            dataset=dataset,
            prefix=prefix,
            include=list(include),
            exclude=list(exclude),
            mirror_deletions=mirror_deletions,
            index=index,
            max_file_size_mb=max_file_size_mb,
            copy_workers=copy_workers,
            transform_script=transform_script,
            keep_original=keep_original,
            schedule=cron,
            name=job_name,
        ),
    )
    execution_id = None
    if not no_run:
        execution = _call("Run", lambda: job.run(await_termination=False))
        execution_id = getattr(execution, "id", None)
    if output.JSON_MODE:
        output.print_json(_files_job_dict(job, execution_id))
        return
    output.print_table(_FILES_JOB_HEADERS, _files_job_rows([job]))
    if execution_id is None:
        output.success("✓ Created job %s into dataset %s", job.name, job.dataset_name)
    else:
        output.success(
            "✓ Created job %s into dataset %s, execution %s started",
            job.name,
            job.dataset_name,
            execution_id,
        )


@datasource_group.command("files-jobs")
@click.argument("name")
@click.pass_context
def connector_files_jobs(ctx: click.Context, name: str) -> None:
    """List the files ingestion jobs of an S3, GCS, ADLS, SFTP or Google Drive data source.

    Args:
        ctx: Click context.
        name: Data source name.
    """
    sc = _files_source(ctx, name)
    jobs = _call("Listing files jobs", sc.get_files_ingestion_jobs)
    if output.JSON_MODE:
        output.print_json([_files_job_dict(j) for j in jobs])
        return
    output.print_table(_FILES_JOB_HEADERS, _files_job_rows(jobs))


def _sharepoint(ctx: click.Context, name: str) -> Any:
    fs = session.get_feature_store(ctx)
    try:
        sc = fs.get_data_source(name).storage_connector
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Data source '{name}' not found: {exc}") from exc
    if sc is None:
        raise click.ClickException(f"Data source '{name}' not found.")
    if getattr(sc, "type", None) != "SHAREPOINT":
        raise click.ClickException(
            f"Data source '{name}' is {getattr(sc, 'type', None)}, not SHAREPOINT."
        )
    return sc


def _sync(ctx: click.Context, name: str, sync_id: int) -> Any:
    sc = _sharepoint(ctx, name)
    try:
        return sc.get_sync(sync_id)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Sync {sync_id} of '{name}': {exc}") from exc


def _sync_rows(syncs: list[Any]) -> list[list[Any]]:
    return [
        [
            s.id,
            s.dataset_name,
            f"{s.drive_name or s.drive_id}/{s.folder_path or ''}",
            (s.cron_expression or "once") + (" (paused)" if s.paused else ""),
            s.state,
            output.format_ts(s.last_run_finished),
            s.files_total,
            s.bytes_total,
            s.index_feature_group or "-",
        ]
        for s in syncs
    ]


_SYNC_HEADERS = [
    "ID",
    "DATASET",
    "SOURCE",
    "SCHEDULE",
    "STATE",
    "LAST RUN",
    "FILES",
    "BYTES",
    "INDEX",
]


def _print_sync(sync: Any) -> None:
    if output.JSON_MODE:
        output.print_json(sync.to_dict())
        return
    output.print_table(_SYNC_HEADERS, _sync_rows([sync]))


def _call(what: str, fn: Callable[[], Any]) -> Any:
    try:
        return fn()
    except click.ClickException:
        raise
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"{what} failed: {exc}") from exc


@datasource_group.group("sharepoint")
def sharepoint_group() -> None:
    """Browse a SharePoint data source and copy or sync its folders into datasets."""


@sharepoint_group.command("drives")
@click.argument("name")
@click.pass_context
def sharepoint_drives(ctx: click.Context, name: str) -> None:
    """List the document libraries of the site.

    Args:
        ctx: Click context.
        name: Data source name.
    """
    sc = _sharepoint(ctx, name)
    drives = _call("Listing libraries", sc.list_drives)
    output.print_table(
        ["ID", "NAME", "WEB URL"],
        [[d.get("id"), d.get("name"), d.get("web_url", "-")] for d in drives],
    )


@sharepoint_group.command("folders")
@click.argument("name")
@click.option("--drive", "drive_id", required=True, help="Library id, from `drives`.")
@click.option(
    "--path", default="", help="Folder inside the library; the root when unset."
)
@click.pass_context
def sharepoint_folders(ctx: click.Context, name: str, drive_id: str, path: str) -> None:
    """List the child folders of a folder in a document library.

    Args:
        ctx: Click context.
        name: Data source name.
        drive_id: Library id.
        path: Folder path inside the library.
    """
    sc = _sharepoint(ctx, name)
    folders = _call("Listing folders", lambda: sc.list_folders(drive_id, path))
    output.print_table(["ID", "NAME"], [[f.get("id"), f.get("name")] for f in folders])


@sharepoint_group.command("copy")
@click.argument("name")
@click.option("--drive", "drive_id", required=True, help="Library id, from `drives`.")
@click.option(
    "--folder", default="", help="Folder inside the library; the root when unset."
)
@click.option(
    "--dataset", default="sharepoint", show_default=True, help="Dataset to create."
)
@click.option("--alert-receiver", help="Alert receiver notified when the copy fails.")
@click.option(
    "--index-files",
    is_flag=True,
    help="Index the files in a Delta feature group, one row per file, partitioned by first ingestion date.",
)
@click.pass_context
def sharepoint_copy(
    ctx: click.Context,
    name: str,
    drive_id: str,
    folder: str,
    dataset: str,
    alert_receiver: str | None,
    index_files: bool,
) -> None:
    """Copy a library folder into a new dataset once, now, without a schedule.

    Args:
        ctx: Click context.
        name: Data source name.
        drive_id: Library id.
        folder: Folder path inside the library.
        dataset: Dataset to create.
        alert_receiver: Alert receiver for failed runs.
        index_files: Whether to index the files in a feature group.
    """
    sc = _sharepoint(ctx, name)
    sync = _call(
        "Copy",
        lambda: sc.copy_folder(
            drive_id=drive_id,
            folder_path=folder,
            dataset_name=dataset,
            alert_receiver=alert_receiver,
            index_files=index_files,
        ),
    )
    _print_sync(sync)
    output.success("✓ Copying into dataset %s (sync %s)", sync.dataset_name, sync.id)


@sharepoint_group.command("reset-script")
@click.argument("name")
@click.option("--yes", is_flag=True, help="Skip confirmation.")
@click.pass_context
def sharepoint_reset_script(ctx: click.Context, name: str, yes: bool) -> None:
    """Overwrite the data source's sync script with the platform template.

    Args:
        ctx: Click context.
        name: Data source name.
        yes: Skip confirmation when True.
    """
    sc = _sharepoint(ctx, name)
    if not yes and not output.JSON_MODE:
        click.confirm(
            f"Overwrite {sc.script_path or 'the sync script'}, discarding its edits?",
            abort=True,
        )
    _call("Reset", sc.reset_script)
    output.success("✓ Reset %s", sc.script_path or "the sync script")


@sharepoint_group.group("sync")
def sharepoint_sync_group() -> None:
    """Syncs that copy a library folder into a dataset, once or on a schedule."""


@sharepoint_sync_group.command("create")
@click.argument("name")
@click.option("--drive", "drive_id", required=True, help="Library id, from `drives`.")
@click.option(
    "--folder", default="", help="Folder inside the library; the root when unset."
)
@click.option(
    "--dataset", default="sharepoint", show_default=True, help="Dataset to create."
)
@click.option(
    "--cron",
    default="0 0 * ? * *",
    show_default=True,
    help="Schedule, a Quartz cron expression in UTC, seconds first, e.g. '0 0 2 ? * *' for daily at 02:00.",
)
@click.option(
    "--include",
    multiple=True,
    help="rclone pattern of files to copy. Repeat for several.",
)
@click.option(
    "--exclude",
    multiple=True,
    help="rclone pattern of files to skip. Repeat for several.",
)
@click.option(
    "--max-file-size-mb",
    type=int,
    default=1024,
    show_default=True,
    help="Skip larger files; 0 for no limit.",
)
@click.option(
    "--mirror-deletions/--no-mirror-deletions",
    default=True,
    show_default=True,
    help="Delete files from the dataset that are not in the folder.",
)
@click.option("--alert-receiver", help="Alert receiver notified when a run fails.")
@click.option(
    "--run-now/--no-run-now",
    default=True,
    show_default=True,
    help="Start the first run now.",
)
@click.option(
    "--index-files",
    is_flag=True,
    help="Index the files in a Delta feature group, one row per file, partitioned by first ingestion date.",
)
@click.option(
    "--index-feature-group",
    help="Name of the index feature group; sharepoint_<dataset> when unset. Implies --index-files.",
)
@click.pass_context
def sharepoint_sync_create(
    ctx: click.Context,
    name: str,
    drive_id: str,
    folder: str,
    dataset: str,
    cron: str,
    include: tuple[str, ...],
    exclude: tuple[str, ...],
    max_file_size_mb: int,
    mirror_deletions: bool,
    alert_receiver: str | None,
    run_now: bool,
    index_files: bool,
    index_feature_group: str | None,
) -> None:
    """Create a scheduled sync of a library folder into a new dataset.

    Args:
        ctx: Click context.
        name: Data source name.
        drive_id: Library id.
        folder: Folder path inside the library.
        dataset: Dataset to create.
        cron: Cron expression of the schedule.
        include: Include patterns.
        exclude: Exclude patterns.
        max_file_size_mb: File size cap in MB.
        mirror_deletions: Whether deletions are mirrored.
        alert_receiver: Alert receiver for failed runs.
        run_now: Whether to start the first run now.
        index_files: Whether to index the files in a feature group.
        index_feature_group: Name of the index feature group.
    """
    sc = _sharepoint(ctx, name)
    sync = _call(
        "Create",
        lambda: sc.create_sync(
            drive_id=drive_id,
            folder_path=folder,
            dataset_name=dataset,
            schedule=cron,
            include=list(include),
            exclude=list(exclude),
            max_file_size_mb=max_file_size_mb,
            mirror_deletions=mirror_deletions,
            alert_receiver=alert_receiver,
            run_now=run_now,
            index_files=index_files,
            index_feature_group=index_feature_group,
        ),
    )
    _print_sync(sync)
    output.success("✓ Created sync %s into dataset %s", sync.id, sync.dataset_name)


@sharepoint_sync_group.command("list")
@click.argument("name")
@click.pass_context
def sharepoint_sync_list(ctx: click.Context, name: str) -> None:
    """List the syncs of a SharePoint data source.

    Args:
        ctx: Click context.
        name: Data source name.
    """
    sc = _sharepoint(ctx, name)
    syncs = _call("Listing syncs", sc.get_syncs)
    if output.JSON_MODE:
        output.print_json([s.to_dict() for s in syncs])
        return
    output.print_table(_SYNC_HEADERS, _sync_rows(syncs))


@sharepoint_sync_group.command("status")
@click.argument("name")
@click.argument("sync_id", type=int)
@click.pass_context
def sharepoint_sync_status(ctx: click.Context, name: str, sync_id: int) -> None:
    """Show the run state and counters of a sync.

    Args:
        ctx: Click context.
        name: Data source name.
        sync_id: Sync id.
    """
    sync = _sync(ctx, name, sync_id)
    status = _call("Status", sync.status)
    if output.JSON_MODE:
        output.print_json(status)
        return
    output.print_table(
        ["FIELD", "VALUE"],
        [[k, "-" if v is None else v] for k, v in status.items()]
        + [["audit_path", sync.audit_path or "-"]]
        + [["index_feature_group", sync.index_feature_group or "-"]],
    )


def _sync_action(command: str, help: str, act: Callable[[Any], Any], done: str) -> None:
    @sharepoint_sync_group.command(command, help=help)
    @click.argument("name")
    @click.argument("sync_id", type=int)
    @click.pass_context
    def run(ctx: click.Context, name: str, sync_id: int) -> None:
        sync = _sync(ctx, name, sync_id)
        result = _call(command.capitalize(), lambda: act(sync))
        if output.JSON_MODE:
            output.print_json(_action_json(result))
            return
        output.success(done, sync_id)


def _action_json(result: Any) -> Any:
    to_dict = getattr(result, "to_dict", None)
    if callable(to_dict):
        return to_dict()
    if result is None or isinstance(result, dict):
        return result
    return job_cmd._execution_to_dict(result)


_sync_action(
    "run",
    "Start a run of the sync now, also while paused or unscheduled.",
    lambda s: s.run(),
    "✓ Started sync %s",
)
_sync_action(
    "pause", "Disable the sync's schedule.", lambda s: s.pause(), "✓ Paused sync %s"
)
_sync_action(
    "resume",
    "Re-enable the sync's schedule.",
    lambda s: s.resume(),
    "✓ Resumed sync %s",
)
_sync_action(
    "resync",
    "Run the sync now comparing file contents by checksum.",
    lambda s: s.force_full_resync(),
    "✓ Started a full resync of sync %s",
)


@sharepoint_sync_group.command("schedule")
@click.argument("name")
@click.argument("sync_id", type=int)
@click.option(
    "--cron",
    help="New schedule, a Quartz cron expression in UTC, seconds first, e.g. '0 0 2 ? * *' for daily at 02:00.",
)
@click.option(
    "--none",
    "remove",
    is_flag=True,
    help="Remove the schedule; the sync then runs only when started.",
)
@click.pass_context
def sharepoint_sync_schedule(
    ctx: click.Context, name: str, sync_id: int, cron: str | None, remove: bool
) -> None:
    """Set or remove the schedule of a sync.

    Args:
        ctx: Click context.
        name: Data source name.
        sync_id: Sync id.
        cron: New cron expression.
        remove: Remove the schedule.
    """
    if bool(cron) == remove:
        raise click.UsageError("Pass exactly one of --cron and --none.", ctx)
    sync = _sync(ctx, name, sync_id)
    _call("Schedule", lambda: sync.set_schedule(None if remove else cron))
    _print_sync(sync)


@sharepoint_sync_group.command("set-folder")
@click.argument("name")
@click.argument("sync_id", type=int)
@click.option(
    "--folder", required=True, help='Folder inside the same library; "" for the root.'
)
@click.pass_context
def sharepoint_sync_set_folder(
    ctx: click.Context, name: str, sync_id: int, folder: str
) -> None:
    """Point a sync at another folder of its library; the next run reconciles the dataset.

    Args:
        ctx: Click context.
        name: Data source name.
        sync_id: Sync id.
        folder: New folder path.
    """
    sync = _sync(ctx, name, sync_id)
    _call("Set folder", lambda: sync.set_folder(folder))
    _print_sync(sync)


@sharepoint_sync_group.command("index")
@click.argument("name")
@click.argument("sync_id", type=int)
@click.option(
    "--on/--off",
    "enabled",
    required=True,
    help="Start or stop indexing; --off keeps the feature group.",
)
@click.option(
    "--feature-group",
    help="Name of the index feature group; sharepoint_<dataset> when unset.",
)
@click.pass_context
def sharepoint_sync_index(
    ctx: click.Context,
    name: str,
    sync_id: int,
    enabled: bool,
    feature_group: str | None,
) -> None:
    """Turn indexing of a sync's files in a feature group on or off; the next run brings it up to date.

    Args:
        ctx: Click context.
        name: Data source name.
        sync_id: Sync id.
        enabled: Whether to index.
        feature_group: Name of the index feature group.
    """
    sync = _sync(ctx, name, sync_id)
    fields: dict[str, Any] = {"index_files": enabled}
    if enabled and feature_group:
        fields["index_feature_group"] = feature_group
    _call("Index", lambda: sync.update(**fields))
    _print_sync(sync)


@sharepoint_sync_group.command("delete")
@click.argument("name")
@click.argument("sync_id", type=int)
@click.option(
    "--keep-files",
    is_flag=True,
    help="Keep the dataset, audit log and index feature group.",
)
@click.option(
    "--force", is_flag=True, help="Stop a run in progress instead of refusing."
)
@click.option("--yes", is_flag=True, help="Skip confirmation.")
@click.pass_context
def sharepoint_sync_delete(
    ctx: click.Context,
    name: str,
    sync_id: int,
    keep_files: bool,
    force: bool,
    yes: bool,
) -> None:
    """Delete a sync and its job, and its dataset unless --keep-files.

    Args:
        ctx: Click context.
        name: Data source name.
        sync_id: Sync id.
        keep_files: Keep the dataset.
        force: Stop a run in progress.
        yes: Skip confirmation when True.
    """
    sync = _sync(ctx, name, sync_id)
    if not yes and not output.JSON_MODE:
        what = "keeping" if keep_files else "and DELETE"
        index = (
            f" and index feature group '{sync.index_feature_group}'"
            if sync.index_feature_group
            else ""
        )
        click.confirm(
            f"Delete sync {sync_id} {what} dataset '{sync.dataset_name}'{index}?",
            abort=True,
        )
    deleted = _call("Delete", lambda: sync.delete(keep_files=keep_files, force=force))
    if output.JSON_MODE:
        output.print_json({"id": sync_id, "deleted": deleted})
        return
    if deleted:
        output.success("✓ Deleted sync %s", sync_id)
        return
    output.warn(
        "Sync %s is still DELETING: its run did not stop in time.\n"
        "Run the delete again to finish it: hops datasource sharepoint sync delete %s %s%s --force --yes",
        sync_id,
        name,
        sync_id,
        " --keep-files" if keep_files else "",
    )


@sharepoint_sync_group.command("audit")
@click.argument("name")
@click.argument("sync_id", type=int)
@click.option("--day", help="Day in UTC as YYYY-MM-DD; today when unset.")
@click.pass_context
def sharepoint_sync_audit(
    ctx: click.Context, name: str, sync_id: int, day: str | None
) -> None:
    """Show the paths a sync's runs changed on one day.

    Args:
        ctx: Click context.
        name: Data source name.
        sync_id: Sync id.
        day: Day in UTC.
    """
    sync = _sync(ctx, name, sync_id)
    rows = _call("Audit", lambda: sync.get_audit(day=day))
    output.print_table(
        ["DATE", "EXECUTION", "OP", "KIND", "PATH", "SRC_PATH"],
        [
            [
                r.get("date"),
                r.get("execution_id"),
                r.get("op"),
                r.get("kind"),
                r.get("path"),
                r.get("src_path") or "",
            ]
            for r in rows
        ],
    )


# endregion


def _test_connector(ctx: click.Context, body: dict[str, Any]) -> None:
    fs = session.get_feature_store(ctx)
    from hopsworks_common.core import rest

    try:
        result = rest._send_request(
            "POST",
            rest._project_path(
                "featurestores",
                getattr(fs, "id", None),
                "storageconnectors",
                "testConnection",
            ),
            json_body=body,
        )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Connection test failed: {exc}") from exc
    result = result if isinstance(result, dict) else {}
    message = (result.get("connectionOutput") or "").strip()
    # The checkers report success as exit code 0, or 200 for HTTP sources.
    if result.get("statusCode") not in (0, 200):
        raise click.ClickException(f"Connection test failed: {message or 'no output'}")
    output.success(
        "✓ Connection to %s works%s", body["name"], f": {message}" if message else ""
    )


def _create_connector(ctx: click.Context, body: dict[str, Any]) -> dict[str, Any]:
    fs = session.get_feature_store(ctx)
    from hopsworks_common.core import rest

    try:
        stored = rest._send_request(
            "POST",
            rest._project_path(
                "featurestores", getattr(fs, "id", None), "storageconnectors"
            ),
            json_body=body,
        )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Create failed: {exc}") from exc
    # A cluster that predates S3-compatible storage drops the endpoint and creates an AWS data source.
    if body.get("endpoint") and not (stored or {}).get("endpoint"):
        raise click.ClickException(
            f"Connector {body['name']} was created without its endpoint, so it targets AWS S3: "
            "the Hopsworks cluster predates S3-compatible storage. "
            "Upgrade Hopsworks to 5.3 or later before using --endpoint."
        )
    output.success("✓ Created connector %s", body["name"])
    return stored or {}
