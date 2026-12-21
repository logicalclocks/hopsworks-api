"""``hops datasource create`` builds the payload each connector type expects.

The bodies are asserted rather than sent: the generated commands differ only in
their fields, so what is worth pinning is the discriminator, the property names,
the shapes that are not flat (REST nests, CRM is discriminated a second time by
``crmType``), and the rules between options that the backend would otherwise
reject after the request.
"""

from __future__ import annotations

import json
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli import output
from hopsworks.cli.commands import datasource as ds
from hopsworks.cli.main import cli


# The smallest argv the backend accepts for each type, after the connector name.
_MINIMAL: dict[str, list[str]] = {
    "hopsfs": ["--dataset", "Resources"],
    "jdbc": ["--url", "jdbc:mysql://h/db"],
    "redshift": [
        "--cluster-identifier",
        "c",
        "--endpoint",
        "e",
        "--database",
        "d",
        "--port",
        "5439",
        "--user",
        "u",
    ],
    "s3": ["--bucket", "b"],
    "adls": [
        "--account-name",
        "a",
        "--generation",
        "2",
        "--container-name",
        "c",
        "--directory-id",
        "d",
        "--application-id",
        "app",
        "--service-credential",
        "s",
    ],
    "snowflake": [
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
    ],
    "kafka": ["--bootstrap-servers", "b:9092", "--security-protocol", "PLAINTEXT"],
    "gcs": ["--bucket", "b", "--key-path", "/Projects/p/Resources/k.json"],
    "bigquery": [
        "--parent-project",
        "p",
        "--key-path",
        "/Projects/p/k.json",
        "--materialization-dataset",
        "m",
    ],
    "opensearch": ["--host", "h", "--port", "9200"],
    "elasticsearch": ["--host", "h"],
    "sql": [
        "--database-type",
        "MYSQL",
        "--host",
        "h",
        "--port",
        "3306",
        "--database",
        "d",
        "--user",
        "u",
    ],
    "crm": ["--crm-type", "HUBSPOT", "--api-key", "k"],
    "rest": ["--base-url", "https://api.example.com", "--auth-type", "NONE"],
    "sap-hana": ["--host", "h", "--user", "u", "--password", "p"],
    "unity-catalog": ["--workspace-url", "https://w", "--access-token", "t"],
    "mongodb": ["--connection-string", "mongodb://h", "--database", "d"],
    "hopsworks": ["--host", "h", "--project", "p", "--api-key", "k"],
    "glue": ["--database", "d", "--region", "eu-north-1"],
    "google-sheets": ["--key-path", "/Projects/p/k.json"],
    "sharepoint": [
        "--tenant-id",
        "t",
        "--client-id",
        "c",
        "--client-secret",
        "s",
        "--site-url",
        "https://contoso.sharepoint.com/sites/Finance",
    ],
    "gmail": [
        "--mailbox",
        "a@example.com",
        "--auth-type",
        "SERVICE_ACCOUNT",
        "--key-path",
        "/Projects/p/sa.json",
    ],
    "outlook": [
        "--mailbox",
        "a@contoso.com",
        "--auth-type",
        "CLIENT_CREDENTIALS",
        "--tenant-id",
        "contoso.com",
        "--client-id",
        "app",
        "--client-secret",
        "s",
    ],
    "sftp": ["--host", "sftp.example.com", "--username", "u", "--password", "p"],
    "google-drive": [
        "--key-path",
        "/Projects/p/Resources/sa.json",
        "--folder-id",
        "1abc",
    ],
    "confluence": [
        "--deployment",
        "CLOUD",
        "--url",
        "https://example.atlassian.net",
        "--username",
        "sync@example.com",
        "--token",
        "t",
    ],
}

# The Jackson subtype name and the FeaturestoreConnectorType each command sends.
_DTOS: dict[str, tuple[str, str]] = {
    "hopsfs": ("featurestoreHopsfsConnectorDTO", "HOPSFS"),
    "jdbc": ("featurestoreJdbcConnectorDTO", "JDBC"),
    "redshift": ("featurestoreRedshiftConnectorDTO", "REDSHIFT"),
    "s3": ("featurestoreS3ConnectorDTO", "S3"),
    "adls": ("featurestoreADLSConnectorDTO", "ADLS"),
    "snowflake": ("featurestoreSnowflakeConnectorDTO", "SNOWFLAKE"),
    "kafka": ("featureStoreKafkaConnectorDTO", "KAFKA"),
    "gcs": ("featureStoreGcsConnectorDTO", "GCS"),
    "bigquery": ("featurestoreBigqueryConnectorDTO", "BIGQUERY"),
    "opensearch": ("featurestoreOpensearchConnectorDTO", "OPENSEARCH"),
    "elasticsearch": ("featurestoreElasticsearchConnectorDTO", "ELASTICSEARCH"),
    "sql": ("featurestoreSqlConnectorDTO", "SQL"),
    "crm": ("featurestoreCRMConnectorDTO", "CRM"),
    "rest": ("featurestoreRESTConnectorDTO", "REST"),
    "sap-hana": ("featureStoreSapHanaConnectorDTO", "SAP_HANA"),
    "unity-catalog": ("featurestoreUnityCatalogConnectorDTO", "UNITY_CATALOG"),
    "mongodb": ("featurestoreMongoConnectorDTO", "MONGODB"),
    "hopsworks": ("featurestoreHopsworksConnectorDTO", "HOPSWORKS"),
    "glue": ("featurestoreGlueConnectorDTO", "GLUE"),
    "google-sheets": ("featurestoreGoogleSheetsConnectorDTO", "GOOGLE_SHEETS"),
    "sharepoint": ("featurestoreSharePointConnectorDTO", "SHAREPOINT"),
    "gmail": ("featurestoreGmailConnectorDTO", "GMAIL"),
    "outlook": ("featurestoreOutlookConnectorDTO", "OUTLOOK"),
    "sftp": ("featurestoreSftpConnectorDTO", "SFTP"),
    "google-drive": ("featurestoreGoogleDriveConnectorDTO", "GOOGLE_DRIVE"),
    "confluence": ("featurestoreConfluenceConnectorDTO", "CONFLUENCE"),
}


def _invoke(argv: list[str], env: dict[str, str] | None = None):
    """Run ``datasource create ...`` with the request mocked; return (result, mock)."""
    with mock.patch.object(ds, "_create_connector") as create:
        result = CliRunner().invoke(cli, ["datasource", "create", *argv], env=env)
    return result, create


def _create(argv: list[str], env: dict[str, str] | None = None) -> dict:
    """Run ``datasource create ...`` and return the body it would have posted."""
    result, create = _invoke(argv, env)
    assert result.exit_code == 0, result.output
    return create.call_args.args[1]


def _refused(argv: list[str]) -> str:
    """Run ``datasource create ...`` expecting a usage error; return its output."""
    result, create = _invoke(argv)
    assert result.exit_code == 2, result.output
    create.assert_not_called()
    return result.output


def _without(argv: list[str], flag: str) -> list[str]:
    at = argv.index(flag)
    return argv[:at] + argv[at + 2 :]


def test_every_backend_connector_type_has_a_subcommand():
    """FeaturestoreConnectorType in hopsworks-ee, as the UI offers them."""
    assert set(ds.connector_create.commands) == set(_MINIMAL) == set(_DTOS)


@pytest.mark.parametrize("kind", sorted(_MINIMAL))
def test_the_payload_names_the_dto_and_the_connector_type(kind):
    body = _create([kind, "n", *_MINIMAL[kind]])

    assert (body["type"], body["storageConnectorType"]) == _DTOS[kind]
    assert body["name"] == "n"


@pytest.mark.parametrize(
    ("kind", "flag"),
    [(kind, flag) for kind, argv in _MINIMAL.items() for flag in argv[::2]],
)
def test_each_option_of_the_minimal_command_is_needed(kind, flag):
    """Every required value is refused locally, under this Click, before any request."""
    output = _refused([kind, "n", *_without(_MINIMAL[kind], flag)])

    assert flag in output


def test_s3_without_endpoint_sends_no_endpoint_fields():
    body = _create(["s3", "aws", "--bucket", "b", "--region", "eu-north-1"])

    assert "endpoint" not in body
    assert "pathStyleAccess" not in body


def test_s3_compatible_store_sends_endpoint_and_path_style():
    body = _create(
        [
            "s3",
            "ecs",
            "--bucket",
            "landing",
            "--region",
            "us-east-1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--endpoint",
            "https://s3.example.com:9021",
            "--path-style-access",
        ]
    )

    assert body["endpoint"] == "https://s3.example.com:9021"
    assert body["pathStyleAccess"] is True
    assert body["region"] == "us-east-1"


@pytest.mark.parametrize(
    ("stored", "refused"),
    [
        ({"name": "ecs"}, True),
        ({"name": "ecs", "endpoint": "https://s3.example.com:9021"}, False),
    ],
)
def test_s3_create_refuses_a_cluster_that_dropped_the_endpoint(stored, refused):
    body = {"name": "ecs", "endpoint": "https://s3.example.com:9021"}
    with (
        mock.patch.object(ds.session, "get_feature_store"),
        mock.patch("hopsworks_common.core.rest._project_path"),
        mock.patch("hopsworks_common.core.rest._send_request", return_value=stored),
        mock.patch.object(output, "success") as success,
    ):
        if refused:
            with pytest.raises(ds.click.ClickException, match="targets AWS S3"):
                ds._create_connector(mock.Mock(), body)
            success.assert_not_called()
        else:
            ds._create_connector(mock.Mock(), body)
            success.assert_called_once()


def test_rest_nests_the_auth_and_client_config():
    body = _create(
        [
            "rest",
            "weather",
            "--base-url",
            "https://api.example.com",
            "--auth-type",
            "API_KEY",
            "--api-key",
            "secret",
        ]
    )

    assert body["clientConfig"] == {"baseUrl": "https://api.example.com"}
    assert body["authConfig"] == {"authType": "API_KEY", "apiKey": "secret"}


@pytest.mark.parametrize(
    ("auth_type", "missing"),
    [
        ("API_KEY", "--api-key"),
        ("BEARER_TOKEN", "--bearer-token"),
        ("HTTP_BASIC", "--password"),
        ("OAUTH2_CLIENT", "--client-secret"),
    ],
)
def test_rest_requires_the_credentials_of_its_auth_type(auth_type, missing):
    given = {
        "HTTP_BASIC": ["--user", "u"],
        "OAUTH2_CLIENT": ["--access-token-url", "https://t", "--client-id", "c"],
    }.get(auth_type, [])
    output = _refused(
        ["rest", "n", "--base-url", "https://a", "--auth-type", auth_type, *given]
    )

    assert missing in output


def test_crm_carries_the_second_discriminator_and_its_own_fields():
    body = _create(
        [
            "crm",
            "sf",
            "--crm-type",
            "SALESFORCE",
            "--api-key",
            "k",
            "--user",
            "u",
            "--password",
            "p",
        ]
    )

    assert body["crmType"] == "SALESFORCE"
    assert (body["username"], body["password"], body["apiKey"]) == ("u", "p", "k")


def test_crm_google_analytics_needs_a_key_file_and_a_property_but_no_api_key():
    ok = ["crm", "n", "--crm-type", "GOOGLE_ANALYTICS", "--key-path", "/P/k.json"]

    assert "propertyId" in _create([*ok, "--property-id", "42"])
    assert "--property-id" in _refused(ok)


def test_crm_shopify_needs_its_shop_and_app_password():
    output = _refused(["crm", "n", "--crm-type", "SHOPIFY", "--shop-url", "s"])

    assert "--private-app-password" in output


@pytest.mark.parametrize(
    ("extra", "named"),
    [
        (["--client-id", "i"], "--client-secret"),
        (["--client-secret", "s"], "--client-id"),
        (
            ["--client-id", "i", "--client-secret", "s", "--private-app-password", "p"],
            "--private-app-password",
        ),
    ],
)
def test_crm_shopify_takes_a_password_or_a_whole_client_credential(extra, named):
    shop = [
        "crm",
        "n",
        "--crm-type",
        "SHOPIFY",
        "--shop-url",
        "https://s.myshopify.com",
    ]

    assert named in _refused([*shop, *extra])


def test_crm_client_credentials_are_for_shopify_only():
    output = _refused(
        ["crm", "n", "--crm-type", "HUBSPOT", "--api-key", "k", "--client-id", "i"]
    )

    assert "--client-id" in output


_SALESFORCE = ["crm", "n", "--crm-type", "SALESFORCE"]
_ZENDESK = ["crm", "n", "--crm-type", "ZENDESK", "--subdomain", "acme"]
_SERVICENOW = ["crm", "n", "--crm-type", "SERVICENOW", "--instance", "dev12345"]
_JIRA = ["crm", "n", "--crm-type", "JIRA", "--subdomain", "acme"]
_JIRA_ACCOUNT = ["--email", "bot@acme.example", "--api-key", "t"]


@pytest.mark.parametrize(
    ("argv", "sent"),
    [
        (
            [
                *_SALESFORCE,
                *["--auth-method", "OAUTH_CLIENT_CREDENTIALS"],
                *["--domain", "acme.my.salesforce.com"],
                *["--client-id", "c", "--client-secret", "s"],
            ],
            {
                "authMethod": "OAUTH_CLIENT_CREDENTIALS",
                "domain": "acme.my.salesforce.com",
                "clientId": "c",
                "clientSecret": "s",
            },
        ),
        (
            [*_ZENDESK, "--email", "a@acme.com", "--api-key", "t"],
            {"subdomain": "acme", "email": "a@acme.com", "apiKey": "t"},
        ),
        (
            [*_ZENDESK, "--auth-method", "oauth_token", "--api-key", "t"],
            {"subdomain": "acme", "authMethod": "OAUTH_TOKEN", "apiKey": "t"},
        ),
        (
            [
                *_ZENDESK,
                *["--auth-method", "OAUTH_CLIENT_CREDENTIALS"],
                *["--client-id", "hopsworks", "--client-secret", "s"],
                *["--scopes", "tickets:read users:read"],
            ],
            {
                "subdomain": "acme",
                "authMethod": "OAUTH_CLIENT_CREDENTIALS",
                "clientId": "hopsworks",
                "clientSecret": "s",
                "scopes": "tickets:read users:read",
            },
        ),
        (
            [*_SERVICENOW, "--user", "u", "--password", "p"],
            {"instance": "dev12345", "username": "u", "password": "p"},
        ),
        (
            [
                *_SERVICENOW,
                *["--auth-method", "OAUTH_CLIENT_CREDENTIALS"],
                *["--client-id", "c", "--client-secret", "s"],
            ],
            {
                "instance": "dev12345",
                "authMethod": "OAUTH_CLIENT_CREDENTIALS",
                "clientId": "c",
                "clientSecret": "s",
            },
        ),
        (
            [
                *_SERVICENOW,
                *["--auth-method", "OAUTH_PASSWORD"],
                *["--client-id", "c", "--client-secret", "s"],
                *["--user", "u", "--password", "p"],
            ],
            {
                "instance": "dev12345",
                "authMethod": "OAUTH_PASSWORD",
                "clientId": "c",
                "clientSecret": "s",
                "username": "u",
                "password": "p",
            },
        ),
        (
            [*_SERVICENOW, "--auth-method", "API_KEY", "--api-key", "k"],
            {"instance": "dev12345", "authMethod": "API_KEY", "apiKey": "k"},
        ),
        (["crm", "n", "--crm-type", "STRIPE", "--api-key", "k"], {"apiKey": "k"}),
        (["crm", "n", "--crm-type", "SLACK", "--api-key", "k"], {"apiKey": "k"}),
        (["crm", "n", "--crm-type", "NOTION", "--api-key", "k"], {"apiKey": "k"}),
        (
            [
                *["crm", "n", "--crm-type", "SLACK", "--api-key", "k"],
                *["--channels", " general, C0123456789,,salesTeam "],
            ],
            {"apiKey": "k", "channels": ["general", "C0123456789", "salesTeam"]},
        ),
        (
            [*_JIRA, *_JIRA_ACCOUNT],
            {"subdomain": "acme", "email": "bot@acme.example", "apiKey": "t"},
        ),
        (
            [*_JIRA, *_JIRA_ACCOUNT, "--jql", 'project = KAN OR labels = "a b"']
            + ["--period", "LAST_90_DAYS"],
            {
                "subdomain": "acme",
                "email": "bot@acme.example",
                "apiKey": "t",
                "jql": 'project = KAN OR labels = "a b"',
                "period": "LAST_90_DAYS",
            },
        ),
    ],
)
def test_crm_auth_method_types_send_the_contract_fields(argv, sent):
    body = _create(argv)

    crm_fields = {
        "subdomain",
        "email",
        "instance",
        "authMethod",
        "username",
        "password",
        "clientId",
        "clientSecret",
        "apiKey",
        "channels",
        "scopes",
        "domain",
        "period",
        "jql",
    }
    assert body["crmType"] == argv[3]
    assert {k: v for k, v in body.items() if k in crm_fields} == sent


@pytest.mark.parametrize(
    ("argv", "named"),
    [
        ([*_SALESFORCE, "--user", "u", "--password", "p"], "--api-key"),
        (
            [*_SALESFORCE, "--user", "u", "--password", "p", "--api-key", "k"]
            + ["--client-id", "c"],
            "--client-id",
        ),
        (
            [*_SALESFORCE, "--auth-method", "OAUTH_CLIENT_CREDENTIALS"]
            + ["--client-id", "c", "--client-secret", "s"],
            "--domain",
        ),
        (
            [*_SALESFORCE, "--auth-method", "OAUTH_CLIENT_CREDENTIALS"]
            + ["--domain", "acme.my.salesforce.com", "--client-id", "c"]
            + ["--client-secret", "s", "--api-key", "k"],
            "--api-key",
        ),
        (["crm", "n", "--crm-type", "ZENDESK", "--api-key", "t"], "--subdomain"),
        ([*_ZENDESK, "--email", "a@acme.com"], "--api-key"),
        ([*_ZENDESK, "--api-key", "t"], "--email"),
        (
            [*_ZENDESK, "--auth-method", "OAUTH_TOKEN", "--api-key", "t"]
            + ["--email", "a@acme.com"],
            "--email",
        ),
        ([*_ZENDESK, "--auth-method", "BASIC", "--api-key", "t"], "BASIC"),
        (
            [*_ZENDESK, "--auth-method", "OAUTH_CLIENT_CREDENTIALS"]
            + ["--client-id", "c"],
            "--client-secret",
        ),
        (
            [*_ZENDESK, "--auth-method", "OAUTH_CLIENT_CREDENTIALS"]
            + ["--client-id", "c", "--client-secret", "s", "--api-key", "t"],
            "--api-key",
        ),
        (
            [*_ZENDESK, "--auth-method", "OAUTH_TOKEN", "--api-key", "t"]
            + ["--scopes", "read"],
            "--scopes",
        ),
        (
            [*_SERVICENOW, "--user", "u", "--password", "p", "--scopes", "read"],
            "--scopes",
        ),
        (["crm", "n", "--crm-type", "SERVICENOW", "--user", "u"], "--instance"),
        ([*_SERVICENOW, "--user", "u"], "--password"),
        (
            [*_SERVICENOW, "--user", "u", "--password", "p", "--api-key", "k"],
            "--api-key",
        ),
        (
            [*_SERVICENOW, "--auth-method", "OAUTH_CLIENT_CREDENTIALS"]
            + ["--client-id", "c"],
            "--client-secret",
        ),
        (
            [*_SERVICENOW, "--auth-method", "OAUTH_CLIENT_CREDENTIALS"]
            + ["--client-id", "c", "--client-secret", "s", "--user", "u"],
            "--user",
        ),
        (
            [*_SERVICENOW, "--auth-method", "OAUTH_PASSWORD"]
            + ["--client-id", "c", "--client-secret", "s", "--user", "u"],
            "--password",
        ),
        (
            [*_SERVICENOW, "--auth-method", "API_KEY", "--api-key", "k"]
            + ["--client-secret", "s"],
            "--client-secret",
        ),
        ([*_SERVICENOW, "--auth-method", "API_KEY"], "--api-key"),
        ([*_SERVICENOW, "--auth-method", "API_TOKEN", "--api-key", "k"], "API_TOKEN"),
        (["crm", "n", "--crm-type", "STRIPE"], "--api-key"),
        (["crm", "n", "--crm-type", "SLACK"], "--api-key"),
        (["crm", "n", "--crm-type", "NOTION"], "--api-key"),
        (
            ["crm", "n", "--crm-type", "NOTION", "--api-key", "k", "--channels", "c"],
            "--channels",
        ),
        (
            ["crm", "n", "--crm-type", "SLACK", "--api-key", "k", "--period"]
            + ["LAST_1_YEAR"],
            "--period",
        ),
        (["crm", "n", "--crm-type", "JIRA", *_JIRA_ACCOUNT], "--subdomain"),
        ([*_JIRA, "--api-key", "t"], "--email"),
        ([*_JIRA, "--email", "bot@acme.example"], "--api-key"),
        ([*_JIRA, *_JIRA_ACCOUNT, "--auth-method", "API_TOKEN"], "--auth-method"),
        ([*_ZENDESK, "--email", "a@acme.com", "--api-key", "t", "--jql", "x"], "--jql"),
    ],
)
def test_crm_auth_method_types_need_exactly_their_method_s_options(argv, named):
    assert named in _refused(argv)


@pytest.mark.parametrize(
    ("argv", "named"),
    [
        (
            ["crm", "n", "--crm-type", "HUBSPOT", "--api-key", "k"]
            + ["--auth-method", "API_KEY"],
            "--auth-method",
        ),
        (
            [*_ZENDESK, "--email", "e", "--api-key", "t", "--instance", "i"],
            "--instance",
        ),
        ([*_ZENDESK, "--email", "e", "--api-key", "t", "--user", "u"], "--user"),
        (
            [*_SERVICENOW, "--user", "u", "--password", "p", "--subdomain", "s"],
            "--subdomain",
        ),
        ([*_SERVICENOW, "--user", "u", "--password", "p", "--email", "e"], "--email"),
        (
            [*_SERVICENOW, "--user", "u", "--password", "p", "--channels", "c"],
            "--channels",
        ),
        (
            ["crm", "n", "--crm-type", "STRIPE", "--api-key", "k", "--channels", "c"],
            "--channels",
        ),
        (
            ["crm", "n", "--crm-type", "STRIPE", "--api-key", "k"]
            + ["--auth-method", "API_KEY"],
            "--auth-method",
        ),
        (
            ["crm", "n", "--crm-type", "SLACK", "--api-key", "k", "--client-id", "c"],
            "--client-id",
        ),
        (
            ["crm", "n", "--crm-type", "SHOPIFY", "--shop-url", "s"]
            + ["--private-app-password", "p", "--instance", "i"],
            "--instance",
        ),
    ],
)
def test_crm_types_refuse_the_options_of_other_types(argv, named):
    output = _refused(argv)

    assert f"does not take {named}" in output


def test_crm_secret_options_read_the_crm_variables():
    body = _create(
        [*_SERVICENOW, "--auth-method", "OAUTH_PASSWORD", "--client-id", "c"]
        + ["--user", "u"],
        env={
            "HOPSWORKS_DS_CRM_CLIENT_SECRET": "from-env-secret",
            "HOPSWORKS_DS_CRM_PASSWORD": "from-env-password",
        },
    )

    assert body["clientSecret"] == "from-env-secret"
    assert body["password"] == "from-env-password"


def test_options_that_were_not_given_are_left_out():
    body = _create(["opensearch", "os", *_MINIMAL["opensearch"]])

    assert body["host"] == "h"
    assert "username" not in body and "scheme" not in body


def test_kafka_sends_the_endpoint_algorithm_the_backend_requires():
    """The backend upper-cases this field unguarded, so an absent value is a 500."""
    body = _create(["kafka", "k", *_MINIMAL["kafka"]])

    assert body["sslEndpointIdentificationAlgorithm"] == "HTTPS"


def test_kafka_ssl_needs_the_stores_and_the_key_password():
    output = _refused(
        ["kafka", "k", "--bootstrap-servers", "b:9092", "--security-protocol", "SSL"]
    )

    assert "--ssl-truststore-location" in output and "--ssl-key-password" in output


def test_flags_are_sent_only_when_set():
    without = _create(["kafka", "k", *_MINIMAL["kafka"]])
    with_flag = _create(["kafka", "k", *_MINIMAL["kafka"], "--external"])

    assert "externalKafka" not in without
    assert with_flag["externalKafka"] is True


def test_opensearch_verification_is_sent_only_when_chosen():
    """Left out, the server keeps its default of verifying."""
    argv = ["opensearch", "os", *_MINIMAL["opensearch"]]

    assert "verify" not in _create(argv)
    assert _create([*argv, "--tls-verify"])["verify"] is True
    assert _create([*argv, "--no-tls-verify"])["verify"] is False


def test_opensearch_tls_flag_is_not_the_cli_wide_no_verify():
    """``--no-verify`` on every command disables control-plane TLS verification.

    The connector flag has its own name so the two cannot be confused, and the
    CLI-wide one still parses on this command without reaching the payload.
    """
    argv = ["opensearch", "os", *_MINIMAL["opensearch"]]
    _create(argv)
    cli_wide = next(
        p
        for p in ds.connector_create.commands["opensearch"].params
        if "--verify" in p.opts
    )

    with mock.patch.object(cli_wide, "callback", side_effect=lambda c, p, v: v) as cb:
        assert "verify" not in _create([*argv, "--no-verify"])
        _create([*argv, "--no-tls-verify"])

    assert [call.args[2] for call in cb.call_args_list] == [False, None]


def test_secrets_are_read_from_the_connector_scoped_environment_variable():
    body = _create(
        ["sap-hana", "n", "--host", "h", "--user", "u"],
        env={"HOPSWORKS_DS_SAP_HANA_PASSWORD": "from-env"},
    )

    assert body["password"] == "from-env"


def test_a_secret_is_read_from_an_account_variable_without_a_shell():
    var = mock.Mock(value="s3cret")
    with (
        mock.patch.object(ds.session, "get_project"),
        mock.patch(
            "hopsworks_common.core.env_var_api.EnvVarsApi.get_env_var",
            return_value=var,
        ) as get,
    ):
        body = _create(
            ["sap-hana", "n", "--host", "h", "--user", "u"],
            env={"HOPSWORKS_DS_SAP_HANA_PASSWORD": "account:CRM_PASSWORD"},
        )

    get.assert_called_once_with("CRM_PASSWORD")
    assert body["password"] == "s3cret"


def test_a_missing_account_variable_is_an_error():
    with (
        mock.patch.object(ds.session, "get_project"),
        mock.patch(
            "hopsworks_common.core.env_var_api.EnvVarsApi.get_env_var",
            return_value=None,
        ),
    ):
        result = CliRunner().invoke(
            cli,
            [
                "datasource",
                "create",
                "sap-hana",
                "n",
                "--host",
                "h",
                "--user",
                "u",
                "--password",
                "account:NOPE",
            ],
        )

    assert result.exit_code != 0
    assert "no variable NOPE" in result.output


def test_secret_options_name_their_environment_variable_and_stdin_in_help():
    result = CliRunner().invoke(cli, ["datasource", "create", "sql", "--help"])

    text = " ".join(result.output.split())
    assert "HOPSWORKS_DS_SQL_PASSWORD" in text
    assert "HOPSWORKS_DS_SQL_WALLET_PASSWORD" in text
    assert "Pass - to read it from stdin" in text


# Variables exported for other connectors, plus the unscoped names an earlier
# revision used: none of them may reach a connector they were not meant for.
_POLLUTED = {
    "HOPSWORKS_DS_PASSWORD": "old-unscoped-password",
    "HOPSWORKS_DS_API_KEY": "old-unscoped-key",
    "HOPSWORKS_DS_SQL_PASSWORD": "sql-prod-secret",
    "HOPSWORKS_DS_CRM_API_KEY": "hubspot-prod-key",
    "HOPSWORKS_DS_S3_SECRET_KEY": "aws-secret",
}


def test_a_polluted_environment_leaves_other_connectors_alone():
    body = _create(
        ["rest", "public", "--base-url", "https://e.com", "--auth-type", "NONE"],
        env=_POLLUTED,
    )
    assert body["authConfig"] == {"authType": "NONE"}

    body = _create(["jdbc", "j", "--url", "jdbc:mysql://h/db"], env=_POLLUTED)
    assert body["arguments"] == []

    # A required secret is not satisfied by another connector's variable.
    result, create = _invoke(
        ["snowflake", "s", *_without(_MINIMAL["snowflake"], "--password")],
        env=_POLLUTED,
    )
    assert result.exit_code == 2 and "--password" in result.output
    create.assert_not_called()


def test_a_credential_from_the_environment_that_the_mode_rejects_names_its_variable():
    result, create = _invoke(
        ["rest", "public", "--base-url", "https://e.com", "--auth-type", "NONE"],
        env={"HOPSWORKS_DS_REST_API_KEY": "k"},
    )

    assert result.exit_code == 2
    assert "--auth-type NONE does not take --api-key" in result.output
    assert "HOPSWORKS_DS_REST_API_KEY" in result.output
    create.assert_not_called()


@pytest.mark.parametrize(
    ("argv", "refused"),
    [
        (
            [
                "rest",
                "n",
                "--base-url",
                "https://a",
                "--auth-type",
                "NONE",
                "--api-key",
                "k",
            ],
            "--api-key",
        ),
        (
            [
                "rest",
                "n",
                "--base-url",
                "https://a",
                "--auth-type",
                "API_KEY",
                "--api-key",
                "k",
                "--password",
                "p",
            ],
            "--password",
        ),
        (
            ["crm", "n", "--crm-type", "HUBSPOT", "--api-key", "k", "--password", "p"],
            "--password",
        ),
        (
            [*["sql", "n"], *_MINIMAL["sql"], "--wallet-password", "w"],
            "--wallet-password",
        ),
        (
            [
                "kafka",
                "k",
                "--bootstrap-servers",
                "b",
                "--security-protocol",
                "PLAINTEXT",
                "--ssl-key-password",
                "p",
            ],
            "--ssl-key-password",
        ),
        ([*["glue", "n"], *_MINIMAL["glue"], "--session-token", "t"], "--access-key"),
    ],
)
def test_credentials_outside_the_selected_mode_are_refused(argv, refused):
    assert refused in _refused(argv)


def test_a_secret_can_be_read_from_stdin():
    with mock.patch.object(ds, "_create_connector") as create:
        result = CliRunner().invoke(
            cli,
            [
                "datasource",
                "create",
                "sap-hana",
                "n",
                "--host",
                "h",
                "--user",
                "u",
                "--password",
                "-",
            ],
            input="from-stdin\n",
        )

    assert result.exit_code == 0, result.output
    assert create.call_args.args[1]["password"] == "from-stdin"
    assert "from-stdin" not in result.output


def test_only_one_secret_can_come_from_stdin():
    with mock.patch.object(ds, "_create_connector") as create:
        result = CliRunner().invoke(
            cli,
            [
                "datasource",
                "create",
                "sql",
                "n",
                *_MINIMAL["sql"],
                "--password",
                "-",
                "--wallet-password",
                "-",
            ],
            input="one\n",
        )

    assert result.exit_code == 2
    assert "Only one secret can be read from stdin" in result.output
    create.assert_not_called()


def test_a_required_secret_is_prompted_for_without_echo_on_a_terminal(monkeypatch):
    monkeypatch.setattr(ds, "_interactive", lambda: True)
    with mock.patch.object(ds, "_create_connector") as create:
        result = CliRunner().invoke(
            cli,
            ["datasource", "create", "sap-hana", "n", "--host", "h", "--user", "u"],
            input="typed\n",
        )

    assert result.exit_code == 0, result.output
    assert create.call_args.args[1]["password"] == "typed"
    assert "typed" not in result.output


def test_an_empty_required_secret_is_treated_as_missing(monkeypatch):
    """An empty value must not satisfy a required secret and carry an empty credential."""
    monkeypatch.setattr(ds, "_interactive", lambda: False)

    result, create = _invoke(
        ["sap-hana", "n", "--host", "h", "--user", "u", "--password", ""]
    )
    assert result.exit_code == 2 and "--password" in result.output
    create.assert_not_called()

    result, create = _invoke(
        ["sap-hana", "n", "--host", "h", "--user", "u"],
        env={"HOPSWORKS_DS_SAP_HANA_PASSWORD": ""},
    )
    assert result.exit_code == 2 and "--password" in result.output
    create.assert_not_called()


def test_required_secret_options_are_marked_required_in_help():
    """The callback enforces them, so --help must still say so."""
    result = CliRunner().invoke(cli, ["datasource", "create", "sap-hana", "--help"])
    text = " ".join(result.output.split())

    # --password is required for sap-hana; --application is not.
    password = text.split("--password", 1)[1].split("--")[0]
    assert "[required]" in password
    application = text.split("--application", 1)[1].split("--")[0]
    assert "[required]" not in application


@pytest.mark.parametrize(
    "argument",
    [
        "sasl.jaas.config=PlainLoginModule required username=u password=p;",
        "ssl.keystore.password=x",
        "apiKey=k",
    ],
)
def test_credential_bearing_connector_arguments_are_refused(argument):
    output = _refused(["kafka", "k", *_MINIMAL["kafka"], "--option", argument])

    assert "looks like a credential" in output


def test_sql_oracle_takes_a_wallet_instead_of_a_host():
    base = [
        "sql",
        "n",
        "--database-type",
        "ORACLE",
        "--port",
        "1522",
        "--database",
        "svc",
        "--user",
        "u",
    ]

    body = _create([*base, "--wallet-path", "/Projects/p/Resources/wallet"])
    assert body["walletPath"] == "/Projects/p/Resources/wallet" and "host" not in body

    assert "exactly one of --host, --wallet-path" in _refused(
        [*base, "--host", "h", "--wallet-path", "/w"]
    )
    assert "exactly one of --host, --wallet-path" in _refused(base)


def test_sql_clickhouse_is_a_database_type_of_the_sql_connector():
    body = _create(
        [
            "sql",
            "n",
            "--database-type",
            "CLICKHOUSE",
            "--host",
            "ch",
            "--port",
            "8123",
            "--database",
            "loadtest",
            "--user",
            "u",
            "--argument",
            "ssl=true",
        ]
    )

    assert body["type"] == "featurestoreSqlConnectorDTO"
    assert body["databaseType"] == "CLICKHOUSE"
    assert body["port"] == 8123
    assert body["arguments"] == [{"name": "ssl", "value": "true"}]


def test_sql_teradata_is_a_database_type_of_the_sql_connector():
    body = _create(
        [
            "sql",
            "n",
            "--database-type",
            "TERADATA",
            "--host",
            "td",
            "--port",
            "1025",
            "--database",
            "demo_user",
            "--user",
            "u",
        ]
    )

    assert body["type"] == "featurestoreSqlConnectorDTO"
    assert body["databaseType"] == "TERADATA"
    assert body["port"] == 1025


def test_sql_sqlserver_is_a_database_type_of_the_sql_connector():
    body = _create(
        [
            "sql",
            "n",
            "--database-type",
            "SQLSERVER",
            "--host",
            "mssql",
            "--port",
            "1433",
            "--database",
            "sales",
            "--user",
            "u",
        ]
    )

    assert body["type"] == "featurestoreSqlConnectorDTO"
    assert body["databaseType"] == "SQLSERVER"
    assert body["port"] == 1433


def test_unity_catalog_defaults_to_a_personal_access_token():
    body = _create(["unity-catalog", "n", *_MINIMAL["unity-catalog"]])

    assert body["authMethod"] == "PAT"
    assert body["accessToken"] == "t"
    assert "--client-id" in _refused(
        ["unity-catalog", "n", *_MINIMAL["unity-catalog"], "--client-id", "c"]
    )


def test_unity_catalog_oauth_m2m_needs_an_endpoint_and_a_service_principal():
    base = [
        "unity-catalog",
        "n",
        "--workspace-url",
        "https://w",
        "--auth-method",
        "OAUTH_M2M",
        "--client-id",
        "c",
        "--client-secret",
        "s",
    ]

    assert "--oauth-endpoint" in _refused(base)

    workspace = _create([*base, "--oauth-endpoint", "WORKSPACE"])
    assert (workspace["oauthEndpoint"], workspace["clientId"]) == ("WORKSPACE", "c")
    assert "--account-id" in _refused(
        [*base, "--oauth-endpoint", "WORKSPACE", "--account-id", "a"]
    )

    assert "--account-host" in _refused([*base, "--oauth-endpoint", "ACCOUNT"])
    account = _create(
        [
            *base,
            "--oauth-endpoint",
            "ACCOUNT",
            "--account-id",
            "a",
            "--account-host",
            "h",
        ]
    )
    assert account["accountHost"] == "h"

    assert "--access-token" in _refused(
        [*base, "--oauth-endpoint", "WORKSPACE", "--access-token", "t"]
    )


def test_redshift_user_is_optional_only_with_auto_create():
    base = _without(_MINIMAL["redshift"], "--user")

    assert _create(["redshift", "n", *base, "--auto-create"])["autoCreate"] is True
    assert "--user" in _refused(["redshift", "n", *base])
    assert "alternatives" in _refused(
        ["redshift", "n", *_MINIMAL["redshift"], "--iam-role", "r", "--password", "p"]
    )


def test_glue_takes_a_role_or_a_complete_key_pair():
    base = ["glue", "n", *_MINIMAL["glue"]]

    assert "--secret-key" in _refused([*base, "--access-key", "a"])
    assert "--access-key" in _refused([*base, "--iam-role", "r", "--access-key", "a"])
    assert _create([*base, "--iam-role", "r"])["iamRole"] == "r"


def test_adls_needs_a_container_for_generation_2_only():
    base = _without(_without(_MINIMAL["adls"], "--container-name"), "--generation")

    assert "containerName" not in _create(["adls", "n", *base, "--generation", "1"])
    assert "--container-name" in _refused(["adls", "n", *base, "--generation", "2"])
    assert "1 or 2" in _refused(["adls", "n", *base, "--generation", "3"])


def test_gcs_encryption_needs_the_key_and_its_hash():
    base = ["gcs", "n", *_MINIMAL["gcs"], "--algorithm", "AES256"]

    assert "--encryption-key-hash" in _refused([*base, "--encryption-key", "k"])


def test_bigquery_needs_a_parent_project_and_a_query_target():
    """Parent project is billed; a query target or materialization is required.

    --project-id is the queried project, not the parent.
    """
    assert "--parent-project" in _refused(
        ["bigquery", "n", "--key-path", "/P/k.json", "--dataset", "d"]
    )
    assert "--materialization-dataset" in _refused(
        ["bigquery", "n", "--parent-project", "p", "--key-path", "/P/k.json"]
    )

    body = _create(
        [
            "bigquery",
            "n",
            "--parent-project",
            "bill",
            "--project-id",
            "data",
            "--dataset",
            "d",
            "--key-path",
            "/P/k.json",
        ]
    )
    assert (body["parentProject"], body["queryProject"]) == ("bill", "data")
    assert "materializationDataset" not in body


def test_google_sheets_spreadsheet_id_is_optional():
    """The connector can be created without it; a feature group sets its own."""
    argv = ["google-sheets", "n", "--key-path", "/P/k.json"]

    assert "spreadsheetId" not in _create(argv)
    assert _create([*argv, "--spreadsheet-id", "s"])["spreadsheetId"] == "s"


def test_mongodb_password_needs_a_user():
    base = ["mongodb", "n", *_MINIMAL["mongodb"]]

    assert "--user" in _refused([*base, "--password", "p"])
    body = _create([*base, "--user", "u", "--password", "p", "--option", "tls=true"])
    assert body["options"] == [{"name": "tls", "value": "true"}]


def test_repeated_arguments_become_the_connector_argument_list():
    body = _create(
        ["sql", "n", *_MINIMAL["sql"], "--argument", "ssl=true", "--argument", "tz=UTC"]
    )

    assert body["arguments"] == [
        {"name": "ssl", "value": "true"},
        {"name": "tz", "value": "UTC"},
    ]


def test_a_malformed_argument_is_a_usage_error():
    output = _refused(["sql", "n", *_MINIMAL["sql"], "--argument", "nope"])

    assert "key=value" in output


def test_an_unknown_choice_is_refused_before_any_request():
    _refused(
        [
            "sql",
            "n",
            *_without(_MINIMAL["sql"], "--database-type"),
            "--database-type",
            "SQLITE",
        ]
    )


def test_sql_provided_credentials_refuse_the_owner_credentials():
    base = [
        "sql",
        "n",
        "--database-type",
        "ORACLE",
        "--host",
        "h",
        "--port",
        "1522",
        "--database",
        "svc",
        "--credentials-mode",
        "provided",
    ]

    body = _create(base)
    assert body["credentialsMode"] == "PROVIDED"
    assert "user" not in body and "password" not in body

    assert "does not take --user" in _refused([*base, "--user", "u"])
    assert "does not take --password" in _refused([*base, "--password", "p"])
    assert "does not take --wallet-path" in _refused([*base, "--wallet-path", "/w"])


def test_sql_provided_oracle_takes_a_host_only_or_nothing():
    base = [
        "sql",
        "n",
        "--database-type",
        "ORACLE",
        "--port",
        "1522",
        "--database",
        "svc",
        "--credentials-mode",
        "PROVIDED",
    ]

    assert "host" not in _create(base)
    assert _create([*base, "--host", "h"])["host"] == "h"


def test_sql_provided_credentials_are_oracle_only():
    output = _refused(
        [
            "sql",
            "n",
            *_without(_MINIMAL["sql"], "--user"),
            "--credentials-mode",
            "provided",
        ]
    )
    assert "ORACLE only" in output


def test_sql_shared_credentials_still_need_a_user():
    body = _create(["sql", "n", *_MINIMAL["sql"]])
    assert body["credentialsMode"] == "SHARED"
    assert body["user"] == "u"

    assert "--credentials-mode SHARED needs --user" in _refused(
        ["sql", "n", *_without(_MINIMAL["sql"], "--user")]
    )


@pytest.mark.parametrize(
    "argv,message",
    [
        (
            ["--auth-type", "NONE", "--api-key", "k"],
            "--auth-type NONE does not take --api-key",
        ),
        (
            [
                "--auth-type",
                "API_KEY",
                "--api-key",
                "k",
                "--user",
                "u",
                "--password",
                "p",
            ],
            "--auth-type API_KEY does not take --user, --password",
        ),
        (
            ["--user", "u", "--password", "p", "--api-key", "k"],
            "basic authentication does not take --api-key",
        ),
        (["--user", "u"], "basic authentication needs --password"),
    ],
)
def test_elasticsearch_auth_modes_are_exclusive(argv, message):
    output = _refused(["elasticsearch", "n", "--host", "h", *argv])
    assert message in output


def test_hopsworks_sends_the_remote_project_and_api_key():
    body = _create(
        [
            "hopsworks",
            "n",
            "--host",
            "hopsworks.example.com",
            "--port",
            "8181",
            "--project",
            "sales",
            "--no-tls-verify",
        ],
        env={"HOPSWORKS_DS_HOPSWORKS_API_KEY": "from-env"},
    )

    assert (body["host"], body["port"], body["project"], body["apiKey"]) == (
        "hopsworks.example.com",
        8181,
        "sales",
        "from-env",
    )
    assert body["verify"] is False


def test_gmail_oauth_reads_its_secrets_from_the_environment():
    body = _create(
        [
            "gmail",
            "n",
            "--mailbox",
            "a@example.com",
            "--auth-type",
            "OAUTH",
            "--client-id",
            "cid",
        ],
        env={
            "HOPSWORKS_DS_GMAIL_CLIENT_SECRET": "cs",
            "HOPSWORKS_DS_GMAIL_REFRESH_TOKEN": "rt",
        },
    )
    assert (
        body["authType"],
        body["clientId"],
        body["clientSecret"],
        body["refreshToken"],
    ) == (
        "OAUTH",
        "cid",
        "cs",
        "rt",
    )


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (
            ["--auth-type", "OAUTH", "--client-id", "c"],
            "--auth-type OAUTH needs --client-secret",
        ),
        (
            ["--auth-type", "SERVICE_ACCOUNT", "--key-path", "k", "--client-id", "c"],
            "--auth-type SERVICE_ACCOUNT does not take --client-id",
        ),
    ],
)
def test_gmail_credentials_follow_the_auth_type(argv, message):
    assert message in _refused(["gmail", "n", "--mailbox", "a@example.com", *argv])


@pytest.mark.parametrize(
    "host", ["https://hopsworks.example.com", "hopsworks.example.com/hopsworks-api"]
)
def test_hopsworks_host_is_a_bare_host_name(host):
    output = _refused(
        ["hopsworks", "n", "--host", host, "--project", "p", "--api-key", "k"]
    )
    assert "--host takes the bare host name" in output


def _tested(response: dict) -> tuple:
    """Run ``datasource create sql ... --test`` against a mocked REST call."""
    from hopsworks_common.core import rest

    with (
        mock.patch.object(ds.session, "get_feature_store") as fs,
        mock.patch.object(rest, "_project_path", side_effect=lambda *p: list(p)),
        mock.patch.object(rest, "_send_request", return_value=response) as send,
        mock.patch.object(ds, "_create_connector") as create,
    ):
        fs.return_value.id = 7
        result = CliRunner().invoke(
            cli, ["datasource", "create", "sql", "n", *_MINIMAL["sql"], "--test"]
        )
    return result, send, create


def test_test_only_checks_the_connection_and_creates_nothing():
    result, send, create = _tested({"statusCode": 0, "connectionOutput": "OK"})

    assert result.exit_code == 0, result.output
    create.assert_not_called()
    assert send.call_args.args[1][-1] == "testConnection"
    assert send.call_args.kwargs["json_body"]["storageConnectorType"] == "SQL"


def test_a_failed_test_exits_with_the_checkers_output():
    result, _, _ = _tested({"statusCode": 1, "connectionOutput": "refused"})

    assert result.exit_code == 1
    assert "refused" in result.output


def test_labels_lists_the_gmail_labels_by_id():
    fs = mock.MagicMock()
    fs.get_data_source.return_value.storage_connector.get_labels.return_value = {
        "INBOX": "INBOX",
        "Label_7": "receipts",
    }
    with mock.patch.object(ds.session, "get_feature_store", return_value=fs):
        result = CliRunner().invoke(cli, ["datasource", "labels", "inbox"])

    assert result.exit_code == 0, result.output
    assert "Label_7" in result.output and "receipts" in result.output


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["--auth-type", "OAUTH"], "--auth-type OAUTH needs --refresh-token"),
        (
            ["--auth-type", "CLIENT_CREDENTIALS", "--client-secret", "s"],
            "--auth-type CLIENT_CREDENTIALS needs --tenant-id",
        ),
        (
            [
                "--auth-type",
                "CLIENT_CREDENTIALS",
                "--tenant-id",
                "Common",
                "--client-secret",
                "s",
            ],
            "--auth-type CLIENT_CREDENTIALS needs --tenant-id",
        ),
        (
            ["--auth-type", "CLIENT_CREDENTIALS", "--tenant-id", "contoso.com"],
            "--auth-type CLIENT_CREDENTIALS needs --client-secret",
        ),
    ],
)
def test_outlook_credentials_follow_the_auth_type(argv, message):
    assert message in _refused(
        ["outlook", "n", "--mailbox", "a@contoso.com", "--client-id", "app", *argv]
    )


def test_tables_lists_notion_databases_by_id_and_title():
    from hsfs.storage_connector import CRMAndAnalyticsConnector

    fs = mock.MagicMock()
    sc = CRMAndAnalyticsConnector(
        id=1, name="notion", featurestore_id=67, crm_type="NOTION", api_key="k"
    )
    fs.get_data_source.return_value.storage_connector = sc
    databases = [
        {"id": "1f2e3d4c-5b6a-4978-8695-a4b3c2d1e0f9", "title": "Roadmap"},
        {"id": "2a3b4c5d-6e7f-4081-9293-a4b5c6d7e8f9", "title": ""},
    ]
    with (
        mock.patch.object(ds.session, "get_feature_store", return_value=fs),
        mock.patch.object(
            sc._data_source_api, "_get_notion_databases", return_value=databases
        ),
    ):
        result = CliRunner().invoke(cli, ["datasource", "tables", "notion"])

    assert result.exit_code == 0, result.output
    assert "TITLE" in result.output
    assert "1f2e3d4c-5b6a-4978-8695-a4b3c2d1e0f9" in result.output
    assert "Roadmap" in result.output
    assert "(untitled)" in result.output


def test_labels_lists_the_outlook_folders_by_id():
    from hsfs.storage_connector import OutlookConnector

    fs = mock.MagicMock()
    sc = mock.MagicMock(spec=OutlookConnector)
    sc.get_folders.return_value = {"f1": "Inbox/Projects"}
    fs.get_data_source.return_value.storage_connector = sc
    with mock.patch.object(ds.session, "get_feature_store", return_value=fs):
        result = CliRunner().invoke(cli, ["datasource", "labels", "outlook"])

    assert result.exit_code == 0, result.output
    assert "Inbox/Projects" in result.output


def test_sync_passes_outlook_labels_as_folders_and_refuses_a_query():
    from hsfs.storage_connector import OutlookConnector

    fs = mock.MagicMock()
    data_source = fs.get_data_source.return_value
    data_source.storage_connector = mock.MagicMock(spec=OutlookConnector)
    data_source.sync.return_value.name = "outlook_outlook_sync"
    with mock.patch.object(ds.session, "get_feature_store", return_value=fs):
        refused = CliRunner().invoke(
            cli, ["datasource", "sync", "outlook", "--query", "from:bob"]
        )
        result = CliRunner().invoke(
            cli, ["datasource", "sync", "outlook", "--label", "f1", "--no-start"]
        )

    assert refused.exit_code != 0 and "Gmail only" in refused.output
    assert result.exit_code == 0, result.output
    assert data_source.sync.call_args.kwargs["folders"] == ["f1"]
    assert "query" not in data_source.sync.call_args.kwargs


def test_confluence_data_center_takes_a_token_from_the_environment():
    body = _create(
        [
            "confluence",
            "n",
            "--deployment",
            "data_center",
            "--url",
            "https://wiki.example.com/confluence",
        ],
        env={"HOPSWORKS_DS_CONFLUENCE_TOKEN": "pat"},
    )
    assert (body["deployment"], body["baseUrl"], body["token"]) == (
        "DATA_CENTER",
        "https://wiki.example.com/confluence",
        "pat",
    )
    assert "username" not in body


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (
            ["--deployment", "CLOUD", "--url", "https://example.atlassian.net"],
            "--deployment CLOUD needs --username",
        ),
        (
            [
                "--deployment",
                "DATA_CENTER",
                "--url",
                "https://wiki.example.com",
                "--username",
                "u",
            ],
            "--deployment DATA_CENTER does not take --username",
        ),
        (
            ["--deployment", "CLOUD", "--url", "http://example.atlassian.net"],
            "--url takes the https:// URL",
        ),
    ],
)
def test_confluence_options_follow_the_deployment(argv, message):
    assert message in _refused(["confluence", "n", *argv, "--token", "t"])


def test_confluence_service_account_sends_the_client_credentials():
    body = _create(
        [
            "confluence",
            "n",
            "--deployment",
            "CLOUD",
            "--url",
            "https://example.atlassian.net",
            "--auth-method",
            "SERVICE_ACCOUNT_OAUTH",
            "--client-id",
            "cid",
        ],
        env={"HOPSWORKS_DS_CONFLUENCE_CLIENT_SECRET": "cs"},
    )
    assert (body["authMethod"], body["clientId"], body["clientSecret"]) == (
        "SERVICE_ACCOUNT_OAUTH",
        "cid",
        "cs",
    )
    assert "token" not in body and "username" not in body


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (
            ["--deployment", "CLOUD", "--client-id", "c", "--client-secret", "s"],
            "does not take --client-id, --client-secret",
        ),
        (
            ["--deployment", "CLOUD", "--auth-method", "SERVICE_ACCOUNT_OAUTH"],
            "--auth-method SERVICE_ACCOUNT_OAUTH needs --client-id, --client-secret",
        ),
        (
            [
                "--deployment",
                "CLOUD",
                "--auth-method",
                "SERVICE_ACCOUNT_OAUTH",
                "--client-id",
                "c",
                "--client-secret",
                "s",
                "--username",
                "u",
            ],
            "--auth-method SERVICE_ACCOUNT_OAUTH does not take --username",
        ),
        (
            [
                "--deployment",
                "DATA_CENTER",
                "--auth-method",
                "SERVICE_ACCOUNT_OAUTH",
                "--client-id",
                "c",
                "--client-secret",
                "s",
            ],
            "is for --deployment CLOUD",
        ),
    ],
)
def test_confluence_service_account_options(argv, message):
    url = (
        "https://wiki.example.com"
        if "DATA_CENTER" in argv
        else "https://example.atlassian.net"
    )
    assert message in _refused(["confluence", "n", "--url", url, *argv])


@pytest.mark.parametrize(
    ("argv", "secret"),
    [
        (["--deployment", "CLOUD", "--username", "me@example.com"], "token"),
        (["--deployment", "DATA_CENTER"], "token"),
        (
            [
                "--deployment",
                "CLOUD",
                "--auth-method",
                "SERVICE_ACCOUNT_OAUTH",
                "--client-id",
                "cid",
            ],
            "clientSecret",
        ),
    ],
    ids=["cloud_api_token", "data_center", "service_account"],
)
def test_confluence_prompts_on_a_terminal_for_the_secret_of_its_auth_method(
    monkeypatch, argv, secret
):
    monkeypatch.setattr(ds, "_interactive", lambda: True)
    url = (
        "https://wiki.example.com"
        if "DATA_CENTER" in argv
        else "https://example.atlassian.net"
    )
    with mock.patch.object(ds, "_create_connector") as create:
        result = CliRunner().invoke(
            cli,
            ["datasource", "create", "confluence", "n", "--url", url, *argv],
            input="typed\n",
        )

    assert result.exit_code == 0, result.output
    body = create.call_args.args[1]
    assert body[secret] == "typed"
    # one prompt, for the chosen method's secret only
    assert ({"token", "clientSecret"} - {secret}).isdisjoint(body)
    assert "typed" not in result.output


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (
            ["--deployment", "CLOUD", "--username", "me@example.com"],
            "--deployment CLOUD needs --token",
        ),
        (
            [
                "--deployment",
                "CLOUD",
                "--auth-method",
                "SERVICE_ACCOUNT_OAUTH",
                "--client-id",
                "cid",
            ],
            "--auth-method SERVICE_ACCOUNT_OAUTH needs --client-secret",
        ),
    ],
)
def test_confluence_without_a_terminal_refuses_a_missing_secret(
    monkeypatch, argv, message
):
    monkeypatch.setattr(ds, "_interactive", lambda: False)

    assert message in _refused(
        ["confluence", "n", "--url", "https://example.atlassian.net", *argv]
    )


def test_snowflake_client_credentials_send_the_token_url_and_secret():
    body = _create(
        [
            "snowflake",
            "s",
            *_without(_MINIMAL["snowflake"], "--password"),
            "--token-url",
            "https://login.example.com/token",
            "--client-id",
            "cid",
            "--client-secret",
            "cs",
            "--role",
            "ANALYST",
        ]
    )
    assert (body["tokenUrl"], body["clientId"], body["clientSecret"]) == (
        "https://login.example.com/token",
        "cid",
        "cs",
    )
    assert "password" not in body and "scope" not in body


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        (["--client-id", "c", "--client-secret", "s"], "needs --scope or --role"),
        (["--client-id", "c", "--role", "R"], "needs --client-id and --client-secret"),
        (
            [
                "--client-id",
                "c",
                "--client-secret",
                "s",
                "--role",
                "R",
                "--password",
                "p",
            ],
            "Choose one of --password, --private-key and --token-url",
        ),
    ],
)
def test_snowflake_client_credentials_options(extra, message):
    argv = [
        "snowflake",
        "s",
        *_without(_MINIMAL["snowflake"], "--password"),
        "--token-url",
        "https://login.example.com/token",
        *extra,
    ]
    assert message in _refused(argv)


def test_spaces_lists_the_confluence_spaces():
    from hsfs.storage_connector import ConfluenceConnector

    fs = mock.MagicMock()
    sc = mock.MagicMock(spec=ConfluenceConnector)
    sc.get_spaces.return_value = [
        {"id": "1", "key": "ENG", "name": "Engineering", "type": "global"}
    ]
    fs.get_data_source.return_value.storage_connector = sc
    with mock.patch.object(ds.session, "get_feature_store", return_value=fs):
        result = CliRunner().invoke(
            cli, ["datasource", "spaces", "wiki", "--key", "ENG"]
        )

    assert result.exit_code == 0, result.output
    assert "Engineering" in result.output
    sc.get_spaces.assert_called_once_with(key="ENG")


def test_spaces_refuses_another_data_source_type():
    from hsfs.storage_connector import OutlookConnector

    fs = mock.MagicMock()
    fs.get_data_source.return_value.storage_connector = mock.MagicMock(
        spec=OutlookConnector
    )
    with mock.patch.object(ds.session, "get_feature_store", return_value=fs):
        result = CliRunner().invoke(cli, ["datasource", "spaces", "outlook"])

    assert result.exit_code != 0 and "not a Confluence data source" in result.output


def _sync(connector_class, argv):
    fs = mock.MagicMock()
    data_source = fs.get_data_source.return_value
    data_source.storage_connector = mock.MagicMock(spec=connector_class)
    data_source.sync.return_value.name = "job"
    with mock.patch.object(ds.session, "get_feature_store", return_value=fs):
        result = CliRunner().invoke(cli, ["datasource", "sync", "src", *argv])
    return result, data_source.sync


def test_sync_passes_confluence_spaces_and_options():
    from hsfs.storage_connector import ConfluenceConnector

    result, sync = _sync(
        ConfluenceConnector,
        [
            "--space",
            "ENG",
            "--space",
            "OPS",
            "--no-blog-posts",
            "--full-load",
            "--full-refresh-days",
            "3",
            "--no-start",
        ],
    )

    assert result.exit_code == 0, result.output
    kwargs = sync.call_args.kwargs
    assert kwargs["spaces"] == ["ENG", "OPS"]
    assert (
        kwargs["include_blog_posts"],
        kwargs["include_attachments"],
        kwargs["sync_mode"],
        kwargs["full_refresh_days"],
    ) == (False, True, "FULL_LOAD", 3)
    assert "loading_strategy" not in kwargs and "query" not in kwargs


@pytest.mark.parametrize(
    "argv",
    [
        ["--space", "ENG", "--query", "x"],
        ["--space", "ENG", "--label", "INBOX"],
        ["--space", "ENG", "--start-date", "2026-01-01"],
        ["--space", "ENG", "--strategy", "FULL_LOAD"],
        [],
    ],
)
def test_sync_refuses_mail_options_for_confluence(argv):
    from hsfs.storage_connector import ConfluenceConnector

    result, sync = _sync(ConfluenceConnector, argv)

    assert result.exit_code != 0
    sync.assert_not_called()


@pytest.mark.parametrize(
    "argv", [["--space", "ENG"], ["--full-load"], ["--full-refresh-days", "3"]]
)
def test_sync_refuses_confluence_options_for_mail(argv):
    from hsfs.storage_connector import GmailConnector

    result, sync = _sync(GmailConnector, argv)

    assert result.exit_code != 0 and "only applies to Confluence" in result.output
    sync.assert_not_called()


def test_sharepoint_sends_the_site_and_the_secret():
    body = _create(
        [
            "sharepoint",
            "n",
            *_MINIMAL["sharepoint"],
            "--cloud",
            "US_GOV",
            "--site-id",
            "sid",
        ]
    )

    assert body["tenantId"] == "t"
    assert body["clientId"] == "c"
    assert body["clientSecret"] == "s"
    assert body["siteUrl"] == "https://contoso.sharepoint.com/sites/Finance"
    assert body["siteId"] == "sid"
    assert body["cloud"] == "US_GOV"


def test_sharepoint_secret_is_read_from_its_scoped_environment_variable():
    argv = _without(_MINIMAL["sharepoint"], "--client-secret")
    body = _create(
        ["sharepoint", "n", *argv],
        env={"HOPSWORKS_DS_SHAREPOINT_CLIENT_SECRET": "from-env"},
    )

    assert body["clientSecret"] == "from-env"


# region hops datasource sharepoint


def _sharepoint(argv: list[str], connector_type: str = "SHAREPOINT"):
    """Run ``datasource sharepoint ...`` against a mocked connector; return (result, connector)."""
    from hsfs.storage_connector import SharePointConnector

    sc = mock.create_autospec(SharePointConnector, instance=True)
    sc.type = connector_type
    sc.script_path = "/Projects/p/DataSources/n/sharepoint_sync.py"
    with mock.patch.object(ds.session, "get_feature_store") as fs:
        fs.return_value.get_data_source.return_value.storage_connector = sc
        result = CliRunner().invoke(cli, ["datasource", "sharepoint", *argv])
    return result, sc


def _a_sync(**fields):
    sync = mock.Mock()
    sync.configure_mock(
        id=5,
        dataset_name="sharepoint",
        drive_id="b!1",
        drive_name="Documents",
        folder_path="Reports",
        cron_expression="0 0 * ? * *",
        paused=False,
        state="IDLE",
        last_run_finished=None,
        files_total=3,
        bytes_total=30,
        audit_path="/Projects/p/DataSources/n/audit/sharepoint",
        **fields,
    )
    return sync


def test_sharepoint_commands_refuse_another_type_of_data_source():
    result, sc = _sharepoint(["drives", "n"], connector_type="S3")

    assert result.exit_code == 1
    assert "not SHAREPOINT" in result.output
    sc.list_drives.assert_not_called()


def test_sharepoint_drives_and_folders():
    result, sc = _sharepoint(["drives", "n"])
    assert result.exit_code == 0, result.output
    sc.list_drives.assert_called_once_with()

    result, sc = _sharepoint(["folders", "n", "--drive", "b!1", "--path", "Reports"])
    assert result.exit_code == 0, result.output
    sc.list_folders.assert_called_once_with("b!1", "Reports")


def test_sharepoint_copy_is_a_copy_folder():
    result, sc = _sharepoint(["copy", "n", "--drive", "b!1", "--folder", "Reports"])

    assert result.exit_code == 0, result.output
    sc.copy_folder.assert_called_once_with(
        drive_id="b!1",
        folder_path="Reports",
        dataset_name="sharepoint",
        alert_receiver=None,
        index_files=False,
    )


def test_sharepoint_sync_create_defaults_to_an_hourly_mirror_run_now():
    result, sc = _sharepoint(["sync", "create", "n", "--drive", "b!1"])

    assert result.exit_code == 0, result.output
    sc.create_sync.assert_called_once_with(
        drive_id="b!1",
        folder_path="",
        dataset_name="sharepoint",
        schedule="0 0 * ? * *",
        include=[],
        exclude=[],
        max_file_size_mb=1024,
        mirror_deletions=True,
        alert_receiver=None,
        run_now=True,
        index_files=False,
        index_feature_group=None,
    )


def test_sharepoint_sync_create_passes_every_option():
    result, sc = _sharepoint(
        [
            "sync",
            "create",
            "n",
            "--drive",
            "b!1",
            "--folder",
            "Reports",
            "--dataset",
            "reports",
            "--cron",
            "0 0 2 ? * *",
            "--include",
            "*.pdf",
            "--include",
            "*.xlsx",
            "--exclude",
            "drafts/**",
            "--max-file-size-mb",
            "0",
            "--no-mirror-deletions",
            "--alert-receiver",
            "ops",
            "--no-run-now",
            "--index-feature-group",
            "reports_index",
        ]
    )

    assert result.exit_code == 0, result.output
    kwargs = sc.create_sync.call_args.kwargs
    assert kwargs["schedule"] == "0 0 2 ? * *"
    assert kwargs["include"] == ["*.pdf", "*.xlsx"]
    assert kwargs["exclude"] == ["drafts/**"]
    assert kwargs["max_file_size_mb"] == 0
    assert kwargs["mirror_deletions"] is False
    assert kwargs["alert_receiver"] == "ops"
    assert kwargs["run_now"] is False
    assert kwargs["index_feature_group"] == "reports_index"


def test_sharepoint_sync_list():
    result, sc = _sharepoint(["sync", "list", "n"])
    assert result.exit_code == 0, result.output
    sc.get_syncs.assert_called_once_with()


@pytest.mark.parametrize(
    ("command", "method"),
    [
        ("run", "run"),
        ("pause", "pause"),
        ("resume", "resume"),
        ("resync", "force_full_resync"),
        ("status", "status"),
    ],
)
def test_sharepoint_sync_actions_call_the_sync(command, method):
    sync = _a_sync()
    sync.status.return_value = {"state": "IDLE"}
    with mock.patch.object(ds, "_sync", return_value=sync) as get:
        result = CliRunner().invoke(
            cli, ["datasource", "sharepoint", "sync", command, "n", "5"]
        )

    assert result.exit_code == 0, result.output
    assert get.call_args.args[1:] == ("n", 5)
    getattr(sync, method).assert_called_once_with()


_EXECUTION = mock.Mock(
    spec=["id", "state", "final_status", "submission_time"],
    id=901,
    state="INITIALIZING",
    final_status="UNDEFINED",
    submission_time=None,
)


@pytest.mark.parametrize(
    ("returned", "expected"),
    [(_EXECUTION, {"id": 901, "state": "INITIALIZING"}), (None, None)],
)
def test_sharepoint_sync_resync_prints_the_execution_as_json(
    monkeypatch, returned, expected
):
    monkeypatch.setattr(output, "JSON_MODE", False)
    sync = _a_sync()
    sync.force_full_resync.return_value = returned
    with mock.patch.object(ds, "_sync", return_value=sync):
        result = CliRunner().invoke(
            cli, ["--json", "datasource", "sharepoint", "sync", "resync", "n", "5"]
        )

    assert result.exit_code == 0, result.output
    printed = json.loads(result.output)
    if expected is None:
        assert printed is None
    else:
        assert printed.items() >= expected.items()


@pytest.mark.parametrize(
    ("argv", "expected"),
    [(["--cron", "0 0 2 ? * *"], "0 0 2 ? * *"), (["--none"], None)],
)
def test_sharepoint_sync_schedule(argv, expected):
    sync = _a_sync()
    with mock.patch.object(ds, "_sync", return_value=sync):
        result = CliRunner().invoke(
            cli, ["datasource", "sharepoint", "sync", "schedule", "n", "5", *argv]
        )

    assert result.exit_code == 0, result.output
    sync.set_schedule.assert_called_once_with(expected)


@pytest.mark.parametrize("argv", [[], ["--cron", "0 0 2 ? * *", "--none"]])
def test_sharepoint_sync_schedule_takes_exactly_one_of_cron_and_none(argv):
    sync = _a_sync()
    with mock.patch.object(ds, "_sync", return_value=sync):
        result = CliRunner().invoke(
            cli, ["datasource", "sharepoint", "sync", "schedule", "n", "5", *argv]
        )

    assert result.exit_code == 2
    sync.set_schedule.assert_not_called()


def test_sharepoint_sync_set_folder():
    sync = _a_sync()
    with mock.patch.object(ds, "_sync", return_value=sync):
        result = CliRunner().invoke(
            cli,
            [
                "datasource",
                "sharepoint",
                "sync",
                "set-folder",
                "n",
                "5",
                "--folder",
                "R",
            ],
        )

    assert result.exit_code == 0, result.output
    sync.set_folder.assert_called_once_with("R")


@pytest.mark.parametrize(
    "argv,fields",
    [
        (["--on"], {"index_files": True}),
        (
            ["--on", "--feature-group", "docs"],
            {"index_files": True, "index_feature_group": "docs"},
        ),
        (["--off"], {"index_files": False}),
    ],
)
def test_sharepoint_sync_index(argv, fields):
    sync = _a_sync()
    with mock.patch.object(ds, "_sync", return_value=sync):
        result = CliRunner().invoke(
            cli, ["datasource", "sharepoint", "sync", "index", "n", "5", *argv]
        )

    assert result.exit_code == 0, result.output
    sync.update.assert_called_once_with(**fields)


def test_sharepoint_sync_delete_confirms_and_passes_its_flags():
    sync = _a_sync()
    with mock.patch.object(ds, "_sync", return_value=sync):
        aborted = CliRunner().invoke(
            cli, ["datasource", "sharepoint", "sync", "delete", "n", "5"], input="n\n"
        )
        result = CliRunner().invoke(
            cli,
            [
                "datasource",
                "sharepoint",
                "sync",
                "delete",
                "n",
                "5",
                "--keep-files",
                "--force",
                "--yes",
            ],
        )

    assert aborted.exit_code == 1
    assert result.exit_code == 0, result.output
    sync.delete.assert_called_once_with(keep_files=True, force=True)
    assert "Deleted sync 5" in result.output


def test_sharepoint_sync_delete_reports_a_pending_delete():
    sync = _a_sync()
    sync.delete.return_value = False
    with mock.patch.object(ds, "_sync", return_value=sync):
        result = CliRunner().invoke(
            cli,
            [
                "datasource",
                "sharepoint",
                "sync",
                "delete",
                "n",
                "5",
                "--force",
                "--yes",
            ],
        )

    assert result.exit_code == 0, result.output
    assert "Deleted sync" not in result.output
    assert "still DELETING" in result.output
    assert "hops datasource sharepoint sync delete n 5 --force --yes" in result.output


@pytest.mark.parametrize("deleted", [True, False])
def test_sharepoint_sync_delete_json_says_whether_it_finished(monkeypatch, deleted):
    monkeypatch.setattr(output, "JSON_MODE", False)
    sync = _a_sync()
    sync.delete.return_value = deleted
    with mock.patch.object(ds, "_sync", return_value=sync):
        result = CliRunner().invoke(
            cli,
            [
                "--json",
                "datasource",
                "sharepoint",
                "sync",
                "delete",
                "n",
                "5",
                "--force",
            ],
        )

    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == {"id": 5, "deleted": deleted}


def test_sharepoint_sync_audit_prints_the_rows():
    sync = _a_sync()
    sync.get_audit.return_value = [
        {
            "execution_id": 812,
            "op": "renamed",
            "kind": "file",
            "path": "new.csv",
            "src_path": "old.csv",
        }
    ]
    with mock.patch.object(ds, "_sync", return_value=sync):
        result = CliRunner().invoke(
            cli,
            [
                "datasource",
                "sharepoint",
                "sync",
                "audit",
                "n",
                "5",
                "--day",
                "2026-10-20",
            ],
        )

    assert result.exit_code == 0, result.output
    sync.get_audit.assert_called_once_with(day="2026-10-20")
    assert "old.csv" in result.output


def test_sharepoint_reset_script():
    result, sc = _sharepoint(["reset-script", "n", "--yes"])

    assert result.exit_code == 0, result.output
    sc.reset_script.assert_called_once_with()


# endregion


# region sftp and google-drive create


_PEM = "-----BEGIN OPENSSH PRIVATE KEY-----\nabc\n-----END OPENSSH PRIVATE KEY-----\n"
_SA_KEY = {
    "type": "service_account",
    "client_email": "drive@p.iam.gserviceaccount.com",
    "private_key": "-----BEGIN PRIVATE KEY-----\nx\n-----END PRIVATE KEY-----\n",
}


def test_sftp_password_sends_the_defaults_and_derives_the_auth_type():
    body = _create(["sftp", "n", *_MINIMAL["sftp"]])

    assert body == {
        "type": "featurestoreSftpConnectorDTO",
        "name": "n",
        "storageConnectorType": "SFTP",
        "description": "",
        "host": "sftp.example.com",
        "port": 22,
        "username": "u",
        "path": "/",
        "password": "p",
        "authType": "PASSWORD",
    }


def test_sftp_private_key_file_is_read_and_sent_as_the_key(tmp_path):
    key = tmp_path / "id_ed25519"
    key.write_text(_PEM)

    body = _create(
        [
            "sftp",
            "n",
            "--host",
            "sftp.example.com",
            "--port",
            "2222",
            "--username",
            "u",
            "--path",
            "/outgoing",
            "--private-key-file",
            str(key),
            "--passphrase",
            "pp",
            "--description",
            "partner drop",
        ]
    )

    assert body["port"] == 2222 and body["path"] == "/outgoing"
    assert body["authType"] == "PRIVATE_KEY"
    assert body["privateKey"] == _PEM
    assert body["passphrase"] == "pp"
    assert body["description"] == "partner drop"
    assert "password" not in body


def test_sftp_secrets_are_read_from_the_environment():
    body = _create(
        ["sftp", "n", "--host", "h", "--username", "u"],
        env={"HOPSWORKS_DS_SFTP_PASSWORD": "from-env"},
    )

    assert body["password"] == "from-env" and body["authType"] == "PASSWORD"


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        ([], "exactly one of --password, --private-key-file"),
        (
            ["--password", "p", "--passphrase", "pp"],
            "--passphrase needs --private-key-file",
        ),
        (["--password", "p", "--host", "sftp://h"], "--host takes the bare host name"),
        (["--password", "p", "--host", "h/data"], "--host takes the bare host name"),
        (["--password", "p", "--host", "user@h"], "--host takes the bare host name"),
        (["--password", "p", "--host", "h:22"], "--host takes the bare host name"),
        (["--password", "p", "--host", "h example"], "--host takes the bare host name"),
        (["--password", "p", "--port", "70000"], "--port is between 1 and 65535"),
        (["--password", "p", "--port", "0"], "--port is between 1 and 65535"),
        (["--password", "p", "--path", "data"], "--path is an absolute path"),
        (["--password", "p", "--path", "/a/../b"], "--path is an absolute path"),
        (["--password", "p", "--path", "/.."], "--path is an absolute path"),
        (["--password", "p", "--path", "/../x"], "--path is an absolute path"),
    ],
)
def test_sftp_refuses_inconsistent_options(argv, message):
    assert message in _refused(["sftp", "n", "--host", "h", "--username", "u", *argv])


def test_sftp_refuses_a_password_together_with_a_key_file(tmp_path):
    key = tmp_path / "k.pem"
    key.write_text(_PEM)

    output = _refused(
        [
            "sftp",
            "n",
            "--host",
            "h",
            "--username",
            "u",
            "--password",
            "p",
            "--private-key-file",
            str(key),
        ]
    )

    assert "exactly one of --password, --private-key-file" in output


def test_sftp_refuses_a_key_file_that_is_not_pem(tmp_path):
    key = tmp_path / "k.json"
    key.write_text(json.dumps(_SA_KEY))

    output = _refused(
        ["sftp", "n", "--host", "h", "--username", "u", "--private-key-file", str(key)]
    )

    assert "not a PEM private key" in output


def test_sftp_path_may_contain_dots_inside_a_segment():
    body = _create(
        [
            "sftp",
            "n",
            "--host",
            "h",
            "--username",
            "u",
            "--password",
            "p",
            "--path",
            "/a..b/.hidden",
        ]
    )

    assert body["path"] == "/a..b/.hidden"


def test_sftp_refuses_a_binary_key_file(tmp_path):
    key = tmp_path / "id_rsa.bin"
    key.write_bytes(b"\xff\xfe\x00binary")

    result, create = _invoke(
        ["sftp", "n", "--host", "h", "--username", "u", "--private-key-file", str(key)]
    )

    assert result.exit_code == 1, result.output
    assert "not UTF-8 text" in result.output
    create.assert_not_called()


def test_sftp_refuses_a_missing_key_file():
    result, create = _invoke(
        [
            "sftp",
            "n",
            "--host",
            "h",
            "--username",
            "u",
            "--private-key-file",
            "/nonexistent.pem",
        ]
    )

    assert result.exit_code == 2
    assert "does not exist" in result.output
    create.assert_not_called()


def _create_google_drive(
    argv: list[str], *, create_fails: bool = False, existing: tuple[str, ...] = ()
):
    """Run ``create google-drive`` with the upload and the request mocked.

    ``existing`` lists the project paths the dataset API reports as present.
    """
    project = mock.Mock()
    project.name = "p"
    dataset_api = project.get_dataset_api.return_value
    dataset_api.exists.side_effect = lambda path: path in existing
    with (
        mock.patch.object(ds.session, "get_project", return_value=project),
        mock.patch.object(ds, "_create_connector") as create,
    ):
        if create_fails:
            create.side_effect = ds.click.ClickException("Create failed: refused")
        result = CliRunner().invoke(
            cli, ["datasource", "create", "google-drive", *argv]
        )
    return result, create, dataset_api


def test_google_drive_uploads_the_key_file_and_sends_its_path(tmp_path):
    key = tmp_path / "drive-sa.json"
    key.write_text(json.dumps(_SA_KEY))

    result, create, dataset_api = _create_google_drive(
        [
            "n",
            "--key-file",
            str(key),
            "--folder-id",
            "1AbC_-x",
            "--folder-name",
            "Handbook",
        ]
    )

    assert result.exit_code == 0, result.output
    dataset_api.mkdir.assert_has_calls(
        [mock.call("Resources/datasources"), mock.call("Resources/datasources/n")]
    )
    dataset_api.upload.assert_called_once_with(
        str(key), "Resources/datasources/n", overwrite=False
    )
    dataset_api.remove.assert_not_called()
    assert create.call_args.args[1] == {
        "type": "featurestoreGoogleDriveConnectorDTO",
        "name": "n",
        "storageConnectorType": "GOOGLE_DRIVE",
        "description": "",
        "folderId": "1AbC_-x",
        "folderName": "Handbook",
        "keyPath": "/Projects/p/Resources/datasources/n/drive-sa.json",
    }


def test_google_drive_removes_the_uploaded_key_when_the_create_fails(tmp_path):
    key = tmp_path / "drive-sa.json"
    key.write_text(json.dumps(_SA_KEY))

    result, _, dataset_api = _create_google_drive(
        ["n", "--key-file", str(key), "--folder-id", "1abc"], create_fails=True
    )

    assert result.exit_code == 1
    assert "refused" in result.output
    # The file goes first, then the directory this run created; not its parent.
    assert dataset_api.remove.call_args_list == [
        mock.call("Resources/datasources/n/drive-sa.json"),
        mock.call("Resources/datasources/n"),
    ]


def test_google_drive_undo_keeps_a_directory_that_already_existed(tmp_path):
    key = tmp_path / "drive-sa.json"
    key.write_text(json.dumps(_SA_KEY))

    result, _, dataset_api = _create_google_drive(
        ["n", "--key-file", str(key), "--folder-id", "1abc"],
        create_fails=True,
        existing=("Resources/datasources", "Resources/datasources/n"),
    )

    assert result.exit_code == 1
    dataset_api.mkdir.assert_not_called()
    dataset_api.remove.assert_called_once_with("Resources/datasources/n/drive-sa.json")


def test_google_drive_never_replaces_an_existing_key(tmp_path):
    """The key of a data source of the same name stays, and is not deleted by the undo."""
    key = tmp_path / "drive-sa.json"
    key.write_text(json.dumps(_SA_KEY))

    result, create, dataset_api = _create_google_drive(
        ["n", "--key-file", str(key), "--folder-id", "1abc"],
        existing=(
            "Resources/datasources",
            "Resources/datasources/n",
            "Resources/datasources/n/drive-sa.json",
        ),
    )

    assert result.exit_code == 1, result.output
    assert "already exists" in result.output
    assert (
        "--key-path /Projects/p/Resources/datasources/n/drive-sa.json" in result.output
    )
    dataset_api.upload.assert_not_called()
    dataset_api.remove.assert_not_called()
    create.assert_not_called()


def test_google_drive_test_removes_only_what_it_uploaded(tmp_path):
    key = tmp_path / "drive-sa.json"
    key.write_text(json.dumps(_SA_KEY))
    project = mock.Mock()
    project.name = "p"
    dataset_api = project.get_dataset_api.return_value
    dataset_api.exists.side_effect = lambda path: path == "Resources/datasources"
    with (
        mock.patch.object(ds.session, "get_project", return_value=project),
        mock.patch.object(ds, "_test_connector") as test,
        mock.patch.object(ds, "_create_connector") as create,
    ):
        result = CliRunner().invoke(
            cli,
            [
                "datasource",
                "create",
                "google-drive",
                "n",
                "--key-file",
                str(key),
                "--folder-id",
                "1abc",
                "--test",
            ],
        )

    assert result.exit_code == 0, result.output
    test.assert_called_once()
    create.assert_not_called()
    assert dataset_api.remove.call_args_list == [
        mock.call("Resources/datasources/n/drive-sa.json"),
        mock.call("Resources/datasources/n"),
    ]


@pytest.mark.parametrize("name", ["../Jupyter", "a/b", "a b", "n.json"])
def test_google_drive_upload_needs_a_plain_name(tmp_path, name):
    key = tmp_path / "drive-sa.json"
    key.write_text(json.dumps(_SA_KEY))

    result, create, dataset_api = _create_google_drive(
        [name, "--key-file", str(key), "--folder-id", "1abc"]
    )

    assert result.exit_code == 1, result.output
    assert "letters, digits, - and _" in result.output
    dataset_api.upload.assert_not_called()
    dataset_api.mkdir.assert_not_called()
    create.assert_not_called()


def test_google_drive_key_path_takes_any_name():
    result, create, _ = _create_google_drive(["../Jupyter", *_MINIMAL["google-drive"]])

    assert result.exit_code == 0, result.output
    assert create.call_args.args[1]["name"] == "../Jupyter"


def test_google_drive_key_path_uses_an_uploaded_key_without_uploading():
    result, create, dataset_api = _create_google_drive(["n", *_MINIMAL["google-drive"]])

    assert result.exit_code == 0, result.output
    dataset_api.upload.assert_not_called()
    body = create.call_args.args[1]
    assert body["keyPath"] == "/Projects/p/Resources/sa.json"
    assert body["folderId"] == "1abc"
    assert "folderName" not in body


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["--folder-id", "1abc"], "exactly one of --key-file, --key-path"),
        (
            ["--key-path", "/Projects/p/k.json", "--folder-id", "bad id"],
            "--folder-id is the folder's Drive ID",
        ),
        (
            [
                "--key-path",
                "/Projects/p/k.json",
                "--folder-id",
                "https://drive.google.com/drive/folders/1abc",
            ],
            "--folder-id is the folder's Drive ID",
        ),
    ],
)
def test_google_drive_refuses_inconsistent_options(argv, message):
    assert message in _refused(["google-drive", "n", *argv])


def test_google_drive_refuses_a_key_file_that_is_not_a_service_account_key(tmp_path):
    not_json = tmp_path / "k.pem"
    not_json.write_text(_PEM)
    no_email = tmp_path / "k.json"
    no_email.write_text(json.dumps({"private_key": "x"}))

    assert "is not JSON" in _refused(
        ["google-drive", "n", "--key-file", str(not_json), "--folder-id", "1abc"]
    )
    assert "not a service account key" in _refused(
        ["google-drive", "n", "--key-file", str(no_email), "--folder-id", "1abc"]
    )


def test_google_drive_refuses_a_key_file_with_a_key_path(tmp_path):
    key = tmp_path / "k.json"
    key.write_text(json.dumps(_SA_KEY))

    output = _refused(
        [
            "google-drive",
            "n",
            "--key-file",
            str(key),
            "--key-path",
            "/Projects/p/k.json",
            "--folder-id",
            "1abc",
        ]
    )

    assert "exactly one of --key-file, --key-path" in output


def _info(sc, *flags: str) -> str:
    with mock.patch.object(ds.session, "get_feature_store") as fs:
        fs.return_value.get_data_source.return_value.storage_connector = sc
        result = CliRunner().invoke(cli, ["datasource", "info", sc.name, *flags])
    assert result.exit_code == 0, result.output
    return result.output


def test_info_json_carries_the_read_only_fields_and_no_secret(monkeypatch):
    from hsfs.storage_connector import GoogleDriveConnector, SftpConnector

    sftp = SftpConnector(
        3,
        "partner",
        67,
        host="h",
        username="u",
        auth_type="PASSWORD",
        credentials_set=True,
        password="never-shown",
    )
    drive = GoogleDriveConnector(
        4,
        "drive",
        67,
        key_path="/Projects/p/k.json",
        folder_id="1abc",
        service_account_email="drive@p.iam.gserviceaccount.com",
    )

    sftp_json = json.loads(_info(sftp, "--json"))
    monkeypatch.setattr(output, "JSON_MODE", False)
    drive_json = json.loads(_info(drive, "--json"))
    monkeypatch.setattr(output, "JSON_MODE", False)

    assert sftp_json["credentialsSet"] is True
    assert "password" not in sftp_json and "never-shown" not in json.dumps(sftp_json)
    assert drive_json["serviceAccountEmail"] == "drive@p.iam.gserviceaccount.com"


@pytest.mark.parametrize(
    "argv",
    [
        ["set", "--password", "p"],
        ["show"],
        ["validate", "--password", "p"],
        ["delete", "--yes"],
    ],
)
def test_credentials_commands_refuse_an_sftp_data_source(argv):
    from hsfs.storage_connector import SftpConnector

    sc = SftpConnector(3, "partner", 67, host="h", username="u", credentials_set=True)
    with mock.patch.object(ds.session, "get_feature_store") as fs:
        fs.return_value.get_data_source.return_value.storage_connector = sc
        result = CliRunner().invoke(
            cli, ["datasource", "credentials", argv[0], "partner", *argv[1:]]
        )

    assert result.exit_code == 1, result.output
    assert "does not take member credentials" in result.output
    assert "set_credentials()" in result.output
    assert "TypeError" not in result.output


def test_info_renders_the_sftp_fields_without_credentials():
    from hsfs.storage_connector import SftpConnector

    sc = SftpConnector(
        3,
        "partner",
        67,
        host="sftp.example.com",
        port=2222,
        username="u",
        path="/outgoing",
        auth_type="PRIVATE_KEY",
        credentials_set=True,
        private_key="never-shown",
    )

    output = _info(sc)

    for value in ("sftp.example.com", "2222", "/outgoing", "PRIVATE_KEY", "True"):
        assert value in output
    assert "never-shown" not in output


def test_info_renders_the_google_drive_fields():
    from hsfs.storage_connector import GoogleDriveConnector

    sc = GoogleDriveConnector(
        4,
        "drive",
        67,
        key_path="/Projects/p/Resources/sa.json",
        folder_id="1abc",
        folder_name="Handbook",
        service_account_email="drive@p.iam.gserviceaccount.com",
    )

    output = _info(sc)

    for value in (
        "/Projects/p/Resources/sa.json",
        "1abc",
        "Handbook",
        "drive@p.iam.gserviceaccount.com",
    ):
        assert value in output


# endregion


# region ingest-files


def _files_source(argv: list[str], connector_type: str = "S3"):
    """Run ``datasource <argv>`` against a mocked S3/GCS/ADLS connector; return (result, connector)."""
    from hsfs.storage_connector import S3Connector

    sc = mock.create_autospec(S3Connector, instance=True)
    sc.type = connector_type
    job = mock.Mock()
    job.configure_mock(
        name="my_s3_docs_files",
        dataset_name="docs",
        prefix="handbook/",
        include=["**/*.pdf"],
        exclude=[],
        mirror_deletions=False,
        index_feature_group=None,
        max_file_size_mb=None,
        copy_workers=4,
        transform_script=None,
        keep_original=False,
        schedule=None,
    )
    job.run.return_value.id = 4711
    sc.ingest_files.return_value = job
    sc.get_files_ingestion_jobs.return_value = [job]
    with mock.patch.object(ds.session, "get_feature_store") as fs:
        fs.return_value.get_data_source.return_value.storage_connector = sc
        result = CliRunner().invoke(cli, ["datasource", *argv])
    return result, sc


def test_ingest_files_creates_and_runs_with_defaults():
    result, sc = _files_source(["ingest-files", "my_s3", "--dataset", "docs"])

    assert result.exit_code == 0, result.output
    sc.ingest_files.assert_called_once_with(
        dataset="docs",
        prefix="",
        include=[],
        exclude=[],
        mirror_deletions=False,
        index=False,
        max_file_size_mb=None,
        copy_workers=4,
        transform_script=None,
        keep_original=False,
        schedule=None,
        name=None,
    )
    job = sc.ingest_files.return_value
    job.run.assert_called_once_with(await_termination=False)
    assert "my_s3_docs_files" in result.output
    assert "docs" in result.output
    assert "4711" in result.output


def test_ingest_files_passes_every_option_and_skips_the_run():
    result, sc = _files_source(
        [
            "ingest-files",
            "my_s3",
            "--dataset",
            "docs",
            "--prefix",
            "handbook/2026/",
            "--include",
            "**/*.pdf",
            "--include",
            "**/*.docx",
            "--exclude",
            "**/~$*",
            "--mirror-deletions",
            "--index",
            "--max-file-size-mb",
            "512",
            "--copy-workers",
            "8",
            "--transform-script",
            "Resources/transform.py",
            "--keep-original",
            "--cron",
            "0 0 2 ? * *",
            "--name",
            "handbook_files",
            "--no-run",
        ]
    )

    assert result.exit_code == 0, result.output
    sc.ingest_files.assert_called_once_with(
        dataset="docs",
        prefix="handbook/2026/",
        include=["**/*.pdf", "**/*.docx"],
        exclude=["**/~$*"],
        mirror_deletions=True,
        index=True,
        max_file_size_mb=512,
        copy_workers=8,
        transform_script="Resources/transform.py",
        keep_original=True,
        schedule="0 0 2 ? * *",
        name="handbook_files",
    )
    sc.ingest_files.return_value.run.assert_not_called()
    assert "4711" not in result.output


def test_ingest_files_index_name_implies_index():
    result, sc = _files_source(
        ["ingest-files", "my_s3", "--dataset", "docs", "--index-name", "docs_idx"]
    )

    assert result.exit_code == 0, result.output
    assert sc.ingest_files.call_args.kwargs["index"] == "docs_idx"


def test_ingest_files_keep_original_needs_a_transform_script():
    result, sc = _files_source(
        ["ingest-files", "my_s3", "--dataset", "docs", "--keep-original"]
    )

    assert result.exit_code == 1
    assert "--keep-original needs --transform-script" in result.output
    sc.ingest_files.assert_not_called()


def test_ingest_files_requires_a_dataset():
    result, sc = _files_source(["ingest-files", "my_s3"])

    assert result.exit_code == 2
    assert "--dataset" in result.output
    sc.ingest_files.assert_not_called()


def test_ingest_files_refuses_other_types_of_data_source():
    result, sc = _files_source(
        ["ingest-files", "sp", "--dataset", "docs"], connector_type="SHAREPOINT"
    )

    assert result.exit_code == 1
    assert "not S3, GCS, ADLS, SFTP or Google Drive" in result.output
    sc.ingest_files.assert_not_called()


def test_ingest_files_accepts_an_sftp_data_source():
    result, sc = _files_source(
        ["ingest-files", "partner", "--dataset", "drop", "--prefix", "2026/"],
        connector_type="SFTP",
    )

    assert result.exit_code == 0, result.output
    assert sc.ingest_files.call_args.kwargs["prefix"] == "2026/"
    sc.ingest_files.return_value.run.assert_called_once_with(await_termination=False)


def test_files_jobs_accepts_a_google_drive_data_source():
    result, sc = _files_source(["files-jobs", "drive"], connector_type="GOOGLE_DRIVE")

    assert result.exit_code == 0, result.output
    sc.get_files_ingestion_jobs.assert_called_once_with()


def test_ingest_files_json_output(monkeypatch):
    result, _ = _files_source(["ingest-files", "my_s3", "--dataset", "docs", "--json"])
    monkeypatch.setattr(output, "JSON_MODE", False)

    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["job"] == "my_s3_docs_files"
    assert payload["dataset"] == "docs"
    assert payload["executionId"] == 4711


def test_ingest_files_reports_a_failed_create():
    from hsfs.storage_connector import S3Connector

    sc = mock.create_autospec(S3Connector, instance=True)
    sc.type = "GCS"
    sc.ingest_files.side_effect = RuntimeError("dataset owned by another job")
    with mock.patch.object(ds.session, "get_feature_store") as fs:
        fs.return_value.get_data_source.return_value.storage_connector = sc
        result = CliRunner().invoke(
            cli, ["datasource", "ingest-files", "g", "--dataset", "docs"]
        )

    assert result.exit_code == 1
    assert "Create failed: dataset owned by another job" in result.output


def test_files_jobs_lists_the_jobs():
    result, sc = _files_source(["files-jobs", "my_s3"], connector_type="ADLS")

    assert result.exit_code == 0, result.output
    sc.get_files_ingestion_jobs.assert_called_once_with()
    assert "my_s3_docs_files" in result.output
    assert "handbook/" in result.output


# endregion
