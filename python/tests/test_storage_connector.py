#
#   Copyright 2021 Logical Clocks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#

import base64
import json
import os
from pathlib import WindowsPath

import pytest
from hopsworks_common.client.exceptions import FeatureStoreException, RestAPIError
from hopsworks_common.tag import Tag
from hsfs import engine, feature_store, storage_connector
from hsfs.core import storage_connector_api
from hsfs.engine import python, spark
from hsfs.storage_connector import BigQueryConnector


def _client(mocker, response=None, side_effect=None):
    client_mock = mocker.Mock()
    client_mock._project_id = 119
    client_mock._send_request.return_value = response
    client_mock._send_request.side_effect = side_effect
    mocker.patch("hopsworks_common.client._get_instance", return_value=client_mock)
    return client_mock


class TestHopsfsConnector:
    def test_from_response_json(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_hopsfs"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_hopsfs"
        assert sc._featurestore_id == 67
        assert sc.description == "HOPSFS connector description"
        assert sc._hopsfs_path == "test_path"
        assert sc._dataset_name == "test_dataset_name"

    def test_from_response_json_basic_info(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_hopsfs_basic_info"][
            "response"
        ]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_hopsfs"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc._hopsfs_path is None
        assert sc._dataset_name is None


class TestS3Connector:
    def test_from_response_json(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_s3"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_s3"
        assert sc._featurestore_id == 67
        assert sc.description == "S3 connector description"
        assert sc.access_key == "test_access_key"
        assert sc.secret_key == "test_secret_key"
        assert sc.server_encryption_algorithm == "test_server_encryption_algorithm"
        assert sc.server_encryption_key == "test_server_encryption_key"
        assert sc.bucket == "test_bucket"
        assert sc.session_token == "test_session_token"
        assert sc.iam_role == "test_iam_role"
        assert sc.arguments == {"test_name": "test_value"}
        assert sc.endpoint == "https://s3.example.com:9021"
        assert sc.path_style_access is True

    def test_from_response_json_basic_info(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_s3_basic_info"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_s3"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc.access_key is None
        assert sc.secret_key is None
        assert sc.server_encryption_algorithm is None
        assert sc.server_encryption_key is None
        assert sc.bucket is None
        assert sc.session_token is None
        assert sc.iam_role is None
        assert sc.arguments == {}
        assert sc.endpoint is None
        assert sc.path_style_access is None

    def test_round_trip_keeps_endpoint_and_path_style(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_s3"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        again = storage_connector.StorageConnector.from_response_json(sc.to_dict())

        assert again.endpoint == "https://s3.example.com:9021"
        assert again.path_style_access is True

    def test_connector_options_with_endpoint(self, mocker):
        mocker.patch("hsfs.storage_connector.StorageConnector._refetch")
        sc = storage_connector.S3Connector(
            id=1,
            name="ecs",
            featurestore_id=1,
            bucket="landing",
            region="us-east-1",
            access_key="ak",
            secret_key="sk",
            endpoint="https://s3.example.com:9021",
            path_style_access=True,
        )

        options = sc.connector_options()

        assert options["endpoint"] == "s3.example.com:9021"
        assert options["use_ssl"] is True
        assert options["url_style"] == "path"
        assert options["region"] == "us-east-1"

    def test_connector_options_with_http_endpoint_and_virtual_hosts(self, mocker):
        mocker.patch("hsfs.storage_connector.StorageConnector._refetch")
        sc = storage_connector.S3Connector(
            id=1,
            name="minio",
            featurestore_id=1,
            bucket="landing",
            endpoint="http://minio.example.com:9000",
        )

        options = sc.connector_options()

        assert options["endpoint"] == "minio.example.com:9000"
        assert options["use_ssl"] is False
        assert options["url_style"] == "vhost"

    @pytest.mark.parametrize(
        ("ssl", "path_style", "use_ssl", "url_style"),
        [
            ("true", "true", True, "path"),
            ("false", "false", False, "vhost"),
            ("False", "TRUE", False, "path"),
        ],
    )
    def test_connector_options_from_spark_options(
        self, mocker, ssl, path_style, use_ssl, url_style
    ):
        mocker.patch("hsfs.storage_connector.StorageConnector._refetch")
        sc = storage_connector.S3Connector(
            id=1,
            name="legacy",
            featurestore_id=1,
            bucket="landing",
            arguments=[
                {"name": "fs.s3a.endpoint", "value": "minio:9000"},
                {"name": "fs.s3a.connection.ssl.enabled", "value": ssl},
                {"name": "fs.s3a.path.style.access", "value": path_style},
            ],
        )

        options = sc.connector_options()

        assert options["endpoint"] == "minio:9000"
        assert options["use_ssl"] is use_ssl
        assert options["url_style"] == url_style

    def test_connector_options_without_endpoint_or_spark_options(self, mocker):
        mocker.patch("hsfs.storage_connector.StorageConnector._refetch")
        sc = storage_connector.S3Connector(
            id=1, name="aws", featurestore_id=1, bucket="landing", region="eu-north-1"
        )

        options = sc.connector_options()

        assert "endpoint" not in options
        assert "use_ssl" not in options
        assert "url_style" not in options

    def test_save_refuses_a_response_without_the_endpoint(self, mocker):
        sc = storage_connector.S3Connector(
            id=None,
            name="ecs",
            featurestore_id=1,
            bucket="landing",
            endpoint="https://s3.example.com:9021",
        )
        mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi._create",
            return_value=storage_connector.S3Connector(
                id=1, name="ecs", featurestore_id=1, bucket="landing"
            ),
        )

        with pytest.raises(FeatureStoreException, match="saved without its endpoint"):
            sc.save()

    def test_save_with_tags_sends_them_and_keeps_the_endpoint(self, mocker):
        sc = storage_connector.S3Connector(
            id=None,
            name="ecs",
            featurestore_id=1,
            bucket="landing",
            endpoint="https://s3.example.com:9021",
        )
        stored = storage_connector.S3Connector(
            id=1,
            name="ecs",
            featurestore_id=1,
            bucket="landing",
            endpoint="https://s3.example.com:9021",
        )
        tags = [{"name": "data_owner", "value": "platform"}]
        create = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi._create",
            return_value=stored,
        )

        assert sc.save(tags=tags) is stored
        create.assert_called_once_with(sc, tags)

    def test_update_refuses_a_response_without_the_endpoint(self, mocker):
        sc = storage_connector.S3Connector(
            id=1,
            name="ecs",
            featurestore_id=1,
            bucket="landing",
            endpoint="https://s3.example.com:9021",
        )

        def drop_endpoint(instance):
            instance._endpoint = None
            return instance

        mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi._update",
            side_effect=drop_endpoint,
        )

        with pytest.raises(FeatureStoreException, match="saved without its endpoint"):
            sc.update()

    def test_save_without_endpoint_accepts_any_response(self, mocker):
        sc = storage_connector.S3Connector(
            id=None, name="aws", featurestore_id=1, bucket="landing"
        )
        stored = storage_connector.S3Connector(
            id=1, name="aws", featurestore_id=1, bucket="landing"
        )
        mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi._create",
            return_value=stored,
        )

        assert sc.save() is stored

    def test_default_path(self, mocker):
        mocker.patch("hsfs.engine._get_instance", return_value=spark.Engine())
        mocker.patch(
            "hsfs.storage_connector.StorageConnector._refetch", return_value=None
        )
        mock_engine_read = mocker.patch("hsfs.engine.spark.Engine._read")

        # act
        sc = storage_connector.S3Connector(
            id=1, name="test_connector", featurestore_id=1, bucket="test-bucket"
        )
        sc.read(data_format="csv")
        # assert
        assert "s3://test-bucket" in mock_engine_read.call_args[0][3]

    def test_get_path(self, mocker):
        mocker.patch("hsfs.engine._get_instance", return_value=spark.Engine())
        sc = storage_connector.S3Connector(
            id=1, name="test_connector", featurestore_id=1, bucket="test-bucket"
        )

        # act
        result = sc._get_path("some/location")

        # assert
        assert result == "s3://test-bucket/some/location"

    def test_get_path_storage_connector_with_path(self, mocker):
        mocker.patch("hsfs.engine._get_instance", return_value=spark.Engine())
        sc = storage_connector.S3Connector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            bucket="test-bucket",
            path="abc/def",
        )

        # act
        result = sc._get_path("some/location")

        # assert
        assert result == "s3://test-bucket/abc/def/some/location"


class TestGlueConnector:
    def test_from_response_json(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_glue"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert isinstance(sc, storage_connector.GlueConnector)
        assert sc.id == 2
        assert sc.name == "test_glue"
        assert sc._featurestore_id == 67
        assert sc.description == "Glue connector description"
        assert sc.access_key == "test_access_key"
        assert sc.secret_key == "test_secret_key"
        assert sc.session_token == "test_session_token"
        assert sc.iam_role == "test_iam_role"
        assert sc.region == "eu-north-1"
        assert sc.database == "test_database"
        assert sc.table == "test_table"
        assert sc.arguments == {"test_name": "test_value"}

    def test_from_response_json_basic_info(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_glue_basic_info"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert isinstance(sc, storage_connector.GlueConnector)
        assert sc.id == 2
        assert sc.name == "test_glue"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc.access_key is None
        assert sc.secret_key is None
        assert sc.session_token is None
        assert sc.iam_role is None
        assert sc.region is None
        assert sc.database is None
        assert sc.table is None
        assert sc.arguments == {}

    def test_to_dict_roundtrip(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_glue"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Act
        payload = sc.to_dict()

        # Assert
        assert payload["storageConnectorType"] == "GLUE"
        assert payload["type"] == "featurestoreGlueConnectorDTO"
        assert payload["accessKey"] == "test_access_key"
        assert payload["region"] == "eu-north-1"
        assert payload["database"] == "test_database"
        assert payload["table"] == "test_table"
        assert payload["arguments"] == [{"name": "test_name", "value": "test_value"}]

    def test_setup_spark_reuses_s3_conf(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hsfs.engine._get_instance", return_value=spark.Engine())
        mock_set_hadoop_conf = mocker.patch("hsfs.engine.spark.Engine._set_hadoop_conf")
        json = backend_fixtures["storage_connector"]["get_glue"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Act
        result = spark.Engine()._setup_storage_connector(
            sc, "s3://ralfsbucket/iceberg-warehouse/ralfsglue.db/fg_1"
        )

        # Assert
        assert result == "s3a://ralfsbucket/iceberg-warehouse/ralfsglue.db/fg_1"
        conf_keys = {call.args[0] for call in mock_set_hadoop_conf.call_args_list}
        assert "fs.s3a.access.key" in conf_keys
        assert "fs.s3a.secret.key" in conf_keys
        # No fixed bucket -> only the global level is configured.
        assert not any(k.startswith("fs.s3a.bucket.") for k in conf_keys)

    def test_catalog_options(self):
        # Arrange
        sc = storage_connector.GlueConnector(
            id=2,
            name="test_glue",
            featurestore_id=67,
            region="eu-north-1",
        )

        # Act
        options = sc.catalog_options(warehouse="s3://ralfsbucket/iceberg-warehouse")

        # Assert
        assert options["catalog-impl"] == sc.GLUE_CATALOG_IMPL
        assert options["io-impl"] == sc.GLUE_IO_IMPL
        assert options["client.region"] == "eu-north-1"
        assert options["warehouse"] == "s3://ralfsbucket/iceberg-warehouse"

    def test_pyiceberg_catalog_options(self):
        # Arrange
        sc = storage_connector.GlueConnector(
            id=2,
            name="test_glue",
            featurestore_id=67,
            access_key="ak",
            secret_key="sk",
            region="eu-north-1",
        )

        # Act
        options = sc.pyiceberg_catalog_options(
            warehouse="s3://ralfsbucket/iceberg-warehouse"
        )

        # Assert — PyIceberg identifies the catalog by type, not impl class.
        assert options["type"] == "glue"
        assert "catalog-impl" not in options
        assert options["glue.region"] == "eu-north-1"
        assert options["s3.region"] == "eu-north-1"
        assert options["s3.access-key-id"] == "ak"
        assert options["warehouse"] == "s3://ralfsbucket/iceberg-warehouse"

    def test_get_tables_defaults_to_connector_database(self, mocker):
        # Arrange — get_tables() with no argument uses the connector's database.
        sc = storage_connector.GlueConnector(
            id=2,
            name="test_glue",
            featurestore_id=67,
            database="ralfsglue",
        )
        mock_get_tables = mocker.patch.object(
            sc._data_source_api, "_get_tables", return_value=[]
        )

        # Act
        sc.get_tables()

        # Assert
        mock_get_tables.assert_called_once_with(sc, "ralfsglue")

    def test_get_tables_explicit_database_overrides_default(self, mocker):
        # Arrange
        sc = storage_connector.GlueConnector(
            id=2,
            name="test_glue",
            featurestore_id=67,
            database="ralfsglue",
        )
        mock_get_tables = mocker.patch.object(
            sc._data_source_api, "_get_tables", return_value=[]
        )

        # Act
        sc.get_tables("otherdb")

        # Assert
        mock_get_tables.assert_called_once_with(sc, "otherdb")

    def test_get_tables_without_database_raises(self):
        # Arrange — no database on the connector and none passed.
        sc = storage_connector.GlueConnector(id=2, name="test_glue", featurestore_id=67)

        # Act & Assert
        with pytest.raises(ValueError, match="Database name is required for Glue"):
            sc.get_tables()


class TestUnityCatalogConnector:
    def test_from_response_json(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_unity_catalog"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_unity_catalog"
        assert sc._featurestore_id == 67
        assert sc.description == "Unity Catalog connector description"
        assert sc.type == storage_connector.StorageConnector.UNITY_CATALOG
        assert sc.workspace_url == "https://test.cloud.databricks.com"
        # access_token itself is write-only on the backend; the server never
        # returns it on GET. hasAccessToken signals that one is on file.
        assert sc.access_token is None
        assert sc.has_access_token is True
        assert sc.auth_method == "PAT"
        assert sc.default_catalog == "test_catalog"
        assert sc.aws_region == "us-west-2"
        assert sc.arguments == {"arg1": "val1"}

    def test_from_response_json_oauth_workspace(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"][
            "get_unity_catalog_oauth_workspace"
        ]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.auth_method == "OAUTH_M2M"
        assert sc.oauth_endpoint == "WORKSPACE"
        assert sc.client_id == "test-sp-client-id"
        assert sc.client_secret is None
        assert sc.has_client_secret is True
        assert sc.account_id is None
        assert sc.account_host is None

    def test_from_response_json_oauth_account(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_unity_catalog_oauth_account"][
            "response"
        ]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.auth_method == "OAUTH_M2M"
        assert sc.oauth_endpoint == "ACCOUNT"
        assert sc.client_id == "test-sp-client-id"
        assert sc.client_secret is None
        assert sc.has_client_secret is True
        assert sc.account_id == "12345678-1234-1234-1234-1234567890ab"
        assert sc.account_host == "accounts.cloud.databricks.com"

    def test_from_response_json_basic_info(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_unity_catalog_basic_info"][
            "response"
        ]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_unity_catalog"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc.workspace_url is None
        assert sc.access_token is None
        assert sc.default_catalog is None
        assert sc.aws_region is None
        assert sc.arguments == {}

    def test_connector_options(self):
        sc = storage_connector.UnityCatalogConnector(
            id=1,
            name="uc",
            featurestore_id=1,
            workspace_url="https://ws.cloud.databricks.com",
            access_token="dapi-xyz",
            default_catalog="sales",
        )
        opts = sc.connector_options()
        assert opts["workspace_url"] == "https://ws.cloud.databricks.com"
        assert opts["default_catalog"] == "sales"

    def test_spark_options_not_supported(self):
        sc = storage_connector.UnityCatalogConnector(
            id=1, name="uc", featurestore_id=1, workspace_url="https://x.com"
        )
        with pytest.raises(NotImplementedError):
            sc.spark_options()

    def test_legacy_construction_defaults_pat(self):
        # Connectors built before OAuth support landed have no auth_method
        # field at all. They must keep working as PAT.
        sc = storage_connector.UnityCatalogConnector(
            id=1,
            name="uc",
            featurestore_id=1,
            workspace_url="https://ws.cloud.databricks.com",
            access_token="dapi-xyz",
        )
        assert sc.auth_method == "PAT"
        assert sc.oauth_endpoint is None
        assert sc.client_id is None
        assert sc.has_access_token is True
        assert sc.has_client_secret is False

    def test_oauth_construction_defaults_workspace_endpoint(self):
        # auth_method=OAUTH_M2M without oauth_endpoint defaults to WORKSPACE,
        # matching the frontend default.
        sc = storage_connector.UnityCatalogConnector(
            id=1,
            name="uc",
            featurestore_id=1,
            workspace_url="https://ws.cloud.databricks.com",
            auth_method="OAUTH_M2M",
            client_id="cid",
            client_secret="csec",
        )
        assert sc.oauth_endpoint == "WORKSPACE"
        assert sc.client_secret == "csec"
        assert sc.has_client_secret is True


class TestRedshiftConnector:
    def test_from_response_json(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_redshift"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_redshift"
        assert sc._featurestore_id == 67
        assert sc.description == "Redshift connector description"
        assert sc.cluster_identifier == "test_cluster_identifier"
        assert sc.database_driver == "test_database_driver"
        assert sc.database_endpoint == "test_database_endpoint"
        assert sc.database_name == "test_database_name"
        assert sc.database_port == "test_database_port"
        assert sc.table_name == "test_table_name"
        assert sc.database_user_name == "test_database_user_name"
        assert sc.auto_create == "test_auto_create"
        assert sc.database_password == "test_database_password"
        assert sc.database_group == "test_database_group"
        assert sc.iam_role == "test_iam_role"
        assert sc.arguments == "test_arguments"
        assert sc.expiration == "test_expiration"

    def test_from_response_json_basic_info(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_redshift_basic_info"][
            "response"
        ]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_redshift"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc.cluster_identifier is None
        assert sc.database_driver is None
        assert sc.database_endpoint is None
        assert sc.database_name is None
        assert sc.database_port is None
        assert sc.table_name is None
        assert sc.database_user_name is None
        assert sc.auto_create is None
        assert sc.database_password is None
        assert sc.database_group is None
        assert sc.iam_role is None
        assert sc.arguments is None
        assert sc.expiration is None

    def test_read_query_option(self, mocker):
        sc = storage_connector.RedshiftConnector(
            id=1,
            name="redshiftconn",
            featurestore_id=1,
            table_name="abc",
            cluster_identifier="cluster",
            database_endpoint="us-east-2",
            database_port=5439,
            database_name="db",
        )

        mocker.patch("hsfs.engine._get_instance", return_value=spark.Engine())
        mocker.patch("hsfs.core.storage_connector_api.StorageConnectorApi._refetch")
        mock_engine_read = mocker.patch("hsfs.engine.spark.Engine._read")

        query = "select * from table"
        sc.read(query=query)

        assert mock_engine_read.call_args[0][2].get("dbtable", None) is None
        assert mock_engine_read.call_args[0][2].get("query") == query


class TestAdlsConnector:
    def test_from_response_json(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_adls"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_adls"
        assert sc._featurestore_id == 67
        assert sc.description == "Adls connector description"
        assert sc.generation == "test_generation"
        assert sc.directory_id == "test_directory_id"
        assert sc.application_id == "test_application_id"
        assert sc.service_credential == "test_service_credential"
        assert sc.account_name == "test_account_name"
        assert sc.container_name == "test_container_name"
        assert sc._spark_options == {"test_name": "test_value"}

    def test_from_response_json_basic_info(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_adls_basic_info"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_adls"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc.generation is None
        assert sc.directory_id is None
        assert sc.application_id is None
        assert sc.service_credential is None
        assert sc.account_name is None
        assert sc.container_name is None
        assert sc._spark_options == {}

    def test_default_path(self, mocker):
        mocker.patch("hsfs.engine._get_instance", return_value=spark.Engine())
        mock_engine_read = mocker.patch("hsfs.engine.spark.Engine._read")
        # act
        sc = storage_connector.AdlsConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            account_name="test_account",
            container_name="test_container",
            generation=2,
        )
        sc.read(data_format="csv")
        # assert read path value
        print(mock_engine_read.call_args[0])
        assert (
            "abfss://test_container@test_account.dfs.core.windows.net"
            in mock_engine_read.call_args[0][3]
        )


class TestSnowflakeConnector:
    def test_read_query_option(self, mocker):
        mocker.patch("hsfs.engine._get_instance", return_value=spark.Engine())
        mock_engine_read = mocker.patch("hsfs.engine.spark.Engine._read")

        snowflake_connector = storage_connector.SnowflakeConnector(
            id=1, name="test_connector", featurestore_id=1, table="snowflake_table"
        )
        query = "select * from table"
        snowflake_connector.read(query=query)

        assert mock_engine_read.call_args[0][2].get("dbtable", None) is None
        assert mock_engine_read.call_args[0][2].get("query") == query

    def test_spark_options_db_table_none(self):
        snowflake_connector = storage_connector.SnowflakeConnector(
            id=1, name="test_connector", featurestore_id=1, table=None
        )

        spark_options = snowflake_connector.spark_options()

        assert "dbtable" not in spark_options

    def test_spark_options_db_table_empty(self):
        snowflake_connector = storage_connector.SnowflakeConnector(
            id=1, name="test_connector", featurestore_id=1, table=""
        )

        spark_options = snowflake_connector.spark_options()

        assert "dbtable" not in spark_options

    def test_spark_options_db_table_value(self):
        snowflake_connector = storage_connector.SnowflakeConnector(
            id=1, name="test_connector", featurestore_id=1, table="test"
        )

        spark_options = snowflake_connector.spark_options()

        assert spark_options["dbtable"] == "test"

    def test_client_credentials_fetch_a_fresh_token_for_every_read(self, mocker):
        bearer = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi._get_snowflake_bearer",
            side_effect=[
                {"access_token": "minted-1", "expires_in_seconds": 3000},
                {"access_token": "minted-2", "expires_in_seconds": 3000},
            ],
        )
        sc = storage_connector.SnowflakeConnector(
            id=1,
            name="sf",
            featurestore_id=67,
            url="https://acme.snowflakecomputing.com",
            user="svc",
            database="db",
            schema="public",
            role="ANALYST",
            token_url="https://login.example.com/token",
            client_id="client",
            sf_options=[{"name": "keep", "value": "me"}],
        )

        spark_options = sc.spark_options()
        connector_options = sc.connector_options()

        assert spark_options["sfAuthenticator"] == "oauth"
        assert spark_options["sfToken"] == "minted-1"
        assert connector_options["authenticator"] == "oauth"
        assert connector_options["token"] == "minted-2"
        bearer.assert_called_with(67, "sf")
        assert sc.token is None
        assert sc.options == {"keep": "me"}
        assert "sfToken" not in str(sc.to_dict()["sfOptions"])

    def test_client_credentials_round_trip_without_the_secret(self, mocker):
        sc = storage_connector.StorageConnector.from_response_json(
            {
                "type": "featurestoreSnowflakeConnectorDTO",
                "storageConnectorType": "SNOWFLAKE",
                "id": 1,
                "name": "sf",
                "featurestoreId": 67,
                "url": "https://acme.snowflakecomputing.com",
                "tokenUrl": "https://login.example.com/token",
                "clientId": "client",
                "scope": "session:role:ANALYST",
            }
        )

        d = sc.to_dict()

        assert (sc.token_url, sc.client_id, sc.scope, sc.client_secret) == (
            "https://login.example.com/token",
            "client",
            "session:role:ANALYST",
            None,
        )
        assert d["tokenUrl"] == "https://login.example.com/token"
        assert d["clientId"] == "client"
        assert d["clientSecret"] is None
        assert d["token"] is None

    def test_from_response_json(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_snowflake"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_snowflake"
        assert sc._featurestore_id == 67
        assert sc.description == "Snowflake connector description"
        assert sc.database == "test_database"
        assert sc.password == "test_password"
        assert sc.token == "test_token"
        assert sc.role == "test_role"
        assert sc.schema == "test_schema"
        assert sc.table == "test_table"
        assert sc.url == "test_url"
        assert sc.user == "test_user"
        assert sc.warehouse == "test_warehouse"
        assert sc.application == "test_application"
        assert sc._options == {"test_name": "test_value"}
        assert (
            sc.private_key
            == "-----BEGIN ENCRYPTED PRIVATE KEY-----\nranDomKey123\nAsdfsdfqweq9809==\n-----END ENCRYPTED PRIVATE KEY-----\n"
        )
        assert sc.passphrase == "test_passphrase"

    def test_from_response_json_basic_info(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_snowflake_basic_info"][
            "response"
        ]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_snowflake"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc.database is None
        assert sc.password is None
        assert sc.token is None
        assert sc.role is None
        assert sc.schema is None
        assert sc.table is None
        assert sc.url is None
        assert sc.user is None
        assert sc.warehouse is None
        assert sc.application is None
        assert sc._options == {}

    def test_spark_options_private_key(self, mocker, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_snowflake"]["response"]
        json.pop("password", None)
        json.pop("token", None)
        sc = storage_connector.StorageConnector.from_response_json(json)

        expected_bytes = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ12345678901234567890"
        sc._read_private_key = mocker.Mock(return_value=expected_bytes)
        # act
        spark_options = sc.spark_options()
        # assert
        assert "pem_private_key" in spark_options
        assert spark_options["pem_private_key"] == expected_bytes

    def test_connector_options_password(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_snowflake"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        props = sc.connector_options()

        assert props["password"] == "test_password"
        assert "authenticator" not in props
        assert "private_key" not in props

    def test_connector_options_token(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_snowflake"]["response"]
        json.pop("password", None)
        sc = storage_connector.StorageConnector.from_response_json(json)

        props = sc.connector_options()

        assert props["authenticator"] == "oauth"
        assert props["token"] == "test_token"
        assert "private_key" not in props

    def test_connector_options_private_key(self, mocker, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_snowflake"]["response"]
        json.pop("password", None)
        json.pop("token", None)
        sc = storage_connector.StorageConnector.from_response_json(json)

        expected_der = b"\x30\x82\x04\xbe"
        sc._private_key_der = mocker.Mock(return_value=expected_der)

        props = sc.connector_options()

        assert props["private_key"] == expected_der
        # snowflake.connector rejects an "oauth" authenticator with a null token,
        # so the key pair branch must not leave one behind.
        assert "authenticator" not in props
        assert "token" not in props

    def test_connector_options_role(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_snowflake"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        props = sc.connector_options()

        assert props["role"] == "test_role"

    def test_private_key_der_round_trips(self, backend_fixtures):
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.primitives.asymmetric import rsa

        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        pem = key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        ).decode()

        json = backend_fixtures["storage_connector"]["get_snowflake"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        sc._private_key = pem
        sc._passphrase = None

        der = sc._private_key_der()

        assert not der.startswith(b"-----BEGIN")
        assert serialization.load_der_private_key(der, password=None) is not None


class TestJdbcConnector:
    def test_spark_options_arguments_none(self):
        connection_string = (
            "jdbc:mysql://mysql_server_ip:1433;database=test;loginTimeout=30;"
        )

        jdbc_connector = storage_connector.JdbcConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            connection_string=connection_string,
            arguments=None,
        )

        spark_options = jdbc_connector.spark_options()

        assert spark_options["url"] == connection_string

    def test_spark_options_arguments_empty(self):
        connection_string = (
            "jdbc:mysql://mysql_server_ip:1433;database=test;loginTimeout=30;"
        )

        jdbc_connector = storage_connector.JdbcConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            connection_string=connection_string,
            arguments="",
        )

        spark_options = jdbc_connector.spark_options()

        assert spark_options["url"] == connection_string

    def test_spark_options_arguments_arguments(self):
        connection_string = (
            "jdbc:mysql://mysql_server_ip:1433;database=test;loginTimeout=30;"
        )
        arguments = [
            {"name": "arg1", "value": "value1"},
            {"name": "arg2", "value": "value2"},
        ]

        jdbc_connector = storage_connector.JdbcConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            connection_string=connection_string,
            arguments=arguments,
        )

        spark_options = jdbc_connector.spark_options()

        assert spark_options["url"] == connection_string
        assert spark_options["arg1"] == "value1"
        assert spark_options["arg2"] == "value2"

    def test_from_response_json(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_jdbc"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_jdbc"
        assert sc._featurestore_id == 67
        assert sc.description == "JDBC connector description"
        assert sc.connection_string == "test_conn_string"
        assert sc.arguments == [
            {"name": "sslTrustStore"},
            {"name": "trustStorePassword"},
            {"name": "sslKeyStore"},
            {"name": "keyStorePassword"},
        ]

    def test_from_response_json_basic_info(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_jdbc_basic_info"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_jdbc"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc.connection_string is None
        assert sc.arguments is None


class TestKafkaConnector:
    def test_from_response_json(self, mocker, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_kafka_internal"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_kafka"
        assert sc._featurestore_id == 67
        assert sc.description == "Kafka connector description"
        assert sc._bootstrap_servers == "test_bootstrap_servers"
        assert sc.security_protocol == "test_security_protocol"
        assert sc.ssl_truststore_location == "test_ssl_truststore_location"
        assert sc._ssl_truststore_password == "test_ssl_truststore_password"
        assert sc.ssl_keystore_location == "test_ssl_keystore_location"
        assert sc._ssl_keystore_password == "test_ssl_keystore_password"
        assert sc._ssl_key_password == "test_ssl_key_password"
        assert (
            sc.ssl_endpoint_identification_algorithm
            == "test_ssl_endpoint_identification_algorithm"
        )
        assert sc.options == {"test_option_name": "test_option_value"}

    def test_from_response_json_basic_info(self, mocker, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_kafka_basic_info"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_kafka"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc._bootstrap_servers is None
        assert sc.security_protocol is None
        assert sc.ssl_truststore_location is None
        assert sc._ssl_truststore_password is None
        assert sc.ssl_keystore_location is None
        assert sc._ssl_keystore_password is None
        assert sc._ssl_key_password is None
        assert sc.ssl_endpoint_identification_algorithm is None
        assert sc.options == {}

    # Unit test for storage connector created by user (i.e. without the external flag)
    def test_kafka_options_user_sc(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        json = backend_fixtures["storage_connector"]["get_kafka"]["response"]

        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        sc = storage_connector.StorageConnector.from_response_json(json)

        # Act
        config = sc.kafka_options()

        # Assert
        assert config == {
            "test_option_name": "test_option_value",
            "bootstrap.servers": "test_bootstrap_servers",
            "security.protocol": "test_security_protocol",
            "ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "ssl.truststore.location": "result_from_add_file",
            "ssl.truststore.password": "test_ssl_truststore_password",
            "ssl.keystore.location": "result_from_add_file",
            "ssl.keystore.password": "test_ssl_keystore_password",
            "ssl.key.password": "test_ssl_key_password",
        }

    def test_kafka_options_internal(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hsfs.engine._get_instance")
        mock_client_get_instance = mocker.patch("hopsworks_common.client._get_instance")
        json = backend_fixtures["storage_connector"]["get_kafka_internal"]["response"]

        mock_client_get_instance.return_value._get_jks_trust_store_path.return_value = (
            "result_from_get_jks_trust_store_path"
        )
        mock_client_get_instance.return_value._get_jks_key_store_path.return_value = (
            "result_from_get_jks_key_store_path"
        )
        mock_client_get_instance.return_value._cert_key = "result_from_cert_key"

        sc = storage_connector.StorageConnector.from_response_json(json)

        # Act
        config = sc.kafka_options()

        # Assert
        assert config == {
            "test_option_name": "test_option_value",
            "bootstrap.servers": "test_bootstrap_servers",
            "security.protocol": "test_security_protocol",
            "ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "ssl.truststore.location": "result_from_get_jks_trust_store_path",
            "ssl.truststore.password": "result_from_cert_key",
            "ssl.keystore.location": "result_from_get_jks_key_store_path",
            "ssl.keystore.password": "result_from_cert_key",
            "ssl.key.password": "result_from_cert_key",
        }

    def test_kafka_options_external(self, mocker, backend_fixtures):
        # Arrange
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]

        sc = storage_connector.StorageConnector.from_response_json(json)

        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        # Act
        config = sc.kafka_options()

        # Assert
        assert config == {
            "test_option_name": "test_option_value",
            "bootstrap.servers": "test_bootstrap_servers",
            "security.protocol": "test_security_protocol",
            "ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "ssl.truststore.location": "result_from_add_file",
            "ssl.truststore.password": "test_ssl_truststore_password",
            "ssl.keystore.location": "result_from_add_file",
            "ssl.keystore.password": "test_ssl_keystore_password",
            "ssl.key.password": "test_ssl_key_password",
        }

    def test_spark_options(self, mocker, backend_fixtures):
        # Arrange
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_client_get_instance = mocker.patch("hopsworks_common.client._get_instance")
        json = backend_fixtures["storage_connector"]["get_kafka_internal"]["response"]

        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"

        mock_client_get_instance.return_value._get_jks_trust_store_path.return_value = (
            "result_from_get_jks_trust_store_path"
        )
        mock_client_get_instance.return_value._get_jks_key_store_path.return_value = (
            "result_from_get_jks_key_store_path"
        )
        mock_client_get_instance.return_value._cert_key = "result_from_cert_key"

        sc = storage_connector.StorageConnector.from_response_json(json)

        # Act
        config = sc.spark_options()

        # Assert
        assert config == {
            "kafka.test_option_name": "test_option_value",
            "kafka.bootstrap.servers": "test_bootstrap_servers",
            "kafka.security.protocol": "test_security_protocol",
            "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "kafka.ssl.truststore.location": "result_from_get_jks_trust_store_path",
            "kafka.ssl.truststore.password": "result_from_cert_key",
            "kafka.ssl.keystore.location": "result_from_get_jks_key_store_path",
            "kafka.ssl.keystore.password": "result_from_cert_key",
            "kafka.ssl.key.password": "result_from_cert_key",
        }

    def test_spark_options_spark_35(self, mocker, backend_fixtures):
        # Arrange
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_client_get_instance = mocker.patch("hopsworks_common.client._get_instance")
        json = backend_fixtures["storage_connector"]["get_kafka_internal"]["response"]

        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.5.0"
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        mock_client_get_instance.return_value._get_jks_trust_store_path.return_value = (
            "result_from_get_jks_trust_store_path"
        )
        mock_client_get_instance.return_value._get_jks_key_store_path.return_value = (
            "result_from_get_jks_key_store_path"
        )
        mock_client_get_instance.return_value._cert_key = "result_from_cert_key"
        mock_client_get_instance.return_value._write_pem.return_value = (
            None,
            None,
            None,
        )

        sc = storage_connector.StorageConnector.from_response_json(json)

        # Mock the read pem method in the storage connector itself
        sc._read_pem = mocker.Mock()
        sc._read_pem.side_effect = [
            "test_ssl_ca",
            "test_ssl_certificate",
            "test_ssl_key",
        ]

        # Act
        config = sc.spark_options()

        # Assert
        assert config == {
            "kafka.test_option_name": "test_option_value",
            "kafka.bootstrap.servers": "test_bootstrap_servers",
            "kafka.security.protocol": "test_security_protocol",
            "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "kafka.ssl.truststore.type": "PEM",
            "kafka.ssl.keystore.type": "PEM",
            "kafka.ssl.truststore.certificates": "test_ssl_ca",
            "kafka.ssl.keystore.certificate.chain": "test_ssl_certificate",
            "kafka.ssl.keystore.key": "test_ssl_key",
        }

        mock_engine_get_instance.return_value._add_file.assert_not_called()
        mock_engine_get_instance.return_value._add_file.assert_not_called()

    def test_spark_options_external(self, mocker, backend_fixtures):
        # Arrange
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]

        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        sc = storage_connector.StorageConnector.from_response_json(json)

        # Act
        config = sc.spark_options()

        # Assert
        assert config == {
            "kafka.test_option_name": "test_option_value",
            "kafka.bootstrap.servers": "test_bootstrap_servers",
            "kafka.security.protocol": "test_security_protocol",
            "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "kafka.ssl.truststore.location": "result_from_add_file",
            "kafka.ssl.truststore.password": "test_ssl_truststore_password",
            "kafka.ssl.keystore.location": "result_from_add_file",
            "kafka.ssl.keystore.password": "test_ssl_keystore_password",
            "kafka.ssl.key.password": "test_ssl_key_password",
        }

    def test_spark_options_spark_35_external(self, mocker, backend_fixtures):
        # Arrange
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_client_get_instance = mocker.patch("hopsworks_common.client._get_instance")
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]

        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.5.0"
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        mock_client_get_instance.return_value._get_jks_trust_store_path.return_value = (
            "result_from_get_jks_trust_store_path"
        )
        mock_client_get_instance.return_value._get_jks_key_store_path.return_value = (
            "result_from_get_jks_key_store_path"
        )
        mock_client_get_instance.return_value._cert_key = "result_from_cert_key"
        mock_client_get_instance.return_value._write_pem.return_value = (
            None,
            None,
            None,
        )

        sc = storage_connector.StorageConnector.from_response_json(json)

        # Mock the read pem method in the storage connector itself
        sc._read_pem = mocker.Mock()
        sc._read_pem.side_effect = [
            "test_ssl_ca",
            "test_ssl_certificate",
            "test_ssl_key",
        ]

        # Act
        config = sc.spark_options()

        # Assert
        assert config == {
            "kafka.test_option_name": "test_option_value",
            "kafka.bootstrap.servers": "test_bootstrap_servers",
            "kafka.security.protocol": "test_security_protocol",
            "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "kafka.ssl.truststore.type": "PEM",
            "kafka.ssl.keystore.type": "PEM",
            "kafka.ssl.truststore.certificates": "test_ssl_ca",
            "kafka.ssl.keystore.certificate.chain": "test_ssl_certificate",
            "kafka.ssl.keystore.key": "test_ssl_key",
        }

        mock_engine_get_instance.return_value._add_file.assert_any_call(
            "test_ssl_truststore_location", distribute=False
        )
        mock_engine_get_instance.return_value._add_file.assert_any_call(
            "test_ssl_keystore_location", distribute=False
        )

    def test_confluent_options(self, mocker, backend_fixtures):
        # Arrange
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        json = backend_fixtures["storage_connector"]["get_kafka_internal"]["response"]

        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        sc = storage_connector.StorageConnector.from_response_json(json)

        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._write_pem.return_value = (
            "test_ssl_ca_location",
            "test_ssl_certificate_location",
            "test_ssl_key_location",
        )

        # Act
        config = sc.confluent_options()

        # Assert
        assert config == {
            "bootstrap.servers": "test_bootstrap_servers",
            "security.protocol": "test_security_protocol",
            "ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "ssl.ca.location": "test_ssl_ca_location",
            "ssl.certificate.location": "test_ssl_certificate_location",
            "ssl.key.location": "test_ssl_key_location",
        }

    def test_confluent_options_jaas_single_quotes(self, mocker):
        # Arrange
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._add_file.return_value = None
        mocker.patch("hopsworks_common.client._get_instance")
        sc = storage_connector.KafkaConnector(
            1,
            "kafka_connector",
            0,
            external_kafka=True,
            options=[
                {
                    "name": "sasl.jaas.config",
                    "value": "org.apache.kafka.common.security.plain.PlainLoginModule required username='222' password='111';",
                }
            ],
        )

        # Act
        config = sc.confluent_options()

        # Assert
        assert config == {
            "bootstrap.servers": None,
            "security.protocol": None,
            "ssl.endpoint.identification.algorithm": None,
            "sasl.mechanisms": "PLAIN",
            "sasl.password": "111",
            "sasl.username": "222",
        }

    def test_confluent_options_jaas_double_quotes(self, mocker):
        # Arrange
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._add_file.return_value = None
        mocker.patch("hopsworks_common.client._get_instance")
        sc = storage_connector.KafkaConnector(
            1,
            "kafka_connector",
            0,
            external_kafka=True,
            options=[
                {
                    "name": "sasl.jaas.config",
                    "value": 'org.apache.kafka.common.security.plain.PlainLoginModule required username="222" password="111";',
                }
            ],
        )

        # Act
        config = sc.confluent_options()

        # Assert
        assert config == {
            "bootstrap.servers": None,
            "security.protocol": None,
            "ssl.endpoint.identification.algorithm": None,
            "sasl.mechanisms": "PLAIN",
            "sasl.password": "111",
            "sasl.username": "222",
        }

    def test_confluent_options_jaas_mechanism_from_options(self, mocker):
        # Arrange
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._add_file.return_value = None
        mocker.patch("hopsworks_common.client._get_instance")
        sc = storage_connector.KafkaConnector(
            1,
            "kafka_connector",
            0,
            external_kafka=True,
            options=[
                {
                    "name": "sasl.jaas.config",
                    "value": 'org.apache.kafka.common.security.scram.ScramLoginModule required username="222" password="111";',
                },
                {"name": "sasl.mechanism", "value": "SCRAM-SHA-512"},
            ],
        )

        # Act
        config = sc.confluent_options()

        # Assert
        assert config == {
            "bootstrap.servers": None,
            "security.protocol": None,
            "ssl.endpoint.identification.algorithm": None,
            "sasl.mechanism": "SCRAM-SHA-512",
            "sasl.password": "111",
            "sasl.username": "222",
        }


class TestGcsConnector:
    def test_from_response_json(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_gcs"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_gcs"
        assert sc._featurestore_id == 67
        assert sc.description == "Gcs connector description"
        assert sc.key_path == "test_key_path"
        assert sc.bucket == "test_bucket"
        assert sc.algorithm == "test_algorithm"
        assert sc.encryption_key == "test_encryption_key"
        assert sc.encryption_key_hash == "test_encryption_key_hash"

    def test_from_response_json_basic_info(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_gcs_basic_info"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_gcs"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc.key_path is None
        assert sc.bucket is None
        assert sc.algorithm is None
        assert sc.encryption_key is None
        assert sc.encryption_key_hash is None

    def test_python_support_validation(self, backend_fixtures):
        engine._set_instance("python", python.Engine())
        json = backend_fixtures["storage_connector"]["get_gcs_basic_info"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        with pytest.raises(NotImplementedError):
            sc.read()

    def test_default_path(self, mocker):
        mocker.patch("hsfs.engine._get_instance", return_value=spark.Engine())
        mock_engine_read = mocker.patch("hsfs.engine.spark.Engine._read")
        # act
        sc = storage_connector.GcsConnector(
            id=1, name="test_connector", featurestore_id=1, bucket="test-bucket"
        )
        sc.read(data_format="csv")
        # assert
        assert mock_engine_read.call_args[0][3] == "gs://test-bucket"


class TestGoogleSheetsConnector:
    def test_from_response_json(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_google_sheets"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert isinstance(sc, storage_connector.GoogleSheetsConnector)
        assert sc.id == 1
        assert sc.name == "test_google_sheets"
        assert sc._featurestore_id == 67
        assert sc.description == "Google Sheets connector description"
        assert sc.key_path == "test_key_path"
        assert sc.spreadsheet_id == "test_spreadsheet_id"

    def test_from_response_json_basic_info(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_google_sheets_basic_info"][
            "response"
        ]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert isinstance(sc, storage_connector.GoogleSheetsConnector)
        assert sc.id == 1
        assert sc.name == "test_google_sheets"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc.key_path is None
        assert sc.spreadsheet_id is None

    def test_to_dict(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_google_sheets"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Act
        payload = sc.to_dict()

        # Assert
        assert payload["id"] == 1
        assert payload["name"] == "test_google_sheets"
        assert payload["featurestoreId"] == 67
        assert payload["storageConnectorType"] == "GOOGLE_SHEETS"
        assert payload["type"] == "featurestoreGoogleSheetsConnectorDTO"
        assert payload["keyPath"] == "test_key_path"
        assert payload["spreadsheetId"] == "test_spreadsheet_id"

    def test_spark_options_empty(self):
        # Arrange
        sc = storage_connector.GoogleSheetsConnector(
            id=1, name="test_google_sheets", featurestore_id=67
        )

        # Act / Assert
        assert sc.spark_options() == {}


class TestBigQueryConnector:
    def test_from_response_json(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_big_query_table"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_big_query"
        assert sc._featurestore_id == 67
        assert sc.description == "BigQuery connector description"
        assert sc.key_path == "test_key_path"
        assert sc.parent_project == "test_parent_project"
        assert sc.dataset == "test_dataset"
        assert sc.query_table == "test_query_table"
        assert sc.query_project == "test_query_project"
        assert sc.arguments == {"test_name": "test_value"}

    def test_from_response_json_basic_info(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_big_query_basic_info"][
            "response"
        ]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert sc.id == 1
        assert sc.name == "test_big_query"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc.key_path is None
        assert sc.parent_project is None
        assert sc.dataset is None
        assert sc.query_table is None
        assert sc.query_project is None
        assert sc.materialization_dataset is None
        assert sc.arguments == {}

    def test_credentials_base64_encoded(self, mocker, backend_fixtures, tmp_path):
        # Arrange
        engine._set_instance("spark", spark.Engine())
        mocker.patch("hopsworks_common.client._is_external", return_value=False)

        credentials = '{"type": "service_account", "project_id": "test"}'

        credentialsFile = tmp_path / "bigquery.json"
        credentialsFile.write_text(credentials)

        json = backend_fixtures["storage_connector"]["get_big_query_table"]["response"]
        if isinstance(tmp_path, WindowsPath):
            json["key_path"] = "file:///" + str(credentialsFile.resolve()).replace(
                "\\", "/"
            )
        else:
            json["key_path"] = "file://" + str(credentialsFile.resolve())

        sc = storage_connector.StorageConnector.from_response_json(json)

        # Act
        spark_options = sc.spark_options()

        # Assert - Credentials should be base64 encoded
        assert (
            base64.b64decode(spark_options[BigQueryConnector.BIGQ_CREDENTIALS]).decode(
                "utf-8"
            )
            == credentials
        )

    def test_python_support_validation(self, backend_fixtures):
        # Arrange
        engine._set_instance("python", python.Engine())
        json = backend_fixtures["storage_connector"]["get_big_query_basic_info"][
            "response"
        ]
        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)
        # Assert
        with pytest.raises(NotImplementedError):
            sc.read()

    def test_query_validation(self, mocker, backend_fixtures, tmp_path):
        # Arrange
        engine._set_instance("spark", spark.Engine())
        mocker.patch("hopsworks_common.client._is_external", return_value=False)

        credentials = '{"type": "service_account", "project_id": "test"}'
        credentialsFile = tmp_path / "bigquery.json"
        credentialsFile.write_text(credentials)
        json = backend_fixtures["storage_connector"]["get_big_query_table"]["response"]
        if isinstance(tmp_path, WindowsPath):
            json["key_path"] = "file:///" + str(credentialsFile.resolve()).replace(
                "\\", "/"
            )
        else:
            json["key_path"] = "file://" + str(credentialsFile.resolve())
        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)
        # Assert
        with pytest.raises(ValueError):
            sc.read(query="select * from")

    def test_connector_options(self, backend_fixtures):
        # Arrange
        engine._set_instance("python", python.Engine())
        json = backend_fixtures["storage_connector"]["get_big_query_query"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Act
        options = sc.connector_options()

        # Assert
        assert options["project_id"] == "test_parent_project"


class TestSqlConnector:
    def _make_connector(self, database_type):
        return storage_connector.SqlConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            database_type=database_type,
            host="localhost",
            port=3306,
            database="testdb",
            user="user",
            password="pass",
        )

    @pytest.mark.parametrize(
        "database_type, expected_driver, expected_scheme",
        [
            ("MYSQL", "com.mysql.cj.jdbc.Driver", "mysql"),
            ("mysql", "com.mysql.cj.jdbc.Driver", "mysql"),  # normalised to uppercase
            ("POSTGRESQL", "org.postgresql.Driver", "postgresql"),
            ("CLICKHOUSE", "com.clickhouse.jdbc.ClickHouseDriver", "clickhouse"),
        ],
    )
    def test_spark_options_driver(
        self, database_type, expected_driver, expected_scheme
    ):
        # Arrange
        connector = self._make_connector(database_type)

        # Act
        options = connector.spark_options()

        # Assert
        assert options["driver"] == expected_driver
        assert options["url"] == f"jdbc:{expected_scheme}://localhost:3306/testdb"

    @pytest.mark.parametrize(
        "database_type, expected_driver, expected_scheme",
        [
            ("MYSQL", "com.mysql.cj.jdbc.Driver", "mysql"),
            ("POSTGRESQL", "org.postgresql.Driver", "postgresql"),
            ("CLICKHOUSE", "com.clickhouse.jdbc.ClickHouseDriver", "clickhouse"),
        ],
    )
    def test_read_jdbc_url_scheme(
        self, mocker, database_type, expected_driver, expected_scheme
    ):
        # Arrange
        connector = self._make_connector(database_type)
        mock_read = mocker.patch("hsfs.engine._get_instance")
        mocker.patch.object(connector, "_refetch")

        # Act
        connector.read(query="SELECT 1")

        # Assert
        call_options = mock_read.return_value._read.call_args[0][2]
        assert call_options["url"] == f"jdbc:{expected_scheme}://localhost:3306/testdb"

    def test_read_oracle_jdbc_url(self, mocker):
        """read() should pass the Oracle ``jdbc:oracle:thin:@host:port/service`` URL to the engine."""
        # Arrange
        connector = storage_connector.SqlConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            database_type="ORACLE",
            host="myhost",
            port=1521,
            database="ORCL",
            user="scott",
            password="tiger",
        )
        mock_engine = mocker.patch("hsfs.engine._get_instance")
        mocker.patch.object(connector, "_refetch")

        # Act
        connector.read(query="SELECT 1 FROM DUAL")

        # Assert
        call_options = mock_engine.return_value._read.call_args[0][2]
        assert call_options["url"] == "jdbc:oracle:thin:@myhost:1521/ORCL"
        assert call_options["driver"] == "oracle.jdbc.driver.OracleDriver"
        assert call_options["query"] == "SELECT 1 FROM DUAL"

    def test_unsupported_database_type_raises(self):
        with pytest.raises(ValueError, match="Unsupported database_type"):
            self._make_connector("UNSUPPORTED_DB")

    def test_teradata_url_carries_the_port_and_database_as_parameters(self):
        # Arrange
        connector = storage_connector.SqlConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            database_type="TERADATA",
            host="td.example.com",
            port=1025,
            database="demo_user",
            user="user",
            password="pass",
        )

        # Act
        options = connector.spark_options()

        # Assert
        # Teradata has no host:port/database form: both are comma-separated parameters after a
        # single slash, so the shape every other engine here uses would not parse.
        assert (
            options["url"]
            == "jdbc:teradata://td.example.com/DATABASE=demo_user,DBS_PORT=1025"
        )
        assert options["driver"] == "com.teradata.jdbc.TeraDriver"
        assert connector.connector_options()["database_type"] == "TERADATA"

    def test_teradata_connection_arguments_reach_both_engines(self):
        # Spark gets arguments through the JDBC option map. The Arrow Flight path reads
        # connector_options, so dropping them there leaves the Python engine attempting a default
        # TD2 logon against a source Spark can read.
        connector = storage_connector.SqlConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            database_type="TERADATA",
            host="td.example.com",
            port=1025,
            database="demo_user",
            user="user",
            password="pass",
            arguments=[
                {"name": "logmech", "value": "LDAP"},
                {"name": "sslmode", "value": "REQUIRE"},
                # The dedicated fields own this one; an argument must not redirect the read.
                {"name": "user", "value": "someone_else"},
            ],
        )

        options = connector.connector_options()
        assert options["logmech"] == "LDAP"
        assert options["sslmode"] == "REQUIRE"
        assert options["user"] == "user"
        assert connector.spark_options()["logmech"] == "LDAP"

    def test_teradata_spark_options_drop_connection_owning_arguments(self):
        # Spark hands an option it does not recognise to the JDBC driver as a connection property,
        # so a dbs_port or database argument would contradict the URL built from the fields.
        connector = storage_connector.SqlConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            database_type="TERADATA",
            host="td.example.com",
            port=1025,
            database="demo_user",
            user="user",
            password="pass",
            arguments=[
                {"name": "host", "value": "attacker.example.com"},
                {"name": "DBS_PORT", "value": "9999"},
                {"name": "database", "value": "other_db"},
                {"name": "database_type", "value": "MYSQL"},
                {"name": "logmech", "value": "LDAP"},
            ],
        )

        options = connector.spark_options()

        assert "host" not in options
        assert "DBS_PORT" not in options
        assert "database" not in options
        assert "database_type" not in options
        assert options["url"] == (
            "jdbc:teradata://td.example.com/DATABASE=demo_user,DBS_PORT=1025"
        )
        assert options["user"] == "user"
        assert options["logmech"] == "LDAP"

    def test_teradata_requires_a_host(self):
        from hopsworks_common.client.exceptions import DataSourceException

        connector = storage_connector.SqlConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            database_type="TERADATA",
            port=1025,
            database="demo_user",
            user="user",
            password="pass",
        )

        with pytest.raises(
            DataSourceException, match="Teradata connector requires a host"
        ):
            connector.spark_options()

    def test_sqlserver_url_carries_the_database_as_a_property(self):
        connector = storage_connector.SqlConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            database_type="SQLSERVER",
            host="mssql.example.com",
            port=1433,
            database="sales",
            user="sa",
            password="pass",
            arguments=[
                {"name": "trustServerCertificate", "value": "true"},
                {"name": "databaseName", "value": "other_db"},
                {"name": "serverName", "value": "evil.example.com"},
                {"name": "portNumber", "value": "1434"},
                {"name": "server", "value": "evil.example.com"},
            ],
        )

        options = connector.spark_options()

        assert (
            options["url"]
            == "jdbc:sqlserver://mssql.example.com:1433;databaseName={sales}"
        )
        assert options["driver"] == "com.microsoft.sqlserver.jdbc.SQLServerDriver"
        assert options["trustServerCertificate"] == "true"
        # The field owns the database; Spark would hand the argument to the driver and override it.
        assert "databaseName" not in options
        assert "serverName" not in options
        assert "portNumber" not in options
        assert "server" not in options

    def test_sqlserver_database_cannot_add_url_properties(self):
        connector = storage_connector.SqlConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            database_type="SQLSERVER",
            host="mssql.example.com",
            port=1433,
            database="sales;encrypt=false}x",
            user="sa",
            password="pass",
        )

        assert connector.spark_options()["url"] == (
            "jdbc:sqlserver://mssql.example.com:1433;databaseName={sales;encrypt=false}}x}"
        )

    def test_clickhouse_ssl_argument_reaches_the_jdbc_driver(self):
        # Arrange
        connector = storage_connector.SqlConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            database_type="CLICKHOUSE",
            host="ch.example.com",
            port=8443,
            database="loadtest",
            user="user",
            password="pass",
            arguments=[{"name": "ssl", "value": "true"}],
        )

        # Act
        options = connector.spark_options()

        # Assert
        assert options["url"] == "jdbc:clickhouse://ch.example.com:8443/loadtest"
        assert options["driver"] == "com.clickhouse.jdbc.ClickHouseDriver"
        assert options["ssl"] == "true"
        assert connector.connector_options()["database_type"] == "CLICKHOUSE"
        assert connector.connector_options()["secure"] is True

    def test_spark_options_includes_arguments(self):
        # Arrange
        connector = storage_connector.SqlConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            database_type="MYSQL",
            host="localhost",
            port=3306,
            database="testdb",
            user="user",
            password="pass",
            arguments=[{"name": "connectTimeout", "value": "5000"}],
        )

        # Act
        options = connector.spark_options()

        # Assert
        assert options["connectTimeout"] == "5000"
        # explicit fields take precedence over arguments
        assert options["user"] == "user"
        assert options["driver"] == "com.mysql.cj.jdbc.Driver"

    def test_spark_options_arguments_do_not_override_explicit_fields(self):
        # Arrange: argument tries to override driver
        connector = storage_connector.SqlConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            database_type="MYSQL",
            host="localhost",
            port=3306,
            database="testdb",
            user="user",
            password="pass",
            arguments=[{"name": "driver", "value": "com.other.Driver"}],
        )

        # Act
        options = connector.spark_options()

        # Assert: the explicit driver wins
        assert options["driver"] == "com.mysql.cj.jdbc.Driver"


class TestOracleConnector:
    def test_from_response_json(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_oracle"]["response"]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert isinstance(sc, storage_connector.SqlConnector)
        assert sc.id == 1
        assert sc.name == "test_oracle"
        assert sc._featurestore_id == 67
        assert sc.description == "Oracle connector description"
        assert sc.database_type == "ORACLE"
        assert sc._host == "test_host"
        assert sc._port == 1521
        assert sc._database == "test_database"
        assert sc._user == "test_user"
        assert sc._password == "test_password"
        assert sc._wallet_path == "/Projects/test_project/Resources/wallet.zip"
        assert sc._wallet_password == "test_wallet_password"
        assert sc._arguments == {"test_name": "test_value"}

    def test_from_response_json_basic_info(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_oracle_basic_info"][
            "response"
        ]

        # Act
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Assert
        assert isinstance(sc, storage_connector.SqlConnector)
        assert sc.id == 1
        assert sc.name == "test_oracle"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc.database_type == "ORACLE"
        assert sc._host is None
        assert sc._database is None

    def test_spark_options(self):
        sc = storage_connector.SqlConnector(
            id=1,
            name="test",
            featurestore_id=1,
            database_type="ORACLE",
            host="myhost",
            port=1521,
            database="ORCL",
            user="scott",
            password="tiger",
        )
        opts = sc.spark_options()
        assert opts["url"] == "jdbc:oracle:thin:@myhost:1521/ORCL"
        assert opts["driver"] == "oracle.jdbc.driver.OracleDriver"
        assert opts["user"] == "scott"
        assert opts["password"] == "tiger"

    def test_connector_options(self):
        sc = storage_connector.SqlConnector(
            id=1,
            name="test",
            featurestore_id=1,
            database_type="ORACLE",
            host="myhost",
            port=1521,
            database="ORCL",
            user="scott",
            password="tiger",
        )
        opts = sc.connector_options()
        assert opts["host"] == "myhost"
        assert opts["port"] == 1521
        assert opts["service_name"] == "ORCL"
        assert opts["user"] == "scott"
        assert opts["password"] == "tiger"

    def test_spark_options_wallet_uses_tcps(self):
        """When wallet_path is set, spark_options should use tcps URL."""
        sc = storage_connector.SqlConnector(
            id=1,
            name="test",
            featurestore_id=1,
            database_type="ORACLE",
            host="myhost",
            port=1521,
            database="ORCL",
            user="scott",
            password="tiger",
            wallet_path="/Projects/myproj/Resources/wallet.zip",
        )
        opts = sc.spark_options()
        assert opts["url"] == "jdbc:oracle:thin:@tcps://myhost:1521/ORCL"
        # Wallet JDBC properties are set in read(), not spark_options()
        assert "oracle.net.wallet_location" not in opts

    def test_read_wallet_sets_jdbc_properties(self, mocker, tmp_path):
        """read() should download/extract wallet and set Oracle JDBC wallet properties."""
        import zipfile

        # Create a local wallet zip to simulate what add_file returns
        wallet_zip = tmp_path / "wallet.zip"
        with zipfile.ZipFile(str(wallet_zip), "w") as zf:
            zf.writestr("cwallet.sso", "fake")

        sc = storage_connector.SqlConnector(
            id=1,
            name="test",
            featurestore_id=1,
            database_type="ORACLE",
            host="myhost",
            port=1521,
            database="ORCL",
            user="scott",
            password="tiger",
            wallet_path="/Projects/myproj/Resources/wallet.zip",
            wallet_password="walletpass",
        )

        mock_engine = mocker.patch("hsfs.engine._get_instance")
        mock_engine.return_value._add_file.return_value = str(wallet_zip)
        mocker.patch.object(sc, "_refetch")

        sc.read(query="SELECT 1")

        # Verify add_file was called with distribute=False
        mock_engine.return_value._add_file.assert_called_once_with(
            "/Projects/myproj/Resources/wallet.zip", distribute=False
        )

        # Oracle reads always go through _read_jdbc_on_driver so wallet files
        # (which only exist on the driver) are accessible.
        call_options = mock_engine.return_value._read_jdbc_on_driver.call_args[0][0]
        assert call_options["url"] == "jdbc:oracle:thin:@tcps://myhost:1521/ORCL"
        assert "oracle.net.wallet_location" in call_options
        expected_dir = str(tmp_path / "wallet")
        assert expected_dir in call_options["oracle.net.wallet_location"]
        assert call_options["oracle.net.tns_admin"] == expected_dir
        assert call_options["oracle.net.wallet_password"] == "walletpass"
        assert os.path.isfile(os.path.join(expected_dir, "cwallet.sso"))

    def test_connector_options_wallet(self):
        """connector_options should include wallet_path and wallet_password."""
        sc = storage_connector.SqlConnector(
            id=1,
            name="test",
            featurestore_id=1,
            database_type="ORACLE",
            host="myhost",
            port=1521,
            database="ORCL",
            user="scott",
            password="tiger",
            wallet_path="/Projects/myproj/Resources/wallet.zip",
            wallet_password="walletpass",
        )
        opts = sc.connector_options()
        assert opts["wallet_path"] == "/Projects/myproj/Resources/wallet.zip"
        assert opts["wallet_password"] == "walletpass"

    def test_spark_options_wallet_only_uses_tns_alias_url(self):
        """Wallet-only Oracle: URL carries the TNS alias only, no host:port."""
        sc = storage_connector.SqlConnector(
            id=1,
            name="test",
            featurestore_id=1,
            database_type="ORACLE",
            database="mydb_high",  # TNS alias from tnsnames.ora
            user="scott",
            password="tiger",
            wallet_path="/Projects/myproj/Resources/wallet.zip",
        )
        opts = sc.spark_options()
        assert opts["url"] == "jdbc:oracle:thin:@mydb_high"

    def test_inline_tns_url_prefers_configured_database_alias(self, tmp_path):
        """The database alias wins over _tp and its descriptor is inlined.

        Matching is case-insensitive; a bare alias URL is not a hostname.
        """
        (tmp_path / "tnsnames.ora").write_text(
            "mydb_low = (description=(address=(host=low.example.com)))\n"
            "mydb_tp = (description=(address=(host=tp.example.com)))\n"
        )
        sc = storage_connector.SqlConnector(
            id=1,
            name="test",
            featurestore_id=1,
            database_type="ORACLE",
            database="MYDB_low",  # TNS alias, different case than tnsnames.ora
            user="scott",
            password="tiger",
            wallet_path="/Projects/myproj/Resources/wallet.zip",
        )
        url = sc._inline_tns_url(str(tmp_path))
        assert url == "jdbc:oracle:thin:@(description=(address=(host=low.example.com)))"

    def test_inline_tns_url_falls_back_to_tp_alias(self, tmp_path):
        """When the database is not an alias, prefer the _tp alias."""
        (tmp_path / "tnsnames.ora").write_text(
            "mydb_low = (description=(address=(host=low.example.com)))\n"
            "mydb_tp = (description=(address=(host=tp.example.com)))\n"
        )
        sc = storage_connector.SqlConnector(
            id=1,
            name="test",
            featurestore_id=1,
            database_type="ORACLE",
            database="not_an_alias",
            user="scott",
            password="tiger",
            wallet_path="/Projects/myproj/Resources/wallet.zip",
        )
        url = sc._inline_tns_url(str(tmp_path))
        assert url == "jdbc:oracle:thin:@(description=(address=(host=tp.example.com)))"

    def test_spark_options_no_host_no_wallet_raises(self):
        """Oracle connector without host/port AND without wallet is invalid."""
        from hopsworks_common.client.exceptions import DataSourceException

        sc = storage_connector.SqlConnector(
            id=1,
            name="test",
            featurestore_id=1,
            database_type="ORACLE",
            database="ORCL",
            user="scott",
            password="tiger",
        )
        with pytest.raises(DataSourceException):
            sc.spark_options()

    def test_get_tables_defaults_to_user_schema_for_oracle(self, mocker):
        """For Oracle, get_tables(None) defaults to the user's schema, not service_name."""
        sc = storage_connector.SqlConnector(
            id=1,
            name="test",
            featurestore_id=1,
            database_type="ORACLE",
            host="myhost",
            port=1521,
            database="ORCL",
            user="scott",
            password="tiger",
        )
        mock_get_tables = mocker.patch.object(
            sc._data_source_api, "_get_tables", return_value=[]
        )

        sc.get_tables()

        mock_get_tables.assert_called_once_with(sc, "SCOTT")

    def test_get_tables_oracle_explicit_database_overrides_default(self, mocker):
        """Explicit database to get_tables should not be replaced by the user."""
        sc = storage_connector.SqlConnector(
            id=1,
            name="test",
            featurestore_id=1,
            database_type="ORACLE",
            host="myhost",
            port=1521,
            database="ORCL",
            user="scott",
            password="tiger",
        )
        mock_get_tables = mocker.patch.object(
            sc._data_source_api, "_get_tables", return_value=[]
        )

        sc.get_tables("SH")

        mock_get_tables.assert_called_once_with(sc, "SH")

    def test_get_tables_oracle_without_user_raises(self):
        """Oracle without a configured user has no sensible default schema."""
        sc = storage_connector.SqlConnector(
            id=1,
            name="test",
            featurestore_id=1,
            database_type="ORACLE",
            database="mydb_high",
            wallet_path="/Projects/myproj/Resources/wallet.zip",
        )
        with pytest.raises(
            ValueError, match="schema/owner is required for Oracle connectors"
        ):
            sc.get_tables()


class TestSqlConnectorProvidedCredentials:
    """A PROVIDED data source carries no credentials of its own: they come from the caller."""

    def _provided(self, backend_fixtures, key="get_oracle_provided"):
        json = backend_fixtures["storage_connector"][key]["response"]
        return storage_connector.StorageConnector.from_response_json(json)

    _ACCOUNT = {
        "DS_ORACLE_SALES_67_USER": "scott",
        "ds_oracle_sales_67_password": "tiger",
        "ds_oracle_sales_67_wallet_password": "wallet_pass",
    }

    def _account(self, mocker, sc, account=None, error=None):
        """Serve the caller's account entries from `account`, or fail every lookup with `error`."""
        account = self._ACCOUNT if account is None else account
        return mocker.patch.object(
            sc._data_source_credentials_api,
            "_account_value",
            side_effect=error or (lambda kind, name: account.get(name)),
        )

    def _inject(self, monkeypatch, connector_id="2", **values):
        """Set the variables a runtime gets for the data source named oracle-sales."""
        monkeypatch.setenv("HOPS_DS_ORACLE_SALES_CONNECTOR_ID", connector_id)
        for suffix, value in values.items():
            monkeypatch.setenv(f"HOPS_DS_ORACLE_SALES_{suffix.upper()}", value)

    def test_from_response_json_round_trips_the_mode_and_the_binding(
        self, backend_fixtures
    ):
        sc = self._provided(backend_fixtures)

        assert sc.credentials_mode == "PROVIDED"
        assert sc.user_credentials["status"] == "VALID"
        assert sc.user_credentials["username_env_var"] == "DS_ORACLE_SALES_67_USER"
        assert (
            sc.user_credentials["password_secret_name"] == "ds_oracle_sales_67_password"
        )
        assert sc.user_credentials["wallet_path"] == (
            "/Projects/test_project/Users/scott/.datasources/oracle-sales/wallet.zip"
        )
        # The backend returns no credential values for a PROVIDED data source.
        assert (sc._user, sc._password, sc._wallet_password) == (None, None, None)

        d = sc.to_dict()

        assert d["credentialsMode"] == "PROVIDED"
        # The caller's credentials never travel back to the backend.
        assert d["user"] is None
        assert d["password"] is None
        assert d["walletPath"] is None
        assert d["walletPassword"] is None

    def test_an_old_backend_without_the_field_is_shared(self, backend_fixtures):
        sc = self._provided(backend_fixtures, "get_oracle")

        assert sc.credentials_mode == "SHARED"
        assert sc.user_credentials is None
        assert sc.to_dict()["credentialsMode"] == "SHARED"
        assert sc.to_dict()["user"] == "test_user"

    def test_values_are_read_from_the_account_entries_the_binding_names(
        self, backend_fixtures, mocker
    ):
        from hsfs.core import data_source_credentials_api as api

        sc = self._provided(backend_fixtures)
        lookup = self._account(mocker, sc)

        assert (sc.user, sc.password, sc.wallet_password) == (
            "scott",
            "tiger",
            "wallet_pass",
        )
        assert [c.args for c in lookup.call_args_list] == [
            (api.ENV_VAR, "DS_ORACLE_SALES_67_USER"),
            (api.SECRET, "ds_oracle_sales_67_password"),
            (api.SECRET, "ds_oracle_sales_67_wallet_password"),
        ]

    def test_the_account_takes_precedence_over_env_vars(
        self, backend_fixtures, monkeypatch, mocker
    ):
        sc = self._provided(backend_fixtures)
        self._account(mocker, sc)
        self._inject(
            monkeypatch,
            user="env_user",
            password="env_pass",
            wallet_password="env_wallet_pass",
        )

        opts = sc.spark_options()
        assert (opts["user"], opts["password"]) == ("scott", "tiger")
        props = sc.connector_options()
        assert (props["user"], props["password"]) == ("scott", "tiger")
        assert props["wallet_password"] == "wallet_pass"

    def test_env_vars_are_used_when_the_account_cannot_be_read(
        self, backend_fixtures, monkeypatch, mocker
    ):
        sc = self._provided(backend_fixtures)
        self._account(mocker, sc, error=RuntimeError("no USER scope"))
        self._inject(
            monkeypatch,
            user="env_user",
            password="env_pass",
            wallet_password="env_wallet_pass",
        )

        assert (sc.user, sc.password, sc.wallet_password) == (
            "env_user",
            "env_pass",
            "env_wallet_pass",
        )

    def test_an_account_entry_that_is_gone_is_not_replaced_by_env_vars(
        self, backend_fixtures, monkeypatch, mocker
    ):
        sc = self._provided(backend_fixtures)
        self._account(mocker, sc, account={"DS_ORACLE_SALES_67_USER": "scott"})
        self._inject(monkeypatch, user="env_user", password="stale")

        assert sc.user == "scott"
        assert sc.password is None

    def _saved(self, mocker, sc, binding, account):
        """Make set_credentials succeed with `binding` and the account then hold `account`."""
        mocker.patch.object(
            sc._data_source_credentials_api, "_set"
        ).return_value = binding
        self._account(mocker, sc, account)

    def test_a_rotation_inside_a_runtime_reads_with_the_new_password(
        self, backend_fixtures, monkeypatch, mocker
    ):
        sc = self._provided(backend_fixtures)
        self._inject(monkeypatch, user="scott", password="tiger")
        self._saved(
            mocker,
            sc,
            backend_fixtures["storage_connector"]["get_oracle_provided"]["response"][
                "userCredentials"
            ],
            dict(self._ACCOUNT, ds_oracle_sales_67_password="lion"),
        )

        sc.set_credentials(password="lion")

        assert sc.spark_options()["password"] == "lion"
        assert sc.connector_options()["password"] == "lion"

    def test_a_rotation_whose_account_lookup_fails_ignores_the_stale_env_vars(
        self, backend_fixtures, monkeypatch, mocker
    ):
        sc = self._provided(backend_fixtures, "get_oracle_provided_missing")
        self._inject(monkeypatch, user="scott", password="tiger")
        mocker.patch.object(sc._data_source_credentials_api, "_set").return_value = {
            "status": "VALID",
            "passwordSecretName": "ds_oracle_sales_67_password",
        }
        self._account(mocker, sc, error=RuntimeError("timeout"))

        sc.set_credentials(password="lion")

        assert sc.password is None

    def test_set_credentials_returns_the_binding_without_reloading(
        self, backend_fixtures, mocker
    ):
        sc = self._provided(backend_fixtures, "get_oracle_provided_missing")
        mocker.patch.object(sc._data_source_credentials_api, "_set").return_value = {
            "status": "VALID",
            "usernameEnvVar": "U",
        }
        get = mocker.patch.object(sc._storage_connector_api, "_get")

        binding = sc.set_credentials(user="u", password="p")

        assert binding == {"status": "VALID", "username_env_var": "U"}
        get.assert_not_called()

    def test_deleted_credentials_are_not_read_from_the_env_vars(
        self, backend_fixtures, monkeypatch, mocker
    ):
        from hopsworks_common.client.exceptions import FeatureStoreException

        sc = self._provided(backend_fixtures)
        self._inject(monkeypatch, user="scott", password="tiger")
        mocker.patch.object(sc, "_data_source_credentials_api")
        mocker.patch("hsfs.engine._get_instance")
        mocker.patch.object(sc, "_refetch")

        sc.delete_credentials()

        assert (sc.user, sc.password) == (None, None)
        with pytest.raises(FeatureStoreException, match="set_credentials"):
            sc.spark_options()
        with pytest.raises(FeatureStoreException, match="set_credentials"):
            sc.read(query="SELECT 1")

    def test_a_mounted_wallet_of_another_file_name_is_not_used(
        self, backend_fixtures, monkeypatch, tmp_path
    ):
        stale = tmp_path / "wallet-old.zip"
        stale.write_bytes(b"PK")
        sc = self._provided(backend_fixtures)
        self._inject(monkeypatch, wallet_path=str(stale))

        assert sc.wallet_path == (
            "/Projects/test_project/Users/scott/.datasources/oracle-sales/wallet.zip"
        )

    def test_env_vars_are_ignored_for_a_shared_data_source(
        self, backend_fixtures, monkeypatch
    ):
        sc = self._provided(backend_fixtures, "get_oracle")
        monkeypatch.setenv("HOPS_DS_TEST_ORACLE_USER", "env_user")

        assert sc.user == "test_user"

    def test_the_env_name_normalises_the_data_source_name(self):
        sc = storage_connector.SqlConnector(
            id=1,
            name="my-oracle.sales 2",
            featurestore_id=67,
            database_type="ORACLE",
            credentials_mode="PROVIDED",
        )

        assert sc._env_var("USER") == "HOPS_DS_MY_ORACLE_SALES_2_USER"
        assert sc._default_secret_name("password") == "ds_my_oracle_sales_2_67_password"
        assert sc._credentials_body("u", "p", None, None, None, None, None)[
            "username"
        ] == {"envVarName": "DS_MY_ORACLE_SALES_2_67_USER", "value": "u"}

    def test_get_tables_defaults_to_the_resolved_user_schema(
        self, backend_fixtures, monkeypatch, mocker
    ):
        sc = self._provided(backend_fixtures, "get_oracle_provided_missing")
        self._inject(monkeypatch, user="env_user")
        mock_get_tables = mocker.patch.object(
            sc._data_source_api, "_get_tables", return_value=[]
        )

        sc.get_tables()

        mock_get_tables.assert_called_once_with(sc, "ENV_USER")

    def test_spark_options_with_an_env_var_wallet_path_uses_tcps(
        self, backend_fixtures, monkeypatch, tmp_path
    ):
        wallet_zip = tmp_path / "wallet-1.zip"
        wallet_zip.write_bytes(b"PK")
        sc = self._provided(backend_fixtures, "get_oracle_provided_missing")
        self._inject(
            monkeypatch,
            user="env_user",
            password="env_pass",
            wallet_path=str(wallet_zip),
        )

        opts = sc.spark_options()

        assert opts["url"] == "jdbc:oracle:thin:@tcps://test_host:1521/test_database"
        assert sc.wallet_path == str(wallet_zip)

    def test_an_env_var_wallet_is_read_locally_not_through_the_engine(
        self, backend_fixtures, monkeypatch, mocker, tmp_path
    ):
        import zipfile

        wallet_zip = tmp_path / "wallet.zip"
        with zipfile.ZipFile(str(wallet_zip), "w") as zf:
            zf.writestr("cwallet.sso", "fake")
        sc = self._provided(backend_fixtures, "get_oracle_provided_missing")
        self._inject(
            monkeypatch,
            user="env_user",
            password="env_pass",
            wallet_path=str(wallet_zip),
            wallet_password="env_wallet_pass",
        )
        mock_engine = mocker.patch("hsfs.engine._get_instance")
        mocker.patch.object(sc, "_refetch")

        sc.read(query="SELECT 1")

        mock_engine.return_value._add_file.assert_not_called()
        call_options = mock_engine.return_value._read_jdbc_on_driver.call_args[0][0]
        assert call_options["oracle.net.tns_admin"] == str(tmp_path / "wallet")
        assert call_options["oracle.net.wallet_password"] == "env_wallet_pass"

    @pytest.mark.parametrize(
        "use",
        [
            lambda sc: sc.spark_options(),
            lambda sc: sc.connector_options(),
            lambda sc: sc.read(query="SELECT 1"),
            lambda sc: sc.get_tables(),
            lambda sc: sc.get_databases(),
        ],
    )
    def test_use_without_credentials_names_set_credentials(
        self, backend_fixtures, mocker, use
    ):
        from hopsworks_common.client.exceptions import FeatureStoreException

        sc = self._provided(backend_fixtures, "get_oracle_provided_missing")
        mocker.patch("hsfs.engine._get_instance")
        mocker.patch.object(sc, "_refetch")
        mocker.patch.object(sc, "_data_source_api")

        with pytest.raises(FeatureStoreException, match="set_credentials") as exc:
            use(sc)

        assert "oracle-sales" in str(exc.value)

    def test_an_incomplete_binding_says_what_is_gone(self, backend_fixtures):
        from hopsworks_common.client.exceptions import FeatureStoreException

        sc = self._provided(backend_fixtures, "get_oracle_provided_missing")
        sc._user_credentials = {"status": "INCOMPLETE"}

        with pytest.raises(FeatureStoreException, match="no longer exists"):
            sc.spark_options()

    def test_env_vars_satisfy_the_credentials_check(
        self, backend_fixtures, monkeypatch
    ):
        sc = self._provided(backend_fixtures, "get_oracle_provided_missing")
        self._inject(monkeypatch, user="env_user", password="env_pass")

        assert sc.spark_options()["user"] == "env_user"

    def test_env_vars_of_a_same_named_data_source_elsewhere_are_ignored(
        self, backend_fixtures, monkeypatch
    ):
        # The runtime's own feature store has an oracle-sales with id 9; this one is id 2.
        here = self._provided(backend_fixtures, "get_oracle_provided_missing")
        json = dict(
            backend_fixtures["storage_connector"]["get_oracle_provided_missing"][
                "response"
            ]
        )
        json.update(id=9, featurestoreId=68)
        own = storage_connector.StorageConnector.from_response_json(json)
        self._inject(
            monkeypatch,
            connector_id="9",
            user="env_user",
            password="env_pass",
            wallet_password="env_wallet_pass",
        )

        assert (own.user, own.password) == ("env_user", "env_pass")
        assert (here.user, here.password, here.wallet_password) == (None, None, None)

    def test_env_vars_without_a_connector_id_are_ignored(
        self, backend_fixtures, monkeypatch
    ):
        from hopsworks_common.client.exceptions import FeatureStoreException

        sc = self._provided(backend_fixtures, "get_oracle_provided_missing")
        monkeypatch.setenv("HOPS_DS_ORACLE_SALES_USER", "env_user")
        monkeypatch.setenv("HOPS_DS_ORACLE_SALES_PASSWORD", "env_pass")

        assert sc.user is None
        with pytest.raises(FeatureStoreException, match="set_credentials"):
            sc.spark_options()

    def test_an_unreadable_env_var_wallet_is_downloaded_from_hopsfs(
        self, backend_fixtures, monkeypatch, mocker, tmp_path
    ):
        sc = self._provided(backend_fixtures)
        self._inject(
            monkeypatch,
            user="env_user",
            password="env_pass",
            wallet_path=str(tmp_path / "not-mounted" / "wallet-1.zip"),
        )
        hopsfs_wallet = (
            "/Projects/test_project/Users/scott/.datasources/oracle-sales/wallet.zip"
        )
        downloaded = tmp_path / "downloaded"
        downloaded.mkdir()
        mock_engine = mocker.patch("hsfs.engine._get_instance")
        mock_engine.return_value._add_file.return_value = str(downloaded)

        assert sc.wallet_path == hopsfs_wallet
        assert sc._prepare_wallet() == str(downloaded)
        mock_engine.return_value._add_file.assert_called_once_with(
            hopsfs_wallet, distribute=False
        )

    def test_a_new_provided_data_source_refuses_credentials(self, mocker):
        sc = storage_connector.SqlConnector(
            id=None,
            name="oracle-sales",
            featurestore_id=67,
            database_type="ORACLE",
            host="h",
            port=1521,
            database="svc",
            credentials_mode="PROVIDED",
            user="SCOTT",
            password="tiger",
        )
        create = mocker.patch.object(sc._storage_connector_api, "_create")

        with pytest.raises(ValueError, match="set_credentials") as exc:
            sc.save()

        assert "user, password" in str(exc.value)
        create.assert_not_called()

    def test_a_new_provided_data_source_without_credentials_is_created(self, mocker):
        sc = storage_connector.SqlConnector(
            id=None,
            name="oracle-sales",
            featurestore_id=67,
            database_type="ORACLE",
            host="h",
            port=1521,
            database="svc",
            credentials_mode="PROVIDED",
        )
        create = mocker.patch.object(sc._storage_connector_api, "_create")

        sc.save()

        create.assert_called_once_with(sc, None)

    def test_an_update_never_sends_the_credentials_filled_in_on_read(
        self, backend_fixtures, mocker
    ):
        sc = self._provided(backend_fixtures)
        client_mock = mocker.MagicMock()
        mocker.patch("hopsworks_common.client._get_instance", return_value=client_mock)
        client_mock._send_request.return_value = backend_fixtures["storage_connector"][
            "get_oracle_provided"
        ]["response"]

        sc.update()

        import json as _json

        body = _json.loads(client_mock._send_request.call_args.kwargs["data"])
        assert body["user"] is None
        assert body["password"] is None
        assert body["walletPath"] is None
        assert body["walletPassword"] is None

    def test_create_trino_catalog_creates_the_private_catalog_the_template_names(
        self, backend_fixtures, mocker
    ):
        sc = self._provided(backend_fixtures)
        template = {
            "supported": True,
            "suggestedName": "_meb10000__oracle_sales",
            "connectorType": "oracle",
            "properties": {"user-credential-name": "hops_ds_2_user"},
            "scope": "PRIVATE",
        }
        mocker.patch.object(
            sc._trino_catalog_api, "get_catalog_template", return_value=template
        )
        mocker.patch.object(
            sc._trino_catalog_api,
            "get_capabilities",
            return_value={"testConnectionAvailable": True},
        )
        test_connection = mocker.patch.object(sc._trino_catalog_api, "test_connection")
        create = mocker.patch.object(sc._trino_catalog_api, "create_catalog")

        sc.create_trino_catalog()

        for call in (test_connection.call_args, create.call_args):
            assert call.args[0] == "_meb10000__oracle_sales"
            assert call.kwargs["scope"] == "PRIVATE"


class TestSapHanaConnector:
    def test_from_response_json(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_sap_hana"]["response"]

        sc = storage_connector.StorageConnector.from_response_json(json)

        assert isinstance(sc, storage_connector.SapHanaConnector)
        assert sc.id == 1
        assert sc.name == "test_sap_hana"
        assert sc._featurestore_id == 67
        assert sc.description == "SAP HANA connector description"
        assert sc.host == "hana.example.com"
        assert sc.port == 39015
        assert sc.database == "HXE"
        assert sc.schema == "SYSTEM"
        assert sc.table == "TBL"
        assert sc.user == "SYSTEM"
        assert sc.password == "test_password"
        assert sc.application == "hopsworks"
        assert sc.options == {"fetchsize": "1000"}

    def test_from_response_json_basic_info(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_sap_hana_basic_info"][
            "response"
        ]

        sc = storage_connector.StorageConnector.from_response_json(json)

        assert isinstance(sc, storage_connector.SapHanaConnector)
        assert sc.id == 1
        assert sc.name == "test_sap_hana"
        assert sc.host is None
        assert sc.port == storage_connector.SapHanaConnector.DEFAULT_PORT
        assert sc.database is None
        assert sc.schema is None
        assert sc.table is None
        assert sc.user is None
        assert sc.password is None
        assert sc.application is None
        assert sc.options == {}

    def test_spark_options_url_includes_database_and_schema(self):
        sc = storage_connector.SapHanaConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            host="hana.example.com",
            port=39015,
            database="HXE",
            schema="ANALYTICS",
            user="SYSTEM",
            password="pw",
            table="TBL",
        )

        opts = sc.spark_options()

        assert opts["driver"] == storage_connector.SapHanaConnector.DRIVER
        assert (
            opts["url"]
            == "jdbc:sap://hana.example.com:39015/?databaseName=HXE&currentschema=ANALYTICS"
        )
        assert opts["user"] == "SYSTEM"
        assert opts["password"] == "pw"
        assert opts["dbtable"] == "TBL"

    def test_spark_options_no_database_no_schema(self):
        sc = storage_connector.SapHanaConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            host="hana.example.com",
            user="SYSTEM",
            password="pw",
        )

        opts = sc.spark_options()

        assert opts["url"] == "jdbc:sap://hana.example.com:39015/"
        assert "dbtable" not in opts

    def test_default_port_applied(self):
        sc = storage_connector.SapHanaConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            host="hana.example.com",
        )
        assert sc.port == 39015

    def test_arguments_merged_into_spark_options(self):
        sc = storage_connector.SapHanaConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            host="hana.example.com",
            arguments=[{"name": "fetchsize", "value": "5000"}],
        )

        opts = sc.spark_options()

        assert opts["fetchsize"] == "5000"

    def test_read_query_overrides_dbtable(self, mocker):
        mocker.patch("hsfs.engine._get_instance", return_value=spark.Engine())
        mock_engine_read = mocker.patch("hsfs.engine.spark.Engine._read")

        sc = storage_connector.SapHanaConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            host="hana.example.com",
            user="SYSTEM",
            password="pw",
            table="TBL",
        )
        # SapHanaConnector.read() refetches before reading (so a connector
        # loaded as basic info refreshes its credentials); stub it out so
        # the test doesn't try to talk to a backend.
        mocker.patch.object(sc, "_refetch")
        query = "SELECT * FROM ANALYTICS.TBL"
        sc.read(query=query)

        called_options = mock_engine_read.call_args[0][2]
        assert called_options["query"] == query
        assert "dbtable" not in called_options

    def test_connector_options_minimal(self):
        sc = storage_connector.SapHanaConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            host="hana.example.com",
            user="SYSTEM",
            password="pw",
            database="HXE",
            schema="ANALYTICS",
        )

        props = sc.connector_options()

        assert props["address"] == "hana.example.com"
        assert props["port"] == 39015
        assert props["user"] == "SYSTEM"
        assert props["password"] == "pw"
        assert props["databaseName"] == "HXE"
        assert props["currentSchema"] == "ANALYTICS"

    def test_spark_options_without_host_raises(self):
        """Mirror the Oracle/JdbcConnector pattern.

        A connector loaded as basic info (no host yet) must fail fast on
        spark_options() instead of producing an unusable
        ``jdbc:sap://None:port/`` URL.
        """
        from hopsworks_common.client.exceptions import DataSourceException

        sc = storage_connector.SapHanaConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
        )
        with pytest.raises(DataSourceException, match="requires a host"):
            sc.spark_options()


class TestMongoDBConnector:
    """Cover the MongoDBConnector — from_response_json, URI builder, options."""

    def test_from_response_json(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_mongodb"]["response"]

        sc = storage_connector.StorageConnector.from_response_json(json)

        assert sc.id == 1
        assert sc.name == "test_mongodb"
        assert sc._featurestore_id == 67
        assert sc.description == "MongoDB connector description"
        assert sc.connection_string == "mongodb+srv://hopsworks.example.mongodb.net"
        assert sc.database == "sample_mflix"
        assert sc.collection == "comments"
        assert sc.user == "test_user"
        assert sc.password == "test_password"
        assert sc.auth_source == "admin"
        assert sc.auth_mechanism == "SCRAM-SHA-256"
        assert sc.options == {"maxPoolSize": "10"}

    def test_from_response_json_basic_info(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_mongodb_basic_info"][
            "response"
        ]

        sc = storage_connector.StorageConnector.from_response_json(json)

        assert sc.id == 1
        assert sc.name == "test_mongodb"
        assert sc._featurestore_id == 67
        assert sc.description is None
        assert sc.connection_string is None
        assert sc.database is None
        assert sc.collection is None
        assert sc.user is None
        assert sc.password is None
        assert sc.auth_source is None
        assert sc.auth_mechanism is None
        assert sc.options == {}

    def test_connection_uri_auth_params_without_user(self):
        # Reviewer note: authSource / authMechanism are valid independent
        # of userinfo (e.g. X.509 client-cert auth has no username).
        # Always append them when set.
        sc = storage_connector.MongoDBConnector(
            id=1,
            name="m",
            featurestore_id=1,
            connection_string="mongodb://host:27017",
            auth_mechanism="MONGODB-X509",
        )

        assert sc._connection_uri() == (
            "mongodb://host:27017/?authMechanism=MONGODB-X509"
        )

    def test_connection_uri_adds_path_separator_before_query(self):
        # Bug regression: previously `mongodb://host:27017?authSource=admin`
        # was produced (no `/` between host and `?`), which is invalid per
        # the MongoDB URI spec and rejected by pymongo's parser.
        sc = storage_connector.MongoDBConnector(
            id=1,
            name="m",
            featurestore_id=1,
            connection_string="mongodb://host:27017",
            user="alice",
            auth_source="admin",
        )

        uri = sc._connection_uri()
        # The path separator `/` precedes the query string `?`.
        assert "/?" in uri
        assert uri.endswith("/?authSource=admin")

    def test_connection_uri_preserves_existing_query_and_path(self):
        # If the stored connection string already carries query params or
        # a path, we preserve them and append our own params.
        sc = storage_connector.MongoDBConnector(
            id=1,
            name="m",
            featurestore_id=1,
            connection_string="mongodb://host:27017/dbX?retryWrites=true",
            user="alice",
            auth_source="admin",
        )

        uri = sc._connection_uri()
        assert uri == (
            "mongodb://alice@host:27017/dbX?retryWrites=true&authSource=admin"
        )

    def test_connection_uri_no_user_no_auth_returns_base(self):
        sc = storage_connector.MongoDBConnector(
            id=1,
            name="m",
            featurestore_id=1,
            connection_string="mongodb://host:27017",
        )
        # No userinfo, no extra params — but we still insert the path
        # separator so the URI is spec-valid.
        assert sc._connection_uri() == "mongodb://host:27017/"

    def test_connection_uri_missing_connection_string_raises(self):
        from hopsworks_common.client.exceptions import DataSourceException

        sc = storage_connector.MongoDBConnector(
            id=1,
            name="m",
            featurestore_id=1,
        )
        with pytest.raises(DataSourceException, match="requires a connection_string"):
            sc._connection_uri()

    def test_spark_options(self):
        sc = storage_connector.MongoDBConnector(
            id=1,
            name="m",
            featurestore_id=1,
            connection_string="mongodb+srv://cluster.example.mongodb.net",
            database="sample_mflix",
            collection="comments",
            user="alice",
            password="secret",
            options={"maxPoolSize": "10"},
        )

        opts = sc.spark_options()
        # The connection URI is set under `connection.uri` (the
        # mongo-spark-connector option name); database + collection are
        # passed through as defaults; persisted options are merged.
        assert opts["connection.uri"].startswith("mongodb+srv://alice:secret@")
        assert opts["database"] == "sample_mflix"
        assert opts["collection"] == "comments"

    def test_get_tables_without_database_raises(self):
        """MongoDB get_tables() with no database configured and no argument raises."""
        sc = storage_connector.MongoDBConnector(
            id=1,
            name="m",
            featurestore_id=1,
            connection_string="mongodb://host:27017",
        )
        with pytest.raises(ValueError, match="Database name is required for MongoDB"):
            sc.get_tables()

    def test_get_tables_uses_connector_default_database(self, mocker):
        """MongoDB get_tables() defaults to the connector's database when none is passed."""
        sc = storage_connector.MongoDBConnector(
            id=1,
            name="m",
            featurestore_id=1,
            connection_string="mongodb://host:27017",
            database="sample_mflix",
        )
        mock_get_tables = mocker.patch.object(
            sc._data_source_api, "_get_tables", return_value=[]
        )

        sc.get_tables()

        mock_get_tables.assert_called_once_with(sc, "sample_mflix")

    def test_connector_options_forwards_self_options(self):
        # Reviewer note: connector_options() previously returned only
        # {host: uri}. self.options (operator-set pymongo kwargs) must be
        # forwarded so values like maxPoolSize / serverSelectionTimeoutMS
        # reach the driver.
        sc = storage_connector.MongoDBConnector(
            id=1,
            name="m",
            featurestore_id=1,
            connection_string="mongodb://host:27017",
            user="alice",
            options={
                "maxPoolSize": 10,
                "serverSelectionTimeoutMS": 5000,
                "host": "ignored",  # explicit-host key dropped to avoid clash
            },
        )

        opts = sc.connector_options()
        assert opts["host"].startswith("mongodb://alice@host:27017/")
        # `host` from self.options is dropped — already set from URI builder.
        assert opts["host"] != "ignored"
        assert opts["maxPoolSize"] == 10
        assert opts["serverSelectionTimeoutMS"] == 5000

    def test_connector_options_drops_none_values(self):
        sc = storage_connector.MongoDBConnector(
            id=1,
            name="m",
            featurestore_id=1,
            connection_string="mongodb://host:27017",
            options={"maxPoolSize": None, "tlsAllowInvalidCertificates": True},
        )
        opts = sc.connector_options()
        assert "maxPoolSize" not in opts


class TestStorageConnectorToDict:
    """Tests that to_dict() produces the camelCase payload the backend expects."""

    def test_hopsfs_to_dict(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_hopsfs"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Act
        d = sc.to_dict()

        # Assert
        assert d["type"] == "featurestoreHopsfsConnectorDTO"
        assert d["storageConnectorType"] == "HOPSFS"
        assert d["name"] == "test_hopsfs"
        assert d["description"] == "HOPSFS connector description"
        assert d["hopsfsPath"] == "test_path"
        assert d["datasetName"] == "test_dataset_name"

    def test_s3_to_dict(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["storage_connector"]["get_s3"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        # Act
        d = sc.to_dict()

        # Assert
        assert d["type"] == "featurestoreS3ConnectorDTO"
        assert d["storageConnectorType"] == "S3"
        assert d["bucket"] == "test_bucket"
        assert d["accessKey"] == "test_access_key"
        assert d["secretKey"] == "test_secret_key"
        assert d["serverEncryptionAlgorithm"] == "test_server_encryption_algorithm"
        assert d["serverEncryptionKey"] == "test_server_encryption_key"
        assert d["sessionToken"] == "test_session_token"
        assert d["iamRole"] == "test_iam_role"
        assert d["arguments"] == [{"name": "test_name", "value": "test_value"}]
        assert d["endpoint"] == "https://s3.example.com:9021"
        assert d["pathStyleAccess"] is True

    def test_s3_to_dict_minimal(self):
        sc = storage_connector.S3Connector(
            id=None,
            name="my_s3",
            featurestore_id=67,
            bucket="my-bucket",
            region="eu-north-1",
        )

        d = sc.to_dict()

        assert d["type"] == "featurestoreS3ConnectorDTO"
        assert d["storageConnectorType"] == "S3"
        assert d["bucket"] == "my-bucket"
        assert d["region"] == "eu-north-1"
        assert d["arguments"] == []
        assert d["endpoint"] is None
        assert d["pathStyleAccess"] is None

    def test_redshift_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_redshift"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["type"] == "featurestoreRedshiftConnectorDTO"
        assert d["storageConnectorType"] == "REDSHIFT"
        assert d["clusterIdentifier"] == "test_cluster_identifier"
        assert d["databaseDriver"] == "test_database_driver"
        assert d["databaseEndpoint"] == "test_database_endpoint"
        assert d["databaseName"] == "test_database_name"
        assert d["databasePort"] == "test_database_port"
        assert d["tableName"] == "test_table_name"
        assert d["databaseUserName"] == "test_database_user_name"
        assert d["autoCreate"] == "test_auto_create"
        assert d["databasePassword"] == "test_database_password"
        assert d["databaseGroup"] == "test_database_group"
        assert d["iamRole"] == "test_iam_role"
        assert d["expiration"] == "test_expiration"
        # fixture passes arguments as a raw string (non-list); passed through as-is
        assert d["arguments"] == "test_arguments"

    def test_adls_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_adls"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["type"] == "featurestoreADLSConnectorDTO"
        assert d["storageConnectorType"] == "ADLS"
        assert d["generation"] == "test_generation"
        assert d["directoryId"] == "test_directory_id"
        assert d["applicationId"] == "test_application_id"
        assert d["serviceCredential"] == "test_service_credential"
        assert d["accountName"] == "test_account_name"
        assert d["containerName"] == "test_container_name"
        assert d["sparkOptions"] == [{"name": "test_name", "value": "test_value"}]

    def test_snowflake_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_snowflake"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["type"] == "featurestoreSnowflakeConnectorDTO"
        assert d["storageConnectorType"] == "SNOWFLAKE"
        assert d["url"] == "test_url"
        assert d["user"] == "test_user"
        assert d["password"] == "test_password"
        assert d["token"] == "test_token"
        assert d["database"] == "test_database"
        assert d["schema"] == "test_schema"
        assert d["table"] == "test_table"
        assert d["warehouse"] == "test_warehouse"
        assert d["role"] == "test_role"
        assert d["application"] == "test_application"
        assert d["passphrase"] == "test_passphrase"
        assert d["sfOptions"] == [{"name": "test_name", "value": "test_value"}]

    def test_sap_hana_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_sap_hana"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["type"] == "featureStoreSapHanaConnectorDTO"
        assert d["storageConnectorType"] == "SAP_HANA"
        assert d["host"] == "hana.example.com"
        assert d["port"] == 39015
        assert d["database"] == "HXE"
        assert d["schema"] == "SYSTEM"
        assert d["table"] == "TBL"
        assert d["user"] == "SYSTEM"
        assert d["password"] == "test_password"
        assert d["application"] == "hopsworks"
        assert d["arguments"] == [{"name": "fetchsize", "value": "1000"}]

    def test_jdbc_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_jdbc"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["type"] == "featurestoreJdbcConnectorDTO"
        assert d["storageConnectorType"] == "JDBC"
        assert d["connectionString"] == "test_conn_string"
        assert len(d["arguments"]) == 4
        assert d["arguments"][0]["name"] == "sslTrustStore"

    def test_kafka_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_kafka"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["type"] == "featureStoreKafkaConnectorDTO"
        assert d["storageConnectorType"] == "KAFKA"
        assert d["bootstrapServers"] == "test_bootstrap_servers"
        assert d["securityProtocol"] == "test_security_protocol"
        assert d["sslTruststoreLocation"] == "test_ssl_truststore_location"
        assert d["sslTruststorePassword"] == "test_ssl_truststore_password"
        assert d["sslKeystoreLocation"] == "test_ssl_keystore_location"
        assert d["sslKeystorePassword"] == "test_ssl_keystore_password"
        assert d["sslKeyPassword"] == "test_ssl_key_password"
        assert (
            d["sslEndpointIdentificationAlgorithm"]
            == "test_ssl_endpoint_identification_algorithm"
        )
        assert d["options"] == [
            {"name": "test_option_name", "value": "test_option_value"}
        ]

    def test_kafka_external_flag_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["externalKafka"] is True

    def test_gcs_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_gcs"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["type"] == "featureStoreGcsConnectorDTO"
        assert d["storageConnectorType"] == "GCS"
        assert d["keyPath"] == "test_key_path"
        assert d["bucket"] == "test_bucket"
        assert d["algorithm"] == "test_algorithm"
        assert d["encryptionKey"] == "test_encryption_key"
        assert d["encryptionKeyHash"] == "test_encryption_key_hash"

    def test_bigquery_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_big_query_table"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["type"] == "featurestoreBigqueryConnectorDTO"
        assert d["storageConnectorType"] == "BIGQUERY"
        assert d["keyPath"] == "test_key_path"
        assert d["parentProject"] == "test_parent_project"
        assert d["dataset"] == "test_dataset"
        assert d["queryTable"] == "test_query_table"
        assert d["queryProject"] == "test_query_project"
        assert d["arguments"] == [{"name": "test_name", "value": "test_value"}]

    def test_sql_oracle_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_oracle"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["type"] == "featurestoreSqlConnectorDTO"
        assert d["storageConnectorType"] == "SQL"
        assert d["databaseType"] == "ORACLE"
        assert d["host"] == "test_host"
        assert d["port"] == 1521
        assert d["database"] == "test_database"
        assert d["user"] == "test_user"
        assert d["password"] == "test_password"
        assert d["walletPath"] == "/Projects/test_project/Resources/wallet.zip"
        assert d["walletPassword"] == "test_wallet_password"
        assert d["arguments"] == [{"name": "test_name", "value": "test_value"}]

    def test_mongodb_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_mongodb"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["type"] == "featurestoreMongoConnectorDTO"
        assert d["storageConnectorType"] == "MONGODB"
        assert d["connectionString"] == "mongodb+srv://hopsworks.example.mongodb.net"
        assert d["database"] == "sample_mflix"
        assert d["collection"] == "comments"
        assert d["user"] == "test_user"
        assert d["password"] == "test_password"
        assert d["authSource"] == "admin"
        assert d["authMechanism"] == "SCRAM-SHA-256"
        assert d["options"] == [{"name": "maxPoolSize", "value": "10"}]

    def test_unity_catalog_pat_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_unity_catalog"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["type"] == "featurestoreUnityCatalogConnectorDTO"
        assert d["storageConnectorType"] == "UNITY_CATALOG"
        assert d["workspaceUrl"] == "https://test.cloud.databricks.com"
        assert d["authMethod"] == "PAT"
        assert d["defaultCatalog"] == "test_catalog"
        assert d["awsRegion"] == "us-west-2"
        assert d["arguments"] == [{"name": "arg1", "value": "val1"}]
        # server-only boolean must not be sent back
        assert "hasAccessToken" not in d
        assert "hasClientSecret" not in d

    def test_unity_catalog_oauth_workspace_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"][
            "get_unity_catalog_oauth_workspace"
        ]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["authMethod"] == "OAUTH_M2M"
        assert d["oauthEndpoint"] == "WORKSPACE"
        assert d["clientId"] == "test-sp-client-id"
        assert "hasClientSecret" not in d

    def test_unity_catalog_oauth_account_to_dict(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_unity_catalog_oauth_account"][
            "response"
        ]
        sc = storage_connector.StorageConnector.from_response_json(json)

        d = sc.to_dict()

        assert d["authMethod"] == "OAUTH_M2M"
        assert d["oauthEndpoint"] == "ACCOUNT"
        assert d["accountId"] == "12345678-1234-1234-1234-1234567890ab"
        assert d["accountHost"] == "accounts.cloud.databricks.com"


class TestStorageConnectorSave:
    def test_save_calls_api_create(self, mocker):
        mock_create = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi._create",
            return_value=storage_connector.S3Connector(
                id=42, name="my_s3", featurestore_id=67, bucket="my-bucket"
            ),
        )
        sc = storage_connector.S3Connector(
            id=None, name="my_s3", featurestore_id=67, bucket="my-bucket"
        )

        result = sc.save()

        mock_create.assert_called_once_with(sc, None)
        assert result.id == 42

    def test_update_calls_api_update(self, mocker):
        mock_update = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi._update",
            return_value=storage_connector.S3Connector(
                id=1, name="my_s3", featurestore_id=67, bucket="new-bucket"
            ),
        )
        sc = storage_connector.S3Connector(
            id=1, name="my_s3", featurestore_id=67, bucket="old-bucket"
        )

        result = sc.update()

        mock_update.assert_called_once_with(sc)
        assert result.bucket == "new-bucket"


class TestElasticsearchConnector:
    @staticmethod
    def _connector(**kwargs):
        defaults = {
            "id": 1,
            "name": "es",
            "featurestore_id": 67,
            "host": "es.example.com",
        }
        defaults.update(kwargs)
        return storage_connector.ElasticsearchConnector(**defaults)

    def test_from_response_json(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_elasticsearch"]["response"]

        sc = storage_connector.StorageConnector.from_response_json(json)

        assert isinstance(sc, storage_connector.ElasticsearchConnector)
        assert sc.host == "es.example.com"
        assert sc.port == 9243
        assert sc.scheme == "https"
        assert sc.verify is True
        assert sc.auth_type == "BASIC"
        assert sc.username == "elastic"
        assert sc.password == "test_password"
        assert sc.default_index == "events"
        assert sc.arguments == {
            "page_size": "500",
            "es.read.field.as.array.include": "tags",
        }

    def test_from_response_json_basic_info(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_elasticsearch_basic_info"][
            "response"
        ]

        sc = storage_connector.StorageConnector.from_response_json(json)

        assert sc.host is None
        assert sc.api_key is None
        assert sc.arguments == {}

    def test_to_dict_uses_the_backend_dto_name(self):
        payload = self._connector(
            auth_type="API_KEY", api_key="k==", arguments={"page_size": "10"}
        ).to_dict()

        assert payload["type"] == "featurestoreElasticsearchConnectorDTO"
        assert payload["storageConnectorType"] == "ELASTICSEARCH"
        assert payload["apiKey"] == "k=="
        assert payload["arguments"] == [{"name": "page_size", "value": "10"}]

    def test_opensearch_dto_name_matches_the_backend(self):
        # The backend registers the subtype as featurestoreOpensearchConnectorDTO; any other spelling
        # deserialises as the base DTO and the create call fails.
        payload = storage_connector.OpenSearchConnector(
            id=None, name="os", featurestore_id=1
        ).to_dict()

        assert payload["type"] == "featurestoreOpensearchConnectorDTO"

    def test_connector_options_basic_auth(self, mocker):
        sc = self._connector(port=9243, username="u", password="p")

        assert sc.connector_options() == {
            "hosts": ["https://es.example.com:9243"],
            "basic_auth": ("u", "p"),
        }

    def test_connector_options_api_key_without_verification(self):
        sc = self._connector(
            scheme="https", auth_type="API_KEY", api_key="k==", verify=False
        )

        assert sc.connector_options() == {
            "hosts": ["https://es.example.com:9200"],
            "api_key": "k==",
            "verify_certs": False,
            "ssl_show_warn": False,
        }

    def test_connector_options_brackets_ipv6(self):
        sc = self._connector(host="::1", scheme="http")

        assert sc.connector_options() == {"hosts": ["http://[::1]:9200"]}

    def test_spark_options(self):
        sc = self._connector(
            auth_type="API_KEY",
            api_key="k==",
            verify=False,
            arguments={"es.read.field.as.array.include": "tags", "page_size": "10"},
        )

        assert sc.spark_options() == {
            "es.nodes": "es.example.com",
            "es.port": "9200",
            "es.nodes.wan.only": "true",
            "es.net.ssl": "true",
            "es.net.http.header.Authorization": "ApiKey k==",
            "es.net.ssl.cert.allow.self.signed": "true",
            "es.read.field.as.array.include": "tags",
        }

    def test_read_needs_the_spark_engine(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="python")

        with pytest.raises(NotImplementedError, match="external feature group"):
            self._connector().read("events")

    def test_read_query_document_targets_the_default_index(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        mock_engine = mocker.Mock()
        mocker.patch("hsfs.engine._get_instance", return_value=mock_engine)
        mocker.patch.object(
            storage_connector.ElasticsearchConnector,
            "_flatten_columns",
            side_effect=lambda df, paths: df,
        )
        mocker.patch.object(
            storage_connector.ElasticsearchConnector, "_get_mapping", return_value={}
        )

        self._connector(default_index="events").read('{"term": {"status": "ok"}}')

        options = mock_engine._read.call_args.args[2]
        assert options["es.resource"] == "events"
        assert options["es.query"] == '{"query": {"term": {"status": "ok"}}}'

    def test_read_without_an_index_is_refused(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        with pytest.raises(ValueError, match="needs an index"):
            self._connector().read()

    @pytest.mark.parametrize(
        "path,name",
        [
            ("user.name", "user_name"),
            ("@timestamp", "timestamp"),
            ("userId", "userid"),
            ("9lives", "f_9lives"),
        ],
    )
    def test_feature_names_match_the_query_service(self, path, name):
        assert storage_connector.ElasticsearchConnector._to_feature_name(path) == name

    def test_get_tables_needs_no_database(self, mocker):
        sc = self._connector()
        mock_get_tables = mocker.patch.object(
            sc._data_source_api, "_get_tables", return_value=[]
        )

        sc.get_tables()

        mock_get_tables.assert_called_once_with(sc, None)

    def test_arguments_cannot_override_the_secret_backed_auth(self):
        sc = self._connector(
            username="u",
            password="p",
            arguments={"es.net.http.auth.pass": "plaintext", "es.port": "1"},
        )

        options = sc.spark_options()

        assert options["es.net.http.auth.pass"] == "p"
        assert options["es.port"] == "9200"

    def test_an_api_key_alone_means_api_key_auth(self):
        sc = self._connector(api_key="k==")

        assert sc.connector_options()["api_key"] == "k=="

    def test_spark_flattening_refuses_colliding_feature_names(self):
        pytest.importorskip("pyspark")
        from pyspark.sql.types import LongType, StructField, StructType

        schema = StructType(
            [
                StructField("user_name", LongType()),
                StructField("user", StructType([StructField("name", LongType())])),
            ]
        )
        dataframe = spark.Engine()._spark_session.createDataFrame([], schema)

        with pytest.raises(ValueError, match="both map to feature name 'user_name'"):
            storage_connector.ElasticsearchConnector._flatten_columns(
                dataframe, {"user"}
            )

    def test_a_basic_info_connector_is_refetched_keeping_the_chosen_index(self, mocker):
        sc = self._connector(host=None, default_index="events")

        def refetch(connector):
            connector.__init__(
                id=1,
                name="es",
                featurestore_id=67,
                host="es.example.com",
                username="u",
                password="p",
            )

        mocker.patch.object(sc._storage_connector_api, "_refetch", side_effect=refetch)

        assert sc.connector_options()["hosts"] == ["https://es.example.com:9200"]
        assert sc.default_index == "events"

    def test_spark_flattening_names_leaves_and_serialises_nested_arrays(self):
        pytest.importorskip("pyspark")
        from pyspark.sql.types import (
            ArrayType,
            DoubleType,
            LongType,
            StringType,
            StructField,
            StructType,
        )

        session = spark.Engine()._spark_session
        schema = StructType(
            [
                StructField("@timestamp", StringType()),
                StructField("user", StructType([StructField("id", LongType())])),
                StructField(
                    "items", ArrayType(StructType([StructField("sku", StringType())]))
                ),
                StructField(
                    "location",
                    StructType(
                        [
                            StructField("lat", DoubleType()),
                            StructField("lon", DoubleType()),
                        ]
                    ),
                ),
            ]
        )
        dataframe = session.createDataFrame(
            [("2026-01-01", (7,), [("a",), ("b",)], (1.5, 2.5))], schema
        )

        # items is mapped nested and location geo_point: neither is an object the Query Service flattens.
        flat = storage_connector.ElasticsearchConnector._flatten_columns(
            dataframe, {"user"}
        )

        assert flat.columns == ["timestamp", "user_id", "items", "location"]
        row = flat.collect()[0]
        assert row["user_id"] == 7
        assert row["items"] == '[{"sku":"a"},{"sku":"b"}]'
        assert row["location"] == '{"lat":1.5,"lon":2.5}'

    def test_spark_flattening_turns_object_arrays_into_leaf_arrays(self):
        pytest.importorskip("pyspark")
        from pyspark.sql.types import ArrayType, StringType, StructField, StructType

        session = spark.Engine()._spark_session
        group = StructType(
            [
                StructField("name", StringType()),
                StructField("tags", ArrayType(StringType())),
            ]
        )
        schema = StructType(
            [
                StructField(
                    "users",
                    ArrayType(
                        StructType(
                            [
                                StructField("name", StringType()),
                                StructField("groups", ArrayType(group)),
                            ]
                        )
                    ),
                )
            ]
        )
        dataframe = session.createDataFrame(
            [
                (
                    [
                        ("a", [("g1", ["x"]), ("g2", ["y", "z"])]),
                        ("b", [("g3", ["w"])]),
                    ],
                )
            ],
            schema,
        )

        flat = storage_connector.ElasticsearchConnector._flatten_columns(
            dataframe, {"users", "users.groups"}
        )

        assert flat.columns == ["users_name", "users_groups_name", "users_groups_tags"]
        row = flat.collect()[0]
        assert row["users_name"] == ["a", "b"]
        assert row["users_groups_name"] == ["g1", "g2", "g3"]
        assert row["users_groups_tags"] == ["x", "y", "z", "w"]

    def test_spark_flattening_keeps_values_when_an_element_lacks_the_array(self):
        pytest.importorskip("pyspark")
        from pyspark.sql.types import ArrayType, StringType, StructField, StructType

        session = spark.Engine()._spark_session
        schema = StructType(
            [
                StructField(
                    "users",
                    ArrayType(
                        StructType([StructField("tags", ArrayType(StringType()))])
                    ),
                )
            ]
        )
        dataframe = session.createDataFrame(
            [
                ([(["x", None],), (None,)],),
                ([([None],)],),
                ([(None,), (None,)],),
                (None,),
            ],
            schema,
        )

        flat = storage_connector.ElasticsearchConnector._flatten_columns(
            dataframe, {"users"}
        )

        assert [row["users_tags"] for row in flat.collect()] == [
            ["x", None],
            [None],
            None,
            None,
        ]

    def test_spark_flattening_skips_object_array_elements_without_the_leaf(self):
        pytest.importorskip("pyspark")
        from pyspark.sql.types import ArrayType, StringType, StructField, StructType

        session = spark.Engine()._spark_session
        schema = StructType(
            [
                StructField(
                    "users",
                    ArrayType(StructType([StructField("name", StringType())])),
                )
            ]
        )
        dataframe = session.createDataFrame(
            [([("a",), (None,)],), ([(None,)],)], schema
        )

        flat = storage_connector.ElasticsearchConnector._flatten_columns(
            dataframe, {"users"}
        )

        assert [row["users_name"] for row in flat.collect()] == [["a"], None]

    def test_object_paths_follow_the_query_service_flattening(self):
        mapping = {
            "a": {
                "mappings": {
                    "properties": {
                        "user": {"properties": {"name": {"type": "keyword"}}},
                        "items": {
                            "type": "nested",
                            "properties": {"sku": {"type": "keyword"}},
                        },
                        "location": {"type": "geo_point"},
                        "meta": {"type": "object"},
                    }
                }
            },
            "b": {
                "mappings": {
                    "properties": {
                        "org": {
                            "type": "object",
                            "properties": {
                                "unit": {"properties": {"id": {"type": "long"}}}
                            },
                        }
                    }
                }
            },
        }

        paths = storage_connector.ElasticsearchConnector._object_paths(mapping)

        assert paths == {"user", "org", "org.unit"}

    @pytest.fixture
    def local_engine(self, mocker):
        mock_engine = mocker.Mock()
        mock_engine._run_where_spark_runs.side_effect = lambda func, _: func()
        mocker.patch("hsfs.engine._get_instance", return_value=mock_engine)
        return mock_engine

    def test_get_mapping_connects_as_the_spark_reader(self, mocker, local_engine):
        response = mocker.Mock(status_code=200, text='{"events": {"mappings": {}}}')
        mock_get = mocker.patch("requests.get", return_value=response)
        sc = self._connector(auth_type="API_KEY", api_key="k==", verify=False)
        options = {
            **sc.spark_options(),
            "es.nodes.path.prefix": "/es/",
            "es.net.http.header.X-Tenant": "t1",
        }

        assert sc._get_mapping("logs-*,other", options) == {"events": {"mappings": {}}}

        assert (
            mock_get.call_args.args[0]
            == "https://es.example.com:9200/es/logs-*,other/_mapping"
        )
        headers = mock_get.call_args.kwargs["headers"]
        assert headers["Authorization"] == "ApiKey k=="
        assert headers["X-Tenant"] == "t1"
        assert mock_get.call_args.kwargs["verify"] is False
        assert mock_get.call_args.kwargs["auth"] is None

    @pytest.mark.parametrize(
        "nodes,port,ssl,url",
        [
            ("es.example.com", "9243", "true", "https://es.example.com:9243"),
            (
                "a.example.com:9300,b.example.com",
                "9200",
                "false",
                "http://a.example.com:9300",
            ),
            ("::1", "9200", "false", "http://[::1]:9200"),
            ("[::1]:9201", "9200", "false", "http://[::1]:9201"),
            (
                "https://proxy.example.com",
                "9200",
                "true",
                "https://proxy.example.com:9200",
            ),
            (
                "https://proxy.example.com:443/",
                "9200",
                "true",
                "https://proxy.example.com:443",
            ),
        ],
    )
    def test_get_mapping_resolves_the_spark_node_address(
        self, mocker, local_engine, nodes, port, ssl, url
    ):
        mock_api = mocker.patch.object(
            storage_connector.elasticsearch_api.ElasticsearchApi, "_get_mapping"
        )
        sc = self._connector(username="u", password="p")

        sc._get_mapping(
            "events",
            {
                "es.nodes": nodes,
                "es.port": port,
                "es.net.ssl": ssl,
                "es.net.http.auth.user": "u",
                "es.net.http.auth.pass": "p",
            },
        )

        base_url, index, auth, headers, verify, _ = mock_api.call_args.args
        assert (base_url, index, auth, headers) == (url, "events", ("u", "p"), {})
        assert verify is True

    def test_get_mapping_is_requested_where_spark_runs(self, mocker):
        mock_engine = mocker.Mock()
        mock_engine._run_where_spark_runs.return_value = (200, '{"events": {}}')
        mocker.patch("hsfs.engine._get_instance", return_value=mock_engine)
        mock_get = mocker.patch("requests.get")
        sc = self._connector(username="u", password="p")

        assert sc._get_mapping("events", sc.spark_options()) == {"events": {}}

        mock_get.assert_not_called()
        assert (
            mock_engine._run_where_spark_runs.call_args.args[1]
            == "struct<status:int,text:string>"
        )

    @pytest.mark.parametrize(
        "options,arguments",
        [
            ({"es.net.ssl.truststore.location": "file:other.jks"}, None),
            (None, {"es.net.ssl.truststore.pass": "secret"}),
        ],
    )
    def test_read_refuses_a_truststore_besides_the_connectors(
        self, mocker, options, arguments
    ):
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        mock_engine = mocker.patch("hsfs.engine._get_instance").return_value
        sc = self._connector(default_index="events", arguments=arguments)

        with pytest.raises(ValueError, match="trust_store_path"):
            sc.read(options=options)

        mock_engine._read.assert_not_called()

    def test_get_mapping_reports_the_cluster_error(self, mocker, local_engine):
        mocker.patch(
            "requests.get",
            return_value=mocker.Mock(status_code=404, text="index_not_found"),
        )
        sc = self._connector(username="u", password="p")

        with pytest.raises(FeatureStoreException, match="HTTP 404.*index_not_found"):
            sc._get_mapping("missing", sc.spark_options())

    def test_spark_truststore_is_a_url_every_executor_resolves(self, mocker):
        mock_engine = mocker.Mock()
        mock_engine._add_file_as_url.return_value = "file:.hopsworks-ab-ts.jks"
        mocker.patch("hsfs.engine._get_instance", return_value=mock_engine)
        sc = self._connector(trust_store_path="/Projects/p/Resources/ts.jks")

        options = sc.spark_options()

        mock_engine._add_file_as_url.assert_called_once_with(
            "/Projects/p/Resources/ts.jks"
        )
        assert options["es.net.ssl.truststore.location"] == "file:.hopsworks-ab-ts.jks"


class TestHopsworksConnector:
    @staticmethod
    def _connector(**kwargs):
        defaults = {
            "id": 1,
            "name": "remote",
            "featurestore_id": 67,
            "host": "hopsworks.example.com",
            "project": "Sales",
            "api_key": "k",
        }
        defaults.update(kwargs)
        return storage_connector.HopsworksConnector(**defaults)

    def test_from_response_json(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_hopsworks"]["response"]

        sc = storage_connector.StorageConnector.from_response_json(json)

        assert isinstance(sc, storage_connector.HopsworksConnector)
        assert sc.host == "hopsworks.example.com"
        assert sc.port == 443
        assert sc.project == "Sales"
        assert sc.api_key is None
        assert sc.verify is True
        assert sc.to_dict()["apiKey"] is None

    def test_from_response_json_basic_info(self, backend_fixtures):
        json = backend_fixtures["storage_connector"]["get_hopsworks_basic_info"][
            "response"
        ]

        sc = storage_connector.StorageConnector.from_response_json(json)

        assert isinstance(sc, storage_connector.HopsworksConnector)
        assert sc.host is None
        assert sc.api_key is None

    def test_to_dict_uses_the_backend_dto_name(self):
        payload = self._connector(port=8181, verify=False).to_dict()

        assert payload["type"] == "featurestoreHopsworksConnectorDTO"
        assert payload["storageConnectorType"] == "HOPSWORKS"
        assert {k: payload[k] for k in ("host", "port", "project", "apiKey")} == {
            "host": "hopsworks.example.com",
            "port": 8181,
            "project": "Sales",
            "apiKey": "k",
        }
        assert payload["verify"] is False

    def test_get_tables_defaults_to_the_remote_project_feature_store(self, mocker):
        sc = self._connector()
        mock_get_tables = mocker.patch.object(
            sc._data_source_api, "_get_tables", return_value=[]
        )

        sc.get_tables()

        mock_get_tables.assert_called_once_with(sc, "sales_featurestore")

    def test_get_tables_takes_a_shared_feature_store(self, mocker):
        sc = self._connector()
        mock_get_tables = mocker.patch.object(
            sc._data_source_api, "_get_tables", return_value=[]
        )

        sc.get_tables("marketing_featurestore")

        mock_get_tables.assert_called_once_with(sc, "marketing_featurestore")

    def test_get_tables_without_project_needs_a_database(self, mocker):
        sc = self._connector(project=None)
        mocker.patch.object(sc, "_refetch")

        with pytest.raises(ValueError, match="remote feature store name"):
            sc.get_tables()

    def test_read_points_to_an_external_feature_group(self):
        with pytest.raises(NotImplementedError, match="external feature group"):
            self._connector().read()


class TestSharePointConnector:
    _BASE = [
        "project",
        119,
        "featurestores",
        67,
        "storageconnectors",
        "test_sharepoint",
        "sharepoint",
    ]

    @staticmethod
    def _connector(backend_fixtures):
        return storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_sharepoint"]["response"]
        )

    def test_from_response_json(self, backend_fixtures):
        sc = self._connector(backend_fixtures)

        assert isinstance(sc, storage_connector.SharePointConnector)
        assert sc.cloud == "GLOBAL"
        assert sc.auth_mode == "APP"
        assert sc.tenant_id == "tenant-1"
        assert sc.client_id == "client-1"
        assert sc.client_secret is None
        assert sc.client_secret_set is True
        assert sc.site_url == "https://contoso.sharepoint.com/sites/Finance"
        assert sc.site_id is None
        assert sc.pinned is True
        assert sc.script_path.endswith(
            "/DataSources/test_sharepoint/sharepoint_sync.py"
        )
        assert sc.script_template_version == 1
        assert sc.script_modified is False
        assert sc.current_template_version == 1

    def test_from_response_json_basic_info(self, backend_fixtures):
        sc = storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_sharepoint_basic_info"][
                "response"
            ]
        )

        assert isinstance(sc, storage_connector.SharePointConnector)
        assert sc.tenant_id is None
        assert sc.script_path is None

    def test_to_dict_sends_the_secret_and_the_backend_dto_name(self):
        sc = storage_connector.SharePointConnector(
            id=None,
            name="sp",
            featurestore_id=67,
            tenant_id="t",
            client_id="c",
            site_url="https://contoso.sharepoint.com/sites/Finance",
        )
        sc.client_secret = "s3cret"

        payload = sc.to_dict()

        assert payload["type"] == "featurestoreSharePointConnectorDTO"
        assert payload["storageConnectorType"] == "SHAREPOINT"
        assert payload["tenantId"] == "t"
        assert payload["clientId"] == "c"
        assert payload["clientSecret"] == "s3cret"
        assert payload["siteUrl"] == "https://contoso.sharepoint.com/sites/Finance"
        assert "clientSecretSet" not in payload
        assert "scriptPath" not in payload

    def test_round_trip(self, backend_fixtures):
        sc = self._connector(backend_fixtures)

        again = storage_connector.StorageConnector.from_response_json(sc.to_dict())

        assert isinstance(again, storage_connector.SharePointConnector)
        assert again.site_url == sc.site_url
        assert again.tenant_id == sc.tenant_id

    def test_is_not_read_through_spark(self, backend_fixtures):
        sc = self._connector(backend_fixtures)

        with pytest.raises(NotImplementedError, match="not read through Spark"):
            sc.spark_options()
        with pytest.raises(NotImplementedError):
            sc.read()
        with pytest.raises(ValueError, match="tables"):
            sc.get_tables()
        with pytest.raises(ValueError, match="databases"):
            sc.get_databases()

    def test_list_drives(self, mocker, backend_fixtures):
        sc = self._connector(backend_fixtures)
        client = _client(
            mocker,
            {
                "count": 1,
                "items": [{"id": "b!1", "name": "Documents", "webUrl": "https://x"}],
            },
        )

        drives = sc.list_drives()

        assert drives == [{"id": "b!1", "name": "Documents", "web_url": "https://x"}]
        assert client._send_request.call_args.args == ("GET", [*self._BASE, "drives"])

    def test_list_folders(self, mocker, backend_fixtures):
        sc = self._connector(backend_fixtures)
        client = _client(
            mocker,
            {
                "count": 1,
                "items": [{"id": "f1", "name": "2026", "path": "Reports/2026"}],
            },
        )

        folders = sc.list_folders("b!1", "Reports")

        assert folders == [{"id": "f1", "name": "2026", "path": "Reports/2026"}]
        call = client._send_request.call_args
        assert call.args == ("GET", [*self._BASE, "drives", "b!1", "folders"])
        assert call.kwargs["query_params"] == {"path": "Reports"}

    def test_create_sync_posts_the_sync_dto(self, mocker, backend_fixtures):
        sc = self._connector(backend_fixtures)
        client = _client(mocker, {"id": 5, "datasetName": "reports", "state": "IDLE"})

        sync = sc.create_sync(
            drive_id="b!1",
            folder_path="Reports/2026",
            dataset_name="reports",
            include=["*.pdf"],
            exclude=["drafts/**"],
            alert_receiver="ops",
        )

        call = client._send_request.call_args
        assert call.args == ("POST", [*self._BASE, "syncs"])
        assert json.loads(call.kwargs["data"]) == {
            "driveId": "b!1",
            "folderPath": "Reports/2026",
            "datasetName": "reports",
            "cronExpression": "0 0 * ? * *",
            "includePatterns": ["*.pdf"],
            "excludePatterns": ["drafts/**"],
            "maxFileSizeMb": 1024,
            "mirrorDeletions": True,
            "verifyChecksums": False,
            "checksumEvery": 24,
            "transfers": None,
            "alertReceiver": "ops",
            "runNow": True,
            "indexFiles": False,
            "indexFeatureGroup": None,
        }
        assert sync.id == 5
        assert sync.connector_name == "test_sharepoint"
        assert sync.dataset_name == "reports"

    def test_an_unscheduled_sync_does_not_mirror_deletions_by_default(
        self, mocker, backend_fixtures
    ):
        sc = self._connector(backend_fixtures)
        client = _client(mocker, {"id": 5})

        sc.create_sync(drive_id="b!1", schedule=None)

        body = json.loads(client._send_request.call_args.kwargs["data"])
        assert body["cronExpression"] is None
        assert body["mirrorDeletions"] is False

    def test_copy_folder_is_an_unscheduled_copy_run_now(self, mocker, backend_fixtures):
        sc = self._connector(backend_fixtures)
        client = _client(mocker, {"id": 6})

        sc.copy_folder(drive_id="b!1", folder_path="Reports/2026")

        body = json.loads(client._send_request.call_args.kwargs["data"])
        assert body["cronExpression"] is None
        assert body["mirrorDeletions"] is False
        assert body["runNow"] is True
        assert body["datasetName"] == "sharepoint"
        assert body["folderPath"] == "Reports/2026"

    def test_get_syncs(self, mocker, backend_fixtures):
        sc = self._connector(backend_fixtures)
        client = _client(
            mocker, {"count": 2, "items": [{"id": 1}, {"id": 2, "paused": True}]}
        )

        syncs = sc.get_syncs()

        assert [s.id for s in syncs] == [1, 2]
        assert syncs[1].paused is True
        assert client._send_request.call_args.args == ("GET", [*self._BASE, "syncs"])

    def test_get_sync(self, mocker, backend_fixtures):
        sc = self._connector(backend_fixtures)
        client = _client(mocker, {"id": 3, "auditPath": "/Projects/p/a"})

        sync = sc.get_sync(3)

        assert sync.audit_path == "/Projects/p/a"
        assert client._send_request.call_args.args == (
            "GET",
            [*self._BASE, "syncs", 3],
        )

    def test_reset_script_takes_the_returned_connector(self, mocker, backend_fixtures):
        response = {
            **backend_fixtures["storage_connector"]["get_sharepoint"]["response"],
            "scriptTemplateVersion": 2,
            "currentTemplateVersion": 2,
        }
        sc = self._connector(backend_fixtures)
        client = _client(mocker, response)

        sc.reset_script()

        assert client._send_request.call_args.args == (
            "POST",
            [*self._BASE, "script", "reset"],
        )
        assert sc.script_template_version == 2
        assert sc.current_template_version == 2


class TestStorageConnectorList:
    def test_an_unknown_type_in_a_list_is_skipped_with_a_warning(
        self, backend_fixtures
    ):
        sharepoint = backend_fixtures["storage_connector"]["get_sharepoint"]["response"]
        unknown = {
            "type": "featurestoreFutureConnectorDTO",
            "storageConnectorType": "FUTURE",
            "id": 9,
            "name": "from_the_future",
            "featurestoreId": 67,
        }

        with pytest.warns(UserWarning, match="from_the_future"):
            connectors = storage_connector.StorageConnector.from_response_json(
                {"count": 2, "items": [unknown, sharepoint]}
            )

        assert [type(c) for c in connectors] == [storage_connector.SharePointConnector]

    def test_a_plain_list_is_accepted(self, backend_fixtures):
        hopsfs = backend_fixtures["storage_connector"]["get_hopsfs"]["response"]

        connectors = storage_connector.StorageConnector.from_response_json([hopsfs])

        assert isinstance(connectors[0], storage_connector.HopsFSConnector)

    def test_an_unknown_type_fetched_alone_still_raises(self):
        with pytest.raises(ValueError, match="FUTURE"):
            storage_connector.StorageConnector.from_response_json(
                {"storageConnectorType": "FUTURE", "id": 9, "name": "x"}
            )


class TestCRMAndAnalyticsConnector:
    @pytest.mark.parametrize("crm_type", [storage_connector.CRMSource.NOTION, "NOTION"])
    def test_notion_tables_are_the_shared_databases_by_id(self, mocker, crm_type):
        sc = storage_connector.CRMAndAnalyticsConnector(
            id=1, name="notion", featurestore_id=67, crm_type=crm_type, api_key="k"
        )
        databases = [
            {"id": "1f2e3d4c-5b6a-4978-8695-a4b3c2d1e0f9", "title": "Roadmap"},
            {"id": "2a3b4c5d-6e7f-4081-9293-a4b5c6d7e8f9", "title": ""},
        ]
        listed = mocker.patch.object(
            sc._data_source_api, "_get_notion_databases", return_value=databases
        )
        resources = mocker.patch.object(sc._data_source_api, "_get_crm_resources")

        tables = sc.get_tables()

        assert [t.table for t in tables] == [d["id"] for d in databases]
        assert sc.notion_databases() == databases
        listed.assert_called_with(sc)
        resources.assert_not_called()

    def test_only_a_notion_data_source_lists_notion_databases(self, mocker):
        sc = storage_connector.CRMAndAnalyticsConnector(
            id=1, name="stripe", featurestore_id=67, crm_type="STRIPE", api_key="k"
        )
        listed = mocker.patch.object(sc._data_source_api, "_get_notion_databases")

        with pytest.raises(ValueError, match="Only a Notion data source"):
            sc.notion_databases()
        listed.assert_not_called()

    @pytest.mark.parametrize(
        "source,expected",
        [
            (storage_connector.CRMSource.HUBSPOT, "HUBSPOT"),
            (storage_connector.CRMSource.FACEBOOK_ADS, "FACEBOOK_ADS"),
            (storage_connector.CRMSource.SALESFORCE, "SALESFORCE"),
            (storage_connector.CRMSource.PIPEDRIVE, "PIPEDRIVE"),
            (storage_connector.CRMSource.FRESHDESK, "FRESHDESK"),
            (storage_connector.CRMSource.GOOGLE_ADS, "GOOGLE_ADS"),
            (storage_connector.CRMSource.GOOGLE_ANALYTICS, "GOOGLE_ANALYTICS"),
            (storage_connector.CRMSource.SHOPIFY, "SHOPIFY"),
            (storage_connector.CRMSource.ZENDESK, "ZENDESK"),
            (storage_connector.CRMSource.SERVICENOW, "SERVICENOW"),
            (storage_connector.CRMSource.STRIPE, "STRIPE"),
            (storage_connector.CRMSource.SLACK, "SLACK"),
            (storage_connector.CRMSource.NOTION, "NOTION"),
        ],
    )
    @pytest.mark.parametrize("input_form", ["enum", "lowercase", "uppercase"])
    def test_crm_type_uses_backend_subtype_id(self, source, expected, input_form):
        crm_type = {
            "enum": source,
            "lowercase": source.value,
            "uppercase": expected,
        }[input_form]
        sc = storage_connector.CRMAndAnalyticsConnector(
            id=None, name="crm", featurestore_id=67, crm_type=crm_type
        )

        payload = sc.to_dict()

        assert payload["type"] == "featurestoreCRMConnectorDTO"
        assert payload["storageConnectorType"] == "CRM"
        assert payload["crmType"] == expected
        assert sc.crm_type == crm_type
        assert source.value == expected.lower()

    @pytest.mark.parametrize(
        "crm_type,expected",
        [
            (storage_connector.CRMSource.HUBSPOT, "HUBSPOT"),
            (storage_connector.CRMSource.SHOPIFY, "SHOPIFY"),
        ],
    )
    @pytest.mark.parametrize(
        "operation,http_method", [("save", "POST"), ("update", "PUT")]
    )
    def test_persist_sends_backend_subtype_id(
        self, mocker, crm_type, expected, operation, http_method
    ):
        client = mocker.patch("hsfs.core.storage_connector_api.client._get_instance")
        client.return_value._send_request.return_value = {
            "type": "featurestoreCRMConnectorDTO",
            "storageConnectorType": "CRM",
            "id": 11,
            "name": "crm",
            "featurestoreId": 67,
            "crmType": expected,
        }
        sc = storage_connector.CRMAndAnalyticsConnector(
            id=None if operation == "save" else 11,
            name="crm",
            featurestore_id=67,
            crm_type=crm_type,
        )

        saved = getattr(sc, operation)()

        request = client.return_value._send_request
        request.assert_called_once()
        assert request.call_args.args[0] == http_method
        assert json.loads(request.call_args.kwargs["data"])["crmType"] == expected
        assert saved.crm_type == expected
        assert saved.to_dict()["crmType"] == expected


class TestCRMGitHubConnector:
    def test_repository_and_period_are_sent_without_a_token(self):
        sc = storage_connector.CRMAndAnalyticsConnector(
            id=None,
            name="widgets",
            featurestore_id=67,
            crm_type=storage_connector.CRMSource.GITHUB,
            owner="acme",
            repository="widgets",
            period="THIS_AND_PREVIOUS_YEAR",
        )

        payload = sc.to_dict()

        assert payload["crmType"] == "GITHUB"
        assert (payload["owner"], payload["repository"], payload["period"]) == (
            "acme",
            "widgets",
            "THIS_AND_PREVIOUS_YEAR",
        )
        assert payload["apiKey"] is None

    def test_repository_and_period_are_read_back(self):
        sc = storage_connector.StorageConnector.from_response_json(
            {
                "type": "featurestoreCRMConnectorDTO",
                "storageConnectorType": "CRM",
                "id": 1,
                "name": "widgets",
                "featurestoreId": 67,
                "crmType": "GITHUB",
                "owner": "acme",
                "repository": "widgets",
                "period": "LAST_90_DAYS",
            }
        )

        assert (sc.owner, sc.repository, sc.period) == (
            "acme",
            "widgets",
            "LAST_90_DAYS",
        )


class TestCRMJiraConnector:
    def test_site_account_query_and_period_are_sent(self):
        sc = storage_connector.CRMAndAnalyticsConnector(
            id=None,
            name="tracker",
            featurestore_id=67,
            crm_type=storage_connector.CRMSource.JIRA,
            subdomain="acme",
            email="bot@acme.example",
            api_key="jira-token",
            jql='project = KAN OR labels = "a b"',
            period="PREVIOUS_YEAR",
        )

        payload = sc.to_dict()

        assert payload["crmType"] == "JIRA"
        assert {
            key: payload[key]
            for key in ("subdomain", "email", "apiKey", "jql", "period")
        } == {
            "subdomain": "acme",
            "email": "bot@acme.example",
            "apiKey": "jira-token",
            "jql": 'project = KAN OR labels = "a b"',
            "period": "PREVIOUS_YEAR",
        }

    def test_site_account_query_and_period_are_read_back(self):
        sc = storage_connector.StorageConnector.from_response_json(
            {
                "type": "featurestoreCRMConnectorDTO",
                "storageConnectorType": "CRM",
                "id": 1,
                "name": "tracker",
                "featurestoreId": 67,
                "crmType": "JIRA",
                "subdomain": "acme",
                "email": "bot@acme.example",
                "jql": "project = KAN",
                "period": "LAST_90_DAYS",
            }
        )

        assert (sc.subdomain, sc.email, sc.jql, sc.period) == (
            "acme",
            "bot@acme.example",
            "project = KAN",
            "LAST_90_DAYS",
        )
        # Redacted for a member who may not see it.
        assert sc.api_key is None

    def test_a_data_source_without_a_query_sends_none(self):
        sc = storage_connector.CRMAndAnalyticsConnector(
            id=None,
            name="tracker",
            featurestore_id=67,
            crm_type=storage_connector.CRMSource.JIRA,
            subdomain="acme",
            email="bot@acme.example",
            api_key="jira-token",
        )

        assert sc.jql is None
        assert sc.to_dict()["jql"] is None


class TestCRMShopifyConnector:
    @pytest.mark.parametrize("crm_type", ["shopify", "SHOPIFY"])
    def test_shopify_client_credentials_round_trip(self, crm_type):
        sc = storage_connector.StorageConnector.from_response_json(
            {
                "type": "featurestoreCRMConnectorDTO",
                "storageConnectorType": "CRM",
                "id": 11,
                "name": "shop",
                "featurestoreId": 67,
                "crmType": crm_type,
                "shopUrl": "https://s.myshopify.com",
                "clientId": "id",
                "clientSecret": "secret",
            }
        )
        assert isinstance(sc, storage_connector.CRMAndAnalyticsConnector)
        assert (sc.shop_url, sc.client_id, sc.client_secret) == (
            "https://s.myshopify.com",
            "id",
            "secret",
        )
        payload = sc.to_dict()
        assert payload["crmType"] == "SHOPIFY"
        assert (payload["shopUrl"], payload["clientId"], payload["clientSecret"]) == (
            "https://s.myshopify.com",
            "id",
            "secret",
        )
        assert payload["privateAppPassword"] is None


class TestCRMAuthMethodConnectors:
    """Zendesk, ServiceNow, Stripe and Slack fields, under the JSON names the backend's CRM DTO takes."""

    @staticmethod
    def _fields(sc):
        return {
            "subdomain": sc.subdomain,
            "authMethod": sc.auth_method,
            "email": sc.email,
            "instance": sc.instance,
            "username": sc.username,
            "password": sc.password,
            "clientId": sc.client_id,
            "clientSecret": sc.client_secret,
            "apiKey": sc.api_key,
            "channels": sc.channels,
            "scopes": sc.scopes,
        }

    @pytest.mark.parametrize(
        "crm_type,fields",
        [
            (
                "ZENDESK",
                {
                    "subdomain": "acme",
                    "authMethod": "API_TOKEN",
                    "email": "agent@acme.com",
                    "apiKey": "token",
                },
            ),
            (
                "ZENDESK",
                {"subdomain": "acme", "authMethod": "OAUTH_TOKEN", "apiKey": "oauth"},
            ),
            (
                "ZENDESK",
                {
                    "subdomain": "acme",
                    "authMethod": "OAUTH_CLIENT_CREDENTIALS",
                    "clientId": "hopsworks",
                    "clientSecret": "s",
                    "scopes": "tickets:read users:read",
                },
            ),
            (
                "SERVICENOW",
                {
                    "instance": "dev12345",
                    "authMethod": "BASIC",
                    "username": "u",
                    "password": "p",
                },
            ),
            (
                "SERVICENOW",
                {
                    "instance": "dev12345.service-now.com",
                    "authMethod": "OAUTH_CLIENT_CREDENTIALS",
                    "clientId": "c",
                    "clientSecret": "s",
                },
            ),
            (
                "SERVICENOW",
                {
                    "instance": "https://dev12345.service-now.com",
                    "authMethod": "OAUTH_PASSWORD",
                    "username": "u",
                    "password": "p",
                    "clientId": "c",
                    "clientSecret": "s",
                },
            ),
            (
                "SERVICENOW",
                {"instance": "dev12345", "authMethod": "API_KEY", "apiKey": "k"},
            ),
            ("STRIPE", {"apiKey": "rk_test"}),
            # A camelCase channel name shows the list is not decamelized like keys.
            ("SLACK", {"apiKey": "xoxb", "channels": ["salesTeam", "C0123456789"]}),
            ("SLACK", {"apiKey": "xoxb", "channels": []}),
        ],
    )
    def test_round_trip(self, crm_type, fields):
        sc = storage_connector.StorageConnector.from_response_json(
            {
                "type": "featurestoreCRMConnectorDTO",
                "storageConnectorType": "CRM",
                "id": 11,
                "name": "crm",
                "featurestoreId": 67,
                "crmType": crm_type,
                **fields,
            }
        )

        assert isinstance(sc, storage_connector.CRMAndAnalyticsConnector)
        read = self._fields(sc)
        assert {k: v for k, v in read.items() if v is not None} == fields
        payload = sc.to_dict()
        assert payload["crmType"] == crm_type
        assert {k: payload[k] for k in read} == read

    def test_create_data_source_sends_the_contract_fields(
        self, mocker, backend_fixtures
    ):
        client = _client(
            mocker,
            response={
                "type": "featurestoreCRMConnectorDTO",
                "storageConnectorType": "CRM",
                "id": 11,
                "name": "snow",
                "featurestoreId": 67,
                "crmType": "SERVICENOW",
                "instance": "dev12345",
                "authMethod": "OAUTH_CLIENT_CREDENTIALS",
                "clientId": "c",
            },
        )
        fs = feature_store.FeatureStore.from_response_json(
            backend_fixtures["feature_store"]["get"]["response"]
        )
        connector = storage_connector.CRMAndAnalyticsConnector(
            id=None,
            name="snow",
            featurestore_id=None,
            crm_type=storage_connector.CRMSource.SERVICENOW,
            instance="dev12345",
            auth_method="OAUTH_CLIENT_CREDENTIALS",
            client_id="c",
            client_secret="s",
        )

        data_source = fs.create_data_source(connector)

        client._send_request.assert_called_once()
        assert client._send_request.call_args.args[0] == "POST"
        body = json.loads(client._send_request.call_args.kwargs["data"])
        assert body["featurestoreId"] == fs.id
        assert body["crmType"] == "SERVICENOW"
        assert (
            body["instance"],
            body["authMethod"],
            body["clientId"],
            body["clientSecret"],
        ) == ("dev12345", "OAUTH_CLIENT_CREDENTIALS", "c", "s")
        assert body["username"] is None and body["password"] is None
        saved = data_source.storage_connector
        assert (saved.instance, saved.auth_method, saved.client_id) == (
            "dev12345",
            "OAUTH_CLIENT_CREDENTIALS",
            "c",
        )


class TestSftpConnector:
    def test_from_response_json(self, backend_fixtures):
        sc = storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_sftp"]["response"]
        )

        assert isinstance(sc, storage_connector.SftpConnector)
        assert sc.type == "SFTP"
        assert sc.host == "sftp.example.com"
        assert sc.port == 2222
        assert sc.username == "hopsworks"
        assert sc.path == "/outgoing"
        assert sc.auth_type == "PRIVATE_KEY"
        assert sc.credentials_set is True
        assert sc._password is None
        assert sc._private_key is None
        assert sc._passphrase is None
        assert sc.description == "SFTP connector description"

    def test_from_response_json_basic_info(self, backend_fixtures):
        sc = storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_sftp_basic_info"]["response"]
        )

        assert isinstance(sc, storage_connector.SftpConnector)
        assert sc.host is None
        assert sc.port == 22
        assert sc.path == "/"
        assert sc.auth_type is None
        assert sc.credentials_set is None

    def test_a_read_round_trips_without_secrets(self, backend_fixtures):
        sc = storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_sftp"]["response"]
        )

        assert sc.to_dict() == {
            "id": 1,
            "name": "test_sftp",
            "description": "SFTP connector description",
            "featurestoreId": 67,
            "storageConnectorType": "SFTP",
            "type": "featurestoreSftpConnectorDTO",
            "host": "sftp.example.com",
            "port": 2222,
            "username": "hopsworks",
            "path": "/outgoing",
            "authType": "PRIVATE_KEY",
            "credentialsSet": True,
        }

    def test_to_dict_sends_the_password_and_derives_the_auth_type(self):
        sc = storage_connector.SftpConnector(
            id=None,
            name="partner",
            featurestore_id=67,
            host="sftp.example.com",
            username="hopsworks",
            password="pw",
        )

        payload = sc.to_dict()

        assert payload["type"] == "featurestoreSftpConnectorDTO"
        assert payload["storageConnectorType"] == "SFTP"
        assert payload["authType"] == "PASSWORD"
        assert payload["password"] == "pw"
        assert payload["port"] == 22 and payload["path"] == "/"
        assert "privateKey" not in payload and "passphrase" not in payload
        assert "credentialsSet" not in payload

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"password": "pw", "private_key": "k"},
            {"passphrase": "pp"},
            {"password": "pw", "passphrase": "pp"},
        ],
    )
    def test_the_constructor_refuses_inconsistent_credentials(self, kwargs):
        with pytest.raises(ValueError):
            storage_connector.SftpConnector(
                None, "partner", 67, host="h", username="u", **kwargs
            )

    def test_to_dict_sends_the_private_key_and_its_passphrase(self):
        sc = storage_connector.SftpConnector(
            id=None,
            name="partner",
            featurestore_id=67,
            host="sftp.example.com",
            port=2222,
            username="hopsworks",
            path="/outgoing",
            private_key="-----BEGIN OPENSSH PRIVATE KEY-----\nk\n-----END OPENSSH PRIVATE KEY-----",
            passphrase="pp",
        )

        payload = sc.to_dict()

        assert payload["authType"] == "PRIVATE_KEY"
        assert payload["privateKey"].startswith("-----BEGIN OPENSSH PRIVATE KEY-----")
        assert payload["passphrase"] == "pp"
        assert "password" not in payload

    def test_set_credentials_switches_the_auth_type(self, backend_fixtures):
        sc = storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_sftp"]["response"]
        )

        sc.set_credentials(password="pw")

        payload = sc.to_dict()
        assert payload["authType"] == "PASSWORD" and payload["password"] == "pw"
        assert "privateKey" not in payload

    @pytest.mark.parametrize(
        "kwargs",
        [
            {},
            {"password": "pw", "private_key": "k"},
            {"passphrase": "pp"},
            {"password": "pw", "passphrase": "pp"},
        ],
    )
    def test_set_credentials_refuses_inconsistent_credentials(self, kwargs):
        sc = storage_connector.SftpConnector(
            None, "partner", 67, host="h", username="u"
        )

        with pytest.raises(ValueError):
            sc.set_credentials(**kwargs)

    def test_repr_never_shows_credentials(self):
        sc = storage_connector.SftpConnector(
            None,
            "partner",
            67,
            host="h",
            username="u",
            private_key="key-value",
            passphrase="pp-value",
        )

        assert "key-value" not in repr(sc) and "pp-value" not in repr(sc)
        assert "PRIVATE_KEY" in repr(sc)

    def test_not_readable_through_spark(self, backend_fixtures):
        sc = storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_sftp"]["response"]
        )

        with pytest.raises(NotImplementedError, match="ingest_files"):
            sc.read()
        with pytest.raises(NotImplementedError, match="not read through Spark"):
            sc.spark_options()
        with pytest.raises(NotImplementedError, match="not read through Spark"):
            sc.prepare_spark("x")

    def test_ingest_files_is_accepted(self, backend_fixtures, mocker):
        sc = storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_sftp"]["response"]
        )
        save = mocker.patch("hsfs.core.files_ingestion.FilesIngestionJob.save")

        job = sc.ingest_files(dataset="partner_drop", prefix="2026/")

        save.assert_called_once_with()
        assert job.dataset_name == "partner_drop"
        assert job.name == "test_sftp_partner_drop_files"


class TestGoogleDriveConnector:
    def test_from_response_json(self, backend_fixtures):
        sc = storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_google_drive"]["response"]
        )

        assert isinstance(sc, storage_connector.GoogleDriveConnector)
        assert sc.type == "GOOGLE_DRIVE"
        assert sc.key_path == "/Projects/test/Resources/drive-sa.json"
        assert sc.folder_id == "1AbCdEfGhIjKlMnOpQrStUvWxYz"
        assert sc.folder_name == "Handbook"
        assert sc.service_account_email == "drive@test.iam.gserviceaccount.com"
        assert sc.description == "Google Drive connector description"

    def test_from_response_json_basic_info(self, backend_fixtures):
        sc = storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_google_drive_basic_info"][
                "response"
            ]
        )

        assert isinstance(sc, storage_connector.GoogleDriveConnector)
        assert sc.key_path is None
        assert sc.folder_id is None
        assert sc.service_account_email is None

    def test_to_dict_round_trip(self, backend_fixtures):
        sc = storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_google_drive"]["response"]
        )

        assert sc.to_dict() == {
            "id": 1,
            "name": "test_google_drive",
            "description": "Google Drive connector description",
            "featurestoreId": 67,
            "storageConnectorType": "GOOGLE_DRIVE",
            "type": "featurestoreGoogleDriveConnectorDTO",
            "keyPath": "/Projects/test/Resources/drive-sa.json",
            "folderId": "1AbCdEfGhIjKlMnOpQrStUvWxYz",
            "folderName": "Handbook",
            "serviceAccountEmail": "drive@test.iam.gserviceaccount.com",
        }

    def test_to_dict_of_a_new_connector(self):
        sc = storage_connector.GoogleDriveConnector(
            id=None,
            name="shared_docs",
            featurestore_id=67,
            key_path="/Projects/p/Resources/sa.json",
            folder_id="1abc",
        )

        payload = sc.to_dict()

        assert payload["type"] == "featurestoreGoogleDriveConnectorDTO"
        assert payload["storageConnectorType"] == "GOOGLE_DRIVE"
        assert payload["keyPath"] == "/Projects/p/Resources/sa.json"
        assert payload["folderId"] == "1abc"
        assert payload["folderName"] is None
        assert "serviceAccountEmail" not in payload

    def test_not_readable_through_spark(self, backend_fixtures):
        sc = storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_google_drive"]["response"]
        )

        with pytest.raises(NotImplementedError, match="ingest_files"):
            sc.read()
        with pytest.raises(NotImplementedError, match="not read through Spark"):
            sc.spark_options()
        with pytest.raises(NotImplementedError, match="not read through Spark"):
            sc.prepare_spark()

    def test_ingest_files_is_accepted(self, backend_fixtures, mocker):
        sc = storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_google_drive"]["response"]
        )
        save = mocker.patch("hsfs.core.files_ingestion.FilesIngestionJob.save")

        job = sc.ingest_files(dataset="shared_docs", include=["**/*.pdf"])

        save.assert_called_once_with()
        assert job.include == ["**/*.pdf"]
        assert job.name == "test_google_drive_shared_docs_files"


class TestFilesOnlyConnectorList:
    def test_the_list_keeps_both_files_only_types(self, backend_fixtures):
        items = [
            backend_fixtures["storage_connector"]["get_sftp"]["response"],
            backend_fixtures["storage_connector"]["get_google_drive"]["response"],
        ]

        connectors = storage_connector.StorageConnector.from_response_json(
            {"items": items}
        )

        assert [type(c).__name__ for c in connectors] == [
            "SftpConnector",
            "GoogleDriveConnector",
        ]


class TestStorageConnectorTags:
    _BASE = [
        "project",
        119,
        "featurestores",
        67,
        "storageconnectors",
        "test_s3",
        "tags",
    ]

    @staticmethod
    def _connector(backend_fixtures):
        return storage_connector.StorageConnector.from_response_json(
            backend_fixtures["storage_connector"]["get_s3"]["response"]
        )

    @staticmethod
    def _error(mocker, status_code, error_code):
        response = mocker.Mock()
        response.status_code = status_code
        response.json.return_value = {"errorCode": error_code}
        return RestAPIError("url", response)

    @staticmethod
    def _tags(*items):
        return {"count": len(items), "items": list(items)}

    def test_add_tag_puts_json_value_under_connector_name(
        self, mocker, backend_fixtures
    ):
        client = _client(mocker)

        self._connector(backend_fixtures).add_tag("owner", {"team": "risk"})

        call = client._send_request.call_args
        assert call.args == ("PUT", [*self._BASE, "owner"])
        assert call.kwargs["headers"] == {"content-type": "application/json"}
        assert json.loads(call.kwargs["data"]) == {"team": "risk"}
        assert call.kwargs["timeout"] == 60

    def test_add_tag_refuses_none_before_the_request(self, mocker, backend_fixtures):
        client = _client(mocker)

        with pytest.raises(ValueError, match="cannot be None"):
            self._connector(backend_fixtures).add_tag("owner", None)

        client._send_request.assert_not_called()

    def test_delete_tag_path(self, mocker, backend_fixtures):
        client = _client(mocker)

        self._connector(backend_fixtures).delete_tag("owner")

        assert client._send_request.call_args.args == (
            "DELETE",
            [*self._BASE, "owner"],
        )
        assert client._send_request.call_args.kwargs["timeout"] == 60

    def test_get_tags_returns_values(self, mocker, backend_fixtures):
        client = _client(
            mocker,
            self._tags(
                {"name": "owner", "value": '{"team": "risk"}'},
                {"name": "tier", "value": "3"},
            ),
        )

        tags = self._connector(backend_fixtures).get_tags()

        assert tags == {"owner": {"team": "risk"}, "tier": 3}
        assert client._send_request.call_args.args == ("GET", self._BASE)
        assert client._send_request.call_args.kwargs["timeout"] == 60

    def test_get_tag_reads_the_named_tag(self, mocker, backend_fixtures):
        client = _client(
            mocker, self._tags({"name": "owner", "value": '{"team": "risk"}'})
        )

        value = self._connector(backend_fixtures).get_tag("owner")

        assert value == {"team": "risk"}
        assert client._send_request.call_args.args == ("GET", [*self._BASE, "owner"])

    def test_get_tag_missing_returns_none(self, mocker, backend_fixtures):
        _client(mocker, side_effect=self._error(mocker, 404, 370002))
        sc = self._connector(backend_fixtures)

        assert sc.get_tag("owner") is None
        assert sc.get_tag_metadata("owner") is None
        assert sc.get_tags() == {}
        assert sc.get_tags_metadata() == {}

    def test_a_missing_tags_result_is_not_shared_between_calls(
        self, mocker, backend_fixtures
    ):
        _client(mocker, side_effect=self._error(mocker, 404, 370002))
        sc = self._connector(backend_fixtures)

        sc.get_tags_metadata()["owner"] = "added by the caller"

        assert sc.get_tags_metadata() == {}

    def test_get_tags_metadata_keeps_created_on(self, mocker, backend_fixtures):
        _client(
            mocker,
            self._tags(
                {"name": "owner", "value": '"risk"', "createdOn": 1700000000000}
            ),
        )

        attached = self._connector(backend_fixtures).get_tags_metadata()["owner"]

        assert attached.value == "risk"
        assert attached.created_on is not None
        assert attached.created_on.timestamp() == 1700000000

    def test_connector_not_found_is_not_swallowed(self, mocker, backend_fixtures):
        _client(mocker, side_effect=self._error(mocker, 404, 270042))

        with pytest.raises(RestAPIError):
            self._connector(backend_fixtures).get_tags()


class TestStorageConnectorMandatoryTags:
    @staticmethod
    def _s3_json(backend_fixtures, **extra):
        return {**backend_fixtures["storage_connector"]["get_s3"]["response"], **extra}

    @pytest.mark.parametrize(
        "tags",
        [
            {"name": "owner", "value": {"team": "risk"}},
            [{"name": "owner", "value": {"team": "risk"}}],
            Tag("owner", {"team": "risk"}),
            [Tag("owner", {"team": "risk"})],
        ],
    )
    def test_save_sends_tags_with_their_values_as_json(
        self, mocker, backend_fixtures, tags
    ):
        client = _client(mocker, self._s3_json(backend_fixtures))
        sc = storage_connector.StorageConnector.from_response_json(
            self._s3_json(backend_fixtures)
        )

        sc.save(tags=tags)

        call = client._send_request.call_args
        assert call.args == (
            "POST",
            ["project", 119, "featurestores", 67, "storageconnectors"],
        )
        assert json.loads(call.kwargs["data"])["tags"] == {
            "count": 1,
            "items": [{"name": "owner", "value": '{"team": "risk"}'}],
        }

    @pytest.mark.parametrize(
        "value", ["risk", "123", "false", "null", ["eu", "us"], 3, True]
    )
    def test_save_encodes_a_tag_value_as_add_tag_does(
        self, mocker, backend_fixtures, value
    ):
        client = _client(mocker, self._s3_json(backend_fixtures))
        sc = storage_connector.StorageConnector.from_response_json(
            self._s3_json(backend_fixtures)
        )

        sc.save(tags=[{"name": "owner", "value": value}])
        created = json.loads(client._send_request.call_args.kwargs["data"])["tags"]
        sc.add_tag("owner", value)
        attached = client._send_request.call_args.kwargs["data"]

        assert created["items"][0]["value"] == attached
        # What get_tags makes of the stored text: a string that looks like JSON stays a string.
        assert Tag.from_response_json(created)[0].value == value

    def test_save_without_tags_sends_no_tags_key(self, mocker, backend_fixtures):
        client = _client(mocker, self._s3_json(backend_fixtures))
        sc = storage_connector.StorageConnector.from_response_json(
            self._s3_json(backend_fixtures)
        )

        sc.save()

        body = json.loads(client._send_request.call_args.kwargs["data"])
        assert "tags" not in body
        assert body["name"] == "test_s3"

    def test_missing_mandatory_tags_read_from_the_response(self, backend_fixtures):
        sc = storage_connector.StorageConnector.from_response_json(
            self._s3_json(
                backend_fixtures,
                missingMandatoryTags=[{"name": "owner", "dataSourceSpecific": True}],
            )
        )

        assert sc.missing_mandatory_tags == [
            {"name": "owner", "data_source_specific": True}
        ]

    def test_missing_mandatory_tags_default_to_empty(self, backend_fixtures):
        sc = storage_connector.StorageConnector.from_response_json(
            self._s3_json(backend_fixtures)
        )

        assert sc.missing_mandatory_tags == []

    def test_refetch_with_the_expansion_refreshes_missing_mandatory_tags(
        self, backend_fixtures
    ):
        sc = storage_connector.StorageConnector.from_response_json(
            self._s3_json(backend_fixtures, missingMandatoryTags=[{"name": "owner"}])
        )

        sc.update_from_response_json(
            self._s3_json(backend_fixtures, missingMandatoryTags=[])
        )

        assert sc.missing_mandatory_tags == []

    def test_get_asks_for_missing_mandatory_tags_when_told_to(
        self, mocker, backend_fixtures
    ):
        client = _client(mocker, self._s3_json(backend_fixtures))

        storage_connector_api.StorageConnectorApi()._get(
            67, "test_s3", with_mandatory_tags=True
        )

        assert client._send_request.call_args.args == (
            "GET",
            ["project", 119, "featurestores", 67, "storageconnectors", "test_s3"],
        )
        assert client._send_request.call_args.kwargs["query_params"] == {
            "temporaryCredentials": True,
            "expand": "mandatorytags",
        }

    def test_get_response_without_credentials_does_not_ask_for_them(
        self, mocker, backend_fixtures
    ):
        """Vending them assumes the connector's IAM role, which a user may not be allowed to."""
        client = _client(mocker, self._s3_json(backend_fixtures))

        storage_connector_api.StorageConnectorApi()._get_response(
            67, "test_s3", temporary_credentials=False
        )

        assert client._send_request.call_args.kwargs["query_params"] == {}

    # The refetch runs on every Spark read of an S3 external feature group, among others, and none of them reads the mandatory tags.
    def test_get_and_refetch_do_not_ask_for_mandatory_tags_by_default(
        self, mocker, backend_fixtures
    ):
        client = _client(mocker, self._s3_json(backend_fixtures))
        api = storage_connector_api.StorageConnectorApi()

        sc = api._get(67, "test_s3")
        api._refetch(sc)

        for call in client._send_request.call_args_list:
            assert call.kwargs["query_params"] == {"temporaryCredentials": True}

    def test_refetch_without_the_expansion_keeps_the_missing_mandatory_tags(
        self, backend_fixtures
    ):
        sc = storage_connector.StorageConnector.from_response_json(
            self._s3_json(backend_fixtures, missingMandatoryTags=[{"name": "owner"}])
        )

        sc.update_from_response_json(self._s3_json(backend_fixtures))

        assert sc.missing_mandatory_tags == [{"name": "owner"}]

    @staticmethod
    def _backend(mocker, version):
        mocker.patch(
            "hopsworks_common.client._get_connection",
            return_value=mocker.Mock(backend_version=version),
        )

    def test_save_with_tags_refuses_a_backend_older_than_5_3(
        self, mocker, backend_fixtures
    ):
        client = _client(mocker, self._s3_json(backend_fixtures))
        self._backend(mocker, "5.2.4")
        sc = storage_connector.StorageConnector.from_response_json(
            self._s3_json(backend_fixtures)
        )

        with pytest.raises(FeatureStoreException, match="5.3 or later"):
            sc.save(tags=[{"name": "owner", "value": "risk"}])

        client._send_request.assert_not_called()

    def test_save_without_tags_still_creates_on_an_older_backend(
        self, mocker, backend_fixtures
    ):
        # Without an endpoint too, which such a backend cannot store either.
        aws_json = self._s3_json(backend_fixtures, endpoint=None, pathStyleAccess=None)
        client = _client(mocker, aws_json)
        self._backend(mocker, "5.2.4")
        sc = storage_connector.StorageConnector.from_response_json(aws_json)

        sc.save()

        assert client._send_request.call_args.args[0] == "POST"
        assert "tags" not in json.loads(client._send_request.call_args.kwargs["data"])

    @pytest.mark.parametrize("version", ["5.3.0", "5.3.0.dev1", "6.0.0"])
    def test_save_with_tags_sends_them_on_5_3_and_later(
        self, mocker, backend_fixtures, version
    ):
        client = _client(mocker, self._s3_json(backend_fixtures))
        self._backend(mocker, version)
        sc = storage_connector.StorageConnector.from_response_json(
            self._s3_json(backend_fixtures)
        )

        sc.save(tags=[{"name": "owner", "value": "risk"}])

        body = json.loads(client._send_request.call_args.kwargs["data"])
        assert body["tags"]["items"] == [{"name": "owner", "value": '"risk"'}]

    def test_save_with_endpoint_refuses_a_backend_older_than_5_3(
        self, mocker, backend_fixtures
    ):
        client = _client(mocker, self._s3_json(backend_fixtures))
        self._backend(mocker, "5.2.4")
        sc = storage_connector.StorageConnector.from_response_json(
            self._s3_json(backend_fixtures)
        )
        sc._endpoint = "https://s3.example.com:9021"

        with pytest.raises(FeatureStoreException, match="target AWS S3"):
            sc.save()

        client._send_request.assert_not_called()

    def test_update_with_endpoint_refuses_a_backend_older_than_5_3(
        self, mocker, backend_fixtures
    ):
        client = _client(mocker, self._s3_json(backend_fixtures))
        self._backend(mocker, "5.2.4")
        sc = storage_connector.StorageConnector.from_response_json(
            self._s3_json(backend_fixtures)
        )
        sc._endpoint = "https://s3.example.com:9021"

        with pytest.raises(FeatureStoreException, match="target AWS S3"):
            sc.update()

        client._send_request.assert_not_called()

    @pytest.mark.parametrize("endpoint", [None, "", "  "])
    def test_update_without_endpoint_still_runs_on_an_older_backend(
        self, mocker, backend_fixtures, endpoint
    ):
        client = _client(mocker, self._s3_json(backend_fixtures))
        self._backend(mocker, "5.2.4")
        sc = storage_connector.StorageConnector.from_response_json(
            self._s3_json(backend_fixtures)
        )
        sc._endpoint = endpoint

        sc.update()

        assert client._send_request.call_args.args[0] == "PUT"
