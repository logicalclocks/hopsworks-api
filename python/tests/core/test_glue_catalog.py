#
#   Copyright 2026 Hopsworks AB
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

from unittest import mock

import pytest
from hopsworks_common.client.exceptions import FeatureStoreException
from hsfs import storage_connector
from hsfs.core import data_source
from hsfs.core.glue_catalog import GlueCatalog


def _glue(**kwargs):
    defaults = {
        "id": 10,
        "name": "glue",
        "featurestore_id": 1,
        "access_key": "glue-ak",
        "secret_key": "glue-sk",
        "region": "eu-north-1",
        "database": "glue_db",
    }
    return storage_connector.GlueConnector(**{**defaults, **kwargs})


def _s3(**kwargs):
    defaults = {
        "id": 20,
        "name": "s3",
        "featurestore_id": 1,
        "access_key": "s3-ak",
        "secret_key": "s3-sk",
        "bucket": "bucket",
        "region": "eu-north-1",
    }
    return storage_connector.S3Connector(**{**defaults, **kwargs})


def _gcs():
    return storage_connector.GcsConnector(
        id=30, name="gcs", featurestore_id=1, bucket="bucket"
    )


def _fg(storage, catalog=None, location="s3://bucket/prefix/glue_db.db/t"):
    fg = mock.MagicMock()
    fg.name = "fg"
    fg.version = 1
    fg.location = location
    fg.data_source = data_source.DataSource(
        storage_connector=storage, catalog=catalog, database="glue_db", table="t"
    )
    fg.storage_connector = storage
    return fg


@pytest.fixture(autouse=True)
def refetch(mocker):
    return mocker.patch.object(storage_connector.StorageConnector, "_refetch")


class TestForFeatureGroup:
    def test_catalog_over_separate_storage(self):
        glue, s3 = _glue(), _s3()

        binding = GlueCatalog._for_feature_group(_fg(s3, catalog=glue))

        assert binding.connector is glue
        assert binding.storage is s3
        assert binding.qualified_name == "glue_catalog_10_20.glue_db.t"

    def test_glue_data_source_is_catalog_and_storage(self):
        glue = _glue()

        binding = GlueCatalog._for_feature_group(_fg(glue))

        assert binding.connector is glue
        assert binding.storage is glue
        assert binding.catalog_name == "glue_catalog"

    def test_storage_without_catalog_is_not_glue_backed(self):
        assert GlueCatalog._for_feature_group(_fg(_s3())) is None

    def test_non_glue_catalog_is_refused(self):
        with pytest.raises(FeatureStoreException, match="Glue catalogs only"):
            GlueCatalog._for_feature_group(_fg(_s3(), catalog=_s3(id=21)))

    def test_catalog_and_storage_are_refetched_for_each_binding(self, refetch):
        fg = _fg(_s3(), catalog=_glue())

        GlueCatalog._for_feature_group(fg)
        GlueCatalog._for_feature_group(fg)

        # Temporary credentials expire, so every binding takes current ones for both.
        assert refetch.call_count == 4

    def test_catalog_name_differs_per_storage(self):
        glue = _glue()

        names = {
            GlueCatalog._for_feature_group(_fg(storage, catalog=glue)).catalog_name
            for storage in (_s3(), _s3(id=21), _gcs())
        }

        assert len(names) == 3


class TestCatalogProperties:
    def test_spark_properties_take_files_access_from_the_storage(self):
        binding = GlueCatalog._for_feature_group(
            _fg(_s3(region="us-east-1"), catalog=_glue(catalog_id="123456789012"))
        )

        options = binding._catalog_properties()

        assert (
            options["catalog-impl"] == storage_connector.GlueConnector.GLUE_CATALOG_IMPL
        )
        assert options["io-impl"] == storage_connector.GlueConnector.GLUE_IO_IMPL
        assert options["client.region"] == "eu-north-1"
        assert options["glue.id"] == "123456789012"
        assert options["s3.access-key-id"] == "s3-ak"
        assert options["s3.secret-access-key"] == "s3-sk"
        assert options["s3.cross-region-access-enabled"] == "true"
        assert "glue-ak" not in options.values()

    def test_spark_properties_carry_the_storage_endpoint(self):
        storage = _s3(endpoint="https://s3.example.com:9021", path_style_access=True)
        binding = GlueCatalog._for_feature_group(_fg(storage, catalog=_glue()))

        options = binding._catalog_properties()

        assert options["s3.endpoint"] == "https://s3.example.com:9021"
        assert options["s3.path-style-access"] == "true"
        assert "s3.cross-region-access-enabled" not in options

    @pytest.mark.parametrize(
        "algorithm, key, expected",
        [
            ("AES256", None, {"s3.sse.type": "s3"}),
            (
                "SSE-KMS",
                "arn:aws:kms:eu-north-1:1:key/k",
                {"s3.sse.type": "kms", "s3.sse.key": "arn:aws:kms:eu-north-1:1:key/k"},
            ),
            (None, None, {}),
        ],
    )
    def test_spark_properties_carry_the_storage_encryption(
        self, algorithm, key, expected
    ):
        storage = _s3(server_encryption_algorithm=algorithm, server_encryption_key=key)
        binding = GlueCatalog._for_feature_group(_fg(storage, catalog=_glue()))

        options = binding._catalog_properties()

        assert {k: v for k, v in options.items() if k.startswith("s3.sse.")} == expected

    def test_pyiceberg_properties_carry_the_storage_endpoint(self):
        storage = _s3(endpoint="https://s3.example.com:9021", path_style_access=True)
        binding = GlueCatalog._for_feature_group(_fg(storage, catalog=_glue()))

        options = binding._pyiceberg_catalog_properties()

        assert options["s3.endpoint"] == "https://s3.example.com:9021"
        assert options["s3.force-virtual-addressing"] == "false"

    def test_pyiceberg_properties_allow_s3_storage_without_keys(self):
        # PyIceberg takes the Glue keys as glue.* properties, so the default chain serves only the files.
        storage = _s3(access_key=None, secret_key=None)
        binding = GlueCatalog._for_feature_group(_fg(storage, catalog=_glue()))

        options = binding._pyiceberg_catalog_properties()

        assert "s3.access-key-id" not in options
        assert options["glue.access-key-id"] == "glue-ak"

    def test_spark_properties_read_gcs_through_hadoop(self):
        binding = GlueCatalog._for_feature_group(
            _fg(_gcs(), catalog=_glue(), location="gs://bucket/glue_db.db/t")
        )

        options = binding._catalog_properties()

        assert options["io-impl"] == storage_connector.GlueConnector.HADOOP_IO_IMPL
        assert not any(key.startswith("s3.") for key in options)

    def test_pyiceberg_properties_split_glue_and_storage_credentials(self):
        binding = GlueCatalog._for_feature_group(
            _fg(_s3(region="us-east-1"), catalog=_glue())
        )

        options = binding._pyiceberg_catalog_properties()

        assert options["type"] == "glue"
        assert options["glue.access-key-id"] == "glue-ak"
        assert options["glue.region"] == "eu-north-1"
        assert options["s3.access-key-id"] == "s3-ak"
        assert options["s3.region"] == "us-east-1"

    def test_pyiceberg_properties_for_gcs_carry_no_s3_keys(self):
        binding = GlueCatalog._for_feature_group(
            _fg(_gcs(), catalog=_glue(), location="gs://bucket/glue_db.db/t")
        )

        options = binding._pyiceberg_catalog_properties()

        assert options["glue.access-key-id"] == "glue-ak"
        assert not any(key.startswith("s3.") for key in options)

    def test_glue_data_source_properties_are_unchanged(self):
        glue = _glue(session_token="glue-st")

        options = GlueCatalog._for_feature_group(_fg(glue))._catalog_properties()

        assert options == {
            "catalog-impl": glue.GLUE_CATALOG_IMPL,
            "io-impl": glue.GLUE_IO_IMPL,
            "client.region": "eu-north-1",
            "warehouse": "s3://bucket/prefix",
            "s3.access-key-id": "glue-ak",
            "s3.secret-access-key": "glue-sk",
            "s3.session-token": "glue-st",
        }


class TestPrepareSpark:
    def test_separate_storage_is_prepared(self, mocker):
        storage = _s3()
        prepare = mocker.patch.object(storage, "prepare_spark")
        binding = GlueCatalog._for_feature_group(_fg(storage, catalog=_glue()))

        binding._prepare_spark(mocker.MagicMock())

        prepare.assert_called_once_with()

    def test_glue_data_source_needs_no_storage_preparation(self, mocker):
        glue = _glue()
        prepare = mocker.patch.object(glue, "prepare_spark")

        GlueCatalog._for_feature_group(_fg(glue))._prepare_spark(None)

        prepare.assert_not_called()


class TestSparkRefusals:
    def test_s3_storage_without_keys_is_refused_in_spark(self, mocker):
        storage = _s3(access_key=None, secret_key=None)
        mocker.patch.object(storage, "prepare_spark")
        binding = GlueCatalog._for_feature_group(_fg(storage, catalog=_glue()))

        with pytest.raises(FeatureStoreException, match="has no access key"):
            binding._prepare_spark(mocker.MagicMock())

    def test_s3_storage_without_keys_builds_properties_for_pyiceberg_writes(self):
        # The Python write path builds the Spark-shaped write options before it swaps in the PyIceberg ones.
        storage = _s3(access_key=None, secret_key=None)
        binding = GlueCatalog._for_feature_group(_fg(storage, catalog=_glue()))

        assert "s3.access-key-id" not in binding._catalog_properties()

    def test_spark_connect_is_refused_for_a_separate_storage(self, mocker):
        storage = _gcs()
        prepare = mocker.patch.object(storage, "prepare_spark")
        binding = GlueCatalog._for_feature_group(
            _fg(storage, catalog=_glue(), location="gs://bucket/glue_db.db/t")
        )

        with pytest.raises(FeatureStoreException, match="Spark Connect"):
            binding._prepare_spark(None)
        prepare.assert_not_called()


class TestRegisterDeltaTable:
    def test_registers_s3_scheme_in_the_configured_catalog(self, mocker):
        glue_client = mocker.MagicMock()
        mocker.patch("boto3.client", return_value=glue_client)
        fg = _fg(_s3(), catalog=_glue(catalog_id="123456789012"))
        fg.columns = []
        binding = GlueCatalog._for_feature_group(fg)

        binding._register_delta_table("s3a://bucket/prefix/glue_db.db/t")

        _, kwargs = glue_client.create_table.call_args
        assert kwargs["CatalogId"] == "123456789012"
        assert (
            kwargs["TableInput"]["StorageDescriptor"]["Location"]
            == "s3://bucket/prefix/glue_db.db/t"
        )
