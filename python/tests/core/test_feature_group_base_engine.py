#
#   Copyright 2022 Hopsworks AB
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

from hsfs import feature, feature_group, storage_connector
from hsfs.core import feature_group_base_engine


class TestFeatureGroupBaseEngine:
    def test_delete(self, mocker):
        # Arrange
        feature_store_id = 99

        mock_fg_api = mocker.patch("hsfs.core.feature_group_api.FeatureGroupApi")

        fg_base_engine = feature_group_base_engine.FeatureGroupBaseEngine(
            feature_store_id=feature_store_id
        )

        # Act
        fg_base_engine._delete(feature_group=None, delete_data=False)

        # Assert
        mock_fg_api.return_value._delete.assert_called_once_with(
            None, force=False, delete_feature_views=False, delete_data=False
        )

    def test_add_tag(self, mocker):
        # Arrange
        feature_store_id = 99

        mock_tags_api = mocker.patch("hsfs.core.tags_api.TagsApi")

        fg_base_engine = feature_group_base_engine.FeatureGroupBaseEngine(
            feature_store_id=feature_store_id
        )

        # Act
        fg_base_engine._add_tag(feature_group=None, name=None, value=None)

        # Assert
        assert mock_tags_api.return_value._add.call_count == 1

    def test_get_tag_metadata(self, mocker):
        # Arrange
        mock_tags_api = mocker.patch("hsfs.core.tags_api.TagsApi")
        tag_obj = mocker.Mock()
        mock_tags_api.return_value._get_metadata.return_value = {"meta": tag_obj}

        fg_base_engine = feature_group_base_engine.FeatureGroupBaseEngine(
            feature_store_id=99
        )

        # Act & Assert
        assert fg_base_engine._get_tag_metadata(None, "meta") is tag_obj
        assert fg_base_engine._get_tag_metadata(None, "missing") is None

    def test_add_keywords_unions_with_existing(self, mocker):
        # A read-modify-write: the union must keep the existing keywords and
        # not duplicate re-added ones.
        # Arrange
        mock_keywords_api = mocker.patch("hsfs.core.keywords_api.KeywordsApi")
        mock_keywords_api.return_value._get.return_value = ["a", "b"]

        fg_base_engine = feature_group_base_engine.FeatureGroupBaseEngine(
            feature_store_id=99
        )

        # Act
        fg_base_engine._add_keywords(None, ["b", "c"])

        # Assert
        mock_keywords_api.return_value._replace.assert_called_once_with(
            None, ["a", "b", "c"]
        )

    def test_set_keywords_replaces(self, mocker):
        # Arrange
        mock_keywords_api = mocker.patch("hsfs.core.keywords_api.KeywordsApi")

        fg_base_engine = feature_group_base_engine.FeatureGroupBaseEngine(
            feature_store_id=99
        )

        # Act
        fg_base_engine._set_keywords(None, ["a"])

        # Assert
        mock_keywords_api.return_value._replace.assert_called_once_with(None, ["a"])
        mock_keywords_api.return_value._get.assert_not_called()

    def test_delete_tag(self, mocker):
        # Arrange
        feature_store_id = 99

        mock_tags_api = mocker.patch("hsfs.core.tags_api.TagsApi")

        fg_base_engine = feature_group_base_engine.FeatureGroupBaseEngine(
            feature_store_id=feature_store_id
        )

        # Act
        fg_base_engine._delete_tag(feature_group=None, name=None)

        # Assert
        assert mock_tags_api.return_value._delete.call_count == 1

    def test_get_tag(self, mocker):
        # Arrange
        feature_store_id = 99

        mock_tags_api = mocker.patch("hsfs.core.tags_api.TagsApi")

        fg_base_engine = feature_group_base_engine.FeatureGroupBaseEngine(
            feature_store_id=feature_store_id
        )

        # Act
        fg_base_engine._get_tag(feature_group=None, name=None)

        # Assert
        assert mock_tags_api.return_value._get.call_count == 1

    def test_get_tags(self, mocker):
        # Arrange
        feature_store_id = 99

        mock_tags_api = mocker.patch("hsfs.core.tags_api.TagsApi")

        fg_base_engine = feature_group_base_engine.FeatureGroupBaseEngine(
            feature_store_id=feature_store_id
        )

        # Act
        fg_base_engine._get_tags(feature_group=None)

        # Assert
        assert mock_tags_api.return_value._get.call_count == 1

    def test_update_statistics_config(self, mocker):
        # Arrange
        feature_store_id = 99

        mock_fg_api = mocker.patch("hsfs.core.feature_group_api.FeatureGroupApi")

        fg_base_engine = feature_group_base_engine.FeatureGroupBaseEngine(
            feature_store_id=feature_store_id
        )

        # Act
        fg_base_engine._update_statistics_config(feature_group=None)

        # Assert
        assert mock_fg_api.return_value._update_metadata.call_count == 1

    def test_update_catalog(self, mocker):
        # Arrange
        mocker.patch("hsfs.engine._get_type")
        mocker.patch(
            "hsfs.feature_group.FeatureGroup._has_deltalake", return_value=True
        )
        mock_fg_api = mocker.patch("hsfs.core.feature_group_api.FeatureGroupApi")
        fg_base_engine = feature_group_base_engine.FeatureGroupBaseEngine(
            feature_store_id=99
        )
        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
        )
        glue = storage_connector.GlueConnector(
            id=2, name="glue", featurestore_id=99, region="eu-north-1"
        )
        s3 = storage_connector.S3Connector(1, "s3", 99)

        # Act
        fg_base_engine._update_catalog(fg, glue, s3, "db", "t")

        # Assert
        instance, copy, flag = mock_fg_api.return_value._update_metadata.call_args[0]
        assert instance is fg
        assert copy is not fg
        assert flag == "updateCatalog"
        sent = copy.data_source.to_dict()
        assert sent["catalog"]["id"] == 2
        assert sent["storageConnector"]["id"] == 1
        assert (sent["database"], sent["table"]) == ("db", "t")
        assert fg.data_source is None or fg.data_source.catalog is None

    def test_update_catalog_keeps_the_storage_when_none_is_named(self, mocker):
        # Arrange
        mocker.patch("hsfs.engine._get_type")
        mocker.patch(
            "hsfs.feature_group.FeatureGroup._has_deltalake", return_value=True
        )
        mock_fg_api = mocker.patch("hsfs.core.feature_group_api.FeatureGroupApi")
        fg_base_engine = feature_group_base_engine.FeatureGroupBaseEngine(
            feature_store_id=99
        )
        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
        )
        glue = storage_connector.GlueConnector(
            id=2, name="glue", featurestore_id=99, region="eu-north-1"
        )

        # Act
        fg_base_engine._update_catalog(fg, glue, None, None, None)

        # Assert
        copy = mock_fg_api.return_value._update_metadata.call_args[0][1]
        assert "storageConnector" not in copy.data_source.to_dict()

    def test_new_feature_list(self, mocker):
        # Arrange
        feature_store_id = 99

        mocker.patch("hsfs.engine._get_type")
        mocker.patch(
            "hsfs.feature_group.FeatureGroup._has_deltalake", return_value=True
        )

        fg_base_engine = feature_group_base_engine.FeatureGroupBaseEngine(
            feature_store_id=feature_store_id
        )

        f = feature.Feature(name="f")
        f1 = feature.Feature(name="f1")
        f2 = feature.Feature(name="f2")

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=feature_store_id,
            primary_key=[],
            partition_key=[],
            features=[f, f1],
        )

        # Act
        result = fg_base_engine._new_feature_list(
            feature_group=fg, updated_features=[f1, f2]
        )

        # Assert
        assert len(result) == 3
        assert f in result
        assert f1 in result
        assert f2 in result
