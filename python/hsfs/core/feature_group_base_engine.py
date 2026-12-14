#
#   Copyright 2020 Logical Clocks AB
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
from __future__ import annotations

from typing import TYPE_CHECKING, Any

from hopsworks_common.client.exceptions import FeatureStoreException
from hsfs import util
from hsfs.core import (
    data_source as ds,
)
from hsfs.core import (
    feature_group_api,
    kafka_api,
    keywords_api,
    storage_connector_api,
    tags_api,
)


if TYPE_CHECKING:
    from hsfs.core import explicit_provenance
    from hsfs.feature import Feature
    from hsfs.feature_group import ExternalFeatureGroup, FeatureGroup
    from hsfs.storage_connector import StorageConnector


class FeatureGroupBaseEngine:
    ENTITY_TYPE = "featuregroups"

    def __init__(self, feature_store_id):
        self._feature_store_id = feature_store_id
        self._tags_api = tags_api.TagsApi(feature_store_id, self.ENTITY_TYPE)
        self._keywords_api = keywords_api.KeywordsApi(
            feature_store_id, self.ENTITY_TYPE
        )
        self._feature_group_api = feature_group_api.FeatureGroupApi()
        self._storage_connector_api = storage_connector_api.StorageConnectorApi()
        self._kafka_api = kafka_api.KafkaApi()

    def _delete(
        self,
        feature_group,
        force: bool = False,
        delete_feature_views: bool = False,
        delete_data: bool = True,
    ) -> None:
        self._feature_group_api._delete(
            feature_group,
            force=force,
            delete_feature_views=delete_feature_views,
            delete_data=delete_data,
        )

    def _add_tag(self, feature_group: FeatureGroup, name: str, value: Any):
        """Attach a name/value tag to a feature group.

        Parameters:
            feature_group: The feature group to attach the tag to.
            name: Name of the tag to be added.
            value: Value of the tag to be added.
        """
        self._tags_api._add(feature_group, name, value)

    def _delete_tag(self, feature_group: FeatureGroup, name: str):
        """Remove a tag from a feature group.

        Parameters:
            feature_group: The feature group to remove the tag from.
            name: Name of the tag to be removed.
        """
        self._tags_api._delete(feature_group, name)

    def _get_tag(self, feature_group: FeatureGroup, name: str) -> Any:
        """Get tag with a certain name.

        Parameters:
            feature_group: The feature group to get the tag from.
            name: Name of the tag to be retrieved.

        Returns:
            The value of the tag with the specified name, or `None` if it does not exist.
        """
        tag = self._tags_api._get(feature_group, name)
        if tag:
            return tag[name]
        return None

    def _get_tags(self, feature_group: FeatureGroup) -> dict[str, Any]:
        """Get all tags for a feature group.

        Parameters:
            feature_group: The feature group to get the tags from.

        Returns:
            A dictionary of all tags for the feature group, or an empty dictionary if none exist.
        """
        tags = self._tags_api._get(feature_group)
        if tags:
            return tags
        return {}

    def _get_tag_metadata(self, feature_group: FeatureGroup, name: str):
        """Get the tag with a certain name as a Tag object, or None if it does not exist."""
        return self._tags_api._get_metadata(feature_group, name).get(name)

    def _get_tags_metadata(self, feature_group: FeatureGroup):
        """Get all tags for a feature group as Tag objects."""
        return self._tags_api._get_metadata(feature_group)

    def _get_keywords(self, feature_group: FeatureGroup):
        """Get all keywords of a feature group."""
        return self._keywords_api._get(feature_group)

    def _get_keywords_metadata(self, feature_group: FeatureGroup):
        """Get all keywords of a feature group with their attachment times."""
        return self._keywords_api._get_with_metadata(feature_group)

    def _set_keywords(self, feature_group: FeatureGroup, keywords: list[str]):
        """Replace the whole keyword set of a feature group."""
        return self._keywords_api._replace(feature_group, keywords)

    def _add_keywords(self, feature_group: FeatureGroup, keywords: list[str]):
        """Add keywords to a feature group, keeping the existing ones."""
        current = self._keywords_api._get(feature_group)
        return self._keywords_api._replace(
            feature_group, list(dict.fromkeys(current + keywords))
        )

    def _delete_keyword(self, feature_group: FeatureGroup, keyword: str):
        """Remove a single keyword from a feature group."""
        return self._keywords_api._delete(feature_group, keyword)

    def _get_parent_feature_groups(
        self, feature_group: FeatureGroup
    ) -> explicit_provenance.Links | None:
        """Get the parents of this feature group, based on explicit provenance.

        Parents are feature groups or external feature groups.
        These feature groups can be accessible, deleted or inaccessible.
        For deleted and inaccessible feature groups, only a minimal information is returned.

        Parameters:
            feature_group: Metadata object of feature group.

        Returns:
            The feature groups used to generate this feature group.
        """
        links = self._feature_group_api._get_parent_feature_groups(feature_group)
        if not links.is_empty():
            return links
        return None

    def _get_storage_connector_provenance(
        self, feature_group: FeatureGroup
    ) -> explicit_provenance.Links | None:
        """Get the parents of this feature group, based on explicit provenance.

        Parents are storage connectors.
        These storage connector can be accessible, deleted or inaccessible.
        For deleted and inaccessible storage connector, only a minimal information is returned.

        Parameters:
            feature_group: Metadata object of feature group.

        Returns:
            The storage connector used to generated this feature group.
        """
        links = self._feature_group_api._get_storage_connector_provenance(feature_group)
        if not links.is_empty():
            return links
        return None

    def _get_generated_feature_views(
        self, feature_group: FeatureGroup
    ) -> explicit_provenance.Links | None:
        """Get the generated feature view using this feature group, based on explicit provenance.

        These feature views can be accessible or inaccessible.
        Explicit provenance does not track deleted generated feature view links, so deleted will always be empty.
        For inaccessible feature views, only a minimal information is returned.

        Parameters:
            feature_group: Metadata object of feature group.

        Returns:
            The feature views generated using this feature group.
        """
        links = self._feature_group_api._get_generated_feature_views(feature_group)
        if not links.is_empty():
            return links
        return None

    def _get_generated_feature_groups(
        self, feature_group: FeatureGroup
    ) -> explicit_provenance.Links | None:
        """Get the generated feature groups using this feature group, based on explicit provenance.

        These feature groups can be accessible or inaccessible.
        Explicit provenance does not track deleted generated feature group links, so deleted will always be empty.
        For inaccessible feature groups, only a minimal information is returned.

        Parameters:
            feature_group: Metadata object of feature group.

        Returns:
            The feature groups generated using this feature group.
        """
        links = self._feature_group_api._get_generated_feature_groups(feature_group)
        if not links.is_empty():
            return links
        return None

    def _update_statistics_config(self, feature_group: FeatureGroup):
        """Update the statistics configuration of a feature group.

        Parameters:
            feature_group: Metadata object of feature group.
        """
        self._feature_group_api._update_metadata(
            feature_group, feature_group, "updateStatsConfig"
        )

    def _update_catalog(
        self,
        feature_group: FeatureGroup | ExternalFeatureGroup,
        catalog: StorageConnector,
        storage_connector: StorageConnector | None,
        database: str | None,
        table: str | None,
    ) -> None:
        """Move a feature group under a catalog.

        Parameters:
            feature_group: Metadata object of the feature group, updated from the response.
            catalog: The data source to keep the feature group's table in.
            storage_connector: The data source to read the files through, when it changes.
            database: The catalog database of the table.
            table: The name of the catalog table.
        """
        copy_feature_group = type(feature_group).from_response_json(
            feature_group.to_dict()
        )
        copy_feature_group.data_source = ds.DataSource(
            storage_connector=storage_connector,
            catalog=catalog,
            database=database,
            table=table,
        )
        self._feature_group_api._update_metadata(
            feature_group, copy_feature_group, "updateCatalog"
        )

    def _new_feature_list(
        self, feature_group: FeatureGroup, updated_features: list[Feature]
    ) -> list[Feature]:
        # take original schema and replaces the updated features and returns the new list
        new_features = []
        for feature in feature_group.columns:
            if not any(
                util._autofix_feature_name(updated.name) == feature.name
                for updated in updated_features
            ):
                new_features.append(feature)
        return new_features + updated_features

    def _verify_schema_compatibility(self, feature_group_features, dataframe_features):
        err = []
        feature_df_dict = {
            util._autofix_feature_name(feat.name): feat.type
            for feat in dataframe_features
        }
        for feature_fg in feature_group_features:
            name = util._autofix_feature_name(feature_fg.name)
            fg_type = feature_fg.type.lower().replace(" ", "")
            # check if feature exists dataframe
            if name in feature_df_dict:
                df_type = feature_df_dict[name].lower().replace(" ", "")
                # remove match from lookup table
                del feature_df_dict[name]

                # check if types match
                if fg_type != df_type:
                    # don't check structs for exact match
                    if fg_type.startswith("struct") and df_type.startswith("struct"):
                        continue

                    err += [
                        f"{name} (expected type: '{fg_type}', "
                        f"derived from input: '{df_type}') has the wrong type."
                    ]

            else:
                err += [
                    f"{name} (type: '{feature_fg.type}') is missing from "
                    f"input dataframe."
                ]

        # any features that are left in lookup table are superfluous
        for feature_df_name, feature_df_type in feature_df_dict.items():
            err += [
                f"{util._autofix_feature_name(feature_df_name)} (type: '{feature_df_type}') does not exist "
                f"in feature group."
            ]

        # raise exception if any errors were found.
        if len(err) > 0:
            raise FeatureStoreException(
                "Features are not compatible with Feature Group schema: "
                + "".join(["\n - " + e for e in err])
                + "\nNote that feature (or column) names are case insensitive and "
                "spaces are automatically replaced with underscores."
            )

    def _get_subject(self, feature_group):
        return self._kafka_api.get_subject(
            feature_group._feature_store_id,
            feature_group.get_fg_name(),
        )
