#
#   Copyright 2022 Logical Clocks AB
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

import contextlib
import datetime
import logging
import tempfile
import warnings
from typing import TYPE_CHECKING, Any, TypeVar

from hopsworks_common import client, constants
from hopsworks_common.client import exceptions
from hopsworks_common.client.exceptions import FeatureStoreException
from hopsworks_common.core import project_members_api
from hopsworks_common.core.constants import HAS_NUMPY
from hopsworks_common.util import _warn_without_failing
from hsfs import (
    engine,
    feature,
    feature_group,
    feature_view,
    training_dataset_feature,
    util,
)
from hsfs.constructor.filter import Filter, Logic
from hsfs.constructor.inference_spine import SPINE_DIR, InferenceSpine
from hsfs.constructor.query import Query
from hsfs.core import (
    feature_store_api,
    feature_view_api,
    keywords_api,
    query_constructor_api,
    statistics_engine,
    tags_api,
    training_dataset_engine,
    training_snapshot,
    transformation_execution_dag,
    transformation_function_engine,
)
from hsfs.core.feature_logging import (
    LOG_MATERIALIZATION_INTERVALS,
    FeatureLogging,
    _materialization_cron,
    _transport,
)
from hsfs.engine import _pandas_export
from hsfs.training_dataset_split import TrainingDatasetSplit


if HAS_NUMPY:
    import numpy as np

if TYPE_CHECKING:
    import pandas as pd
    import polars as pl
    from hsfs.constructor.join import Join
    from hsfs.constructor.lookback import Lookback
    from hsfs.core import explicit_provenance
    from hsfs.core.feature_logging import LoggingMetaData
    from hsfs.feature_logger import FeatureLogger

_logger = logging.getLogger(__name__)


def _event_time_log_component(fv, event_time):
    """The event time log component, or an empty one when the root feature group has no event time.

    Without this the logging dataframe gets a column named `None`, or the
    lookup-time metadata is matched against zero column names and rejected.
    """
    name = fv._root_feature_group_event_time_column_name
    if not name:
        return None, [], constants.FEATURE_LOGGING.EVENT_TIME
    return event_time, [name], constants.FEATURE_LOGGING.EVENT_TIME


class FeatureViewEngine:
    ENTITY_TYPE = "featureview"
    _TRAINING_DATA_API_PATH = "trainingdatasets"
    _OVERWRITE = "overwrite"
    _APPEND = "append"

    def __init__(self, feature_store_id):
        self._feature_store_id = feature_store_id

        self._feature_view_api = feature_view_api.FeatureViewApi(feature_store_id)
        self._tags_api = tags_api.TagsApi(feature_store_id, self.ENTITY_TYPE)
        self._keywords_api = keywords_api.KeywordsApi(
            feature_store_id, self.ENTITY_TYPE
        )
        self._statistics_engine = statistics_engine.StatisticsEngine(
            feature_store_id, self._TRAINING_DATA_API_PATH
        )
        self._training_dataset_engine = training_dataset_engine.TrainingDatasetEngine(
            feature_store_id
        )
        self._transformation_function_engine = (
            transformation_function_engine.TransformationFunctionEngine(
                feature_store_id
            )
        )
        self._query_constructor_api = query_constructor_api.QueryConstructorApi()

    @staticmethod
    def _normalize_extra_filter(extra_filter):
        """Validate and normalize an `extra_filter` value before sending it.

        Accepts `None`, a `Filter`, or a `Logic`. A raw `Filter` is wrapped
        in `Logic._Single` so the wire shape is always a `FilterLogicDTO`,
        matching what the backend expects. Anything else raises `TypeError`
        with a clear message rather than failing later at JSON serialization.
        """
        from hsfs.constructor.filter import Filter, Logic

        if extra_filter is None:
            return None
        if isinstance(extra_filter, Filter):
            return Logic._Single(left_f=extra_filter)
        if isinstance(extra_filter, Logic):
            return extra_filter
        raise TypeError(
            "extra_filter must be a Filter, Logic, or None; "
            f"got {type(extra_filter).__name__}."
        )

    def _save(
        self, feature_view_obj: feature_view.FeatureView
    ) -> feature_view.FeatureView:
        """Save a feature view to the backend.

        Parameters:
            feature_view_obj: The feature view object to be saved.

        Returns:
            Updated feature view that has the ID used to save in the backend.
        """
        if feature_view_obj.query.is_time_travel():
            warnings.warn(
                "`as_of` argument in the `Query` will be ignored because"
                " feature view does not support time travel query.",
                stacklevel=1,
            )

        # Build feature lookup cache once to avoid rebuilding it for every column.
        # Only build the cache when there are labels or helper columns to resolve.
        feature_lookup_cache = None
        if (
            feature_view_obj.labels
            or feature_view_obj.inference_helper_columns
            or feature_view_obj.training_helper_columns
        ):
            feature_lookup_cache = feature_view_obj.query._build_feature_lookup()

        if feature_view_obj.labels:
            for label_name in feature_view_obj.labels:
                (
                    feature,
                    prefix,
                    featuregroup,
                ) = Query._resolve_feature_from_lookup(label_name, feature_lookup_cache)
                feature_view_obj._features.append(
                    training_dataset_feature.TrainingDatasetFeature(
                        name=feature.name,
                        label=True,
                        featuregroup=featuregroup,
                    )
                )
        if feature_view_obj.inference_helper_columns:
            for helper_column_name in feature_view_obj.inference_helper_columns:
                (
                    feature,
                    prefix,
                    featuregroup,
                ) = Query._resolve_feature_from_lookup(
                    helper_column_name, feature_lookup_cache
                )
                feature_view_obj._features.append(
                    training_dataset_feature.TrainingDatasetFeature(
                        name=feature.name,
                        inference_helper_column=True,
                        featuregroup=featuregroup,
                    )
                )

        if feature_view_obj.training_helper_columns:
            for helper_column_name in feature_view_obj.training_helper_columns:
                (
                    feature,
                    prefix,
                    featuregroup,
                ) = Query._resolve_feature_from_lookup(
                    helper_column_name, feature_lookup_cache
                )
                feature_view_obj._features.append(
                    training_dataset_feature.TrainingDatasetFeature(
                        name=feature.name,
                        training_helper_column=True,
                        featuregroup=featuregroup,
                    )
                )

        offline_only_grains = feature_view_obj._offline_only_partition_features()
        if offline_only_grains and feature_view_obj._has_online_feature_group():
            warnings.warn(
                "This feature view selects partitioned_by grain column(s) "
                f"{offline_only_grains} that are derived from event_time and stored "
                "only offline (online_partition_columns is disabled on their feature "
                "group). The online serving APIs (get_feature_vector / "
                "get_feature_vectors) cannot return these columns and will raise if "
                "called. The offline APIs (get_batch_data / training data) return "
                "them normally.",
                stacklevel=1,
            )

        updated_fv = self._feature_view_api._post(feature_view_obj)
        print(
            "Feature view created successfully, explore it at \n"
            + self._get_feature_view_url(updated_fv)
        )
        return updated_fv

    def _update(
        self, feature_view_obj: feature_view.FeatureView
    ) -> feature_view.FeatureView:
        """Update the feature view object saved in the backend.

        Parameters:
            feature_view_obj: The feature view object to be saved.

        Returns:
            Updated feature view that has the ID used to save in the backend.
        """
        self._feature_view_api._update(feature_view_obj)
        return feature_view_obj

    def _get(
        self, name: str, version: int | None = None
    ) -> feature_view.FeatureView | list[feature_view.FeatureView]:
        """Get a feature view from the backend using name or using name and version.

        If version is not provided then a List of feature views containing all of its versions is returned.

        Parameters:
            name: Name of feature view.
            version: Version of the feature view.

        Returns:
            If version is provided, the feature view with the specified name and version is returned.
            Otherwise, a list that contains all version of the feature view is returned.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            ValueError: If the feature group associated with the feature view cannot be found.
        """
        if version:
            fv = self._feature_view_api._get_by_name_version(name, version)
        else:
            fv = self._feature_view_api._get_by_name(name)
        return fv

    def _delete(self, name: str, version: int | None = None, force: bool = False):
        if version:
            return self._feature_view_api._delete_by_name_version(name, version, force)
        return self._feature_view_api._delete_by_name(name, force)

    def _get_training_dataset_schema(
        self,
        feature_view: feature_view.FeatureView,
        training_dataset_version: int | None = None,
    ) -> list[training_dataset_feature.TrainingDatasetFeature]:
        """Function that returns the schema of the training dataset generated using the feature view.

        Parameters:
            feature_view: The feature view for which the schema is to be generated.
            training_dataset_version:
                Specifies the version of the training dataset for which the schema should be generated.
                By default, this is set to `None`.
                However, if the `one_hot_encoder` transformation function is used, the training dataset version must be provided.
                This is because the schema will then depend on the statistics of the training data used.

        Returns:
            List of training dataset features objects.
        """
        if training_dataset_version:
            self._get_training_dataset_metadata(feature_view, training_dataset_version)
        return self._training_schema_for_version(feature_view, training_dataset_version)

    def _training_schema_for_version(
        self, feature_view, training_dataset_version, fitted=False
    ):
        """Compute the output schema after the caller has resolved the training dataset.

        With `fitted`, the feature view's transformation functions already hold the statistics the data was transformed with, and the stored ones are not read.
        """
        if not feature_view.transformation_functions:
            # Return the features in the feature view if the no transformation functions in the feature view.
            return feature_view.features
        transformed_features = []
        transformed_labels = []
        dropped_features = set()

        # Statistics only required for computing schema if one-hot-encoder in the transformation functions
        statistics_required = feature_view._schema_requires_training_statistics()

        if statistics_required and not fitted:
            if not training_dataset_version:
                raise FeatureStoreException(
                    "The feature view includes the one_hot_encoder transformation function. As a result, the schema of the generated training dataset depends on its statistics. Please specify the version of the training dataset for which the schema should be generated."
                )

            # Get transformation functions with correct statistics based on training dataset version.
            transformation_functions = self._transformation_function_engine._get_ready_to_use_transformation_fns(
                feature_view=feature_view,
                training_dataset_version=training_dataset_version,
            )
        else:
            transformation_functions = feature_view.transformation_functions

        # Getting all dropped features
        for tf in transformation_functions:
            if tf.hopsworks_udf.dropped_features:
                dropped_features.update(tf.hopsworks_udf.dropped_features)

        # Creating list of features not dropped after transformations
        transformed_features = [
            feature
            for feature in feature_view.features
            if feature.name not in dropped_features and not feature.label
        ]

        # Creating list of labels not dropped after transformations
        transformed_labels = [
            feature
            for feature in feature_view.features
            if feature.name not in dropped_features and feature.label
        ]

        for tf in transformation_functions:
            # create transformed labels if a transformation functions take a labels as input.
            if any(
                label in tf.hopsworks_udf.transformation_features
                for label in feature_view.labels
            ):
                transformed_labels.extend(
                    [
                        training_dataset_feature.TrainingDatasetFeature(
                            name=transformed_label_name,
                            type=output_type,
                            label=True,
                        )
                        for transformed_label_name, output_type in zip(
                            tf.output_column_names,
                            tf.hopsworks_udf.return_types,
                            strict=False,
                        )
                    ]
                )
            # create transformed features if a transformation functions take a no labels as input.
            else:
                transformed_features.extend(
                    [
                        training_dataset_feature.TrainingDatasetFeature(
                            name=transformed_feature_name,
                            type=output_type,
                            label=False,
                        )
                        for transformed_feature_name, output_type in zip(
                            tf.output_column_names,
                            tf.hopsworks_udf.return_types,
                            strict=False,
                        )
                    ]
                )

        return transformed_features + transformed_labels

    def _get_batch_query(
        self,
        feature_view_obj,
        start_time,
        end_time,
        with_label=False,
        primary_keys=False,
        event_time=False,
        inference_helper_columns=False,
        training_helper_columns=False,
        training_dataset_version=None,
        spine=None,
        extra_filter=None,
        lookback=None,
        inference_spine=None,
        training_data=False,
    ):
        extra_filter = self._normalize_extra_filter(extra_filter)

        if inference_spine is not None:
            # The spine is the population: its rows are exactly the ones to return, and it
            # carries its own upper bound. An event-time window on top of that would filter the
            # anchor itself and drop rows the caller asked for, which is why the backend refuses
            # a filter on a column the spine supplies. A lookback is different: it bounds which
            # rows of each feature group are candidates, never which spine rows come back, so
            # it rides along and is what keeps a large feature group's scan bounded.
            start_time = None
            end_time = None

        try:
            query = self._feature_view_api._get_batch_query(
                feature_view_obj.name,
                feature_view_obj.version,
                util._convert_event_time_to_timestamp(start_time),
                util._convert_event_time_to_timestamp(end_time),
                training_dataset_version=training_dataset_version,
                is_python_engine=engine._get_type() == "python",
                with_label=with_label,
                primary_keys=primary_keys,
                event_time=event_time,
                inference_helper_columns=inference_helper_columns,
                training_helper_columns=training_helper_columns,
                extra_filter=extra_filter,
                training_data=training_data,
            )
            # Attach the lookback config to the Query so it rides on the wire as
            # `QueryDTO.lookback` (top-level). The backend resolves it against the
            # query tree in `QueryController.resolveLookbacks`.
            if lookback is not None:
                query.lookback = lookback
            if inference_spine is not None:
                query.inference_spine = inference_spine
            # verify whatever is passed 1. spine group with dataframe contained, or 2. dataframe
            # the schema has to be consistent

            # allow passing new spine group or dataframe
            if isinstance(spine, feature_group.SpineGroup):
                # schema of original fg on left side needs to be consistent with schema contained in the
                # spine group to overwrite the feature group
                dataframe_features = engine._get_instance()._parse_schema_feature_group(
                    spine.dataframe
                )
                spine._feature_group_engine._verify_schema_compatibility(
                    query._left_feature_group.columns, dataframe_features
                )
                query._left_feature_group = spine
            elif isinstance(query._left_feature_group, feature_group.SpineGroup):
                if spine is None:
                    raise FeatureStoreException(
                        "Feature View was created with a spine group, setting the `spine` argument is mandatory."
                    )
                # the dataframe setter will verify the schema of the dataframe
                query._left_feature_group.dataframe = spine
            return query
        except exceptions.RestAPIError as e:
            if e.response.json().get("errorCode", "") == 270172:
                raise ValueError(
                    "Cannot generate dataset(s) from the given start/end time because"
                    " event time column is not available in the left feature groups."
                    " A start/end time should not be provided as parameters."
                ) from e
            raise e

    def _get_batch_query_string(
        self,
        feature_view_obj,
        start_time,
        end_time,
        training_dataset_version=None,
        extra_filter=None,
        lookback: Lookback | None = None,
    ):
        extra_filter = self._normalize_extra_filter(extra_filter)

        try:
            query_obj = self._feature_view_api._get_batch_query(
                feature_view_obj.name,
                feature_view_obj.version,
                util._convert_event_time_to_timestamp(start_time),
                util._convert_event_time_to_timestamp(end_time),
                training_dataset_version=training_dataset_version,
                is_python_engine=engine._get_type() == "python",
                extra_filter=extra_filter,
            )
        except exceptions.RestAPIError as e:
            if e.response.json().get("errorCode", "") == 270172:
                raise ValueError(
                    "Cannot generate a query from the given start/end time because"
                    " event time column is not available in the left feature groups."
                    " A start/end time should not be provided as parameters."
                ) from e
            raise e

        if lookback is not None:
            query_obj.lookback = lookback

        fs_query = self._query_constructor_api._construct_query(query_obj)
        if fs_query.pit_query is not None:
            return fs_query.pit_query
        return fs_query.query

    def _create_training_dataset(
        self,
        feature_view_obj,
        training_dataset_obj,
        user_write_options,
        spine=None,
        primary_keys=True,
        event_time=True,
        training_helper_columns=True,
        transformation_context: dict[str, Any] = None,
        lookback: Lookback | None = None,
        spine_df=None,
    ):
        # Build the lookback list (one entry per FG in the Query tree) from
        # the feature view's query. The backend's POST /trainingdatasets
        # handler reconstructs the query from the persisted FeatureView and
        # Attach the lookback config to the training dataset so it rides on the
        # wire as `TrainingDatasetDTO.lookback` (top-level). The backend resolves
        # it against the reconstructed query tree in
        # `QueryController.resolveLookbacks`, the shared walker used by the
        # batch-data path.
        if lookback is not None:
            training_dataset_obj._lookback = lookback
        # Recorded with the dataset, since the frame itself is not: it is what lets a later read
        # or recreate without the frame be refused rather than answered from other rows.
        training_dataset_obj.spine_anchored = spine_df is not None
        self._set_event_time(feature_view_obj, training_dataset_obj)
        updated_instance = self._create_training_data_metadata(
            feature_view_obj, training_dataset_obj
        )
        td_job = self._compute_training_dataset(
            feature_view_obj,
            user_write_options,
            training_dataset_obj=training_dataset_obj,
            spine=spine,
            primary_keys=primary_keys,
            event_time=event_time,
            training_helper_columns=training_helper_columns,
            transformation_context=transformation_context,
            spine_df=spine_df,
            new_version=True,
        )
        return updated_instance, td_job

    def _check_spine_matches(self, training_dataset_obj, inference_spine):
        """Refuse a read or recreate whose population differs from the one the version was built from.

        The spine rows are not recorded with a training dataset, only that there were some. Without
        this, version N built from a caller's frame quietly answers from the root feature group's
        history the moment the frame is not passed again, and a version built from history is
        quietly rebuilt on someone's frame under the same number.
        """
        anchored = bool(getattr(training_dataset_obj, "spine_anchored", False))
        if anchored and inference_spine is None:
            raise FeatureStoreException(
                f"Training dataset version {training_dataset_obj.version} was built from a"
                " `spine_df`, which is not recorded with it. Pass the same `spine_df` again to"
                " read or recreate it."
            )
        if not anchored and inference_spine is not None:
            raise FeatureStoreException(
                f"Training dataset version {training_dataset_obj.version} was built from the"
                " feature view's own rows, not from a `spine_df`. Create a new version to train"
                " on a frame of your own."
            )

    def _training_spine(self, feature_view_obj, spine_df, spine):
        """Build the spine a training-data call is anchored on, or None when it is not one.

        Training data is built from a labels frame, so columns the view does not define are
        carried through to the output rather than refused; `get_batch_data` stays strict because
        inference has no labels and an unrecognised column there is a mistake.

        The frame supplies the times itself, one per row under the event time column. There is no
        cross product with a set of prediction times: a training row is one entity at one moment,
        not an entity scored repeatedly.
        """
        if spine_df is None:
            return None
        if spine is not None:
            raise FeatureStoreException(
                "`spine` replaces a SpineGroup the feature view was created with, while"
                " `spine_df` re-anchors the query on rows you supply. Pass one or the other."
            )
        return InferenceSpine(feature_view_obj, spine_df, allow_passthrough=True)

    def _get_training_data(
        self,
        feature_view_obj: feature_view.FeatureView,
        read_options=None,
        splits=None,
        training_dataset_obj=None,
        training_dataset_version=None,
        spine=None,
        primary_keys=False,
        event_time=False,
        training_helper_columns=False,
        dataframe_type="default",
        transformation_context: dict[str, Any] = None,
        n_processes: int | None = None,
        spine_df=None,
        selected_split=None,
    ):
        # check if provided td version has already existed.
        if training_dataset_version:
            td_updated = self._get_training_dataset_metadata(
                feature_view_obj, training_dataset_version
            )
        else:
            self._set_event_time(feature_view_obj, training_dataset_obj)
            # Recorded here as well as on the materialised path: an in-memory version built from
            # a frame is a version whose population is not reproducible from its metadata either,
            # and reading it back by version has to be refused rather than answered from the
            # feature view's own rows.
            training_dataset_obj.spine_anchored = spine_df is not None
            td_updated = self._create_training_data_metadata(
                feature_view_obj, training_dataset_obj
            )
        # check splits
        if splits is None:
            splits = []
        stored_splits = td_updated.splits
        if selected_split is not None:
            stored_splits = [
                part for part in stored_splits if part.name == selected_split
            ]
            if not stored_splits:
                raise ValueError(
                    f"Training dataset version {td_updated.version} has no {selected_split!r} split."
                )
            splits = [selected_split]
        elif len(splits) != len(stored_splits):
            if len(td_updated.splits) == 0:
                method_name = "get_training_data"
            elif len(td_updated.splits) == 2:
                method_name = "get_train_test_split"
            elif len(td_updated.splits) == 3:
                method_name = "get_train_validation_test_split"
            raise ValueError(
                f"Incorrect `get` method is used. Use `feature_view.{method_name}` instead."
            )

        read_options = engine._get_instance()._read_options(
            td_updated.data_format, read_options
        )

        if td_updated.training_dataset_type != td_updated.IN_MEMORY:
            split_df = self._read_from_storage_connector(
                td_updated,
                stored_splits,
                read_options,
                with_primary_keys=primary_keys,
                # at this stage training dataset was already written and if there was any name clash it should have
                # already failed in creation phase, so we don't need to check it here. This is to make
                # sure that both it is backwards compatible and also to drop columns if user set
                # primary_keys and event_times to True on creation stage.
                primary_keys=self._get_primary_keys_from_query(
                    feature_view_obj.query, False
                ),
                with_event_time=event_time,
                event_time=self._get_eventtimes_from_query(
                    feature_view_obj.query, False
                ),
                with_training_helper_columns=training_helper_columns,
                training_helper_columns=feature_view_obj.training_helper_columns,
                feature_view_features=[
                    feature.name for feature in feature_view_obj.features
                ],
                # forcing dataframe type to default here since dataframe operations are required for training data split.
                dataframe_type="default"
                if dataframe_type.lower() in ["numpy", "python"]
                else dataframe_type,  # forcing dataframe type to default here since dataframe operations are required for training data split.
            )
        else:
            self._check_feature_group_accessibility(feature_view_obj)
            # In-memory training-data fetches go through _get_batch_query, which
            # attaches Lookback to the Query so the backend's lookback resolver
            # picks it up. The lookback rides on the persisted training dataset
            # and comes back with `td_updated` regardless of whether we just
            # created it or fetched an existing version.
            query_spine = self._training_spine(feature_view_obj, spine_df, spine)
            if training_dataset_version:
                self._check_spine_matches(td_updated, query_spine)
            query = self._get_batch_query(
                feature_view_obj,
                training_dataset_version=td_updated.version,
                start_time=td_updated.event_start_time,
                end_time=td_updated.event_end_time,
                with_label=True,
                inference_helper_columns=False,
                primary_keys=primary_keys,
                event_time=event_time,
                training_helper_columns=training_helper_columns,
                spine=spine,
                lookback=td_updated._lookback,
                inference_spine=query_spine,
                training_data=True,
            )
            with (
                contextlib.ExitStack() as stack,
                self._recreating(
                    feature_view_obj,
                    td_updated.version,
                    new_version=not training_dataset_version,
                ),
            ):
                if query_spine is not None:
                    stack.enter_context(self._staged_spine(query_spine))
                split_df = engine._get_instance()._get_training_data(
                    td_updated,
                    feature_view_obj,
                    query,
                    read_options,
                    dataframe_type,
                    training_dataset_version,
                    transformation_context=transformation_context,
                    n_processes=n_processes,
                )
            if training_dataset_version:
                self._compute_read_statistics(feature_view_obj, td_updated, split_df)
            else:
                self._compute_training_dataset_statistics(
                    feature_view_obj, td_updated, split_df
                )

        # Set training dataset schema after training dataset has been generated
        # The stored statistics can differ from the ones an in-memory read just fitted, when the
        # caller's role may not save them.
        td_updated.schema = self._training_schema_for_version(
            feature_view_obj,
            td_updated.version,
            fitted=td_updated.training_dataset_type == td_updated.IN_MEMORY,
        )
        parquet_read = _pandas_export._enabled.get()
        if parquet_read is not None:
            parquet_read.training_schema = td_updated.schema

        # Updating labels based if transformation functions are attached to the feature view.
        labels = (
            [feature.name for feature in td_updated.schema if feature.label]
            if feature_view_obj.transformation_functions
            else feature_view_obj.labels
        )

        # split df into features and labels df
        if td_updated.splits:
            for split_name in splits:
                split_df[split_name] = engine._get_instance()._split_labels(
                    split_df[split_name], labels, dataframe_type
                )
            if selected_split is not None:
                return td_updated, split_df[selected_split]
            feature_dfs = []
            label_dfs = []
            for split in splits:
                feature_dfs.append(split_df[split][0])
                label_dfs.append(split_df[split][1])
            return td_updated, feature_dfs + label_dfs
        split_df = engine._get_instance()._split_labels(
            split_df, labels, dataframe_type
        )
        return td_updated, split_df

    def _set_event_time(self, feature_view_obj, training_dataset_obj):
        event_time = feature_view_obj.query._left_feature_group.event_time
        if event_time:
            if training_dataset_obj.splits:
                for split in training_dataset_obj.splits:
                    if (
                        split.split_type == TrainingDatasetSplit.TIME_SERIES_SPLIT
                        and split.name == TrainingDatasetSplit.TRAIN
                        and not split.start_time
                    ):
                        split.start_time = self._get_start_time()
                    if (
                        split.split_type == TrainingDatasetSplit.TIME_SERIES_SPLIT
                        and split.name == TrainingDatasetSplit.TEST
                        and not split.end_time
                    ):
                        split.end_time = self._get_end_time()
            else:
                if not training_dataset_obj.event_start_time:
                    training_dataset_obj.event_start_time = self._get_start_time()
                if not training_dataset_obj.event_end_time:
                    training_dataset_obj.event_end_time = self._get_end_time()

    def _get_start_time(self):
        # minimum start time is 1 second
        return 1000

    def _get_end_time(self):
        # end time is current time
        return int(float(datetime.datetime.now().timestamp()) * 1000)

    def _recreate_training_dataset(
        self,
        feature_view_obj,
        training_dataset_version,
        statistics_config,
        user_write_options,
        spine=None,
        spine_df=None,
        transformation_context: dict[str, Any] = None,
    ):
        training_dataset_obj = self._get_training_dataset_metadata(
            feature_view_obj, training_dataset_version
        )

        if statistics_config is not None:
            # update statistics config if provided. This is currently the only way to update TD statistics config.
            # recreating a training dataset may result in different statistics if the FGs data in the FV query have been update.
            training_dataset_obj.statistics_config = statistics_config
            training_dataset_obj.update_statistics_config()

        self._check_spine_matches(
            training_dataset_obj,
            self._training_spine(feature_view_obj, spine_df, spine),
        )
        td_job = self._compute_training_dataset(
            feature_view_obj,
            user_write_options,
            training_dataset_obj=training_dataset_obj,
            spine=spine,
            spine_df=spine_df,
            transformation_context=transformation_context,
        )
        # Set training dataset schema after training dataset has been generated
        training_dataset_obj.schema = self._get_training_dataset_schema(
            feature_view=feature_view_obj,
            training_dataset_version=training_dataset_obj.version,
        )
        return training_dataset_obj, td_job

    def _read_from_storage_connector(
        self,
        training_data_obj,
        splits,
        read_options,
        with_primary_keys,
        primary_keys,
        with_event_time,
        event_time,
        with_training_helper_columns,
        training_helper_columns,
        feature_view_features,
        dataframe_type,
    ):
        if splits:
            result = {}
            for split in splits:
                path = training_data_obj.location + "/" + str(split.name)
                result[split.name] = self._read_dir_from_storage_connector(
                    training_data_obj,
                    path,
                    read_options,
                    with_primary_keys,
                    primary_keys,
                    with_event_time,
                    event_time,
                    with_training_helper_columns,
                    training_helper_columns,
                    feature_view_features,
                    dataframe_type,
                )
            return result
        path = training_data_obj.location + "/" + training_data_obj.name
        return self._read_dir_from_storage_connector(
            training_data_obj,
            path,
            read_options,
            with_primary_keys,
            primary_keys,
            with_event_time,
            event_time,
            with_training_helper_columns,
            training_helper_columns,
            feature_view_features,
            dataframe_type,
        )

    def _cast_columns(self, data_format, df, schema):
        if data_format == "csv" or data_format == "tsv":
            if not schema:
                raise FeatureStoreException("Reading csv, tsv requires a schema.")
            return engine._get_instance()._cast_columns(df, schema)
        return df

    def _read_dir_from_storage_connector(
        self,
        training_data_obj,
        path,
        read_options,
        with_primary_keys,
        primary_keys,
        with_event_time,
        event_time,
        with_training_helper_columns,
        training_helper_columns,
        feature_view_features,
        dataframe_type,
    ):
        try:
            df = training_data_obj.data_source.storage_connector.read(
                # always read from materialized dataset, not query object
                query=None,
                data_format=training_data_obj.data_format,
                options=read_options,
                path=path,
                dataframe_type=dataframe_type,
            )

            df = self._drop_helper_columns(
                df,
                feature_view_features,
                with_primary_keys,
                primary_keys,
                False,
                dataframe_type,
            )
            df = self._drop_helper_columns(
                df,
                feature_view_features,
                with_event_time,
                event_time,
                False,
                dataframe_type,
            )
            return self._drop_helper_columns(
                df,
                feature_view_features,
                with_training_helper_columns,
                training_helper_columns,
                True,
                dataframe_type,
            )

        except Exception as e:
            if isinstance(e, FileNotFoundError):
                raise FileNotFoundError(
                    f"Failed to read dataset from {path}."
                    " Check if path exists or recreate a training dataset."
                ) from e
            raise e

    def _drop_helper_columns(
        self,
        df,
        feature_view_features,
        with_columns,
        columns,
        training_helper,
        dataframe_type,
    ):
        if not with_columns:
            if (
                engine._get_type().startswith("spark")
                and dataframe_type.lower() == "spark"
            ):
                existing_cols = [field.name for field in df.schema.fields]
            else:
                existing_cols = df.columns
            # primary keys and event time are dropped only if they are in the query
            drop_cols = list(set(existing_cols).intersection(columns))
            # training helper is always in the query
            if not training_helper:
                drop_cols = list(set(drop_cols).difference(feature_view_features))
            if drop_cols:
                df = engine._get_instance()._drop_columns(df, drop_cols)
        return df

    # This method is used by hsfs_utils to launch a job for python client
    def _compute_training_dataset(
        self,
        feature_view_obj,
        user_write_options,
        training_dataset_obj=None,
        training_dataset_version=None,
        spine=None,
        primary_keys=False,
        event_time=False,
        training_helper_columns=False,
        transformation_context: dict[str, Any] = None,
        spine_df=None,
        new_version=False,
    ):
        if training_dataset_obj:
            pass
        elif training_dataset_version:
            training_dataset_obj = self._get_training_dataset_metadata(
                feature_view_obj, training_dataset_version
            )
        else:
            raise ValueError("No training dataset object or version is provided")

        # The materialization Spark job runs the PIT query off the batch query
        # this method builds, so any lookback set on the TD must ride along.
        # `_create_training_dataset` puts the user-supplied Lookback on
        # `training_dataset_obj._lookback` before calling this helper.
        materialisation_spine = self._training_spine(feature_view_obj, spine_df, spine)
        if training_dataset_obj.spine_anchored and materialisation_spine is None:
            # The one-directional form of _check_spine_matches: a fresh version created without a
            # frame reaches here through _create_training_dataset with the flag off, so only the
            # case where the recorded population is missing is refused.
            raise FeatureStoreException(
                f"Training dataset version {training_dataset_obj.version} was built from a"
                " `spine_df`, which is not recorded with it. Pass the same `spine_df` again to"
                " materialise it."
            )
        batch_query = self._get_batch_query(
            feature_view_obj,
            training_dataset_obj.event_start_time,
            training_dataset_obj.event_end_time,
            with_label=True,
            primary_keys=primary_keys,
            event_time=event_time,
            inference_helper_columns=False,
            training_helper_columns=training_helper_columns,
            training_dataset_version=training_dataset_obj.version,
            spine=spine,
            lookback=getattr(training_dataset_obj, "_lookback", None),
            inference_spine=materialisation_spine,
            training_data=True,
        )

        # for spark job
        user_write_options["training_helper_columns"] = training_helper_columns
        user_write_options["primary_keys"] = primary_keys
        user_write_options["event_time"] = event_time

        with (
            contextlib.ExitStack() as stack,
            self._recreating(
                feature_view_obj, training_dataset_obj.version, new_version
            ),
        ):
            if materialisation_spine is not None:
                # The job reads the spine after this call returns, so the file outlives the
                # request and the backend sweeper reclaims it rather than this finally block.
                stack.enter_context(
                    self._staged_spine(materialisation_spine, keep_file=True)
                )
            td_job = engine._get_instance()._write_training_dataset(
                training_dataset_obj,
                batch_query,
                user_write_options,
                self._OVERWRITE,
                feature_view_obj=feature_view_obj,
                transformation_context=transformation_context,
            )

        # Set training dataset schema after training dataset has been generated
        training_dataset_obj.schema = self._get_training_dataset_schema(
            feature_view=feature_view_obj,
            training_dataset_version=training_dataset_obj.version,
        )

        if (
            engine._get_type().startswith("spark")
            and training_dataset_obj.statistics_config.enabled
        ):
            # The read-back exists only to feed statistics, so it is gated on the
            # same flag.
            # `_compute_training_dataset_statistics` checks `enabled` itself, but
            # checking only there meant `statistics_config=False` still re-read
            # every split of the freshly written dataset and then threw the
            # dataframes away, which on a large training dataset is the most
            # expensive step of creation.
            if training_dataset_obj.splits:
                td_df = {
                    split.name: self._training_dataset_engine._read(
                        training_dataset_obj, split.name, {}
                    )
                    for split in training_dataset_obj.splits
                }
            else:
                td_df = self._training_dataset_engine._read(
                    training_dataset_obj, None, {}
                )
            self._compute_training_dataset_statistics(
                feature_view_obj, training_dataset_obj, td_df
            )

        return td_job

    def _compute_training_dataset_statistics(
        self, feature_view_obj, training_dataset_obj, td_df
    ):
        if training_dataset_obj.statistics_config.enabled:
            if training_dataset_obj.splits:
                if not isinstance(td_df, dict):
                    raise ValueError(
                        "Provided dataframes should be in dict format "
                        "'split': dataframe"
                    )
                return self._statistics_engine._compute_and_save_split_statistics(
                    training_dataset_obj,
                    feature_dataframes=td_df,
                    feature_view_obj=feature_view_obj,
                )
            return self._statistics_engine._compute_and_save_statistics(
                training_dataset_obj,
                feature_dataframe=td_df,
                feature_view_obj=feature_view_obj,
            )
        return None

    def _compute_read_statistics(self, feature_view_obj, training_dataset_obj, td_df):
        """Compute and save the statistics of an existing in-memory training dataset version after reading it.

        When the caller's project role may not save statistics, warns and returns instead of raising, so the read still returns its data.
        An Observer, whose role never may, gets the warning without the statistics being computed.
        Every other error is raised.
        """
        if not training_dataset_obj.statistics_config.enabled:
            return
        message = statistics_engine._statistics_not_saved(training_dataset_obj.version)
        if project_members_api._my_team_role() == "Observer":
            statistics_engine._warn_role_may_not_save(message)
            return
        with statistics_engine._warn_if_role_may_not_save(message):
            self._compute_training_dataset_statistics(
                feature_view_obj, training_dataset_obj, td_df
            )

    def _get_training_dataset_metadata(
        self, feature_view_obj: feature_view.FeatureView, training_dataset_version
    ):
        return self._feature_view_api._get_training_dataset_by_version(
            feature_view_obj.name, feature_view_obj.version, training_dataset_version
        )

    def _get_training_datasets_metadata(
        self, feature_view_obj: feature_view.FeatureView
    ):
        tds = self._feature_view_api._get_training_datasets(
            feature_view_obj.name, feature_view_obj.version
        )
        # schema needs to be set for writing training data or feature serving
        for td in tds:
            td.schema = self._get_training_dataset_schema(feature_view_obj, td.version)
        return tds

    def _get_training_datasets(self, feature_view_obj):
        tds = self._get_training_datasets_metadata(feature_view_obj)
        # this is the only place we expose training dataset metadata
        # we return training dataset base classes with metadata only
        return [super(td.__class__, td) for td in tds]

    def _create_training_data_metadata(self, feature_view_obj, training_dataset_obj):
        created = self._feature_view_api._create_training_dataset(
            feature_view_obj.name, feature_view_obj.version, training_dataset_obj
        )
        if created.reproducible is False:
            warnings.warn(
                f"Training dataset version {created.version} cannot be re-created exactly: "
                + " ".join(created.not_reproducible_reasons or []),
                stacklevel=3,
            )
        return created

    @staticmethod
    @contextlib.contextmanager
    def _recreating(feature_view_obj, training_dataset_version, new_version=False):
        """Report a removed snapshot as the training dataset version it stops from being re-created, or created when `new_version`."""
        try:
            yield
        except training_snapshot.MissingSnapshotError as e:
            raise training_snapshot._for_training_dataset(
                e, feature_view_obj, training_dataset_version, new_version
            ) from e

    def _delete_training_data(self, feature_view_obj, training_data_version=None):
        if training_data_version:
            self._feature_view_api._delete_training_data_version(
                feature_view_obj.name, feature_view_obj.version, training_data_version
            )
        else:
            self._feature_view_api._delete_training_data(
                feature_view_obj.name, feature_view_obj.version
            )

    def _delete_training_dataset_only(
        self, feature_view_obj, training_data_version=None
    ):
        if training_data_version:
            self._feature_view_api._delete_training_dataset_only_version(
                feature_view_obj.name, feature_view_obj.version, training_data_version
            )
        else:
            self._feature_view_api._delete_training_dataset_only(
                feature_view_obj.name, feature_view_obj.version
            )

    def _apply_transformations(
        self,
        execution_graph: transformation_execution_dag.TransformationExecutionDAG,
        data: pd.DataFrame | pl.DataFrame | list[dict[str, Any]],
        online: bool | None = None,
        transformation_context: dict[str, Any] | list[dict[str, Any]] = None,
        request_parameters: dict[str, Any] | list[dict[str, Any]] = None,
        n_processes: int | None = None,
    ) -> list[dict[str, Any]] | pd.DataFrame | pl.DataFrame:
        """Apply transformation functions to the passed dataframe or list of dictionaries.

        Parameters:
            execution_graph: The transformation DAG containing transformation functions with dependency tracking.
            data: The dataframe or list of dictionaries to apply the transformations to.
            online: Apply the transformations for online or offline usecase.
                This parameter is applicable when a transformation function is defined using the `default` execution mode.
            transformation_context: Transformation context to be used when applying the transformations.
            request_parameters: Request parameters to be used when applying the transformations.
            n_processes: Number of worker processes for executing transformation functions.
                Defaults to `1` (sequential execution); a value above the DAG's maximum parallelism is capped, with a warning.
                In the Spark engine the transformations are pushed down to Spark and this parameter is ignored.

        Returns:
            The updated dataframe or list of dictionaries with the transformations applied.
        """
        try:
            df = transformation_function_engine.TransformationFunctionEngine._apply_transformation_functions(
                execution_graph=execution_graph,
                data=data,
                online=online,
                transformation_context=transformation_context,
                request_parameters=request_parameters,
                n_processes=n_processes,
            )
        except exceptions.TransformationFunctionException as e:
            raise FeatureStoreException(
                f"The following feature(s): {e.missing_features}, specified in the {e.transformation_type} transformation function '{e.transformation_function_name}' are not present in the dataframe."
                " Please verify that the correct feature names are used in the transformation function and that these features exist in the dataframe."
            ) from e
        return df

    def _get_batch_data(
        self,
        feature_view_obj,
        start_time,
        end_time,
        training_dataset_version,
        execution_graph: transformation_execution_dag.TransformationExecutionDAG | None,
        read_options=None,
        spine=None,
        primary_keys=False,
        event_time=False,
        inference_helper_columns=False,
        dataframe_type="default",
        transformed=True,
        transformation_context: dict[str, Any] = None,
        logging_data: bool = False,
        extra_filter=None,
        lookback=None,
        n_processes: int | None = None,
        spine_df=None,
    ):
        self._check_feature_group_accessibility(feature_view_obj)

        inference_spine = None
        if spine_df is not None:
            if start_time is not None or end_time is not None:
                raise FeatureStoreException(
                    "`start_time`/`end_time` cannot be combined with `spine_df`: the"
                    " spine carries a prediction time per row and defines the time axis."
                )
            if spine is not None:
                raise FeatureStoreException(
                    "`spine` replaces a SpineGroup the feature view was created with, while"
                    " `spine_df` re-anchors the query. Pass one or the other."
                )
            inference_spine = InferenceSpine(feature_view_obj, spine_df)
            # Without the keys and the prediction time the frame says nothing about which row is
            # which entity or day, so they default on. An explicit False still wins.
            if primary_keys is None:
                primary_keys = True
            if event_time is None:
                event_time = True
        primary_keys = bool(primary_keys)
        event_time = bool(event_time)

        # check if primary_keys/event_time are ambiguous
        if primary_keys:
            self._get_primary_keys_from_query(feature_view_obj.query)
        if event_time:
            self._get_eventtimes_from_query(feature_view_obj.query)

        # Fetch batch data with primary key, event time and inference helper columns if logging metadata is required.
        # Columns fetched to create logging metadata is implicitly removed in the client before returning to the user.
        batch_query = self._get_batch_query(
            feature_view_obj,
            start_time,
            end_time,
            with_label=False,
            primary_keys=primary_keys or logging_data,
            event_time=event_time or logging_data,
            inference_helper_columns=inference_helper_columns
            or not transformed
            or logging_data,
            training_helper_columns=False,
            training_dataset_version=training_dataset_version,
            spine=spine,
            extra_filter=extra_filter,
            lookback=lookback,
            inference_spine=inference_spine,
        )
        if inference_spine is None:
            feature_dataframe = batch_query.read(
                read_options=read_options, dataframe_type=dataframe_type
            )
        else:
            feature_dataframe = self._read_with_spine(
                batch_query, inference_spine, read_options, dataframe_type
            )
        has_graph = execution_graph is not None and execution_graph.nodes
        if (has_graph and transformed) or logging_data:
            try:
                transformed_dataframe = transformation_function_engine.TransformationFunctionEngine._apply_transformation_functions(
                    execution_graph=execution_graph,
                    data=feature_dataframe,
                    online=False,
                    transformation_context=transformation_context,
                    n_processes=n_processes,
                )
            except exceptions.TransformationFunctionException as e:
                raise FeatureStoreException(
                    f"The following feature(s): {e.missing_features}, specified in the {e.transformation_type} transformation function '{e.transformation_function_name}' are not present in the dataframe."
                    " Please verify that the correct feature names are used in the transformation function and that these features exist in the dataframe."
                ) from e
        else:
            transformed_dataframe = None

        batch_dataframe = (
            transformed_dataframe if (has_graph and transformed) else feature_dataframe
        )

        if logging_data:
            batch_dataframe = engine._get_instance()._extract_logging_metadata(
                untransformed_features=feature_dataframe,
                transformed_features=transformed_dataframe,
                feature_view=feature_view_obj,
                transformed=transformed,
                inference_helpers=inference_helper_columns,
                event_time=event_time,
                primary_key=primary_keys,
            )

        return batch_dataframe

    @contextlib.contextmanager
    def _staged_spine(self, inference_spine, keep_file=False):
        """Put the spine where the executor that runs the query can reach it.

        The Hopsworks Query Service reads it from a Parquet file under the caller's own
        `Resources/.hopsworks_spine/`, so the backend can check the caller may read that file
        before it renders the path into SQL that runs as the superuser. Spark instead registers
        the rows as a session temporary view and needs no file.

        `keep_file` is for the materialisation methods, whose Spark job reads the spine long
        after this call has returned. Those files are left for the backend's sweeper rather than
        deleted here, because deleting them on the way out would race the job that needs them.
        """
        if engine._get_type() != "python":
            try:
                yield
            finally:
                # The view's name is unique per read, so leaving it registered would add one view
                # and one cached plan to the session every time. Dropping it afterwards is safe:
                # Spark resolves the view when it analyses the statement, so the dataframe it
                # returned carries that plan rather than the catalog name.
                engine._get_instance()._drop_spine_temporary_view(
                    inference_spine.table_name
                )
            return

        from hopsworks_common.core.dataset_api import DatasetApi

        dataset_api = DatasetApi()
        with tempfile.TemporaryDirectory() as tmp:
            local_path = inference_spine._write_parquet(tmp)
            if not dataset_api.exists(SPINE_DIR):
                dataset_api.mkdir(SPINE_DIR)
            dataset_api.upload(local_path, SPINE_DIR, overwrite=True)
        inference_spine.parquet_staged = True
        try:
            yield
        finally:
            # A return here would swallow whatever the body raised, so the cleanup is guarded
            # by a condition rather than an early exit.
            if not keep_file:
                try:
                    dataset_api.remove(f"{SPINE_DIR}/{inference_spine.basename}")
                except Exception as e:
                    _logger.warning(
                        "Could not remove the inference spine file %s/%s: %s. The backend"
                        " sweeper removes spine files left behind.",
                        SPINE_DIR,
                        inference_spine.basename,
                        e,
                    )

    def _read_with_spine(
        self, batch_query, inference_spine, read_options, dataframe_type
    ):
        """Read a spine-anchored query with the spine staged for the engine that runs it."""
        with self._staged_spine(inference_spine):
            return batch_query.read(
                read_options=read_options, dataframe_type=dataframe_type
            )

    def _transform_batch_data(self, features, transformation_functions):
        try:
            return self._transformation_function_engine.s(
                transformation_functions, dataset=features, inplace=False
            )
        except exceptions.TransformationFunctionException as e:
            raise exceptions.FeatureStoreException(
                f"The following feature(s): {e.missing_features}, specified in the {e.transformation_type} transformation function '{e.transformation_function_name}' are not present in the feature view. "
                " Please verify that the correct features are specified in the transformation function."
            ) from e

    def _add_tag(
        self, feature_view_obj, name: str, value, training_dataset_version=None
    ):
        self._tags_api._add(
            feature_view_obj,
            name,
            value,
            training_dataset_version=training_dataset_version,
        )

    def _delete_tag(self, feature_view_obj, name: str, training_dataset_version=None):
        self._tags_api._delete(
            feature_view_obj, name, training_dataset_version=training_dataset_version
        )

    def _get_tag(self, feature_view_obj, name: str, training_dataset_version=None):
        tags = self._tags_api._get(
            feature_view_obj, name, training_dataset_version=training_dataset_version
        )
        if name in tags:
            return tags[name]
        return None

    def _get_tags(self, feature_view_obj, training_dataset_version=None):
        return self._tags_api._get(
            feature_view_obj, training_dataset_version=training_dataset_version
        )

    def _get_tag_metadata(
        self, feature_view_obj, name: str, training_dataset_version=None
    ):
        """Get the tag with a certain name as a Tag object, or None if it does not exist."""
        return self._tags_api._get_metadata(
            feature_view_obj, name, training_dataset_version=training_dataset_version
        ).get(name)

    def _get_tags_metadata(self, feature_view_obj, training_dataset_version=None):
        """Get all tags for a feature view or training dataset as Tag objects."""
        return self._tags_api._get_metadata(
            feature_view_obj, training_dataset_version=training_dataset_version
        )

    def _get_keywords(self, feature_view_obj, training_dataset_version=None):
        """Get all keywords of a feature view or one of its training datasets."""
        return self._keywords_api._get(
            feature_view_obj, training_dataset_version=training_dataset_version
        )

    def _get_keywords_metadata(self, feature_view_obj, training_dataset_version=None):
        """Get all keywords of a feature view or one of its training datasets with their attachment times."""
        return self._keywords_api._get_with_metadata(
            feature_view_obj, training_dataset_version=training_dataset_version
        )

    def _set_keywords(
        self, feature_view_obj, keywords: list[str], training_dataset_version=None
    ):
        """Replace the whole keyword set of a feature view or one of its training datasets."""
        return self._keywords_api._replace(
            feature_view_obj,
            keywords,
            training_dataset_version=training_dataset_version,
        )

    def _add_keywords(
        self, feature_view_obj, keywords: list[str], training_dataset_version=None
    ):
        """Add keywords to a feature view or one of its training datasets, keeping the existing ones."""
        current = self._keywords_api._get(
            feature_view_obj, training_dataset_version=training_dataset_version
        )
        return self._keywords_api._replace(
            feature_view_obj,
            list(dict.fromkeys(current + keywords)),
            training_dataset_version=training_dataset_version,
        )

    def _delete_keyword(
        self, feature_view_obj, keyword: str, training_dataset_version=None
    ):
        """Remove a single keyword from a feature view or one of its training datasets."""
        return self._keywords_api._delete(
            feature_view_obj,
            keyword,
            training_dataset_version=training_dataset_version,
        )

    def _get_parent_feature_groups(
        self, feature_view_obj
    ) -> explicit_provenance.Links | None:
        """Get the parents of this feature view, based on explicit provenance.

        Parents are feature groups or external feature groups. These feature
        groups can be accessible, deleted or inaccessible.
        For deleted and inaccessible feature groups, only a minimal information is
        returned.

        Parameters:
            feature_view_obj: Metadata object of feature view.

        Returns:
            The feature groups used to generate this feature view or `None`.
        """
        links = self._feature_view_api._get_parent_feature_groups(
            feature_view_obj.name, feature_view_obj.version
        )
        if not links.is_empty():
            return links
        return None

    def _get_models_provenance(
        self, feature_view_obj, training_dataset_version: int | None = None
    ) -> explicit_provenance.Links | None:
        """Get the generated models using this feature view, based on explicit provenance.

        These models can be accessible or inaccessible. Explicit
        provenance does not track deleted generated model links, so deleted
        will always be empty.
        For inaccessible models, only a minimal information is returned.

        Parameters:
            feature_view_obj: Filter generated models based on feature view (name, version).
            training_dataset_version: Filter generated models based on the used training dataset version.

        Returns:
            The models generated using this feature view or `None`.
        """
        links = self._feature_view_api._get_models_provenance(
            feature_view_obj.name,
            feature_view_obj.version,
            training_dataset_version=training_dataset_version,
        )
        if not links.is_empty():
            return links
        return None

    def _check_feature_group_accessibility(self, feature_view_obj):
        if engine._get_type() == "python":
            try:
                from hsfs.core import arrow_flight_client

                arrow_flight_client_imported = True
            except ImportError:
                arrow_flight_client_imported = False

            if (
                arrow_flight_client_imported
                and arrow_flight_client._get_instance()._is_enabled()
            ):
                if not arrow_flight_client._supports(
                    feature_view_obj.query.featuregroups
                ):
                    raise NotImplementedError(
                        "Hopsworks Feature Query Service can only read from cached feature groups"
                        " and external feature groups on BigQuery and Snowflake."
                        " When using other external feature groups please use "
                        "`feature_view.create_training_data` instead. "
                        "If you are using spines, use a Spark Kernel."
                    )
            elif not feature_view_obj.query.is_cache_feature_group_only():
                raise NotImplementedError(
                    "Python kernel can only read from cached feature groups."
                    " When using external feature groups please use "
                    "`feature_view.create_training_data` instead. "
                    "If you are using spines, use a Spark Kernel."
                )

    def _get_feature_view_url(self, fv: feature_view.FeatureView):
        path = (
            "/p/"
            + str(client._get_instance()._project_id)
            + "/fs/"
            + str(fv.featurestore_id)
            + "/fv/"
            + str(fv.name)
            + "/version/"
            + str(fv.version)
        )
        return util._get_hostname_replaced_url(path)

    def _primary_keys_from_join(
        self, joins: list[Join], check_duplicate: bool, pk_names: set[str]
    ) -> set[str]:
        """Recursive function that extracts the primary keys from the join objects and returns them as a set."""
        for join in joins:
            sub_query = join.query
            join_prefix = join.prefix

            sub_query_selected_feature_names = [
                feature.name for feature in join.query._left_features
            ]
            sub_query_feature_group = sub_query._left_feature_group
            sub_query_pk_names = {
                feature.name
                for feature in sub_query_feature_group.columns
                if feature.primary
            }

            sub_query_pk_names = {
                util._generate_fully_qualified_feature_name(
                    sub_query_feature_group, pk_name
                )
                if pk_name not in sub_query_selected_feature_names
                else (pk_name if not join_prefix else join_prefix + pk_name)
                for pk_name in sub_query_pk_names
            }

            if check_duplicate:
                for sub_query_pk_name in sub_query_pk_names:
                    self._check_if_exists_with_prefix(sub_query_pk_name, pk_names)

            pk_names.update(sub_query_pk_names)

            if sub_query._joins:
                sub_query_pks = self._primary_keys_from_join(
                    sub_query._joins, check_duplicate, pk_names
                )
                pk_names.update(sub_query_pks)
        return pk_names

    def _event_time_from_join(
        self, joins: list[Join], check_duplicate: bool, et_names: set[str]
    ) -> set[str]:
        for join in joins:
            sub_query = join.query
            join_prefix = join.prefix

            sub_query_selected_feature_names = [
                feature.name for feature in join.query._left_features
            ]
            sub_query_feature_group = sub_query._left_feature_group
            sub_query_event_time = sub_query_feature_group.event_time

            sub_query_event_time = (
                util._generate_fully_qualified_feature_name(
                    sub_query_feature_group, sub_query_event_time
                )
                if sub_query_event_time not in sub_query_selected_feature_names
                else (
                    join_prefix + sub_query_event_time
                    if join_prefix
                    else sub_query_event_time
                )
            )

            if check_duplicate:
                self._check_if_exists_with_prefix(sub_query_event_time, et_names)

            et_names.add(sub_query_event_time)

            if sub_query._joins:
                sub_query_ets = self._event_time_from_join(
                    sub_query._joins, check_duplicate, et_names
                )
                et_names.update(sub_query_ets)
        return et_names

    def _get_primary_keys_from_query(
        self, query: Query, check_duplicate: bool = True
    ) -> list[str]:
        """Function that checks the primary keys from the query object and returns them as a list.

        Parameters:
            fv_query_obj: Query object from which the primary keys are extracted.
            check_duplicate: Flag to check if the primary keys are duplicated in the query.
        """
        root_feature_group_selected_features_name = {
            feature.name for feature in query._left_features
        }

        root_feature_group = query._left_feature_group

        root_feature_group_primary_keys_names = {
            feature.name for feature in root_feature_group.columns if feature.primary
        }

        pk_names = {
            util._generate_fully_qualified_feature_name(root_feature_group, pk_name)
            if pk_name not in root_feature_group_selected_features_name
            else pk_name
            for pk_name in root_feature_group_primary_keys_names
        }

        pk_names.update(
            self._primary_keys_from_join(query._joins, check_duplicate, pk_names)
        )

        return list(pk_names)

    def _get_eventtimes_from_query(
        self, query: Query, check_duplicate: bool = True
    ) -> list[str]:
        """Function that checks the event times from the query object and returns them as a list.

        Parameters:
            fv_query_obj: Query object from which the event times are extracted.
            check_duplicate: Flag to check if the event times are duplicated in the query.
        """
        root_feature_group_selected_features_name = {
            feature.name for feature in query._left_features
        }

        root_feature_group = query._left_feature_group

        root_feature_group_event_time = root_feature_group.event_time

        et_names = {
            util._generate_fully_qualified_feature_name(
                root_feature_group, root_feature_group_event_time
            )
            if root_feature_group_event_time
            not in root_feature_group_selected_features_name
            else root_feature_group_event_time
        }

        et_names.update(
            self._event_time_from_join(query._joins, check_duplicate, et_names)
        )

        return list(et_names)

    def _check_if_exists_with_prefix(self, f_name, f_set):
        if f_name in f_set:
            raise FeatureStoreException(
                f"Provided feature {f_name} is ambiguous and exists in more than one feature groups."
                "To avoid this error specify prefix in the join."
            )
        return f_name

    def _get_logging_feature_from_dataframe(
        self,
        feature_view_obj: feature_view.FeatureView,
        dataframes: list[pd.DataFrame | pl.DataFrame | TypeVar("pyspark.sql.DataFrame")]
        | None = None,
    ) -> list[feature.Feature]:
        """Function to extract features from a logging dataframe.

        Parameters:
            feature_view_obj: The feature view object for which logging features are to be extracted.
            dataframes: The dataframes from which logging features are to be extracted.

        Returns:
            List of features extracted from the logging feature view provided.
        """
        logging_features = []
        logging_feature_names = []
        label_features = [
            feature.name for feature in feature_view_obj.features if feature.label
        ]
        for df in dataframes:
            if df is not None and engine._get_instance()._check_supported_dataframe(df):
                supported_df = engine._get_instance()._convert_to_default_dataframe(df)
                features = engine._get_instance()._parse_schema_feature_group(
                    supported_df
                )
                for feature in features:
                    # If the feature names in a label, then add the prefix to get the correct logging feature name.
                    if feature.name in label_features:
                        feature.name = (
                            constants.FEATURE_LOGGING.PREFIX_PREDICTIONS + feature.name
                        )
                    if feature.name not in logging_feature_names:
                        logging_feature_names.append(feature.name)
                        logging_features.append(feature)
        return logging_features

    def _enable_feature_logging(
        self,
        fv,
        extra_log_columns: feature.Feature | dict[str, Any] | None = None,
        materialization_interval: str | None = None,
        transport: str | None = None,
    ) -> feature_view.FeatureView:
        """Function to enable feature logging for a feature view. This function creates logging feature groups for the feature view.

        Parameters:
            fv: Feature view object to enable feature logging for.
            extra_log_columns: List of features to be logged.
            materialization_interval: `"hour"` or `"day"`; `None` keeps the platform default schedule.
            transport: `"realtime"` or `"job"`; `None` keeps the platform default.

        Returns:
            Feature view object with feature logging enabled.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the view already logs through the other transport.
        """
        transport = None if transport is None else _transport(transport)
        if fv.logging_enabled and transport is not None:
            current = self._get_feature_logging(fv)
            active = current.transport if current is not None else None
            if active is not None and active != transport:
                raise FeatureStoreException(
                    f"Feature view {fv.name} v{fv.version} already logs through the "
                    f"{active!r} transport, and a feature view logs through one "
                    f"transport at a time. Call delete_log(transport={transport!r}) "
                    "to drop the logged rows and switch."
                )
        logging_features = (
            [
                feature.Feature.from_response_json(feat)
                if isinstance(feat, dict)
                else feat
                for feat in extra_log_columns
            ]
            if extra_log_columns
            else []
        )

        feature_logging = FeatureLogging(
            extra_logging_columns=logging_features,
            materialization_interval=materialization_interval,
            transport=transport,
        )
        self._feature_view_api._enable_feature_logging(
            fv.name, fv.version, feature_logging
        )
        fv.logging_enabled = True
        fv._feature_logging = None
        created = self._get_feature_logging(fv)
        if created is not None and created.transport == "job":
            self._commit_job(fv, created, materialization_interval)
        elif materialization_interval is not None:
            self._schedule_log_materialization(fv, materialization_interval)
        return fv

    def _schedule_log_materialization(self, fv, interval: str) -> None:
        """Put the logging group's materialization job on the hourly or daily schedule.

        The schedule lives on the job, so this also works for a group whose
        backend predates the `materializationInterval` field.
        """
        cron = _materialization_cron(interval)
        feature_logging = self._get_feature_logging(fv)
        logging_fg = (
            feature_logging.get_feature_group(None) if feature_logging else None
        )
        if logging_fg is None:
            raise FeatureStoreException(
                f"Feature view {fv.name} v{fv.version} has no logging feature group; "
                "enable logging before choosing a materialization interval."
            )
        if feature_logging.transport == "job":
            self._commit_job(fv, feature_logging, interval)
            return
        logging_fg.materialization_job.schedule(cron)

    def _commit_job(self, fv, feature_logging, interval: str | None = None):
        """The `job` transport's commit job for the view, created and scheduled on first use.

        The job runs the packaged `feature_log_commit_job.py`, uploaded next to
        the view's staging directory, with the view's name and version as
        arguments. Hourly unless the view chose a materialization interval.
        """
        from hopsworks_common.core.dataset_api import DatasetApi
        from hopsworks_common.core.feature_logging_file import (
            _commit_job_name,
            _mkdirs,
            _staging_dir,
        )
        from hopsworks_common.core.job_api import JobApi
        from hsfs.core import feature_log_commit_job

        job_api = JobApi()
        name = _commit_job_name(fv.name, fv.version)
        job = job_api.get_job(name) if job_api.exists(name) else None
        # The script is the client's own copy, so every call refreshes it and
        # the job keeps pace with the installed client.
        staging_dir = _staging_dir(fv.name, fv.version)
        dataset_api = DatasetApi()
        _mkdirs(dataset_api, staging_dir)
        script = dataset_api.upload(
            feature_log_commit_job.__file__, staging_dir, overwrite=True
        )
        if job is None:
            config = job_api.get_configuration("PYTHON")
            config["appPath"] = script
            config["defaultArgs"] = f"--feature-view {fv.name} --version {fv.version}"
            job = job_api.create_job(name, config)
        if interval is not None or job.job_schedule is None:
            job.schedule(
                _materialization_cron(interval)
                if interval is not None
                else LOG_MATERIALIZATION_INTERVALS["hour"]
            )
        return job

    def _get_feature_logging(self, fv):
        feature_logging = self._feature_view_api._get_feature_logging(
            fv.name, fv.version
        )
        self._warn_if_deployment_logs_are_lost(fv, feature_logging)
        return feature_logging

    def _warn_if_deployment_logs_are_lost(self, fv, feature_logging) -> None:
        """Warn when a view on a satellite cluster logs through the realtime transport.

        A deployment's logging sidecar sends those rows to the cluster's own Kafka, which has no topic for them, so they are dropped without an error.
        The job transport writes them to HopsFS instead.
        """
        if feature_logging is None or feature_logging.transport != "realtime":
            return
        try:
            feature_store = feature_store_api.FeatureStoreApi()._get_fetched(
                fv.featurestore_id
            )
        except Exception:
            # The warning is advice: a lookup that fails must not fail the call.
            _logger.debug(
                "Could not tell where the online tables of feature store %s are.",
                fv.featurestore_id,
                exc_info=True,
            )
            return
        if feature_store._external_online_store:
            _warn_without_failing(
                f"Feature view {fv.name} version {fv.version} logs through the 'realtime' transport, but its feature store is on {feature_store._online_store_location()}, "
                "where rows logged from a deployment are not delivered. "
                "The 'job' transport delivers them: create the view with logging_transport='job', or switch with delete_log(transport='job'), which drops the rows logged so far."
            )

    def _get_logging_fg(self, fv, transformed):
        feature_logging = self._get_feature_logging(fv)
        if feature_logging:
            return feature_logging.get_feature_group(transformed)
        return feature_logging

    def _log_features(
        self,
        fv: feature_view.FeatureView,
        feature_logging: FeatureLogging,
        logs: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | list[dict]
        | np.ndarray
        | TypeVar("pyspark.sql.DataFrame") = None,
        untransformed_features: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | list[dict]
        | np.ndarray
        | TypeVar("pyspark.sql.DataFrame") = None,
        transformed_features: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | list[dict]
        | np.ndarray
        | TypeVar("pyspark.sql.DataFrame") = None,
        predictions: pd.DataFrame
        | pl.DataFrame
        | list[dict]
        | list[list]
        | np.ndarray
        | None = None,
        inference_helper_columns: pd.DataFrame
        | pl.DataFrame
        | list[dict]
        | list[list]
        | np.ndarray
        | None = None,
        request_parameters: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | list[dict]
        | np.ndarray
        | None = None,
        event_time: pd.DataFrame
        | pl.DataFrame
        | list[dict]
        | list[list]
        | np.ndarray
        | None = None,
        serving_keys: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | list[dict]
        | np.ndarray
        | None = None,
        extra_logging_features: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | list[dict]
        | np.ndarray
        | None = None,
        request_id: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | list[dict]
        | np.ndarray
        | None = None,
        write_options: dict[str, Any] | None = None,
        training_dataset_version: int | None = None,
        hsml_model=None,
        model_name: str | None = None,
        model_version: int | None = None,
        logger: FeatureLogger = None,
    ):
        """Function that collects all the logging data and writes it to the logging feature groups.

        The functions collects the data as a list of dictionaries or a dataframe.
        - In the online inference, the data is collected as a list of dictionaries and logged asynchronously using the passed feature logger.
        - In the batch inference, the data is collected as a dataframe and written directly to the logging feature groups.

        Parameters:
            fv: Feature view for which the features are logged.
            feature_logging: Feature logging object containing the logging configuration for the feature view.
            logs: The features to be logged.
            untransformed_features: The untransformed features to be logged.
            transformed_features: The transformed features to be logged.
            predictions: The prediction features to be logged.
            inference_helper_columns: The inference helper columns to be logged.
            request_parameters: The request parameters to be logged.
            event_time: The event time to be logged.
            serving_keys: The serving keys to be logged.
            extra_logging_features: The extra logging features to be logged.
            request_id: The request id to be logged.
            write_options: Dictionary containing the write options for writing the logging data to the logging feature groups.
            training_dataset_version: The training dataset version used for the inference, to be logged.
            hsml_model: The HSML model name used for the inference, to be logged.
            model_name: The name of the model used for inference, to be logged.
            model_version: The version of the model used for inference, to be logged.
            logger: The feature logger to be used for logging the features asynchronously.
        """
        if (
            logs is None
            and untransformed_features is None
            and transformed_features is None
            and predictions is None
            and inference_helper_columns is None
            and request_parameters is None
            and event_time is None
            and serving_keys is None
            and request_id is None
            and extra_logging_features is None
        ):
            return None

        default_write_options = {
            "start_offline_materialization": False,
        }
        if write_options:
            default_write_options.update(write_options)
        results = []

        # FSTORE-1871 combines the untransformed and transformed logging feature groups.
        # Transformed and untransformed logging features groups are retrived here to maintain backwards compatibility.
        # Legacy rows (still carrying both feature groups) route per data kind like the
        # pre-FSTORE-1871 client did: the transformed feature group only receives rows when
        # transformed data was actually supplied, instead of a copy of every logged row.
        if feature_logging._is_legacy:
            logging_meta_data = getattr(logs, "hopsworks_logging_metadata", None)
            has_transformed_data = transformed_features is not None or (
                logging_meta_data is not None
                and bool(logging_meta_data.transformed_features)
            )
            has_untransformed_data = (
                logs is not None
                or untransformed_features is not None
                or (
                    logging_meta_data is not None
                    and bool(logging_meta_data.untransformed_features)
                )
                or not has_transformed_data
            )
        else:
            has_untransformed_data = True
            has_transformed_data = True

        if logger:
            logger.log(
                **{
                    key: (
                        self._get_feature_logging_data(
                            fv=fv,
                            logging_feature_group=fg,
                            logging_data=logs,
                            untransformed_features=untransformed_features,
                            transformed_features=transformed_features,
                            predictions=predictions,
                            helper_columns=inference_helper_columns,
                            request_parameters=request_parameters,
                            event_time=event_time,
                            serving_keys=serving_keys,
                            request_id=request_id,
                            extra_logging_features=extra_logging_features,
                            training_dataset_version=training_dataset_version,
                            hsml_model=hsml_model,
                            model_name=model_name,
                            model_version=model_version,
                            return_list=True,
                        )
                        if fg and has_data
                        else None
                    )
                    for key, fg, has_data in [
                        (
                            constants.FEATURE_LOGGING.UNTRANSFORMED_FEATURES,
                            feature_logging.untransformed_features,
                            has_untransformed_data,
                        ),
                        (
                            constants.FEATURE_LOGGING.TRANSFORMED_FEATURES,
                            feature_logging.transformed_features,
                            has_transformed_data,
                        ),
                    ]
                }
            )

        else:
            for fg, has_data in [
                (feature_logging.untransformed_features, has_untransformed_data),
                (feature_logging.transformed_features, has_transformed_data),
            ]:
                if fg and has_data:
                    logging_df = self._get_feature_logging_data(
                        fv=fv,
                        logging_feature_group=fg,
                        logging_data=logs,
                        untransformed_features=untransformed_features,
                        transformed_features=transformed_features,
                        predictions=predictions,
                        helper_columns=inference_helper_columns,
                        request_parameters=request_parameters,
                        event_time=event_time,
                        serving_keys=serving_keys,
                        request_id=request_id,
                        extra_logging_features=extra_logging_features,
                        training_dataset_version=training_dataset_version,
                        hsml_model=hsml_model,
                        return_list=False,
                        model_name=model_name,
                        model_version=model_version,
                    )
                    # Schema validation is disabled for logging feature groups to always allow logging data to be ingested.
                    results.append(
                        fg.insert(
                            logging_df,
                            write_options=default_write_options,
                            validation_options={"schema_validation": False},
                        )
                    )
        return results

    def _get_feature_logging_data(
        self,
        fv: feature_view.FeatureView,
        logging_feature_group: feature_group.FeatureGroup,
        logging_data: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | np.ndarray
        | TypeVar("pyspark.sql.DataFrame")
        | None = None,
        untransformed_features: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | np.ndarray
        | TypeVar("pyspark.sql.DataFrame")
        | None = None,
        transformed_features: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | np.ndarray
        | TypeVar("pyspark.sql.DataFrame")
        | None = None,
        predictions: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | np.ndarray
        | TypeVar("pyspark.sql.DataFrame")
        | None = None,
        helper_columns: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | np.ndarray
        | TypeVar("pyspark.sql.DataFrame")
        | None = None,
        request_parameters: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | np.ndarray
        | TypeVar("pyspark.sql.DataFrame")
        | None = None,
        event_time: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | np.ndarray
        | TypeVar("pyspark.sql.DataFrame")
        | None = None,
        serving_keys: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | np.ndarray
        | TypeVar("pyspark.sql.DataFrame")
        | None = None,
        request_id: str
        | pd.DataFrame
        | pl.DataFrame
        | list[list]
        | np.ndarray
        | TypeVar("pyspark.sql.DataFrame")
        | None = None,
        extra_logging_features: pd.DataFrame
        | pl.DataFrame
        | list[list]
        | np.ndarray
        | TypeVar("pyspark.sql.DataFrame")
        | None = None,
        training_dataset_version: int | None = None,
        hsml_model: str | None = None,
        model_name: str | None = None,
        model_version: int | None = None,
        return_list: bool = False,
    ):
        """Function that collects all the logging data and returns it as a dataframe or a list of dictionaries.

        The function uses the feature view schema to find the expected columns for each type of logging data and uses that to extract the correct columns
        from the provided dataframes and create dataframes/list of dictionaries with the correct schema if the data is provided as a list.
        It also check if the hopsworks logging metadata is present and uses it to fill in any missing logging data.
        """
        # Check if logging metadata is provided in the logging data object.
        # If provided, use the metadata to fill in any missing logging data.
        # User provided logging data takes precedence over the metadata.
        logging_meta_data: LoggingMetaData = getattr(
            logging_data, "hopsworks_logging_metadata", None
        )
        if logging_meta_data:
            # Setting logging data to None since all parameters required for logging are already in the metadata object.
            logging_data = (
                None if isinstance(logging_data, (list, np.ndarray)) else logging_data
            )

            transformed_features = (
                logging_meta_data.transformed_features
                if transformed_features is None
                else transformed_features
            )
            untransformed_features = (
                logging_meta_data.untransformed_features
                if untransformed_features is None
                else untransformed_features
            )
            serving_keys = (
                logging_meta_data.serving_keys if serving_keys is None else serving_keys
            )
            helper_columns = (
                logging_meta_data.inference_helper
                if helper_columns is None
                else helper_columns
            )
            request_parameters = (
                logging_meta_data.request_parameters
                if request_parameters is None
                else request_parameters
            )
            event_time = (
                logging_meta_data.event_time if event_time is None else event_time
            )

        logging_feature_group_features = list(logging_feature_group.columns)
        logging_feature_group_feature_names = [
            feature.name for feature in logging_feature_group_features
        ]
        model_name = (
            model_name if model_name else hsml_model.name if hsml_model else None
        )
        model_version = (
            model_version
            if model_version
            else hsml_model.version
            if hsml_model
            else None
        )

        # Logging feature groups created before FSTORE-1871 store the model identity in a single
        # hsml_model column instead of model_name/model_version. Write that column (with the
        # concatenated value the old schema used) so the model identity is not silently dropped.
        model_col_name = constants.FEATURE_LOGGING.MODEL_COLUMN_NAME
        if FeatureLogging._uses_legacy_model_column(
            logging_feature_group_feature_names
        ):
            model_col_name = constants.FEATURE_LOGGING.LEGACY_MODEL_COLUMN_NAME
            # Half a model identity would be stored where no model filter can select it again,
            # since the read side matches the full "<name>_<version>" value only.
            if (model_name is None) != (model_version is None):
                raise FeatureStoreException(
                    "This logging feature group predates the model_name/model_version columns and "
                    "stores the model as a single `<name>_<version>` value, so `model_name` and "
                    "`model_version` must be passed together. Pass both, or `model`."
                )
            if model_name is not None:
                model_name = f"{model_name}_{model_version}"

        metadata_column_names = set(constants.FEATURE_LOGGING.LOGGING_METADATA_COLUMNS)
        metadata_column_names.add(model_col_name)
        logging_features = [
            feature_name
            for feature_name in logging_feature_group_feature_names
            if feature_name not in metadata_column_names
        ]

        if return_list:
            logging_data, additional_logging_features, missing_logging_features = (
                engine._get_instance()._get_feature_logging_list(
                    logging_data=logging_data,
                    logging_feature_group_features=logging_feature_group_features,
                    logging_feature_group_feature_names=logging_feature_group_feature_names,
                    logging_features=logging_features,
                    transformed_features=(
                        transformed_features,
                        fv._get_transformed_feature_names(training_dataset_version),
                        constants.FEATURE_LOGGING.TRANSFORMED_FEATURES,
                    ),
                    untransformed_features=(
                        untransformed_features,
                        fv._get_untransformed_feature_names(training_dataset_version),
                        constants.FEATURE_LOGGING.UNTRANSFORMED_FEATURES,
                    ),
                    predictions=(
                        predictions,
                        list(fv._get_label_column_names(training_dataset_version)),
                        constants.FEATURE_LOGGING.PREDICTIONS,
                    ),
                    serving_keys=(
                        serving_keys,
                        fv._required_serving_key_names,
                        constants.FEATURE_LOGGING.SERVING_KEYS,
                    ),
                    helper_columns=(
                        helper_columns,
                        fv.inference_helper_columns,
                        constants.FEATURE_LOGGING.INFERENCE_HELPER_COLUMNS,
                    ),
                    request_parameters=(
                        request_parameters,
                        fv.request_parameters,
                        constants.FEATURE_LOGGING.REQUEST_PARAMETERS,
                    ),
                    event_time=_event_time_log_component(fv, event_time),
                    request_id=(
                        [request_id] if isinstance(request_id, str) else request_id,
                        [constants.FEATURE_LOGGING.REQUEST_ID_COLUMN_NAME],
                        constants.FEATURE_LOGGING.REQUEST_ID,
                    ),
                    extra_logging_features=(
                        extra_logging_features,
                        fv._extra_logging_column_names,
                        constants.FEATURE_LOGGING.EXTRA_LOGGING_FEATURES,
                    ),
                    td_col_name=constants.FEATURE_LOGGING.TRAINING_DATASET_VERSION_COLUMN_NAME,
                    time_col_name=constants.FEATURE_LOGGING.LOG_TIME_COLUMN_NAME,
                    model_col_name=model_col_name,
                    training_dataset_version=training_dataset_version,
                    model_name=model_name,
                    model_version=model_version,
                )
            )
        else:
            logging_data, additional_logging_features, missing_logging_features = (
                engine._get_instance()._get_feature_logging_df(
                    logging_data=logging_data,
                    logging_feature_group_features=logging_feature_group_features,
                    logging_feature_group_feature_names=logging_feature_group_feature_names,
                    logging_features=logging_features,
                    transformed_features=(
                        transformed_features,
                        fv._get_transformed_feature_names(training_dataset_version),
                        constants.FEATURE_LOGGING.TRANSFORMED_FEATURES,
                    ),
                    untransformed_features=(
                        untransformed_features,
                        fv._get_untransformed_feature_names(training_dataset_version),
                        constants.FEATURE_LOGGING.UNTRANSFORMED_FEATURES,
                    ),
                    predictions=(
                        predictions,
                        list(fv._get_label_column_names(training_dataset_version)),
                        constants.FEATURE_LOGGING.PREDICTIONS,
                    ),
                    serving_keys=(
                        serving_keys,
                        fv._required_serving_key_names,
                        constants.FEATURE_LOGGING.SERVING_KEYS,
                    ),
                    helper_columns=(
                        helper_columns,
                        fv.inference_helper_columns,
                        constants.FEATURE_LOGGING.INFERENCE_HELPER_COLUMNS,
                    ),
                    request_parameters=(
                        request_parameters,
                        fv.request_parameters,
                        constants.FEATURE_LOGGING.REQUEST_PARAMETERS,
                    ),
                    event_time=_event_time_log_component(fv, event_time),
                    request_id=(
                        [request_id] if isinstance(request_id, str) else request_id,
                        [constants.FEATURE_LOGGING.REQUEST_ID_COLUMN_NAME],
                        constants.FEATURE_LOGGING.REQUEST_ID,
                    ),
                    extra_logging_features=(
                        extra_logging_features,
                        fv._extra_logging_column_names,
                        constants.FEATURE_LOGGING.EXTRA_LOGGING_FEATURES,
                    ),
                    td_col_name=constants.FEATURE_LOGGING.TRAINING_DATASET_VERSION_COLUMN_NAME,
                    time_col_name=constants.FEATURE_LOGGING.LOG_TIME_COLUMN_NAME,
                    model_col_name=model_col_name,
                    training_dataset_version=training_dataset_version,
                    model_name=model_name,
                    model_version=model_version,
                )
            )

        if additional_logging_features:
            _logger.info(
                f"The following columns : `{'`, `'.join(sorted(additional_logging_features))}` are additional columns in the logged dataframe and is not present in the logging feature groups. They will be ignored."
            )
        if missing_logging_features:
            _logger.info(
                f"The following columns : `{'`, `'.join(sorted(missing_logging_features))}` are missing in the logged dataframe. Setting them to None."
            )

        return logging_data

    def _read_feature_logs(
        self,
        fv,
        start_time: str | int | datetime | datetime.date | None = None,
        end_time: str | int | datetime | datetime.date | None = None,
        filter: Filter | Logic | None = None,
        transformed: bool | None = False,
        training_dataset_version=None,
        hsml_model=None,
        model_name: str | None = None,
        model_version: int | None = None,
        online: bool = False,
    ):
        feature_logging = self._get_feature_logging(fv)
        fg = feature_logging.get_feature_group(transformed) if feature_logging else None
        if (
            online
            and feature_logging is not None
            and feature_logging.transport == "job"
        ):
            raise FeatureStoreException(
                f"Feature view {fv.name} v{fv.version} logs through the 'job' "
                "transport, which keeps no online copy of the log; read it with "
                "online=False after materialize_log()."
            )
        if online and fg is not None and not getattr(fg, "online_enabled", False):
            # A group created before the online copy existed is a stream group, so the
            # transport check above passes it through; reading it online reaches MySQL
            # for a table that was never created.
            raise FeatureStoreException(
                f"The logging feature group of feature view {fv.name} v{fv.version} "
                "has no online copy, so it predates online feature logging; recreate "
                "it with delete_log() or read it with online=False."
            )
        fv_feat_name_map = self._get_fv_feature_name_map(fv)
        query = fg.select_all()
        if start_time:
            query = query.filter(
                fg.get_feature(constants.FEATURE_LOGGING.LOG_TIME_COLUMN_NAME)
                >= start_time
            )
        if end_time:
            query = query.filter(
                fg.get_feature(constants.FEATURE_LOGGING.LOG_TIME_COLUMN_NAME)
                <= end_time
            )
        if training_dataset_version:
            query = query.filter(
                fg.get_feature(
                    constants.FEATURE_LOGGING.TRAINING_DATASET_VERSION_COLUMN_NAME
                )
                == training_dataset_version
            )
        # Logging feature groups created before FSTORE-1871 store the model identity in a single
        # hsml_model column ("<name>_<version>") instead of model_name/model_version.
        legacy_model_column = FeatureLogging._uses_legacy_model_column(
            {feature.name for feature in fg.columns}
        )
        if hsml_model:
            if legacy_model_column:
                query = query.filter(
                    fg.get_feature(constants.FEATURE_LOGGING.LEGACY_MODEL_COLUMN_NAME)
                    == self._get_hsml_model_value(hsml_model)
                )
            else:
                query = query.filter(
                    (
                        fg.get_feature(constants.FEATURE_LOGGING.MODEL_COLUMN_NAME)
                        == hsml_model.name
                    )
                    & (
                        fg.get_feature(
                            constants.FEATURE_LOGGING.MODEL_VERSION_COLUMN_NAME
                        )
                        == hsml_model.version
                    )
                )
        if model_name:
            if legacy_model_column:
                # A LIKE prefix match on the concatenated value cannot express "this name,
                # any version": `_` is a wildcard and sibling names share the prefix.
                if not model_version:
                    raise FeatureStoreException(
                        "This logging feature group predates the model_name/model_version columns and "
                        "stores the model as a single `<name>_<version>` value, so filtering by model_name "
                        "alone is not supported. Pass `model_version` as well, or `model`."
                    )
                query = query.filter(
                    fg.get_feature(constants.FEATURE_LOGGING.LEGACY_MODEL_COLUMN_NAME)
                    == self._get_hsml_model_value(
                        None, model_name=model_name, model_version=model_version
                    )
                )
            else:
                query = query.filter(
                    fg.get_feature(constants.FEATURE_LOGGING.MODEL_COLUMN_NAME)
                    == model_name
                )
        if model_version:
            if legacy_model_column:
                if not model_name and not hsml_model:
                    raise FeatureStoreException(
                        "This logging feature group predates the model_name/model_version columns, so "
                        "filtering by model_version alone is not supported. Pass `model` or `model_name` as well."
                    )
            else:
                query = query.filter(
                    fg.get_feature(constants.FEATURE_LOGGING.MODEL_VERSION_COLUMN_NAME)
                    == model_version
                )
        if filter:
            query = query.filter(
                self._convert_to_log_fg_filter(fg, fv, filter, fv_feat_name_map)
            )
        return engine._get_instance()._read_feature_log(
            query, constants.FEATURE_LOGGING.LOG_TIME_COLUMN_NAME, online=online
        )

    @staticmethod
    def _get_hsml_model_value(hsml_model, model_name=None, model_version=None):
        if hsml_model:
            return f"{hsml_model.name}_{hsml_model.version}"
        if model_name and model_version:
            return f"{model_name}_{model_version}"
        return None

    def _convert_to_log_fg_filter(self, fg, fv, filter, fv_feat_name_map):
        if filter is None:
            return None

        if isinstance(filter, Logic):
            return Logic(
                filter.type,
                left_f=self._convert_to_log_fg_filter(fv, filter.left_f),
                right_f=self._convert_to_log_fg_filter(fv, filter.right_f),
                left_l=self._convert_to_log_fg_filter(fv, filter.left_l),
                right_l=self._convert_to_log_fg_filter(fv, filter.right_l),
            )
        if isinstance(filter, Filter):
            fv_feature_name = fv_feat_name_map.get(
                f"{filter.feature.feature_group_id}_{filter.feature.name}"
            )
            if fv_feature_name is None:
                raise FeatureStoreException(
                    "Filter feature {filter.feature.name} does not exist in feature view feature."
                )
            return Filter(
                fg.get_feature(filter.feature.name),
                filter.condition,
                filter.value,
            )
        raise FeatureStoreException("Accept only Filter or Logic")

    def _get_fv_feature_name_map(self, fv) -> dict[str, str]:
        result_dict = {}
        for td_feature in fv.features:
            fg_feature_key = (
                f"{td_feature.feature_group.id}_{td_feature.feature_group_feature_name}"
            )
            result_dict[fg_feature_key] = td_feature.name
        return result_dict

    def _get_log_timeline(
        self,
        fv,
        wallclock_time: str | int | datetime | datetime.date | None = None,
        limit: int | None = None,
        transformed: bool | None = False,
    ) -> dict[str, dict[str, str]]:
        fg = self._get_logging_fg(fv, transformed)
        if fg:
            return fg.commit_details(wallclock_time=wallclock_time, limit=limit)
        return {}

    def _pause_logging(self, fv):
        self._feature_view_api._pause_feature_logging(fv.name, fv.version)
        feature_logging = self._get_feature_logging(fv)
        if feature_logging is not None and feature_logging.transport == "job":
            # The job transport's schedule lives on the commit job, not on a
            # materialization job the backend knows about.
            self._commit_job(fv, feature_logging).pause_schedule()

    def _resume_logging(self, fv):
        self._feature_view_api._resume_feature_logging(fv.name, fv.version)
        feature_logging = self._get_feature_logging(fv)
        if feature_logging is not None and feature_logging.transport == "job":
            self._commit_job(fv, feature_logging).resume_schedule()

    def _materialize_feature_logs(self, fv, wait, transform):
        feature_logging = self._get_feature_logging(fv)
        if feature_logging is not None and feature_logging.transport == "job":
            # The job transport has no materialization job: the commit job is
            # what moves staged chunks into the offline table.
            job = self._commit_job(fv, feature_logging)
            job.run(await_termination=False)
            if wait:
                job._wait_for_job(wait)
            return [job]
        # FSTORE-1871 combines the untransformed and transformed logging feature groups.
        # Here we are checking are fetching both transformed and untransformed logging feature groups to maintain backwards compatibility.
        if transform is None:
            logging_feature_groups = [
                feature_logging.untransformed_features,
                feature_logging.transformed_features,
            ]
            jobs = [fg.materialization_job for fg in logging_feature_groups if fg]
        else:
            jobs = [self._get_logging_fg(fv, transform).materialization_job]
        for job in jobs:
            job.run(await_termination=False)
        if wait:
            for job in jobs:
                job._wait_for_job(wait)
        return jobs

    def _delete_feature_logs(self, fv, feature_logging, transformed, transport=None):
        transport = None if transport is None else _transport(transport)
        was_job = feature_logging is not None and feature_logging.transport == "job"
        self._feature_view_api._delete_feature_logs(
            fv.name, fv.version, transformed, transport
        )
        recreated = self._get_feature_logging(fv)
        feature_logging._update(recreated)
        if was_job:
            # The backend drops the logging feature group, not the chunks
            # deployments staged in HopsFS. Left there, the next commit job run
            # appends pre-delete rows to the group that replaced it.
            self._discard_staged_chunks(fv)
        if recreated is not None and recreated.transport == "job":
            self._commit_job(fv, recreated)
        elif was_job:
            self._unschedule_commit_job(fv)

    def _discard_staged_chunks(self, fv) -> None:
        """Drop the job transport's staged chunks for the view, claimed or not.

        `failed/` is left alone: nothing there is ever committed, and it is where a chunk goes to be looked at.
        """
        from hopsworks_common.core.dataset_api import DatasetApi
        from hopsworks_common.core.feature_logging_file import _staging_dir

        dataset_api = DatasetApi()
        staging_dir = _staging_dir(fv.name, fv.version)
        for name in ("uploading", "pending", "claimed"):
            path = f"{staging_dir}/{name}"
            if dataset_api.exists(path):
                dataset_api.remove(path)

    def _unschedule_commit_job(self, fv) -> None:
        """Stop the commit job of a view that no longer logs through the job transport.

        The job and its execution history stay; `_commit_job` schedules it again if the view moves back.
        """
        from hopsworks_common.core.feature_logging_file import _commit_job_name
        from hopsworks_common.core.job_api import JobApi

        job_api = JobApi()
        name = _commit_job_name(fv.name, fv.version)
        if not job_api.exists(name):
            return
        job = job_api.get_job(name)
        if job is not None and job.job_schedule is not None:
            job.unschedule()
