#
#   Copyright 2023 Logical Clocks AB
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

import base64
import contextlib
import json
import logging
import math
import threading
import time
import warnings
import weakref
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from hopsworks_common.client.exceptions import (
    FeatureStoreException,
    VectorDatabaseException,
)
from hopsworks_common.util import _convert_event_time_to_timestamp
from hsfs.constructor.filter import Filter, Logic
from hsfs.constructor.join import Join
from hsfs.core.opensearch import OpenSearchClientSingleton
from opensearchpy.exceptions import (
    RequestError,
    TransportError,
)


if TYPE_CHECKING:
    import hsfs
    from hopsworks_common.core.opensearch import ProjectOpenSearchClient
    from hsfs.feature import Feature

_logger = logging.getLogger(__name__)


# The threads whose next OpenSearch request is expected to be refused.
_expecting_refusal_threads: set[int] = set()


def _keep_log_record(record: logging.LogRecord) -> bool:
    """Drop the OpenSearch client's warning of the 400 this thread expects, and nothing else.

    opensearch-py logs a failed request as `"%s %s [status:%s request:%.3fs]"` with the status as the third argument.
    Only that record with status 400 is the probe's refusal: a 503, a timeout or a failed connection during the probe is a real fault and stays in the log.
    """
    if threading.get_ident() not in _expecting_refusal_threads:
        return True
    args = record.args
    return not (
        record.levelno == logging.WARNING
        and isinstance(args, tuple)
        and len(args) >= 3
        and args[2] == 400
    )


# The logger opensearch-py reports a failed request on, as a warning with the request line and status.
logging.getLogger("opensearch").addFilter(_keep_log_record)


@contextlib.contextmanager
def _expecting_refusal():
    """Keep a request that is meant to fail out of the log.

    The probes for an index's result limits send a request that OpenSearch always answers with 400, and read the limit from the error.
    The OpenSearch client logs every 400 as a warning, which reads as a fault in each process that searches the index: an agent deployment logged one at every start.
    Only this thread's warnings of a 400 are dropped, and only while the probe runs.
    """
    thread = threading.get_ident()
    _expecting_refusal_threads.add(thread)
    try:
        yield
    finally:
        _expecting_refusal_threads.discard(thread)


class VectorDbClient:
    _filter_map = {
        Filter.GT: "gt",
        Filter.GE: "gte",
        Filter.LT: "lt",
        Filter.LE: "lte",
    }
    _index_result_limit_k = {}
    _index_result_limit_n = {}
    # k-NN engines that accept a filter inside the knn clause.
    # Embedding indices created before Hopsworks 5.1 are on nmslib, which does not.
    _knn_filter_engines = ("faiss", "lucene")
    # Token refresh keeps its wrapper; logout and connector invalidation replace it.
    _field_knn_filter = weakref.WeakKeyDictionary()
    # Fields that take no filter inside the knn clause, by their engine or as OpenSearch refused it, and until when (time.monotonic()) to keep the filter outside it.
    # Bounded so that a field is tried again once its index is rebuilt or its OpenSearch is upgraded in place.
    _knn_filter_refused_until = weakref.WeakKeyDictionary()
    _knn_filter_refused_seconds = 300

    def __init__(self, query, serving_keys=None):
        self._query = query
        self._embedding_features = {}
        self._fg_vdb_col_fg_col_map = {}
        self._fg_vdb_col_td_col_map = {}
        self._fg_col_vdb_col_map = {}
        self._fg_embedding_map = {}
        self._td_embedding_feature_names = set()
        self._embedding_fg_by_join_index = {}
        self._fg_id_to_vdb_pks = {}
        self._serving_keys = serving_keys
        self._serving_key_by_serving_index: dict[int, hsfs.serving_key.ServingKey] = {}
        self._init()

    def _init(self):
        for fg in self._query.featuregroups:
            if fg.embedding_index:
                for feat in fg.embedding_index.get_embeddings():
                    for fgf in fg.columns:
                        if fgf.name == feat.name and fgf.feature_group_id == fg.id:
                            self._embedding_features[fgf] = feat
        for q in [self._query] + [j.query for j in self._query.joins]:
            fg = q._left_feature_group
            if fg.embedding_index:
                vdb_col_fg_col_map = {}
                fg_col_vdb_col_map = {}
                for f in q._left_features:
                    vdb_col_fg_col_map[fg.embedding_index.col_prefix + f.name] = f
                    fg_col_vdb_col_map[f.name] = fg.embedding_index.col_prefix + f.name
                # add primary key to the map in case it is not selected as feature
                for pk in q._left_feature_group.primary_key:
                    vdb_col_fg_col_map[fg.embedding_index.col_prefix + pk] = (
                        q._left_feature_group[pk]
                    )
                    fg_col_vdb_col_map[pk] = fg.embedding_index.col_prefix + pk
                self._fg_vdb_col_fg_col_map[fg.id] = vdb_col_fg_col_map
                self._fg_id_to_vdb_pks[fg.id] = [
                    fg_col_vdb_col_map[pk] for pk in fg.primary_key
                ]
                self._fg_col_vdb_col_map[fg.id] = fg_col_vdb_col_map
                self._fg_embedding_map[fg.id] = fg.embedding_index
        # create a join for the left fg so that the dict can be constructed in one loop
        fg_joins = [Join(self._query, None, None, None, None, "")] + self._query.joins
        # join in dex start from 0, 0 means left fg
        for i, join in enumerate(fg_joins):
            join_fg = join.query._left_feature_group
            if join_fg.embedding_index:
                if join_fg.id in self._fg_vdb_col_td_col_map:
                    # `self._fg_vdb_col_td_col_map` do not support join of same fg
                    raise FeatureStoreException(
                        "Do not support join of same fg multiple times."
                    )
                self._embedding_fg_by_join_index[i] = join_fg
                for embedding_feature in join_fg.embedding_index.get_embeddings():
                    self._td_embedding_feature_names.add(
                        (join.prefix or "") + embedding_feature.name
                    )
                vdb_col_td_col_map = {}
                for feat in join_fg.columns:
                    vdb_col_td_col_map[
                        join_fg.embedding_index.col_prefix + feat.name
                    ] = (join.prefix or "") + feat.name  # join.prefix can be None
                self._fg_vdb_col_td_col_map[join_fg.id] = vdb_col_td_col_map

    def _find_neighbors(
        self,
        embedding,
        feature: Feature = None,
        index_name=None,
        k=10,
        filter: Filter | Logic = None,
        options=None,
        ef_search: int | None = None,
        max_distance: float | None = None,
        min_score: float | None = None,
        rescore: bool | None = None,
        oversample_factor: float | None = None,
        exact: bool = False,
    ):
        self._check_search_options(
            k, ef_search, max_distance, min_score, rescore, oversample_factor, exact
        )
        if not feature:
            if not self._embedding_features:
                raise ValueError("embedding col is not defined.")
            if len(self._embedding_features) > 1:
                raise ValueError("More than 1 embedding columns but col is not defined")
            embedding_feature = list(self._embedding_features.values())[0]
        else:
            embedding_feature = self._embedding_features.get(feature, None)
            if embedding_feature is None:
                raise ValueError(
                    f"feature: {feature.name} is not an embedding feature."
                )
        self._check_filter(filter, embedding_feature.feature_group)
        # An exact search bounds the scores itself, so it takes a bound on binary vectors too.
        embedding = self._check_query_vector(
            embedding_feature,
            embedding,
            not exact and (max_distance is not None or min_score is not None),
        )
        col_name = embedding_feature.embedding_index.col_prefix + embedding_feature.name
        filter_clauses = [
            {"exists": {"field": col_name}},
        ] + self._get_query_filter(filter, embedding_feature.embedding_index.col_prefix)
        if not index_name:
            index_name = embedding_feature.embedding_index.index_name

        opensearch_client = OpenSearchClientSingleton(
            feature_store_id=embedding_feature.feature_group.feature_store_id
        )
        body = {
            "size": k,
            "_source": list(
                self._fg_vdb_col_fg_col_map.get(
                    embedding_feature.feature_group.id
                ).keys()
            ),
        }

        radial = max_distance is not None or min_score is not None
        search_options = {
            "ef_search": ef_search,
            "max_distance": max_distance,
            "min_score": min_score,
            "rescore": rescore,
            "oversample_factor": oversample_factor,
        }
        search_options = {
            name: value for name, value in search_options.items() if value is not None
        }

        def search(knn_k):
            try:
                if exact:
                    return self._exact_search(
                        opensearch_client,
                        index_name,
                        col_name,
                        embedding,
                        embedding_feature.similarity_function_type,
                        filter_clauses,
                        body,
                        options,
                        max_distance,
                        min_score,
                    )
                return self._knn_search(
                    opensearch_client,
                    embedding_feature.feature_group.feature_store_id,
                    index_name,
                    col_name,
                    self._knn_clause(
                        embedding,
                        knn_k,
                        ef_search,
                        max_distance,
                        min_score,
                        rescore,
                        oversample_factor,
                    ),
                    filter_clauses,
                    body,
                    options,
                )
            except VectorDatabaseException as e:
                # The project index probes the largest k on purpose and expects this refusal back.
                if (
                    search_options
                    and e.reason != VectorDatabaseException.REQUESTED_K_TOO_LARGE
                    and isinstance(e.__cause__, RequestError)
                ):
                    raise FeatureStoreException(
                        f"The vector database refused the search with {', '.join(search_options)}: "
                        f"{self._opensearch_reason(e.__cause__)}. "
                        "max_distance and min_score need OpenSearch 2.14 or later, ef_search 2.16, "
                        "rescore and oversample_factor 2.17."
                    ) from e
                raise

        results = search(k)

        # When using project index (`embedding_feature.embedding_index.col_prefix` is not empty), sometimes the total number of result returned is less than k. Possible reason is that when using project index, some embedding columns have null value if the row is from a different feature group. And opensearch filter out the result where embedding is null after retrieving the top k results. So search 3 times more data if it is using project index and size of result is not k.
        # A radial or exact search has no k nearest to widen: it returns every match within the bound, up to `size`.
        if (
            embedding_feature.embedding_index.col_prefix
            and not radial
            and not exact
            and len(results["hits"]["hits"]) != k
        ):
            # Get the max number of results allowed to request if it is not available.
            # This is expected to be executed once only.
            if not VectorDbClient._index_result_limit_k.get(index_name):
                try:
                    # It is expected that this request ALWAYS fails because requested k is too large.
                    # The purpose here is to get the max k allowed from the vector database, and cache it.
                    with _expecting_refusal():
                        search(2**31 - 1)
                except VectorDatabaseException as e:
                    if (
                        e.reason == VectorDatabaseException.REQUESTED_K_TOO_LARGE
                        and e.info.get(
                            VectorDatabaseException.REQUESTED_K_TOO_LARGE_INFO_K
                        )
                    ):
                        VectorDbClient._index_result_limit_k[index_name] = e.info.get(
                            VectorDatabaseException.REQUESTED_K_TOO_LARGE_INFO_K
                        )
                    else:
                        raise e
            results = search(
                min(VectorDbClient._index_result_limit_k.get(index_name, k), 3 * k)
            )

        if not exact:
            self._warn_when_incomplete(results, index_name)
            found = len(results["hits"]["hits"])
            filtered_after_search = (
                embedding_feature.feature_group.feature_store_id,
                index_name,
                col_name,
            ) in VectorDbClient._knn_filter_refused_until.get(opensearch_client, {})
            if (
                filter is not None
                and not radial
                and found < k
                and filtered_after_search
            ):
                _logger.warning(
                    "Found %s of %s neighbors in %s. "
                    "The index of %s applies a filter only to the nearest neighbors it has found, so more rows can match. "
                    "Use exact=True to get them all.",
                    found,
                    k,
                    index_name,
                    col_name,
                )

        # https://opensearch.org/docs/latest/search-plugins/knn/approximate-knn/#spaces
        return [
            (
                self._score_to_distance(item["_score"]),
                self._convert_to_pandas_type(
                    embedding_feature.feature_group.columns,
                    self._rewrite_result_key(
                        item["_source"],
                        self._fg_vdb_col_td_col_map[embedding_feature.feature_group.id],
                    ),
                ),
            )
            for item in results["hits"]["hits"]
        ]

    # OpenSearch's names of the similarity functions, for the exact k-NN script; cosine uses a Painless script instead.
    _script_space_types = {
        "l2_norm": "l2",
        "dot_product": "innerproduct",
        "hamming": "hamming",
    }

    @staticmethod
    def _check_radial(embedding_feature) -> None:
        """Refuse an approximate radial search of a feature OpenSearch runs none on: binary or quantized vectors.

        OpenSearch 3.8 refuses it for every compression above 2x, including `on_disk`, which compresses 32x unless told otherwise.
        """
        data_type = getattr(embedding_feature, "data_type", None)
        compression = getattr(embedding_feature, "compression_level", None)
        if (
            compression is None
            and getattr(embedding_feature, "mode", None) == "on_disk"
        ):
            compression = "32x"
        if data_type == "binary":
            what = "binary vectors"
        elif compression not in (None, "1x", "2x"):
            what = f"vectors compressed {compression}"
        else:
            return
        raise ValueError(
            f"OpenSearch runs no approximate max_distance or min_score search on {what}: "
            "pass exact=True to score every row against the bound, or k instead of the bound."
        )

    @staticmethod
    def _check_query_vector(embedding_feature, embedding, radial: bool):
        """Refuse a query vector the embedding feature's data type cannot hold, and send a byte or binary one as integers.

        OpenSearch refuses a fractional component with a parse error that does not say which, and a binary feature takes `dimension / 8` components.
        """
        data_type = getattr(embedding_feature, "data_type", None)
        if radial:
            VectorDbClient._check_radial(embedding_feature)
        if data_type not in ("byte", "binary"):
            return embedding
        components = list(embedding)
        expected = (
            embedding_feature.dimension // 8
            if data_type == "binary"
            else embedding_feature.dimension
        )
        if expected and len(components) != expected:
            what = (
                f"bits packed 8 to a component, so {expected} components"
                if data_type == "binary"
                else f"{expected} components"
            )
            raise ValueError(
                f"Embedding feature `{embedding_feature.name}` holds {data_type} vectors of {what}, got {len(components)}."
            )
        if any(
            not float(c).is_integer() or not -128 <= float(c) <= 127 for c in components
        ):
            raise ValueError(
                f"Embedding feature `{embedding_feature.name}` holds {data_type} vectors, whose components are integers from -128 to 127."
            )
        return [int(c) for c in components]

    @staticmethod
    def _check_search_options(
        k: int | None,
        ef_search: int | None,
        max_distance: float | None,
        min_score: float | None,
        rescore: bool | None,
        oversample_factor: float | None,
        exact: bool,
    ) -> None:
        """Refuse combinations of search options that OpenSearch cannot run, before sending the search."""
        if max_distance is not None and min_score is not None:
            raise ValueError("Pass either max_distance or min_score, not both.")
        if (max_distance is not None or min_score is not None) and not k:
            raise ValueError(
                "A radial search with max_distance or min_score needs k, the most results to return."
            )
        if ef_search is not None and ef_search < 1:
            raise ValueError(f"ef_search must be at least 1, got {ef_search}.")
        if (max_distance is not None or min_score is not None) and (
            rescore is not None or oversample_factor is not None
        ):
            # OpenSearch refuses a rescore clause in a radial search, even rescore=False.
            raise ValueError(
                "rescore and oversample_factor apply to the k nearest and cannot be combined with max_distance or min_score."
            )
        if oversample_factor is not None:
            if rescore is False:
                raise ValueError(
                    "oversample_factor rescores the candidates, so it cannot be combined with rescore=False."
                )
            if oversample_factor < 1:
                raise ValueError(
                    f"oversample_factor must be at least 1, got {oversample_factor}."
                )
        if exact:
            approximate_only = [
                name
                for name, value in (
                    ("ef_search", ef_search),
                    ("rescore", rescore),
                    ("oversample_factor", oversample_factor),
                )
                if value is not None
            ]
            if approximate_only:
                raise ValueError(
                    f"{', '.join(approximate_only)} tune the approximate search and cannot be combined with exact=True."
                )

    @staticmethod
    def _knn_clause(
        embedding,
        k: int,
        ef_search: int | None,
        max_distance: float | None,
        min_score: float | None,
        rescore: bool | None,
        oversample_factor: float | None,
    ) -> dict[str, Any]:
        """The knn clause of an approximate search: the k nearest, or a radial search when a bound is given."""
        knn: dict[str, Any] = {"vector": embedding}
        # OpenSearch takes exactly one of k, max_distance and min_score.
        if max_distance is not None:
            knn["max_distance"] = max_distance
        elif min_score is not None:
            knn["min_score"] = min_score
        else:
            knn["k"] = k
        if ef_search is not None:
            knn["method_parameters"] = {"ef_search": ef_search}
        if oversample_factor is not None:
            knn["rescore"] = {"oversample_factor": oversample_factor}
        elif rescore is not None:
            knn["rescore"] = rescore
        return knn

    @staticmethod
    def _score_to_distance(score: float) -> float:
        """The score `find_neighbors` returns for a hit: `1 / score - 1`, smaller is nearer, which is the squared L2 distance for `l2_norm`.

        A hit with an OpenSearch score of 0, such as a vector opposite to the query under cosine, is infinitely far.
        """
        return math.inf if score <= 0 else 1 / score - 1

    @staticmethod
    def _distance_to_score(similarity_function_type: str, distance: float) -> float:
        """The score of a document at `distance` in OpenSearch's distance space, which bounds an exact search as `max_distance` bounds a radial one.

        It is the score the exact search gives, and the score the approximate search gives on OpenSearch 2.19 and later.
        """
        if similarity_function_type == "cosine":
            # distance is 1 - cosine similarity, from 0 to 2
            return 1 - distance / 2
        # l2_norm: distance is the squared L2 distance; dot_product: distance is the negated inner product
        return 1 - distance if distance < 0 else 1 / (1 + distance)

    def _exact_search(
        self,
        opensearch_client: ProjectOpenSearchClient,
        index_name: str,
        col_name: str,
        embedding,
        similarity_function_type: str,
        filter_clauses: list[dict[str, Any]],
        body: dict[str, Any],
        options: dict[str, Any] | None,
        max_distance: float | None,
        min_score: float | None,
    ) -> dict[str, Any]:
        """Score every document that passes the filters against `embedding`, instead of walking the HNSW graph.

        It returns the true nearest neighbors, so it is the reference to measure the recall of an approximate search against, and is the faster search when the filters leave few documents.
        """
        # OpenSearch 1.3 refuses integers in the query vector of the scoring script.
        query_value = [float(component) for component in embedding]
        if similarity_function_type == "cosine":
            # The knn_score script scores cosine as 1 + cosine on an index created before OpenSearch 2.19 and as (1 + cosine) / 2 on a newer one, which a client cannot tell apart.
            # Painless gives the newer score on every index and OpenSearch version, so a bound converts to the same min_score everywhere.
            script = {
                "source": "Math.max(0, (1.0 + cosineSimilarity(params.query_value, doc[params.field])) / 2.0)",
                "lang": "painless",
                "params": {"field": col_name, "query_value": query_value},
            }
        else:
            script = {
                "source": "knn_score",
                "lang": "knn",
                "params": {
                    "field": col_name,
                    "query_value": query_value,
                    "space_type": self._script_space_types.get(
                        similarity_function_type, "l2"
                    ),
                },
            }
        exact_body = {
            **body,
            "query": {
                "script_score": {
                    "query": {"bool": {"filter": filter_clauses}},
                    "script": script,
                }
            },
        }
        if max_distance is not None:
            min_score = self._distance_to_score(similarity_function_type, max_distance)
        if min_score is not None:
            exact_body["min_score"] = min_score
        # By default OpenSearch answers from the shards it reaches and reports the rest only in _shards: a missing primary
        # would make another row the exact nearest, with no error.
        try:
            response = opensearch_client._search(
                body=exact_body,
                index=index_name,
                options=options,
                params={"allow_partial_search_results": "false"},
            )
        except TransportError as e:
            if e.status_code != 503:
                raise
            raise FeatureStoreException(
                f"The exact search of {index_name} could not reach every shard, so it cannot tell the true nearest neighbors: "
                f"{self._opensearch_reason(e).rstrip('.')}."
            ) from e
        self._check_complete(response, index_name)
        return response

    @staticmethod
    def _check_complete(response: dict[str, Any], index_name: str) -> None:
        """Raise when an exact search covers only some of the index."""
        reason = VectorDbClient._incomplete_reason(response)
        if reason:
            raise FeatureStoreException(
                f"The exact search of {index_name} {reason}, so it cannot tell the true nearest neighbors. "
                "Retry when the index is healthy, or with a longer timeout in options."
            )

    @staticmethod
    def _warn_when_incomplete(response: dict[str, Any], index_name: str) -> None:
        reason = VectorDbClient._incomplete_reason(response)
        if reason:
            _logger.warning(
                "The search of %s %s, so nearer neighbors can be missing.",
                index_name,
                reason,
            )

    @staticmethod
    def _incomplete_reason(response: dict[str, Any]) -> str | None:
        """How a search covers only some of the index, which OpenSearch reports without an error."""
        if response.get("timed_out"):
            return "timed out"
        shards = response.get("_shards") or {}
        total = shards.get("total", 0)
        # Skipped shards are counted as successful.
        if shards.get("successful", total) < total:
            return f"reached {shards.get('successful')} of {total} shards"
        return None

    @staticmethod
    def _opensearch_reason(error: TransportError) -> str:
        info = error.info.get("error") if isinstance(error.info, dict) else None
        if isinstance(info, dict):
            cause = (info.get("root_cause") or [info])[0]
            # A search failure can carry its reason only in caused_by, as a 503 for unavailable shards does.
            while not cause.get("reason") and isinstance(cause.get("caused_by"), dict):
                cause = cause["caused_by"]
            return str(cause.get("reason") or error.error)
        return str(error.error)

    def _knn_search(
        self,
        opensearch_client: ProjectOpenSearchClient,
        feature_store_id: int,
        index_name: str,
        col_name: str,
        knn: dict[str, Any],
        filter_clauses: list[dict[str, Any]],
        body: dict[str, Any],
        options: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """Run a k-NN search of `col_name`, with the filters inside the knn clause where its engine takes them.

        OpenSearch 1.x cannot parse a filter inside the knn clause, yet a Hopsworks 5.1 central cluster creates faiss fields on the OpenSearch 1.3 of a 5.0 satellite cluster.
        A search refused for that is run again with the filters outside the clause, as are the searches of the field for the next few minutes.
        """
        key = (feature_store_id, index_name, col_name)
        refused_fields = VectorDbClient._knn_filter_refused_until.get(
            opensearch_client, {}
        )
        refused_until = refused_fields.get(key)
        filter_inside = (
            refused_until is None or time.monotonic() >= refused_until
        ) and self._supports_knn_filter(
            opensearch_client, feature_store_id, index_name, col_name
        )
        try:
            results = opensearch_client._search(
                body={
                    **body,
                    "query": self._knn_query(
                        col_name, knn, filter_clauses, filter_inside
                    ),
                },
                index=index_name,
                options=options,
            )
            if filter_inside:
                refused_fields.pop(key, None)
            return results
        except VectorDatabaseException as e:
            if not filter_inside or not self._is_knn_filter_refusal(e):
                raise
        _logger.debug(
            "OpenSearch refused a filter inside the knn clause of %s in %s",
            col_name,
            index_name,
        )
        VectorDbClient._keep_knn_filter_outside(opensearch_client, key)
        return opensearch_client._search(
            body={
                **body,
                "query": self._knn_query(col_name, knn, filter_clauses, False),
            },
            index=index_name,
            options=options,
        )

    @staticmethod
    def _knn_query(
        col_name: str,
        knn: dict[str, Any],
        filter_clauses: list[dict[str, Any]],
        filter_inside: bool,
    ) -> dict[str, Any]:
        if filter_inside:
            return {
                "knn": {col_name: {**knn, "filter": {"bool": {"must": filter_clauses}}}}
            }
        # The filters apply to the k nearest, so fewer than k can match.
        # In filter context they do not add to the score, which the returned distance is computed from.
        return {"bool": {"must": [{"knn": {col_name: knn}}], "filter": filter_clauses}}

    @staticmethod
    def _is_knn_filter_refusal(exception: VectorDatabaseException) -> bool:
        # The OpenSearch client wrapper raises the RequestError as a VectorDatabaseException chained to it.
        cause = exception.__cause__
        if not isinstance(cause, RequestError) or cause.error != "parsing_exception":
            return False
        error = cause.info.get("error") if isinstance(cause.info, dict) else None
        return isinstance(error, dict) and (
            "[knn] unknown token [START_OBJECT] after [filter]"
            in str(error.get("reason", ""))
        )

    def _supports_knn_filter(
        self,
        opensearch_client: ProjectOpenSearchClient,
        feature_store_id: int,
        index_name: str,
        col_name: str,
    ) -> bool:
        """Whether the k-NN engine of the field accepts a filter inside the knn clause.

        Decided per field, not per index: a default project index created before Hopsworks 5.1 keeps its nmslib fields and gets faiss fields from feature groups created since.
        A field without `method` was created by Hopsworks 3.7 and is on nmslib too.
        When the mapping cannot be read or does not show the field, the filter stays where it was, which at first is inside the knn clause, as for every field created since 5.1.
        A refused or missing mapping is remembered, so it is not read again for every search; other failures are not.
        An engine without support is remembered for some minutes, in `_knn_filter_refused_until`.
        """
        key = (feature_store_id, index_name, col_name)
        fields = VectorDbClient._field_knn_filter.setdefault(opensearch_client, {})
        if key not in fields:
            was_outside = key in VectorDbClient._knn_filter_refused_until.get(
                opensearch_client, {}
            )
            try:
                response = opensearch_client._get_field_mapping(
                    index=index_name, field=col_name
                )
            except (FeatureStoreException, VectorDatabaseException, TransportError):
                _logger.debug(
                    "Could not read the mapping of %s in %s", col_name, index_name
                )
                return not was_outside
            if response is None:
                _logger.debug("No readable mapping of %s in %s", col_name, index_name)
                if was_outside:
                    VectorDbClient._keep_knn_filter_outside(opensearch_client, key)
                    return False
                fields[key] = True
                return True
            mapping = next(
                (
                    index_mapping["mappings"][col_name]["mapping"][col_name]
                    for index_mapping in response.values()
                    if col_name in index_mapping.get("mappings", {})
                ),
                None,
            )
            if mapping is None:
                return not was_outside
            if mapping.get("method", {}).get("engine") not in self._knn_filter_engines:
                VectorDbClient._keep_knn_filter_outside(opensearch_client, key)
                return False
            fields[key] = True
        return fields[key]

    @classmethod
    def _keep_knn_filter_outside(
        cls, opensearch_client: ProjectOpenSearchClient, key: tuple[int, str, str]
    ) -> None:
        cls._knn_filter_refused_until.setdefault(opensearch_client, {})[key] = (
            time.monotonic() + cls._knn_filter_refused_seconds
        )

    def _convert_to_pandas_type(self, schema, result):
        for feature in schema:
            feature_name = feature.name
            feature_type = feature.type.lower()
            feature_value = result.get(feature_name)
            if feature_value is None:
                continue
            if feature_type == "date":
                result[feature_name] = datetime.fromtimestamp(
                    feature_value // 10**3, tz=timezone.utc
                ).date()
            elif feature_type == "timestamp":
                # true division so sub-second precision survives, e.g. timestamp(3)
                result[feature_name] = datetime.fromtimestamp(
                    feature_value / 10**3, tz=timezone.utc
                ).replace(tzinfo=None)
            elif feature_type == "binary" or (
                feature.is_complex() and feature not in self._embedding_features
            ):
                result[feature_name] = base64.b64decode(feature_value)
        return result

    def _check_filter(self, filter, fg):
        # Only None is no filter: a bool is a comparison that never became a filter, and searching unfiltered for it would return rows the caller asked to exclude.
        if filter is None:
            return
        if isinstance(filter, bool):
            raise FeatureStoreException(
                f"filter is `{filter}`, not a `Filter` or `Logic`: the comparison was made on "
                "something that is not a feature. "
                "`fg.<name>` is the feature group's own attribute when the two share a name "
                "(such as `subject`, `name`, `version` or `description`); "
                'use `fg["<name>"]` or `fg.get_feature("<name>")` to build the filter.'
            )
        if isinstance(filter, Filter):
            if filter.feature.feature_group_id != fg.id:
                raise FeatureStoreException(
                    f"filter feature should be from feature group '{fg.name}' version '{fg.version}'"
                )
        elif isinstance(filter, Logic):
            self._check_filter(filter.get_right_filter_or_logic(), fg)
            self._check_filter(filter.get_left_filter_or_logic(), fg)
        else:
            raise FeatureStoreException("filter should be of type `Filter` or `Logic`")

    def _get_query_filter(self, filter, col_prefix=None, phrases=None):
        if not filter:
            return []
        if phrases is None:
            phrases = self._phrase_grants(filter)
        if isinstance(filter, Filter):
            return [self._convert_filter(filter, col_prefix, phrases)]
        if isinstance(filter, Logic):
            if filter.type == Logic.SINGLE:
                return self._get_query_filter(
                    filter.get_left_filter_or_logic(), col_prefix, phrases
                ) or self._get_query_filter(
                    filter.get_right_filter_or_logic(), col_prefix, phrases
                )
            if filter.type == Logic.AND:
                return [
                    {
                        "bool": {
                            "must": (
                                self._get_query_filter(
                                    filter.get_left_filter_or_logic(),
                                    col_prefix,
                                    phrases,
                                )
                                + self._get_query_filter(
                                    filter.get_right_filter_or_logic(),
                                    col_prefix,
                                    phrases,
                                )
                            )
                        }
                    }
                ]
            if filter.type == Logic.OR:
                return [
                    {
                        "bool": {
                            "should": (
                                self._get_query_filter(
                                    filter.get_left_filter_or_logic(),
                                    col_prefix,
                                    phrases,
                                )
                                + self._get_query_filter(
                                    filter.get_right_filter_or_logic(),
                                    col_prefix,
                                    phrases,
                                )
                            ),
                            "minimum_should_match": 1,
                        }
                    }
                ]
            raise FeatureStoreException(f"filter type {filter.type} not defined.")

        raise FeatureStoreException("filter should be of type `Filter` or `Logic`")

    def _convert_filter(self, filter, col_prefix=None, phrases=None):
        condition = filter.condition
        if col_prefix:
            feature_name = col_prefix + filter.feature.name
        else:
            feature_name = filter.feature.name

        # Get feature type for value conversion
        feature_type = filter.feature.type.lower()

        # Convert filter value based on feature type
        converted_value = self._convert_filter_value(
            filter.value, feature_type, condition
        )

        if feature_type == "string":
            text_query = self._convert_string_filter(
                feature_name,
                condition,
                converted_value,
                by_phrase=phrases is None or id(filter) in phrases,
            )
            if text_query is not None:
                return text_query

        if condition == Filter.EQ:
            return {"term": {feature_name: converted_value}}
        if condition == filter.NE:
            return {"bool": {"must_not": [{"term": {feature_name: converted_value}}]}}
        if condition == filter.IN:
            return {"terms": {feature_name: converted_value}}
        if condition == filter.LK:
            # LIKE condition uses string value, no conversion needed
            return {
                "wildcard": {feature_name: {"value": "*" + str(filter.value) + "*"}}
            }
        if condition in self._filter_map:
            return {
                "range": {feature_name: {self._filter_map[condition]: converted_value}}
            }
        raise FeatureStoreException("Filter condition not defined.")

    # The subfield holding a string feature's whole value, which the backend maps beside its words.
    _EXACT_SUBFIELD = "keyword"
    # Each phrase is a clause of its own, and OpenSearch refuses a query of more than 1024 clauses.
    _MAX_PHRASES = 256

    def _phrase_grants(self, filter) -> frozenset[int]:
        """The memberships on string features in `filter`, by `id`, that compare a row without the whole value by phrase.

        OpenSearch counts the clauses of a query together, so one filter has `_MAX_PHRASES` phrases in all.
        They go to the shortest lists first, and to every list of a length or to none of that length, so that a filter is the same query however its parts are ordered.
        A list that the filter holds in several places is written out in each of them, so it costs its phrases once per place, whether the places share one `Filter` object or hold equal ones.
        A list left without them compares such rows by single words, as it did before, which a warning says.
        """
        sizes: dict[int, int] = {}
        places: dict[int, int] = {}
        pending = [filter]
        while pending:
            node = pending.pop()
            if isinstance(node, Logic):
                pending += [
                    node.get_left_filter_or_logic(),
                    node.get_right_filter_or_logic(),
                ]
            elif (
                isinstance(node, Filter)
                and node.condition == Filter.IN
                and node.feature.type.lower() == "string"
            ):
                values = self._convert_filter_value(node.value, "string", Filter.IN)
                values = values if isinstance(values, list) else [values]
                sizes[id(node)] = len({str(item) for item in values})
                places[id(node)] = places.get(id(node), 0) + 1
        granted: set[int] = set()
        left = self._MAX_PHRASES
        for size in sorted(set(sizes.values())):
            same = [node for node, count in sizes.items() if count == size]
            cost = size * sum(places[node] for node in same)
            if cost > left:
                break
            granted.update(same)
            left -= cost
        if len(granted) < len(sizes):
            warnings.warn(
                f"The filter holds more than {self._MAX_PHRASES} string values in its `isin` lists. "
                "Its longest lists compare a row that holds no whole value (a value longer than 256 characters, "
                "or a string feature mapped before Hopsworks 5.3) by single words, so they do not find such a row "
                "by a value of several words.",
                stacklevel=2,
            )
        return frozenset(granted)

    @staticmethod
    def _as_text(value) -> str:
        """The text a string feature is compared with.

        JSON would send `true` where the index holds `True`, and `str` of a string enum is its name, where JSON sends its value.
        """
        return value if isinstance(value, str) else str(value)

    def _convert_string_filter(self, feature_name, condition, value, by_phrase=True):
        """The query for an equality, a membership or a `like` on a string feature; None for another condition.

        OpenSearch holds a string feature as lower-case words, and for rows indexed since the backend maps it, its whole value beside them in a `keyword` subfield.
        A row with the subfield is compared with the whole value.
        A row without it, indexed before the subfield existed or longer than the subfield takes, is compared with the words: every word of the value in order for an equality, as `term` on words found no value of several words, and one word for a `like`.
        A membership compares such a row with a phrase per value when `by_phrase` (`_phrase_grants`), and with single words otherwise, as it did before.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If a value is None, which no string equals.
        """
        exact = f"{feature_name}.{self._EXACT_SUBFIELD}"

        def text(item):
            if item is None:
                raise FeatureStoreException(
                    f"A similarity search filter cannot compare the string feature '{feature_name}' with None."
                )
            return self._as_text(item)

        def either(on_whole_value, on_words):
            return {
                "bool": {
                    "should": [
                        on_whole_value,
                        {
                            "bool": {
                                "must": [on_words],
                                "must_not": [{"exists": {"field": exact}}],
                            }
                        },
                    ],
                    "minimum_should_match": 1,
                }
            }

        if condition in (Filter.EQ, Filter.NE):
            value = text(value)
            equal = either(
                {"term": {exact: value}}, {"match_phrase": {feature_name: value}}
            )
            return equal if condition == Filter.EQ else {"bool": {"must_not": [equal]}}
        if condition == Filter.IN:
            values = value if isinstance(value, list) else [value]
            # A repeated value would spend the allowance without changing the answer.
            values = list(dict.fromkeys(text(item) for item in values))
            if not values:
                # An empty `should` matches every row, and no value is in an empty list.
                return {"match_none": {}}
            if not by_phrase:
                on_words = {"terms": {feature_name: values}}
            else:
                on_words = {
                    "bool": {
                        "should": [
                            {"match_phrase": {feature_name: item}} for item in values
                        ],
                        "minimum_should_match": 1,
                    }
                }
            return either({"terms": {exact: values}}, on_words)
        if condition == Filter.LK:
            pattern = {"value": "*" + text(value) + "*"}
            return either(
                {"wildcard": {exact: pattern}}, {"wildcard": {feature_name: pattern}}
            )
        return None

    def _convert_filter_value(self, value, feature_type, condition):
        """Convert filter value based on feature type for OpenSearch compatibility."""
        # Handle IN condition - value might be a JSON string or a list
        if condition == Filter.IN:
            # Parse JSON string if needed (as created by Feature.isin())
            if isinstance(value, str):
                with contextlib.suppress(json.JSONDecodeError, TypeError):
                    value = json.loads(value)

            # Convert list items
            if isinstance(value, list):
                converted_list = []
                for item in value:
                    converted_list.append(
                        self._convert_filter_value(item, feature_type, Filter.EQ)
                    )
                return converted_list

        # Handle boolean type
        if feature_type == "boolean":
            if isinstance(value, bool):
                if value:
                    return 1
                return 0
            if isinstance(value, str):
                if value.lower() == "true":
                    return 1
                if value.lower() == "false":
                    return 0
            else:
                raise FeatureStoreException(f"Invalid boolean value: {value}")

        # Handle timestamp type
        elif feature_type == "timestamp":
            # Convert timestamp strings to epoch milliseconds for OpenSearch
            if isinstance(value, str):
                # Convert timestamp string to epoch milliseconds
                return _convert_event_time_to_timestamp(value)
            # If already int (epoch milliseconds), return as-is
            return value

        # For other types, return value as-is
        return value

    def _rewrite_result_key(self, result_map, key_map):
        new_map = {}
        for key, value in result_map.items():
            new_key = key_map.get(key)
            if new_key is None:
                raise FeatureStoreException(
                    f"Feature '{key}' from embedding feature group is not found in the query"
                )
            new_map[new_key] = value
        return new_map

    def _read_many(
        self,
        fg_id,
        schema,
        key_sets: list[dict],
        index_name=None,
    ) -> list[list[dict]]:
        """Read one exact-key result set per entry, in one round trip.

        The searches are the queries `_read(keys=...)` builds one at a time, sent together and answered in order, so the results line up with `key_sets` by position.
        An entry that matched nothing keeps its place as an empty list.
        """
        if not key_sets:
            return []
        if fg_id not in self._fg_vdb_col_fg_col_map:
            raise FeatureStoreException("Provided fg does not have embedding.")
        if not index_name:
            index_name = self._get_vector_db_index_name(fg_id)
        opensearch_client = OpenSearchClientSingleton(
            feature_store_id=self._fg_embedding_map[
                fg_id
            ].feature_group.feature_store_id
        )
        source = list(self._fg_vdb_col_fg_col_map.get(fg_id).keys())
        body = []
        for keys in key_sets:
            body.append({"index": index_name})
            body.append(
                {
                    "query": self._key_query(fg_id, schema, keys),
                    "_source": source,
                }
            )
        responses = opensearch_client._multi_search(body=body)["responses"]
        return [
            [
                self._convert_to_pandas_type(
                    schema,
                    self._rewrite_result_key(
                        item["_source"], self._fg_vdb_col_td_col_map[fg_id]
                    ),
                )
                for item in response.get("hits", {}).get("hits", [])
                if self._holds_keys(fg_id, schema, keys, item["_source"])
            ]
            for keys, response in zip(key_sets, responses, strict=True)
        ]

    def _key_query(self, fg_id, schema, keys: dict) -> dict:
        """The query for the rows with these key values: a string is compared whole, like in a filter."""
        types = {feature.name: feature.type for feature in schema}
        must = []
        for name, value in keys.items():
            field = self._fg_col_vdb_col_map[fg_id].get(name)
            if field is None:
                raise FeatureStoreException(
                    f"Feature '{name}' from embedding feature group is not found in the query"
                )
            if (types.get(name) or "").lower() == "string":
                must.append(self._convert_string_filter(field, Filter.EQ, value))
            else:
                must.append({"match": {field: value}})
        return {"bool": {"must": must}}

    def _holds_keys(self, fg_id, schema, keys: dict, source: dict) -> bool:
        """Whether a document has the string keys asked for.

        A document without the `keyword` subfield is found by the words of its key, so a longer key that holds them is found too.
        """
        types = {feature.name: (feature.type or "").lower() for feature in schema}
        return all(
            source.get(self._fg_col_vdb_col_map[fg_id][name]) == self._as_text(value)
            for name, value in keys.items()
            if types.get(name) == "string"
        )

    def _read(
        self,
        fg_id,
        schema,
        keys=None,
        pk=None,
        index_name=None,
        n=10,
        filter: Filter | Logic = None,
    ):
        if fg_id not in self._fg_vdb_col_fg_col_map:
            raise FeatureStoreException("Provided fg does not have embedding.")
        if not index_name:
            index_name = self._get_vector_db_index_name(fg_id)
        opensearch_client = OpenSearchClientSingleton(
            feature_store_id=self._fg_embedding_map[
                fg_id
            ].feature_group.feature_store_id
        )
        if keys:
            # Do not add filter query to keys match query
            query = {"query": self._key_query(fg_id, schema, keys)}
        else:
            if not pk:
                raise FeatureStoreException("No pk provided.")

            if filter is not None:
                self._check_filter(filter, self._fg_embedding_map[fg_id].feature_group)
                filter_query = self._get_query_filter(
                    filter,
                    self._fg_embedding_map[
                        fg_id
                    ].feature_group.embedding_index.col_prefix,
                )
            else:
                filter_query = []
            query = {
                "query": {"bool": {"must": [{"exists": {"field": pk}}] + filter_query}},
                "size": n,
            }
            if n is None:
                if VectorDbClient._index_result_limit_n.get(index_name) is None:
                    try:
                        query["size"] = 2**31 - 1
                        with _expecting_refusal():
                            opensearch_client._search(body=query, index=index_name)
                    except VectorDatabaseException as e:
                        if (
                            e.reason
                            == VectorDatabaseException.REQUESTED_NUM_RESULT_TOO_LARGE
                            and e.info.get(
                                VectorDatabaseException.REQUESTED_NUM_RESULT_TOO_LARGE_INFO_N
                            )
                        ):
                            VectorDbClient._index_result_limit_n[index_name] = (
                                e.info.get(
                                    VectorDatabaseException.REQUESTED_NUM_RESULT_TOO_LARGE_INFO_N
                                )
                            )
                        else:
                            raise e
                query["size"] = VectorDbClient._index_result_limit_n.get(index_name)
        query["_source"] = list(self._fg_vdb_col_fg_col_map.get(fg_id).keys())
        results = opensearch_client._search(body=query, index=index_name)
        # https://opensearch.org/docs/latest/search-plugins/knn/approximate-knn/#spaces
        return [
            self._convert_to_pandas_type(
                schema,
                self._rewrite_result_key(
                    item["_source"], self._fg_vdb_col_td_col_map[fg_id]
                ),
            )
            for item in results["hits"]["hits"]
            if not keys or self._holds_keys(fg_id, schema, keys, item["_source"])
        ]

    @staticmethod
    def _read_feature_group(
        feature_group: hsfs.feature_group.FeatureGroup,
        n: int = None,
        filter: Filter | Logic = None,
    ) -> list:
        if feature_group.embedding_index:
            vector_db_client = VectorDbClient(feature_group.select_all())
            results = vector_db_client._read(
                feature_group.id,
                feature_group.columns,
                pk=feature_group.embedding_index.col_prefix
                + feature_group.primary_key[0],
                index_name=feature_group.embedding_index.index_name,
                n=n,
                filter=filter,
            )
            return [
                VectorDbClient._row(result, feature_group.columns) for result in results
            ]
        raise FeatureStoreException("Feature group does not have embedding.")

    @staticmethod
    def _row(result: dict, features) -> list:
        """The values of a document in the order of the features, None where the document holds none.

        A row written before a feature was appended holds no value for it.
        """
        return [result.get(feature.name) for feature in features]

    def _count(self, fg, options=None):
        query = {
            "query": {
                "bool": {
                    "must": [{"exists": {"field": self._fg_id_to_vdb_pks[fg.id][0]}}]
                }
            },
        }
        return OpenSearchClientSingleton(feature_store_id=fg.feature_store_id)._count(
            self._get_vector_db_index_name(fg.id), query, options=options
        )

    def _get_vector_db_index_name(self, fg_id):
        embedding = self._fg_embedding_map.get(fg_id)
        if embedding is None:
            raise ValueError("No embedding fg available.")
        return embedding.index_name

    def _filter_entry_by_join_index(
        self, entry: dict[str, Any], join_index: int
    ) -> tuple[bool, dict[str, Any]]:
        fg_entry = {}
        complete = True
        for sk in self.serving_key_by_serving_index[join_index]:
            fg_entry[sk.feature_name] = sk._value_in(entry)
            if fg_entry[sk.feature_name] is None:
                complete = False
                break
        return complete, fg_entry

    @property
    def serving_keys(self) -> list[hsfs.serving_key.ServingKey] | None:
        return self._serving_keys

    @property
    def embedding_fg_by_join_index(self):
        return self._embedding_fg_by_join_index

    @property
    def serving_key_by_serving_index(self) -> dict[int, hsfs.serving_key.ServingKey]:
        if len(self._serving_key_by_serving_index) > 0:
            return self._serving_key_by_serving_index

        if self.serving_keys is not None:
            for sk in self.serving_keys:
                self._serving_key_by_serving_index[sk.join_index] = (
                    self._serving_key_by_serving_index.get(sk.join_index, []) + [sk]
                )
        else:
            self._serving_key_by_serving_index = {}
        return self._serving_key_by_serving_index

    @property
    def td_embedding_feature_names(self):
        return self._td_embedding_feature_names
