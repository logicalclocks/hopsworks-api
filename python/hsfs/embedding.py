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

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

import humps
from hopsworks_apigen import public
from hopsworks_common import client
from hopsworks_common.client.exceptions import FeatureStoreException
from hsfs import util
from hsfs.core.vector_db_client import VectorDbClient


if TYPE_CHECKING:
    from hsfs.feature_group import FeatureGroup
    from hsml.model import Model


@public
class SimilarityFunctionType:
    """Enumeration class representing different types of similarity functions."""

    L2: str = "l2_norm"
    """Represents L2 norm similarity function."""
    COSINE: str = "cosine"
    """Represents cosine similarity function."""
    DOT_PRODUCT: str = "dot_product"
    """Represents dot product similarity function."""
    HAMMING: str = "hamming"
    """The number of differing bits, for embedding features with `data_type="binary"` only."""

    def __init__(self) -> None:
        # Fix for the doc
        raise NotImplementedError("This class should not be instantiated.")


@dataclass
class HsmlModel:
    """Data class storing the metadata of a hsml model."""

    model_registry_id: int
    model_name: str
    model_version: int

    @classmethod
    def from_response_json(cls, json_dict):
        json_decamelized = humps.decamelize(json_dict)

        return cls(
            model_registry_id=json_decamelized.get("model_registry_id"),
            model_name=json_decamelized.get("model_name"),
            model_version=json_decamelized.get("model_version"),
        )

    @classmethod
    def _from_model(cls, model):
        return cls(
            model_registry_id=model.model_registry_id,
            model_name=model.name,
            model_version=model.version,
        )

    # should get from backend because of authorisation check (unshared project etc)
    def _get_model(self):
        try:
            from hsml.model import Model
        except ModuleNotFoundError as err:
            raise FeatureStoreException(
                "Model is attached to embedding feature but hsml library is not installed."
                "Install hsml library before getting the feature group."
            ) from err

        path_params = [
            "project",
            client._get_instance()._project_id,
            "modelregistries",
            self.model_registry_id,
            "models",
            self.model_name + "_" + str(self.model_version),
        ]
        query_params = {"expand": "trainingdatasets"}

        model_json = client._get_instance()._send_request(
            "GET", path_params, query_params
        )
        return Model.from_response_json(model_json)

    def json(self):
        return json.dumps(self, cls=util.Encoder)

    def to_dict(self):
        return {
            "modelRegistryId": self.model_registry_id,
            "modelName": self.model_name,
            "modelVersion": self.model_version,
        }


@public
class EmbeddingFeature:
    """Represents an embedding feature.

    Parameters:
        name: The name of the embedding feature.
        dimension: The dimensionality of the embedding feature.
        similarity_function_type:
            The type of similarity function used for the embedding feature.
            Available functions are `L2`, `COSINE`, `DOT_PRODUCT` and, for binary vectors, `HAMMING`.
        model: A Model in hsml.
        feature_group: The feature group object that contains the embedding feature.
        embedding_index: The index for managing embedding features.
        engine: The k-NN library that builds and searches the HNSW graph, `faiss` by default.
        m: How many neighbors each vector links to in the HNSW graph.
        ef_construction: How many candidates the graph build considers for each vector's neighbors.
        ef_search: How many candidates a search keeps, unless the search passes its own.
        mode: Whether OpenSearch searches the vectors in memory or keeps full-precision vectors on disk.
        compression_level: How much smaller than 32-bit floats the vectors are kept in memory.
        data_type: The type of each component of the vectors: `float` by default, `byte` or `binary`.
    """

    _DATA_TYPES = ("float", "byte", "binary")
    _ENGINES = ("faiss", "lucene")
    _MODES = ("in_memory", "on_disk")
    _COMPRESSION_LEVELS = ("1x", "2x", "4x", "8x", "16x", "32x")

    def __init__(
        self,
        name: str | None = None,
        dimension: int | None = None,
        similarity_function_type: SimilarityFunctionType = SimilarityFunctionType.L2,
        model: Model | None = None,
        feature_group: FeatureGroup | None = None,
        embedding_index: EmbeddingIndex | None = None,
        engine: Literal["faiss", "lucene"] | None = None,
        m: int | None = None,
        ef_construction: int | None = None,
        ef_search: int | None = None,
        mode: Literal["in_memory", "on_disk"] | None = None,
        compression_level: Literal["1x", "2x", "4x", "8x", "16x", "32x"] | None = None,
        data_type: Literal["float", "byte", "binary"] | None = None,
    ):
        self._name = name
        self._dimension = dimension
        self._similarity_function_type = similarity_function_type
        self._model = model
        self._feature_group = feature_group
        self._embedding_index = embedding_index
        self._engine = self._check_choice("engine", engine, self._ENGINES)
        self._m = m
        self._ef_construction = ef_construction
        self._ef_search = ef_search
        self._mode = self._check_choice("mode", mode, self._MODES)
        self._compression_level = self._check_choice(
            "compression_level", compression_level, self._COMPRESSION_LEVELS
        )
        self._data_type = self._check_choice("data_type", data_type, self._DATA_TYPES)

    @staticmethod
    def _check_choice(option: str, value: str | None, choices: tuple[str, ...]):
        # The backend refuses an unknown value with a bare deserialization error, so it is named here.
        if value is not None and value not in choices:
            raise ValueError(
                f"{option} must be one of {', '.join(choices)}, got {value!r}."
            )
        return value

    @classmethod
    def from_response_json(cls, json_dict):
        json_decamelized = humps.decamelize(json_dict)
        hsml_model_json = json_decamelized.get("model")
        hsml_model = (
            HsmlModel.from_response_json(hsml_model_json)._get_model()
            if hsml_model_json
            else None
        )

        return cls(
            name=json_decamelized.get("name"),
            dimension=json_decamelized.get("dimension"),
            similarity_function_type=json_decamelized.get("similarity_function_type"),
            model=hsml_model,
            engine=json_decamelized.get("engine"),
            m=json_decamelized.get("m"),
            ef_construction=json_decamelized.get("ef_construction"),
            ef_search=json_decamelized.get("ef_search"),
            mode=json_decamelized.get("mode"),
            compression_level=json_decamelized.get("compression_level"),
            data_type=json_decamelized.get("data_type"),
        )

    @public
    @property
    def name(self):
        """str: The name of the embedding feature."""
        return self._name

    @public
    @property
    def dimension(self) -> int:
        """The dimensionality of the embedding feature."""
        return self._dimension

    @public
    @property
    def similarity_function_type(self) -> SimilarityFunctionType:
        """SimilarityFunctionType: The type of similarity function used for the embedding feature."""
        return self._similarity_function_type

    @public
    @property
    def model(self) -> Model | None:
        """The Model in hsml."""
        return self._model

    @public
    @property
    def engine(self) -> str | None:
        """The k-NN library that builds and searches the HNSW graph; `None` is `faiss`."""
        return self._engine

    @public
    @property
    def m(self) -> int | None:
        """How many neighbors each vector links to in the HNSW graph; `None` is OpenSearch's default of 16."""
        return self._m

    @public
    @property
    def ef_construction(self) -> int | None:
        """How many candidates the graph build considers for each vector's neighbors; `None` is OpenSearch's default."""
        return self._ef_construction

    @public
    @property
    def ef_search(self) -> int | None:
        """How many candidates a search keeps unless it passes its own; `None` is OpenSearch's default of 100."""
        return self._ef_search

    @public
    @property
    def mode(self) -> str | None:
        """Whether the vectors are searched in memory or kept at full precision on disk; `None` is `in_memory`."""
        return self._mode

    @public
    @property
    def compression_level(self) -> str | None:
        """How much smaller than 32-bit floats the vectors are kept in memory; `None` is OpenSearch's default for the mode."""
        return self._compression_level

    @public
    @property
    def data_type(self) -> str | None:
        """The type of each component of the vectors: `float`, `byte` or `binary`; `None` is `float`."""
        return self._data_type

    @public
    @property
    def feature_group(self) -> FeatureGroup | None:
        """The feature group object that contains the embedding feature."""
        return self._feature_group

    @feature_group.setter
    def feature_group(self, feature_group: FeatureGroup) -> None:
        """Set the feature group object that contains the embedding feature.

        Parameters:
            feature_group: The feature group object.
        """
        self._feature_group = feature_group

    @public
    @property
    def embedding_index(self) -> EmbeddingIndex | None:
        """The index for managing embedding features."""
        return self._embedding_index

    @embedding_index.setter
    def embedding_index(self, embedding_index: EmbeddingIndex) -> None:
        """Set the index for managing embedding features.

        Parameters:
            embedding_index: The embedding index object.
        """
        self._embedding_index = embedding_index

    def json(self):
        """Serialize the EmbeddingFeature object to a JSON string."""
        return json.dumps(self, cls=util.Encoder)

    def to_dict(self) -> dict:
        """Convert the EmbeddingFeature object to a dictionary.

        Returns:
            A dictionary representation of the EmbeddingFeature object.
        """
        d = {
            "name": self._name,
            "dimension": self._dimension,
            "similarityFunctionType": self._similarity_function_type,
        }
        if self._model:
            d["model"] = HsmlModel._from_model(self._model)
        # Only the options that are set, so a backend without them sees the same request as before.
        for key, value in (
            ("engine", self._engine),
            ("m", self._m),
            ("efConstruction", self._ef_construction),
            ("efSearch", self._ef_search),
            ("mode", self._mode),
            ("compressionLevel", self._compression_level),
            ("dataType", self._data_type),
        ):
            if value is not None:
                d[key] = value
        return d

    def __repr__(self):
        return self.json()


@public
class EmbeddingIndex:
    """Represents an index for managing embedding features.

    Parameters:
        index_name:
            The name of the embedding index.
            The name of the project index is used if not provided.
        features: A list of the features that contain embeddings that should be indexed for similarity search.
        col_prefix:
            The prefix to be added to column names when using project index.
            It is managed by Hopsworks and should not be provided.
        num_shards:
            How many shards the index is split into, to spread a large index and its searches over the OpenSearch nodes.
            Only for an index of the feature group's own, so `index_name` is required.
        num_replicas:
            How many copies of each shard OpenSearch keeps on other nodes.
            Only for an index of the feature group's own, so `index_name` is required.

    Example:
        ```python
        embedding_index = EmbeddingIndex()
        embedding_index.add_embedding(name="user_vector", dimension=256)
        embeddings = embedding_index.get_embeddings()

        # a large index of its own, with a denser graph and vectors compressed 32x in memory
        embedding_index = EmbeddingIndex(index_name="products", num_shards=3)
        embedding_index.add_embedding(
            name="product_vector",
            dimension=1024,
            m=32,
            ef_construction=256,
            mode="on_disk",
        )
        ```
    """

    def __init__(
        self,
        index_name: str | None = None,
        features: list[EmbeddingFeature] | None = None,
        col_prefix: str | None = None,
        num_shards: int | None = None,
        num_replicas: int | None = None,
    ):
        self._index_name = index_name
        self._num_shards = num_shards
        self._num_replicas = num_replicas
        if features is None:
            self._features = {}
        else:
            self._features = {feat.name: feat for feat in features}
        self._feature_group = None
        self._col_prefix = col_prefix
        self._vector_db_client = None

    @public
    def add_embedding(
        self,
        name: str,
        dimension: int,
        similarity_function_type: SimilarityFunctionType = SimilarityFunctionType.L2,
        model: Model | None = None,
        *,
        engine: Literal["faiss", "lucene"] | None = None,
        m: int | None = None,
        ef_construction: int | None = None,
        ef_search: int | None = None,
        mode: Literal["in_memory", "on_disk"] | None = None,
        compression_level: Literal["1x", "2x", "4x", "8x", "16x", "32x"] | None = None,
        data_type: Literal["float", "byte", "binary"] | None = None,
    ):
        """Adds a new embedding feature to the index.

        The index options decide how the embedding feature is searched, and are fixed once the feature group is created.
        Options left out take OpenSearch's defaults, which suit most indexes up to a few million vectors.

        Example:
            ```python
            embedding_index = EmbeddingIndex()
            embedding_index.add_embedding(name="user_vector", dimension=256)

            # Attach a hsml model to the embedding feature
            embedding_index = EmbeddingIndex()
            embedding_index.add_embedding(name="user_vector", dimension=256, model=hsml_model)

            # Higher recall for high-dimensional embeddings, at more memory and a slower build
            embedding_index.add_embedding(name="doc_vector", dimension=1536, m=32, ef_construction=256)

            # Half the memory: vectors kept as 16-bit floats
            embedding_index.add_embedding(name="item_vector", dimension=768, compression_level="2x")

            # Quantized embeddings: integers from -128 to 127
            embedding_index.add_embedding(name="int8_vector", dimension=768, data_type="byte")

            # 256-bit binary codes, stored as 32 integers of 8 bits each and compared by Hamming distance
            embedding_index.add_embedding(
                name="code",
                dimension=256,
                similarity_function_type=SimilarityFunctionType.HAMMING,
                data_type="binary",
            )
            ```

        Parameters:
            name: The name of the embedding feature.
            dimension: The dimensionality of the embedding feature.
            similarity_function_type: The type of similarity function to be used.
            model: `hsml.model.Model | None` The hsml model used to generate the embedding.
            engine:
                The k-NN library that builds and searches the HNSW graph.
                `faiss`, the default, scales furthest and supports every compression level.
                `lucene` is efficient for smaller indexes and searches that filter out most rows.
            m:
                How many neighbors each vector links to in the HNSW graph, at least 2.
                Higher finds more of the true nearest neighbors, especially for high-dimensional embeddings, at more memory and a slower build.
                OpenSearch's default is 16.
            ef_construction:
                How many candidates the graph build considers for each vector's neighbors.
                Higher builds a better graph and slows down ingestion.
            ef_search:
                How many candidates a search keeps while walking the graph, unless the search passes its own `ef_search`.
                Higher finds more of the true nearest neighbors and is slower; OpenSearch's default is 100.
                The `lucene` engine takes it only per search.
            mode:
                `in_memory` searches full-precision vectors held in memory.
                `on_disk` holds vectors compressed 32x in memory and rescores the candidates from full-precision vectors on disk, for large indexes on a memory budget.
            compression_level:
                How much smaller than 32-bit floats the vectors are kept in memory: `1x`, `2x`, `4x`, `8x`, `16x` or `32x`.
                Which levels an engine takes depends on the OpenSearch version: on OpenSearch 3.8, `faiss` takes all but `4x` and `lucene` takes `1x`, `4x` and `32x`.
            data_type:
                The type of each component of the vectors, for embeddings a model already quantized.
                `float`, the default, takes any number.
                `byte` takes integers from -128 to 127 and uses a quarter of the memory of `float`; under `COSINE` it needs the `lucene` engine.
                `binary` takes bits packed 8 to an integer from -128 to 127, so a vector has `dimension / 8` components, and needs the `HAMMING` similarity function and a `dimension` that is a multiple of 8.
                The feature of a `byte` or `binary` embedding is an array of integers, and the embedding takes no `mode` or `compression_level`.
        """
        self._features[name] = EmbeddingFeature(
            name,
            dimension,
            similarity_function_type,
            model=model,
            engine=engine,
            m=m,
            ef_construction=ef_construction,
            ef_search=ef_search,
            mode=mode,
            compression_level=compression_level,
            data_type=data_type,
        )

    @public
    def get_embedding(self, name: str) -> EmbeddingFeature:
        """Get `EmbeddingFeature` associated with the feature name.

        Parameters:
            name: The name of the embedding feature.

        Returns:
            The `EmbeddingFeature` associated with the name.
        """
        feat = self._features.get(name)
        if feat:
            feat.feature_group = self._feature_group
            feat.embedding_index = self
        return feat

    @public
    def get_embeddings(self) -> list[EmbeddingFeature]:
        """Returns the list of `EmbeddingFeature` objects associated with the index.

        Returns:
            All embedding features in the index.
        """
        for feat in self._features.values():
            feat.feature_group = self._feature_group
            feat.embedding_index = self
        return self._features.values()

    @public
    def count(self, options: dict | None = None) -> int:
        """Count the number of records in the feature group.

        Parameters:
            options:
                The options used for the request to the vector database.
                The keys are attribute values of [`OpensearchRequestOption`][hopsworks_common.core.opensearch.OpensearchRequestOption].

        Returns:
            The number of records in the feature group.

        Raises:
            ValueError: If the feature group is not initialized.
            hopsworks.client.exceptions.FeatureStoreException: If an error occurs during the count operation.
        """
        if self._vector_db_client is None:
            self._vector_db_client = VectorDbClient(self._feature_group.select_all())
        return self._vector_db_client._count(self.feature_group, options=options)

    @classmethod
    def from_response_json(cls, json_dict):
        json_decamelized = humps.decamelize(json_dict)
        return cls(
            index_name=json_decamelized.get("index_name"),
            features=[
                EmbeddingFeature.from_response_json(f)
                for f in json_decamelized.get("features")
            ],
            col_prefix=json_decamelized.get("col_prefix"),
            num_shards=json_decamelized.get("num_shards"),
            num_replicas=json_decamelized.get("num_replicas"),
        )

    @public
    @property
    def feature_group(self) -> FeatureGroup | None:
        """The feature group object that contains the embedding feature."""
        return self._feature_group

    @feature_group.setter
    def feature_group(self, feature_group: FeatureGroup | None) -> None:
        """Set the feature group object that contains the embedding feature.

        Parameters:
            feature_group: The feature group to associate with this embedding index.
        """
        self._feature_group = feature_group

    @public
    @property
    def index_name(self) -> str:
        """The name of the embedding index."""
        return self._index_name

    @public
    @property
    def col_prefix(self) -> str:
        """The prefix to be added to column names."""
        return self._col_prefix

    @public
    @property
    def num_shards(self) -> int | None:
        """How many shards the index is split into; `None` is the OpenSearch cluster's default."""
        return self._num_shards

    @public
    @property
    def num_replicas(self) -> int | None:
        """How many copies of each shard OpenSearch keeps; `None` is the OpenSearch cluster's default."""
        return self._num_replicas

    def json(self):
        """Serialize the EmbeddingIndex object to a JSON string."""
        return json.dumps(self, cls=util.Encoder)

    def to_dict(self) -> dict:
        """Convert the EmbeddingIndex object to a dictionary.

        Returns:
            A dictionary representation of the EmbeddingIndex object.
        """
        d = {
            "indexName": self._index_name,
            "features": [feature.to_dict() for feature in self._features.values()],
            "colPrefix": self._col_prefix,
        }
        if self._num_shards is not None:
            d["numShards"] = self._num_shards
        if self._num_replicas is not None:
            d["numReplicas"] = self._num_replicas
        return d

    def _requested_options(self) -> list[str]:
        """The names of the index options set on the index or any of its embedding features."""
        index_options = [
            name
            for name, value in (
                ("num_shards", self._num_shards),
                ("num_replicas", self._num_replicas),
            )
            if value is not None
        ]
        feature_options = [
            name
            for name in (
                "engine",
                "m",
                "ef_construction",
                "ef_search",
                "mode",
                "compression_level",
                "data_type",
            )
            if any(
                getattr(feature, name) is not None
                for feature in self._features.values()
            )
        ]
        return index_options + feature_options

    def __repr__(self):
        return self.json()
