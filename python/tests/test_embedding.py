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
import pytest
from hsfs.embedding import EmbeddingFeature, EmbeddingIndex, SimilarityFunctionType


class TestEmbeddingIndexOptions:
    def test_index_without_options_sends_the_same_request(self):
        # A backend without the index options must see the request it always got.
        index = EmbeddingIndex()
        index.add_embedding("vector", 3)

        assert index.to_dict() == {
            "indexName": None,
            "features": [
                {
                    "name": "vector",
                    "dimension": 3,
                    "similarityFunctionType": SimilarityFunctionType.L2,
                }
            ],
            "colPrefix": None,
        }

    def test_index_options_are_sent(self):
        index = EmbeddingIndex(index_name="products", num_shards=3, num_replicas=0)
        index.add_embedding(
            "vector",
            1024,
            SimilarityFunctionType.COSINE,
            engine="faiss",
            m=32,
            ef_construction=256,
            ef_search=200,
            mode="on_disk",
            compression_level="32x",
        )

        assert index.to_dict() == {
            "indexName": "products",
            "features": [
                {
                    "name": "vector",
                    "dimension": 1024,
                    "similarityFunctionType": SimilarityFunctionType.COSINE,
                    "engine": "faiss",
                    "m": 32,
                    "efConstruction": 256,
                    "efSearch": 200,
                    "mode": "on_disk",
                    "compressionLevel": "32x",
                }
            ],
            "colPrefix": None,
            "numShards": 3,
            "numReplicas": 0,
        }

    def test_index_options_are_read_back(self):
        index = EmbeddingIndex.from_response_json(
            {
                "indexName": "1__embedding_products",
                "colPrefix": "",
                "numShards": 3,
                "numReplicas": 1,
                "features": [
                    {
                        "name": "vector",
                        "dimension": 8,
                        "similarityFunctionType": "l2_norm",
                        "engine": "lucene",
                        "m": 24,
                        "efConstruction": 128,
                        "mode": "in_memory",
                        "compressionLevel": "4x",
                    },
                    {
                        "name": "plain",
                        "dimension": 4,
                        "similarityFunctionType": "cosine",
                    },
                ],
            }
        )

        assert (index.num_shards, index.num_replicas) == (3, 1)
        tuned = index.get_embedding("vector")
        assert (
            tuned.engine,
            tuned.m,
            tuned.ef_construction,
            tuned.ef_search,
            tuned.mode,
            tuned.compression_level,
        ) == ("lucene", 24, 128, None, "in_memory", "4x")
        plain = index.get_embedding("plain")
        assert (plain.engine, plain.m, plain.mode, plain.compression_level) == (
            None,
            None,
            None,
            None,
        )

    def test_data_type_is_sent_and_read_back(self):
        index = EmbeddingIndex()
        index.add_embedding(
            "code", 256, SimilarityFunctionType.HAMMING, data_type="binary"
        )

        feature = index.to_dict()["features"][0]
        assert (feature["dataType"], feature["similarityFunctionType"]) == (
            "binary",
            "hamming",
        )
        assert index._requested_options() == ["data_type"]
        read_back = EmbeddingIndex.from_response_json(
            {"indexName": "i", "colPrefix": "", "features": [feature]}
        ).get_embedding("code")
        assert (read_back.data_type, read_back.similarity_function_type) == (
            "binary",
            "hamming",
        )

    @pytest.mark.parametrize(
        "kwargs, option",
        [
            ({"engine": "nmslib"}, "engine"),
            ({"data_type": "int8"}, "data_type"),
            ({"mode": "on-disk"}, "mode"),
            ({"compression_level": "64x"}, "compression_level"),
        ],
    )
    def test_unknown_choice_is_refused(self, kwargs, option):
        with pytest.raises(ValueError, match=option):
            EmbeddingFeature("vector", 8, **kwargs)
