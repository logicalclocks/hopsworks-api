#
#   Copyright 2024 Hopsworks AB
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
import copy
import gc
import logging
import math
import time
import weakref
from datetime import datetime
from enum import Enum
from unittest import mock
from unittest.mock import MagicMock

import pytest
from hopsworks_common.core.opensearch import (
    OpenSearchClientSingleton,
    ProjectOpenSearchClient,
)
from hopsworks_common.util import _convert_event_time_to_timestamp
from hsfs.client.exceptions import FeatureStoreException, VectorDatabaseException
from hsfs.constructor.filter import Filter
from hsfs.core import vector_db_client
from hsfs.embedding import EmbeddingIndex
from hsfs.feature import Feature
from hsfs.feature_group import FeatureGroup
from hsfs.serving_key import ServingKey
from opensearchpy.exceptions import (
    AuthenticationException,
    AuthorizationException,
    ConnectionError,
    NotFoundError,
    RequestError,
    TransportError,
)


class TestVectorDbClient:
    embedding_index = EmbeddingIndex("2249__embedding_default_embedding")
    embedding_index.add_embedding("f2", 3)
    embedding_index._col_prefix = ""
    with mock.patch("hopsworks_common.client._get_instance"):
        fg = FeatureGroup("test_fg", 1, 99, id=1, embedding_index=embedding_index)
        f1 = Feature("f1", feature_group=fg, primary=True, type="int")
        f2 = Feature("f2", feature_group=fg, primary=True, type="int")
        f3 = Feature("f3", feature_group=fg, type="int")
        f_bool = Feature("f_bool", feature_group=fg, type="boolean")
        f_ts = Feature("f_ts", feature_group=fg, type="timestamp")
        fg.columns = [f1, f2, f3, f_bool, f_ts]
        # Only filtered on: not one of the columns the searches read back.
        f_str = Feature("f_str", feature_group=fg, type="string")
        fg2 = FeatureGroup("test_fg", 1, 99, id=2)
        fg2.columns = [f1, f2]

    @pytest.fixture(autouse=True)
    def setup_mocks(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="python")
        # Mock the OpenSearchClientSingleton to return a MagicMock instead of creating a real client
        self.mock_os_wrapper = MagicMock()
        self.mock_os_wrapper._search.return_value = {
            "hits": {
                "hits": [
                    {
                        "_index": "2249__embedding_default_embedding",
                        "_type": "_doc",
                        "_id": "2389|4",
                        "_score": 1.0,
                        "_source": {"f1": 4, "f2": [9, 4, 4]},
                    }
                ]
            }
        }
        self.mock_os_wrapper._get_field_mapping.return_value = self._field_mapping(
            "f2", "faiss"
        )
        mocker.patch(
            "hsfs.core.vector_db_client.OpenSearchClientSingleton",
            return_value=self.mock_os_wrapper,
        )
        vector_db_client.VectorDbClient._field_knn_filter.clear()
        vector_db_client.VectorDbClient._knn_filter_refused_until.clear()

        self.query = self.fg.select_all()
        self.target = vector_db_client.VectorDbClient(self.query)
        # _opensearch_client is no longer injected; use wrapper search result

    @pytest.mark.parametrize("value", [0, False, "", None])
    def test_filter_entry_keeps_a_falsy_prefixed_key(self, value):
        self.target._serving_key_by_serving_index = {
            1: [ServingKey(feature_name="id", join_index=1, prefix="r_")]
        }

        complete, entry = self.target._filter_entry_by_join_index(
            {"id": 7, "r_id": value}, 1
        )

        assert entry == {"id": value}
        assert complete is (value is not None)

    @pytest.mark.parametrize(
        "feature_attr, filter_expression, expected_result",
        [
            ("f1", lambda f: None, []),
            ("f1", lambda f: f > 10, [{"range": {"f1": {"gt": 10}}}]),
            ("f1", lambda f: f < 10, [{"range": {"f1": {"lt": 10}}}]),
            ("f1", lambda f: f >= 10, [{"range": {"f1": {"gte": 10}}}]),
            ("f1", lambda f: f <= 10, [{"range": {"f1": {"lte": 10}}}]),
            ("f1", lambda f: f == 10, [{"term": {"f1": 10}}]),
            ("f1", lambda f: f != 10, [{"bool": {"must_not": [{"term": {"f1": 10}}]}}]),
            # IN operator - value should be converted from JSON string to list
            ("f1", lambda f: f.isin([10, 20, 30]), [{"terms": {"f1": [10, 20, 30]}}]),
            ("f1", lambda f: f.like("abc"), [{"wildcard": {"f1": {"value": "*abc*"}}}]),
            # Timestamp type - value should be converted to epoch milliseconds.
            (
                "f_ts",
                lambda f: f > "2024-04-18 12:00:25",
                [
                    {
                        "range": {
                            "f_ts": {
                                "gt": _convert_event_time_to_timestamp(
                                    "2024-04-18 12:00:25"
                                )
                            }
                        }
                    }
                ],
            ),
            # Boolean type - string value "true" should be converted to True
            (
                "f_bool",
                lambda f: f == True,  # noqa: E712
                [{"term": {"f_bool": True}}],
            ),
            # Boolean type with IN operator - JSON array of strings should be converted to list of booleans
            (
                "f_bool",
                lambda f: f.isin([True, False]),
                [{"terms": {"f_bool": [True, False]}}],
            ),
        ],
    )
    def test_get_query_filter(self, feature_attr, filter_expression, expected_result):
        feature = getattr(self, feature_attr)
        filter = filter_expression(feature)
        assert self.target._get_query_filter(filter) == expected_result

    @staticmethod
    def _either(on_whole_value, on_words, field):
        """A string comparison: the whole value where a row has it, else its words."""
        return {
            "bool": {
                "should": [
                    on_whole_value,
                    {
                        "bool": {
                            "must": [on_words],
                            "must_not": [{"exists": {"field": f"{field}.keyword"}}],
                        }
                    },
                ],
                "minimum_should_match": 1,
            }
        }

    @pytest.mark.parametrize("col_prefix", [None, "46_"])
    def test_a_string_is_compared_with_its_whole_value_where_a_row_has_it(
        self, col_prefix
    ):
        """`term` on the analyzed words found no value of several words, and found every row holding a one-word value."""
        field = f"{col_prefix or ''}f_str"
        exact = f"{field}.keyword"
        name = "2312.10997.pdf"
        equal = self._either(
            {"term": {exact: name}}, {"match_phrase": {field: name}}, field
        )

        def query(filter):
            return self.target._get_query_filter(filter, col_prefix)

        assert query(self.f_str == name) == [equal]
        assert query(self.f_str != name) == [{"bool": {"must_not": [equal]}}]
        assert query(self.f_str.isin([name, "a b"])) == [
            self._either(
                {"terms": {exact: [name, "a b"]}},
                {
                    "bool": {
                        "should": [
                            {"match_phrase": {field: name}},
                            {"match_phrase": {field: "a b"}},
                        ],
                        "minimum_should_match": 1,
                    }
                },
                field,
            )
        ]
        pattern = {"value": "*10997.p*"}
        assert query(self.f_str.like("10997.p")) == [
            self._either(
                {"wildcard": {exact: pattern}}, {"wildcard": {field: pattern}}, field
            )
        ]

    def test_no_string_is_in_an_empty_list(self):
        """An empty `should` would match every row without the subfield."""
        assert self.target._get_query_filter(self.f_str.isin([])) == [
            {"match_none": {}}
        ]

    def test_a_long_list_of_strings_stays_within_the_clause_limit(self):
        """A phrase per value is a clause per value, and OpenSearch refuses more than 1024."""
        most = vector_db_client.VectorDbClient._MAX_PHRASES
        values = [f"v{i}" for i in range(most + 1)]

        (short,) = self.target._get_query_filter(self.f_str.isin(values[:most]))
        with pytest.warns(UserWarning, match="more than 256 string values"):
            (long,) = self.target._get_query_filter(self.f_str.isin(values))

        on_words = short["bool"]["should"][1]["bool"]["must"][0]
        assert len(on_words["bool"]["should"]) == most
        assert long == self._either(
            {"terms": {"f_str.keyword": values}}, {"terms": {"f_str": values}}, "f_str"
        )

    def test_a_repeated_value_does_not_shorten_the_list_of_phrases(self):
        most = vector_db_client.VectorDbClient._MAX_PHRASES
        (query,) = self.target._get_query_filter(
            self.f_str.isin(["New York"] * (most + 1))
        )

        assert query == self._either(
            {"terms": {"f_str.keyword": ["New York"]}},
            {
                "bool": {
                    "should": [{"match_phrase": {"f_str": "New York"}}],
                    "minimum_should_match": 1,
                }
            },
            "f_str",
        )

    @staticmethod
    def _on_words(part):
        return part["bool"]["should"][1]["bool"]["must"][0]

    @pytest.mark.parametrize("join", [lambda a, b: a & b, lambda a, b: a | b])
    def test_the_lists_of_one_filter_share_the_phrases_shortest_first(self, join):
        """OpenSearch counts the clauses of the whole query, so the lists share the phrases, and the shortest have them whatever their place in the filter."""
        most = vector_db_client.VectorDbClient._MAX_PHRASES
        many = [f"a{i}" for i in range(most - 1)]
        long = self.f_str.isin(many)
        two = self.f_str.isin(["b0", "b1"])
        one = self.f_str.isin(["c0"])

        def words(filter):
            (query,) = self.target._get_query_filter(filter)
            (inner, last) = next(iter(query["bool"].values()))[:2]
            (left, right) = next(iter(inner["bool"].values()))[:2]
            return [self._on_words(part) for part in (left, right, last)]

        with pytest.warns(UserWarning, match="more than 256 string values"):
            first = words(join(join(long, two), one))
        with pytest.warns(UserWarning):
            second = words(join(join(one, two), long))

        phrase_of_one = {
            "bool": {
                "should": [{"match_phrase": {"f_str": "c0"}}],
                "minimum_should_match": 1,
            }
        }
        assert first[0] == second[2] == {"terms": {"f_str": many}}
        assert len(first[1]["bool"]["should"]) == len(second[1]["bool"]["should"]) == 2
        assert first[2] == second[0] == phrase_of_one

    def test_lists_of_one_length_have_phrases_together_or_not_at_all(self):
        """Which of two lists of a length came first would otherwise decide the rows found."""
        most = vector_db_client.VectorDbClient._MAX_PHRASES
        half = [f"a{i}" for i in range(most // 2)]
        other = [f"b{i}" for i in range(most // 2)]
        over = [f"c{i}" for i in range(most // 2 + 1)]
        more = [f"d{i}" for i in range(most // 2 + 1)]

        (fits,) = self.target._get_query_filter(
            self.f_str.isin(half) | self.f_str.isin(other)
        )
        with pytest.warns(UserWarning, match="more than 256 string values"):
            (too_many,) = self.target._get_query_filter(
                self.f_str.isin(over) | self.f_str.isin(more)
            )

        assert all(
            "should" in self._on_words(part).get("bool", {})
            for part in fits["bool"]["should"]
        )
        assert [self._on_words(part) for part in too_many["bool"]["should"]] == [
            {"terms": {"f_str": over}},
            {"terms": {"f_str": more}},
        ]

    def test_a_list_held_in_two_places_costs_its_phrases_in_each(self):
        """One `Filter` object in two branches is written out twice, as two equal ones are, so both spellings are one query with one warning."""
        most = vector_db_client.VectorDbClient._MAX_PHRASES
        values = [f"v{i}" for i in range(most // 2 + 1)]
        shared = self.f_str.isin(values)

        def in_two_branches(first, second):
            return (first & (self.f1 >= 7)) | (second & (self.f1 <= 2))

        with pytest.warns(UserWarning, match="more than 256 string values") as once:
            reused = self.target._get_query_filter(in_two_branches(shared, shared))
        with pytest.warns(UserWarning, match="more than 256 string values") as twice:
            rebuilt = self.target._get_query_filter(
                in_two_branches(self.f_str.isin(values), self.f_str.isin(values))
            )

        assert reused == rebuilt
        assert [str(w.message) for w in once] == [str(w.message) for w in twice]
        for branch in reused[0]["bool"]["should"]:
            assert self._on_words(branch["bool"]["must"][0]) == {
                "terms": {"f_str": values}
            }

        half = values[: most // 2]
        fits = self.f_str.isin(half)
        (within,) = self.target._get_query_filter(in_two_branches(fits, fits))
        for branch in within["bool"]["should"]:
            on_words = self._on_words(branch["bool"]["must"][0])
            assert len(on_words["bool"]["should"]) == most // 2

    def test_a_string_is_not_compared_with_none(self):
        for filter in (
            self.f_str == None,  # noqa: E711
            self.f_str != None,  # noqa: E711
            self.f_str.isin(["a", None]),
            self.f_str.like(None),
        ):
            with pytest.raises(FeatureStoreException, match="with None"):
                self.target._get_query_filter(filter)

    def test_a_value_that_is_not_a_string_is_spelled_the_same_for_both_comparisons(
        self,
    ):
        (equal,) = self.target._get_query_filter(self.f_str == True)  # noqa: E712
        (among,) = self.target._get_query_filter(self.f_str.isin([7, "7"]))

        assert equal == self._either(
            {"term": {"f_str.keyword": "True"}},
            {"match_phrase": {"f_str": "True"}},
            "f_str",
        )
        assert among == self._either(
            {"terms": {"f_str.keyword": ["7"]}},
            {
                "bool": {
                    "should": [{"match_phrase": {"f_str": "7"}}],
                    "minimum_should_match": 1,
                }
            },
            "f_str",
        )

    def test_a_string_range_and_a_number_equality_are_queried_as_before(self):
        assert self.target._get_query_filter(self.f_str > "m") == [
            {"range": {"f_str": {"gt": "m"}}}
        ]
        assert self.target._get_query_filter(self.f1 == 10) == [{"term": {"f1": 10}}]

    @pytest.mark.parametrize(
        "feature_attr, filter_expression, col_prefix, expected_result",
        [
            ("f1", lambda f: f > 10, "46_", [{"range": {"46_f1": {"gt": 10}}}]),
            ("f1", lambda f: f < 10, "46_", [{"range": {"46_f1": {"lt": 10}}}]),
            ("f1", lambda f: f >= 10, "46_", [{"range": {"46_f1": {"gte": 10}}}]),
            ("f1", lambda f: f <= 10, "46_", [{"range": {"46_f1": {"lte": 10}}}]),
            ("f1", lambda f: f == 10, "46_", [{"term": {"46_f1": 10}}]),
            (
                "f1",
                lambda f: f != 10,
                "46_",
                [{"bool": {"must_not": [{"term": {"46_f1": 10}}]}}],
            ),
            (
                "f1",
                lambda f: f.isin([10, 20, 30]),
                "46_",
                [{"terms": {"46_f1": [10, 20, 30]}}],
            ),
            (
                "f1",
                lambda f: f.like("abc"),
                "46_",
                [{"wildcard": {"46_f1": {"value": "*abc*"}}}],
            ),
            (
                "f_ts",
                lambda f: f > "2024-04-18 12:00:25",
                "46_",
                [
                    {
                        "range": {
                            "46_f_ts": {
                                "gt": _convert_event_time_to_timestamp(
                                    "2024-04-18 12:00:25"
                                )
                            }
                        }
                    }
                ],
            ),
            (
                "f_bool",
                lambda f: f == True,  # noqa: E712
                "46_",
                [{"term": {"46_f_bool": True}}],
            ),
            (
                "f_bool",
                lambda f: f.isin([True, False]),
                "46_",
                [{"terms": {"46_f_bool": [True, False]}}],
            ),
        ],
    )
    def test_get_query_filter_with_col_prefix(
        self, feature_attr, filter_expression, col_prefix, expected_result
    ):
        feature = getattr(self, feature_attr)
        filter = filter_expression(feature)
        assert self.target._get_query_filter(filter, col_prefix) == expected_result

    @pytest.mark.parametrize(
        "filter_expression_nested, expected_result",
        [
            (
                lambda f1, f2: (f1 > 10) & (f2 < 20),
                [
                    {
                        "bool": {
                            "must": [
                                {"range": {"f1": {"gt": 10}}},
                                {"range": {"f2": {"lt": 20}}},
                            ]
                        }
                    }
                ],
            ),
            (
                lambda f1, f2: (f1 < 10) | (f2 > 20),
                [
                    {
                        "bool": {
                            "minimum_should_match": 1,
                            "should": [
                                {"range": {"f1": {"lt": 10}}},
                                {"range": {"f2": {"gt": 20}}},
                            ],
                        }
                    }
                ],
            ),
            (
                lambda f1, f2: ((f1 < 10) | (f1 > 30)) & ((f2 > 20) | (f2 < 10)),
                [
                    {
                        "bool": {
                            "must": [
                                {
                                    "bool": {
                                        "should": [
                                            {"range": {"f1": {"lt": 10}}},
                                            {"range": {"f1": {"gt": 30}}},
                                        ],
                                        "minimum_should_match": 1,
                                    }
                                },
                                {
                                    "bool": {
                                        "should": [
                                            {"range": {"f2": {"gt": 20}}},
                                            {"range": {"f2": {"lt": 10}}},
                                        ],
                                        "minimum_should_match": 1,
                                    }
                                },
                            ]
                        }
                    }
                ],
            ),
            (
                lambda f1, f2: ((f1 > 10) & (f2 < 20)) | ((f1 > 10) & (f2 < 20)),
                [
                    {
                        "bool": {
                            "minimum_should_match": 1,
                            "should": [
                                {
                                    "bool": {
                                        "must": [
                                            {"range": {"f1": {"gt": 10}}},
                                            {"range": {"f2": {"lt": 20}}},
                                        ]
                                    }
                                },
                                {
                                    "bool": {
                                        "must": [
                                            {"range": {"f1": {"gt": 10}}},
                                            {"range": {"f2": {"lt": 20}}},
                                        ]
                                    }
                                },
                            ],
                        }
                    }
                ],
            ),
            (
                lambda f1, f2: (f1 > 10) & ((f2 < 20) | ((f1 > 30) & (f2 < 40))),
                [
                    {
                        "bool": {
                            "must": [
                                {"range": {"f1": {"gt": 10}}},
                                {
                                    "bool": {
                                        "should": [
                                            {"range": {"f2": {"lt": 20}}},
                                            {
                                                "bool": {
                                                    "must": [
                                                        {"range": {"f1": {"gt": 30}}},
                                                        {"range": {"f2": {"lt": 40}}},
                                                    ]
                                                }
                                            },
                                        ],
                                        "minimum_should_match": 1,
                                    }
                                },
                            ]
                        }
                    }
                ],
            ),
        ],
    )
    def test_get_query_filter_logic(self, filter_expression_nested, expected_result):
        filter = filter_expression_nested(self.f1, self.f2)
        assert self.target._get_query_filter(filter) == expected_result

    @pytest.mark.parametrize(
        "filter_expression_nested, col_prefix, expected_result",
        [
            (
                lambda f1, f2: (f1 > 10) & (f2 < 20),
                "46_",
                [
                    {
                        "bool": {
                            "must": [
                                {"range": {"46_f1": {"gt": 10}}},
                                {"range": {"46_f2": {"lt": 20}}},
                            ]
                        }
                    }
                ],
            ),
            (
                lambda f1, f2: (f1 < 10) | (f2 > 20),
                "46_",
                [
                    {
                        "bool": {
                            "minimum_should_match": 1,
                            "should": [
                                {"range": {"46_f1": {"lt": 10}}},
                                {"range": {"46_f2": {"gt": 20}}},
                            ],
                        }
                    }
                ],
            ),
            (
                lambda f1, f2: ((f1 < 10) | (f1 > 30)) & ((f2 > 20) | (f2 < 10)),
                "46_",
                [
                    {
                        "bool": {
                            "must": [
                                {
                                    "bool": {
                                        "should": [
                                            {"range": {"46_f1": {"lt": 10}}},
                                            {"range": {"46_f1": {"gt": 30}}},
                                        ],
                                        "minimum_should_match": 1,
                                    }
                                },
                                {
                                    "bool": {
                                        "should": [
                                            {"range": {"46_f2": {"gt": 20}}},
                                            {"range": {"46_f2": {"lt": 10}}},
                                        ],
                                        "minimum_should_match": 1,
                                    }
                                },
                            ]
                        }
                    }
                ],
            ),
            (
                lambda f1, f2: ((f1 > 10) & (f2 < 20)) | ((f1 > 10) & (f2 < 20)),
                "46_",
                [
                    {
                        "bool": {
                            "minimum_should_match": 1,
                            "should": [
                                {
                                    "bool": {
                                        "must": [
                                            {"range": {"46_f1": {"gt": 10}}},
                                            {"range": {"46_f2": {"lt": 20}}},
                                        ]
                                    }
                                },
                                {
                                    "bool": {
                                        "must": [
                                            {"range": {"46_f1": {"gt": 10}}},
                                            {"range": {"46_f2": {"lt": 20}}},
                                        ]
                                    }
                                },
                            ],
                        }
                    }
                ],
            ),
            (
                lambda f1, f2: (f1 > 10) & ((f2 < 20) | ((f1 > 30) & (f2 < 40))),
                "46_",
                [
                    {
                        "bool": {
                            "must": [
                                {"range": {"46_f1": {"gt": 10}}},
                                {
                                    "bool": {
                                        "should": [
                                            {"range": {"46_f2": {"lt": 20}}},
                                            {
                                                "bool": {
                                                    "must": [
                                                        {
                                                            "range": {
                                                                "46_f1": {"gt": 30}
                                                            }
                                                        },
                                                        {
                                                            "range": {
                                                                "46_f2": {"lt": 40}
                                                            }
                                                        },
                                                    ]
                                                }
                                            },
                                        ],
                                        "minimum_should_match": 1,
                                    }
                                },
                            ]
                        }
                    }
                ],
            ),
        ],
    )
    def test_get_query_filter_logic_with_col_prefix(
        self, filter_expression_nested, col_prefix, expected_result
    ):
        filter = filter_expression_nested(self.f1, self.f2)
        assert self.target._get_query_filter(filter, col_prefix) == expected_result

    def test_check_filter_when_filter_is_None(self):
        self.target._check_filter(None, self.fg2)

    def test_check_filter_when_filter_is_logic_with_wrong_feature_group(self):
        with pytest.raises(FeatureStoreException):
            self.target._check_filter((self.fg.f1 > 10) & (self.fg.f1 < 30), self.fg2)

    def test_check_filter_when_filter_is_logic_with_correct_feature_group(self):
        self.target._check_filter((self.fg.f1 > 10) & (self.fg.f1 < 30), self.fg)

    def test_check_filter_when_filter_is_filter_with_wrong_feature_group(self):
        with pytest.raises(FeatureStoreException):
            self.target._check_filter((self.fg.f1 < 30), self.fg2)

    def test_check_filter_when_filter_is_filter_with_correct_feature_group(self):
        self.target._check_filter((self.fg.f1 < 30), self.fg)

    def test_check_filter_when_filter_is_not_logic_or_filter(self):
        with pytest.raises(FeatureStoreException):
            self.target._check_filter("f1 > 20", self.fg2)

    @pytest.mark.parametrize("not_a_filter", [False, True])
    def test_check_filter_refuses_a_comparison_that_gave_a_bool(self, not_a_filter):
        # `fg.subject == "x"` on a feature named like a FeatureGroup attribute is a bool; False used to search unfiltered.
        with pytest.raises(FeatureStoreException, match='fg\\["<name>"\\]'):
            self.target._check_filter(not_a_filter, self.fg)

    def test_a_row_written_before_a_feature_was_appended_reads_none_for_it(
        self, mocker
    ):
        # The document of the search holds f1 and f2 only: f3, f_bool and f_ts were appended later.
        assert self.fg.find_neighbors([1.0, 2.0, 3.0], k=1) == [
            (0.0, [4, [9, 4, 4], None, None, None])
        ]

        mocker.patch.object(
            type(self.fg),
            "primary_key",
            new_callable=mock.PropertyMock,
            return_value=["f1"],
        )
        assert vector_db_client.VectorDbClient._read_feature_group(self.fg, n=1) == [
            [4, [9, 4, 4], None, None, None]
        ]

    def test_find_neighbors_refuses_a_bool_filter(self):
        with pytest.raises(FeatureStoreException, match="not a `Filter` or `Logic`"):
            self.target._find_neighbors(
                [1.0, 2.0, 3.0], feature=self.f2, k=5, filter=False
            )
        self.mock_os_wrapper._search.assert_not_called()

    def test_an_expected_refusal_is_kept_out_of_the_opensearch_log(self, caplog):
        # The records as opensearch-py's log_request_fail writes them.
        opensearch_log = logging.getLogger("opensearch")
        line = "%s %s [status:%s request:%.3fs]"
        with caplog.at_level(logging.DEBUG, logger="opensearch"):
            with vector_db_client._expecting_refusal():
                opensearch_log.warning(line, "POST", "/i/_search", 400, 0.01)
                opensearch_log.warning(line, "POST", "/i/_search", 503, 0.01)
                opensearch_log.warning(line, "POST", "/i/_search", "N/A", 0.01)
                opensearch_log.warning("Connection refused")
            opensearch_log.warning(line, "POST", "/i/_search", 400, 0.02)

        # Only the probe's own 400: a real fault during the probe, and a 400 outside it, stay.
        assert "status:400 request:0.010s" not in caplog.text
        assert "status:503" in caplog.text
        assert "status:N/A" in caplog.text
        assert "Connection refused" in caplog.text
        assert "status:400 request:0.020s" in caplog.text

    def test_read_with_keys(self):
        actual = self.target._read(
            self.fg.id, self.fg.columns, keys={"f1": 10, "f2": 20}
        )

        expected_query = {
            "query": {"bool": {"must": [{"match": {"f1": 10}}, {"match": {"f2": 20}}]}},
            "_source": ["f1", "f2", "f3", "f_bool", "f_ts"],
        }
        self.mock_os_wrapper._search.assert_called_once_with(
            body=expected_query, index="2249__embedding_default_embedding"
        )
        expected = [{"f1": 4, "f2": [9, 4, 4]}]
        assert actual == expected

    def test_read_with_pk(self):
        actual = self.target._read(self.fg.id, self.fg.columns, pk="f1")

        expected_query = {
            "query": {"bool": {"must": [{"exists": {"field": "f1"}}]}},
            "size": 10,
            "_source": ["f1", "f2", "f3", "f_bool", "f_ts"],
        }
        self.mock_os_wrapper._search.assert_called_once_with(
            body=expected_query, index="2249__embedding_default_embedding"
        )
        expected = [{"f1": 4, "f2": [9, 4, 4]}]
        assert actual == expected

    def test_read_without_pk_or_keys(self):
        with pytest.raises(FeatureStoreException):
            self.target._read(self.fg.id, self.fg.columns)

    def test_find_neighbors_builds_knn_query_without_filter(self):
        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=5)

        body = self.mock_os_wrapper._search.call_args.kwargs["body"]
        assert body["size"] == 5
        knn = body["query"]["knn"]["f2"]
        assert knn["vector"] == [1.0, 2.0, 3.0]
        assert knn["k"] == 5
        # The filter lives inside the knn clause (OpenSearch 2.x KNN syntax),
        # not as a sibling bool/post_filter.
        assert knn["filter"] == {"bool": {"must": [{"exists": {"field": "f2"}}]}}

    def test_find_neighbors_builds_knn_query_with_filter(self):
        self.target._find_neighbors(
            [1.0, 2.0, 3.0], feature=self.f2, k=5, filter=self.f3 > 10
        )

        body = self.mock_os_wrapper._search.call_args.kwargs["body"]
        knn = body["query"]["knn"]["f2"]
        assert knn["filter"] == {
            "bool": {
                "must": [
                    {"exists": {"field": "f2"}},
                    {"range": {"f3": {"gt": 10}}},
                ]
            }
        }

    @staticmethod
    def _field_mapping(col_name, engine, index="2249__embedding_default_embedding"):
        # The response of GET <index>/_mapping/field/<col_name>
        mapping = {"type": "knn_vector", "dimension": 3}
        if engine:
            mapping["method"] = {"engine": engine, "space_type": "l2", "name": "hnsw"}
        return {
            index: {
                "mappings": {
                    col_name: {"full_name": col_name, "mapping": {col_name: mapping}}
                }
            }
        }

    @pytest.mark.parametrize("engine", ["nmslib", None])
    def test_find_neighbors_puts_filters_next_to_knn_on_nmslib(self, engine):
        # Indices created before 5.1 are on nmslib, or have no method if created by 3.7.
        self.mock_os_wrapper._get_field_mapping.return_value = self._field_mapping(
            "f2", engine
        )

        self.target._find_neighbors(
            [1.0, 2.0, 3.0], feature=self.f2, k=5, filter=self.f3 > 10
        )

        body = self.mock_os_wrapper._search.call_args.kwargs["body"]
        assert body["query"] == {
            "bool": {
                "must": [{"knn": {"f2": {"vector": [1.0, 2.0, 3.0], "k": 5}}}],
                "filter": [
                    {"exists": {"field": "f2"}},
                    {"range": {"f3": {"gt": 10}}},
                ],
            }
        }

    @pytest.mark.parametrize(
        ("engine", "filtered", "exact", "warned"),
        [
            ("nmslib", True, False, True),
            ("nmslib", False, False, False),
            ("nmslib", True, True, False),
            ("faiss", True, False, False),
        ],
    )
    def test_find_neighbors_warns_when_a_filter_can_hide_rows(
        self, caplog, engine, filtered, exact, warned
    ):
        self.mock_os_wrapper._get_field_mapping.return_value = self._field_mapping(
            "f2", engine
        )

        with caplog.at_level("WARNING"):
            self.target._find_neighbors(
                [1.0, 2.0, 3.0],
                feature=self.f2,
                k=5,
                filter=self.f3 > 10 if filtered else None,
                exact=exact,
            )

        assert ("Use exact=True" in caplog.text) == warned

    @pytest.mark.parametrize(
        ("answer", "warning"),
        [
            ({"timed_out": True}, "timed out"),
            (
                {"_shards": {"total": 3, "successful": 2, "failed": 1}},
                "reached 2 of 3 shards",
            ),
            ({"_shards": {"total": 3, "successful": 3, "failed": 0}}, None),
        ],
    )
    def test_find_neighbors_warns_when_part_of_the_index_is_missing(
        self, caplog, answer, warning
    ):
        self.mock_os_wrapper._search.side_effect = None
        self.mock_os_wrapper._search.return_value = {"hits": {"hits": []}, **answer}

        with caplog.at_level("WARNING"):
            assert self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2) == []

        assert (warning in caplog.text) if warning else not caplog.text

    @pytest.mark.parametrize(
        "lookup, mapping_reads",
        [
            # Refused or missing, which the wrapper answers with None: remembered, so the mapping is read once.
            ({"return_value": None}, 1),
            # Anything else may be transient, so the next search reads the mapping again.
            ({"side_effect": ConnectionError("N/A", "connection refused", None)}, 2),
            (
                {
                    "return_value": {
                        "2249__embedding_default_embedding": {"mappings": {}}
                    }
                },
                2,
            ),
        ],
        ids=["refused_or_missing", "connection_error", "field_not_in_mapping"],
    )
    def test_find_neighbors_keeps_filter_in_knn_when_engine_unknown(
        self, lookup, mapping_reads
    ):
        self.mock_os_wrapper._get_field_mapping.configure_mock(**lookup)

        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=5)
        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=5)

        body = self.mock_os_wrapper._search.call_args.kwargs["body"]
        assert body["query"]["knn"]["f2"]["filter"] == {
            "bool": {"must": [{"exists": {"field": "f2"}}]}
        }
        assert self.mock_os_wrapper._get_field_mapping.call_count == mapping_reads

    def test_find_neighbors_reads_engine_once_per_field(self):
        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=5)
        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=5)

        self.mock_os_wrapper._get_field_mapping.assert_called_once_with(
            index="2249__embedding_default_embedding", field="f2"
        )

    def test_supports_knn_filter_per_field_in_same_index(self):
        # A default project index created before 5.1 gets faiss fields next to its nmslib ones.
        index = "1__embedding_default_project_embedding_0"
        self.mock_os_wrapper._get_field_mapping.side_effect = lambda index, field: (
            self._field_mapping(
                field, {"10_emb": "nmslib", "11_emb": "faiss"}[field], index
            )
        )

        assert not self.target._supports_knn_filter(
            self.mock_os_wrapper, 99, index, "10_emb"
        )
        assert self.target._supports_knn_filter(
            self.mock_os_wrapper, 99, index, "11_emb"
        )

    def test_find_neighbors_reads_the_engine_again_after_a_while(self):
        index = "2249__embedding_default_embedding"
        self.mock_os_wrapper._get_field_mapping.side_effect = [
            self._field_mapping("f2", "nmslib"),
            # The index was rebuilt.
            self._field_mapping("f2", "faiss"),
        ]

        def search():
            self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)
            return self._knn_shape(
                self.mock_os_wrapper._search.call_args.kwargs["body"]
            )[0]

        assert [search(), search()] == ["outside", "outside"]
        vector_db_client.VectorDbClient._knn_filter_refused_until[self.mock_os_wrapper][
            99, index, "f2"
        ] = time.monotonic() - 1
        assert [search(), search()] == ["inside", "inside"]
        assert self.mock_os_wrapper._get_field_mapping.call_count == 2
        # Or a search that finds few would still warn that the filter is applied after it.
        assert not vector_db_client.VectorDbClient._knn_filter_refused_until[
            self.mock_os_wrapper
        ]

    @pytest.mark.parametrize(
        ("answer", "reads"),
        [
            # A mapping that the user may not read is not asked for again in the next minutes.
            (None, 2),
            (TransportError(503, "unavailable"), 3),
            ({}, 3),
        ],
    )
    def test_find_neighbors_keeps_the_filter_outside_while_the_mapping_cannot_be_read(
        self, answer, reads
    ):
        self.mock_os_wrapper._get_field_mapping.side_effect = [
            self._field_mapping("f2", "nmslib"),
            answer,
            answer,
        ]

        def search():
            self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)
            return self._knn_shape(
                self.mock_os_wrapper._search.call_args.kwargs["body"]
            )[0]

        assert search() == "outside"
        vector_db_client.VectorDbClient._knn_filter_refused_until[self.mock_os_wrapper][
            99, "2249__embedding_default_embedding", "f2"
        ] = time.monotonic() - 1
        assert [search(), search()] == ["outside", "outside"]
        assert self.mock_os_wrapper._get_field_mapping.call_count == reads

    @pytest.mark.parametrize("engines", [("nmslib", "faiss"), ("faiss", "nmslib")])
    def test_find_neighbors_mapping_cache_is_scoped_to_client(self, mocker, engines):
        wrappers = []
        for engine in engines:
            client = MagicMock()
            client.indices.get_field_mapping.return_value = self._field_mapping(
                "f2", engine
            )
            client.search.return_value = self.mock_os_wrapper._search.return_value
            wrapper = ProjectOpenSearchClient(
                client, feature_store_id=99, is_cluster_client=False
            )
            mocker.patch(
                "hsfs.core.vector_db_client.OpenSearchClientSingleton",
                return_value=wrapper,
            )

            self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)

            wrappers.append(wrapper)
            body = client.search.call_args.kwargs["body"]
            expected_shape = "outside" if engine == "nmslib" else "inside"
            assert self._knn_shape(body) == (expected_shape, 2)
            client.indices.get_field_mapping.assert_called_once()

    def test_find_neighbors_retries_with_larger_k_on_nmslib(self, mocker):
        # On nmslib the filters can drop most of the k nearest in a default project index, so the search is repeated with a larger k.
        mocker.patch.object(self.embedding_index, "_col_prefix", "1_")
        mocker.patch.object(
            vector_db_client.VectorDbClient, "_index_result_limit_k", {}
        )
        self.mock_os_wrapper._get_field_mapping.return_value = self._field_mapping(
            "1_f2", "nmslib"
        )
        target = vector_db_client.VectorDbClient(self.fg.select_all())
        hits = {"hits": {"hits": [{"_score": 1.0, "_source": {"1_f1": 4}}]}}
        bodies = []

        def search(body, index, options):
            bodies.append(copy.deepcopy(body))
            if len(bodies) == 2:
                raise VectorDatabaseException(
                    VectorDatabaseException.REQUESTED_K_TOO_LARGE,
                    "",
                    {VectorDatabaseException.REQUESTED_K_TOO_LARGE_INFO_K: 10000},
                )
            return hits

        self.mock_os_wrapper._search.side_effect = search

        target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=5)

        assert [b["query"]["bool"]["must"][0]["knn"]["1_f2"]["k"] for b in bodies] == [
            5,
            2**31 - 1,
            15,
        ]

    @staticmethod
    def _opensearch_error(error_type, reason, caused_by=None):
        # The body of an OpenSearch error response, as opensearch-py hands it to RequestError.
        error = {
            "root_cause": [{"type": error_type, "reason": reason}],
            "type": error_type,
            "reason": reason,
        }
        if caused_by:
            error["caused_by"] = caused_by
        return RequestError(400, error_type, {"error": error, "status": 400})

    def _opensearch_1_3(
        self, mocker, col_name="f2", hits=None, search=None, first_error=None
    ):
        """The real client wrapper over the low-level client of an OpenSearch 1.3 with a faiss field."""
        client = MagicMock()
        client.indices.get_field_mapping.return_value = self._field_mapping(
            col_name, "faiss"
        )
        bodies = []

        def opensearch_search(body, index, params):
            bodies.append(copy.deepcopy(body))
            if first_error and len(bodies) == 1:
                raise first_error
            if "filter" in body["query"].get("knn", {}).get(col_name, {}):
                raise self._opensearch_error(
                    "parsing_exception",
                    "[knn] unknown token [START_OBJECT] after [filter]",
                )
            if search:
                return search(body)
            return hits or self.mock_os_wrapper._search.return_value

        client.search.side_effect = opensearch_search
        mocker.patch(
            "hsfs.core.vector_db_client.OpenSearchClientSingleton",
            return_value=ProjectOpenSearchClient(
                client, feature_store_id=99, is_cluster_client=False
            ),
        )
        return bodies

    @staticmethod
    def _knn_shape(body, col_name="f2"):
        if "knn" in body["query"]:
            return "inside", body["query"]["knn"][col_name]["k"]
        return "outside", body["query"]["bool"]["must"][0]["knn"][col_name]["k"]

    def test_find_neighbors_moves_filter_out_of_knn_when_opensearch_cannot_parse_it(
        self, mocker
    ):
        # A 5.1 central cluster creates faiss fields on the OpenSearch 1.3 of a 5.0 satellite.
        bodies = self._opensearch_1_3(mocker)

        results = self.target._find_neighbors(
            [1.0, 2.0, 3.0], feature=self.f2, k=2, filter=self.f3 > 10
        )

        assert len(results) == 1
        assert [self._knn_shape(body) for body in bodies] == [
            ("inside", 2),
            ("outside", 2),
        ]
        assert bodies[1]["query"] == {
            "bool": {
                "must": [{"knn": {"f2": {"vector": [1.0, 2.0, 3.0], "k": 2}}}],
                "filter": [
                    {"exists": {"field": "f2"}},
                    {"range": {"f3": {"gt": 10}}},
                ],
            }
        }
        assert bodies[1]["size"] == 2
        assert bodies[1]["_source"] == bodies[0]["_source"]

        # The next search of the field goes straight to the shape OpenSearch can parse.
        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)

        assert [self._knn_shape(body) for body in bodies[2:]] == [("outside", 2)]

    @pytest.mark.parametrize(
        "mapping_error",
        [
            AuthorizationException(403, "security_exception", {}),
            NotFoundError(404, "index_not_found_exception", {}),
        ],
        ids=["refused", "missing"],
    )
    def test_find_neighbors_keeps_federated_client_when_mapping_is_unreadable(
        self, mocker, mapping_error
    ):
        # A satellite's feature store reads its OpenSearch through a federated client, here on OpenSearch 1.3.
        client = MagicMock()
        client.indices.get_field_mapping.side_effect = mapping_error

        def opensearch_search(body, index, params):
            if "knn" in body["query"]:
                raise self._opensearch_error(
                    "parsing_exception",
                    "[knn] unknown token [START_OBJECT] after [filter]",
                )
            return self.mock_os_wrapper._search.return_value

        client.search.side_effect = opensearch_search
        mocker.patch.object(OpenSearchClientSingleton, "_instance", None)
        mocker.patch.object(OpenSearchClientSingleton, "_wrapper_cache", {})
        create = mocker.patch.object(
            OpenSearchClientSingleton,
            "_get_or_create_opensearch_client",
            return_value=(False, client),
        )
        mocker.patch("hopsworks_common.core.opensearch.OpenSearchApi")
        mocker.patch(
            "hsfs.core.vector_db_client.OpenSearchClientSingleton",
            OpenSearchClientSingleton,
        )

        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)
        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)

        create.assert_called_once()
        client.close.assert_not_called()
        client.indices.get_field_mapping.assert_called_once()
        assert [
            self._knn_shape(call.kwargs["body"])
            for call in client.search.call_args_list
        ] == [("inside", 2), ("outside", 2), ("outside", 2)]

    def test_find_neighbors_moves_filter_out_of_knn_after_a_refresh(self, mocker):
        # An expired token makes the wrapper refresh the connection and send the search again.
        mocker.patch.object(ProjectOpenSearchClient, "_refresh_opensearch_connection")
        bodies = self._opensearch_1_3(
            mocker,
            first_error=AuthenticationException(401, "security_exception", {}),
        )

        results = self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)

        assert len(results) == 1
        assert [self._knn_shape(body) for body in bodies] == [
            ("inside", 2),
            ("inside", 2),
            ("outside", 2),
        ]

    def test_find_neighbors_refusal_cache_is_scoped_to_client(self, mocker):
        old_bodies = self._opensearch_1_3(mocker)
        old_wrapper = vector_db_client.OpenSearchClientSingleton.return_value
        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)

        modern_client = MagicMock()
        modern_client.indices.get_field_mapping.return_value = self._field_mapping(
            "f2", "faiss"
        )
        modern_client.search.return_value = self.mock_os_wrapper._search.return_value
        modern_wrapper = ProjectOpenSearchClient(
            modern_client, feature_store_id=99, is_cluster_client=False
        )
        singleton = mocker.patch(
            "hsfs.core.vector_db_client.OpenSearchClientSingleton",
            return_value=modern_wrapper,
        )

        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)

        modern_body = modern_client.search.call_args.kwargs["body"]
        assert self._knn_shape(modern_body) == ("inside", 2)
        modern_client.indices.get_field_mapping.assert_called_once()

        singleton.return_value = old_wrapper
        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)
        assert [self._knn_shape(body) for body in old_bodies] == [
            ("inside", 2),
            ("outside", 2),
            ("outside", 2),
        ]

    def test_find_neighbors_tries_filter_in_knn_again_once_the_refusal_expires(
        self, mocker
    ):
        bodies = self._opensearch_1_3(mocker)
        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)
        key = (99, "2249__embedding_default_embedding", "f2")
        wrapper = vector_db_client.OpenSearchClientSingleton.return_value
        vector_db_client.VectorDbClient._knn_filter_refused_until[wrapper][key] = (
            time.monotonic() - 1
        )

        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)

        assert [self._knn_shape(body) for body in bodies[2:]] == [
            ("inside", 2),
            ("outside", 2),
        ]

    def test_find_neighbors_keeps_refusal_after_token_refresh(self, mocker):
        self._opensearch_1_3(mocker)
        wrapper = vector_db_client.OpenSearchClientSingleton.return_value
        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)
        transport = wrapper._opensearch_client
        refresh = mocker.patch.object(wrapper, "_refresh_opensearch_connection")
        transport.search.side_effect = [
            AuthenticationException(401, "security_exception", {}),
            self.mock_os_wrapper._search.return_value,
        ]

        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)

        refresh.assert_called_once()
        assert [
            self._knn_shape(call.kwargs["body"])
            for call in transport.search.call_args_list[2:]
        ] == [("outside", 2), ("outside", 2)]

    def test_knn_caches_release_discarded_client(self):
        client = MagicMock()
        client.indices.get_field_mapping.return_value = self._field_mapping(
            "f2", "faiss"
        )
        client.search.side_effect = [
            self._opensearch_error(
                "parsing_exception", "[knn] unknown token [START_OBJECT] after [filter]"
            ),
            self.mock_os_wrapper._search.return_value,
        ]
        wrapper = ProjectOpenSearchClient(
            client, feature_store_id=99, is_cluster_client=False
        )
        self.target._knn_search(
            wrapper,
            99,
            "2249__embedding_default_embedding",
            "f2",
            {"vector": [1.0, 2.0, 3.0], "k": 2},
            [{"exists": {"field": "f2"}}],
            {"size": 2},
            None,
        )
        assert vector_db_client.VectorDbClient._field_knn_filter
        assert vector_db_client.VectorDbClient._knn_filter_refused_until
        reference = weakref.ref(wrapper)

        del wrapper, client
        gc.collect()

        assert reference() is None
        assert not vector_db_client.VectorDbClient._field_knn_filter
        assert not vector_db_client.VectorDbClient._knn_filter_refused_until

    def test_find_neighbors_keeps_filter_out_of_knn_for_every_search_of_the_call(
        self, mocker
    ):
        # In a default project index fewer than k can come back, which repeats the search with a larger k after probing the largest k allowed.
        mocker.patch.object(self.embedding_index, "_col_prefix", "1_")
        mocker.patch.object(
            vector_db_client.VectorDbClient, "_index_result_limit_k", {}
        )
        hits = {"hits": {"hits": [{"_score": 1.0, "_source": {"1_f1": 4}}]}}

        def search(body):
            if self._knn_shape(body, "1_f2")[1] == 2**31 - 1:
                raise self._opensearch_error(
                    "search_phase_execution_exception",
                    "all shards failed",
                    caused_by={
                        "type": "illegal_argument_exception",
                        "reason": "[knn] requires k <= 10000",
                    },
                )
            return hits

        bodies = self._opensearch_1_3(mocker, col_name="1_f2", search=search)
        target = vector_db_client.VectorDbClient(self.fg.select_all())

        target._find_neighbors(
            [1.0, 2.0, 3.0], feature=self.f2, k=5, filter=self.f3 > 10
        )

        assert [self._knn_shape(body, "1_f2") for body in bodies] == [
            ("inside", 5),
            ("outside", 5),
            ("outside", 2**31 - 1),
            ("outside", 15),
        ]
        assert all(
            body["query"]["bool"]["filter"]
            == [{"exists": {"field": "1_f2"}}, {"range": {"1_f3": {"gt": 10}}}]
            for body in bodies[1:]
        )

    @pytest.mark.parametrize(
        "engine, error",
        [
            # Any other request the parser refuses is not the knn filter.
            ("faiss", ("parsing_exception", "unknown query [knnn]")),
            # Filters already outside the knn clause have nowhere else to go.
            (
                "nmslib",
                (
                    "parsing_exception",
                    "[knn] unknown token [START_OBJECT] after [filter]",
                ),
            ),
        ],
        ids=["other_parsing_error", "filter_already_outside"],
    )
    def test_find_neighbors_does_not_retry_other_errors(self, mocker, engine, error):
        client = MagicMock()
        client.indices.get_field_mapping.return_value = self._field_mapping(
            "f2", engine
        )
        client.search.side_effect = self._opensearch_error(*error)
        mocker.patch(
            "hsfs.core.vector_db_client.OpenSearchClientSingleton",
            return_value=ProjectOpenSearchClient(
                client, feature_store_id=99, is_cluster_client=False
            ),
        )

        with pytest.raises(VectorDatabaseException):
            self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=2)

        assert client.search.call_count == 1
        # The engine alone keeps the filter outside.
        assert bool(vector_db_client.VectorDbClient._knn_filter_refused_until) is (
            engine == "nmslib"
        )

    def test_convert_to_pandas_type_timestamp_keeps_milliseconds(self):
        # OpenSearch stores timestamps as epoch ms; sub-second precision must
        # survive the conversion, e.g. for timestamp(3) online types (FSTORE-2061)
        epoch_ms = _convert_event_time_to_timestamp("2024-04-18 12:00:25.789")

        result = self.target._convert_to_pandas_type(
            self.fg.columns, {"f1": 4, "f_ts": epoch_ms}
        )

        assert result["f_ts"] == datetime(2024, 4, 18, 12, 0, 25, 789000)

    def test_convert_to_pandas_type_epoch_zero_is_not_null(self):
        # 0 epoch ms is a valid timestamp and must not be skipped as null
        result = self.target._convert_to_pandas_type(
            self.fg.columns, {"f1": 4, "f_ts": 0}
        )

        assert result["f_ts"] == datetime(1970, 1, 1)

    # region Search options

    def _last_knn(self):
        return self.mock_os_wrapper._search.call_args.kwargs["body"]["query"]["knn"][
            "f2"
        ]

    def test_find_neighbors_without_search_options_sends_the_same_knn(self):
        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=5)

        assert set(self._last_knn()) == {"vector", "k", "filter"}

    def test_find_neighbors_ef_search_goes_in_method_parameters(self):
        self.target._find_neighbors(
            [1.0, 2.0, 3.0], feature=self.f2, k=5, ef_search=300
        )

        knn = self._last_knn()
        assert knn["k"] == 5
        assert knn["method_parameters"] == {"ef_search": 300}

    @pytest.mark.parametrize("bound", ["max_distance", "min_score"])
    def test_find_neighbors_radial_search_replaces_k(self, bound):
        self.target._find_neighbors(
            [1.0, 2.0, 3.0], feature=self.f2, k=50, **{bound: 0.5}
        )

        body = self.mock_os_wrapper._search.call_args.kwargs["body"]
        knn = body["query"]["knn"]["f2"]
        # OpenSearch takes exactly one of k, max_distance and min_score; k still caps the hits.
        assert "k" not in knn
        assert knn[bound] == 0.5
        assert body["size"] == 50
        assert knn["filter"] == {"bool": {"must": [{"exists": {"field": "f2"}}]}}

    def test_find_neighbors_radial_search_is_not_retried_on_project_index(self, mocker):
        # The k nearest of a project index are widened when filters drop some; a radial search has no k nearest.
        mocker.patch.object(self.embedding_index, "_col_prefix", "1_")
        self.mock_os_wrapper._get_field_mapping.return_value = self._field_mapping(
            "1_f2", "faiss"
        )
        target = vector_db_client.VectorDbClient(self.fg.select_all())
        self.mock_os_wrapper._search.return_value = {
            "hits": {"hits": [{"_score": 1.0, "_source": {"1_f1": 4}}]}
        }

        target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=5, max_distance=2)

        assert self.mock_os_wrapper._search.call_count == 1

    def test_find_neighbors_with_ef_search_still_widens_on_project_index(self, mocker):
        # The oversized k probe must come back as the k-too-large refusal, not as a refused search option.
        mocker.patch.object(self.embedding_index, "_col_prefix", "1_")
        mocker.patch.object(
            vector_db_client.VectorDbClient, "_index_result_limit_k", {}
        )
        self.mock_os_wrapper._get_field_mapping.return_value = self._field_mapping(
            "1_f2", "faiss"
        )
        target = vector_db_client.VectorDbClient(self.fg.select_all())
        hits = {"hits": {"hits": [{"_score": 1.0, "_source": {"1_f1": 4}}]}}
        bodies = []

        def search(body, index, options):
            bodies.append(copy.deepcopy(body))
            if len(bodies) == 2:
                refusal = VectorDatabaseException(
                    VectorDatabaseException.REQUESTED_K_TOO_LARGE,
                    "",
                    {VectorDatabaseException.REQUESTED_K_TOO_LARGE_INFO_K: 10000},
                )
                refusal.__cause__ = self._opensearch_error(
                    "illegal_argument_exception", "k is too large"
                )
                raise refusal
            return hits

        self.mock_os_wrapper._search.side_effect = search

        target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=5, ef_search=64)

        knns = [b["query"]["knn"]["1_f2"] for b in bodies]
        assert [knn["k"] for knn in knns] == [5, 2**31 - 1, 15]
        assert all(knn["method_parameters"] == {"ef_search": 64} for knn in knns)

    @pytest.mark.parametrize(
        "kwargs, expected",
        [
            ({"rescore": False}, False),
            ({"rescore": True}, True),
            ({"oversample_factor": 3.0}, {"oversample_factor": 3.0}),
            ({"rescore": True, "oversample_factor": 2.0}, {"oversample_factor": 2.0}),
        ],
    )
    def test_find_neighbors_rescore(self, kwargs, expected):
        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=5, **kwargs)

        assert self._last_knn()["rescore"] == expected

    @pytest.mark.parametrize(
        "kwargs, message",
        [
            ({"max_distance": 1, "min_score": 0.5}, "not both"),
            ({"max_distance": 1, "k": None}, "needs k"),
            ({"ef_search": 0}, "ef_search must be at least 1"),
            ({"oversample_factor": 0.5}, "oversample_factor must be at least 1"),
            ({"oversample_factor": 2.0, "rescore": False}, "rescore=False"),
            ({"exact": True, "ef_search": 100}, "ef_search"),
            ({"exact": True, "oversample_factor": 2.0}, "oversample_factor"),
            # OpenSearch refuses a rescore clause in a radial search, even rescore=False
            ({"max_distance": 10, "rescore": False}, "max_distance or min_score"),
            ({"min_score": 0.5, "rescore": True}, "max_distance or min_score"),
            (
                {"max_distance": 10, "oversample_factor": 2.0},
                "max_distance or min_score",
            ),
        ],
    )
    def test_find_neighbors_refuses_search_options_opensearch_cannot_run(
        self, kwargs, message
    ):
        kwargs = {"k": 5, **kwargs}
        with pytest.raises(ValueError, match=message):
            self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, **kwargs)

        self.mock_os_wrapper._search.assert_not_called()

    def test_find_neighbors_exact_scores_every_filtered_row(self):
        self.target._find_neighbors(
            [1.0, 2.0, 3.0], feature=self.f2, k=5, filter=self.f3 > 10, exact=True
        )

        body = self.mock_os_wrapper._search.call_args.kwargs["body"]
        assert body["size"] == 5
        assert "min_score" not in body
        script_score = body["query"]["script_score"]
        assert script_score["query"] == {
            "bool": {
                "filter": [
                    {"exists": {"field": "f2"}},
                    {"range": {"f3": {"gt": 10}}},
                ]
            }
        }
        assert script_score["script"] == {
            "source": "knn_score",
            "lang": "knn",
            "params": {
                "field": "f2",
                "query_value": [1.0, 2.0, 3.0],
                "space_type": "l2",
            },
        }

    @pytest.mark.parametrize(
        "similarity, space_type, max_distance, min_score",
        [
            # scores as OpenSearch 3.8 gives them: l2 1/(1+d), inner product 1-d below 0 and 1/(1+d) above
            ("l2_norm", "l2", 0.89, 1 / 1.89),
            ("dot_product", "innerproduct", -2.0, 3.0),
            ("dot_product", "innerproduct", 3.0, 0.25),
        ],
    )
    def test_find_neighbors_exact_turns_max_distance_into_min_score(
        self, mocker, similarity, space_type, max_distance, min_score
    ):
        mocker.patch.object(
            self.embedding_index.get_embedding("f2"),
            "_similarity_function_type",
            similarity,
        )

        self.target._find_neighbors(
            [1.0, 2.0, 3.0],
            feature=self.f2,
            k=5,
            max_distance=max_distance,
            exact=True,
        )

        body = self.mock_os_wrapper._search.call_args.kwargs["body"]
        assert body["min_score"] == pytest.approx(min_score)
        assert (
            body["query"]["script_score"]["script"]["params"]["space_type"]
            == space_type
        )

    @pytest.mark.parametrize(
        "max_distance, min_score", [(None, None), (1.0, 0.5), (0.0, 1.0), (2.0, 0.0)]
    )
    def test_find_neighbors_exact_cosine_scores_the_same_on_every_index(
        self, mocker, max_distance, min_score
    ):
        # knn_score scores cosine by the version that created the index: 1 + cos before OpenSearch 2.19, (1 + cos) / 2 since.
        # The Painless script gives (1 + cos) / 2 everywhere, so the distance d = 1 - cos bounds it at 1 - d / 2.
        mocker.patch.object(
            self.embedding_index.get_embedding("f2"),
            "_similarity_function_type",
            "cosine",
        )

        self.target._find_neighbors(
            [1.0, 2.0, 3.0],
            feature=self.f2,
            k=5,
            max_distance=max_distance,
            exact=True,
        )

        body = self.mock_os_wrapper._search.call_args.kwargs["body"]
        assert body.get("min_score") == (
            None if min_score is None else pytest.approx(min_score)
        )
        script = body["query"]["script_score"]["script"]
        assert script["lang"] == "painless"
        assert (
            "cosineSimilarity(params.query_value, doc[params.field])"
            in script["source"]
        )
        assert script["params"] == {"field": "f2", "query_value": [1.0, 2.0, 3.0]}

    @pytest.mark.parametrize("similarity", ["l2_norm", "cosine", "dot_product"])
    def test_find_neighbors_exact_sends_a_float_query_vector(self, mocker, similarity):
        # OpenSearch 1.3 cannot cast an integer component of the script's query vector to a double.
        mocker.patch.object(
            self.embedding_index.get_embedding("f2"),
            "_similarity_function_type",
            similarity,
        )

        self.target._find_neighbors([1, 2, 3], feature=self.f2, k=5, exact=True)

        query_value = self.mock_os_wrapper._search.call_args.kwargs["body"]["query"][
            "script_score"
        ]["script"]["params"]["query_value"]
        assert query_value == [1.0, 2.0, 3.0]
        assert all(type(component) is float for component in query_value)

    @pytest.mark.parametrize("exact", [True, False])
    def test_find_neighbors_returns_a_zero_score_as_infinitely_far(self, exact):
        # A vector opposite to the query scores 0 under cosine; it must not lose the other neighbors to a ZeroDivisionError.
        self.mock_os_wrapper._search.return_value = {
            "hits": {
                "hits": [
                    {"_score": 1.0, "_source": {"f1": 1}},
                    {"_score": 0.0, "_source": {"f1": 2}},
                ]
            }
        }

        results = self.target._find_neighbors(
            [1.0, 2.0, 3.0], feature=self.f2, k=2, exact=exact
        )

        assert [distance for distance, _ in results] == [0.0, math.inf]

    def _typed(self, mocker, data_type, dimension, similarity="l2_norm"):
        feature = self.embedding_index.get_embedding("f2")
        mocker.patch.object(feature, "_data_type", data_type)
        mocker.patch.object(feature, "_dimension", dimension)
        mocker.patch.object(feature, "_similarity_function_type", similarity)

    def test_find_neighbors_sends_a_byte_query_as_integers(self, mocker):
        self._typed(mocker, "byte", 3)

        self.target._find_neighbors([1.0, -128, 127], feature=self.f2, k=5)

        vector = self._last_knn()["vector"]
        assert vector == [1, -128, 127]
        assert all(type(component) is int for component in vector)

    @pytest.mark.parametrize(
        "data_type, dimension, vector, message",
        [
            ("byte", 3, [1.5, 2, 3], "integers from -128 to 127"),
            ("byte", 3, [200, 0, 0], "integers from -128 to 127"),
            ("byte", 3, [1, 2], "3 components, got 2"),
            # 16 bits are 2 components of 8
            ("binary", 16, [1, 2, 3], "so 2 components, got 3"),
            ("binary", 16, [255, 0], "integers from -128 to 127"),
        ],
    )
    def test_find_neighbors_refuses_a_query_the_data_type_cannot_hold(
        self, mocker, data_type, dimension, vector, message
    ):
        self._typed(
            mocker,
            data_type,
            dimension,
            "hamming" if data_type == "binary" else "l2_norm",
        )

        with pytest.raises(ValueError, match=message):
            self.target._find_neighbors(vector, feature=self.f2, k=5)

        self.mock_os_wrapper._search.assert_not_called()

    def test_find_neighbors_refuses_a_radial_search_of_binary_vectors(self, mocker):
        # OpenSearch: "Binary data type does not support radial search"
        self._typed(mocker, "binary", 16, "hamming")

        with pytest.raises(ValueError, match="search on binary vectors"):
            self.target._find_neighbors([0, 0], feature=self.f2, k=5, max_distance=2)

        self.mock_os_wrapper._search.assert_not_called()

    @pytest.mark.parametrize(
        "mode, compression, refused",
        [
            # measured on OpenSearch 3.8: radial search only on full-precision or 16-bit vectors
            (None, None, False),
            (None, "2x", False),
            ("on_disk", "2x", False),
            (None, "8x", True),
            (None, "32x", True),
            ("on_disk", None, True),  # on_disk compresses 32x by default
        ],
    )
    def test_find_neighbors_radial_on_quantized_vectors(
        self, mocker, mode, compression, refused
    ):
        feature = self.embedding_index.get_embedding("f2")
        mocker.patch.object(feature, "_mode", mode)
        mocker.patch.object(feature, "_compression_level", compression)

        if refused:
            with pytest.raises(ValueError, match="exact=True"):
                self.target._find_neighbors(
                    [1.0, 2.0, 3.0], feature=self.f2, k=5, max_distance=2
                )
            self.mock_os_wrapper._search.assert_not_called()
            # the exact search bounds its own scores, so it runs
            self.target._find_neighbors(
                [1.0, 2.0, 3.0], feature=self.f2, k=5, max_distance=2, exact=True
            )
        else:
            self.target._find_neighbors(
                [1.0, 2.0, 3.0], feature=self.f2, k=5, max_distance=2
            )
        self.mock_os_wrapper._search.assert_called_once()

    def test_find_neighbors_exact_hamming_bounds_the_bit_distance(self, mocker):
        # An exact search bounds its own scores, so it takes a bound on binary vectors; hamming scores 1 / (1 + bits).
        self._typed(mocker, "binary", 16, "hamming")

        self.target._find_neighbors(
            [1, 0], feature=self.f2, k=5, exact=True, max_distance=3
        )

        body = self.mock_os_wrapper._search.call_args.kwargs["body"]
        assert body["min_score"] == pytest.approx(0.25)
        assert body["query"]["script_score"]["script"]["params"] == {
            "field": "f2",
            "query_value": [1.0, 0.0],
            "space_type": "hamming",
        }

    def test_find_neighbors_exact_asks_for_every_shard(self):
        self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=1, exact=True)

        assert self.mock_os_wrapper._search.call_args.kwargs["params"] == {
            "allow_partial_search_results": "false"
        }

    @pytest.mark.parametrize(
        "response, message",
        [
            # what OpenSearch 3.8 answered with the primary of one of two shards unassigned: no failure, no error
            (
                {
                    "_shards": {"total": 2, "successful": 1, "skipped": 0, "failed": 0},
                    "timed_out": False,
                },
                "reached 1 of 2 shards",
            ),
            (
                {
                    "_shards": {"total": 2, "successful": 2, "skipped": 0, "failed": 0},
                    "timed_out": True,
                },
                "timed out",
            ),
        ],
    )
    def test_find_neighbors_exact_refuses_an_incomplete_response(
        self, response, message
    ):
        self.mock_os_wrapper._search.return_value = {
            **response,
            "hits": {"hits": [{"_score": 0.5, "_source": {"f1": 4004}}]},
        }

        with pytest.raises(FeatureStoreException, match=message):
            self.target._find_neighbors(
                [-1.0, 0.0, 0.0], feature=self.f2, k=1, exact=True
            )

    def test_find_neighbors_exact_explains_unavailable_shards(self, mocker):
        # With allow_partial_search_results=false, OpenSearch refuses the search with a 503 instead.
        client = MagicMock()
        client.search.side_effect = TransportError(
            503,
            "search_phase_execution_exception",
            {
                "error": {
                    "root_cause": [],
                    "type": "search_phase_execution_exception",
                    "reason": "Partial shards failure (1 shards unavailable)",
                }
            },
        )
        mocker.patch(
            "hsfs.core.vector_db_client.OpenSearchClientSingleton",
            return_value=ProjectOpenSearchClient(
                client, feature_store_id=99, is_cluster_client=False
            ),
        )

        with pytest.raises(FeatureStoreException, match="1 shards unavailable"):
            self.target._find_neighbors(
                [-1.0, 0.0, 0.0], feature=self.f2, k=1, exact=True
            )

        assert (
            client.search.call_args.kwargs["params"]["allow_partial_search_results"]
            == "false"
        )

    def test_find_neighbors_approximate_keeps_partial_results(self):
        # Only the exact search is the reference that must be complete; the approximate one is unchanged.
        self.mock_os_wrapper._search.return_value = {
            "_shards": {"total": 2, "successful": 1, "skipped": 0, "failed": 0},
            "hits": {"hits": [{"_score": 0.5, "_source": {"f1": 4}}]},
        }

        assert (
            len(self.target._find_neighbors([1.0, 2.0, 3.0], feature=self.f2, k=1)) == 1
        )
        assert "params" not in self.mock_os_wrapper._search.call_args.kwargs

    def test_find_neighbors_explains_a_search_option_opensearch_refuses(self, mocker):
        client = MagicMock()
        client.indices.get_field_mapping.return_value = self._field_mapping(
            "f2", "faiss"
        )
        client.search.side_effect = self._opensearch_error(
            "x_content_parse_exception", "[knn] unknown field [method_parameters]"
        )
        mocker.patch(
            "hsfs.core.vector_db_client.OpenSearchClientSingleton",
            return_value=ProjectOpenSearchClient(
                client, feature_store_id=99, is_cluster_client=False
            ),
        )

        with pytest.raises(FeatureStoreException) as e:
            self.target._find_neighbors(
                [1.0, 2.0, 3.0], feature=self.f2, k=2, ef_search=200
            )

        assert "ef_search" in str(e.value)
        assert "[knn] unknown field [method_parameters]" in str(e.value)
        assert "2.16" in str(e.value)

    # endregion


class TestBatchedEmbeddingReads:
    """One round trip per embedding group, not one per entry.

    A batch of N entries joined to J embedding groups used to cost N times J
    sequential reads before the online store was touched at all.
    """

    schema = [Feature("col", type="string")]

    def _client(self, mocker, hits_per_entry):
        client = vector_db_client.VectorDbClient.__new__(
            vector_db_client.VectorDbClient
        )
        client._fg_vdb_col_fg_col_map = {1: {"vdb_col": "col"}}
        client._fg_col_vdb_col_map = {1: {"col": "vdb_col"}}
        client._fg_vdb_col_td_col_map = {1: {"vdb_col": "col"}}
        client._fg_embedding_map = {1: mocker.Mock()}
        mocker.patch.object(
            vector_db_client.VectorDbClient,
            "_convert_to_pandas_type",
            side_effect=lambda _s, r: r,
        )
        searches = {}
        opensearch = mocker.Mock()
        opensearch._multi_search.side_effect = lambda body: (
            searches.update(body=body)
            or {"responses": [{"hits": {"hits": hits}} for hits in hits_per_entry]}
        )
        mocker.patch(
            "hsfs.core.vector_db_client.OpenSearchClientSingleton",
            return_value=opensearch,
        )
        return client, opensearch, searches

    def test_one_request_carries_every_entry(self, mocker):
        client, opensearch, searches = self._client(
            mocker,
            [[{"_source": {"vdb_col": "a"}}], [{"_source": {"vdb_col": "b"}}]],
        )

        results = client._read_many(
            1, self.schema, [{"col": "a"}, {"col": "b"}], index_name="idx"
        )

        assert results == [[{"col": "a"}], [{"col": "b"}]]
        assert opensearch._multi_search.call_count == 1
        # a header and a body per entry
        assert len(searches["body"]) == 4
        assert searches["body"][0] == {"index": "idx"}
        assert searches["body"][1]["query"] == {
            "bool": {
                "must": [
                    client._convert_string_filter("vdb_col", Filter.EQ, "a"),
                ]
            }
        }

    def test_a_longer_key_with_the_same_words_is_not_the_row_asked_for(self, mocker):
        # What an index without the `keyword` subfield answers for the key `customer`.
        client, _, _ = self._client(
            mocker,
            [
                [
                    {"_source": {"vdb_col": "customer west"}},
                    {"_source": {"vdb_col": "customer"}},
                ],
                [{"_source": {"vdb_col": "Customer"}}],
            ],
        )

        results = client._read_many(
            1,
            self.schema,
            [{"col": "customer"}, {"col": "customer"}],
            index_name="idx",
        )

        assert results == [[{"col": "customer"}], []]

    def test_a_number_given_for_a_string_key_is_compared_as_text(self, mocker):
        client, _, _ = self._client(
            mocker,
            [[{"_source": {"vdb_col": "123-west"}}, {"_source": {"vdb_col": "123"}}]],
        )

        results = client._read_many(1, self.schema, [{"col": 123}], index_name="idx")

        assert results == [[{"col": "123"}]]

    def test_a_string_enum_is_compared_by_its_value(self, mocker):
        class Region(str, Enum):
            WEST = "west"

        client, _, _ = self._client(mocker, [[{"_source": {"vdb_col": "west"}}]])

        results = client._read_many(
            1, self.schema, [{"col": Region.WEST}], index_name="idx"
        )

        assert results == [[{"col": "west"}]]

    def test_an_entry_that_matched_nothing_keeps_its_place(self, mocker):
        client, _, _ = self._client(mocker, [[], [{"_source": {"vdb_col": "b"}}]])

        results = client._read_many(
            1, self.schema, [{"col": "a"}, {"col": "b"}], index_name="idx"
        )

        assert results == [[], [{"col": "b"}]]

    def test_no_entries_is_no_request(self, mocker):
        client, opensearch, _ = self._client(mocker, [])

        assert client._read_many(1, self.schema, [], index_name="idx") == []
        opensearch._multi_search.assert_not_called()

    def test_a_feature_group_without_an_embedding_is_refused(self, mocker):
        client, _, _ = self._client(mocker, [])

        with pytest.raises(FeatureStoreException, match="does not have embedding"):
            client._read_many(99, self.schema, [{"col": "a"}], index_name="idx")
