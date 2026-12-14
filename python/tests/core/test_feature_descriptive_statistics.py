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

import pytest
from hsfs.core.feature_descriptive_statistics import FeatureDescriptiveStatistics


class TestFeatureDescriptiveStatistics:
    def test_from_response_json_fractional(self, backend_fixtures):
        # Arrange
        result_json = backend_fixtures["feature_descriptive_statistics"][
            "get_fractional_feature_statistics"
        ]["response"]

        # Act
        result = FeatureDescriptiveStatistics.from_response_json(result_json)

        # Assert
        assert isinstance(result, FeatureDescriptiveStatistics)
        assert result._id == 52
        assert result._feature_name == "amount"
        assert result._feature_type == "Fractional"
        assert result._count == 4
        assert result._completeness == 1
        assert result._num_non_null_values == 7
        assert result._num_null_values == 8
        assert result._approx_num_distinct_values == 9
        assert result._min == 1
        assert result._max == 2
        assert result._sum == 3
        assert result._mean == 5.1
        assert result._std_dev == 6.1
        assert result._percentiles == {"25%": 0.4, "50%": 0.6, "75%": 0.86}
        assert result._distinctness == 0.9
        assert result._entropy == 0.8
        assert result._uniqueness == 0.7
        assert result._exact_num_distinct_values == 10
        assert result._extended_statistics is None

    def test_from_response_json_integral(self, backend_fixtures):
        # Arrange
        result_json = backend_fixtures["feature_descriptive_statistics"][
            "get_integral_feature_statistics"
        ]["response"]

        # Act
        result = FeatureDescriptiveStatistics.from_response_json(result_json)

        # Assert
        assert isinstance(result, FeatureDescriptiveStatistics)
        assert result._id == 52
        assert result._feature_name == "age"
        assert result._feature_type == "Integral"
        assert result._count == 4
        assert result._completeness == 1
        assert result._num_non_null_values == 7
        assert result._num_null_values == 8
        assert result._approx_num_distinct_values == 9
        assert result._min == 1
        assert result._max == 2
        assert result._sum == 3
        assert result._mean == 5.1
        assert result._std_dev == 6.1
        assert result._percentiles == {"25%": 0.4, "50%": 0.6, "75%": 0.86}
        assert result._distinctness == 0.9
        assert result._entropy == 0.8
        assert result._uniqueness == 0.7
        assert result._exact_num_distinct_values == 10
        assert result._extended_statistics is None

    def test_from_response_json_string(self, backend_fixtures):
        # Arrange
        result_json = backend_fixtures["feature_descriptive_statistics"][
            "get_string_feature_statistics"
        ]["response"]

        # Act
        result = FeatureDescriptiveStatistics.from_response_json(result_json)

        # Assert
        assert isinstance(result, FeatureDescriptiveStatistics)
        assert result._id == 52
        assert result._feature_name == "first_name"
        assert result._feature_type == "String"
        assert result._count == 4
        assert result._completeness == 1
        assert result._num_non_null_values == 7
        assert result._num_null_values == 8
        assert result._approx_num_distinct_values == 9
        assert result._distinctness == 0.9
        assert result._entropy == 0.8
        assert result._uniqueness == 0.7
        assert result._exact_num_distinct_values == 10
        assert result._extended_statistics is None

    def test_from_response_json_boolean(self, backend_fixtures):
        # Arrange
        result_json = backend_fixtures["feature_descriptive_statistics"][
            "get_boolean_feature_statistics"
        ]["response"]

        # Act
        result = FeatureDescriptiveStatistics.from_response_json(result_json)

        # Assert
        assert isinstance(result, FeatureDescriptiveStatistics)
        assert result._id == 52
        assert result._feature_name == "is_active"
        assert result._feature_type == "Boolean"
        assert result._count == 4
        assert result._completeness == 1
        assert result._num_non_null_values == 7
        assert result._num_null_values == 8
        assert result._approx_num_distinct_values == 9
        assert result._distinctness == 0.9
        assert result._entropy == 0.8
        assert result._uniqueness == 0.7
        assert result._exact_num_distinct_values == 10
        assert result._extended_statistics is None

    def test_from_response_json_for_empty_data(self, backend_fixtures):
        # Arrange
        result_json = backend_fixtures["feature_descriptive_statistics"][
            "get_for_empty_data"
        ]["response"]

        # Act
        result = FeatureDescriptiveStatistics.from_response_json(result_json)

        # Assert
        assert isinstance(result, FeatureDescriptiveStatistics)
        assert result._id == 52
        assert result._feature_name == "amount"
        assert result._count == 0
        assert result._feature_type is None
        assert result._completeness is None
        assert result._num_non_null_values is None
        assert result._num_null_values is None
        assert result._approx_num_distinct_values is None
        assert result._min is None
        assert result._max is None
        assert result._sum is None
        assert result._mean is None
        assert result._std_dev is None
        assert result._percentiles is None
        assert result._distinctness is None
        assert result._entropy is None
        assert result._uniqueness is None
        assert result._exact_num_distinct_values is None
        assert result._extended_statistics is None

    def test_from_response_before_transformation_functions(self, backend_fixtures):
        # Arrange
        result_json = backend_fixtures["feature_descriptive_statistics"][
            "get_before_transformation_functions"
        ]["response"]

        # Act
        result = FeatureDescriptiveStatistics.from_response_json(result_json)

        # Assert
        assert isinstance(result, FeatureDescriptiveStatistics)
        assert result._id == 52
        assert result._feature_name == "amount"
        assert result._feature_type is None
        assert result._count is None
        assert result._completeness is None
        assert result._num_non_null_values is None
        assert result._num_null_values is None
        assert result._approx_num_distinct_values is None
        assert result._min is None
        assert result._max is None
        assert result._sum is None
        assert result._mean is None
        assert result._std_dev is None
        assert result._percentiles is None
        assert result._distinctness is None
        assert result._entropy is None
        assert result._uniqueness is None
        assert result._exact_num_distinct_values is None
        assert isinstance(result._extended_statistics, dict)
        assert "unique_values" in result._extended_statistics

    def test_from_response_json_with_extended_statistics(self, backend_fixtures):
        # Arrange
        result_json = backend_fixtures["feature_descriptive_statistics"][
            "get_with_extended_statistics"
        ]["response"]

        # Act
        result = FeatureDescriptiveStatistics.from_response_json(result_json)

        # Assert
        assert isinstance(result, FeatureDescriptiveStatistics)
        assert result._id == 52
        assert result._feature_name == "age"
        assert result._feature_type == "Integral"
        assert result._count == 4
        assert result._completeness == 1
        assert result._num_non_null_values == 7
        assert result._num_null_values == 8
        assert result._approx_num_distinct_values == 9
        assert result._min == 1
        assert result._max == 2
        assert result._sum == 3
        assert result._mean == 5.1
        assert result._std_dev == 6.1
        assert result._percentiles == {"25%": 0.4, "50%": 0.6, "75%": 0.86}
        assert result._distinctness == 0.9
        assert result._entropy == 0.8
        assert result._uniqueness == 0.7
        assert result._exact_num_distinct_values == 10
        assert isinstance(result._extended_statistics, dict)
        assert "correlations" in result._extended_statistics
        assert "histogram" in result._extended_statistics

    def test_from_deequ_json_fractional(self, backend_fixtures):
        # Arrange
        result_json = backend_fixtures["feature_descriptive_statistics"][
            "get_deequ_fractional_feature_statistics"
        ]["response"]

        # Act
        result = FeatureDescriptiveStatistics._from_deequ_json(result_json)

        # Assert
        assert isinstance(result, FeatureDescriptiveStatistics)
        assert result._feature_name == "amount"
        assert result._feature_type == "Fractional"
        assert result._count == 15
        assert result._completeness == 1
        assert result._num_non_null_values == 7
        assert result._num_null_values == 8
        assert result._approx_num_distinct_values == 9
        assert result._min == 1
        assert result._max == 2
        assert result._sum == 3
        assert result._mean == 5.1
        assert result._std_dev == 6.1
        # assert result._percentiles == {"25%": 0.4, "50%": 0.6, "75%": 0.86}  # TODO: Parse deequ approxPercentiles
        assert result._distinctness == 0.9
        assert result._entropy == 0.8
        assert result._uniqueness == 0.7
        assert result._exact_num_distinct_values == 10

    def test_from_deequ_json_integral(self, backend_fixtures):
        # Arrange
        result_json = backend_fixtures["feature_descriptive_statistics"][
            "get_deequ_integral_feature_statistics"
        ]["response"]

        # Act
        result = FeatureDescriptiveStatistics._from_deequ_json(result_json)

        # Assert
        assert isinstance(result, FeatureDescriptiveStatistics)
        assert result._feature_name == "age"
        assert result._feature_type == "Integral"
        assert result._count == 15
        assert result._completeness == 1
        assert result._num_non_null_values == 7
        assert result._num_null_values == 8
        assert result._approx_num_distinct_values == 9
        assert result._min == 1
        assert result._max == 2
        assert result._sum == 3
        assert result._mean == 5.1
        assert result._std_dev == 6.1
        # assert result._percentiles == {"25%": 0.4, "50%": 0.6, "75%": 0.86}  # TODO: Parse deequ approxPercentiles
        assert result._distinctness == 0.9
        assert result._entropy == 0.8
        assert result._uniqueness == 0.7
        assert result._exact_num_distinct_values == 10

    def test_from_deequ_json_string(self, backend_fixtures):
        # Arrange
        result_json = backend_fixtures["feature_descriptive_statistics"][
            "get_deequ_string_feature_statistics"
        ]["response"]

        # Act
        result = FeatureDescriptiveStatistics._from_deequ_json(result_json)

        # Assert
        assert isinstance(result, FeatureDescriptiveStatistics)
        assert result._feature_name == "first_name"
        assert result._feature_type == "String"
        assert result._count == 15
        assert result._completeness == 1
        assert result._num_non_null_values == 7
        assert result._num_null_values == 8
        assert result._approx_num_distinct_values == 9
        assert result._distinctness == 0.9
        assert result._entropy == 0.8
        assert result._uniqueness == 0.7
        assert result._exact_num_distinct_values == 10

    def test_from_deequ_json_boolean(self, backend_fixtures):
        # Arrange
        result_json = backend_fixtures["feature_descriptive_statistics"][
            "get_deequ_boolean_feature_statistics"
        ]["response"]

        # Act
        result = FeatureDescriptiveStatistics._from_deequ_json(result_json)

        # Assert
        assert isinstance(result, FeatureDescriptiveStatistics)
        assert result._feature_name == "is_active"
        assert result._feature_type == "Boolean"
        assert result._count == 15
        assert result._completeness == 1
        assert result._num_non_null_values == 7
        assert result._num_null_values == 8
        assert result._approx_num_distinct_values == 9
        assert result._distinctness == 0.9
        assert result._entropy == 0.8
        assert result._uniqueness == 0.7
        assert result._exact_num_distinct_values == 10

    def test_from_deequ_json_kll_legacy_format(self):
        # Legacy Deequ KLL wrapper — dict with "buckets" + "sketch" keys.
        # from_deequ_json must carry it through unchanged so Phase 2.B can
        # dispatch on the absence of "kllFormat".
        json_dict = {
            "column": "amount",
            "dataType": "Fractional",
            "numRecordsNull": 0,
            "numRecordsNonNull": 10,
            "kll": {
                "buckets": [
                    {"low_value": 0.0, "high_value": 1.0, "count": 5, "ratio": 0.5},
                    {"low_value": 1.0, "high_value": 2.0, "count": 5, "ratio": 0.5},
                ],
                "sketch": {"parameters": {"c": 0.64, "k": 2048.0}, "data": "[[...]]"},
            },
        }

        result = FeatureDescriptiveStatistics._from_deequ_json(json_dict)

        assert result._extended_statistics is not None
        kll = result._extended_statistics["kll"]
        assert "buckets" in kll
        assert "sketch" in kll
        assert "kllFormat" not in kll  # legacy marker: no version key
        assert kll["sketch"]["parameters"]["k"] == 2048.0

    def test_from_deequ_json_kll_native_format(self):
        # Native datasketches-java KLL — dict with "kllFormat", "bytes", and "buckets".
        # from_deequ_json must carry it through unchanged so Phase 2.B's merge path
        # can dispatch on kllFormat == "datasketches-native-v1".
        json_dict = {
            "column": "amount",
            "dataType": "Fractional",
            "numRecordsNull": 0,
            "numRecordsNonNull": 10,
            "kll": {
                "kllFormat": "datasketches-native-v1",
                "bytes": "AgEAAIAAAAAAAAAAAAAAAA==",
                "buckets": [
                    {"low_value": 0.0, "high_value": 1.0, "count": 5, "ratio": 0.5},
                    {"low_value": 1.0, "high_value": 2.0, "count": 5, "ratio": 0.5},
                ],
            },
        }

        result = FeatureDescriptiveStatistics._from_deequ_json(json_dict)

        assert result._extended_statistics is not None
        kll = result._extended_statistics["kll"]
        assert kll.get("kllFormat") == "datasketches-native-v1"
        assert kll.get("bytes") == "AgEAAIAAAAAAAAAAAAAAAA=="
        assert "buckets" in kll

    def test_to_dict_scrubs_non_finite_values(self):
        # NaN/Infinity are not valid JSON and abort the statistics
        # registration on the backend
        fds = FeatureDescriptiveStatistics(
            feature_name="constant_col",
            count=10,
            min=1.0,
            max=float("inf"),
            sum=float("-inf"),
            mean=float("nan"),
            std_dev=float("nan"),
            completeness=float("nan"),
            distinctness=float("nan"),
            entropy=float("inf"),
            uniqueness=0.5,
            percentiles=[1.0, float("nan"), 3.0],
        )

        result = fds.to_dict()

        assert result["min"] == 1.0
        assert result["max"] is None
        assert result["sum"] is None
        assert result["mean"] is None
        assert result["stdDev"] is None
        assert result["completeness"] is None
        assert result["distinctness"] is None
        assert result["entropy"] is None
        assert result["uniqueness"] == 0.5
        assert result["percentiles"] == [1.0, None, 3.0]

    def test_to_dict_scrubs_non_finite_percentiles_mapping(self):
        fds = FeatureDescriptiveStatistics(
            feature_name="amount",
            count=10,
            percentiles={"25%": 0.4, "50%": float("nan"), "75%": 0.86},
        )

        result = fds.to_dict()

        assert result["percentiles"] == {"25%": 0.4, "50%": None, "75%": 0.86}


class TestLacksStatistics:
    @pytest.mark.parametrize(
        ("fds_kwargs", "flags", "lacks"),
        [
            ({"feature_type": "String"}, {"histograms": True}, True),
            (
                {"feature_type": "String", "extended_statistics": {"histogram": []}},
                {"histograms": True},
                False,
            ),
            ({"feature_type": "Boolean"}, {"correlations": True, "kll": True}, False),
            ({"feature_type": "Integral"}, {"correlations": True}, True),
            (
                {
                    "feature_type": "Fractional",
                    "extended_statistics": {"correlations": []},
                },
                {"correlations": True},
                False,
            ),
            ({"feature_type": "Integral", "min": 0, "max": 10}, {"kll": True}, True),
            (
                {
                    "feature_type": "Integral",
                    "min": 0,
                    "max": 10,
                    "extended_statistics": {"kll": {}},
                },
                {"kll": True},
                False,
            ),
            # all null: no finite value to sketch
            ({"feature_type": "Fractional"}, {"kll": True}, False),
            # a NaN or an infinity in the column: registered without min or max
            ({"feature_type": "Fractional", "min": 0.0}, {"kll": True}, False),
            (
                {"feature_type": "Fractional", "min": 5.0, "max": 5.0},
                {"kll": True},
                True,
            ),
            # the range overflows
            (
                {"feature_type": "Fractional", "min": -1e308, "max": 1e308},
                {"kll": True},
                False,
            ),
            # the bucket edges round onto each other
            (
                {"feature_type": "Fractional", "min": 1e16, "max": 1e16 + 2},
                {"kll": True},
                False,
            ),
            ({"feature_type": "String"}, {"exact_uniqueness": True}, True),
            (
                {"feature_type": "String", "uniqueness": 0.5},
                {"exact_uniqueness": True},
                False,
            ),
            ({"feature_type": "Integral"}, {}, False),
        ],
    )
    def test_lacks_statistics(self, fds_kwargs, flags, lacks):
        fds = FeatureDescriptiveStatistics(feature_name="f", **fds_kwargs)

        assert fds._lacks_statistics(**flags) is lacks
