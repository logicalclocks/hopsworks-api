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

import multiprocessing
import pickle
import sys
import threading
from datetime import date, datetime, time

import pandas as pd
import pytest
from hopsworks_common.client.exceptions import TransformationFunctionException
from hsfs import hopsworks_udf
from hsfs.client.exceptions import FeatureStoreException
from hsfs.hopsworks_udf import (
    HopsworksUdf,
    TransformationFeature,
    UDFExecutionMode,
    udf,
)
from hsfs.transformation_statistics import TransformationStatistics


class TestHopsworksUdf:
    def test_udf_creation_invalid_execution_mode(self):
        with pytest.raises(FeatureStoreException) as exception:

            @udf(return_type=int, mode="invalid")
            def test(feature):
                pass

        assert (
            str(exception.value)
            == "Invalid execution mode `invalid` for UDF. Please use `default`, `python` or `pandas` instead."
        )

    def test_udf_creation_default_execution_mode(self):
        @udf(return_type=int)
        def test(feature):
            pass

        assert test.execution_mode == UDFExecutionMode.DEFAULT

        @udf(return_type=int, mode="default")
        def test1(feature):
            pass

        assert test1.execution_mode == UDFExecutionMode.DEFAULT

    def test_udf_creation_python_execution_mode(self):
        @udf(return_type=int, mode="python")
        def test(feature):
            pass

        assert test.execution_mode == UDFExecutionMode.PYTHON

    def test_udf_creation_pandas_execution_mode(self):
        @udf(return_type=int, mode="pandas")
        def test(feature):
            pass

        assert test.execution_mode == UDFExecutionMode.PANDAS

    def test_validate_and_convert_output_types_one_elements(self):
        assert HopsworksUdf._validate_and_convert_output_types([int]) == ["bigint"]

        assert HopsworksUdf._validate_and_convert_output_types([float]) == ["double"]

        assert HopsworksUdf._validate_and_convert_output_types([str]) == ["string"]

        assert HopsworksUdf._validate_and_convert_output_types([bool]) == ["boolean"]

        assert HopsworksUdf._validate_and_convert_output_types([datetime]) == [
            "timestamp"
        ]

        assert HopsworksUdf._validate_and_convert_output_types([time]) == ["timestamp"]

        assert HopsworksUdf._validate_and_convert_output_types([date]) == ["date"]

        with pytest.raises(FeatureStoreException) as exception:
            HopsworksUdf._validate_and_convert_output_types([pd.DatetimeTZDtype])

        assert (
            str(exception.value)
            == f"Output type {pd.DatetimeTZDtype} is not supported. Please refer to the documentation to get more information on the supported types."
        )

    def test_validate_and_convert_output_types_multiple_types(self):
        assert HopsworksUdf._validate_and_convert_output_types(
            [int, float, str, bool, datetime, date, time]
        ) == ["bigint", "double", "string", "boolean", "timestamp", "date", "timestamp"]

        assert HopsworksUdf._validate_and_convert_output_types(
            ["bigint", "double", "string", "boolean", "timestamp", "date"]
        ) == ["bigint", "double", "string", "boolean", "timestamp", "date"]

        with pytest.raises(FeatureStoreException) as exception:
            HopsworksUdf._validate_and_convert_output_types([pd.DatetimeTZDtype])

        assert (
            str(exception.value)
            == f"Output type {pd.DatetimeTZDtype} is not supported. Please refer to the documentation to get more information on the supported types."
        )

    def test_validate_and_convert_output_types_invalid_types(self):
        with pytest.raises(FeatureStoreException) as exception:
            HopsworksUdf._validate_and_convert_output_types([pd.DatetimeTZDtype])

        assert (
            str(exception.value)
            == f"Output type {pd.DatetimeTZDtype} is not supported. Please refer to the documentation to get more information on the supported types."
        )

        with pytest.raises(FeatureStoreException) as exception:
            HopsworksUdf._validate_and_convert_output_types([int, pd.DatetimeTZDtype])

        assert (
            str(exception.value)
            == f"Output type {pd.DatetimeTZDtype} is not supported. Please refer to the documentation to get more information on the supported types."
        )

        with pytest.raises(FeatureStoreException) as exception:
            HopsworksUdf._validate_and_convert_output_types([int, "pd.DatetimeTZDtype"])

        assert (
            str(exception.value)
            == "Output type pd.DatetimeTZDtype is not supported. Please refer to the documentation to get more information on the supported types."
        )

    def test_get_module_imports(self):
        assert HopsworksUdf._get_module_imports(
            "python/tests/test_helpers/transformation_test_helper.py"
        ) == [
            "import pandas as pd",
            "from hsfs.transformation_statistics import TransformationStatistics",
        ]

    @pytest.mark.parametrize(
        ("header", "city", "encoding"),
        [
            ("", "Łódź", "utf-8"),
            ("# -*- coding: latin-1 -*-\n", "Malmö", "latin-1"),
        ],
        ids=["utf-8", "declared"],
    )
    def test_get_module_imports_reads_the_file_as_python_does(
        self, tmp_path, header, city, encoding
    ):
        # Not in the locale's encoding: on Windows that is a code page such as cp1252,
        # which has no character for the second byte of Ł in UTF-8.
        path = tmp_path / "udf.py"
        text = f"{header}import pandas as pd\n\n\ndef city():\n    return '{city}'\n"
        path.write_bytes(text.encode(encoding))
        assert HopsworksUdf._get_module_imports(str(path)) == ["import pandas as pd"]

    def test_extract_source_code(self):
        from .test_helpers.transformation_test_helper import test_function

        assert (
            HopsworksUdf._extract_source_code(test_function).strip()
            == """import pandas as pd
from hsfs.transformation_statistics import TransformationStatistics
def test_function():
    return True"""
        )

    def test_extract_function_arguments_no_arguments(self):
        from .test_helpers.transformation_test_helper import test_function

        with pytest.raises(FeatureStoreException) as exception:
            HopsworksUdf._extract_function_arguments(test_function)

        assert (
            str(exception.value)
            == "No arguments present in the provided user defined function. Please provide at least one argument in the defined user defined function."
        )

    def test_extract_function_arguments_one_argument(self):
        from .test_helpers.transformation_test_helper import test_function_one_argument

        function_argument = HopsworksUdf._extract_function_arguments(
            test_function_one_argument
        )

        assert function_argument == [
            TransformationFeature(feature_name="arg1", statistic_argument_name=None)
        ]

    def test_extract_function_arguments_one_argument_with_statistics(self):
        from .test_helpers.transformation_test_helper import (
            test_function_one_argument_with_statistics,
        )

        function_argument = HopsworksUdf._extract_function_arguments(
            test_function_one_argument_with_statistics
        )

        assert function_argument == [
            TransformationFeature(feature_name="arg1", statistic_argument_name="arg1")
        ]

    def test_extract_function_arguments_one_argument_with_typehint(self):
        from .test_helpers.transformation_test_helper import (
            test_function_one_argument_with_typehints,
        )

        function_argument = HopsworksUdf._extract_function_arguments(
            test_function_one_argument_with_typehints
        )

        assert function_argument == [
            TransformationFeature(feature_name="arg1", statistic_argument_name=None)
        ]

    def test_extract_function_arguments_one_argument_with_statistics_and_typehints(
        self,
    ):
        from .test_helpers.transformation_test_helper import (
            test_function_one_argument_with_statistics_and_typehints,
        )

        function_argument = HopsworksUdf._extract_function_arguments(
            test_function_one_argument_with_statistics_and_typehints
        )

        assert function_argument == [
            TransformationFeature(feature_name="arg1", statistic_argument_name="arg1")
        ]

    def test_extract_function_arguments_multiple_argument(self):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument,
        )

        function_argument = HopsworksUdf._extract_function_arguments(
            test_function_multiple_argument
        )

        assert function_argument == [
            TransformationFeature(feature_name="arg1", statistic_argument_name=None),
            TransformationFeature(feature_name="arg2", statistic_argument_name=None),
        ]

    def test_extract_function_arguments_multiple_argument_with_statistics(self):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_with_statistics,
        )

        function_argument = HopsworksUdf._extract_function_arguments(
            test_function_multiple_argument_with_statistics
        )

        assert function_argument == [
            TransformationFeature(feature_name="arg1", statistic_argument_name="arg1"),
            TransformationFeature(feature_name="arg2", statistic_argument_name=None),
            TransformationFeature(feature_name="arg3", statistic_argument_name="arg3"),
        ]

    def test_extract_function_arguments_multiple_argument_with_typehints(self):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_with_typehints,
        )

        function_argument = HopsworksUdf._extract_function_arguments(
            test_function_multiple_argument_with_typehints
        )

        assert function_argument == [
            TransformationFeature(feature_name="arg1", statistic_argument_name=None),
            TransformationFeature(feature_name="arg2", statistic_argument_name=None),
        ]

    def test_extract_function_arguments_multiple_argument_with_statistics_and_typehints(
        self,
    ):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_with_statistics_and_typehints,
        )

        function_argument = HopsworksUdf._extract_function_arguments(
            test_function_multiple_argument_with_statistics_and_typehints
        )

        assert function_argument == [
            TransformationFeature(feature_name="arg1", statistic_argument_name="arg1"),
            TransformationFeature(feature_name="arg2", statistic_argument_name="arg2"),
        ]

    def test_extract_function_arguments_multiple_argument_with_mixed_statistics_and_typehints(
        self,
    ):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_with_mixed_statistics_and_typehints,
        )

        function_argument = HopsworksUdf._extract_function_arguments(
            test_function_multiple_argument_with_mixed_statistics_and_typehints
        )

        assert function_argument == [
            TransformationFeature(feature_name="arg1", statistic_argument_name="arg1"),
            TransformationFeature(feature_name="arg2", statistic_argument_name=None),
            TransformationFeature(feature_name="arg3", statistic_argument_name="arg3"),
        ]

    def test_extract_function_arguments_multiple_argument_all_parameter_with_spaces(
        self,
    ):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_all_parameter_with_spaces,
        )

        function_argument = HopsworksUdf._extract_function_arguments(
            test_function_multiple_argument_all_parameter_with_spaces
        )

        assert function_argument == [
            TransformationFeature(feature_name="arg1", statistic_argument_name="arg1"),
            TransformationFeature(feature_name="arg2", statistic_argument_name="arg2"),
        ]

    def test_extract_function_arguments_multiple_argument_all_parameter_multiline(self):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_all_parameter_multiline,
        )

        function_argument = HopsworksUdf._extract_function_arguments(
            test_function_multiple_argument_all_parameter_multiline
        )

        assert function_argument == [
            TransformationFeature(feature_name="arg1", statistic_argument_name="arg1"),
            TransformationFeature(feature_name="arg2", statistic_argument_name=None),
            TransformationFeature(feature_name="arg3", statistic_argument_name="arg3"),
        ]

    def test_extract_function_arguments_multiple_argumen_all_parameter_multiline_with_comments(
        self,
    ):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_all_parameter_multiline_with_comments,
        )

        function_argument = HopsworksUdf._extract_function_arguments(
            test_function_multiple_argument_all_parameter_multiline_with_comments
        )

        assert function_argument == [
            TransformationFeature(feature_name="arg1", statistic_argument_name="arg1"),
            TransformationFeature(feature_name="arg2", statistic_argument_name=None),
            TransformationFeature(feature_name="arg3", statistic_argument_name="arg3"),
        ]

    def test_extract_function_arguments_context_variable(
        self,
    ):
        from .test_helpers.transformation_test_helper import (
            test_function_context_variables,
        )

        function_argument = HopsworksUdf._extract_function_arguments(
            test_function_context_variables
        )

        assert function_argument == [
            TransformationFeature(feature_name="arg1", statistic_argument_name=None),
        ]

    def test_extract_function_arguments_statistics_invalid(self):
        from .test_helpers.transformation_test_helper import (
            test_function_statistics_invalid,
        )

        with pytest.raises(FeatureStoreException) as exception:
            HopsworksUdf._extract_function_arguments(test_function_statistics_invalid)

        assert (
            str(exception.value)
            == "No argument corresponding to statistics parameter 'arg3' present in function definition."
        )

    def test_format_source_code_one_argument(self):
        from .test_helpers.transformation_test_helper import (
            test_function_one_argument,
        )

        function_source = HopsworksUdf._extract_source_code(test_function_one_argument)

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_one_argument(arg1):
\t    pass"""
        )

    def test_format_source_code_one_argument_with_statistics(self):
        from .test_helpers.transformation_test_helper import (
            test_function_one_argument_with_statistics,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_one_argument_with_statistics
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_one_argument_with_statistics(arg1):
\t    pass"""
        )

    def test_format_source_code_one_argument_with_typehints(self):
        from .test_helpers.transformation_test_helper import (
            test_function_one_argument_with_typehints,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_one_argument_with_typehints
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_one_argument_with_typehints(arg1):
\t    pass"""
        )

    def test_format_source_code_one_argument_with_statistics_and_typehints(self):
        from .test_helpers.transformation_test_helper import (
            test_function_one_argument_with_statistics_and_typehints,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_one_argument_with_statistics_and_typehints
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_one_argument_with_statistics_and_typehints(arg1):
\t    pass"""
        )

    def test_format_source_code_multiple_argument(self):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_multiple_argument
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_multiple_argument(arg1, arg2):
\t    pass"""
        )

    def test_format_source_code_multiple_argument_with_statistics(self):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_with_statistics,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_multiple_argument_with_statistics
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_multiple_argument_with_statistics(arg1, arg2, arg3):
\t    pass"""
        )

    def test_format_source_code_multiple_argument_with_typehints(self):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_with_typehints,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_multiple_argument_with_typehints
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_multiple_argument_with_typehints(arg1, arg2):
\t    pass"""
        )

    def test_format_source_code_multiple_argument_with_statistics_and_typehints(self):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_with_statistics_and_typehints,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_multiple_argument_with_statistics_and_typehints
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_multiple_argument_with_statistics_and_typehints(arg1, arg2):
\t    pass"""
        )

    def test_format_source_code_multiple_argument_with_mixed_statistics_and_typehints(
        self,
    ):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_with_mixed_statistics_and_typehints,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_multiple_argument_with_mixed_statistics_and_typehints
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_multiple_argument_with_mixed_statistics_and_typehints(arg1, arg2, arg3):
\t    pass"""
        )

    def test_format_source_code_multiple_argument_all_parameter_with_spaces(self):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_all_parameter_with_spaces,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_multiple_argument_all_parameter_with_spaces
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_multiple_argument_all_parameter_with_spaces(arg1, arg2):
\t    pass"""
        )

    def test_format_source_code_multiple_argument_all_parameter_multiline(self):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_all_parameter_multiline,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_multiple_argument_all_parameter_multiline
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_multiple_argument_all_parameter_multiline(arg1, arg2, arg3):
\t    pass"""
        )

    def test_format_source_code_multiline_with_comments(self):
        from .test_helpers.transformation_test_helper import (
            test_function_multiple_argument_all_parameter_multiline_with_comments,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_multiple_argument_all_parameter_multiline_with_comments
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_multiple_argument_all_parameter_multiline_with_comments(arg1, arg2, arg3):
\t    pass"""
        )

    def test_format_source_code_transformation_statistics_as_default_one_line(self):
        from .test_helpers.transformation_test_helper import (
            test_function_transformation_statistics_as_default_one_line,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_transformation_statistics_as_default_one_line
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_transformation_statistics_as_default_one_line(arg1, arg2):
\t    pass"""
        )

    def test_format_source_code_transformation_statistics_as_default_one_line_return_type(
        self,
    ):
        from .test_helpers.transformation_test_helper import (
            test_function_transformation_statistics_as_default_one_line_return_type,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_transformation_statistics_as_default_one_line_return_type
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_transformation_statistics_as_default_one_line_return_type(arg1, arg2):
\t    pass"""
        )

    def test_format_source_code_transformation_statistics_as_default_multiple_line(
        self,
    ):
        from .test_helpers.transformation_test_helper import (
            test_function_transformation_statistics_as_default_multiple_line,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_transformation_statistics_as_default_multiple_line
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_transformation_statistics_as_default_multiple_line(arg1, arg2):
\t    pass"""
        )

    def test_format_source_code_transformation_statistics_as_default_multiple_line_return_type_spaces(
        self,
    ):
        from .test_helpers.transformation_test_helper import (
            test_function_transformation_statistics_as_default_multiple_line_return_type_spaces,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_transformation_statistics_as_default_multiple_line_return_type_spaces
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_transformation_statistics_as_default_multiple_line_return_type_spaces(arg1, arg2):
\t    pass"""
        )

    def test_format_source_code_transformation_statistics_as_default_multiple_line_return_type_no_spaces(
        self,
    ):
        from .test_helpers.transformation_test_helper import (
            test_function_transformation_statistics_as_default_multiple_line_return_type_no_spaces,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_transformation_statistics_as_default_multiple_line_return_type_no_spaces
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_transformation_statistics_as_default_multiple_line_return_type_no_spaces(arg1, arg2):
\t    pass"""
        )

    def test_format_source_code_context_variable(
        self,
    ):
        from .test_helpers.transformation_test_helper import (
            test_function_context_variables,
        )

        function_source = HopsworksUdf._extract_source_code(
            test_function_context_variables
        )

        formated_source, module_imports = HopsworksUdf._format_source_code(
            function_source
        )

        assert (
            formated_source.strip()
            == """def test_function_context_variables(arg1):
\t    pass"""
        )

    def test_drop_features_one_element(self):
        @udf([int, float, int], drop="col1")
        def test_func(col1, col2, col3):
            return pd.DataFrame(
                {"col1": [col1 + 1], "col2": [col2 + 1], "col3": [col3 + 1]}
            )

        assert test_func.dropped_features == ["col1"]

    def test_drop_features_one_element_prefix(self):
        @udf([int, float, int], drop="col1")
        def test_func(col1, col2, col3):
            return pd.DataFrame(
                {"col1": [col1 + 1], "col2": [col2 + 1], "col3": [col3 + 1]}
            )

        test_func.feature_name_prefix = "prefix_"

        assert test_func._dropped_features == ["col1"]
        assert test_func.dropped_features == ["prefix_col1"]

    def test_drop_features_multiple_element(self):
        @udf([int, float, int], drop=["col1", "col2"])
        def test_func(col1, col2, col3):
            return pd.DataFrame(
                {"col1": [col1 + 1], "col2": [col2 + 1], "col3": [col3 + 1]}
            )

        assert test_func.dropped_features == ["col1", "col2"]

    def test_drop_features_multiple_element_prefix(self):
        @udf([int, float, int], drop=["col1", "col2"])
        def test_func(col1, col2, col3):
            return pd.DataFrame(
                {"col1": [col1 + 1], "col2": [col2 + 1], "col3": [col3 + 1]}
            )

        test_func.feature_name_prefix = "prefix_"

        assert test_func._dropped_features == ["col1", "col2"]
        assert test_func.dropped_features == ["prefix_col1", "prefix_col2"]

    def test_drop_features_invalid(self):
        with pytest.raises(FeatureStoreException) as exp:

            @udf([int, float, int], drop=["col1", "invalid_col"])
            def test_func(col1, col2, col3):
                return pd.DataFrame(
                    {"col1": [col1 + 1], "col2": [col2 + 1], "col3": [col3 + 1]}
                )

        assert (
            str(exp.value)
            == "Cannot drop features 'invalid_col' as they are not features given as arguments in the defined UDF."
        )

    def test_create_pandas_udf_return_schema_from_list_one_output_type(self):
        @udf(int)
        def test_func(col1):
            return col1 + 1

        assert test_func._create_pandas_udf_return_schema_from_list() == "bigint"

    def test_create_pandas_udf_return_schema_from_list_one_argument_multiple_output_type(
        self,
    ):
        @udf([int, float, str, date, datetime, time, bool])
        def test_func(col1):
            return pd.DataFrame(
                {
                    "col1": [col1 + 1],
                    "col2": [col1 + 1],
                    "col3": [col1 + 1],
                    "col4": [col1 + 1],
                    "col5": [col1 + 1],
                    "col6": [True],
                }
            )

        test_func.output_column_names = [
            "test_func_col1_0",
            "test_func_col1_1",
            "test_func_col1_2",
            "test_func_col1_3",
            "test_func_col1_4",
            "test_func_col1_5",
            "test_func_col1_6",
        ]

        assert (
            test_func._create_pandas_udf_return_schema_from_list()
            == "`test_func_col1_0` bigint, `test_func_col1_1` double, `test_func_col1_2` string, `test_func_col1_3` date, `test_func_col1_4` timestamp, `test_func_col1_5` timestamp, `test_func_col1_6` boolean"
        )

    def test_pandas_udf_wrapper_single_output_return_series(self):
        test_dataframe = pd.DataFrame({"col1": [1, 2, 3, 4]})

        @udf(int)
        def test_func(col1):
            return col1 + 1

        test_func.output_column_names = ["test_func_col1_"]
        renaming_wrapper_function, _ = test_func._pandas_udf_wrapper()

        result = renaming_wrapper_function(test_dataframe["col1"])

        assert result.name == "test_func_col1_"
        assert result.values.tolist() == [2, 3, 4, 5]

    def test_pandas_udf_wrapper_single_output_return_dataframe(self):
        @udf(int)
        def test_func(col1):
            return pd.DataFrame({"out1": col1 + 1})

        test_func.output_column_names = ["test_func_col1_"]
        renaming_wrapper_function, _ = test_func._pandas_udf_wrapper()

        test_dataframe = pd.DataFrame({"column1": [1, 2, 3, 4]})
        result = renaming_wrapper_function(test_dataframe["column1"])

        assert result.name == "test_func_col1_"
        assert result.values.tolist() == [2, 3, 4, 5]

    def test_pandas_udf_wrapper_context_variables(self):
        test_dataframe = pd.DataFrame({"col1": [1, 2, 3, 4]})

        @udf(int)
        def test_func(col1, context):
            return col1 + context["test_value"]

        test_func.output_column_names = ["test_func_col1_"]
        test_func.transformation_context = {"test_value": 200}
        renaming_wrapper_function, _ = test_func._pandas_udf_wrapper()

        result = renaming_wrapper_function(test_dataframe["col1"])

        assert result.name == "test_func_col1_"
        assert result.values.tolist() == [201, 202, 203, 204]

    def test_python_udf_wrapper_single_output(self):
        test_dataframe = pd.DataFrame({"col1": [1, 2, 3, 4]})

        @udf(int)
        def test_func(col1):
            return col1 + 1

        test_func.output_column_names = ["test_func_col1_"]
        wrapper_function, _ = test_func._python_udf_wrapper(rename_outputs=False)

        result = test_dataframe.apply(
            lambda x: wrapper_function(x["col1"]), axis=1, result_type="expand"
        )

        assert result.values.tolist() == [2, 3, 4, 5]

    def test_python_udf_wrapper_context_variables(self):
        test_dataframe = pd.DataFrame({"col1": [1, 2, 3, 4]})

        @udf(int)
        def test_func(col1, context):
            return col1 + context["test_value"]

        test_func.transformation_context = {"test_value": 100}
        test_func.output_column_names = ["test_func_col1_"]
        wrapper_function, _ = test_func._python_udf_wrapper(rename_outputs=False)

        result = test_dataframe.apply(
            lambda x: wrapper_function(x["col1"]), axis=1, result_type="expand"
        )

        assert result.values.tolist() == [101, 102, 103, 104]

    def test_pandas_udf_wrapper_multiple_output(self):
        @udf([int, float])
        def test_func(col1, col2):
            return pd.DataFrame({"out1": col1 + 1, "out2": col2 + 2})

        test_func.output_column_names = [
            "test_func_col1_col2_0",
            "test_func_col1_col2_1",
        ]
        renaming_wrapper_function, _ = test_func._pandas_udf_wrapper()

        test_dataframe = pd.DataFrame(
            {"column1": [1, 2, 3, 4], "column2": [10, 20, 30, 40]}
        )

        result = renaming_wrapper_function(
            test_dataframe["column1"], test_dataframe["column2"]
        )

        assert all(result.columns == ["test_func_col1_col2_0", "test_func_col1_col2_1"])
        assert result.values.tolist() == [[2, 12], [3, 22], [4, 32], [5, 42]]

    def test_python_udf_wrapper_multiple_output(self):
        @udf([int, float], mode="python")
        def test_func(col1, col2):
            return col1 + 1, col2 + 2

        test_func.output_column_names = [
            "test_func_col1_col2_0",
            "test_func_col1_col2_1",
        ]
        wrapper_function, _ = test_func._python_udf_wrapper(rename_outputs=False)

        test_dataframe = pd.DataFrame(
            {"column1": [1, 2, 3, 4], "column2": [10, 20, 30, 40]}
        )

        result = test_dataframe.apply(
            lambda x: wrapper_function(x["column1"], x["column2"]),
            axis=1,
            result_type="expand",
        )

        assert result.values.tolist() == [[2, 12], [3, 22], [4, 32], [5, 42]]

        renaming_wrapper_function, _ = test_func._python_udf_wrapper(
            rename_outputs=True
        )

        result = test_dataframe.apply(
            lambda x: renaming_wrapper_function(x["column1"], x["column2"]),
            axis=1,
            result_type="expand",
        )

        assert all(result.columns == ["test_func_col1_col2_0", "test_func_col1_col2_1"])
        assert result.values.tolist() == [[2, 12], [3, 22], [4, 32], [5, 42]]

    def test_get_udf_spark_engine_default_mode_training(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        @udf(return_type=int)
        def test(feature):
            pass

        pandas_udf_mocker = mocker.patch("pyspark.sql.functions.pandas_udf")
        python_udf_mocker = mocker.patch("pyspark.sql.functions.udf")
        mock_wrapper_fn = mocker.MagicMock()
        pandas_wrapper_mocker = mocker.patch.object(
            test, "_pandas_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )
        python_wrapper_mocker = mocker.patch.object(
            test, "_python_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )

        _ = test._get_udf(online=False)

        assert pandas_udf_mocker.call_count == 1
        assert python_udf_mocker.call_count == 0
        assert pandas_wrapper_mocker.call_count == 1
        assert python_wrapper_mocker.call_count == 0

    def test_get_udf_spark_engine_default_mode_inference(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        @udf(return_type=int)
        def test(feature):
            pass

        pandas_udf_mocker = mocker.patch("pyspark.sql.functions.pandas_udf")
        python_udf_mocker = mocker.patch("pyspark.sql.functions.udf")
        mock_wrapper_fn = mocker.MagicMock()
        pandas_wrapper_mocker = mocker.patch.object(
            test, "_pandas_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )
        python_wrapper_mocker = mocker.patch.object(
            test, "_python_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )

        _ = test._get_udf(online=True)

        assert pandas_udf_mocker.call_count == 0
        assert python_udf_mocker.call_count == 0
        assert pandas_wrapper_mocker.call_count == 0
        assert python_wrapper_mocker.call_count == 1

    def test_get_udf_spark_engine_python_mode_training(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        @udf(return_type=int, mode="python")
        def test(feature):
            pass

        pandas_udf_mocker = mocker.patch("pyspark.sql.functions.pandas_udf")
        python_udf_mocker = mocker.patch("pyspark.sql.functions.udf")
        mock_wrapper_fn = mocker.MagicMock()
        pandas_wrapper_mocker = mocker.patch.object(
            test, "_pandas_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )
        python_wrapper_mocker = mocker.patch.object(
            test, "_python_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )

        _ = test._get_udf(online=False)

        assert pandas_udf_mocker.call_count == 0
        assert python_udf_mocker.call_count == 1
        assert pandas_wrapper_mocker.call_count == 0
        assert python_wrapper_mocker.call_count == 1

    def test_get_udf_spark_engine_python_mode_inference(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        @udf(return_type=int, mode="python")
        def test(feature):
            pass

        pandas_udf_mocker = mocker.patch("pyspark.sql.functions.pandas_udf")
        python_udf_mocker = mocker.patch("pyspark.sql.functions.udf")
        mock_wrapper_fn = mocker.MagicMock()
        pandas_wrapper_mocker = mocker.patch.object(
            test, "_pandas_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )
        python_wrapper_mocker = mocker.patch.object(
            test, "_python_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )

        _ = test._get_udf(online=True)

        assert pandas_udf_mocker.call_count == 0
        assert python_udf_mocker.call_count == 0
        assert pandas_wrapper_mocker.call_count == 0
        assert python_wrapper_mocker.call_count == 1

    def test_get_udf_spark_engine_pandas_mode_training(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        @udf(return_type=int, mode="pandas")
        def test(feature):
            pass

        pandas_udf_mocker = mocker.patch("pyspark.sql.functions.pandas_udf")
        python_udf_mocker = mocker.patch("pyspark.sql.functions.udf")
        mock_wrapper_fn = mocker.MagicMock()
        pandas_wrapper_mocker = mocker.patch.object(
            test, "_pandas_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )
        python_wrapper_mocker = mocker.patch.object(
            test, "_python_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )

        _ = test._get_udf(online=False)

        assert pandas_udf_mocker.call_count == 1
        assert python_udf_mocker.call_count == 0
        assert pandas_wrapper_mocker.call_count == 1
        assert python_wrapper_mocker.call_count == 0

    def test_get_udf_spark_engine_pandas_mode_inference(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        @udf(return_type=int, mode="pandas")
        def test(feature):
            pass

        pandas_udf_mocker = mocker.patch("pyspark.sql.functions.pandas_udf")
        python_udf_mocker = mocker.patch("pyspark.sql.functions.udf")
        mock_wrapper_fn = mocker.MagicMock()
        pandas_wrapper_mocker = mocker.patch.object(
            test, "_pandas_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )
        python_wrapper_mocker = mocker.patch.object(
            test, "_python_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )

        _ = test._get_udf(online=True)

        assert pandas_udf_mocker.call_count == 0
        assert python_udf_mocker.call_count == 0
        assert pandas_wrapper_mocker.call_count == 1
        assert python_wrapper_mocker.call_count == 0

    def test_get_udf_python_engine_default_mode_training(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(return_type=int)
        def test(feature):
            pass

        pandas_udf_mocker = mocker.patch("pyspark.sql.functions.pandas_udf")
        python_udf_mocker = mocker.patch("pyspark.sql.functions.udf")
        mock_wrapper_fn = mocker.MagicMock()
        pandas_wrapper_mocker = mocker.patch.object(
            test, "_pandas_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )
        python_wrapper_mocker = mocker.patch.object(
            test, "_python_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )

        _ = test._get_udf(online=False)

        assert pandas_udf_mocker.call_count == 0
        assert python_udf_mocker.call_count == 0
        assert pandas_wrapper_mocker.call_count == 1
        assert python_wrapper_mocker.call_count == 0

    def test_get_udf_python_engine_default_mode_inference(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(return_type=int)
        def test(feature):
            pass

        pandas_udf_mocker = mocker.patch("pyspark.sql.functions.pandas_udf")
        python_udf_mocker = mocker.patch("pyspark.sql.functions.udf")
        mock_wrapper_fn = mocker.MagicMock()
        pandas_wrapper_mocker = mocker.patch.object(
            test, "_pandas_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )
        python_wrapper_mocker = mocker.patch.object(
            test, "_python_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )

        _ = test._get_udf(online=True)

        assert pandas_udf_mocker.call_count == 0
        assert python_udf_mocker.call_count == 0
        assert pandas_wrapper_mocker.call_count == 0
        assert python_wrapper_mocker.call_count == 1

    def test_get_udf_python_engine_python_mode_training(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(return_type=int, mode="python")
        def test(feature):
            pass

        pandas_udf_mocker = mocker.patch("pyspark.sql.functions.pandas_udf")
        python_udf_mocker = mocker.patch("pyspark.sql.functions.udf")
        mock_wrapper_fn = mocker.MagicMock()
        pandas_wrapper_mocker = mocker.patch.object(
            test, "_pandas_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )
        python_wrapper_mocker = mocker.patch.object(
            test, "_python_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )

        _ = test._get_udf(online=False)

        assert pandas_udf_mocker.call_count == 0
        assert python_udf_mocker.call_count == 0
        assert pandas_wrapper_mocker.call_count == 0
        assert python_wrapper_mocker.call_count == 1

    def test_get_udf_python_engine_python_mode_inference(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(return_type=int, mode="python")
        def test(feature):
            pass

        pandas_udf_mocker = mocker.patch("pyspark.sql.functions.pandas_udf")
        python_udf_mocker = mocker.patch("pyspark.sql.functions.udf")
        mock_wrapper_fn = mocker.MagicMock()
        pandas_wrapper_mocker = mocker.patch.object(
            test, "_pandas_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )
        python_wrapper_mocker = mocker.patch.object(
            test, "_python_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )

        _ = test._get_udf(online=True)

        assert pandas_udf_mocker.call_count == 0
        assert python_udf_mocker.call_count == 0
        assert pandas_wrapper_mocker.call_count == 0
        assert python_wrapper_mocker.call_count == 1

    def test_get_udf_python_engine_pandas_mode_training(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(return_type=int, mode="pandas")
        def test(feature):
            pass

        pandas_udf_mocker = mocker.patch("pyspark.sql.functions.pandas_udf")
        python_udf_mocker = mocker.patch("pyspark.sql.functions.udf")
        mock_wrapper_fn = mocker.MagicMock()
        pandas_wrapper_mocker = mocker.patch.object(
            test, "_pandas_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )
        python_wrapper_mocker = mocker.patch.object(
            test, "_python_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )

        _ = test._get_udf(online=False)

        assert pandas_udf_mocker.call_count == 0
        assert python_udf_mocker.call_count == 0
        assert pandas_wrapper_mocker.call_count == 1
        assert python_wrapper_mocker.call_count == 0

    def test_get_udf_python_engine_pandas_mode_inference(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(return_type=int, mode="pandas")
        def test(feature):
            pass

        pandas_udf_mocker = mocker.patch("pyspark.sql.functions.pandas_udf")
        python_udf_mocker = mocker.patch("pyspark.sql.functions.udf")
        mock_wrapper_fn = mocker.MagicMock()
        pandas_wrapper_mocker = mocker.patch.object(
            test, "_pandas_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )
        python_wrapper_mocker = mocker.patch.object(
            test, "_python_udf_wrapper", return_value=(mock_wrapper_fn, {})
        )

        _ = test._get_udf(online=True)

        assert pandas_udf_mocker.call_count == 0
        assert python_udf_mocker.call_count == 0
        assert pandas_wrapper_mocker.call_count == 1
        assert python_wrapper_mocker.call_count == 0

    def test_HopsworkUDf_call_one_argument(self):
        @udf(int)
        def test_func(col1):
            return col1 + 1

        assert test_func.transformation_features == ["col1"]
        assert test_func.statistics_features == []

        assert test_func("new_feature").transformation_features == ["new_feature"]
        assert test_func("new_feature").statistics_features == []

        # Test with prefix
        test_func.feature_name_prefix = "prefix_"
        assert test_func.transformation_features == ["prefix_col1"]
        assert test_func.statistics_features == []

        assert test_func("new_feature").transformation_features == [
            "prefix_new_feature"
        ]
        assert test_func("new_feature").statistics_features == []

    def test_HopsworkUDf_call_one_argument_statistics(self):
        from hsfs.transformation_statistics import TransformationStatistics

        stats = TransformationStatistics("col1")

        @udf(int)
        def test_func(col1, statistics=stats):
            return col1 + statistics.col1.mean

        assert test_func.transformation_features == ["col1"]
        assert test_func.statistics_features == ["col1"]
        assert test_func._statistics_argument_names == ["col1"]

        assert test_func("new_feature").transformation_features == ["new_feature"]
        assert test_func("new_feature").statistics_features == ["new_feature"]
        assert test_func("new_feature")._statistics_argument_names == ["col1"]

        # Test with prefix
        test_func.feature_name_prefix = "prefix_"
        assert test_func.transformation_features == ["prefix_col1"]
        assert test_func.statistics_features == ["col1"]
        assert test_func._statistics_argument_names == ["col1"]

        assert test_func("new_feature").transformation_features == [
            "prefix_new_feature"
        ]
        assert test_func("new_feature").statistics_features == ["new_feature"]
        assert test_func("new_feature")._statistics_argument_names == ["col1"]

    def test_HopsworkUDf_call_multiple_argument_statistics(self):
        from hsfs.transformation_statistics import TransformationStatistics

        stats = TransformationStatistics("col1", "col3")

        @udf(int)
        def test_func(col1, col2, col3, statistics=stats):
            return col1 + statistics.col1.mean + statistics.col3.mean

        assert test_func.transformation_features == ["col1", "col2", "col3"]
        assert test_func.statistics_features == ["col1", "col3"]

        assert test_func("f1", "f2", "f3").transformation_features == ["f1", "f2", "f3"]
        assert test_func("f1", "f2", "f3").statistics_features == ["f1", "f3"]
        assert test_func("f1", "f2", "f3")._statistics_argument_names == [
            "col1",
            "col3",
        ]

    def test_validate_and_convert_drop_features(self):
        dropped_features = "feature1"
        transformation_feature = ["feature1", "feature2"]
        feature_name_prefix = None

        dropped_features = HopsworksUdf._validate_and_convert_drop_features(
            dropped_features, transformation_feature, feature_name_prefix
        )

        assert dropped_features == ["feature1"]

    def test_validate_and_convert_drop_features_dropped_list(self):
        dropped_features = ["feature1", "feature2"]
        transformation_feature = ["feature1", "feature2", "feature3"]
        feature_name_prefix = None

        dropped_features = HopsworksUdf._validate_and_convert_drop_features(
            dropped_features, transformation_feature, feature_name_prefix
        )

        assert dropped_features == ["feature1", "feature2"]

    def test_validate_and_convert_drop_features_dropped_invalid(self):
        dropped_features = "feature4"
        transformation_feature = ["feature1", "feature2", "feature3"]
        feature_name_prefix = None

        with pytest.raises(FeatureStoreException) as exp:
            HopsworksUdf._validate_and_convert_drop_features(
                dropped_features, transformation_feature, feature_name_prefix
            )

        assert (
            str(exp.value)
            == "Cannot drop features 'feature4' as they are not features given as arguments in the defined UDF."
        )

    def test_validate_and_convert_drop_features_dropped_invalid_list(self):
        dropped_features = ["feature4", "feature5"]
        transformation_feature = ["feature1", "feature2", "feature3"]
        feature_name_prefix = None

        with pytest.raises(FeatureStoreException) as exp:
            HopsworksUdf._validate_and_convert_drop_features(
                dropped_features, transformation_feature, feature_name_prefix
            )

        assert (
            str(exp.value)
            == "Cannot drop features 'feature4', 'feature5' as they are not features given as arguments in the defined UDF."
        )

    def test_validate_and_convert_drop_features_dropped_list_prefix(self):
        dropped_features = ["feature1", "feature2"]
        transformation_feature = ["test_feature1", "test_feature2", "test_feature3"]
        feature_name_prefix = "test_"

        dropped_features = HopsworksUdf._validate_and_convert_drop_features(
            dropped_features, transformation_feature, feature_name_prefix
        )

        assert dropped_features == ["feature1", "feature2"]

    def test_validate_and_convert_drop_features_dropped_prefix_invalid(self):
        dropped_features = ["feature1", "feature2"]
        transformation_feature = ["feature1", "feature2", "feature3"]
        feature_name_prefix = "test_"

        with pytest.raises(FeatureStoreException) as exp:
            HopsworksUdf._validate_and_convert_drop_features(
                dropped_features, transformation_feature, feature_name_prefix
            )

        assert (
            str(exp.value)
            == "Cannot drop features 'test_feature1', 'test_feature2' as they are not features given as arguments in the defined UDF."
        )

    def test_alias_one_output(self):
        @udf(int)
        def add_one(feature):
            return feature + 1

        add_one = add_one.alias("feature_plus_one")

        assert add_one.output_column_names == ["feature_plus_one"]

    def test_alias_one_output_list(self):
        @udf(int)
        def add_one(feature):
            return feature + 1

        add_one = add_one.alias(["feature_plus_one"])

        assert add_one.output_column_names == ["feature_plus_one"]

    def test_alias_multiple_output(self):
        @udf([int, int])
        def add_and_sub(feature):
            return feature + 1, feature - 1

        add_one = add_and_sub.alias("feature_plus_one", "feature_minus_one")

        assert add_one.output_column_names == ["feature_plus_one", "feature_minus_one"]

    def test_alias_multiple_output_list(self):
        @udf([int, int])
        def add_and_sub(feature):
            return feature + 1, feature - 1

        add_one = add_and_sub.alias(["feature_plus_one", "feature_minus_one"])

        assert add_one.output_column_names == ["feature_plus_one", "feature_minus_one"]

    def test_alias_invalid_number_column_names(self):
        @udf([int, int])
        def add_and_sub(feature):
            return feature + 1, feature - 1

        with pytest.raises(FeatureStoreException) as exp:
            add_and_sub.alias(["feature_plus_one", "feature_minus_one", "invalid_col"])

        assert (
            str(exp.value)
            == "The number of output feature names provided does not match the number of features returned by the transformation function 'add_and_sub(feature)'. Pease provide exactly 2 feature name(s) to match the output."
        )

    def test_alias_invalid_type(self):
        @udf([int, int])
        def add_and_sub(feature):
            return feature + 1, feature - 1

        with pytest.raises(FeatureStoreException) as exp:
            add_and_sub.alias("feature_plus_one", {"name": "col1"})

        assert (
            str(exp.value)
            == "Invalid output feature names provided for the transformation function 'add_and_sub(feature)'. Please ensure all arguments are strings."
        )

    def test_alias_duplicates(self):
        @udf([int, int])
        def add_and_sub(feature):
            return feature + 1, feature - 1

        with pytest.raises(FeatureStoreException) as exp:
            add_and_sub.alias("feature_plus_one", "feature_plus_one")

        assert (
            str(exp.value)
            == "Duplicate output feature names provided for the transformation function 'add_and_sub(feature)'. Please ensure all arguments names are unique."
        )

    def test_call_and_alias(self):
        @udf([int, int])
        def add_and_sub(feature):
            return feature + 1, feature - 1

        add_one = add_and_sub("feature2").alias(
            ["feature_plus_one", "feature_minus_one"]
        )

        assert add_one.output_column_names == ["feature_plus_one", "feature_minus_one"]
        assert add_one.transformation_features == ["feature2"]

    def test_alias_invalid_length(self):
        @udf([int, int])
        def add_and_sub(feature):
            return feature + 1, feature - 1

        with pytest.raises(FeatureStoreException) as exp:
            add_and_sub.alias(["invalid" * 10, "feature_minus_one"])

        assert (
            str(exp.value)
            == "Invalid output feature names specified for the transformation function 'add_and_sub(feature)'. Please provide names shorter than 63 characters."
        )

    def test_invalid_transformation_context(self):
        @udf(int)
        def test_func(feature, context):
            return feature + context["test_value"]

        with pytest.raises(FeatureStoreException) as exp:
            test_func.transformation_context = "invalid_context"

        exp.match("Transformation context variable must be passed as dictionary.")

    def test_prepare_transformation_function_scope_no_kwargs_no_statistics_no_context(
        self,
    ):
        @udf(int)
        def test_func(feature):
            return feature + 1

        # Setting the output column names to test the scope as they would always be set before scope is prepared.
        test_func._output_column_names = ["test_func_feature_"]

        scope = test_func._prepare_transformation_function_scope()

        assert scope["_output_col_names"] == ["test_func_feature_"]
        assert "_output_col_names" in scope

    def test_prepare_transformation_function_scope_no_kwargs_no_statistics_context(
        self,
    ):
        @udf(int)
        def test_func(feature, context):
            return feature + 1

        # Setting the output column names to test the scope, transformation context as they would always be set before scope is prepared.
        test_func._output_column_names = ["test_func_feature_"]
        test_func.transformation_context = {"test_value": 100}

        scope = test_func._prepare_transformation_function_scope()

        print(scope)

        assert scope["_output_col_names"] == ["test_func_feature_"]
        assert scope["_transformation_context"]() == {"test_value": 100}
        assert all(
            value in scope
            for value in {
                "_output_col_names",
                "_transformation_context",
            }
        )

    def test_prepare_transformation_function_scope_no_kwargs_statistics_context(self):
        @udf(int)
        def test_func(feature, context):
            return feature + 1

        # Setting the output column names to test the scope, transformation context and statistics as they would always be set before scope is prepared.
        test_func._output_column_names = ["test_func_feature_"]
        test_func.transformation_context = {"test_value": 100}
        test_func._statistics = 10

        scope = test_func._prepare_transformation_function_scope()

        assert scope["_output_col_names"] == ["test_func_feature_"]
        assert scope["_transformation_context"]() == {"test_value": 100}
        assert scope["statistics"] == 10
        assert all(
            value in scope
            for value in {"_output_col_names", "_transformation_context", "statistics"}
        )

    def test_prepare_transformation_function_scope_kwargs_statistics_context(self):
        @udf(int)
        def test_func(feature, context):
            return feature + 1

        # Setting the output column names to test the scope, transformation context and statistics as they would always be set before scope is prepared.
        test_func._output_column_names = ["test_func_feature_"]
        test_func.transformation_context = {"test_value": 100}
        test_func._statistics = 10

        scope = test_func._prepare_transformation_function_scope(test="values")

        assert scope["_output_col_names"] == ["test_func_feature_"]
        assert scope["_transformation_context"]() == {"test_value": 100}
        assert scope["statistics"] == 10
        assert scope["test"] == "values"
        assert all(
            value in scope
            for value in {
                "_output_col_names",
                "_transformation_context",
                "statistics",
                "test",
            }
        )

    def test_prepare_transformation_function_scope_leaves_out_spark_functions_shadowing_builtins(
        self, monkeypatch
    ):
        spark_functions = pytest.importorskip("pyspark.sql.functions")

        def round(value):  # A user's own function stays in the scope.
            return value

        # What `from pyspark.sql.functions import *` binds in a job's or notebook's __main__.
        main = sys.modules["__main__"]
        monkeypatch.setattr(main, "max", spark_functions.max, raising=False)
        monkeypatch.setattr(main, "col", spark_functions.col, raising=False)
        monkeypatch.setattr(main, "round", round, raising=False)
        # A pyspark object the user binds to a builtin's name is the user's value, so it stays.
        bounds = pytest.importorskip("pyspark.sql").Row(lo=0, hi=10)
        monkeypatch.setattr(main, "range", bounds, raising=False)

        @udf(int)
        def test_func(feature):
            return feature + 1

        test_func._output_column_names = ["test_func_feature_"]

        scope = test_func._prepare_transformation_function_scope()

        assert "max" not in scope
        assert scope["col"] is spark_functions.col
        assert scope["round"] is round
        assert scope["range"] is bounds

    @pytest.mark.parametrize("execution_mode", ["python", "pandas", "default"])
    def test_execute(self, mocker, execution_mode):
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(int, mode=execution_mode)
        def add_one(feature):
            return feature + 1

        if execution_mode == "default":
            online_test_data = 1
            offline_test_data = pd.Series(data=[1, 2, 3])
        elif execution_mode == "python":
            online_test_data = offline_test_data = 1
        elif execution_mode == "pandas":
            online_test_data = offline_test_data = pd.Series(data=[1, 2, 3])

        expected_online_value = online_test_data + 1
        offline_expected_data = offline_test_data + 1

        if isinstance(online_test_data, pd.Series):
            assert (
                add_one.executor(online=True).execute(online_test_data).values.tolist()
                == expected_online_value.values.tolist()
            )
        else:
            assert (
                add_one.executor(online=True).execute(online_test_data)
                == expected_online_value
            )

        if isinstance(offline_test_data, pd.Series):
            assert (
                add_one.execute(offline_test_data).values.tolist()
                == offline_expected_data.values.tolist()
            )
        else:
            assert add_one.execute(offline_test_data) == expected_online_value

        # Post execution checks to ensure the state is maintained after execution.
        assert add_one.transformation_statistics is None
        assert add_one.transformation_context == {}
        assert add_one.output_column_names == []

    def test_execute_statistics_and_context(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="python")
        stats = TransformationStatistics("feature")

        @udf(int, mode="pandas")
        def add_statistics_data(feature, context, statistics=stats):
            return feature + statistics.feature.mean + context["test_value"]

        data = pd.Series([1, 2, 3])

        statistics = TransformationStatistics("feature")
        statistics.set_statistics("feature", {"feature_name": "feature", "mean": 10})

        assert add_statistics_data.executor(
            statistics=statistics, context={"test_value": 10}
        ).execute(data).values.tolist() == [21, 22, 23]

        assert add_statistics_data.executor(
            statistics={"feature": {"mean": 100}}, context={"test_value": 10}
        ).execute(data).values.tolist() == [111, 112, 113]


class TestUdfSourceExtraction:
    """Source extraction for UDFs defined inside another function.

    These pin the property the fix guarantees: the extracted source is the UDF
    and nothing above it, so the imports derived from it cannot carry a fragment
    of an enclosing block into the generated wrapper.

    They are not a reproduction of the original failure. A decorated function's
    co_firstlineno is its first decorator line, so `inspect.getsource`'s
    backwards scan matches immediately and does not reach an enclosing def; the
    loop shape below does not fail on the old code. What reached the imports in
    the run that hit this 42 times is still unidentified. The consequence chain
    is exercised directly by
    test_imports_never_carry_a_fragment_of_an_enclosing_scope, which feeds the
    malformed source in rather than relying on the extractor to produce it.
    """

    def test_udf_defined_in_a_loop_extracts_only_itself(self):
        # The shape that failed: several UDFs, same enclosing scope, in a loop.
        # A single UDF per loop does not reproduce it.
        udfs = []
        for mode in ["default", "pandas", "python"]:

            @udf(int, drop=["feature"], mode=mode)
            def add_one(feature):
                return feature + 1

            @udf([int, int], drop=["feature"], mode=mode)
            def add_two(feature):
                return feature + 1, feature + 2

            udfs.extend([add_one, add_two])

        for extracted in udfs:
            source = extracted._function_source
            assert (
                "def test_udf_defined_in_a_loop_extracts_only_itself" not in source
            ), "extraction captured the enclosing test function, not the UDF"
            assert "for mode in" not in source, (
                "extraction captured the enclosing loop, whose body is then cut "
                "off at the first decorator and cannot compile"
            )

    def test_udf_defined_in_a_loop_generates_compilable_source(self):
        # The failure was not a bad message, it was a UDF that could not be
        # built, so assert on the thing that actually broke.
        for mode in ["default", "pandas"]:

            @udf(int, drop=["feature"], mode=mode)
            def add_one(feature):
                return feature + 1

            @udf([int, int], drop=["feature"], mode=mode)
            def add_two(feature):
                return feature + 1, feature + 2

            for built in (add_one, add_two):
                # One output name per declared return type; the wrapper renames
                # its columns to these.
                built._output_column_names = [
                    f"out_{i}" for i in range(len(built.return_types))
                ]
                built._pandas_udf_wrapper()  # raised IndentationError before

    def test_nested_udf_source_is_dedented(self):
        # A UDF defined inside a function must yield the same source as one at
        # module level, or the generated wrapper mixes indentation levels.
        @udf(int, drop=["feature"])
        def add_three(feature):
            return feature + 3

        first_line = add_three._function_source.split("\n")[-3]
        assert not first_line.startswith(" "), (
            f"nested UDF source kept its enclosing indentation: {first_line!r}"
        )

    def test_imports_never_carry_a_fragment_of_an_enclosing_scope(self):
        """The shape captured from a real run that failed 42 nodes.

        The source handed to the formatter contained an enclosing function, so
        splitting it on the first "@" kept everything up to the decorator: the
        imports *plus* a `for` statement with no body. The generated wrapper
        then failed to compile with an IndentationError naming a line in a
        string the caller never sees.
        """
        source = (
            "import pandas as pd\n"
            "from hsfs.transformation_statistics import TransformationStatistics\n"
            "def enclosing_test(fs):\n"
            "    df = pd.DataFrame()\n"
            "    for mode in ['default', 'pandas', 'python']:\n"
            "\n"
            "        @udf(int, drop=['feature'], mode=mode)\n"
            "        def add_one(feature):\n"
            "            return feature + 1\n"
        )
        _, module_imports = HopsworksUdf._format_source_code(source)

        assert "for mode in" not in module_imports, (
            f"imports carried a fragment of the enclosing scope: {module_imports!r}"
        )
        # The real symptom: the imports block on its own must compile.
        compile(module_imports + "\nimport pandas as pd\n", "<test>", "exec")


class TestTransformationContextIsRequestLocal:
    """A feature view holds one set of UDF objects and every caller shares them.

    The context of a request therefore belongs to the request, not to the
    object: writing it onto the UDF let one caller's transformations run under
    another's context as soon as two of them overlapped.
    """

    def _udf(self):
        @udf(int)
        def add_context(feature):
            return feature

        return add_context

    def test_the_request_context_wins_over_the_objects(self):
        function = self._udf()
        function.transformation_context = {"scope": "object"}

        with hopsworks_udf._serving_transformation_context({"scope": "request"}):
            assert function.transformation_context == {"scope": "request"}

        assert function.transformation_context == {"scope": "object"}

    def test_two_threads_do_not_see_each_other(self):
        function = self._udf()
        seen = {}
        both_inside = threading.Barrier(2)

        def serve(name):
            with hopsworks_udf._serving_transformation_context({"caller": name}):
                both_inside.wait(timeout=5)
                seen[name] = function.transformation_context

        threads = [threading.Thread(target=serve, args=(n,)) for n in ("a", "b")]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)

        assert seen == {"a": {"caller": "a"}, "b": {"caller": "b"}}

    def test_the_object_is_not_written_to(self):
        function = self._udf()

        with hopsworks_udf._serving_transformation_context({"scope": "request"}):
            pass

        assert function._transformation_context == {}

    def test_an_empty_request_context_falls_back_to_the_object(self):
        function = self._udf()
        function.transformation_context = {"scope": "object"}

        with hopsworks_udf._serving_transformation_context(None):
            assert function.transformation_context == {"scope": "object"}
        with hopsworks_udf._serving_transformation_context({}):
            assert function.transformation_context == {"scope": "object"}


def _read_context_in_worker(transformation_context):
    """Runs in the worker: what the UDF reports as its context for one job."""
    from hsfs.core.transformation_function_engine import TransformationFunctionEngine

    @udf(int)
    def read_context(feature):
        return feature

    read_context.transformation_context = {"scope": "object"}
    seen = {}
    TransformationFunctionEngine._execute_udf_in_context = staticmethod(
        lambda **kwargs: seen.update(kwargs["udf"].transformation_context or {})
    )
    TransformationFunctionEngine._execute_udf(
        udf=read_context, data={}, transformation_context=transformation_context
    )
    return seen


class TestForkedWorkersDoNotInheritAContext:
    """A pool built during one request must not transform later requests under it.

    A forked worker is a memory copy of the process that forked it, context
    variables included, and the request context wins over the UDF's own. A pool
    built while one request held the context therefore answered every later
    request with that request's context, which is a different tenant's.
    """

    def _udf(self):
        @udf(int)
        def read_context(feature):
            return feature

        return read_context

    @pytest.mark.skipif(
        "fork" not in multiprocessing.get_all_start_methods(),
        reason="the inheritance this covers only exists when a worker is forked",
    )
    def test_a_pool_forked_under_one_request_serves_the_next_ones_own_context(self):
        from hsfs.core.transformation_function_engine import (
            TransformationFunctionEngine,
        )

        context_seen = multiprocessing.get_context("fork")
        with hopsworks_udf._serving_transformation_context({"tenant": "request-A"}):
            # Forked while request A holds the context, which is what a lazily
            # built or resized pool does on a serving path.
            pool = context_seen.Pool(
                processes=1,
                initializer=TransformationFunctionEngine._init_worker,
                initargs=("python",),
            )
        try:
            for tenant in ("request-B", "request-C"):
                seen = pool.apply(_read_context_in_worker, ({"tenant": tenant},), {})
                assert seen == {"tenant": tenant}, (
                    f"{tenant} was transformed under {seen}"
                )
            # No context supplied returns the worker to the UDF's own, rather
            # than to whatever the previous job left behind.
            assert pool.apply(_read_context_in_worker, (None,), {}) == {
                "scope": "object"
            }
        finally:
            pool.terminate()
            pool.join()


class TestACachedWrapperDoesNotShareOneRequestsContext:
    """The wrapper's scope is shared; the context in it must not be.

    `_get_udf()` returns a cached wrapper and its scope, and the caller runs the
    wrapper afterwards. Writing the request's context into that scope on the way
    out is a race: another request can overwrite the entry in between, and the
    first is then transformed under the second's context.
    """

    def _udf(self):
        @udf(int)
        def uses_context(feature, context):
            return feature + context["offset"]

        return uses_context

    def test_the_scope_resolves_the_reading_requests_context(self):
        function = self._udf()
        function._get_udf(online=True, engine_type="python")
        scope = next(iter(function._udf_cache.values()))[1]
        resolve = scope["_transformation_context"]

        with hopsworks_udf._serving_transformation_context({"offset": 1}):
            assert resolve()["offset"] == 1
        with hopsworks_udf._serving_transformation_context({"offset": 2}):
            assert resolve()["offset"] == 2

    @pytest.mark.parametrize("mode", ["python", "pandas"])
    def test_the_udf_is_handed_a_real_dict(self, mode):
        """A read-only view broke UDFs that copy, extend or serialise their context."""
        import pandas as pd

        @udf(int, mode=mode)
        def uses_dict(feature, context):
            import json

            assert isinstance(context, dict)
            extended = context.copy()
            extended.setdefault("extra", 1)
            json.dumps(context | {"more": 2})
            return feature + extended["offset"] + extended["extra"]

        uses_dict.output_column_names = ["out"]
        wrapper = uses_dict._get_udf(online=(mode == "python"), engine_type="python")
        with hopsworks_udf._serving_transformation_context({"offset": 10}):
            if mode == "python":
                assert wrapper(1) == 12
            else:
                assert wrapper(pd.Series([1])).tolist() == [12]

    def test_a_request_context_that_is_not_a_dict_is_refused(self):
        with pytest.raises(FeatureStoreException, match="as dictionary"):  # noqa: SIM117
            with hopsworks_udf._serving_transformation_context(["not", "a", "dict"]):
                pass

    def test_two_threads_running_the_cached_wrapper_keep_their_own(self):
        function = self._udf()
        seen = {}
        both_ready = threading.Barrier(2)

        def serve(name, offset):
            with hopsworks_udf._serving_transformation_context({"offset": offset}):
                wrapper = function._get_udf(online=True, engine_type="python")
                # Both callers have now taken the wrapper and written whatever
                # they were going to write; running it afterwards is the window.
                both_ready.wait(timeout=5)
                seen[name] = wrapper(1)

        threads = [
            threading.Thread(target=serve, args=args) for args in (("a", 10), ("b", 20))
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5)

        assert seen == {"a": 11, "b": 21}, (
            f"one request was transformed under the other's context: {seen}"
        )


class TestStoredExecutionMode:
    """A function that a newer client stored with a mode this client lacks, such as `arrow`, loads and fails only when it runs."""

    @pytest.fixture
    def stored(self, mocker):
        mocker.patch("hopsworks_common.client._get_connection", return_value=None)

        @udf(float)
        def add_one(x):
            return x + 1

        return {**add_one.to_dict(), "executionMode": "ARROW"}

    def test_loads_and_keeps_the_mode(self, stored):
        loaded = HopsworksUdf.from_response_json(stored)

        assert loaded.execution_mode == UDFExecutionMode.UNSUPPORTED
        assert loaded.to_dict()["executionMode"] == "ARROW"

    @pytest.mark.parametrize("online", [True, False])
    def test_fails_when_it_runs(self, stored, online):
        loaded = HopsworksUdf.from_response_json(stored)

        with pytest.raises(
            TransformationFunctionException, match="'ARROW'.*Upgrade the hopsworks"
        ):
            loaded._get_udf(online=online, engine_type="python")

    def test_stored_without_a_mode_is_default(self):
        loaded = HopsworksUdf.from_response_json(
            {
                "sourceCode": "\n@udf(int)\ndef f(x):\n    return x + 1\n",
                "name": "f",
                "outputTypes": ["bigint"],
                "transformationFeatures": ["x"],
            }
        )

        assert loaded.execution_mode == UDFExecutionMode.DEFAULT

    @pytest.mark.parametrize("mode", ["arrow", "unsupported", "", None])
    def test_a_decorator_with_another_mode_is_refused(self, mode):
        def identity(x):
            return x

        with pytest.raises(FeatureStoreException, match="Invalid execution mode"):
            udf(float, mode=mode)(identity)

    def test_a_udf_pickled_by_an_older_library_serializes(self, stored, mocker):
        loaded = HopsworksUdf.from_response_json({**stored, "executionMode": "PYTHON"})
        current_state = HopsworksUdf.__getstate__
        # The state an older library pickled, without the attributes added since.
        mocker.patch.object(
            HopsworksUdf,
            "__getstate__",
            lambda self: {
                key: value
                for key, value in current_state(self).items()
                if key != "_stored_execution_mode"
            },
        )
        pickled = pickle.dumps(loaded)
        mocker.stopall()

        restored = pickle.loads(pickled)

        assert restored.to_dict()["executionMode"] == "PYTHON"
