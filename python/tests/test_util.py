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

import asyncio
import os
from datetime import date, datetime
from unittest.mock import patch
from urllib.parse import ParseResult

import hopsworks_common.util
import pytest
import pytz
from hopsworks_common import util
from hopsworks_common.client.exceptions import FeatureStoreException, JobException
from hopsworks_common.constants import MODEL
from hopsworks_common.core.constants import HAS_AIOMYSQL, HAS_SQLALCHEMY
from hsfs.embedding import EmbeddingFeature, EmbeddingIndex
from hsfs.feature import Feature
from hsml.llm.model import Model as LLMModel
from hsml.llm.predictor import Predictor as LLMPredictor
from hsml.model import Model as BaseModel
from hsml.predictor import Predictor as BasePredictor
from hsml.python.model import Model as PythonModel
from hsml.python.predictor import Predictor as PyPredictor
from hsml.sklearn.model import Model as SklearnModel
from hsml.sklearn.predictor import Predictor as SkLearnPredictor
from hsml.tensorflow.model import Model as TensorflowModel
from hsml.tensorflow.predictor import Predictor as TFPredictor
from hsml.torch.model import Model as TorchModel
from hsml.torch.predictor import Predictor as TorchPredictor
from hsml.triton.model import Model as TritonModel
from hsml.triton.predictor import Predictor as TritonPredictor


if HAS_SQLALCHEMY and HAS_AIOMYSQL:
    from hsfs.core import util_sql


class TestUtil:
    # schema and types

    # - set_model_class

    def test_set_model_class_base(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["model"]["get_base"]["response"]["items"][0]

        # Act
        model = util._set_model_class(json)

        # Assert
        assert isinstance(model, BaseModel)
        assert model.framework is None

    def test_set_model_class_python(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["model"]["get_python"]["response"]["items"][0]

        # Act
        model = util._set_model_class(json)

        # Assert
        assert isinstance(model, PythonModel)
        assert model.framework == MODEL.FRAMEWORK_PYTHON

    def test_set_model_class_sklearn(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["model"]["get_sklearn"]["response"]["items"][0]

        # Act
        model = util._set_model_class(json)

        # Assert
        assert isinstance(model, SklearnModel)
        assert model.framework == MODEL.FRAMEWORK_SKLEARN

    def test_set_model_class_tensorflow(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["model"]["get_tensorflow"]["response"]["items"][0]

        # Act
        model = util._set_model_class(json)

        # Assert
        assert isinstance(model, TensorflowModel)
        assert model.framework == MODEL.FRAMEWORK_TENSORFLOW

    def test_set_model_class_torch(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["model"]["get_torch"]["response"]["items"][0]

        # Act
        model = util._set_model_class(json)

        # Assert
        assert isinstance(model, TorchModel)
        assert model.framework == MODEL.FRAMEWORK_TORCH

    def test_set_model_class_llm(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["model"]["get_llm"]["response"]["items"][0]

        # Act
        model = util._set_model_class(json)

        # Assert
        assert isinstance(model, LLMModel)
        assert model.framework == MODEL.FRAMEWORK_LLM

    def test_set_model_class_triton(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["model"]["get_triton"]["response"]["items"][0]

        # Act
        model = util._set_model_class(json)

        # Assert
        assert isinstance(model, TritonModel)
        assert model.framework == MODEL.FRAMEWORK_TRITON

    def test_set_model_class_unsupported(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["model"]["get_base"]["response"]["items"][0]
        json["framework"] = "UNSUPPORTED"

        # Act
        with pytest.raises(ValueError) as e_info:
            util._set_model_class(json)

        # Assert
        assert "is not a supported framework" in str(e_info.value)

    # - input_example_to_json

    def test_input_example_to_json_from_numpy(self, mocker, input_example_numpy):
        # Arrange
        mock_handle_tensor_input = mocker.patch(
            "hopsworks_common.util._handle_tensor_input"
        )
        mock_handle_dataframe_input = mocker.patch(
            "hopsworks_common.util._handle_dataframe_input"
        )
        mock_handle_dict_input = mocker.patch(
            "hopsworks_common.util._handle_dict_input"
        )

        # Act
        util._input_example_to_json(input_example_numpy)

        # Assert
        mock_handle_tensor_input.assert_called_once()
        mock_handle_dict_input.assert_not_called()
        mock_handle_dataframe_input.assert_not_called()

    def test_input_example_to_json_from_dict(self, mocker, input_example_dict):
        # Arrange
        mock_handle_tensor_input = mocker.patch(
            "hopsworks_common.util._handle_tensor_input"
        )
        mock_handle_dataframe_input = mocker.patch(
            "hopsworks_common.util._handle_dataframe_input"
        )
        mock_handle_dict_input = mocker.patch(
            "hopsworks_common.util._handle_dict_input"
        )

        # Act
        util._input_example_to_json(input_example_dict)

        # Assert
        mock_handle_tensor_input.assert_not_called()
        mock_handle_dict_input.assert_called_once()
        mock_handle_dataframe_input.assert_not_called()

    def test_input_example_to_json_from_dataframe(
        self, mocker, input_example_dataframe_pandas_dataframe
    ):
        # Arrange
        mock_handle_tensor_input = mocker.patch(
            "hopsworks_common.util._handle_tensor_input"
        )
        mock_handle_dataframe_input = mocker.patch(
            "hopsworks_common.util._handle_dataframe_input"
        )
        mock_handle_dict_input = mocker.patch(
            "hopsworks_common.util._handle_dict_input"
        )

        # Act
        util._input_example_to_json(input_example_dataframe_pandas_dataframe)

        # Assert
        mock_handle_tensor_input.assert_not_called()
        mock_handle_dict_input.assert_not_called()
        mock_handle_dataframe_input.assert_called_once()  # default

    def test_input_example_to_json_unsupported(self, mocker):
        # Arrange
        mock_handle_tensor_input = mocker.patch(
            "hopsworks_common.util._handle_tensor_input"
        )
        mock_handle_dataframe_input = mocker.patch(
            "hopsworks_common.util._handle_dataframe_input"
        )
        mock_handle_dict_input = mocker.patch(
            "hopsworks_common.util._handle_dict_input"
        )

        # Act
        util._input_example_to_json(lambda unsupported_type: None)

        # Assert
        mock_handle_tensor_input.assert_not_called()
        mock_handle_dict_input.assert_not_called()
        mock_handle_dataframe_input.assert_called_once()  # default

    # - handle input examples

    def test_handle_dataframe_input_pandas_dataframe(
        self,
        input_example_dataframe_pandas_dataframe,
        input_example_dataframe_pandas_dataframe_empty,
        input_example_dataframe_list,
    ):
        # Act
        json = util._handle_dataframe_input(input_example_dataframe_pandas_dataframe)
        with pytest.raises(ValueError) as e_info:
            util._handle_dataframe_input(input_example_dataframe_pandas_dataframe_empty)

        # Assert
        assert isinstance(json, list)
        assert json == input_example_dataframe_list
        assert "can not be empty" in str(e_info.value)

    def test_handle_dataframe_input_pandas_dataframe_series(
        self,
        input_example_dataframe_pandas_series,
        input_example_dataframe_pandas_series_empty,
        input_example_dataframe_list,
    ):
        # Act
        json = util._handle_dataframe_input(input_example_dataframe_pandas_series)
        with pytest.raises(ValueError) as e_info:
            util._handle_dataframe_input(input_example_dataframe_pandas_series_empty)

        # Assert
        assert isinstance(json, list)
        assert json == input_example_dataframe_list
        assert "can not be empty" in str(e_info.value)

    def test_handle_dataframe_input_list(self, input_example_dataframe_list):
        # Act
        json = util._handle_dataframe_input(input_example_dataframe_list)

        # Assert
        assert isinstance(json, list)
        assert json == input_example_dataframe_list

    def test_handle_dataframe_input_unsupported(self):
        # Act
        with pytest.raises(TypeError) as e_info:
            util._handle_dataframe_input(lambda unsupported: None)

        # Assert
        assert "is not a supported input example type" in str(e_info.value)

    def test_handle_tensor_input(
        self, input_example_numpy, input_example_dataframe_list
    ):
        # Act
        json = util._handle_tensor_input(input_example_numpy)

        # Assert
        assert isinstance(json, list)
        assert json == input_example_dataframe_list

    def test_handle_dict_input(self, input_example_dict):
        # Act
        json = util._handle_dict_input(input_example_dict)

        # Assert
        assert isinstance(json, dict)
        assert json == input_example_dict

    # artifacts

    def test_compress_dir(self, mocker):
        # Arrange
        archive_name = "archive_name"
        path_to_archive = os.path.join("this", "is", "the", "path", "to", "archive")
        archive_out_path = os.path.join(
            "this", "is", "the", "output", "path", "to", "archive"
        )
        full_archive_out_path = os.path.join(archive_out_path, archive_name)
        mock_isdir = mocker.patch("os.path.isdir", return_value=True)
        mock_shutil_make_archive = mocker.patch(
            "shutil.make_archive", return_value="resulting_path"
        )

        # Act
        path = util._compress(archive_out_path, archive_name, path_to_archive)

        # Assert
        assert path == "resulting_path"
        mock_isdir.assert_called_once_with(path_to_archive)
        mock_shutil_make_archive.assert_called_once_with(
            full_archive_out_path, "gztar", path_to_archive
        )

    def test_compress_file(self, mocker):
        # Arrange
        archive_name = "archive_name"
        path_to_archive = os.path.join("path", "to", "archive")
        archive_out_path = os.path.join("output", "path", "to", "archive")
        full_archive_out_path = os.path.join(archive_out_path, archive_name)
        archive_path_dirname = os.path.join("path", "to")
        archive_path_basename = "archive"
        mock_isdir = mocker.patch("os.path.isdir", return_value=False)
        mock_shutil_make_archive = mocker.patch(
            "shutil.make_archive", return_value="resulting_path"
        )

        # Act
        path = util._compress(archive_out_path, archive_name, path_to_archive)

        # Assert
        assert path == "resulting_path"
        mock_isdir.assert_called_once_with(path_to_archive)
        mock_shutil_make_archive.assert_called_once_with(
            full_archive_out_path, "gztar", archive_path_dirname, archive_path_basename
        )

    def test_decompress(self, mocker):
        # Arrange
        archive_file_path = os.path.join("path", "to", "archive", "file")
        extract_dir = False
        mock_shutil_unpack_archive = mocker.patch(
            "shutil.unpack_archive", return_value="resulting_path"
        )

        # Act
        path = util._decompress(archive_file_path, extract_dir)

        # Assert
        assert path == "resulting_path"
        mock_shutil_unpack_archive.assert_called_once_with(
            archive_file_path, extract_dir=extract_dir
        )

    # export models

    def test_validate_metrics(self, model_metrics):
        # Act
        util._validate_metrics(model_metrics)

        # Assert
        # noop

    def test_validate_metrics_unsupported_type(self, model_metrics_wrong_type):
        # Act
        with pytest.raises(TypeError) as e_info:
            util._validate_metrics(model_metrics_wrong_type)

        # Assert
        assert "expected a dict" in str(e_info.value)

    def test_validate_metrics_unsupported_metric_type(
        self, model_metrics_wrong_metric_type
    ):
        # Act
        with pytest.raises(TypeError) as e_info:
            util._validate_metrics(model_metrics_wrong_metric_type)

        # Assert
        assert "expected a string" in str(e_info.value)

    def test_validate_metrics_unsupported_metric_value(
        self, model_metrics_wrong_metric_value
    ):
        # Act
        with pytest.raises(ValueError) as e_info:
            util._validate_metrics(model_metrics_wrong_metric_value)

        # Assert
        assert "is not a number" in str(e_info.value)

    # model serving

    def test_get_predictor_for_model_base(self, mocker, model_base):
        # Arrange
        def pred_base_spec(model_framework, model_server):
            pass

        pred_base = mocker.patch(
            "hsml.predictor.Predictor.__init__",
            return_value=None,
            spec=pred_base_spec,
        )
        pred_python = mocker.patch("hsml.python.predictor.Predictor.__init__")
        pred_sklearn = mocker.patch("hsml.sklearn.predictor.Predictor.__init__")
        pred_tensorflow = mocker.patch("hsml.tensorflow.predictor.Predictor.__init__")
        pred_torch = mocker.patch("hsml.torch.predictor.Predictor.__init__")
        pred_llm = mocker.patch("hsml.llm.predictor.Predictor.__init__")

        # Act
        predictor = util._get_predictor_for_model(model_base)

        # Assert
        assert isinstance(predictor, BasePredictor)
        pred_base.assert_called_once_with(
            model_framework=MODEL.FRAMEWORK_PYTHON, model_server=MODEL.FRAMEWORK_PYTHON
        )
        pred_python.assert_not_called()
        pred_sklearn.assert_not_called()
        pred_tensorflow.assert_not_called()
        pred_torch.assert_not_called()
        pred_llm.assert_not_called()

    def test_get_predictor_for_model_python(self, mocker, model_python):
        # Arrange
        pred_base = mocker.patch("hsml.predictor.Predictor.__init__")
        pred_python = mocker.patch(
            "hsml.python.predictor.Predictor.__init__", return_value=None
        )
        pred_sklearn = mocker.patch("hsml.sklearn.predictor.Predictor.__init__")
        pred_tensorflow = mocker.patch("hsml.tensorflow.predictor.Predictor.__init__")
        pred_torch = mocker.patch("hsml.torch.predictor.Predictor.__init__")
        pred_llm = mocker.patch("hsml.llm.predictor.Predictor.__init__")

        # Act
        predictor = util._get_predictor_for_model(model_python)

        # Assert
        assert isinstance(predictor, PyPredictor)
        pred_base.assert_not_called()
        pred_python.assert_called_once()
        pred_sklearn.assert_not_called()
        pred_tensorflow.assert_not_called()
        pred_torch.assert_not_called()
        pred_llm.assert_not_called()

    def test_get_predictor_for_model_sklearn(self, mocker, model_sklearn):
        # Arrange
        pred_base = mocker.patch("hsml.predictor.Predictor.__init__")
        pred_python = mocker.patch("hsml.python.predictor.Predictor.__init__")
        pred_sklearn = mocker.patch(
            "hsml.sklearn.predictor.Predictor.__init__", return_value=None
        )
        pred_tensorflow = mocker.patch("hsml.tensorflow.predictor.Predictor.__init__")
        pred_torch = mocker.patch("hsml.torch.predictor.Predictor.__init__")
        pred_llm = mocker.patch("hsml.llm.predictor.Predictor.__init__")

        # Act
        predictor = util._get_predictor_for_model(model_sklearn)

        # Assert
        assert isinstance(predictor, SkLearnPredictor)
        pred_base.assert_not_called()
        pred_python.assert_not_called()
        pred_sklearn.assert_called_once()
        pred_tensorflow.assert_not_called()
        pred_torch.assert_not_called()
        pred_llm.assert_not_called()

    def test_get_predictor_for_model_tensorflow(self, mocker, model_tensorflow):
        # Arrange
        pred_base = mocker.patch("hsml.predictor.Predictor.__init__")
        pred_python = mocker.patch("hsml.python.predictor.Predictor.__init__")
        pred_sklearn = mocker.patch("hsml.sklearn.predictor.Predictor.__init__")
        pred_tensorflow = mocker.patch(
            "hsml.tensorflow.predictor.Predictor.__init__", return_value=None
        )
        pred_torch = mocker.patch("hsml.torch.predictor.Predictor.__init__")
        pred_llm = mocker.patch("hsml.llm.predictor.Predictor.__init__")

        # Act
        predictor = util._get_predictor_for_model(model_tensorflow)

        # Assert
        assert isinstance(predictor, TFPredictor)
        pred_base.assert_not_called()
        pred_python.assert_not_called()
        pred_sklearn.assert_not_called()
        pred_tensorflow.assert_called_once()
        pred_torch.assert_not_called()
        pred_llm.assert_not_called()

    def test_get_predictor_for_model_torch(self, mocker, model_torch):
        # Arrange
        pred_base = mocker.patch("hsml.predictor.Predictor.__init__")
        pred_python = mocker.patch("hsml.python.predictor.Predictor.__init__")
        pred_sklearn = mocker.patch("hsml.sklearn.predictor.Predictor.__init__")
        pred_tensorflow = mocker.patch("hsml.tensorflow.predictor.Predictor.__init__")
        pred_torch = mocker.patch(
            "hsml.torch.predictor.Predictor.__init__", return_value=None
        )
        pred_llm = mocker.patch("hsml.llm.predictor.Predictor.__init__")

        # Act
        predictor = util._get_predictor_for_model(model_torch)

        # Assert
        assert isinstance(predictor, TorchPredictor)
        pred_base.assert_not_called()
        pred_python.assert_not_called()
        pred_sklearn.assert_not_called()
        pred_tensorflow.assert_not_called()
        pred_torch.assert_called_once()
        pred_llm.assert_not_called()

    def test_get_predictor_for_model_llm(self, mocker, model_llm):
        # Arrange
        pred_base = mocker.patch("hsml.predictor.Predictor.__init__")
        pred_python = mocker.patch("hsml.python.predictor.Predictor.__init__")
        pred_sklearn = mocker.patch("hsml.sklearn.predictor.Predictor.__init__")
        pred_tensorflow = mocker.patch("hsml.tensorflow.predictor.Predictor.__init__")
        pred_torch = mocker.patch("hsml.torch.predictor.Predictor.__init__")
        pred_llm = mocker.patch(
            "hsml.llm.predictor.Predictor.__init__", return_value=None
        )

        # Act
        predictor = util._get_predictor_for_model(model_llm)

        # Assert
        assert isinstance(predictor, LLMPredictor)
        pred_base.assert_not_called()
        pred_python.assert_not_called()
        pred_sklearn.assert_not_called()
        pred_tensorflow.assert_not_called()
        pred_torch.assert_not_called()
        pred_llm.assert_called_once()

    def test_get_predictor_for_model_triton(self, mocker, model_triton):
        # Arrange
        pred_base = mocker.patch("hsml.predictor.Predictor.__init__")
        pred_python = mocker.patch("hsml.python.predictor.Predictor.__init__")
        pred_llm = mocker.patch("hsml.llm.predictor.Predictor.__init__")
        pred_triton = mocker.patch(
            "hsml.triton.predictor.Predictor.__init__", return_value=None
        )

        # Act
        predictor = util._get_predictor_for_model(model_triton)

        # Assert
        assert isinstance(predictor, TritonPredictor)
        pred_base.assert_not_called()
        pred_python.assert_not_called()
        pred_llm.assert_not_called()
        pred_triton.assert_called_once()

    def test_get_predictor_for_model_non_base(self, mocker):
        # Arrange
        pred_base = mocker.patch("hsml.predictor.Predictor.__init__")
        pred_python = mocker.patch("hsml.python.predictor.Predictor.__init__")
        pred_sklearn = mocker.patch("hsml.sklearn.predictor.Predictor.__init__")
        pred_tensorflow = mocker.patch("hsml.tensorflow.predictor.Predictor.__init__")
        pred_torch = mocker.patch("hsml.torch.predictor.Predictor.__init__")
        pred_llm = mocker.patch("hsml.llm.predictor.Predictor.__init__")

        class NonBaseModel:
            pass

        # Act
        with pytest.raises(ValueError) as e_info:
            util._get_predictor_for_model(NonBaseModel())

        assert f"an instance of {BaseModel} class is expected" in str(e_info.value)
        pred_base.assert_not_called()
        pred_python.assert_not_called()
        pred_sklearn.assert_not_called()
        pred_tensorflow.assert_not_called()
        pred_torch.assert_not_called()
        pred_llm.assert_not_called()

    def test_get_hostname_replaced_url(self, mocker):
        # Arrange
        sub_path = "this/is/a/sub_path"
        base_url = "/hopsworks/api/base/"
        urlparse_href_arg = ParseResult(
            scheme="",
            netloc="",
            path=base_url + sub_path,
            params="",
            query="",
            fragment="",
        )
        geturl_return = "final_url"
        mock_url_parsed = mocker.MagicMock()
        mock_url_parsed.geturl = mocker.MagicMock(return_value=geturl_return)
        mock_client = mocker.MagicMock()
        mock_client._base_url = base_url + "url"
        mock_client._replace_public_host = mocker.MagicMock(
            return_value=mock_url_parsed
        )
        mocker.patch("hopsworks_common.client._get_instance", return_value=mock_client)

        # Act
        url = util._get_hostname_replaced_url(sub_path)

        # Assert
        mock_client._replace_public_host.assert_called_once_with(urlparse_href_arg)
        mock_url_parsed.geturl.assert_called_once()
        assert url == geturl_return

    # general

    def test_get_members(self):
        # Arrange
        class TEST:
            TEST_1 = 1
            TEST_2 = "two"
            TEST_3 = "3"

        # Act
        members = list(util._get_members(TEST))

        # Assert
        assert members == [1, "two", "3"]

    def test_get_members_with_prefix(self):
        # Arrange
        class TEST:
            TEST_1 = 1
            TEST_2 = "two"
            RES_3 = "3"
            NONE = None

        # Act
        members = list(util._get_members(TEST, prefix="TEST"))

        # Assert
        assert members == [1, "two"]

    # json

    def test_extract_field_from_json(self, mocker):
        # Arrange
        json = {"a": "1", "b": "2"}
        get_obj_from_json = mocker.patch("hopsworks_common.util._get_obj_from_json")

        # Act
        b = util._extract_field_from_json(json, "b")

        # Assert
        assert b == "2"
        assert get_obj_from_json.call_count == 0

    def test_extract_field_from_json_fields(self, mocker):
        # Arrange
        json = {"a": "1", "b": "2"}
        get_obj_from_json = mocker.patch("hopsworks_common.util._get_obj_from_json")

        # Act
        b = util._extract_field_from_json(json, ["B", "b"])  # alternative fields

        # Assert
        assert b == "2"
        assert get_obj_from_json.call_count == 0

    def test_extract_field_from_json_as_instance_of_str(self, mocker):
        # Arrange
        json = {"a": "1", "b": "2"}
        get_obj_from_json = mocker.patch(
            "hopsworks_common.util._get_obj_from_json", return_value="2"
        )

        # Act
        b = util._extract_field_from_json(json, "b", as_instance_of=str)

        # Assert
        assert b == "2"
        get_obj_from_json.assert_called_once_with(obj="2", cls=str)

    def test_extract_field_from_json_as_instance_of_list_str(self, mocker):
        # Arrange
        json = {"a": "1", "b": ["2", "2", "2"]}
        get_obj_from_json = mocker.patch(
            "hopsworks_common.util._get_obj_from_json", return_value="2"
        )

        # Act
        b = util._extract_field_from_json(json, "b", as_instance_of=str)

        # Assert
        assert b == ["2", "2", "2"]
        assert get_obj_from_json.call_count == 3
        assert get_obj_from_json.call_args[1]["obj"] == "2"
        assert get_obj_from_json.call_args[1]["cls"] is str

    def test_get_obj_from_json_cls(self, mocker):
        # Arrange
        class Test:
            def __init__(self):
                self.a = "1"

        # Act
        obj = util._get_obj_from_json(Test(), Test)

        # Assert
        assert isinstance(obj, Test)
        assert obj.a == "1"

    def test_get_obj_from_json_dict(self, mocker):
        # Arrange
        class Test:
            def __init__(self, a):
                self.a = a

            @classmethod
            def from_json(cls, json):
                return cls(**json)

        # Act
        obj = util._get_obj_from_json({"a": "1"}, Test)

        # Assert
        assert isinstance(obj, Test)
        assert obj.a == "1"

    def test_get_obj_from_json_dict_default(self, mocker):
        # Arrange
        class Test:
            def __init__(self, a="11"):
                self.a = "11"

            @classmethod
            def from_json(cls, json):
                return cls(**json)

        # Act
        obj = util._get_obj_from_json({}, Test)

        # Assert
        assert isinstance(obj, Test)
        assert obj.a == "11"

    def test_get_obj_from_json_unsupported(self, mocker):
        # Arrange
        class Test:
            pass

        # Act
        with pytest.raises(ValueError) as e_info:
            util._get_obj_from_json("UNSUPPORTED", Test)

        # Assert
        assert "cannot be converted to class" in str(e_info.value)

    def test_get_hudi_datestr_from_timestamp(self):
        dt = hopsworks_common.util._get_hudi_datestr_from_timestamp(1640995200000)
        assert dt == "20220101000000000"

    def test_convert_event_time_to_timestamp_timestamp(self):
        dt = hopsworks_common.util._convert_event_time_to_timestamp(1640995200)
        assert dt == 1640995200000

    def test_convert_event_time_to_timestamp_datetime(self):
        dt = hopsworks_common.util._convert_event_time_to_timestamp(
            datetime(2022, 1, 1, 0, 0, 0)
        )
        assert dt == 1640995200000

    def test_convert_event_time_to_timestamp_datetime_tz(self):
        dt = hopsworks_common.util._convert_event_time_to_timestamp(
            pytz.timezone("US/Pacific").localize(datetime(2021, 12, 31, 16, 0, 0))
        )
        assert dt == 1640995200000

    def test_convert_event_time_to_timestamp_date(self):
        dt = hopsworks_common.util._convert_event_time_to_timestamp(date(2022, 1, 1))
        assert dt == 1640995200000

    def test_convert_event_time_to_timestamp_string(self):
        dt = hopsworks_common.util._convert_event_time_to_timestamp(
            "2022-01-01 00:00:00"
        )
        assert dt == 1640995200000

    def test_convert_iso_event_time_to_timestamp_string(self):
        dt = hopsworks_common.util._convert_event_time_to_timestamp(
            "2022-01-01T00:00:00.000000Z"
        )
        assert dt == 1640995200000

    def test_convert_event_time_to_timestamp_yyyy_mm_dd(self):
        timestamp = hopsworks_common.util._get_timestamp_from_date_string("2022-01-01")
        assert timestamp == 1640995200000

    def test_convert_event_time_to_timestamp_yyyy_mm_dd_hh(self):
        timestamp = hopsworks_common.util._get_timestamp_from_date_string(
            "2022-01-01 00"
        )
        assert timestamp == 1640995200000

    def test_convert_event_time_to_timestamp_yyyy_mm_dd_hh_mm(self):
        timestamp = hopsworks_common.util._get_timestamp_from_date_string(
            "2022-01-01 00:00"
        )
        assert timestamp == 1640995200000

    def test_convert_event_time_to_timestamp_yyyy_mm_dd_hh_mm_ss(self):
        timestamp = hopsworks_common.util._get_timestamp_from_date_string(
            "2022-01-01 00:00:00"
        )
        assert timestamp == 1640995200000

    def test_convert_event_time_to_timestamp_yyyy_mm_dd_hh_mm_ss_f(self):
        timestamp = hopsworks_common.util._get_timestamp_from_date_string(
            "2022-01-01 00:00:00.000"
        )
        assert timestamp == 1640995200000

    def test_convert_event_time_to_timestamp_iso_milliseconds(self):
        # What the backend itself emits: the REST layer serializes every date as
        # `yyyy-MM-dd'T'HH:mm:ss.SSSXXX`, so anything read back off a DTO carries three
        # fractional digits. That fell between the six-digit and no-fraction patterns
        # and raised, which is how `FeatureGroup.created` came back unparseable.
        timestamp = hopsworks_common.util._get_timestamp_from_date_string(
            "2022-01-01T00:00:00.000Z"
        )
        assert timestamp == 1640995200000

    def test_convert_event_time_to_timestamp_iso_milliseconds_are_kept(self):
        # The milliseconds are part of the value, not padding to be dropped.
        timestamp = hopsworks_common.util._get_timestamp_from_date_string(
            "2022-01-01T00:00:00.123Z"
        )
        assert timestamp == 1640995200123

    def test_convert_event_time_to_timestamp_iso_microseconds(self):
        timestamp = hopsworks_common.util._get_timestamp_from_date_string(
            "2022-01-01T00:00:00.123456Z"
        )
        assert timestamp == 1640995200123

    def test_convert_event_time_to_timestamp_iso_no_fractional_seconds(self):
        timestamp = hopsworks_common.util._get_timestamp_from_date_string(
            "2022-01-01T00:00:00Z"
        )
        assert timestamp == 1640995200000

    def test_convert_event_time_to_timestamp_yyyy_mm_dd_hh_mm_ss_error(self):
        with pytest.raises(ValueError):
            hopsworks_common.util._get_timestamp_from_date_string("2022-13-01 00:00:00")

    def test_convert_event_time_to_timestamp_yyyy_mm_dd_hh_mm_ss_error2(self):
        with pytest.raises(ValueError):
            hopsworks_common.util._get_timestamp_from_date_string("202-13-01 00:00:00")

    def test_convert_event_time_to_timestamp_yyyy_mm_dd_hh_mm_ss_error3(self):
        with pytest.raises(ValueError):
            hopsworks_common.util._get_timestamp_from_date_string("00:00:00 2022-01-01")

    def test_convert_hudi_commit_time_to_timestamp(self):
        timestamp = hopsworks_common.util._get_timestamp_from_date_string(
            "20221118095233099"
        )
        assert timestamp == 1668765153099

    def test_get_dataset_type_HIVEDB(self):
        db_type = hopsworks_common.util._get_dataset_type(
            "/apps/hive/warehouse/temp_featurestore.db/storage_connector_resources/kafka__tstore.jks"
        )
        assert db_type == "HIVEDB"

    def test_get_dataset_type_HIVEDB_with_dfs(self):
        db_type = hopsworks_common.util._get_dataset_type(
            "hdfs:///apps/hive/warehouse/temp_featurestore.db/storage_connector_resources/kafka__tstore.jks"
        )
        assert db_type == "HIVEDB"

    def test_get_dataset_type_DATASET(self):
        db_type = hopsworks_common.util._get_dataset_type(
            "/Projects/temp/Resources/kafka__tstore.jks"
        )
        assert db_type == "DATASET"

    def test_get_dataset_type_DATASET_with_dfs(self):
        db_type = hopsworks_common.util._get_dataset_type(
            "hdfs:///Projects/temp/Resources/kafka__tstore.jks"
        )
        assert db_type == "DATASET"

    def test_get_job_url(self, mocker):
        # Arrange
        mock_client_get_instance = mocker.patch("hopsworks_common.client._get_instance")

        # Act
        hopsworks_common.util._get_job_url(href="1/2/3/4/5/6/7/8")

        # Assert
        assert (
            mock_client_get_instance.return_value._replace_public_host.call_args[0][
                0
            ].path
            == "p/5/jobs/named/7/executions"
        )

    def test_get_feature_group_url(self, mocker):
        # Arrange
        feature_store_id = 99
        feature_group_id = 10
        mock_client_get_instance = mocker.patch("hopsworks_common.client._get_instance")
        mock_util_get_hostname_replaced_url = mocker.patch(
            "hopsworks_common.util._get_hostname_replaced_url"
        )
        mock_client_get_instance.return_value._project_id = 50

        # Act
        hopsworks_common.util._get_feature_group_url(
            feature_group_id=feature_group_id, feature_store_id=feature_store_id
        )

        # Assert
        assert mock_util_get_hostname_replaced_url.call_count == 1
        assert (
            mock_util_get_hostname_replaced_url.call_args[0][0] == "/p/50/fs/99/fg/10"
        )

    def test_valid_embedding_type(self):
        embedding_index = EmbeddingIndex(
            features=[
                EmbeddingFeature("feature1", 3),
                EmbeddingFeature("feature2", 3),
                EmbeddingFeature("feature3", 3),
                EmbeddingFeature("feature4", 3),
            ]
        )
        # Define a schema with valid feature types
        schema = [
            Feature(name="feature1", type="array<int>"),
            Feature(name="feature2", type="array<bigint>"),
            Feature(name="feature3", type="array<float>"),
            Feature(name="feature4", type="array<double>"),
        ]
        # Call the method and expect no exceptions
        hopsworks_common.util._validate_embedding_feature_type(embedding_index, schema)

    def test_invalid_embedding_type(self):
        embedding_index = EmbeddingIndex(
            features=[
                EmbeddingFeature("feature1", 3),
                EmbeddingFeature("feature2", 3),
            ]
        )
        # Define a schema with an invalid feature type
        schema = [
            Feature(name="feature1", type="array<int>"),
            Feature(name="feature2", type="array<string>"),  # Invalid type
        ]
        # Call the method and expect a FeatureStoreException
        with pytest.raises(FeatureStoreException):
            hopsworks_common.util._validate_embedding_feature_type(
                embedding_index, schema
            )

    @pytest.mark.parametrize("data_type", ["byte", "binary"])
    @pytest.mark.parametrize(
        "feature_type, valid",
        [
            ("array<int>", True),
            ("array<bigint>", True),
            ("array<float>", False),
            ("array<double>", False),
        ],
    )
    def test_byte_and_binary_embeddings_need_integer_arrays(
        self, data_type, feature_type, valid
    ):
        embedding_index = EmbeddingIndex(
            features=[EmbeddingFeature("feature1", 8, data_type=data_type)]
        )
        schema = [Feature(name="feature1", type=feature_type)]

        if valid:
            hopsworks_common.util._validate_embedding_feature_type(
                embedding_index, schema
            )
        else:
            with pytest.raises(FeatureStoreException, match=data_type):
                hopsworks_common.util._validate_embedding_feature_type(
                    embedding_index, schema
                )

    def test_missing_embedding_index(self):
        # Define a schema without an embedding index
        schema = [
            Feature(name="feature1", type="array<int>"),
            Feature(name="feature2", type="array<bigint>"),
        ]
        # Call the method with an empty feature_group (no embedding index)
        hopsworks_common.util._validate_embedding_feature_type(None, schema)
        # No exception should be raised

    def test_empty_schema(self):
        embedding_index = EmbeddingIndex(
            features=[
                EmbeddingFeature("feature1", 3),
                EmbeddingFeature("feature2", 3),
            ]
        )
        # Define an empty schema
        schema = []
        # Call the method with an empty schema
        hopsworks_common.util._validate_embedding_feature_type(embedding_index, schema)
        # No exception should be raised

    def test_extract_zip(self, tmp_path):
        import zipfile

        archive = tmp_path / "wallet.zip"
        with zipfile.ZipFile(str(archive), "w") as zf:
            zf.writestr("cwallet.sso", "fake")
            zf.writestr("tnsnames.ora", "fake")

        result = util._extract_zip(str(archive))

        expected_dir = str(tmp_path / "wallet")
        assert result == expected_dir
        assert os.path.isfile(os.path.join(expected_dir, "cwallet.sso"))
        assert os.path.isfile(os.path.join(expected_dir, "tnsnames.ora"))

    def test_extract_zip_idempotent(self, tmp_path):
        import zipfile

        archive = tmp_path / "wallet.zip"
        with zipfile.ZipFile(str(archive), "w") as zf:
            zf.writestr("cwallet.sso", "fake")

        result1 = util._extract_zip(str(archive))
        result2 = util._extract_zip(str(archive))
        assert result1 == result2

    @pytest.mark.skipif(
        not HAS_SQLALCHEMY or not HAS_AIOMYSQL,
        reason="SQLAlchemy or aiomysql is not installed",
    )
    def test_create_async_engine(self, mocker):
        # Test when get_running_loop() raises a RuntimeError
        with patch("asyncio.get_running_loop", side_effect=RuntimeError):
            # mock storage connector
            online_connector = patch.object(
                hopsworks_common.util, "get_online_connector"
            )
            with pytest.raises(
                RuntimeError,
                match="Event loop is not running. Please invoke this co-routine from a running loop or provide an event loop.",
            ):
                asyncio.run(util_sql._create_async_engine(online_connector, True, 1))


class TestHopsfsPath:
    TABLE = (
        "20 1 8:1 / / rw - ext4 /dev/vda rw\n"
        "21 20 0:50 / /Projects/demo ro - tmpfs tmpfs ro\n"
        "22 21 8:2 / /Projects/demo/Users/ann/churn rw - ext4 /dev/vdb rw\n"
        "23 21 0:40 /Resources /Projects/demo/Resources rw - fuse.hopsfs hopsfs rw\n"
        "24 20 0:40 / /run/hopsfs/demo rw shared:1 - fuse.hopsfs hopsfs rw\n"
        "25 20 0:41 / /mnt/hopsfs rw - fuse.hopsfs hopsfs rw\n"
        "26 20 0:42 / /hopsfs/with\\040space rw - fuse.hopsfs hopsfs rw\n"
        "27 20 0:43 / /home/ann/host rw - fuse.sshfs host: rw\n"
        # Two mounts at one place: the later covers the first.
        "28 20 8:3 / /srv/a rw - ext4 /dev/vdc rw\n"
        "29 28 0:44 / /srv/a rw - fuse.hopsfs hopsfs rw\n"
        "30 20 0:45 / /srv/b rw - fuse.hopsfs hopsfs rw\n"
        "31 30 8:4 / /srv/b rw - ext4 /dev/vdd rw\n"
    )

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            ("/Projects/demo/Resources/jobs/run.py", "Resources/jobs/run.py"),
            ("/Projects/demo/Resources", "Resources"),
            ("/run/hopsfs/demo/Resources/run.py", "Resources/run.py"),
            ("/mnt/hopsfs/demo/Resources/run.py", "Resources/run.py"),
            ("/mnt/hopsfs/other/Resources/run.py", None),
            ("/hopsfs/with space/run.py", "run.py"),
            # The sandbox's own disk, and a folder that is no mount.
            ("/Projects/demo/Users/ann/churn/run.py", None),
            ("/Projects/demo/Resourcesque/run.py", None),
            ("/home/ann/host/Resources/run.py", None),
            ("/srv/a/Resources/run.py", "Resources/run.py"),
            ("/srv/b/Resources/run.py", None),
        ],
    )
    def test_the_mount_that_serves_the_path_decides(self, mocker, path, expected):
        mocker.patch("os.path.realpath", side_effect=lambda p: p)
        mocker.patch(
            "hopsworks_common.util.open",
            mocker.mock_open(read_data=self.TABLE),
            create=True,
        )

        assert util._hopsfs_path(path, "demo") == expected

    @pytest.mark.parametrize(
        ("path", "location", "own"),
        [
            ("/hopsfs/Resources/run.py", "/Projects/demo/Resources/run.py", True),
            ("/hopsfs/shared-datasets/other/ds/a", "/Projects/other/ds/a", False),
            ("/hopsfs/shared-datasets-2/a", "/Projects/demo/shared-datasets-2/a", True),
            ("/mnt/hopsfs/other/ds/a", "/Projects/other/ds/a", False),
            ("/mnt/hopsfs/demo", "/Projects/demo", True),
            ("/tmp/a", None, False),
        ],
    )
    def test_a_shared_dataset_belongs_to_its_own_project(
        self, mocker, monkeypatch, path, location, own
    ):
        monkeypatch.setenv("SHARED_DATASETS_DIR", "/hopsfs/shared-datasets")
        mocker.patch("os.path.realpath", side_effect=lambda p: p)
        mocker.patch(
            "hopsworks_common.util.open",
            mocker.mock_open(
                read_data="20 1 8:1 / / rw - ext4 /dev/vda rw\n"
                "25 20 0:41 / /mnt/hopsfs rw - fuse.hopsfs hopsfs rw\n"
                "26 20 0:42 / /hopsfs rw - fuse.hopsfs hopsfs rw\n"
            ),
            create=True,
        )

        assert util._hopsfs_location(path, "demo") == location
        assert (util._hopsfs_path(path, "demo") is not None) is own

    def test_without_a_mount_table_the_projects_path_counts(self, mocker):
        mocker.patch("os.path.realpath", side_effect=lambda p: p)
        mocker.patch("hopsworks_common.util.open", side_effect=OSError, create=True)

        assert util._hopsfs_path("/Projects/demo/Resources/a", "demo") == "Resources/a"
        assert util._hopsfs_path("/tmp/a", "demo") is None


class TestValidateJobConf:
    @pytest.mark.parametrize("mounted", [None, "Resources/train.py"])
    def test_a_program_on_the_local_disk_is_refused_with_the_command_that_uploads_it(
        self, mocker, mounted
    ):
        mocker.patch("os.path.exists", return_value=True)
        where = mocker.patch("hopsworks_common.util._hopsfs_path", return_value=mounted)
        config = {"type": "pythonJobConfiguration", "appPath": "Resources/train.py"}

        if mounted is None:
            with pytest.raises(ValueError, match="hops job deploy <name> <file>"):
                util._validate_job_conf(config, "demo")
        else:
            util._validate_job_conf(config, "demo")
            assert config["appPath"] == "hdfs:///Projects/demo/Resources/train.py"

        where.assert_called_once_with("/Projects/demo/Resources/train.py", "demo")

    def test_a_path_that_is_not_here_is_left_to_hopsworks(self):
        config = {"type": "pythonJobConfiguration", "appPath": "Resources/train.py"}

        assert (
            util._validate_job_conf(config, "demo")["appPath"]
            == "hdfs:///Projects/demo/Resources/train.py"
        )

    def test_agent_job_configuration_needs_no_app_path(self):
        # An agent task's instructions are its `prompt`; there is no script to
        # resolve, so the appPath requirement must not apply.
        config = {
            "type": "agentJobConfiguration",
            "appName": "nightly-report",
            "prompt": "Summarise yesterday's feature group statistics.",
        }

        assert util._validate_job_conf(config, "proj") is config

    def test_python_job_configuration_requires_app_path(self):
        with pytest.raises(JobException):
            util._validate_job_conf({"type": "pythonJobConfiguration"}, "proj")


class TestVerifyAttributeKeyNames:
    class _FeatureGroupStub:
        def __init__(self, columns):
            self.name = "fg_name"
            self.columns = columns
            self.primary_key = ["id"]
            self.event_time = None
            self.partition_key = []
            self.foreign_key = []

    def test_empty_schema_is_refused_before_the_key_checks(self):
        # With no columns the primary key check reports the key the caller did give as
        # missing, so it has to be the schema that is reported instead.
        fg = self._FeatureGroupStub(columns=[])

        with pytest.raises(FeatureStoreException) as e_info:
            util._verify_attribute_key_names(fg, True)

        assert "has no features" in str(e_info.value)
        assert "Provided primary key" not in str(e_info.value)

    def test_a_schema_that_has_the_key_passes(self):
        fg = self._FeatureGroupStub(columns=[Feature(name="id", type="int")])

        assert util._verify_attribute_key_names(fg, True) is None
