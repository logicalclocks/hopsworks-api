#
#   Copyright 2025 Hopsworks AB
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

import json
import re
from unittest.mock import MagicMock, patch

import pytest
from hopsworks_common.client.exceptions import (
    PlatformIntelligenceException,
    RestAPIError,
)
from hsfs import feature, storage_connector
from hsfs.core import data_source, data_source_api
from hsfs.core import data_source_data as dsd
from hsfs.core import inferred_metadata as im


class TestDataSource:
    def test_update_storage_connector_redshift(self):
        # Arrange
        ds = data_source.DataSource()
        ds.database = "test_database"
        ds.group = "test_group"
        ds.table = "test_table"

        sc = storage_connector.RedshiftConnector(1, "test", 100)

        # Act
        ds._update_storage_connector(sc)

        # Assert
        assert sc._database_name == ds.database
        assert sc._database_group == ds.group
        assert sc._table_name == ds.table

    def test_update_storage_connector_snowflake(self):
        # Arrange
        ds = data_source.DataSource()
        ds.database = "test_database"
        ds.group = "test_group"
        ds.table = "test_table"

        sc = storage_connector.SnowflakeConnector(1, "test", 100)

        # Act
        ds._update_storage_connector(sc)

        # Assert
        assert sc._database == ds.database
        assert sc._schema == ds.group
        assert sc._table == ds.table

    def test_update_storage_connector_bigquery(self):
        # Arrange
        ds = data_source.DataSource()
        ds.database = "test_database"
        ds.group = "test_group"
        ds.table = "test_table"

        sc = storage_connector.BigQueryConnector(1, "test", 100)

        # Act
        ds._update_storage_connector(sc)

        # Assert
        assert sc._query_project == ds.database
        assert sc._dataset == ds.group
        assert sc._query_table == ds.table

    def test_update_storage_connector_sql(self):
        # Arrange
        ds = data_source.DataSource()
        ds.database = "test_database"
        ds.group = "test_group"
        ds.table = "test_table"

        sc = storage_connector.SqlConnector(1, "test", 100)

        # Act
        ds._update_storage_connector(sc)

        # Assert
        assert sc._database == ds.database

    def test_update_storage_connector_elasticsearch(self):
        # Arrange
        ds = data_source.DataSource()
        ds.database = "cluster"
        ds.table = "events"

        sc = storage_connector.ElasticsearchConnector(1, "test", 100)

        # Act
        ds._update_storage_connector(sc)

        # Assert
        assert sc.default_index == "events"

    def test_update_storage_connector_hopsworks_keeps_the_connector(self):
        # Arrange
        ds = data_source.DataSource()
        ds.database = "sales_featurestore"
        ds.table = "transactions_1"

        sc = storage_connector.HopsworksConnector(
            1, "test", 100, host="h", project="sales"
        )
        before = sc.to_dict()

        # Act
        ds._update_storage_connector(sc)

        # Assert
        assert sc.to_dict() == before

    def test_update_storage_connector_other(self):
        # Arrange
        ds = data_source.DataSource()
        ds.database = "test_database"
        ds.group = "test_group"
        ds.table = "test_table"

        # Remove attributes that are objects with changing memory addresses
        ignore_keys = ["_data_source_api", "_storage_connector_api"]

        sc = storage_connector.S3Connector(1, "test", 100)
        sc_dict = {k: v for k, v in vars(sc).items() if k not in ignore_keys}

        # Act
        ds._update_storage_connector(sc)

        # Assert
        assert sc_dict == {k: v for k, v in vars(sc).items() if k not in ignore_keys}

    def test_update_storage_connector_none(self):
        # Arrange
        ds = data_source.DataSource()
        ds.database = "test_database"
        ds.group = "test_group"
        ds.table = "test_table"

        # Act / Assert
        ds._update_storage_connector(None)

    def test_format_preserved_in_constructor(self):
        # Arrange / Act
        ds = data_source.DataSource(path="s3://bucket/path", format="parquet")

        # Assert
        assert ds.format == "parquet"

    def test_format_round_trips_via_from_response_json(self):
        # Arrange
        payload = {"path": "s3://bucket/path", "format": "delta"}

        # Act
        ds = data_source.DataSource.from_response_json(payload)

        # Assert
        assert ds.format == "delta"

    def test_format_emitted_in_to_dict(self):
        # Arrange
        ds = data_source.DataSource(path="s3://bucket/path", format="hudi")

        # Act
        result = ds.to_dict()

        # Assert
        assert result["format"] == "hudi"

    def test_format_none_by_default(self):
        # Arrange / Act
        ds = data_source.DataSource()

        # Assert
        assert ds.format is None
        assert ds.to_dict()["format"] is None

    def test_spreadsheet_id_preserved_in_constructor(self):
        # Arrange / Act
        ds = data_source.DataSource(table="Sheet1", spreadsheet_id="test_spreadsheet")

        # Assert
        assert ds.spreadsheet_id == "test_spreadsheet"

    def test_spreadsheet_id_round_trips_via_from_response_json(self):
        # Arrange
        payload = {"table": "Sheet1", "spreadsheetId": "test_spreadsheet"}

        # Act
        ds = data_source.DataSource.from_response_json(payload)

        # Assert
        assert ds.spreadsheet_id == "test_spreadsheet"

    def test_spreadsheet_id_emitted_in_to_dict(self):
        # Arrange
        ds = data_source.DataSource(table="Sheet1", spreadsheet_id="test_spreadsheet")

        # Act
        result = ds.to_dict()

        # Assert
        assert result["spreadsheetId"] == "test_spreadsheet"

    def test_spreadsheet_id_none_by_default(self):
        # Arrange / Act
        ds = data_source.DataSource()

        # Assert
        assert ds.spreadsheet_id is None
        assert ds.to_dict()["spreadsheetId"] is None


class TestInferredMetadata:
    def test_from_response_json_decamelizes(self):
        # Arrange
        payload = {
            "features": [
                {
                    "originalName": "USER_ID",
                    "newName": "user_id",
                    "type": "bigint",
                    "description": "Unique user identifier.",
                },
                {
                    "originalName": "TS",
                    "newName": "event_time",
                    "type": "timestamp",
                    "description": "When the event occurred.",
                },
            ],
            "suggestedPrimaryKey": ["user_id"],
            "suggestedEventTime": "event_time",
            "suggestedDescription": "User events, one row per event.",
        }

        # Act
        inferred = im.InferredMetadata.from_response_json(payload)

        # Assert
        assert len(inferred.features) == 2
        assert inferred.features[0].original_name == "USER_ID"
        assert inferred.features[0].new_name == "user_id"
        assert inferred.features[0].type == "bigint"
        assert inferred.suggested_primary_key == ["user_id"]
        assert inferred.suggested_event_time == "event_time"
        assert inferred.suggested_description == "User events, one row per event."
        assert inferred.to_dict()["suggestedDescription"] == (
            "User events, one row per event."
        )


class TestDataSourceApiInferMetadata:
    @pytest.mark.parametrize(("width", "sample_rows"), [(2, 50), (20, 14), (40, 3)])
    def test_inference_preserves_the_samples_visible_in_the_backend_prompt(
        self, width, sample_rows
    ):
        names = ["memo", "row_id", *(f"extra_{i}" for i in range(width - 2))]
        # A long multiline cell, an internal nonbreaking space, and an exact-length cell.
        memos = ["\t head\n🧾  " + "x" * 200, "a\N{NO-BREAK SPACE}b", "y" * 120]
        expected = ["head 🧾 " + "x" * 112 + "…", "a\N{NO-BREAK SPACE}b", "y" * 120]
        preview = dsd.DataSourceData(
            features=[feature.Feature(name=name, type="string") for name in names],
            preview=[
                {
                    "values": [
                        {"value0": "row_id", "value1": str(i)},
                        {"value0": "memo", "value1": memos[i % len(memos)]},
                    ]
                }
                for i in range(50)
            ],
        )
        transport = MagicMock(_project_id=1)
        transport._send_request.return_value = {"features": []}
        with patch(
            "hsfs.core.data_source_api.client._get_instance", return_value=transport
        ):
            data_source_api.DataSourceApi()._infer_metadata(MagicMock(), preview)
        columns = json.loads(transport._send_request.call_args.kwargs["data"])[
            "columns"
        ]
        assert [c["name"] for c in columns] == names
        assert all(len(column["values"]) == sample_rows for column in columns)
        assert max(map(len, columns[0]["values"])) <= 121

        # DataSourceInferenceController consumes the first samples in row order.
        # It folds ASCII whitespace and clips a cell at 120 UTF-16 code units.
        def prompt_cell(value):
            normalized = re.sub(r"\s+", " ", value, flags=re.ASCII).strip()
            encoded = normalized.encode("utf-16-le")
            if len(encoded) <= 240:
                return normalized
            return encoded[:240].decode("utf-16-le") + "…"

        assert [prompt_cell(v) for v in columns[0]["values"]] == [
            expected[i % len(expected)] for i in range(sample_rows)
        ]
        assert columns[1]["values"] == [str(i) for i in range(sample_rows)]
        for column in columns[2:]:
            assert column["values"] == [None] * sample_rows

    def test_inference_stops_normalizing_after_a_complete_sample(self, monkeypatch):
        whitespace = MagicMock(wraps=data_source_api._INFERENCE_WHITESPACE)
        monkeypatch.setattr(data_source_api, "_INFERENCE_WHITESPACE", whitespace)
        value = "word   " * 50_000
        assert data_source_api._inference_value(value) == ("word " * 24) + "…"
        assert all(
            len(call.args[1]) < len(value) for call in whitespace.sub.call_args_list
        )

    @pytest.mark.parametrize(
        "value",
        [
            " " * 4096 + "🧾" * 122,
            "a" * 119 + "\n" * 4096 + "b",
            "a" * 120 + "\r\n" * 2048,
            "\x00" * 4096 + " head " + "\x1c" * 1000 + " tail ",
            "a" * 119 + "\u00a0" + "🧾" * 130,
        ],
    )
    def test_inference_preserves_collapsed_and_trimmed_boundaries(self, value):
        normalized = re.sub(r"\s+", " ", value, flags=re.ASCII).strip(
            "".join(map(chr, range(33)))
        )
        expected = normalized[:120] + "…" if len(normalized) > 120 else normalized
        assert data_source_api._inference_value(value) == expected

    def test_builds_columns_payload_from_preview(self):
        # Arrange — features and a 2-row preview where each row.values is a list
        # of {value0=col_name, value1=cell_value} pairs (mirrors the Java DTO).
        features = [
            feature.Feature(name="col_a", type="string"),
            feature.Feature(name="col_b", type="bigint"),
        ]
        preview = [
            {
                "values": [
                    {"value0": "col_a", "value1": "x1"},
                    {"value0": "col_b", "value1": "1"},
                ]
            },
            {
                "values": [
                    {"value0": "col_a", "value1": "x2"},
                    {"value0": "col_b", "value1": "2"},
                ]
            },
        ]
        preview_data = dsd.DataSourceData(features=features, preview=preview)

        sc = MagicMock()
        sc._featurestore_id = 99
        sc._name = "my_conn"

        api = data_source_api.DataSourceApi()

        captured: dict = {}

        class _StubClient:
            _project_id = 1

            def _send_request(self, method, path_params, **kwargs):
                captured["method"] = method
                captured["path_params"] = path_params
                captured["data"] = kwargs.get("data")
                return {
                    "features": [],
                    "suggestedPrimaryKey": [],
                    "suggestedEventTime": None,
                }

        # Act
        with patch(
            "hsfs.core.data_source_api.client._get_instance",
            return_value=_StubClient(),
        ):
            result = api._infer_metadata(sc, preview_data)

        # Assert — endpoint shape and per-column samples are correct
        assert captured["method"] == "POST"
        assert captured["path_params"][-2:] == ["data_source", "infer-metadata"]
        body = json.loads(captured["data"])
        assert body == {
            "columns": [
                {"name": "col_a", "type": "string", "values": ["x1", "x2"]},
                {"name": "col_b", "type": "bigint", "values": ["1", "2"]},
            ]
        }
        assert isinstance(result, im.InferredMetadata)

    def test_data_source_data_from_response_json_builds_feature_objects(self):
        # Regression for the infer_metadata break (HWORKS-2876, d830e12f6):
        # DataSourceData.from_response_json decamelized the backend JSON and
        # passed the feature entries straight through, so `features` held raw
        # dicts instead of Feature objects. Assert from_response_json — the path
        # the API actually uses — yields Feature objects with readable name/type.
        preview_data = dsd.DataSourceData.from_response_json(
            {
                "features": [
                    {"name": "col_a", "type": "string"},
                    {"name": "col_b", "type": "bigint"},
                ],
                "preview": [],
            }
        )

        assert all(isinstance(f, feature.Feature) for f in preview_data.features)
        assert [f.name for f in preview_data.features] == ["col_a", "col_b"]
        assert [f.type for f in preview_data.features] == ["string", "bigint"]

    def test_data_source_data_reads_the_rows_the_backend_nests(self):
        # The backend sends its preview object, which holds the rows under "preview" again.
        rows = [{"values": [{"value0": "col_a", "value1": "x"}]}]
        preview_data = dsd.DataSourceData.from_response_json(
            {"features": [], "preview": {"preview": rows}}
        )

        assert preview_data.preview == rows

    def test_infer_metadata_handles_data_source_data_from_response_json(self):
        # Regression for the infer_metadata break (HWORKS-2876, d830e12f6):
        # _infer_metadata reads feature.name / feature.type, which raised
        # "AttributeError: 'dict' object has no attribute 'name'" when
        # DataSourceData.features held raw dicts. Build the preview the same way
        # the client does at runtime — via from_response_json — so the regression
        # would resurface here rather than only in production.
        preview_data = dsd.DataSourceData.from_response_json(
            {
                "features": [
                    {"name": "col_a", "type": "string"},
                    {"name": "col_b", "type": "bigint"},
                ],
                "preview": [
                    {
                        "values": [
                            {"value0": "col_a", "value1": "x1"},
                            {"value0": "col_b", "value1": "1"},
                        ]
                    },
                ],
            }
        )

        sc = MagicMock()
        sc._featurestore_id = 99
        sc._name = "my_conn"

        api = data_source_api.DataSourceApi()

        captured: dict = {}

        class _StubClient:
            _project_id = 1

            def _send_request(self, method, path_params, **kwargs):
                captured["data"] = kwargs.get("data")
                return {
                    "features": [],
                    "suggestedPrimaryKey": [],
                    "suggestedEventTime": None,
                }

        # Act — must not raise AttributeError reading feature.name / feature.type.
        with patch(
            "hsfs.core.data_source_api.client._get_instance",
            return_value=_StubClient(),
        ):
            result = api._infer_metadata(sc, preview_data)

        # Assert — per-column samples are read off Feature objects, not dicts.
        body = json.loads(captured["data"])
        assert body == {
            "columns": [
                {"name": "col_a", "type": "string", "values": ["x1"]},
                {"name": "col_b", "type": "bigint", "values": ["1"]},
            ]
        }
        assert isinstance(result, im.InferredMetadata)

    def test_infer_metadata_sends_source_column_names_verbatim(self):
        # Feature.__init__ runs the feature-store autofix over `name`, so `feature.name` is
        # lower-cased with spaces turned into underscores. The backend echoes the names we send
        # back as `originalName`, and the caller matches those against the real source columns —
        # so sending the sanitized form makes every suggestion unmatchable for any table whose
        # columns are uppercase or contain spaces, which is the common case for Snowflake/Oracle.
        preview_data = dsd.DataSourceData.from_response_json(
            {
                "features": [
                    {"name": "USER_ID", "type": "bigint"},
                    {"name": "Order Date", "type": "timestamp"},
                ],
                "preview": [
                    {
                        "values": [
                            {"value0": "USER_ID", "value1": "7"},
                            {"value0": "Order Date", "value1": "2026-01-01"},
                        ]
                    },
                ],
            }
        )

        sc = MagicMock()
        sc._featurestore_id = 99
        sc._name = "my_conn"

        api = data_source_api.DataSourceApi()
        captured: dict = {}

        class _StubClient:
            _project_id = 1

            def _send_request(self, method, path_params, **kwargs):
                captured["data"] = kwargs.get("data")
                return {
                    "features": [],
                    "suggestedPrimaryKey": [],
                    "suggestedEventTime": None,
                }

        with patch(
            "hsfs.core.data_source_api.client._get_instance",
            return_value=_StubClient(),
        ):
            api._infer_metadata(sc, preview_data)

        body = json.loads(captured["data"])
        assert [c["name"] for c in body["columns"]] == ["USER_ID", "Order Date"]

    @pytest.mark.parametrize(
        ("names", "sent"),
        [
            (["id", "status"], {"id": ["17", None], "status": ["active", "pending"]}),
            # The one cell of a name two features share is of either.
            (["id", "ID"], {"id": [None, None], "ID": [None, None]}),
            (
                ["id", "ID", "status"],
                {
                    "id": [None, None],
                    "ID": [None, None],
                    "status": ["active", "pending"],
                },
            ),
        ],
        ids=["by-name", "one-name", "one-name-beside-another"],
    )
    def test_infer_metadata_samples_each_column_from_its_own_cells(self, names, sent):
        # A document store's row holds only its own document's fields, in its own order.
        preview_data = dsd.DataSourceData(
            features=[feature.Feature(name=name, type="string") for name in names],
            preview=[
                {
                    "values": [
                        {"value0": "status", "value1": "active"},
                        {"value0": "id", "value1": "17"},
                    ]
                },
                {"values": [{"value0": "status", "value1": "pending"}]},
            ],
        )
        rest = MagicMock(_project_id=1)
        rest._send_request.return_value = {"features": [], "suggestedPrimaryKey": []}

        with patch("hsfs.core.data_source_api.client._get_instance", return_value=rest):
            data_source_api.DataSourceApi()._infer_metadata(MagicMock(), preview_data)

        body = json.loads(rest._send_request.call_args.kwargs["data"])
        assert {c["name"]: c["values"] for c in body["columns"]} == sent

    def test_infer_metadata_samples_columns_of_one_name_only_where_a_row_holds_each(
        self,
    ):
        preview_data = dsd.DataSourceData(
            features=[
                feature.Feature(name="customer id", type="string"),
                feature.Feature(name="customer_id", type="string"),
            ],
            preview=[
                {
                    "values": [
                        {"value0": "customer id", "value1": "A"},
                        {"value0": "customer_id", "value1": "B"},
                    ]
                },
                {"values": [{"value0": "customer id", "value1": "C"}]},
                {"values": [{"value0": "customer_id", "value1": "D"}]},
            ],
        )
        rest = MagicMock(_project_id=1)
        rest._send_request.return_value = {"features": [], "suggestedPrimaryKey": []}

        with patch("hsfs.core.data_source_api.client._get_instance", return_value=rest):
            data_source_api.DataSourceApi()._infer_metadata(MagicMock(), preview_data)

        body = json.loads(rest._send_request.call_args.kwargs["data"])
        assert [c["values"] for c in body["columns"]] == [
            ["A", None, None],
            ["B", None, None],
        ]

    def _make_rest_api_error(
        self, error_code: int, usr_msg: str | None = None
    ) -> RestAPIError:
        # Build a real RestAPIError without going through HTTP — we just need
        # the parsed-error-object path to set self.error_code to our value.
        response = MagicMock()
        response.json.return_value = {"errorCode": error_code, "errorMsg": "x"}
        if usr_msg is not None:
            response.json.return_value["usrMsg"] = usr_msg
        response.status_code = 400
        response.reason = "Bad Request"
        response.content = b""
        return RestAPIError("http://test/url", response)

    def test_llm_not_configured_raises_platform_intelligence_exception(self):
        # Arrange: backend returns PlatformIntelligenceErrorCode.LLM_NOT_CONFIGURED (520012)
        sc_mock = MagicMock()
        sc_mock._featurestore_id = 1
        sc_mock._name = "c"
        preview_data = dsd.DataSourceData(
            features=[feature.Feature(name="x", type="string")], preview=[]
        )
        api = data_source_api.DataSourceApi()

        # Act / Assert
        with (
            patch(
                "hsfs.core.data_source_api.client._get_instance",
                return_value=MagicMock(
                    _project_id=1,
                    _send_request=MagicMock(
                        side_effect=self._make_rest_api_error(520012)
                    ),
                ),
            ),
            pytest.raises(PlatformIntelligenceException) as excinfo,
        ):
            api._infer_metadata(sc_mock, preview_data)

        assert excinfo.value.reason == PlatformIntelligenceException.NOT_CONFIGURED
        assert "not enabled" in str(excinfo.value).lower()

    def test_llm_not_configured_says_what_the_backend_says_to_change(self):
        sc_mock = MagicMock()
        sc_mock._featurestore_id = 1
        sc_mock._name = "c"
        preview_data = dsd.DataSourceData(
            features=[feature.Feature(name="x", type="string")], preview=[]
        )
        api = data_source_api.DataSourceApi()
        reason = (
            "This project is not granted openai/gpt-5.4-mini on the LLM gateway, "
            "the model Platform Intelligence uses."
        )

        with (
            patch(
                "hsfs.core.data_source_api.client._get_instance",
                return_value=MagicMock(
                    _project_id=1,
                    _send_request=MagicMock(
                        side_effect=self._make_rest_api_error(520012, reason)
                    ),
                ),
            ),
            pytest.raises(PlatformIntelligenceException) as excinfo,
        ):
            api._infer_metadata(sc_mock, preview_data)

        assert excinfo.value.reason == PlatformIntelligenceException.NOT_CONFIGURED
        assert str(excinfo.value) == (
            f"Platform intelligence is not enabled for this project: {reason}"
        )

    def test_inference_failed_raises_platform_intelligence_exception(self):
        # Arrange: backend returns PlatformIntelligenceErrorCode.METADATA_INFERENCE_FAILED (520013)
        sc_mock = MagicMock()
        sc_mock._featurestore_id = 1
        sc_mock._name = "c"
        preview_data = dsd.DataSourceData(
            features=[feature.Feature(name="x", type="string")], preview=[]
        )
        api = data_source_api.DataSourceApi()

        with (
            patch(
                "hsfs.core.data_source_api.client._get_instance",
                return_value=MagicMock(
                    _project_id=1,
                    _send_request=MagicMock(
                        side_effect=self._make_rest_api_error(520013)
                    ),
                ),
            ),
            pytest.raises(PlatformIntelligenceException) as excinfo,
        ):
            api._infer_metadata(sc_mock, preview_data)

        assert excinfo.value.reason == PlatformIntelligenceException.INFERENCE_FAILED

    @pytest.mark.parametrize("code", [520018, 520020])
    def test_project_refusals_are_not_configured_with_the_backend_reason(self, code):
        # LLM_NOT_CONFIGURED_FOR_PROJECT (520018) and LLM_ACCESS_DENIED (520020)
        sc_mock = MagicMock()
        sc_mock._featurestore_id = 1
        sc_mock._name = "c"
        preview_data = dsd.DataSourceData(
            features=[feature.Feature(name="x", type="string")], preview=[]
        )
        api = data_source_api.DataSourceApi()
        error = self._make_rest_api_error(code, "The default model m is stopped.")

        with (
            patch(
                "hsfs.core.data_source_api.client._get_instance",
                return_value=MagicMock(
                    _project_id=1, _send_request=MagicMock(side_effect=error)
                ),
            ),
            pytest.raises(PlatformIntelligenceException) as excinfo,
        ):
            api._infer_metadata(sc_mock, preview_data)

        assert excinfo.value.reason == PlatformIntelligenceException.NOT_CONFIGURED
        assert str(excinfo.value) == (
            "Platform intelligence is not enabled for this project: "
            "The default model m is stopped."
        )

    def test_gateway_unknown_raises_unavailable(self):
        # LLM_PROVIDER_UNKNOWN (520019): the gateway state or its key could not be had.
        sc_mock = MagicMock()
        sc_mock._featurestore_id = 1
        sc_mock._name = "c"
        preview_data = dsd.DataSourceData(
            features=[feature.Feature(name="x", type="string")], preview=[]
        )
        api = data_source_api.DataSourceApi()
        error = self._make_rest_api_error(
            520019, "The LLM gateway state could not be read."
        )

        with (
            patch(
                "hsfs.core.data_source_api.client._get_instance",
                return_value=MagicMock(
                    _project_id=1, _send_request=MagicMock(side_effect=error)
                ),
            ),
            pytest.raises(PlatformIntelligenceException) as excinfo,
        ):
            api._infer_metadata(sc_mock, preview_data)

        assert excinfo.value.reason == PlatformIntelligenceException.UNAVAILABLE
        assert str(excinfo.value) == (
            "Platform intelligence could not use the LLM Gateway right now: "
            "The LLM gateway state could not be read."
        )
        assert excinfo.value.__cause__ is error

    def test_unrelated_rest_error_is_not_translated(self):
        # Arrange — any other backend error must surface as RestAPIError, not PIE.
        sc_mock = MagicMock()
        sc_mock._featurestore_id = 1
        sc_mock._name = "c"
        preview_data = dsd.DataSourceData(
            features=[feature.Feature(name="x", type="string")], preview=[]
        )
        api = data_source_api.DataSourceApi()

        with (
            patch(
                "hsfs.core.data_source_api.client._get_instance",
                return_value=MagicMock(
                    _project_id=1,
                    _send_request=MagicMock(
                        side_effect=self._make_rest_api_error(170000)
                    ),
                ),
            ),
            pytest.raises(RestAPIError),
        ):
            api._infer_metadata(sc_mock, preview_data)


class TestDataSourceNewIngestionJob:
    def test_new_ingestion_job_returns_empty_builder(self):
        from hsfs.core.multi_table_ingestion import MultiTableIngestionJob

        sc = storage_connector.RedshiftConnector(9, "sc", 7)
        ds = data_source.DataSource(storage_connector=sc)

        job = ds.new_ingestion_job(name="crm_ingestion", table_parallelism=2)

        assert isinstance(job, MultiTableIngestionJob)
        assert job.name == "crm_ingestion"
        assert job.targets == []

    def test_new_ingestion_job_without_storage_connector_raises(self):
        ds = data_source.DataSource()
        with pytest.raises(ValueError, match="storage connector"):
            ds.new_ingestion_job(name="x")


class TestDataSourceEstimateIngestionResources:
    def test_estimate_builds_payload_and_returns_estimate(self):
        sc = storage_connector.RedshiftConnector(9, "sc", 7)
        ds = data_source.DataSource(storage_connector=sc)

        fake_fg = MagicMock()
        fake_fg.id = 33

        with patch("hsfs.core.data_source_api.DataSourceApi") as MockApi:
            api = MockApi.return_value
            api._estimate_ingestion_resources.return_value = {
                "recommendedMemoryMb": 4096,
                "recommendedCpuCores": 2.0,
            }

            result = ds.estimate_ingestion_resources(
                fake_fg, write_mode="MERGE", batch_size=200000
            )

            posted_sc, payload = api._estimate_ingestion_resources.call_args[0]

        assert result["recommendedMemoryMb"] == 4096
        assert posted_sc is sc
        assert payload["featuregroupId"] == 33
        assert payload["featurestoreId"] == 7
        assert payload["writeMode"] == "MERGE"
        assert payload["batchSize"] == 200000
        # unset knobs are not sent, so the backend applies its own defaults
        assert "sourceReadWorkers" not in payload

    def test_estimate_accepts_feature_group_id(self):
        sc = storage_connector.RedshiftConnector(9, "sc", 7)
        ds = data_source.DataSource(storage_connector=sc)

        with patch("hsfs.core.data_source_api.DataSourceApi") as MockApi:
            api = MockApi.return_value
            api._estimate_ingestion_resources.return_value = {}
            ds.estimate_ingestion_resources(feature_group_id=5)
            payload = api._estimate_ingestion_resources.call_args[0][1]

        assert payload["featuregroupId"] == 5

    def test_estimate_without_feature_group_raises(self):
        sc = storage_connector.RedshiftConnector(9, "sc", 7)
        ds = data_source.DataSource(storage_connector=sc)
        with pytest.raises(ValueError, match="feature_group"):
            ds.estimate_ingestion_resources()


class TestDataSourceTags:
    @staticmethod
    def _data_source(mocker):
        sc = storage_connector.S3Connector(1, "test_s3", 67)
        mocker.patch.object(sc, "add_tag")
        mocker.patch.object(sc, "delete_tag")
        mocker.patch.object(sc, "get_tag", return_value="risk")
        mocker.patch.object(sc, "get_tags", return_value={"owner": "risk"})
        mocker.patch.object(sc, "get_tag_metadata", return_value="tag")
        mocker.patch.object(sc, "get_tags_metadata", return_value={"owner": "tag"})
        return data_source.DataSource(storage_connector=sc), sc

    def test_add_tag_delegates_to_connector(self, mocker):
        ds, sc = self._data_source(mocker)

        ds.add_tag("owner", {"team": "risk"})

        sc.add_tag.assert_called_once_with("owner", {"team": "risk"})

    def test_delete_tag_delegates_to_connector(self, mocker):
        ds, sc = self._data_source(mocker)

        ds.delete_tag("owner")

        sc.delete_tag.assert_called_once_with("owner")

    def test_getters_delegate_to_connector(self, mocker):
        ds, sc = self._data_source(mocker)

        assert ds.get_tag("owner") == "risk"
        assert ds.get_tags() == {"owner": "risk"}
        assert ds.get_tag_metadata("owner") == "tag"
        assert ds.get_tags_metadata() == {"owner": "tag"}
        sc.get_tag.assert_called_once_with("owner")
        sc.get_tag_metadata.assert_called_once_with("owner")

    @pytest.mark.parametrize(
        ("method", "args"),
        [
            ("add_tag", ("owner", "risk")),
            ("delete_tag", ("owner",)),
            ("get_tag", ("owner",)),
            ("get_tags", ()),
            ("get_tag_metadata", ("owner",)),
            ("get_tags_metadata", ()),
        ],
    )
    def test_tag_methods_without_connector_raise(self, method, args):
        ds = data_source.DataSource(table="t")

        with pytest.raises(ValueError, match="no storage connector"):
            getattr(ds, method)(*args)

    def test_missing_mandatory_tags_delegates_to_connector(self):
        sc = storage_connector.S3Connector(1, "test_s3", 67)
        sc._missing_mandatory_tags = [{"name": "owner"}]
        ds = data_source.DataSource(storage_connector=sc)

        assert ds.missing_mandatory_tags == [{"name": "owner"}]

    def test_missing_mandatory_tags_without_connector_is_empty(self):
        ds = data_source.DataSource(table="t")

        assert ds.missing_mandatory_tags == []
