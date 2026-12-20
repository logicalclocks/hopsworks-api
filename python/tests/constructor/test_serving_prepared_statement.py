#
#   Copyright 2022 Hopsworks AB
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


from hsfs.constructor import prepared_statement_parameter, serving_prepared_statement


class TestServingPreparedStatement:
    def test_from_response_json_list(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["serving_prepared_statement"]["get_list"]["response"]

        # Act
        sps_list = (
            serving_prepared_statement.ServingPreparedStatement.from_response_json(json)
        )

        # Assert
        assert len(sps_list) == 1
        sps = sps_list[0]
        assert sps._feature_group_id == "test_feature_group_id"
        assert sps._prepared_statement_index == "test_prepared_statement_index"
        assert len(sps._prepared_statement_parameters) == 1
        assert isinstance(
            sps._prepared_statement_parameters[0],
            prepared_statement_parameter.PreparedStatementParameter,
        )
        assert sps._query_online == "test_query_online"
        assert sps._prefix == "test_prefix"

    def test_from_response_json_list_empty(self, backend_fixtures):
        # Arrange
        json = backend_fixtures["serving_prepared_statement"]["get_list_empty"][
            "response"
        ]

        # Act
        sps_list = (
            serving_prepared_statement.ServingPreparedStatement.from_response_json(json)
        )

        # Assert
        assert len(sps_list) == 0

    def test_to_dict_round_trips_the_serving_contract(self):
        sps = serving_prepared_statement.ServingPreparedStatement(
            feature_group_id=11,
            prepared_statement_index=1,
            prepared_statement_parameters=[],
            query_online="SELECT 1",
            query_online_scan="SELECT 2",
            prefix="hist_",
            collect_n=5,
            collect_feature_name="transactions_collect",
            collect_order_by="ts",
            collect_ascending=True,
            collect_filter_applied=True,
            collect_source_features=["user_id", "ts", "amount"],
            collect_filters=[{"feature": "amount", "condition": "GREATER_THAN"}],
            snowflake_template=True,
            snowflake_templates=["SELECT 3"],
            query_ronsql="SELECT 4",
            ronsql_database="fs_1",
            aggregate_window=3600,
            aggregate_feature_names=["hist_count"],
        )

        rebuilt = (
            serving_prepared_statement.ServingPreparedStatement.from_response_json(
                {"count": 1, "items": [sps.to_dict()]}
            )[0]
        )

        assert rebuilt.to_dict() == sps.to_dict()
