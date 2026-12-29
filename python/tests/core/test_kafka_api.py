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

from hopsworks_common import kafka_topic
from hopsworks_common.core.kafka_api import KafkaApi


class TestKafkaApiGetSubjects:
    def test_topics_without_a_schema_are_skipped(self, mocker):
        with_schema = kafka_topic.KafkaTopic(
            name="clicks", schema_name="clicks_schema", schema_version=1
        )
        without_schema = kafka_topic.KafkaTopic(name="online_fs_topic")
        mocker.patch.object(
            KafkaApi, "get_topics", return_value=[with_schema, without_schema]
        )
        schema_details = mocker.patch.object(KafkaApi, "_get_schema_details")
        schema_details.return_value.subject = "clicks_schema"

        assert KafkaApi().get_subjects() == ["clicks_schema"]

        schema_details.assert_called_once_with("clicks_schema", 1)
