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

import json

import pytest
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.project import Project


class TestProject:
    def test_home_path_external_client(self, mocker):
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._username = "alice"

        project = Project(project_name="my_project")

        assert project.home_path == "/Projects/my_project/Users/alice"

    def test_home_path_internal_client(self, mocker):
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        # Internal client has no _username attribute
        del mock_client.return_value._username
        mock_client.return_value._project_user.return_value = "my_project__bob"

        project = Project(project_name="my_project")

        assert project.home_path == "/Projects/my_project/Users/bob"

    def test_home_path_internal_client_username_with_double_underscore(self, mocker):
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        del mock_client.return_value._username
        mock_client.return_value._project_user.return_value = (
            "my_project__user__with__underscores"
        )

        project = Project(project_name="my_project")

        assert project.home_path == "/Projects/my_project/Users/user__with__underscores"

    def test_home_path_external_client_empty_username_falls_back(self, mocker):
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._username = ""
        mock_client.return_value._project_user.return_value = "my_project__bob"

        project = Project(project_name="my_project")

        assert project.home_path == "/Projects/my_project/Users/bob"

    # Regression: get_feature_store / get_model_registry / get_model_serving
    # delegate to the (internal) Connection. Those Connection methods are now
    # private (_get_feature_store, ...), so a spec'd Connection mock makes a call
    # to the old public name raise AttributeError — catching a stale-call regression.
    def test_get_feature_store_delegates_to_connection(self, mocker):
        from hopsworks_common.connection import Connection

        conn = mocker.MagicMock(spec=Connection)
        conn._get_feature_store.return_value = "FS"
        mocker.patch("hopsworks_common.client._get_connection", return_value=conn)

        project = Project(project_name="my_project")

        assert project.get_feature_store("fs_name") == "FS"
        conn._get_feature_store.assert_called_once_with("fs_name")

    def test_get_model_registry_delegates_to_connection(self, mocker):
        from hopsworks_common.connection import Connection

        conn = mocker.MagicMock(spec=Connection)
        conn._get_model_registry.return_value = "MR"
        mocker.patch("hopsworks_common.client._get_connection", return_value=conn)

        project = Project(project_name="my_project")

        assert project.get_model_registry() == "MR"
        conn._get_model_registry.assert_called_once()

    def test_get_model_serving_delegates_to_connection(self, mocker):
        from hopsworks_common.connection import Connection

        conn = mocker.MagicMock(spec=Connection)
        conn._get_model_serving.return_value = "MS"
        mocker.patch("hopsworks_common.client._get_connection", return_value=conn)

        project = Project(project_name="my_project")

        assert project.get_model_serving() == "MS"
        conn._get_model_serving.assert_called_once()

    def test_get_members_delegates_to_members_api(self, mocker):
        project = Project(project_name="my_project")
        project._project_members_api = mocker.MagicMock()
        project._project_members_api.get_members.return_value = ["m1"]

        assert project.get_members() == ["m1"]
        project._project_members_api.get_members.assert_called_once()

    def test_add_member_delegates_to_members_api(self, mocker):
        project = Project(project_name="my_project")
        project._project_members_api = mocker.MagicMock()
        project._project_members_api.add_member.return_value = "member"

        result = project.add_member("alice@example.com", "Data scientist")

        assert result == "member"
        project._project_members_api.add_member.assert_called_once_with(
            "alice@example.com", "Data scientist"
        )

    def test_remove_member_delegates_to_members_api(self, mocker):
        project = Project(project_name="my_project")
        project._project_members_api = mocker.MagicMock()

        project.remove_member("alice@example.com", delete_home_dir=True)

        project._project_members_api.remove_member.assert_called_once_with(
            "alice@example.com", delete_home_dir=True, new_file_owner=None
        )

    def test_remove_member_passes_the_chosen_file_owner_through(self, mocker):
        project = Project(project_name="my_project")
        project._project_members_api = mocker.MagicMock()

        project.remove_member("alice@example.com", new_file_owner="carol@example.com")

        project._project_members_api.remove_member.assert_called_once_with(
            "alice@example.com",
            delete_home_dir=False,
            new_file_owner="carol@example.com",
        )

    def test_transfer_ownership_delegates_and_updates_the_owner(self, mocker):
        project = Project(project_name="my_project", owner="alice@example.com")
        project._project_members_api = mocker.MagicMock()

        project.transfer_ownership("carol@example.com")

        project._project_members_api.transfer_ownership.assert_called_once_with(
            "carol@example.com"
        )
        assert project.owner == "carol@example.com"

    def test_transfer_ownership_keeps_the_owner_when_the_request_fails(self, mocker):
        project = Project(project_name="my_project", owner="alice@example.com")
        project._project_members_api = mocker.MagicMock()
        project._project_members_api.transfer_ownership.side_effect = RuntimeError(
            "refused"
        )

        with pytest.raises(RuntimeError):
            project.transfer_ownership("carol@example.com")

        assert project.owner == "alice@example.com"

    def test_transfer_ownership_names_the_new_owner_when_only_a_follow_up_failed(
        self, mocker
    ):
        project = Project(project_name="my_project", owner="alice@example.com")
        project._project_members_api = mocker.MagicMock()
        response = mocker.MagicMock()
        response.json.return_value = {"errorCode": 150127, "errorMsg": "incomplete"}
        project._project_members_api.transfer_ownership.side_effect = RestAPIError(
            "url", response
        )

        with pytest.raises(RestAPIError):
            project.transfer_ownership("carol@example.com")

        assert project.owner == "carol@example.com"

    def test_get_members_api_returns_the_members_api(self, mocker):
        project = Project(project_name="my_project")

        assert project.get_members_api() is project._project_members_api

    # Regression: the backend serializes this field as "namespace" (ProjectDTO),
    # and from_response_json splats the decamelized payload straight into
    # __init__, so a parameter under any other name is swallowed by **kwargs and
    # the property silently reads None.
    def test_project_namespace_deserialized_from_response(self):
        project = Project.from_response_json(
            {"projectName": "my_project", "namespace": "my-project-ns"}
        )

        assert project.project_namespace == "my-project-ns"

    def test_str_shows_the_project_as_json(self):
        project = Project.from_response_json(
            {
                "projectId": 119,
                "projectName": "my_project",
                "owner": "alice",
                "description": "Fraud models",
                "created": "2026-12-17T10:00:00.000Z",
            }
        )

        assert json.loads(str(project)) == {
            "projectId": 119,
            "projectName": "my_project",
            "owner": "alice",
            "description": "Fraud models",
            "created": "2026-12-17T10:00:00.000Z",
        }
