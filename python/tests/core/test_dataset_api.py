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
from unittest.mock import MagicMock

import pytest
import requests
from hopsworks_common.client.exceptions import DatasetException, RestAPIError
from hopsworks_common.core.dataset_api import Chunk, DatasetApi, _UploadAnswer
from hopsworks_common.user import User


def _make_rest_api_error(error_code: int, status_code: int = 500) -> RestAPIError:
    """Build a RestAPIError with the given backend error code and HTTP status."""
    mock_response = MagicMock()
    mock_response.status_code = status_code
    mock_response.reason = "Internal Server Error"
    mock_response.content = b"{}"
    mock_response.json.return_value = {
        "errorCode": error_code,
        "errorMsg": "some error",
        "usrMsg": "some user message",
    }
    return RestAPIError("http://localhost/upload", mock_response)


class TestDatasetApiUploadChunk:
    def test_disk_space_error_raises_dataset_exception(self, mocker):
        # Arrange
        api = DatasetApi()
        error = _make_rest_api_error(DatasetApi.DATASET_ERROR_CODE_UPLOAD_DISK_SPACE)
        mocker.patch.object(api, "_upload_request", side_effect=error)
        chunk = Chunk(b"data", 1, "pending")

        # Act & Assert
        with pytest.raises(DatasetException) as exc_info:
            api._upload_chunk({}, "/test/path", "file.txt", chunk, None, 0, 1)

        assert "storage is full" in str(exc_info.value).lower()
        assert chunk.status == "failed"

    def test_disk_space_error_is_not_retried(self, mocker):
        # Disk-space is a permanent error (HTTP 500) — _upload_request should be
        # called exactly once, with no retry attempts.
        api = DatasetApi()
        error = _make_rest_api_error(DatasetApi.DATASET_ERROR_CODE_UPLOAD_DISK_SPACE)
        mock_upload = mocker.patch.object(api, "_upload_request", side_effect=error)
        chunk = Chunk(b"data", 1, "pending")

        with pytest.raises(DatasetException):
            api._upload_chunk({}, "/test/path", "file.txt", chunk, None, 0, 1)

        assert mock_upload.call_count == 1

    def test_other_500_error_raises_rest_api_error(self, mocker):
        # A different 500 error (e.g. generic UPLOAD_ERROR = 110043) must still
        # propagate as RestAPIError so callers can inspect it.
        api = DatasetApi()
        error = _make_rest_api_error(110043)  # UPLOAD_ERROR
        mocker.patch.object(api, "_upload_request", side_effect=error)
        chunk = Chunk(b"data", 1, "pending")

        with pytest.raises(RestAPIError):
            api._upload_chunk({}, "/test/path", "file.txt", chunk, None, 0, 1)

        assert chunk.status == "failed"

    def test_transient_error_is_retried(self, mocker):
        # A non-permanent status (e.g. 503) with retries > 0 should retry
        # before eventually failing.
        api = DatasetApi()
        mock_response = MagicMock()
        mock_response.status_code = 503
        mock_response.reason = "Service Unavailable"
        mock_response.content = b"{}"
        mock_response.json.return_value = {"errorCode": 0, "errorMsg": "unavailable"}
        error = RestAPIError("http://localhost/upload", mock_response)

        mock_upload = mocker.patch.object(api, "_upload_request", side_effect=error)
        chunk = Chunk(b"data", 1, "pending")
        max_retries = 2

        with pytest.raises(RestAPIError):
            api._upload_chunk({}, "/test/path", "file.txt", chunk, None, max_retries, 0)

        # Initial attempt + max_retries retries
        assert mock_upload.call_count == max_retries + 1

    def test_dataset_error_code_upload_disk_space_constant(self):
        # Sanity-check the constant value matches the backend enum:
        # DatasetErrorCode range=110000, UPLOAD_DISK_SPACE_ERROR code=55
        assert DatasetApi.DATASET_ERROR_CODE_UPLOAD_DISK_SPACE == 110055

    def test_upload_not_allowed_error_names_the_policy(self, mocker):
        # Arrange
        api = DatasetApi()
        error = _make_rest_api_error(
            DatasetApi.DATASET_ERROR_CODE_UPLOAD_NOT_ALLOWED, status_code=403
        )
        mocker.patch.object(api, "_upload_request", side_effect=error)
        chunk = Chunk(b"data", 1, "pending")

        # Act & Assert
        with pytest.raises(DatasetException) as exc_info:
            api._upload_chunk({}, "/test/path", "file.txt", chunk, None, 0, 1)

        assert "not allowed on this cluster" in str(exc_info.value)

    def test_dataset_error_code_upload_not_allowed_constant(self):
        # DatasetErrorCode range=110000, UPLOAD_NOT_ALLOWED code=56
        assert DatasetApi.DATASET_ERROR_CODE_UPLOAD_NOT_ALLOWED == 110056

    def test_overwrite_does_not_remove_when_policy_forbids_upload(
        self, mocker, tmp_path
    ):
        # The whole point of the pre-flight check: a refusal must leave the destination intact.
        api = DatasetApi()
        local_file = tmp_path / "model.pkl"
        local_file.write_bytes(b"payload")

        mocker.patch.object(api, "exists", return_value=True)
        mocker.patch.object(api, "_get", return_value={})
        mock_remove = mocker.patch.object(api, "remove")
        mock_upload_file = mocker.patch.object(api, "_upload_file")
        mocker.patch.object(
            api,
            "_assert_upload_allowed",
            side_effect=DatasetException(
                "Uploading files is not allowed on this cluster"
            ),
        )

        with pytest.raises(DatasetException):
            api.upload(str(local_file), "Resources", overwrite=True)

        mock_remove.assert_not_called()
        mock_upload_file.assert_not_called()

    def test_overwrite_removes_then_uploads_when_policy_allows(self, mocker, tmp_path):
        api = DatasetApi()
        local_file = tmp_path / "model.pkl"
        local_file.write_bytes(b"payload")

        mocker.patch.object(api, "exists", return_value=True)
        mocker.patch.object(api, "_get", return_value={})
        mock_remove = mocker.patch.object(api, "remove")
        mock_upload_file = mocker.patch.object(api, "_upload_file")
        mocker.patch.object(api, "_assert_upload_allowed")

        api.upload(str(local_file), "Resources", overwrite=True)

        mock_remove.assert_called_once()
        mock_upload_file.assert_called_once()

    @pytest.mark.parametrize("policy", ["disabled", "DISABLED", "  Disabled  "])
    def test_assert_upload_allowed_blocks_everyone_when_disabled(self, mocker, policy):
        api = DatasetApi()
        mocker.patch(
            "hopsworks_common.core.variable_api.VariableApi._get_upload_policy",
            return_value=policy,
        )
        mock_profile = mocker.patch(
            "hopsworks_common.core.users_api.UsersApi._get_current_user"
        )

        with pytest.raises(DatasetException) as exc_info:
            api._assert_upload_allowed("Resources")

        assert "left unchanged" in str(exc_info.value)
        # `disabled` applies to everyone, so the caller's role is irrelevant and must not be read.
        mock_profile.assert_not_called()

    def test_assert_upload_allowed_permits_admin_under_admins_only(self, mocker):
        api = DatasetApi()
        mocker.patch(
            "hopsworks_common.core.variable_api.VariableApi._get_upload_policy",
            return_value="admins_only",
        )
        mock_profile = mocker.patch(
            "hopsworks_common.core.users_api.UsersApi._get_current_user",
            return_value=User(roles=["HOPS_ADMIN"]),
        )

        api._assert_upload_allowed("Resources")

        # The branch this covers is the role check, so the profile has to have been read.
        mock_profile.assert_called_once()

    def test_assert_upload_allowed_blocks_non_admin_under_admins_only(self, mocker):
        api = DatasetApi()
        mocker.patch(
            "hopsworks_common.core.variable_api.VariableApi._get_upload_policy",
            return_value="admins_only",
        )
        mocker.patch(
            "hopsworks_common.core.users_api.UsersApi._get_current_user",
            return_value=User(roles=["HOPS_USER"]),
        )

        with pytest.raises(DatasetException) as exc_info:
            api._assert_upload_allowed("Resources")

        assert "administrators" in str(exc_info.value)

    def test_assert_upload_allowed_refuses_when_the_policy_is_unreadable(self, mocker):
        # A row whose visibility is ADMIN answers 403 to everyone else, and treating that as
        # "no policy" would delete the file for exactly the caller the policy blocks.
        api = DatasetApi()
        mocker.patch(
            "hopsworks_common.core.variable_api.VariableApi._get_upload_policy",
            side_effect=_make_rest_api_error(160014, status_code=403),
        )

        with pytest.raises(DatasetException) as exc_info:
            api._assert_upload_allowed("Resources/model.pkl")

        assert "could not be established" in str(exc_info.value)
        assert "Resources/model.pkl" in str(exc_info.value)
        assert "USER, PROJECT or FEATURESTORE" in str(exc_info.value)

    def test_unreadable_policy_refusal_omits_the_scope_hint_for_a_server_error(
        self, mocker
    ):
        # A 500 or an expired token says nothing about API key scopes.
        api = DatasetApi()
        mocker.patch(
            "hopsworks_common.core.variable_api.VariableApi._get_upload_policy",
            side_effect=_make_rest_api_error(120000, status_code=500),
        )

        with pytest.raises(DatasetException) as exc_info:
            api._assert_upload_allowed("Resources/model.pkl")

        assert "could not be established" in str(exc_info.value)
        assert "scope" not in str(exc_info.value)

    def test_assert_upload_allowed_refuses_when_role_is_unreadable(self, mocker):
        # Refusing costs the caller an overwrite; guessing costs them the file.
        api = DatasetApi()
        mocker.patch(
            "hopsworks_common.core.variable_api.VariableApi._get_upload_policy",
            return_value="admins_only",
        )
        mocker.patch(
            "hopsworks_common.core.users_api.UsersApi._get_current_user",
            side_effect=_make_rest_api_error(160002, status_code=403),
        )

        with pytest.raises(DatasetException) as exc_info:
            api._assert_upload_allowed("Resources/model.pkl")

        assert "could not be established" in str(exc_info.value)
        assert "Resources/model.pkl" in str(exc_info.value)

    @pytest.mark.parametrize("policy", ["enabled", "", None, "disabeld"])
    def test_assert_upload_allowed_permits_when_not_restricted(self, mocker, policy):
        # An unrecognised value permits the upload, matching the backend's tolerant parsing.
        api = DatasetApi()
        mocker.patch(
            "hopsworks_common.core.variable_api.VariableApi._get_upload_policy",
            return_value=policy,
        )
        mock_profile = mocker.patch(
            "hopsworks_common.core.users_api.UsersApi._get_current_user"
        )

        api._assert_upload_allowed("Resources")

        mock_profile.assert_not_called()


class TestDatasetApiTags:
    def _patch_client(self, mocker, send_request_return) -> MagicMock:
        client_instance = MagicMock()
        client_instance._project_id = 1
        client_instance._send_request.return_value = send_request_return
        mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance",
            return_value=client_instance,
        )
        return client_instance

    @pytest.mark.parametrize("value", [{"a": 1}, 7, ["x"], True, "plain string"])
    def test_get_tags_does_not_double_decode(self, mocker, value):
        # Arrange
        api = DatasetApi()
        response = {
            "count": 1,
            "items": [{"name": "meta", "value": json.dumps(value)}],
        }
        self._patch_client(mocker, response)

        # Act
        result = api.get_tags("/Projects/p/Resources/file")

        # Assert
        assert result == {"meta": value}


class TestDatasetApiShare:
    def _patch_client(self, mocker) -> MagicMock:
        client_instance = MagicMock()
        client_instance._project_id = 119
        client_instance._project_name = "my_project"
        mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance",
            return_value=client_instance,
        )
        return client_instance

    def test_share_sends_post_with_action_share(self, mocker):
        api = DatasetApi()
        client_instance = self._patch_client(mocker)

        api.share("Resources/my_dir", "other_project")

        call = client_instance._send_request.call_args_list[0]
        assert call.args[0] == "POST"
        assert call.args[1] == ["project", 119, "dataset", "Resources/my_dir"]
        assert call.kwargs["query_params"] == {
            "action": "SHARE",
            "target_project": "other_project",
            "permission": "READ_ONLY",
        }

    def test_unshare_sends_delete_with_action_unshare(self, mocker):
        api = DatasetApi()
        client_instance = self._patch_client(mocker)

        api.unshare("Resources/my_dir", "other_project")

        call = client_instance._send_request.call_args_list[0]
        assert call.args[0] == "DELETE"
        assert call.args[1] == ["project", 119, "dataset", "Resources/my_dir"]
        assert call.kwargs["query_params"] == {
            "action": "UNSHARE",
            "target_project": "other_project",
        }

    def test_unshare_403_raises_permission_error(self, mocker):
        api = DatasetApi()
        client_instance = self._patch_client(mocker)
        response = MagicMock()
        response.status_code = 403
        client_instance._send_request.side_effect = RestAPIError("url", response)

        with pytest.raises(PermissionError, match="Data Owner"):
            api.unshare("Resources/my_dir", "other_project")

    def test_unshare_empty_target_project_raises_value_error(self, mocker):
        api = DatasetApi()
        client_instance = self._patch_client(mocker)

        with pytest.raises(ValueError, match="target_project"):
            api.unshare("Resources/my_dir", "")

        client_instance._send_request.assert_not_called()


class TestDatasetApiMkdir:
    def _patch_client(self, mocker, send_request_return) -> MagicMock:
        client_instance = MagicMock()
        client_instance._project_id = 119
        client_instance._project_name = "my_project"
        client_instance._send_request.return_value = send_request_return
        mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance",
            return_value=client_instance,
        )
        return client_instance

    def test_mkdir_subdirectory_returns_path_from_response(self, mocker):
        api = DatasetApi()
        self._patch_client(
            mocker,
            {
                "name": "my_dir",
                "attributes": {"path": "/Projects/my_project/Resources/my_dir"},
            },
        )

        assert api.mkdir("Resources/my_dir") == "/Projects/my_project/Resources/my_dir"

    def test_mkdir_top_level_dataset_without_path_in_response(self, mocker):
        # The backend answers a top-level dataset create with a dataset DTO whose attributes are empty.
        api = DatasetApi()
        client_instance = self._patch_client(
            mocker, {"name": "my_dataset", "datasetType": "DATASET", "attributes": {}}
        )

        assert api.mkdir("my_dataset") == "/Projects/my_project/my_dataset"
        call = client_instance._send_request.call_args_list[0]
        assert call.args[0] == "POST"
        assert call.args[1] == ["project", 119, "dataset", "my_dataset"]
        assert call.kwargs["query_params"]["action"] == "create"


class TestDatasetApiList:
    @pytest.fixture
    def send_request(self, mocker):
        client = mocker.patch("hopsworks_common.client._get_instance").return_value
        client._project_id, client._project_name = 119, "demo"
        return client._send_request

    def test_the_project_root_lists_its_datasets(self, send_request):
        send_request.return_value = {
            "count": 1,
            "items": [
                {
                    "id": 7,
                    "name": "Resources",
                    "datasetType": "DATASET",
                    "attributes": {"path": "/Projects/demo/Resources"},
                }
            ],
        }
        api = DatasetApi()
        assert api.list("/") == ["/Resources"]
        assert [entry.name for entry in api._list_entries("/")] == ["Resources"]
        assert send_request.call_args.args[1] == [
            "project",
            119,
            "dataset",
            "",
        ]

    def test_a_directory_lists_its_inodes_with_their_sizes(self, send_request):
        send_request.return_value = {
            "count": 2,
            "items": [
                {
                    "type": "inodeDTO",
                    "attributes": {
                        "name": "sub",
                        "path": "/Projects/demo/Resources/sub",
                        "dir": True,
                        "size": 0,
                    },
                },
                {
                    "type": "inodeDTO",
                    "attributes": {
                        "name": "a.csv",
                        "path": "/Projects/demo/Resources/a.csv",
                        "dir": False,
                        "size": 12,
                    },
                },
            ],
        }
        api = DatasetApi()
        assert api.list("Resources/", offset=5, limit=2) == [
            "/Resources/sub",
            "/Resources/a.csv",
        ]
        entries = api._list_entries("Resources")
        assert [(e.name, e.dir, e._size) for e in entries] == [
            ("sub", True, 0),
            ("a.csv", False, 12),
        ]
        path_params, query_params = send_request.call_args_list[0].args[1:3]
        assert path_params[-1] == "Resources"
        assert (query_params["offset"], query_params["limit"]) == (5, 2)

    def test_a_hopsworks_path_stays_posix_on_windows(self, mocker):
        import ntpath

        mocker.patch("hopsworks_common.core.dataset_api.client._get_instance")
        mocker.patch("hopsworks_common.core.dataset_api.os.path", ntpath)
        listed = mocker.patch.object(
            DatasetApi, "_list_dataset_path", return_value=(0, [])
        )

        DatasetApi().list("Resources/ontology/sales/graph")

        assert listed.call_args.args[0] == "Resources/ontology/sales/graph"


def _response(status_code: int, message: str = "") -> MagicMock:
    response = MagicMock()
    response.status_code = status_code
    response.json.return_value = {"successMessage": message}
    return response


class TestDatasetApiUploadCompletion:
    def test_a_refused_chunk_is_not_sent_again(self, mocker):
        api = DatasetApi()
        refused = _make_rest_api_error(110042, 400)
        upload = mocker.patch.object(api, "_upload_request", side_effect=refused)

        with pytest.raises(RestAPIError):
            api._upload_chunk(
                {}, "Resources", "f.bin", Chunk(b"data", 1, "pending"), None, 3, 0
            )

        assert upload.call_count == 1

    def test_each_upload_has_its_own_flow_identifier(self):
        api = DatasetApi()

        first = api._get_flow_base_params("f.bin", 1, 10, 10)
        second = api._get_flow_base_params("f.bin", 1, 10, 10)

        assert first["flowIdentifier"] != second["flowIdentifier"]
        assert first["flowIdentifier"].startswith("10_f.bin_")

    def test_an_empty_file_is_sent_as_one_chunk(self):
        params = DatasetApi()._get_flow_base_params("empty", 0, 0, 10)

        assert params["flowTotalChunks"] == 1

    @pytest.mark.parametrize(
        "status,message,answer",
        [
            (200, "Uploading...", _UploadAnswer.STORED),
            (
                201,
                "Successfuly uploaded file to /Projects/p/Resources",
                _UploadAnswer.COMPLETE,
            ),
            (202, "Assembling the uploaded file.", _UploadAnswer.ASSEMBLING),
            # A server from before 201 said so only in its message.
            (
                200,
                "Successfuly uploaded file to /Projects/p/Resources",
                _UploadAnswer.COMPLETE,
            ),
        ],
    )
    def test_upload_request_tells_whether_the_chunk_completed_the_file(
        self, mocker, status, message, answer
    ):
        client = mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance"
        ).return_value
        client._send_request.return_value = _response(status, message)

        assert DatasetApi()._upload_request({}, "Resources", "f.bin", b"data") == answer

    @pytest.mark.parametrize(
        "answers,waits",
        [
            (
                [_UploadAnswer.STORED, _UploadAnswer.STORED, _UploadAnswer.ASSEMBLING],
                True,
            ),
            (
                [_UploadAnswer.STORED, _UploadAnswer.STORED, _UploadAnswer.COMPLETE],
                False,
            ),
        ],
    )
    def test_upload_waits_for_the_file_only_when_it_is_assembled_after_the_request(
        self, mocker, tmp_path, answers, waits
    ):
        api = DatasetApi()
        local_file = tmp_path / "f.bin"
        local_file.write_bytes(b"0123456789")
        mocker.patch.object(api, "_upload_request", side_effect=answers)
        wait = mocker.patch.object(api, "_wait_for_assembly")

        api._upload_file("f.bin", str(local_file), "Resources", 4, 3, 0, 0)

        assert wait.called == waits

    def test_an_upload_whose_chunks_never_completed_the_file_fails(
        self, mocker, tmp_path
    ):
        api = DatasetApi()
        local_file = tmp_path / "f.bin"
        local_file.write_bytes(b"0123456789")
        mocker.patch.object(api, "_upload_request", return_value=_UploadAnswer.STORED)

        with pytest.raises(DatasetException, match="did not complete on the server"):
            api._upload_file("f.bin", str(local_file), "Resources", 4, 3, 0, 0)

    def test_wait_for_assembly_polls_until_the_file_is_in_place(self, mocker):
        client = mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance"
        ).return_value
        client._send_request.side_effect = [
            _response(202),
            _response(202),
            _response(201),
        ]
        # The name in the module, so sleeps of other tests' threads are not counted.
        time = mocker.patch("hopsworks_common.core.dataset_api.time")

        assert DatasetApi()._wait_for_assembly(
            {"flowIdentifier": "id"}, "Resources", "f.bin"
        )
        assert client._send_request.call_count == 3
        assert time.sleep.call_count == 2
        method, path_params = client._send_request.call_args.args[:2]
        assert method == "GET"
        assert path_params[-2:] == ["upload", "Resources"]
        assert (
            client._send_request.call_args.kwargs["query_params"]["flowIdentifier"]
            == "id"
        )

    # 204: the server no longer knows the upload. 200: it holds the chunk, but not the file.
    @pytest.mark.parametrize("status_code", [204, 200])
    def test_wait_for_assembly_says_when_the_server_lost_the_upload(
        self, mocker, status_code
    ):
        client = mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance"
        ).return_value
        client._send_request.return_value = _response(status_code)

        assert not DatasetApi()._wait_for_assembly({}, "Resources", "f.bin")

    def test_an_upload_lost_while_it_was_assembled_fails(self, mocker, tmp_path):
        api = DatasetApi()
        local_file = tmp_path / "f.bin"
        local_file.write_bytes(b"0123")
        mocker.patch.object(
            api, "_upload_request", return_value=_UploadAnswer.ASSEMBLING
        )
        mocker.patch.object(api, "_wait_for_assembly", return_value=False)

        with pytest.raises(DatasetException, match="did not complete on the server"):
            api._upload_file("f.bin", str(local_file), "Resources", 4, 3, 0, 0)

    def test_wait_for_assembly_raises_the_reason_assembling_failed(self, mocker):
        client = mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance"
        ).return_value
        client._send_request.side_effect = _make_rest_api_error(110012, 400)

        with pytest.raises(RestAPIError):
            DatasetApi()._wait_for_assembly({}, "Resources", "f.bin")

        assert client._send_request.call_count == 1

    @pytest.mark.parametrize(
        "error_code, raised",
        [
            (DatasetApi.DATASET_ERROR_CODE_UPLOAD_DISK_SPACE, DatasetException),
            (110043, RestAPIError),
        ],
        ids=["storage_full", "other_error"],
    )
    def test_an_upload_whose_assembly_failed_raises_like_a_failed_chunk(
        self, mocker, tmp_path, error_code, raised
    ):
        api = DatasetApi()
        local_file = tmp_path / "f.bin"
        local_file.write_bytes(b"0123")
        client = mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance"
        ).return_value
        client._send_request.side_effect = _make_rest_api_error(error_code)
        mocker.patch.object(DatasetApi, "UPLOAD_ASSEMBLY_POLL_SECONDS", 0)
        mocker.patch.object(
            api, "_upload_request", return_value=_UploadAnswer.ASSEMBLING
        )

        with pytest.raises(raised):
            api._upload_file("f.bin", str(local_file), "Resources", 4, 3, 0, 0)

    def test_wait_for_assembly_tolerates_status_requests_that_fail_in_between(
        self, mocker
    ):
        client = mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance"
        ).return_value
        mocker.patch.object(DatasetApi, "UPLOAD_ASSEMBLY_POLL_SECONDS", 0)
        bad_gateway = _make_rest_api_error(None, 502)
        dropped = requests.exceptions.ConnectionError("Connection aborted.")
        # Five failures, but never more than three in a row.
        client._send_request.side_effect = [
            bad_gateway,
            dropped,
            bad_gateway,
            _response(202),
            dropped,
            bad_gateway,
            _response(201),
        ]

        assert DatasetApi()._wait_for_assembly({}, "Resources", "f.bin")

    @pytest.mark.parametrize(
        "last_error",
        [
            _make_rest_api_error(110043, 500),
            requests.exceptions.ConnectionError("Connection refused"),
        ],
    )
    def test_wait_for_assembly_raises_the_last_reason_when_the_status_keeps_failing(
        self, mocker, last_error
    ):
        client = mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance"
        ).return_value
        mocker.patch.object(DatasetApi, "UPLOAD_ASSEMBLY_POLL_SECONDS", 0)
        bad_gateway = _make_rest_api_error(None, 502)
        client._send_request.side_effect = [
            bad_gateway,
            bad_gateway,
            bad_gateway,
            last_error,
        ]

        with pytest.raises(type(last_error)) as raised:
            DatasetApi()._wait_for_assembly({}, "Resources", "f.bin")

        assert raised.value is last_error

    def test_upload_feature_group_waits_for_the_file_like_upload(self, mocker):
        api = DatasetApi()
        mocker.patch(
            "hopsworks_common.core.dataset_api.util._feature_group_name",
            return_value="fg_1",
        )
        mocker.patch.object(
            api, "_upload_request", return_value=_UploadAnswer.ASSEMBLING
        )
        wait = mocker.patch.object(api, "_wait_for_assembly")
        dataframe = MagicMock()
        dataframe.to_parquet.return_value = b"parquet"

        api.upload_feature_group(MagicMock(), "Resources", dataframe)

        params = wait.call_args.args[0]
        assert (params["flowFilename"], params["flowRelativePath"]) == ("fg_1", "fg_1")
        assert wait.call_args.args[1:] == ("Resources", "fg_1")
