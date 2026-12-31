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
import os
from unittest.mock import MagicMock

import pytest
from hopsworks_common.client.exceptions import DatasetException, RestAPIError
from hopsworks_common.core.dataset_api import Chunk, DatasetApi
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


class TestDatasetApiExists:
    @pytest.mark.parametrize("status_code", [400, 404])
    def test_a_missing_path_does_not_exist(self, mocker, status_code):
        mocker.patch.object(
            DatasetApi,
            "_get",
            side_effect=_make_rest_api_error(110011, status_code=status_code),
        )

        assert DatasetApi().exists("Models") is False

    @pytest.mark.parametrize("status_code", [401, 403, 500])
    def test_a_refused_or_failed_check_keeps_the_server_error(
        self, mocker, status_code
    ):
        mocker.patch.object(
            DatasetApi,
            "_get",
            side_effect=_make_rest_api_error(320004, status_code=status_code),
        )

        with pytest.raises(RestAPIError) as error:
            DatasetApi().exists("Models")

        assert error.value.response.status_code == status_code

    @pytest.mark.parametrize("operation", ["copy", "move"])
    def test_a_write_goes_ahead_when_the_key_cannot_read_the_destination(
        self, mocker, operation
    ):
        # A key with the DATASET_CREATE scope but not DATASET_VIEW is refused the check, not the write.
        mocker.patch.object(
            DatasetApi, "_get", side_effect=_make_rest_api_error(320004, 403)
        )
        client_instance = MagicMock()
        mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance",
            return_value=client_instance,
        )

        getattr(DatasetApi(), operation)("Resources/a.csv", "Resources/b.csv")

        assert client_instance._send_request.call_args.args[0] == "POST"

    def test_a_write_stops_when_the_destination_check_fails(self, mocker):
        mocker.patch.object(
            DatasetApi, "_get", side_effect=_make_rest_api_error(0, 500)
        )
        client_instance = MagicMock()
        mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance",
            return_value=client_instance,
        )

        with pytest.raises(RestAPIError):
            DatasetApi().copy("Resources/a.csv", "Resources/b.csv")

        client_instance._send_request.assert_not_called()


class TestDatasetApiChmod:
    def test_chmod_sends_the_permission(self, mocker):
        client_instance = MagicMock()
        client_instance._project_id = 119
        mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance",
            return_value=client_instance,
        )

        DatasetApi().chmod("Resources/my_dir", "READ_ONLY")

        call = client_instance._send_request.call_args
        assert call.args[0] == "PUT"
        assert call.kwargs["query_params"] == {
            "action": "PERMISSION",
            "permissions": "READ_ONLY",
        }

    def test_chmod_accepts_a_lowercase_permission(self, mocker):
        client_instance = MagicMock()
        client_instance._project_id = 119
        mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance",
            return_value=client_instance,
        )

        DatasetApi().chmod("Resources/my_dir", "editable")

        assert (
            client_instance._send_request.call_args.kwargs["query_params"][
                "permissions"
            ]
            == "editable"
        )

    def test_chmod_refuses_a_posix_mode(self, mocker):
        client_instance = MagicMock()
        mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance",
            return_value=client_instance,
        )

        with pytest.raises(ValueError, match="EDITABLE, READ_ONLY, EDITABLE_BY_OWNERS"):
            DatasetApi().chmod("Resources/my_dir", "u+x")

        client_instance._send_request.assert_not_called()


class TestDatasetApiDownload:
    @pytest.fixture
    def client(self, mocker):
        client = mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance"
        ).return_value
        response = client._send_request.return_value
        response.__enter__.return_value = response
        response.iter_content.return_value = [b"new"]
        return client

    @pytest.fixture
    def destination(self, tmp_path):
        """A local directory with a file, and a subdirectory named as the remote one."""
        (tmp_path / "Resources").mkdir()
        (tmp_path / "Resources" / "nested.txt").write_bytes(b"old")
        (tmp_path / "a.csv").write_bytes(b"old")
        return tmp_path

    @pytest.fixture
    def mounted_as(self, mocker, destination):
        """Lists the filesystem of the destination in the mounts file as one of the given type, or not at all."""
        if not hasattr(os, "major"):
            pytest.skip("Windows has no HopsFS mount and no device numbers")

        def mount(filesystem_type):
            mounts = ["22 1 0:0 / / rw - overlay overlay rw"]
            if filesystem_type:
                device = destination.stat().st_dev
                device_number = f"{os.major(device)}:{os.minor(device)}"
                mounts.append(
                    f"54 22 {device_number} / /hopsfs rw - {filesystem_type} source rw"
                )
            mounts_file = destination.parent / "mountinfo"
            mounts_file.write_text("\n".join(mounts))
            mocker.patch(
                "hopsworks_common.core.dataset_api.MOUNTS_FILE", str(mounts_file)
            )

        return mount

    @staticmethod
    def _file_metadata(name="a.csv", directory_id=1):
        return {
            "attributes": {
                "dir": False,
                "size": 3,
                "path": f"/Projects/demo/Models/{name}",
                "parentId": directory_id,
            }
        }

    @staticmethod
    def _files(directory):
        return {
            file.relative_to(directory).as_posix(): file.read_bytes()
            for file in directory.rglob("*")
            if file.is_file()
        }

    @pytest.mark.parametrize("overwrite", [True, False])
    @pytest.mark.parametrize("in_working_directory", [True, False])
    @pytest.mark.parametrize(
        "path, metadata",
        [
            ("Resources", {"datasetType": "DATASET"}),
            ("Resources/", {"datasetType": "DATASET"}),
            ("Models/Resources", {"attributes": {"dir": True, "size": 0}}),
            ("Models/Resources/", {"attributes": {"dir": True, "size": 0}}),
        ],
    )
    def test_a_directory_is_refused_and_removes_nothing(
        self,
        mocker,
        monkeypatch,
        client,
        destination,
        path,
        metadata,
        in_working_directory,
        overwrite,
    ):
        mocker.patch.object(DatasetApi, "_get", return_value=metadata)
        monkeypatch.chdir(destination)
        before = self._files(destination)

        with pytest.raises(DatasetException, match=f"{path} is a directory"):
            DatasetApi().download(
                path,
                None if in_working_directory else str(destination),
                overwrite=overwrite,
            )

        assert self._files(destination) == before
        client._send_request.assert_not_called()

    # A file path with a trailing slash has no name of its own, so it resolves to the destination itself.
    @pytest.mark.parametrize("path", ["Models/Resources", "Models/a.csv/"])
    def test_a_file_does_not_replace_a_local_directory(
        self, mocker, client, destination, path
    ):
        mocker.patch.object(DatasetApi, "_get", return_value=self._file_metadata())
        before = self._files(destination)

        with pytest.raises(IsADirectoryError):
            DatasetApi().download(path, str(destination), overwrite=True)

        assert self._files(destination) == before

    def test_a_failed_metadata_lookup_keeps_the_local_file(
        self, mocker, client, destination
    ):
        mocker.patch.object(
            DatasetApi, "_get", side_effect=_make_rest_api_error(110011, 404)
        )
        before = self._files(destination)

        with pytest.raises(RestAPIError):
            DatasetApi().download("Models/a.csv", str(destination), overwrite=True)

        assert self._files(destination) == before

    def test_the_local_file_is_removed_before_the_download_starts(
        self, mocker, client, destination
    ):
        mocker.patch.object(DatasetApi, "_get", return_value=self._file_metadata())
        local_file = destination / "a.csv"
        existed = []
        response = client._send_request.return_value

        def send_request(*args, **kwargs):
            existed.append(local_file.exists())
            return response

        client._send_request.side_effect = send_request

        DatasetApi().download("Models/a.csv", str(destination), overwrite=True)

        assert existed == [False]

    def test_a_file_on_a_hopsfs_mount_is_not_downloaded_onto_itself(
        self, mocker, client, destination, mounted_as
    ):
        mounted_as("fuse.hopsfs")
        metadata = self._file_metadata(directory_id=destination.stat().st_ino)
        mocker.patch.object(DatasetApi, "_get", return_value=metadata)
        before = self._files(destination)

        downloaded = DatasetApi().download(
            "Models/a.csv", str(destination), overwrite=True
        )

        assert downloaded == str(destination / "a.csv")
        assert self._files(destination) == before
        client._send_request.assert_not_called()

    @pytest.mark.parametrize(
        "name, in_same_directory", [("a.csv", False), ("b.csv", True)]
    )
    def test_another_file_on_a_hopsfs_mount_is_replaced(
        self, mocker, client, destination, mounted_as, name, in_same_directory
    ):
        mounted_as("fuse.hopsfs")
        directory = destination if in_same_directory else destination / "Resources"
        metadata = self._file_metadata(name, directory.stat().st_ino)
        mocker.patch.object(DatasetApi, "_get", return_value=metadata)
        before = self._files(destination)

        DatasetApi().download(
            f"Models/{name}", str(destination / "a.csv"), overwrite=True
        )

        assert self._files(destination) == {**before, "a.csv": b"new"}

    @pytest.mark.parametrize("filesystem_type", ["ext4", "fuse.hopsfs-other", None])
    def test_an_inode_number_that_matches_off_a_hopsfs_mount_is_a_coincidence(
        self, mocker, client, destination, mounted_as, filesystem_type
    ):
        mounted_as(filesystem_type)
        metadata = self._file_metadata(directory_id=destination.stat().st_ino)
        mocker.patch.object(DatasetApi, "_get", return_value=metadata)
        before = self._files(destination)

        DatasetApi().download("Models/a.csv", str(destination), overwrite=True)

        assert self._files(destination) == {**before, "a.csv": b"new"}

    def test_a_system_without_a_list_of_mounts_has_no_hopsfs_mount(
        self, mocker, client, destination
    ):
        mocker.patch(
            "hopsworks_common.core.dataset_api.MOUNTS_FILE", str(destination / "none")
        )
        metadata = self._file_metadata(directory_id=destination.stat().st_ino)
        mocker.patch.object(DatasetApi, "_get", return_value=metadata)
        before = self._files(destination)

        DatasetApi().download("Models/a.csv", str(destination), overwrite=True)

        assert self._files(destination) == {**before, "a.csv": b"new"}

    @pytest.mark.parametrize("missing", ["path", "parentId"])
    def test_metadata_without_what_identifies_the_file_keeps_the_local_file(
        self, mocker, client, destination, missing
    ):
        metadata = self._file_metadata()
        del metadata["attributes"][missing]
        mocker.patch.object(DatasetApi, "_get", return_value=metadata)
        before = self._files(destination)

        with pytest.raises(KeyError, match=missing):
            DatasetApi().download("Models/a.csv", str(destination), overwrite=True)

        assert self._files(destination) == before

    def test_an_existing_file_is_replaced_only_with_overwrite(
        self, mocker, client, destination
    ):
        mocker.patch.object(DatasetApi, "_get", return_value=self._file_metadata())
        before = self._files(destination)

        with pytest.raises(OSError, match="set overwrite=True"):
            DatasetApi().download("Models/a.csv", str(destination))
        assert self._files(destination) == before

        downloaded = DatasetApi().download(
            "Models/a.csv", str(destination), overwrite=True
        )
        assert downloaded == str(destination / "a.csv")
        assert self._files(destination) == {**before, "a.csv": b"new"}


class _FakeDatasets:
    """Stands in for the client: holds files by path, and answers the requests `refuses` picks with `error`."""

    _project_id = 1

    def __init__(
        self,
        files,
        refuses=lambda action, path, destination: False,
        error=None,
    ):
        self.files = dict(files)
        self._refuses = refuses
        self._error = error or _make_rest_api_error(110050, status_code=403)

    def _send_request(self, method, path_params, query_params=None, headers=None):
        path = path_params[-1]
        query_params = query_params or {}
        action = query_params.get("action", method)
        destination = query_params.get("destination_path")
        if self._refuses(action, path, destination):
            raise self._error
        if path not in self.files:
            raise _make_rest_api_error(110008, status_code=404)
        if destination is not None:
            self.files[destination] = self.files[path]
        if action in ("move", "DELETE"):
            del self.files[path]
        return {}


@pytest.mark.parametrize("action", ["copy", "move"])
class TestDatasetApiOverwrite:
    SOURCE = "Resources/new.csv"
    DESTINATION = "Resources/reports/report.csv"
    FILES = {SOURCE: "new", DESTINATION: "old"}

    def _overwrite(self, mocker, datasets, action):
        mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance",
            return_value=datasets,
        )
        getattr(DatasetApi(), action)(self.SOURCE, self.DESTINATION, overwrite=True)

    def test_the_destination_is_replaced(self, mocker, action):
        datasets = _FakeDatasets(self.FILES)

        self._overwrite(mocker, datasets, action)

        expected = {self.DESTINATION: "new"}
        if action == "copy":
            expected[self.SOURCE] = "new"
        assert datasets.files == expected

    def test_a_refusal_leaves_the_destination(self, mocker, action):
        datasets = _FakeDatasets(
            self.FILES,
            refuses=lambda requested, path, _: (
                requested == action and path == self.SOURCE
            ),
        )

        with pytest.raises(RestAPIError) as refused:
            self._overwrite(mocker, datasets, action)

        assert refused.value.response.status_code == 403
        assert datasets.files == self.FILES

    def test_a_source_that_does_not_exist_leaves_the_destination(self, mocker, action):
        datasets = _FakeDatasets({self.DESTINATION: "old"})

        with pytest.raises(RestAPIError):
            self._overwrite(mocker, datasets, action)

        assert datasets.files == {self.DESTINATION: "old"}

    @pytest.mark.parametrize("status_code", [403, 500])
    def test_a_destination_that_cannot_be_removed_leaves_both(
        self, mocker, action, status_code
    ):
        datasets = _FakeDatasets(
            self.FILES,
            refuses=lambda requested, path, _: (
                requested == "DELETE" and path == self.DESTINATION
            ),
            error=_make_rest_api_error(110050, status_code=status_code),
        )

        with pytest.raises(RestAPIError):
            self._overwrite(mocker, datasets, action)

        assert datasets.files == self.FILES

    def test_a_replacement_that_cannot_be_taken_away_is_named(self, mocker, action):
        datasets = _FakeDatasets(
            self.FILES,
            refuses=lambda requested, _, destination: (
                requested == "DELETE" or destination == self.SOURCE
            ),
        )

        with pytest.raises(DatasetException) as failed:
            self._overwrite(mocker, datasets, action)

        [replacement] = set(datasets.files) - set(self.FILES)
        assert replacement in str(failed.value)
        assert failed.value.__cause__.response.status_code == 403

    @pytest.mark.parametrize("unanswered", [SOURCE, DESTINATION])
    @pytest.mark.parametrize(
        "error",
        [
            ConnectionError("connection lost"),
            _make_rest_api_error(None, status_code=502),
            _make_rest_api_error(None, status_code=504),
        ],
        ids=["no answer", "502", "504"],
    )
    def test_a_request_without_an_answer_is_not_undone(
        self, mocker, action, error, unanswered
    ):
        datasets = _FakeDatasets(
            self.FILES,
            refuses=lambda requested, path, _: (
                requested != "GET" and path == unanswered
            ),
            error=error,
        )
        sent = mocker.spy(datasets, "_send_request")

        with pytest.raises(
            DatasetException, match="Resources/reports/[0-9a-f]{32}"
        ) as failed:
            self._overwrite(mocker, datasets, action)

        assert failed.value.__cause__ is error
        last_path = sent.call_args.args[1][-1]
        assert last_path == unanswered

    def test_a_replacement_that_cannot_be_renamed_is_named(self, mocker, action):
        datasets = _FakeDatasets(
            self.FILES,
            refuses=lambda _, __, destination: destination == self.DESTINATION,
        )

        with pytest.raises(DatasetException) as failed:
            self._overwrite(mocker, datasets, action)

        [replacement] = set(datasets.files) - {self.SOURCE}
        assert datasets.files[replacement] == "new"
        assert replacement in str(failed.value)

    def test_the_replacement_is_stored_beside_the_destination(self, mocker, action):
        transfer = mocker.patch.object(DatasetApi, "_transfer")
        mocker.patch.object(DatasetApi, "remove")

        DatasetApi()._replace(action, self.SOURCE, "Resources/reports/")

        folder, name = transfer.call_args_list[0].args[2].split("/")
        assert folder == "Resources"
        assert "reports" not in name

    def test_a_top_level_dataset_is_not_overwritten(self, mocker, action):
        datasets = _FakeDatasets(self.FILES)
        mocker.patch.object(DatasetApi, "_get", return_value={"datasetType": "DATASET"})

        with pytest.raises(DatasetException, match="top-level dataset"):
            self._overwrite(mocker, datasets, action)

        assert datasets.files == self.FILES

    def test_without_overwrite_an_existing_destination_is_refused(self, mocker, action):
        datasets = _FakeDatasets(self.FILES)
        mocker.patch(
            "hopsworks_common.core.dataset_api.client._get_instance",
            return_value=datasets,
        )

        with pytest.raises(DatasetException, match="set overwrite=True"):
            getattr(DatasetApi(), action)(self.SOURCE, self.DESTINATION)

        assert datasets.files == self.FILES
