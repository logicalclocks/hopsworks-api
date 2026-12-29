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
from hopsworks_common.client import external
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


def _real_client(mocker) -> external.Client:
    """A client of the package's own class, connected to project `demo` with no server: an attribute that the class never sets fails here as it does for a user."""
    client = external.Client.__new__(external.Client)
    client._project_id, client._project_name = "119", "demo"
    mocker.patch.object(client, "_send_request")
    mocker.patch(
        "hopsworks_common.core.dataset_api.client._get_instance", return_value=client
    )
    return client


class TestDatasetApiUploadChunk:
    @pytest.fixture(autouse=True)
    def project(self, mocker):
        _real_client(mocker)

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


class TestOverwriteKeepsItsSource:
    """An overwrite removes the destination first. The source may be that very file: on the project's HopsFS mount."""

    @pytest.fixture
    def api(self, mocker):
        api = DatasetApi()
        _real_client(mocker)
        mocker.patch.object(api, "exists", return_value=True)
        mocker.patch.object(api, "_get", return_value={"attributes": {"size": 3}})
        mocker.patch.object(api, "remove")
        mocker.patch.object(api, "_upload_file")
        mocker.patch.object(api, "_assert_upload_allowed")
        return api

    @pytest.fixture
    def script(self, mocker, tmp_path):
        """`run.py` in a folder that the mount table shows as the HopsFS folder Resources/jobs/daily."""
        self.serve(mocker, tmp_path, "fuse.hopsfs")
        script = tmp_path / "run.py"
        script.write_text("new")
        return script

    @staticmethod
    def serve(mocker, folder, kind):
        mocker.patch(
            "hopsworks_common.util.open",
            mocker.mock_open(
                read_data="20 1 8:1 / / rw - ext4 /dev/vda rw\n"
                f"31 20 0:40 /Resources/jobs/daily {folder.resolve()} rw - {kind} hopsfs rw\n"
            ),
            create=True,
        )

    @pytest.mark.parametrize(
        "folder",
        [
            "Resources/jobs/daily",
            "/Projects/demo/Resources/jobs/daily/",
            "hdfs://namenode:8020/Projects/demo/Resources/jobs/daily",
            "hdfs:/Projects/demo/Resources/jobs/daily",
            "hopsfs://namenode:8020/Projects/demo/Resources/jobs/daily",
            "Projects/demo/Resources/jobs/daily",
            "/Projects//demo/Resources/jobs/daily",
            "Resources/jobs/../jobs/daily",
            "demo::Resources/jobs/daily",
        ],
    )
    def test_upload_of_a_file_onto_itself_removes_nothing(self, api, script, folder):
        assert api.upload(str(script), folder, overwrite=True) == f"{folder}/run.py"

        api.remove.assert_not_called()
        api._upload_file.assert_not_called()

    def test_upload_onto_itself_by_a_relative_path_and_through_a_link(
        self, api, script, tmp_path_factory, monkeypatch
    ):
        monkeypatch.chdir(script.parent)
        api.upload("run.py", "Resources/jobs/daily", overwrite=True)
        link = tmp_path_factory.mktemp("elsewhere") / "run.py"
        link.symlink_to(script)
        api.upload(str(link), "Resources/jobs/daily", overwrite=True)

        api.remove.assert_not_called()

    @pytest.mark.parametrize("into", ["other::data", "/Projects/other/data"])
    def test_upload_of_a_shared_datasets_file_onto_itself_removes_nothing(
        self, api, mocker, monkeypatch, tmp_path, into
    ):
        self.serve(mocker, tmp_path, "fuse.hopsfs")
        shared = tmp_path / "shared-datasets"
        monkeypatch.setenv("SHARED_DATASETS_DIR", str(shared))
        script = shared / "other/data/run.py"
        script.parent.mkdir(parents=True)
        script.write_text("theirs")

        assert api.upload(str(script), into, overwrite=True) == f"{into}/run.py"
        api.remove.assert_not_called()

        link = script.parent.parent / "run.py"
        link.symlink_to(script)
        api.upload(str(link), into, overwrite=True)
        api.download(f"{into}/run.py", str(script), overwrite=True)
        api.remove.assert_not_called()
        assert script.read_text() == "theirs"

        api.upload(str(script), "Resources", overwrite=True)
        api.remove.assert_called_once_with("Resources/run.py")

    def test_colons_in_a_files_name_name_no_share(self, api, mocker, tmp_path):
        self.serve(mocker, tmp_path, "fuse.hopsfs")
        script = tmp_path / "a::b.txt"
        script.write_text("mine")

        api.upload(str(script), "Resources/jobs/daily", overwrite=True)

        api.remove.assert_not_called()

    def test_upload_from_the_mount_to_another_place_goes_on(self, api, script):
        api.upload(str(script), "Resources/jobs/weekly", overwrite=True)

        api.remove.assert_called_once_with("Resources/jobs/weekly/run.py")
        api._upload_file.assert_called_once()

    def test_upload_from_a_local_disk_at_that_path_goes_on(self, api, script, mocker):
        self.serve(mocker, script.parent, "ext4")

        api.upload(str(script), "Resources/jobs/daily", overwrite=True)

        api.remove.assert_called_once()
        api._upload_file.assert_called_once()

    def test_a_path_that_only_holds_the_projects_path_is_another_place(
        self, api, script
    ):
        api.upload(
            str(script),
            "/Projects/other/Projects/demo/Resources/jobs/daily",
            overwrite=True,
        )

        api.remove.assert_called_once()

    def test_upload_of_a_source_inside_the_destination_is_refused(self, api, script):
        inner = script.with_name("daily")
        inner.write_text("new")

        with pytest.raises(DatasetException, match="removes /Projects/demo/Resources/"):
            api.upload(str(inner), "Resources/jobs", overwrite=True)

        api.remove.assert_not_called()

    def test_upload_of_a_folder_that_holds_the_destination_is_refused(
        self, api, script
    ):
        (script.parent / script.parent.name).mkdir()

        with pytest.raises(DatasetException, match="or a part of it"):
            api.upload(str(script.parent), "Resources/jobs/daily", overwrite=True)

        api.remove.assert_not_called()

    @pytest.mark.parametrize("given", ["my_dir/", "my_dir//", "./my_dir", "."])
    def test_overwrite_never_removes_the_folder_it_uploads_into(
        self, api, tmp_path, monkeypatch, mocker, given
    ):
        folder = tmp_path / "my_dir"
        folder.mkdir()
        (folder / "a.txt").write_text("a")
        monkeypatch.chdir(folder if given == "." else tmp_path)
        mocker.patch.object(api, "mkdir")

        uploaded = api.upload(given, "Resources/shared", overwrite=True)

        assert uploaded == "Resources/shared/my_dir"
        api.remove.assert_called_once_with("Resources/shared/my_dir")
        assert api._upload_file.call_args.args[:3] == (
            "a.txt",
            str(folder / "a.txt"),
            "Resources/shared/my_dir",
        )

    def test_upload_of_the_root_is_refused(self, api):
        with pytest.raises(DatasetException, match="no name to upload it under"):
            api.upload("/", "Resources/shared", overwrite=True)

        api.remove.assert_not_called()

    def test_upload_of_a_missing_file_removes_nothing(self, api, tmp_path):
        with pytest.raises(FileNotFoundError):
            api.upload(str(tmp_path / "typo.py"), "Resources", overwrite=True)

        api.remove.assert_not_called()

    def test_download_onto_itself_keeps_the_file(self, api, script):
        path = "Resources/jobs/daily/run.py"

        assert api.download(path, str(script), overwrite=True) == str(script)

        assert script.read_text() == "new"

    def test_download_of_a_missing_file_keeps_the_local_one(self, api, tmp_path):
        local = tmp_path / "kept.py"
        local.write_text("kept")
        api._get.side_effect = _make_rest_api_error(110008, 404)

        with pytest.raises(RestAPIError):
            api.download("Resources/typo.py", str(local), overwrite=True)

        assert local.read_text() == "kept"

    def test_download_that_hopsworks_refuses_keeps_the_local_file(
        self, api, tmp_path, mocker
    ):
        local = tmp_path / "kept.py"
        local.write_text("kept")
        _real_client(mocker)._send_request.side_effect = _make_rest_api_error(110050)

        with pytest.raises(RestAPIError):
            api.download("Resources/kept.py", str(local), overwrite=True)

        assert local.read_text() == "kept"

    @pytest.mark.parametrize("call", ["copy", "move"])
    def test_copy_and_move_remove_nothing_they_read(self, api, call):
        act = getattr(api, call)

        act("Resources/a.py", "/Projects/demo/Resources/a.py", overwrite=True)
        for source, destination in [
            ("Resources/a/b", "Resources/a"),
            ("Resources/a", "Resources/a/b"),
        ]:
            with pytest.raises(DatasetException, match="or a part of it"):
                act(source, destination, overwrite=True)
        api._get.side_effect = [{}, _make_rest_api_error(110008, 404)]
        with pytest.raises(RestAPIError):
            act("Resources/typo", "Resources/b", overwrite=True)

        api.remove.assert_not_called()
