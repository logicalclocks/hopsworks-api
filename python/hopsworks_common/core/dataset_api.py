#
#   Copyright 2022 Logical Clocks AB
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

from __future__ import annotations

import contextlib
import copy
import json
import logging
import math
import os
import posixpath
import shutil
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, wait
from typing import TYPE_CHECKING, Any, Literal

from hopsworks_apigen import also_available_as, deprecated, public
from hopsworks_common import client, file_event, tag, usage, util
from hopsworks_common.client.exceptions import DatasetException, RestAPIError
from hopsworks_common.core import (
    alerts_api,
    dataset,
    file_event_engine,
    inode,
    kafka_api,
    users_api,
    variable_api,
)
from tqdm.auto import tqdm


if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence

    import pandas as pd
    from hopsworks_common.job import Job
    from hsfs.feature_group import FeatureGroup


@also_available_as("hopsworks.core.dataset_api.Chunk", "hsml.core.dataset_api.Chunk")
class Chunk:
    def __init__(self, content, number, status):
        self.content = content
        self.number = number
        self.status = status
        self.retries = 0


@public(
    "hopsworks.core.dataset_api.DatasetApi",
    "hsfs.core.dataset_api.DatasetApi",
    "hsml.core.dataset_api.DatasetApi",
)
class DatasetApi:
    def __init__(self):
        self._log = logging.getLogger(__name__)

    DEFAULT_UPLOAD_FLOW_CHUNK_SIZE = 10 * 1024 * 1024
    DEFAULT_UPLOAD_SIMULTANEOUS_UPLOADS = 3
    DEFAULT_UPLOAD_SIMULTANEOUS_CHUNKS = 3
    DEFAULT_UPLOAD_MAX_CHUNK_RETRIES = 1

    DEFAULT_DOWNLOAD_FLOW_CHUNK_SIZE = 1024 * 1024
    FLOW_PERMANENT_ERRORS = [404, 413, 415, 500, 501]

    # Backend error code for DatasetErrorCode.UPLOAD_DISK_SPACE_ERROR (110000 + 55)
    DATASET_ERROR_CODE_UPLOAD_DISK_SPACE = 110055

    # Backend error code for DatasetErrorCode.UPLOAD_NOT_ALLOWED (110000 + 56)
    DATASET_ERROR_CODE_UPLOAD_NOT_ALLOWED = 110056

    # alias for backwards-compatibility:
    DEFAULT_FLOW_CHUNK_SIZE = DEFAULT_DOWNLOAD_FLOW_CHUNK_SIZE

    @public
    @usage._method_logger
    def download(
        self,
        path: str,
        local_path: str | None = None,
        overwrite: bool | None = False,
        chunk_size: int = DEFAULT_DOWNLOAD_FLOW_CHUNK_SIZE,
    ) -> str:
        """Download file from Hopsworks Filesystem to the current working directory.

        ```python
        import hopsworks

        project = hopsworks.login()

        dataset_api = project.get_dataset_api()

        downloaded_file_path = dataset_api.download("Resources/my_local_file.txt")
        ```

        Parameters:
            path: Path in Hopsworks filesystem to the file.
            local_path: Path where to download the file in the local filesystem.
            overwrite: Overwrite local file if exists.
            chunk_size: Upload chunk size in bytes, defaults to 1 MB.

        Returns:
            The path to the downloaded file.

        Raises:
            hopsworks.client.exceptions.DatasetException: If the path is a directory.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "dataset",
            "download",
            "with_auth",
            path,
        ]
        query_params = {"type": "DATASET"}

        # Build the path to download the file on the local fs and return to the user, it should be absolute for consistency
        # Download in CWD if local_path not specified
        if local_path is None:
            local_path = os.getcwd()
        # If local_path specified, ensure it is absolute
        elif not os.path.isabs(local_path):
            local_path = os.path.join(os.getcwd(), local_path)

        # If local_path is a directory, download into the directory
        if os.path.isdir(local_path):
            local_path = os.path.join(local_path, os.path.basename(path))

        if overwrite:
            if os.path.isfile(local_path):
                os.remove(local_path)
            elif os.path.isdir(local_path):
                shutil.rmtree(local_path)
        elif os.path.exists(local_path):
            raise OSError(
                f"{local_path} already exists, set overwrite=True to overwrite it"
            )

        metadata = self._get(path)
        # A top-level dataset is a directory, and its metadata has no inode attributes.
        if "datasetType" in metadata or metadata["attributes"].get("dir"):
            raise DatasetException(
                f"{path} is a directory, and only files can be downloaded. "
                "Zip it first with zip(), then download the zip file."
            )
        file_size = int(metadata["attributes"]["size"])
        with (
            _client._send_request(
                "GET", path_params, query_params=query_params, stream=True
            ) as response,
            open(local_path, "wb") as f,
        ):
            pbar = None
            try:
                pbar = tqdm(
                    total=file_size,
                    bar_format="{desc}: {percentage:.3f}%|{bar}| {n_fmt}/{total_fmt} elapsed<{elapsed} remaining<{remaining}",
                    desc="Downloading",
                )
            except Exception:
                self._log.exception("Failed to initialize progress bar.")
                self._log.info("Starting download")

            for chunk in response.iter_content(chunk_size=chunk_size):
                f.write(chunk)

                if pbar is not None:
                    pbar.update(len(chunk))

            if pbar is not None:
                pbar.close()
            else:
                self._log.info("Download finished")

        return local_path

    @public
    @usage._method_logger
    def upload(
        self,
        local_path: str,
        upload_path: str,
        overwrite: bool = False,
        chunk_size: int = DEFAULT_UPLOAD_FLOW_CHUNK_SIZE,
        simultaneous_uploads: int = DEFAULT_UPLOAD_SIMULTANEOUS_UPLOADS,
        simultaneous_chunks: int = DEFAULT_UPLOAD_SIMULTANEOUS_CHUNKS,
        max_chunk_retries: int = DEFAULT_UPLOAD_MAX_CHUNK_RETRIES,
        chunk_retry_interval: int = 1,
    ) -> str:
        """Upload a file or directory to the Hopsworks filesystem.

        ```python
        import hopsworks

        project = hopsworks.login()

        dataset_api = project.get_dataset_api()

        # upload a file to Resources dataset
        uploaded_file_path = dataset_api.upload("my_local_file.txt", "Resources")

        # upload a directory to Resources dataset
        uploaded_file_path = dataset_api.upload("my_dir", "Resources")
        ```

        Parameters:
            local_path: Local path to file or directory to upload, can be relative or absolute.
            upload_path: Path to directory where to upload the file in Hopsworks Filesystem.
            overwrite: Overwrite file or directory if exists.
            chunk_size: Upload chunk size in bytes, defaults to 10 MB.
            simultaneous_uploads: Number of simultaneous files to be uploaded for directories.
            simultaneous_chunks: Number of simultaneous chunks to upload for each file upload.
            max_chunk_retries: Maximum retry for a chunk.
            chunk_retry_interval: Chunk retry interval in seconds.

        Returns:
            The path to the uploaded file or directory.

        Raises:
            hopsworks.client.exceptions.DatasetException:
                If the destination path already exists and overwrite is not set to `True`, if the upload fails because the HopsFS storage quota is exhausted, or if the cluster upload policy does not permit this user to upload.
                With `overwrite=True` the policy is checked before the existing path is removed, so a refusal leaves it untouched.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        # local path could be absolute or relative,
        if not os.path.isabs(local_path) and os.path.exists(
            os.path.join(os.getcwd(), local_path)
        ):
            local_path = os.path.join(os.getcwd(), local_path)

        _, file_name = os.path.split(local_path)

        destination_path = upload_path + "/" + file_name

        if self._exists_if_readable(destination_path):
            if overwrite:
                if "datasetType" in self._get(destination_path):
                    raise DatasetException(
                        "overwrite=True not supported on a top-level dataset"
                    )
                # Before the removal, never after: see _assert_upload_allowed.
                self._assert_upload_allowed(destination_path)
                self.remove(destination_path)
            else:
                raise DatasetException(
                    f"{destination_path} already exists, set overwrite=True to overwrite it"
                )

        if os.path.isdir(local_path):
            self.mkdir(destination_path)

        if os.path.isdir(local_path):
            with ThreadPoolExecutor(simultaneous_uploads) as executor:
                # if path is a dir, upload files and folders iteratively
                for root, dirs, files in os.walk(local_path):
                    # os.walk(local_model_path), where local_model_path is expected to be an absolute path
                    # - root is the absolute path of the directory being walked
                    # - dirs is the list of directory names present in the root dir
                    # - files is the list of file names present in the root dir
                    # we need to replace the local path prefix with the hdfs path prefix (i.e., /srv/hops/....../root with /Projects/.../)
                    remote_base_path = root.replace(
                        local_path, destination_path
                    ).replace(os.sep, "/")
                    for d_name in dirs:
                        self.mkdir(remote_base_path + "/" + d_name)

                    # uploading files in the same folder is done concurrently
                    futures = [
                        executor.submit(
                            self._upload_file,
                            f_name,
                            root + os.sep + f_name,
                            remote_base_path,
                            chunk_size,
                            simultaneous_chunks,
                            max_chunk_retries,
                            chunk_retry_interval,
                        )
                        for f_name in files
                    ]

                    # wait for all upload tasks to complete
                    _, _ = wait(futures)
                    try:
                        _ = [future.result() for future in futures]
                    except Exception as e:
                        raise e
        else:
            self._upload_file(
                file_name,
                local_path,
                upload_path,
                chunk_size,
                simultaneous_chunks,
                max_chunk_retries,
                chunk_retry_interval,
            )

        return upload_path + "/" + os.path.basename(local_path)

    def _upload_file(
        self,
        file_name,
        local_path,
        upload_path,
        chunk_size,
        simultaneous_chunks,
        max_chunk_retries,
        chunk_retry_interval,
    ):
        file_size = os.path.getsize(local_path)

        num_chunks = math.ceil(file_size / chunk_size)

        base_params = self._get_flow_base_params(
            file_name, num_chunks, file_size, chunk_size
        )

        chunk_number = 1
        with open(local_path, "rb") as f:
            pbar = None
            try:
                pbar = tqdm(
                    total=file_size,
                    bar_format="{desc}: {percentage:.3f}%|{bar}| {n_fmt}/{total_fmt} elapsed<{elapsed} remaining<{remaining}",
                    desc=f"Uploading {local_path}",
                )
            except Exception:
                self._log.exception("Failed to initialize progress bar.")
                self._log.info("Starting upload")
            with ThreadPoolExecutor(simultaneous_chunks) as executor:
                all_chunks_processed = False

                while not all_chunks_processed:
                    chunks = []

                    if os.path.getsize(local_path) == 0:
                        chunks.append(Chunk(b"", 1, "pending"))
                        all_chunks_processed = True
                    else:
                        for _ in range(simultaneous_chunks):
                            chunk_data = f.read(chunk_size)
                            if not chunk_data:
                                all_chunks_processed = True
                                break
                            chunks.append(Chunk(chunk_data, chunk_number, "pending"))
                            chunk_number += 1

                    if not chunks:
                        break

                    futures = [
                        executor.submit(
                            self._upload_chunk,
                            base_params,
                            upload_path,
                            file_name,
                            chunk,
                            pbar,
                            max_chunk_retries,
                            chunk_retry_interval,
                        )
                        for chunk in chunks
                    ]

                    try:
                        for future in futures:
                            future.result()
                    except Exception:
                        if pbar:
                            pbar.close()
                        raise

            if pbar is not None:
                pbar.close()
            else:
                self._log.info("Upload finished")

    def _upload_chunk(
        self,
        base_params,
        upload_path,
        file_name,
        chunk: Chunk,
        pbar,
        max_chunk_retries,
        chunk_retry_interval,
    ):
        query_params = copy.copy(base_params)
        query_params["flowCurrentChunkSize"] = len(chunk.content)
        query_params["flowChunkNumber"] = chunk.number

        chunk.status = "uploading"
        while True:
            try:
                self._upload_request(
                    query_params, upload_path, file_name, chunk.content
                )
                break
            except RestAPIError as re:
                chunk.retries += 1
                if (
                    re.response.status_code in DatasetApi.FLOW_PERMANENT_ERRORS
                    or chunk.retries > max_chunk_retries
                ):
                    chunk.status = "failed"
                    if re.error_code == DatasetApi.DATASET_ERROR_CODE_UPLOAD_DISK_SPACE:
                        raise DatasetException(
                            "Upload failed: HopsFS storage is full. "
                            "Please contact your administrator to free up disk space."
                        ) from re
                    if (
                        re.error_code
                        == DatasetApi.DATASET_ERROR_CODE_UPLOAD_NOT_ALLOWED
                    ):
                        raise DatasetException(
                            "Upload failed: uploading files is not allowed on this cluster. "
                            "Please contact your administrator."
                        ) from re
                    raise re
                time.sleep(chunk_retry_interval)
                continue

        chunk.status = "uploaded"

        if pbar is not None:
            pbar.update(query_params["flowCurrentChunkSize"])

    def _get_flow_base_params(self, file_name, num_chunks, size, chunk_size):
        return {
            "templateId": -1,
            "flowChunkSize": chunk_size,
            "flowTotalSize": size,
            "flowIdentifier": str(size) + "_" + file_name,
            "flowFilename": file_name,
            "flowRelativePath": file_name,
            "flowTotalChunks": num_chunks,
        }

    def _assert_upload_allowed(self, destination_path: str) -> None:
        """Refuse an upload the cluster policy will not accept, before anything is removed.

        `upload(..., overwrite=True)` removes the destination before sending any bytes, so a
        refusal discovered on the first chunk leaves the caller with neither the original nor the
        replacement, and for a directory that removal is recursive.

        Anything short of a policy that clearly forbids this caller is treated as permitted, the
        backend being the authority.

        Raises:
            DatasetException: If the cluster upload policy does not permit this caller to upload.
        """
        try:
            policy = variable_api.VariableApi()._get_upload_policy()
        except RestAPIError as re:
            raise self._upload_policy_unreadable(destination_path, re) from re
        policy = policy.strip().lower() if policy else ""

        if policy == "disabled":
            raise DatasetException(
                "Uploading files is disabled on this cluster, so "
                f"{destination_path} was left unchanged. Please contact your administrator."
            )

        if policy != "admins_only":
            return

        # Only this policy depends on the caller, so the profile is read only here.
        try:
            user = users_api.UsersApi()._get_current_user()
        except RestAPIError as re:
            raise self._upload_policy_unreadable(destination_path, re) from re

        if not user or "HOPS_ADMIN" not in user.roles:
            raise DatasetException(
                "Uploading files is restricted to cluster administrators on this cluster, so "
                f"{destination_path} was left unchanged. Please contact your administrator."
            )

    @staticmethod
    def _upload_policy_unreadable(
        destination_path: str, error: RestAPIError
    ) -> DatasetException:
        """Build the refusal for an upload whose policy or role could not be established.

        Refusing costs the caller an overwrite; guessing costs them the file.
        """
        message = (
            "The cluster upload policy could not be established, so "
            f"{destination_path} was left unchanged."
        )
        if error.response.status_code == RestAPIError.STATUS_CODE_FORBIDDEN:
            # Only a refusal points at credentials; a 500 or an expired token does not, and an
            # in-cluster caller authenticates with a JWT and has no API key to widen.
            message += " An API key needs the USER, PROJECT or FEATURESTORE scope to read this."
        return DatasetException(message)

    def _upload_request(self, params, path, file_name, chunk):
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "dataset", "upload", path]

        # Flow configuration params are sent as form data
        _client._send_request(
            "POST", path_params, data=params, files={"file": (file_name, chunk)}
        )

    def _get(self, path: str) -> dict:
        """Get dataset metadata.

        Parameters:
            path: Path to check.

        Returns:
            Dataset metadata.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "dataset", path]
        headers = {"content-type": "application/json"}
        return _client._send_request("GET", path_params, headers=headers)

    @public
    def get(self, path: str) -> dict:
        """**Deprecated**.

        Get dataset metadata.

        Parameters:
            path: Path to check.

        Returns:
            Dataset metadata.
        """
        return self._get(path)

    @public
    def exists(self, path: str) -> bool:
        """Check if a file exists in the Hopsworks Filesystem.

        Parameters:
            path: Path to check.

        Returns:
            `True` if exists, otherwise `False`.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend cannot tell whether the path exists, for example because the API key lacks a scope or the user may not read the path.
        """
        try:
            self._get(path)
            return True
        except RestAPIError as e:
            # The backend reports a missing path as 400 or 404; anything else is not an answer.
            if e.response.status_code in (
                RestAPIError.STATUS_CODE_BAD_REQUEST,
                RestAPIError.STATUS_CODE_NOT_FOUND,
            ):
                return False
            raise

    def _exists_if_readable(self, path: str) -> bool:
        """Whether the path exists, or `False` when the key or user may not read it.

        For a check before a write: a key that may write the path but not read it cannot tell, so the write goes ahead and the backend refuses it if it may not.
        """
        try:
            return self.exists(path)
        except RestAPIError as e:
            if e.response.status_code == RestAPIError.STATUS_CODE_FORBIDDEN:
                return False
            raise

    @public
    def path_exists(self, remote_path: str) -> bool:
        """**Deprecated**, use `exists` instead.

        Check if a path exists in datasets.

        Parameters:
            remote_path: Path to check.

        Returns:
            `True` if exists, otherwise `False`.
        """
        return self.exists(remote_path)

    @public
    @usage._method_logger
    def remove(self, path: str):
        """Remove a path in the Hopsworks Filesystem.

        Parameters:
            path: Path to remove.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "dataset", path]
        return _client._send_request("DELETE", path_params)

    @public
    def rm(self, remote_path: str):
        """**Deprecated**, use `remove` instead.

        Remove a path in the Hopsworks Filesystem.

        Parameters:
            remote_path: Path to remove.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self.remove(remote_path)

    @public
    @usage._method_logger
    def share(
        self,
        path: str,
        target_project: str,
        permission: Literal[
            "READ_ONLY", "EDITABLE", "EDITABLE_BY_OWNERS"
        ] = "READ_ONLY",
    ) -> None:
        """Share a dataset from the active project with another project.

        The caller must have the ``Data owner`` role in the active project; the
        backend rejects the share otherwise.
        Feature-store datasets can only be shared as ``READ_ONLY``.

        ```python
        import hopsworks

        project = hopsworks.login()

        dataset_api = project.get_dataset_api()

        dataset_api.share("Resources/my_dir", target_project="other_project")
        ```

        Parameters:
            path: Dataset path in the active project (e.g. ``Resources/my_dir``).
            target_project: Name of the project to share with.
            permission: One of ``READ_ONLY`` (default), ``EDITABLE``,
                ``EDITABLE_BY_OWNERS``. The target project's data owners
                still have to accept the share before its members see it.

        Raises:
            PermissionError: If the caller lacks the Data Owner role in the
                source project (HTTP 403 from the backend).
            hopsworks.client.exceptions.RestAPIError: If the dataset doesn't
                exist, the target project doesn't exist, or a feature-store
                dataset is shared with a permission other than ``READ_ONLY``.
            ValueError: If ``permission`` is not one of the allowed values
                or ``target_project`` is empty.
        """
        if permission not in ("READ_ONLY", "EDITABLE", "EDITABLE_BY_OWNERS"):
            raise ValueError(
                f"permission must be one of READ_ONLY, EDITABLE, "
                f"EDITABLE_BY_OWNERS; got {permission!r}"
            )
        if not target_project:
            raise ValueError("target_project must be a non-empty project name")
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "dataset", path]
        query_params = {
            "action": "SHARE",
            "target_project": target_project,
            "permission": permission,
        }
        try:
            _client._send_request("POST", path_params, query_params=query_params)
        except RestAPIError as e:
            if getattr(e.response, "status_code", None) == 403:
                raise PermissionError(
                    f"Sharing dataset '{path}' with project '{target_project}' "
                    f"requires the Data Owner role in the source project "
                    f"'{_client._project_name}'. Ask a data owner of "
                    f"'{_client._project_name}' to run this, or be granted that role."
                ) from e
            raise

    @public
    @usage._method_logger
    def unshare(self, path: str, target_project: str) -> None:
        """Revoke a previously-granted dataset share with another project.

        Like :meth:`share`, requires Data Owner role in the active (source) project.

        ```python
        import hopsworks

        project = hopsworks.login()

        dataset_api = project.get_dataset_api()

        dataset_api.unshare("Resources/my_dir", target_project="other_project")
        ```

        Parameters:
            path: Dataset path in the active project.
            target_project: Name of the project to revoke the share from.

        Raises:
            PermissionError: If the caller lacks the Data Owner role in the
                source project (HTTP 403 from the backend).
            hopsworks.client.exceptions.RestAPIError: If the dataset isn't
                shared with that project, the target project doesn't exist,
                or the backend otherwise rejects the request.
            ValueError: If ``target_project`` is empty.
        """
        if not target_project:
            raise ValueError("target_project must be a non-empty project name")
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "dataset", path]
        query_params = {
            "action": "UNSHARE",
            "target_project": target_project,
        }
        try:
            _client._send_request("DELETE", path_params, query_params=query_params)
        except RestAPIError as e:
            if getattr(e.response, "status_code", None) == 403:
                raise PermissionError(
                    f"Unsharing dataset '{path}' from project '{target_project}' "
                    f"requires the Data Owner role in the source project "
                    f"'{_client._project_name}'. Ask a data owner of "
                    f"'{_client._project_name}' to run this, or be granted that role."
                ) from e
            raise

    @public
    @usage._method_logger
    def mkdir(self, path: str) -> str:
        """Create a directory in the Hopsworks Filesystem.

        ```python
        import hopsworks

        project = hopsworks.login()

        dataset_api = project.get_dataset_api()

        directory_path = dataset_api.mkdir("Resources/my_dir")
        ```

        Parameters:
            path: Path to directory.

        Returns:
            Path to the created directory.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "dataset", path]
        query_params = {
            "action": "create",
            "searchable": "true",
            "generate_readme": "false",
            "type": "DATASET",
        }
        headers = {"content-type": "application/json"}
        response = _client._send_request(
            "POST", path_params, headers=headers, query_params=query_params
        )
        # A subdirectory comes back as an inode, whose attributes carry its path.
        # A top-level dataset comes back as a dataset, whose attributes the backend leaves empty.
        created_path = response.get("attributes", {}).get("path")
        return created_path or util._convert_to_abs(path, _client._project_name)

    @public
    @usage._method_logger
    def copy(self, source_path: str, destination_path: str, overwrite: bool = False):
        """Copy a file or directory in the Hopsworks Filesystem.

        ```python
        import hopsworks

        project = hopsworks.login()

        dataset_api = project.get_dataset_api()

        directory_path = dataset_api.copy("Resources/myfile.txt", "Logs/myfile.txt")
        ```

        Parameters:
            source_path: The source path to copy.
            destination_path: The destination path.
            overwrite: Overwrite destination if exists. It is removed only once its replacement is stored beside it, so a refused copy leaves it unchanged.

        Raises:
            hopsworks.client.exceptions.DatasetException: If the destination path already exists and overwrite is not set to `True`, or if overwriting it stopped halfway; the message then names the path of the replacement.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._copy_or_move("copy", source_path, destination_path, overwrite)

    @public
    @usage._method_logger
    def move(self, source_path: str, destination_path: str, overwrite: bool = False):
        """Move a file or directory in the Hopsworks Filesystem.

        ```python
        import hopsworks

        project = hopsworks.login()

        dataset_api = project.get_dataset_api()

        directory_path = dataset_api.move("Resources/myfile.txt", "Logs/myfile.txt")
        ```

        Parameters:
            source_path: The source path to move.
            destination_path: The destination path.
            overwrite: Overwrite destination if exists. It is removed only once its replacement is stored beside it, so a refused move leaves it unchanged.

        Raises:
            hopsworks.client.exceptions.DatasetException: If the destination path already exists and overwrite is not set to `True`, or if overwriting it stopped halfway; the message then names the path of the replacement.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._copy_or_move("move", source_path, destination_path, overwrite)

    def _copy_or_move(
        self,
        action: Literal["copy", "move"],
        source_path: str,
        destination_path: str,
        overwrite: bool,
    ) -> None:
        if not self._exists_if_readable(destination_path):
            self._transfer(action, source_path, destination_path)
        elif not overwrite:
            raise DatasetException(
                f"{destination_path} already exists, set overwrite=True to overwrite it"
            )
        elif "datasetType" in self._get(destination_path):
            raise DatasetException(
                "overwrite=True not supported on a top-level dataset"
            )
        else:
            self._replace(action, source_path, destination_path)

    def _replace(
        self, action: Literal["copy", "move"], source_path: str, destination_path: str
    ) -> None:
        """Store the source beside the destination before removing the destination, and undo that on a refusal."""
        folder = posixpath.dirname(destination_path.rstrip("/"))
        # Not named after the destination: the feature log job would take it for another chunk.
        replacement_path = f"{folder}/{uuid.uuid4().hex}"
        try:
            self._transfer(action, source_path, replacement_path)
            self.remove(destination_path)
        except Exception as e:
            if self._was_refused(e) and self._undo_transfer(
                action, source_path, replacement_path
            ):
                raise
            raise DatasetException(
                f"Overwriting {destination_path} stopped halfway, and its replacement may still be at {replacement_path}"
            ) from e

        try:
            self._transfer("move", replacement_path, destination_path)
        except Exception as e:
            raise DatasetException(
                f"{destination_path} was removed, but renaming its replacement failed, and it may still be at {replacement_path}"
            ) from e

    @staticmethod
    def _was_refused(error: Exception) -> bool:
        """Whether the server itself answered with the error.

        After a gateway error or no answer at all, the server may still carry out the request.
        """
        return (
            isinstance(error, RestAPIError)
            and error.response.status_code
            <= RestAPIError.STATUS_CODE_INTERNAL_SERVER_ERROR
        )

    def _undo_transfer(
        self,
        action: Literal["copy", "move"],
        source_path: str,
        replacement_path: str,
    ) -> bool:
        """Take the replacement away again, and return whether that succeeded."""
        try:
            if self.exists(replacement_path):
                if action == "move":
                    self._transfer("move", replacement_path, source_path)
                else:
                    self.remove(replacement_path)
            return True
        except Exception:
            return False

    def _transfer(
        self, action: Literal["copy", "move"], source_path: str, destination_path: str
    ) -> None:
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "dataset", source_path]
        query_params = {"action": action, "destination_path": destination_path}
        _client._send_request("POST", path_params, query_params=query_params)

    @public
    @usage._method_logger
    def upload_feature_group(
        self, feature_group: FeatureGroup, path: str, dataframe: pd.DataFrame
    ):
        """Upload a dataframe to a path in Parquet format using a feature group metadata.

        Warning:
            This method is a legacy method kept for backwards-compatibility; do not use it in new code.

        Parameters:
            feature_group: The feature group metadata to use for the upload.
            path: The path to upload the dataframe to.
            dataframe: The dataframe to upload.
        """
        # Convert the dataframe into PARQUET for upload
        df_parquet = dataframe.to_parquet(index=False)
        parquet_length = len(df_parquet)
        num_chunks = math.ceil(parquet_length / self.DEFAULT_FLOW_CHUNK_SIZE)

        base_params = self._get_flow_base_params(
            feature_group, num_chunks, parquet_length, self.DEFAULT_FLOW_CHUNK_SIZE
        )

        chunk_number = 1
        for i in range(0, parquet_length, self.DEFAULT_FLOW_CHUNK_SIZE):
            query_params = base_params
            query_params["flowCurrentChunkSize"] = len(
                df_parquet[i : i + self.DEFAULT_FLOW_CHUNK_SIZE]
            )
            query_params["flowChunkNumber"] = chunk_number

            self._upload_request(
                query_params,
                path,
                util._feature_group_name(feature_group),
                df_parquet[i : i + self.DEFAULT_FLOW_CHUNK_SIZE],
            )

            chunk_number += 1

    @public
    @usage._method_logger
    def list(self, path: str, offset: int = 0, limit: int = 1000) -> list[str]:
        """List the files and directories from a path in the Hopsworks Filesystem.

        ```python
        import hopsworks

        project = hopsworks.login()

        dataset_api = project.get_dataset_api()

        # list all files in the Resources dataset
        files = dataset_api.list("/Resources")

        # list all datasets in the project
        files = dataset_api.list("/")
        ```

        Parameters:
            path: Path in Hopsworks filesystem to the directory.
            offset: The number of entities to skip.
            limit: Max number of the returned entities.

        Returns:
            List of path to files and directories in the provided path.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        _client = client._get_instance()
        return [
            util._convert_to_project_rel_path(item.path, _client._project_name)
            for item in self._list_entries(path, offset=offset, limit=limit)
        ]

    def _list_entries(
        self,
        path: str,
        offset: int = 0,
        limit: int = 1000,
        timeout: float | None = None,
    ) -> list[dataset.Dataset] | list[inode.Inode]:
        """The entries of a directory: the datasets of the project root, or the files and directories below it.

        Parameters:
            path: Path in Hopsworks filesystem to the directory.
            offset: The number of entities to skip.
            limit: Max number of the returned entities.
            timeout: How long to wait for each part of the answer, in seconds, or `None` to wait for ever.

        Returns:
            The datasets when `path` is the project root, otherwise the inodes in `path`.
        """
        # The backend returns datasets for the project root and inodes below it.
        # A Hopsworks path is POSIX on every client OS; os.path would turn / into \ on Windows.
        normalized_path = posixpath.normpath(path)
        if normalized_path == "/":
            _, items = self._list_dataset_path(
                "", dataset.Dataset, offset, limit, timeout=timeout
            )
        else:
            _, items = self._list_dataset_path(
                normalized_path, inode.Inode, offset, limit, timeout=timeout
            )
        return items

    @usage._method_logger
    def _list_dataset_path(
        self,
        path: str,
        cls: type[dataset.Dataset | inode.Inode],
        offset: int = 0,
        limit: int = 1000,
        sort_by: str = "ID:asc",
        timeout: float | None = None,
    ) -> tuple[int, tuple[int, list[inode.Inode]] | tuple[int, list[dataset.Dataset]]]:
        """List contents of a directory in the Hopsworks Filesystem.

        Parameters:
            path: Path to the directory to list the contents of.
            offset: The number of Inodes to skip.
            limit: Max number of the returned Inodes.
            sort_by: The order of the entries.
            timeout: How long to wait for each part of the answer, in seconds, or `None` to wait for ever.

        Returns:
            Count of Dataset or Inodes and objects.
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "dataset",
            path,
        ]
        query_params = {
            "action": "listing",
            "offset": offset,
            "limit": limit,
            "sort_by": sort_by,
            "expand": "inodes",
        }

        items = _client._send_request("GET", path_params, query_params, timeout=timeout)

        return items["count"], cls.from_response_json(items)

    @public
    @usage._method_logger
    def read_content(self, path: str, dataset_type: str = "DATASET") -> dict | None:
        """Read the content of a file.

        Parameters:
            path: The path to the file to read.
            dataset_type:
                The type of dataset, can be `DATASET` or `HIVEDB`; defaults to `DATASET`.
                `HIVEDB` type is used to read files from Apache Hive.

        Returns:
            An object with `content` attribute containing the file content as bytes, or `None` if the file was not found.
        """
        _client = client._get_instance()

        path_params = [
            "project",
            _client._project_id,
            "dataset",
            "download",
            "with_auth",
            path[1:],
        ]

        query_params = {
            "type": dataset_type,
        }

        return _client._send_request("GET", path_params, query_params, stream=True)

    @public
    def chmod(self, remote_path: str, permissions: str) -> dict:
        """Change who in the project may edit the dataset the path belongs to.

        Parameters:
            remote_path: Path in the dataset to change the permissions of.
            permissions: One of `EDITABLE`, `READ_ONLY` or `EDITABLE_BY_OWNERS`.

        Returns:
            dict: The updated dataset metadata.

        Raises:
            ValueError: If `permissions` is not one of the allowed values.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        allowed = ("EDITABLE", "READ_ONLY", "EDITABLE_BY_OWNERS")
        # The backend reads the value case-insensitively.
        if permissions.upper() not in allowed:
            raise ValueError(
                f"permissions must be one of {', '.join(allowed)}; got {permissions!r}"
            )
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "dataset", remote_path]
        headers = {"content-type": "application/json"}
        query_params = {"action": "PERMISSION", "permissions": permissions}
        return _client._send_request(
            "PUT", path_params, headers=headers, query_params=query_params
        )

    # region Archiving

    def _archive(
        self,
        remote_path: str,
        destination_path: str | None = None,
        block: bool = False,
        timeout: int | None = 120,
        action: Literal["unzip", "zip"] = "unzip",
    ) -> bool:
        """Internal (de)compression logic.

        Parameters:
            remote_path: Path to file or directory to unzip.
            destination_path: Path to upload the zip; is used only if action is `zip`.
            block: If the operation should be blocking until complete.
            timeout: Timeout in seconds for the blocking, defaults to 120; if `None`, the blocking is unbounded.
            action: To zip or to unzip.

        Returns:
            Whether the operation completed in the specified timeout; if non-blocking, always returns `True`.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "dataset", remote_path]

        query_params = {"action": action}

        if destination_path is not None:
            query_params["destination_path"] = destination_path
            query_params["destination_type"] = "DATASET"

        headers = {"content-type": "application/json"}

        _client._send_request(
            "POST", path_params, headers=headers, query_params=query_params
        )

        if not block:
            # the call is successful at this point if we don't want to block
            return True

        # Wait for zip file to appear. When it does, check that parent dir zipState is not set to CHOWNING
        count = 0
        while True:
            if action == "zip":
                zip_path = remote_path + ".zip"
                # Get the status of the zipped file
                if destination_path is None:
                    zip_exists = self.path_exists(zip_path)
                else:
                    zip_exists = self.path_exists(
                        destination_path + "/" + os.path.split(zip_path)[1]
                    )
                # Get the zipState of the directory being zipped
                dir_status = self.get(remote_path)
                zip_state = dir_status.get("zipState", None)
                if zip_exists and zip_state == "NONE":
                    return True
            elif action == "unzip":
                # Get the status of the unzipped dir
                unzipped_dir_exists = self.path_exists(
                    remote_path[: remote_path.index(".")]
                )
                # Get the zipState of the zip being extracted
                dir_status = self.get(remote_path)
                zip_state = dir_status.get("zipState", None)
                if unzipped_dir_exists and zip_state == "NONE":
                    return True
            time.sleep(1)
            count += 1
            if timeout is not None and count >= timeout:
                self._log.info(
                    f"Timeout of {timeout} seconds exceeded while {action} {remote_path}."
                )
                return False

    @public
    def unzip(
        self, remote_path: str, block: bool = False, timeout: int | None = 120
    ) -> bool:
        """Unzip an archive in the dataset.

        Parameters:
            remote_path: Path to file or directory to unzip.
            block: Whether the operation should be blocking until complete.
            timeout: Timeout in seconds for the blocking, defaults to 120; if `None`, the blocking is unbounded.

        Returns:
            Whether the operation completed in the specified timeout; if non-blocking, always returns `True`.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._archive(remote_path, block=block, timeout=timeout, action="unzip")

    @public
    def zip(
        self,
        remote_path: str,
        destination_path: str | None = None,
        block: bool = False,
        timeout: int | None = 120,
    ) -> bool:
        """Zip a file or directory in the dataset.

        Parameters:
            remote_path: Path to file or directory to zip.
            destination_path: Path to upload the zip.
            block: Whether the operation should be blocking until complete.
            timeout: Timeout in seconds for the blocking, defaults to 120; if `None`, the blocking is unbounded.

        Returns:
            Whether the operation completed in the specified timeout; if non-blocking, always returns `True`.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._archive(
            remote_path,
            destination_path=destination_path,
            block=block,
            timeout=timeout,
            action="zip",
        )

    # region Dataset Tags

    def _send_tag_request(self, method: str, path: str, *selector: str, **kwargs):
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "dataset",
            "tags",
            *selector,
            path,
        ]
        return _client._send_request(method, path_params, **kwargs)

    @public
    def add_tag(self, path: str, name: str, value: Any) -> None:
        """Attach a tag to a dataset, folder or file.

        A tag is a value of a tag schema that an administrator defined for the cluster, and `name` is the name of that schema.
        A path holds at most one tag per schema, so attaching a tag that is already attached replaces its value.
        Tags on folders and files need a Hopsworks server that supports them; an older one accepts tags on datasets only.
        The value must validate against the tag schema; the backend rejects it otherwise.

        Attaching a tag needs write access to the path and to its dataset.
        A dataset that is editable by owners only can be tagged only by a Data owner of the project.
        In the project's `Users` dataset, a member can tag only their own home folder and what it contains.

        Example:
            ```python
            import hopsworks

            project = hopsworks.login()
            dataset_api = project.get_dataset_api()

            dataset_api.add_tag(
                "Resources/reports/q4.pdf",
                "report_metadata",
                {"owner": "finance", "quarter": 4},
            )
            ```

        Parameters:
            path:
                Path of the dataset, folder or file, relative to the project, for example `Resources/reports/q4.pdf`.
                A path in a dataset shared into the project from another project is written `owner_project::dataset/path`.
            name: Name of the tag schema.
            value: Value of the tag: a string, number, boolean, list or dictionary that validates against the tag schema.

        Raises:
            ValueError: If `value` is `None`.
            hopsworks.client.exceptions.RestAPIError: If the path or the tag schema does not exist, the value does not validate against the schema, or the user may not write to the path.
        """
        self._send_tag_request(
            "PUT",
            path,
            "schema",
            name,
            headers={"content-type": "application/json"},
            data=tag.Tag._encode(value),
        )

    @public
    def delete_tag(self, path: str, name: str) -> None:
        """Remove a tag from a dataset, folder or file.

        Removing a tag needs the same access as attaching one with [`DatasetApi.add_tag`][hopsworks.core.dataset_api.DatasetApi.add_tag].

        Example:
            ```python
            dataset_api = project.get_dataset_api()
            dataset_api.delete_tag("Resources/reports/q4.pdf", "report_metadata")
            ```

        Parameters:
            path: Path of the dataset, folder or file, written as for [`DatasetApi.add_tag`][hopsworks.core.dataset_api.DatasetApi.add_tag].
            name: Name of the tag schema whose tag is removed.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the path does not exist or the user may not write to it.
        """
        self._send_tag_request("DELETE", path, "schema", name)

    @public
    def get_tags(self, path: str, name: str | None = None) -> dict[str, Any]:
        """Get the tags attached to a dataset, folder or file.

        Example:
            ```python
            dataset_api = project.get_dataset_api()

            all_tags = dataset_api.get_tags("Resources/reports/q4.pdf")
            report = dataset_api.get_tags("Resources/reports/q4.pdf", "report_metadata")
            ```

        Parameters:
            path: Path of the dataset, folder or file, written as for [`DatasetApi.add_tag`][hopsworks.core.dataset_api.DatasetApi.add_tag].
            name: Name of a tag schema, to get only the tag of that schema; all tags are returned when it is `None`.

        Returns:
            The tag values keyed by tag schema name, decoded from JSON.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the path does not exist, the user may not read it, or `name` is given for a path that has no such tag.
        """
        selector = ("all",) if name is None else ("schema", name)
        response = self._send_tag_request("GET", path, *selector)
        return {t.name: t.value for t in tag.Tag.from_response_json(response)}

    @deprecated("hopsworks.core.dataset_api.DatasetApi.add_tag")
    @public
    def add(self, path: str, name: str, value: Any) -> None:
        """Attach a tag to a dataset, folder or file.

        Deprecated, use [`DatasetApi.add_tag`][hopsworks.core.dataset_api.DatasetApi.add_tag] instead, which takes the same arguments.

        Parameters:
            path: Path of the dataset, folder or file.
            name: Name of the tag schema.
            value: Value of the tag, which must validate against the tag schema.
        """
        self.add_tag(path, name, value)

    @deprecated("hopsworks.core.dataset_api.DatasetApi.delete_tag")
    @public
    def delete(self, path: str, name: str) -> None:
        """Remove a tag from a dataset, folder or file.

        Deprecated, use [`DatasetApi.delete_tag`][hopsworks.core.dataset_api.DatasetApi.delete_tag] instead, which takes the same arguments.

        Parameters:
            path: Path of the dataset, folder or file.
            name: Name of the tag schema whose tag is removed.
        """
        self.delete_tag(path, name)

    # endregion

    # region File Events

    def _send_event_request(self, method: str, *path: str, **kwargs):
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "fsevents", *path]
        if method == "GET":
            kwargs["timeout"] = file_event_engine._ANSWER_S
        return _client._send_request(method, path_params, **kwargs)

    def _write_event_watch(
        self,
        method: str,
        *selector: str,
        name: str,
        path: str,
        events: Sequence[str] | None,
        suffix: str | None,
    ) -> file_event.FileEventWatch:
        return file_event.FileEventWatch.from_response_json(
            self._send_event_request(
                method,
                "rules",
                *selector,
                headers={"content-type": "application/json"},
                data=json.dumps(
                    {
                        "name": name,
                        "path": path,
                        "events": None if events is None else list(events),
                        "suffix": suffix,
                    }
                ),
            )
        )

    @public
    @usage._method_logger
    def create_event_watch(
        self,
        name: str,
        path: str,
        events: Sequence[str] | None = None,
        suffix: str | None = None,
    ) -> file_event.FileEventWatch:
        """Publish the changes of files below a directory to Kafka.

        The watch covers every change made after this call returns.
        Read the events with [`DatasetApi.read_events`][hopsworks.core.dataset_api.DatasetApi.read_events], or with any Kafka consumer from the watch's `topic`, which all members of the project can read.

        Creating a watch needs the Data owner role.
        A watch covers a dataset that the project owns, but not the `Users` dataset, where members keep private files.
        A project can have up to 100 watches, unless the administrator of the cluster has set another limit.

        Uploads keep their parts in a directory named after the file with `.temp` behind it, so no watch covers the creation, change or deletion of a directory with such a name, or of a file in one whose name is a number.

        Example:
            ```python
            import hopsworks

            project = hopsworks.login()
            dataset_api = project.get_dataset_api()

            dataset_api.create_event_watch(
                "new-invoices",
                "Resources/invoices",
                events=["created", "moved_to"],
                suffix=".pdf",
            )

            for event in dataset_api.read_events("new-invoices"):
                print(event.type, event.path)
            ```

        Parameters:
            name: Name of the watch, unique in the project: letters, digits, `_` and `-`, at most 63.
            path: The directory to cover, with everything below it, relative to the project.
            events: The types of [events][hopsworks.file_event.FileEvent] to publish: `created`, `modified`, `deleted`, `moved_from`, `moved_to`, `attributes` and `tagged`; all of them when it is `None`.
            suffix: What the name of a file has to end with, for example `.pdf`; directories are then left out.

        Returns:
            The watch.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the watch exists already, the directory does not exist or cannot be covered, the project has as many watches as it can have, or the cluster does not publish file events.
        """
        return self._write_event_watch(
            "POST", name=name, path=path, events=events, suffix=suffix
        )

    @public
    @usage._method_logger
    def update_event_watch(
        self,
        name: str,
        path: str,
        events: Sequence[str] | None = None,
        suffix: str | None = None,
    ) -> file_event.FileEventWatch:
        """Replace what a watch for file events covers.

        The watch keeps nothing of what it covered before, so give every setting it should have.

        Parameters:
            name: Name of the watch.
            path: The directory to cover, with everything below it, relative to the project.
            events: The types of events to publish; all of them when it is `None`.
            suffix: What the name of a file has to end with, or `None` for any name.

        Returns:
            The watch as it is now.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the watch does not exist, or the directory does not exist or cannot be covered.
        """
        return self._write_event_watch(
            "PUT", name, name=name, path=path, events=events, suffix=suffix
        )

    @public
    @usage._method_logger
    def get_event_watches(self) -> Sequence[file_event.FileEventWatch]:
        """Get the project's watches for file events.

        Returns:
            The watches, by name.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return file_event.FileEventWatch.from_response_json(
            self._send_event_request("GET", "rules")
        )

    @public
    @usage._method_logger
    def get_event_watch(self, name: str) -> file_event.FileEventWatch:
        """Get one of the project's watches for file events.

        Parameters:
            name: Name of the watch.

        Returns:
            The watch.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the watch does not exist.
        """
        return file_event.FileEventWatch.from_response_json(
            self._send_event_request("GET", "rules", name)
        )

    @public
    @usage._method_logger
    def delete_event_watch(self, name: str) -> None:
        """Stop publishing the changes a watch covers.

        Events that are in the topic stay there.

        Parameters:
            name: Name of the watch.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the watch does not exist, or a callback uses it.
        """
        self._send_event_request("DELETE", "rules", name)

    @public
    @usage._method_logger
    def read_events(
        self, watch: str, group: str | None = None, timeout: float | None = None
    ) -> Iterator[file_event.FileEvent]:
        """Read the events of a watch as they happen.

        Works in jobs, notebooks and deployments, and outside the cluster where Kafka can be reached.

        An event counts as read when the loop asks for the next one.
        A program that stops in the middle of an event gets it again when it runs the next time, so handling an event twice must do no harm.
        The events of one file come in order, except after a failure of a database node: an event that was held up then comes after newer ones, with a lower `sequence`.

        To have Hopsworks start a job when there are events, use [`DatasetApi.create_event_callback`][hopsworks.core.dataset_api.DatasetApi.create_event_callback] instead.

        An event of type `overflow` says that events are missing, for example because Kafka deleted them before they were read.
        List the directory in its `path` then.

        When a directory is moved to where the watch sees it, each file it holds comes as a `moved_to` of its own.
        Which files those are, and the `path` of an `overflow`, go by what the watch covers when the event is read.
        These events have no `id`, `inode` and `sequence`, and count as read together, when the loop has had the last of them.

        Example:
            ```python
            for event in dataset_api.read_events("new-invoices", timeout=60):
                if event.type == "overflow":
                    index_all(event.path)
                else:
                    index(event.path)
            ```

        Parameters:
            watch: Name of the watch.
            group:
                Programs with the same group share the events between them, and a group continues where it stopped.
                All programs of the project that read this watch are in one group when it is `None`.
                A new group starts with the oldest events in the topic.
            timeout:
                Seconds without an event after which the loop ends, counted from when Kafka lets the program read; it runs on when this is `None`.
                The events that are in the topic already are read first, however long that takes.

        Returns:
            The events, one at a time.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the watch does not exist, or is deleted while the program waits for more of its events.
            ModuleNotFoundError: If `confluent-kafka` is not installed.
            RuntimeError: If the program logs in to another project while it reads the events.
            TimeoutError: If there is a `timeout` and Kafka does not answer, or does not return the events that are in the topic.
            confluent_kafka.KafkaException: If Kafka refuses the program, or has no topic for the watch for two minutes.
        """
        check = self._login_check()
        project = client._get_instance()._project_name
        config = self._get_kafka_config()
        # Projects share the names of groups in Kafka. No watch has a dot in its name.
        config["group.id"] = f"{project}__fsevents__{watch}" + (
            f".{group}" if group else ""
        )

        def get_watch() -> file_event.FileEventWatch:
            found = self.get_event_watch(watch)
            check()
            return found

        return self._until_another_login(
            file_event_engine._FileEventEngine(
                get_watch(),
                project,
                config,
                lambda path: self._walk(path, check),
                get_watch,
            )._events(timeout),
            check,
        )

    @staticmethod
    def _login_check() -> Callable[[], None]:
        """What raises an error once the program is logged in to another project than now, in which the directories of this one's events are not listed."""

        def login() -> tuple[Any, ...]:
            _client = client._get_instance()
            return _client._host, _client._port, _client._project_id

        project = client._get_instance()._project_name
        first = login()

        def check() -> None:
            if login() != first:
                raise RuntimeError(
                    f"The program has logged in to another project since it began to read the events of {project}."
                )

        return check

    @staticmethod
    def _until_another_login(
        events: Iterator[file_event.FileEvent], check: Callable[[], None]
    ) -> Iterator[file_event.FileEvent]:
        with contextlib.closing(events):
            check()
            for event in events:
                # Another thread can have logged in while this one waited for the event.
                check()
                yield event
                check()

    @staticmethod
    def _get_kafka_config() -> dict[str, Any]:
        _client = client._get_instance()
        if _client._is_external():
            _client._ensure_pem_files()
        return kafka_api.KafkaApi().get_default_config()

    def _write_event_callback(
        self,
        method: str,
        *selector: str,
        name: str,
        watch: str | file_event.FileEventWatch,
        job: str | Job | None,
        max_events: int | None,
        max_active_runs: int | None,
        receiver: str | None,
        severity: alerts_api._SEVERITY_ARG | None,
    ) -> file_event.FileEventCallback:
        if receiver is not None:
            receiver = alerts_api.AlertsApi()._fix_receiver_name(
                receiver, client._get_instance()._project_name
            )
        return file_event.FileEventCallback.from_response_json(
            self._send_event_request(
                method,
                "callbacks",
                *selector,
                headers={"content-type": "application/json"},
                data=json.dumps(
                    {
                        "name": name,
                        "rule": watch if isinstance(watch, str) else watch.name,
                        "job": getattr(job, "name", job),
                        "maxEvents": max_events,
                        "maxActiveRuns": max_active_runs,
                        "receiver": receiver,
                        "severity": severity and severity.upper(),
                    }
                ),
            )
        )

    @public
    @usage._method_logger
    def create_event_callback(
        self,
        name: str,
        watch: str | file_event.FileEventWatch,
        job: str | Job | None = None,
        max_events: int | None = None,
        max_active_runs: int | None = None,
        receiver: str | None = None,
        severity: alerts_api._SEVERITY_ARG | None = None,
    ) -> file_event.FileEventCallback:
        """Run a job or send an alert when files change.

        Give either a `job` or a `receiver`.

        Hopsworks starts the job within a few seconds of an event of the watch, and the job reads its events with [`DatasetApi.get_callback_events`][hopsworks.core.dataset_api.DatasetApi.get_callback_events].
        While the job runs, new events wait, and the next run gets all of them together, up to `max_events`.

        Every event that is published after this call returns is given to a run.
        A run that fails is not started again by itself: run its execution again, and it has the same events.
        After an interruption of Hopsworks a second run can get the events of an earlier one, so handling an event twice must do no harm.

        The job runs as the member who creates the callback.
        A job that writes into the directory of its own watch starts itself again and again, so let it write to another one.

        An alert says how many files were created, deleted and so on, and names the first ten.
        The first one is sent within a few seconds of an event, or a few minutes after the first callback for the receiver was created.
        After it, the receiver waits before it gets the next one, which covers all that came in the meantime: an hour when it has an email address, unless the administrator has set another time, and a minute when it has none.
        The callbacks that use the same receiver share this limit, and their alerts come in one message.

        Example:
            ```python
            import hopsworks

            project = hopsworks.login()
            dataset_api = project.get_dataset_api()

            dataset_api.create_event_watch(
                "new-invoices",
                "Resources/invoices",
                events=["created", "moved_to"],
                suffix=".pdf",
            )
            dataset_api.create_event_callback(
                "index-invoices", watch="new-invoices", job="index_invoices"
            )
            dataset_api.create_event_callback(
                "tell-finance", watch="new-invoices", receiver="finance_email"
            )
            ```

        Parameters:
            name: Name of the callback, unique in the project: letters, digits, `_` and `-`, at most 63.
            watch: The watch whose events the callback acts on, or its name.
            job:
                The job to run, or its name: any type but Python apps, Docker jobs and agent evaluations.
                Ingestion jobs are started, but do not learn of their events.
            max_events:
                The most events for one run, up to 10000; 1000 when it is `None`.
                With 1, each event has a run of its own.
                A directory that is moved is one event here, with all its files.
            max_active_runs:
                The number of unfinished executions of the job, whoever started them, at which events wait, up to 100; 1 when it is `None`.
                With more than 1, the events of one file can be in two runs at the same time.
            receiver:
                The alert receiver to send an alert to instead: one of the project, with or without the project's name in front, or a global one.
            severity: Severity of the alerts: `info`, `warning` or `critical`; `info` when it is `None`.

        Returns:
            The callback.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the callback exists already, the watch, the job or the receiver does not exist, or your role does not allow you to run jobs or to create alerts.
        """
        return self._write_event_callback(
            "POST",
            name=name,
            watch=watch,
            job=job,
            max_events=max_events,
            max_active_runs=max_active_runs,
            receiver=receiver,
            severity=severity,
        )

    @public
    @usage._method_logger
    def update_event_callback(
        self,
        name: str,
        watch: str | file_event.FileEventWatch,
        job: str | Job | None = None,
        max_events: int | None = None,
        max_active_runs: int | None = None,
        receiver: str | None = None,
        severity: alerts_api._SEVERITY_ARG | None = None,
    ) -> file_event.FileEventCallback:
        """Replace what a callback does.

        It goes on with the events that no run or alert has had yet, and runs the job as the member who updates it.
        It keeps nothing of its earlier settings, so give every one it should have.

        Parameters:
            name: Name of the callback.
            watch: The watch whose events the callback acts on, or its name.
            job: The job to run, or its name.
            max_events: The most events for one run.
            max_active_runs: The number of unfinished executions of the job at which events wait.
            receiver: The alert receiver to send an alert to, instead of running a job.
            severity: Severity of the alerts.

        Returns:
            The callback as it is now.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the callback, the watch, the job or the receiver does not exist, or your role does not allow you to run jobs or to create alerts.
        """
        return self._write_event_callback(
            "PUT",
            name,
            name=name,
            watch=watch,
            job=job,
            max_events=max_events,
            max_active_runs=max_active_runs,
            receiver=receiver,
            severity=severity,
        )

    @public
    @usage._method_logger
    def get_event_callbacks(self) -> Sequence[file_event.FileEventCallback]:
        """Get the project's callbacks for file events.

        Returns:
            The callbacks, by name.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return file_event.FileEventCallback.from_response_json(
            self._send_event_request("GET", "callbacks")
        )

    @public
    @usage._method_logger
    def get_event_callback(self, name: str) -> file_event.FileEventCallback:
        """Get one of the project's callbacks for file events, with the last run and why the last attempt failed.

        Parameters:
            name: Name of the callback.

        Returns:
            The callback.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the callback does not exist.
        """
        return file_event.FileEventCallback.from_response_json(
            self._send_event_request("GET", "callbacks", name)
        )

    @public
    @usage._method_logger
    def delete_event_callback(self, name: str) -> None:
        """Stop running a job or sending alerts on file events.

        The job and its executions stay, and an execution that is running goes on.

        Parameters:
            name: Name of the callback.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the callback does not exist.
        """
        self._send_event_request("DELETE", "callbacks", name)

    @public
    @usage._method_logger
    def get_callback_events(self) -> Iterator[file_event.FileEvent]:
        """Get the events that this run of a callback's job was started for.

        Call it in the job.
        It can be called again, and in an execution that is run again, and returns the same events each time, also when the watch or the callback has changed meanwhile.

        As in [`DatasetApi.read_events`][hopsworks.core.dataset_api.DatasetApi.read_events], an event of type `overflow` says that events are missing, and each file of a directory that was moved comes as a `moved_to` of its own: those that it holds when the job reads the event.

        Example:
            ```python
            import hopsworks

            project = hopsworks.login()
            dataset_api = project.get_dataset_api()

            for event in dataset_api.get_callback_events():
                if event.type == "overflow":
                    index_all(event.path)
                else:
                    index(event.path)
            ```

        Returns:
            The events, one at a time.

        Raises:
            ValueError: If the program was not started by a callback.
            ModuleNotFoundError: If `confluent-kafka` is not installed.
            RuntimeError: If the program logs in to another project while it reads the events.
            TimeoutError: If Kafka does not return the events.
        """
        batch = file_event_engine._CallbackEventReader._batch()
        check = self._login_check()
        return self._until_another_login(
            file_event_engine._CallbackEventReader(
                file_event.FileEventWatch(
                    name=batch["rule"],
                    path=batch["path"],
                    topic=batch["topic"],
                    events=[],
                    suffix=batch.get("suffix"),
                ),
                client._get_instance()._project_name,
                self._get_kafka_config(),
                lambda path: self._walk(path, check),
            )._events(batch["topic"], batch["ranges"]),
            check,
        )

    def _walk(self, path: str, check: Callable[[], None]) -> Iterator[inode.Inode]:
        """What is below a directory, or nothing when it does not exist anymore.

        Each answer of Hopsworks is checked before it is used.
        """

        # All of a directory before the first entry: a caller that moves the files it is given would shift the pages.
        def list_all() -> list[inode.Inode]:
            try:
                return self._list_all(path)
            finally:
                check()

        try:
            entries = file_event_engine._ask_hopsworks(list_all)
        except RestAPIError as e:
            if file_event_engine._is_gone(e):
                return
            raise
        for entry in entries:
            yield entry
            if entry.dir:
                yield from self._walk(entry.path, check)

    def _list_all(self, path: str) -> list[inode.Inode]:
        """All entries of a directory, in the order of their ids, also when others are deleted while its pages are read."""
        limit = 1000
        overlap = 100
        entries: list[inode.Inode] = []
        offset = 0
        while True:
            page = self._list_entries(
                path,
                offset=offset,
                limit=limit,
                timeout=file_event_engine._ANSWER_S,
            )
            last = entries[-1]._id if entries else -1
            if offset > 0 and (not page or page[0]._id > last):
                # Entries before this page were deleted, and some that are not known yet have moved up to their places.
                offset = max(0, offset - limit // 2)
                continue
            entries += [entry for entry in page if entry._id > last]
            if len(page) < limit:
                return entries
            # Some of this page again: the next one has to begin with an entry that is known.
            offset += limit - overlap

    # endregion
