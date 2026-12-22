#
#   Copyright 2020 Logical Clocks AB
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

import asyncio
import concurrent.futures
import contextlib
import inspect
import itertools
import json
import logging
import os
import re
import shutil
import sys
import threading
import time
import warnings
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urljoin, urlparse

import humps
from hopsworks_apigen import also_available_as
from hopsworks_common import client
from hopsworks_common.client.exceptions import (
    FeatureStoreException,
    JobException,
    ModelRegistryException,
)
from hopsworks_common.constants import MODEL, MODEL_REGISTRY, PREDICTOR, Default
from hopsworks_common.core.constants import HAS_PANDAS
from hopsworks_common.git_file_status import GitFileStatus
from six import string_types


def _pandas():
    """pandas, if something has imported it; else None.

    A pandas object can only exist once pandas is imported, so the isinstance
    checks below need nothing more, and ``import hopsworks`` no longer pays the
    ~0.4 s pandas import for callers that never use a DataFrame.
    """
    return sys.modules.get("pandas") if HAS_PANDAS else None


FEATURE_STORE_NAME_SUFFIX = "_featurestore"


if TYPE_CHECKING:
    from collections.abc import Callable

    import pandas as pd
    from hsfs import feature_group


@also_available_as("hopsworks.util.Encoder", "hsml.util.Encoder")
class Encoder(json.JSONEncoder):
    def default(self, o: Any) -> dict[str, Any]:
        try:
            return o.to_dict()
        except AttributeError:
            return super().default(o)


@also_available_as("hsml.util.NumpyEncoder")
class NumpyEncoder(json.JSONEncoder):
    """Special json encoder for numpy types.

    Note that some numpy types doesn't have native python equivalence, hence json.dumps will raise TypeError.
    In this case, you'll need to convert your numpy types into its closest python equivalence.
    """

    def _convert(self, obj):
        import base64

        import numpy as np

        def encode_binary(x):
            return base64.encodebytes(x).decode("ascii")

        if isinstance(obj, np.ndarray):
            if obj.dtype == np.object_:
                return [self._convert(x)[0] for x in obj.tolist()]
            if obj.dtype == np.bytes_:
                return np.vectorize(encode_binary)(obj), True
            return obj.tolist(), True

        pd = _pandas()
        if isinstance(obj, datetime) or (
            pd is not None and isinstance(obj, pd.Timestamp)
        ):
            return obj.isoformat(), True
        if isinstance(obj, (bytes, bytearray)):
            return encode_binary(obj), True
        if isinstance(obj, np.generic):
            return obj.item(), True
        if isinstance(obj, np.datetime64):
            return np.datetime_as_string(obj), True
        return obj, False

    def default(self, obj):  # pylint: disable=E0202
        res, converted = self._convert(obj)
        if converted:
            return res
        return super().default(obj)


VALID_EMBEDDING_TYPE = {
    "array<int>",
    "array<bigint>",
    "array<float>",
    "array<double>",
}


@also_available_as("hopsworks.util._validate_embedding_feature_type")
def _validate_embedding_feature_type(embedding_index, schema):
    if not embedding_index or not schema:
        return
    feature_type_map = {feat.name: feat.type for feat in schema}
    for embedding in embedding_index.get_embeddings():
        feature_type = feature_type_map.get(embedding.name)
        if feature_type not in VALID_EMBEDDING_TYPE:
            raise FeatureStoreException(
                f"Provide feature `{embedding.name}` has type `{feature_type}`, "
                f"but requires one of the following: {', '.join(VALID_EMBEDDING_TYPE)}"
            )
        data_type = getattr(embedding, "data_type", None)
        if data_type in ("byte", "binary") and feature_type not in (
            "array<int>",
            "array<bigint>",
        ):
            raise FeatureStoreException(
                f"Embedding feature `{embedding.name}` has data_type `{data_type}`, so it must be an array of integers "
                f"from -128 to 127 of type array<int> or array<bigint>, but has type `{feature_type}`."
            )


@also_available_as("hopsworks.util._autofix_feature_name")
def _autofix_feature_name(name: str, warn: bool = False) -> str:
    # replace spaces with underscores and enforce lower case
    if warn and _contains_uppercase(name):
        warnings.warn(
            f"The feature name `{name}` contains upper case letters. "
            "Feature names are sanitized to lower case in the feature store.",
            stacklevel=1,
        )
    if warn and _contains_whitespace(name):
        warnings.warn(
            f"The feature name `{name}` contains spaces. "
            "Feature names are sanitized to use underscore '_' in the feature store.",
            stacklevel=1,
        )
    return name.lower().replace(" ", "_")


def _contains_uppercase(name: str) -> bool:
    return any(re.finditer("[A-Z]", name))


def _contains_whitespace(name: str) -> bool:
    return " " in name


@also_available_as("hopsworks.util._feature_group_name")
def _feature_group_name(
    feature_group,  #  FeatureGroup | ExternalFeatureGroup | SpineGroup
) -> str:
    return feature_group.name + "_" + str(feature_group.version)


@also_available_as("hopsworks.util._append_feature_store_suffix")
def _append_feature_store_suffix(name: str) -> str:
    name = name.lower()
    if name.endswith(FEATURE_STORE_NAME_SUFFIX):
        return name
    return name + FEATURE_STORE_NAME_SUFFIX


@also_available_as("hopsworks.util._strip_feature_store_suffix")
def _strip_feature_store_suffix(name: str) -> str:
    name = name.lower()
    if name.endswith(FEATURE_STORE_NAME_SUFFIX):
        return name[: -1 * len(FEATURE_STORE_NAME_SUFFIX)]
    return name


@also_available_as("hopsworks.util._get_dataset_type")
def _get_dataset_type(path: str) -> Literal["HIVEDB", "DATASET"]:
    if re.match(r"^(?:hdfs://|)/apps/hive/warehouse/*", path):
        return "HIVEDB"
    return "DATASET"


def _extract_zip(zip_path: str) -> str:
    """Extract a zip file into a sibling directory and return the directory path.

    The zip is extracted to a directory with the ``.zip`` suffix removed.
    The operation is idempotent — if the directory already exists, extraction
    is skipped.

    Parameters:
        zip_path: Path to the zip file to extract.

    Returns:
        The path to the directory containing the extracted contents.
    """
    import zipfile

    extract_dir = zip_path.rsplit(".", 1)[0]
    if not os.path.isdir(extract_dir):
        os.makedirs(extract_dir, exist_ok=True)
        with zipfile.ZipFile(zip_path, "r") as zf:
            zf.extractall(extract_dir)
    return extract_dir


@also_available_as("hopsworks.util._check_timestamp_format_from_date_string")
def _check_timestamp_format_from_date_string(input_date: str) -> tuple[str, str]:
    date_format_patterns = {
        r"^([0-9]{4})([0-9]{2})([0-9]{2})$": "%Y%m%d",
        r"^([0-9]{4})([0-9]{2})([0-9]{2})([0-9]{2})$": "%Y%m%d%H",
        r"^([0-9]{4})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{2})$": "%Y%m%d%H%M",
        r"^([0-9]{4})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{2})$": "%Y%m%d%H%M%S",
        r"^([0-9]{4})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{3})$": "%Y%m%d%H%M%S%f",
        r"^([0-9]{4})([0-9]{2})([0-9]{2})T([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{6})Z$": "ISO",
        # ISO-8601 with milliseconds, which is what the backend itself emits: the REST
        # layer serializes every date as ``yyyy-MM-dd'T'HH:mm:ss.SSSXXX``, so a value
        # read straight back off a DTO (``FeatureGroup.created``, e.g.
        # ``2026-09-21T13:04:38.000Z``) has three fractional digits and matched neither
        # the six-digit pattern above nor the no-fraction one below.
        r"^([0-9]{4})([0-9]{2})([0-9]{2})T([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{3})Z$": "ISO",
        # ISO-8601 without fractional seconds. The job scheduler injects
        # HOPS_START_TIME / HOPS_END_TIME as e.g. ``2026-06-01T10:17:16Z`` (no
        # microseconds), which the %f-mandatory pattern above rejects, so a
        # plain fg.read() in a scheduled job blew up where it passed interactively.
        r"^([0-9]{4})([0-9]{2})([0-9]{2})T([0-9]{2})([0-9]{2})([0-9]{2})Z$": "ISO",
    }
    normalized_date = (
        input_date.replace("/", "")
        .replace("-", "")
        .replace(" ", "")
        .replace(":", "")
        .replace(".", "")
    )

    date_format = None
    for pattern in date_format_patterns:
        date_format_pattern = re.match(pattern, normalized_date)
        if date_format_pattern:
            date_format = date_format_patterns[pattern]
            break

    if date_format is None:
        raise ValueError(
            "Unable to identify format of the provided date value : " + input_date
        )

    return normalized_date, date_format


@also_available_as("hopsworks.util._get_timestamp_from_date_string")
def _get_timestamp_from_date_string(input_date: str) -> int:
    norm_input_date, date_format = _check_timestamp_format_from_date_string(input_date)
    try:
        if date_format != "ISO":
            date_time = datetime.strptime(norm_input_date, date_format)
        else:
            date_time = datetime.fromisoformat(input_date[:-1])
    except ValueError as err:
        raise ValueError(
            "Unable to parse the normalized input date value : "
            + norm_input_date
            + " with format "
            + date_format
        ) from err
    if date_time.tzinfo is None:
        date_time = date_time.replace(tzinfo=timezone.utc)
    return int(float(date_time.timestamp()) * 1000)


@also_available_as("hopsworks.util._get_hudi_datestr_from_timestamp")
def _get_hudi_datestr_from_timestamp(timestamp: int) -> str:
    return datetime.fromtimestamp(timestamp / 1000, timezone.utc).strftime(
        "%Y%m%d%H%M%S%f"
    )[:-3]


@also_available_as("hopsworks.util._get_delta_datestr_from_timestamp")
def _get_delta_datestr_from_timestamp(timestamp: int) -> str:
    # It does not work to add the Z in the strftime function
    return (
        datetime.fromtimestamp(timestamp / 1000, timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S.%f"
        )[:-3]
        + "Z"
    )


@also_available_as("hopsworks.util._convert_event_time_to_timestamp")
def _convert_event_time_to_timestamp(
    event_time: str
    | pd._libs.tslibs.timestamps.Timestamp
    | datetime
    | date
    | int
    | None,
) -> int | None:
    if not event_time:
        return None
    if isinstance(event_time, str):
        return _get_timestamp_from_date_string(event_time)
    if hasattr(event_time, "to_pydatetime"):
        # only pandas Timestamp has to_pydatetime method out of the accepted event_time types
        # convert to unix epoch time in milliseconds.
        event_time = event_time.to_pydatetime()
        # convert to unix epoch time in milliseconds.
        if event_time.tzinfo is None:
            event_time = event_time.replace(tzinfo=timezone.utc)
        return int(event_time.timestamp() * 1000)
    if isinstance(event_time, datetime):
        # convert to unix epoch time in milliseconds.
        if event_time.tzinfo is None:
            event_time = event_time.replace(tzinfo=timezone.utc)
        return int(event_time.timestamp() * 1000)
    if isinstance(event_time, date):
        # convert to unix epoch time in milliseconds.
        event_time = datetime(*event_time.timetuple()[:7])
        if event_time.tzinfo is None:
            event_time = event_time.replace(tzinfo=timezone.utc)
        return int(event_time.timestamp() * 1000)
    if isinstance(event_time, int):
        if event_time == 0:
            raise ValueError("Event time should be greater than 0.")
        # jdbc supports timestamp precision up to second only.
        if len(str(event_time)) <= 10:
            event_time = event_time * 1000
        return event_time
    raise ValueError(
        "Given event time should be in `datetime`, `date`, `str` or `int` type"
    )


@also_available_as("hopsworks.util._get_hostname_replaced_url")
def _get_hostname_replaced_url(sub_path: str) -> str:
    """Construct and return an url with public hopsworks hostname and sub path.

    Parameters:
        sub_path: URL sub-path after base URL.

    Returns:
        href url.
    """
    href = urljoin(client._get_instance()._base_url, sub_path)
    url_parsed = client._get_instance()._replace_public_host(urlparse(href))
    return url_parsed.geturl()


def _get_app_proxy_url(app_url: str) -> str:
    """Return the address people open an app at, from the path the backend reports for it.

    The host is the public one, not the address this client reached the backend at: inside the cluster that is a service name no browser resolves.

    Parameters:
        app_url: The app's path under the Hopsworks REST API, with or without the `hopsworks-api/` prefix, or an absolute URL, which is returned as it is.

    Returns:
        The URL of the app.
    """
    app_url = app_url.lstrip("/")
    if app_url.startswith(("http://", "https://")):
        return app_url
    if not app_url.startswith("hopsworks-api/"):
        app_url = "hopsworks-api/" + app_url
    return _get_hostname_replaced_url("/" + app_url)


@also_available_as("hopsworks.util._verify_attribute_key_names")
def _verify_attribute_key_names(
    feature_group_obj,  #  FeatureGroup | ExternalFeatureGroup | SpineGroup
    external_feature_group: bool = False,
) -> None:
    feature_names = {feat.name for feat in feature_group_obj.columns}
    # With no columns every key check below finds its key missing, so each one blames the
    # key the caller did give rather than the schema that is not there.
    if not feature_names:
        raise FeatureStoreException(
            f"Feature group '{feature_group_obj.name}' has no features,"
            " so its keys cannot be verified."
            " Pass the schema explicitly as `features`,"
            " or a dataframe to infer it from."
        )
    if feature_group_obj.primary_key:
        diff = set(feature_group_obj.primary_key) - feature_names
        if diff:
            raise FeatureStoreException(
                f"Provided primary key(s) {','.join(diff)} doesn't exist in feature dataframe"
            )

    if (
        feature_group_obj.event_time
        and feature_group_obj.event_time not in feature_names
    ):
        raise FeatureStoreException(
            f"Provided event_time feature {feature_group_obj.event_time} doesn't exist in feature dataframe"
        )

    if not external_feature_group:
        if feature_group_obj.partition_key:
            diff = set(feature_group_obj.partition_key) - feature_names
            if diff:
                raise FeatureStoreException(
                    f"Provided partition key(s) {','.join(diff)} doesn't exist in feature dataframe"
                )

        if (
            feature_group_obj.hudi_precombine_key
            and feature_group_obj.hudi_precombine_key not in feature_names
        ):
            raise FeatureStoreException(
                f"Provided hudi precombine key {feature_group_obj.hudi_precombine_key} "
                f"doesn't exist in feature dataframe"
            )


@also_available_as("hopsworks.util._get_job_url")
def _get_job_url(href: str) -> str:
    """Use the endpoint returned by the API to construct the UI url for jobs.

    Parameters:
        href: The endpoint returned by the API.

    Returns:
        The UI url for the job.
    """
    url = urlparse(href)
    url_splits = url.path.split("/")
    project_id = url_splits[4]
    job_name = url_splits[6]
    ui_url = url._replace(path=f"p/{project_id}/jobs/named/{job_name}/executions")
    ui_url = client._get_instance()._replace_public_host(ui_url)
    return ui_url.geturl()


@also_available_as("hopsworks.util._loading_animation")
def _loading_animation(message: str, stop_event: threading.Event) -> None:
    for char in itertools.cycle([".", "..", "...", ""]):
        if stop_event.is_set():
            break
        print(f"{message}{char}   ", end="\r")
        time.sleep(0.5)


@also_available_as("hopsworks.util._run_with_loading_animation")
def _run_with_loading_animation(message: str, func: Callable, *args, **kwargs) -> Any:
    stop_event = threading.Event()
    t = threading.Thread(
        target=_loading_animation,
        args=(
            message,
            stop_event,
        ),
    )
    t.daemon = True
    t.start()
    start = time.time()
    end = None

    try:
        result = func(*args, **kwargs)
        end = time.time()
        return result
    finally:
        # Stop the animation and print the "Finished Querying" message
        stop_event.set()
        t.join()
        if not end:
            print(f"\rError: {message}           ", end="\n")
        else:
            print(f"\rFinished: {message} ({(end - start):.2f}s) ", end="\n")


@also_available_as("hopsworks.util._get_feature_group_url")
def _get_feature_group_url(feature_store_id: int, feature_group_id: int) -> str:
    sub_path = (
        "/p/"
        + str(client._get_instance()._project_id)
        + "/fs/"
        + str(feature_store_id)
        + "/fg/"
        + str(feature_group_id)
    )
    return _get_hostname_replaced_url(sub_path)


@also_available_as("hopsworks.util._get_feature_monitoring_url")
def _get_feature_monitoring_url(
    feature_store_id: int,
    feature_monitoring_config_id: int,
    feature_group_id: int | None = None,
    feature_view_name: str | None = None,
    feature_view_version: int | None = None,
) -> str:
    """Build the public URL for a feature monitoring config detail page.

    Dispatches on the parent entity: feature group configs land on the FG's
    feature-monitoring page, feature view configs land on the FV's page.

    Parameters:
        feature_store_id: Id of the feature store owning the config.
        feature_monitoring_config_id: Id of the feature monitoring config.
        feature_group_id: Id of the parent feature group, if any.
        feature_view_name: Name of the parent feature view, if any.
        feature_view_version: Version of the parent feature view, if any.

    Returns:
        The public URL, or an empty string if the config is not associated
        with either parent.
    """
    project_id = client._get_instance()._project_id
    if feature_group_id is not None:
        sub_path = (
            "/p/"
            + str(project_id)
            + "/fs/"
            + str(feature_store_id)
            + "/fg/"
            + str(feature_group_id)
            + "/feature-monitoring/"
            + str(feature_monitoring_config_id)
        )
    elif feature_view_name is not None and feature_view_version is not None:
        sub_path = (
            "/p/"
            + str(project_id)
            + "/fs/"
            + str(feature_store_id)
            + "/fv/"
            + str(feature_view_name)
            + "/version/"
            + str(feature_view_version)
            + "/feature-monitoring/"
            + str(feature_monitoring_config_id)
        )
    else:
        return ""
    return _get_hostname_replaced_url(sub_path)


@also_available_as("hopsworks.util._is_runtime_notebook")
def _is_runtime_notebook():
    return "ipykernel" in sys.modules


@also_available_as("hopsworks.util.VersionWarning", "hsml.util.VersionWarning")
class VersionWarning(Warning):
    pass


@also_available_as("hsml.util.ProvenanceWarning")
class ProvenanceWarning(Warning):
    pass


@also_available_as("hopsworks.util.KnativeModeWarning", "hsml.util.KnativeModeWarning")
class KnativeModeWarning(Warning):
    """Warning about Knative mode, shown on every occurrence.

    A `DeprecationWarning` is hidden unless it is attributed to `__main__`, which would hide a notice raised while loading a deployment.
    """


_KNATIVE_CONVERSION_RECIPE = (
    "To convert a deployment to Standard mode, set deployment.knative_mode = False "
    "and call deployment.save() while it is stopped. "
    "A running deployment is stopped first with deployment.stop() and started again "
    "with deployment.start(); a stopped one stays stopped."
)


_SDK_PACKAGES = ("hopsworks", "hopsworks_common", "hsfs", "hsml")


def _is_sdk_module(module_name: str) -> bool:
    return any(
        module_name == package or module_name.startswith(package + ".")
        for package in _SDK_PACKAGES
    )


def _warn_knative_mode_deprecated(direct_calls_only: bool = False) -> None:
    """Warn that Knative mode is deprecated, attributed to the user's call.

    Must be called directly from the public method or property setter the user called.
    The usage-logging wrapper around public methods is skipped when attributing the warning.

    Parameters:
        direct_calls_only: Warn only when the caller is outside the SDK.
            The predictor factories pass it, since the SDK methods that delegate to them have already warned.
    """
    stacklevel = 3
    frame = sys._getframe(stacklevel - 1)
    while frame.f_globals.get("__name__") == "hopsworks_common.usage":
        stacklevel += 1
        frame = frame.f_back
    if direct_calls_only and _is_sdk_module(frame.f_globals.get("__name__", "")):
        return
    warnings.warn(
        "Knative mode (knative_mode=True) is deprecated since 5.3 and will be removed in 5.4; "
        "new deployments run in Standard mode, and 5.3 clusters refuse Knative mode unless an administrator allows it. "
        + _KNATIVE_CONVERSION_RECIPE,
        DeprecationWarning,
        stacklevel=stacklevel,
    )


def _warn_knative_deployment_loaded(name: str) -> None:
    """Warn that a loaded deployment runs in Knative mode, which is deprecated."""
    warnings.warn(
        f"Deployment '{name}' runs in Knative mode, which is deprecated since 5.3 and will be removed in 5.4. "
        + _KNATIVE_CONVERSION_RECIPE,
        KnativeModeWarning,
        stacklevel=3,
    )


@also_available_as("hopsworks.util.JobWarning")
class JobWarning(Warning):
    pass


@also_available_as("hopsworks.util.StorageWarning")
class StorageWarning(Warning):
    pass


@also_available_as("hopsworks.util.StatisticsWarning")
class StatisticsWarning(Warning):
    pass


@also_available_as("hopsworks.util.ValidationWarning")
class ValidationWarning(Warning):
    pass


@also_available_as("hopsworks.util.FeatureGroupWarning")
class FeatureGroupWarning(Warning):
    pass


@also_available_as("hopsworks.util._convert_to_abs")
def _convert_to_abs(path, current_proj_name):
    abs_project_prefix = f"/Projects/{current_proj_name}"
    if not path.startswith(abs_project_prefix):
        return abs_project_prefix + "/" + path
    return path


def _convert_to_project_rel_path(path, current_proj_name):
    abs_project_prefix = f"/Projects/{current_proj_name}"
    if path.startswith(abs_project_prefix):
        return path.replace(abs_project_prefix, "")
    return path


def _hopsfs_path(path: str, project_name: str) -> str | None:
    """Where HopsFS holds the local file or folder `path`, relative to the project; None when it is not a file of the project on a HopsFS mount.

    Parameters:
        path: The local path, absolute or relative to the working directory; it need not exist.
        project_name: The project's name.
    """
    location = _hopsfs_location(path, project_name)
    own = f"/Projects/{project_name}/"
    if location is None or not f"{location}/".startswith(own):
        return None
    return location[len(own) :]


def _shared_dataset_path(path: str) -> str | None:
    """The `/Projects/<project>/<dataset>/...` of a local `path` in a dataset that another project shared; None for any other path.

    Hopsworks names the folder where a pod shows these datasets, `<folder>/<project>/<dataset>`, in `SHARED_DATASETS_DIR`.
    """
    folder = os.environ.get("SHARED_DATASETS_DIR")
    if not folder:
        return None
    folder, path = os.path.realpath(folder), os.path.realpath(path)
    if not path.startswith(folder + "/"):
        return None
    return "/Projects" + path[len(folder) :]


def _hopsfs_location(path: str, project_name: str) -> str | None:
    """Where HopsFS holds the local file or folder `path`, as `/Projects/<its project>/...`; None when no HopsFS mount serves it.

    The mount table decides, not the text of the path: a sandbox can hold a local folder under `/Projects/<project>/`
    beside the mount, and a folder of the mount can be bound to another place. Without a mount table (macOS) a path
    under `/Projects/<project>/` counts as HopsFS.

    Parameters:
        path: The local path, absolute or relative to the working directory; it need not exist.
        project_name: The name of the project that is mounted.
    """
    path = os.path.realpath(path)
    try:
        with open("/proc/self/mountinfo", encoding="utf-8", errors="replace") as f:
            table = f.read().rstrip("\n").split("\n")
    except OSError:
        return path if path.startswith(f"/Projects/{project_name}/") else None
    root, point, kind = "/", "", ""
    for line in table:
        mount, _, system = line.partition(" - ")
        # Spaces and the like stand as octal escapes.
        at, on = (
            re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), part)
            for part in mount.split(" ")[3:5]
        )
        # The deepest mount point serves the path, and of two at one place the later.
        if len(on) >= len(point) and (path + "/").startswith(on.rstrip("/") + "/"):
            root, point, kind = at, on, system.split(" ")[0]
    if kind != "fuse.hopsfs":
        return None
    inside = os.path.normpath(f"{root}/{path[len(point) :]}").strip("/")
    if point == MODEL_REGISTRY.HOPSFS_MOUNT_PREFIX_BASE:
        # The cluster-wide mount holds every project under its name.
        return f"/Projects/{inside}"
    return _shared_dataset_path(path) or f"/Projects/{project_name}/{inside}"


def _refuse_local_path(path: str, project_name: str, instead: str) -> None:
    """Raise when a path that Hopsworks reads from HopsFS stands on this machine's own disk.

    Parameters:
        path: The path, absolute or relative to the project.
        project_name: The project's name.
        instead: The command that uploads the file.

    Raises:
        ValueError: If the file is local.
    """
    path = _convert_to_abs(path, project_name)
    if os.path.exists(path) and _hopsfs_path(path, project_name) is None:
        raise ValueError(
            f"{path} is a file on this machine's own disk, and Hopsworks reads it from HopsFS. "
            f"Use `{instead}`, which uploads it, or put a copy in Resources and give that path."
        )


@also_available_as("hopsworks.util._validate_job_conf")
def _validate_job_conf(config, project_name):
    # User is required to set the appPath programmatically after getting the
    # configuration. Docker, ingestion and agent jobs carry no script: an agent
    # task's instructions are its `prompt`.
    if (
        config["type"]
        not in (
            "dockerJobConfiguration",
            "ingestionJobConfiguration",
            "agentJobConfiguration",
        )
        and "appPath" not in config
    ):
        raise JobException("'appPath' not set in job configuration")
    if "appPath" in config and not config["appPath"].startswith("hdfs://"):
        _refuse_local_path(
            config["appPath"], project_name, "hops job deploy <name> <file>"
        )
        config["appPath"] = "hdfs://" + _convert_to_abs(config["appPath"], project_name)

    # If PYSPARK application set the mainClass, if SPARK validate there is a mainClass set
    if config["type"] == "sparkJobConfiguration":
        if config["appPath"].endswith(".py") or config["appPath"].endswith(".ipynb"):
            config["mainClass"] = "org.apache.spark.deploy.PythonRunner"
        elif "mainClass" not in config:
            raise JobException("'mainClass' needs to be set in the job configuration")

    return config


@also_available_as("hopsworks.util._convert_git_status_to_files")
def _convert_git_status_to_files(files):
    # Convert GitFileStatus to list of file paths
    if isinstance(files[0], GitFileStatus):
        tmp_files = []
        for file_status in files:
            tmp_files.append(file_status.file)
        files = tmp_files

    return files


@also_available_as("hopsworks.util._is_interactive")
def _is_interactive():
    import __main__ as main

    return not hasattr(main, "__file__")


# Model registry

# - schema and types


@also_available_as("hsml.util._set_model_class")
def _set_model_class(model):
    from hsml.llm.model import Model as LLMModel
    from hsml.model import Model as BaseModel
    from hsml.python.model import Model as PyModel
    from hsml.sklearn.model import Model as SkLearnModel
    from hsml.tensorflow.model import Model as TFModel
    from hsml.torch.model import Model as TorchModel
    from hsml.triton.model import Model as TritonModel

    if "href" in model:
        _ = model.pop("href")
    if "type" in model:  # backwards compatibility
        _ = model.pop("type")
    if "tags" in model:
        _ = model.pop("tags")  # tags are always retrieved from backend

    if "framework" not in model:
        return BaseModel(**model)

    framework = model.pop("framework")
    if framework == MODEL.FRAMEWORK_TENSORFLOW:
        return TFModel(**model)
    if framework == MODEL.FRAMEWORK_TORCH:
        return TorchModel(**model)
    if framework == MODEL.FRAMEWORK_SKLEARN:
        return SkLearnModel(**model)
    if framework == MODEL.FRAMEWORK_PYTHON:
        return PyModel(**model)
    if framework == MODEL.FRAMEWORK_LLM:
        return LLMModel(**model)
    if framework == MODEL.FRAMEWORK_TRITON:
        return TritonModel(**model)
    raise ValueError(f"framework {str(framework)} is not a supported framework")


@also_available_as("hsml.util._input_example_to_json")
def _input_example_to_json(input_example):
    import numpy as np

    if isinstance(input_example, np.ndarray):
        if input_example.size > 0:
            return _handle_tensor_input(input_example)
        raise ValueError(
            f"input_example of type {type(input_example)} can not be empty"
        )
    if isinstance(input_example, dict):
        return _handle_dict_input(input_example)
    return _handle_dataframe_input(input_example)


@also_available_as("hsml.util._handle_tensor_input")
def _handle_tensor_input(input_tensor):
    return input_tensor.tolist()


@also_available_as("hsml.util._handle_dataframe_input")
def _handle_dataframe_input(input_ex):
    pd = _pandas()
    if pd is not None and isinstance(input_ex, pd.DataFrame):
        if not input_ex.empty:
            return input_ex.iloc[0].tolist()
        raise ValueError(f"input_example of type {type(input_ex)} can not be empty")
    if pd is not None and isinstance(input_ex, pd.Series):
        if not input_ex.empty:
            return input_ex.tolist()
        raise ValueError(f"input_example of type {type(input_ex)} can not be empty")
    if isinstance(input_ex, list):
        if len(input_ex) > 0:
            return input_ex
        raise ValueError(f"input_example of type {type(input_ex)} can not be empty")
    raise TypeError(f"{type(input_ex)} is not a supported input example type")


@also_available_as("hsml.util._handle_dict_input")
def _handle_dict_input(input_ex):
    return input_ex


# - artifacts


@also_available_as("hsml.util._compress")
def _compress(archive_out_path, archive_name, path_to_archive):
    if os.path.isdir(path_to_archive):
        return shutil.make_archive(
            os.path.join(archive_out_path, archive_name), "gztar", path_to_archive
        )
    return shutil.make_archive(
        os.path.join(archive_out_path, archive_name),
        "gztar",
        os.path.dirname(path_to_archive),
        os.path.basename(path_to_archive),
    )


@also_available_as("hsml.util._decompress")
def _decompress(archive_file_path, extract_dir=None):
    return shutil.unpack_archive(archive_file_path, extract_dir=extract_dir)


# - export models


@also_available_as("hsml.util._validate_metrics")
def _validate_metrics(metrics):
    if metrics is not None:
        if not isinstance(metrics, dict):
            raise TypeError(
                f"provided metrics is of instance {type(metrics)}, expected a dict"
            )

        for metric in metrics:
            # Validate key is a string
            if not isinstance(metric, string_types):
                raise TypeError(
                    f"provided metrics key is of instance {type(metric)}, expected a string"
                )
            # Validate value is a number
            try:
                float(metrics[metric])
            except ValueError as err:
                raise ValueError(
                    f"{str(metrics[metric])} is not a number, only numbers can be attached as metadata for models."
                ) from err


def _validate_model_name(name: str):
    """Validate model name contains only alphanumeric characters and underscores.

    Parameters:
        name: The model name to validate.

    Raises:
        ModelRegistryException: If the model name contains invalid characters.
    """
    if not re.fullmatch(r"[a-zA-Z0-9_]+", name):
        raise ModelRegistryException(
            f"Invalid model name '{name}'. Model name must contain only alphanumeric characters "
            "and underscores (regex: [a-zA-Z0-9_]+)."
        )


# Model serving


@also_available_as("hsml.util._get_predictor_for_model")
def _get_predictor_for_model(model, **kwargs):
    from hsml.llm.model import Model as LLMModel
    from hsml.llm.predictor import Predictor as vLLMPredictor
    from hsml.model import Model as BaseModel
    from hsml.predictor import Predictor as BasePredictor
    from hsml.python.model import Model as PyModel
    from hsml.python.predictor import Predictor as PyPredictor
    from hsml.sklearn.model import Model as SkLearnModel
    from hsml.sklearn.predictor import Predictor as SkLearnPredictor
    from hsml.tensorflow.model import Model as TFModel
    from hsml.tensorflow.predictor import Predictor as TFPredictor
    from hsml.torch.model import Model as TorchModel
    from hsml.torch.predictor import Predictor as TorchPredictor
    from hsml.triton.model import Model as TritonModel
    from hsml.triton.predictor import Predictor as TritonPredictor

    if not isinstance(model, BaseModel):
        raise ValueError(
            f"model is of type {type(model)}, but an instance of {BaseModel} class is expected"
        )

    if type(model) is TFModel:
        return TFPredictor(**kwargs)
    if type(model) is TorchModel:
        return TorchPredictor(**kwargs)
    if type(model) is SkLearnModel:
        return SkLearnPredictor(**kwargs)
    if type(model) is PyModel:
        return PyPredictor(**kwargs)
    if type(model) is LLMModel:
        return vLLMPredictor(**kwargs)
    if type(model) is TritonModel:
        return TritonPredictor(**kwargs)
    if type(model) is BaseModel:
        return BasePredictor(  # python as default framework and model server
            model_framework=MODEL.FRAMEWORK_PYTHON,
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            **kwargs,
        )
    raise TypeError(
        f"model is of type {type(model)}, but an instance of {BaseModel} class is expected"
    )


def _get_predictor_for_server(name: str, script_file: str, **kwargs):
    from hsml.python.endpoint import Endpoint as PyEndpoint

    return PyEndpoint(name=name, script_file=script_file, **kwargs)


# General


_LLM_PICK_SOURCES = ("PROJECT", "SHARED", "EXTERNAL")


def _normalize_llm_pick(llm: dict | None, allow_default: bool = False) -> dict | None:
    """Validate an `llm` pick and return it as `{"source", "id"}`.

    A `DEFAULT` source stands for following the project default.
    It is returned as `{"source": "DEFAULT"}` when `allow_default` is set and as `None` otherwise.
    """
    if llm is None:
        return None
    if not isinstance(llm, dict):
        raise ValueError(
            'llm must be a dict {"source": "PROJECT" | "SHARED" | "EXTERNAL", "id": str}.'
        )
    source = str(llm.get("source") or "").upper()
    if source == "DEFAULT":
        return {"source": "DEFAULT"} if allow_default else None
    if source not in _LLM_PICK_SOURCES:
        raise ValueError(
            f"llm source must be one of {', '.join(_LLM_PICK_SOURCES)}, got {llm.get('source')!r}."
        )
    if not llm.get("id"):
        raise ValueError("llm needs an id.")
    return {"source": source, "id": str(llm["id"])}


@also_available_as("hsml.util._pretty_print")
def _pretty_print(obj):
    if isinstance(obj, list):
        for logs in obj:
            _pretty_print(logs)
    else:
        json_decamelized = humps.decamelize(obj.to_dict())
        print(json.dumps(json_decamelized, indent=4, sort_keys=True))


@also_available_as("hsml.util._get_members")
def _get_members(cls, prefix=None):
    for m in inspect.getmembers(cls, lambda m: not (inspect.isroutine(m))):
        n = m[0]  # name
        if (prefix is not None and n.startswith(prefix)) or (
            prefix is None and not (n.startswith("__") and n.endswith("__"))
        ):
            yield m[1]  # value


# - json


def _extract_field_from_json(obj, fields, default=None, as_instance_of=None):
    if isinstance(fields, list):
        for field in fields:
            value = _extract_field_from_json(obj, field, default, as_instance_of)
            if value is not None:
                break
    else:
        value = obj.pop(fields) if fields in obj else default
        if as_instance_of is not None:
            if isinstance(value, list):
                # if the field is a list, get all obj
                value = [
                    _get_obj_from_json(obj=subvalue, cls=as_instance_of)
                    for subvalue in value
                ]
            else:
                # otherwise, get single obj
                value = _get_obj_from_json(obj=value, cls=as_instance_of)
    return value


@also_available_as("hsml.util._get_obj_from_json")
def _get_obj_from_json(obj, cls):
    if obj is not None:
        if isinstance(obj, cls):
            return obj
        if isinstance(obj, dict):
            return cls.from_json(obj)
        if isinstance(obj, Default):
            return cls()
        raise ValueError(
            f"Object of type {type(obj)} cannot be converted to class {cls}"
        )
    return obj


@also_available_as("hsml.util._feature_view_to_json")
def _feature_view_to_json(obj):
    if obj is None:
        return None
    import importlib.util

    if importlib.util.find_spec("hsfs"):
        from hsfs import feature_view

        if isinstance(obj, feature_view.FeatureView):
            import json

            import humps

            return humps.camelize(json.loads(obj.json()))
    return None


def _generate_fully_qualified_feature_name(
    feature_group: feature_group.FeatureGroup, feature_name: str
) -> str:
    """Generate the fully qualified feature name for a feature.

    The fully qualified name is created by concatenating the project name, feature group name, feature group version and feature name.

    Parameters:
        feature_group: The feature group object the feature belongs to.
        feature_name: The name of the feature.

    Returns:
        The fully qualified feature name.
    """
    return f"{feature_group._get_project_name()}_{feature_group.name}_{feature_group.version}_{feature_name}"


def _check_missing_mandatory_tags(
    missing_mandatory_tags: list[dict[str, Any]] | None,
    message: str = "Missing mandatory tags",
) -> None:
    """Warn about mandatory tags that a fetched entity has not set.

    Shared across feature store, model registry, and model serving so every
    artifact type surfaces missing mandatory tags the same way on retrieval.
    No-op when the list is empty, so callers can invoke it unconditionally.

    Parameters:
        missing_mandatory_tags: Backend-reported tags that are mandatory for the entity but not set.
        message: Prefix for the emitted warning.
    """
    if missing_mandatory_tags:
        tag_names = [tag.get("name", str(tag)) for tag in missing_mandatory_tags]
        warnings.warn(f"{message}: {tag_names}", stacklevel=2)


class AsyncTask:
    """Generic class to represent an async task."""

    def __init__(
        self,
        task_function: Callable,
        task_args: tuple = (),
        requires_connection_pool: bool = False,
        retry_on_connection_error: bool = False,
        **kwargs,
    ):
        """Construct an AsyncTask.

        Parameters:
            task_function: The function to run asynchronously.
            task_args: Arguments to be passed to the function.
            requires_connection_pool: Whether the task requires a connection pool.
            retry_on_connection_error: Whether the task may be run a second time
                when the first attempt fails because its pooled connection was
                no longer usable. Only set it for an operation that is safe to
                repeat, which in practice means a read.
        """
        self.task_function = task_function
        self.task_args = task_args
        self.task_kwargs = kwargs
        self._event: threading.Event = threading.Event()
        self._result: Any = None
        self._requires_connection_pool = requires_connection_pool
        self._retry_on_connection_error = retry_on_connection_error

    @property
    def result(self) -> Any:
        """The result of the async task."""
        return self._result

    @result.setter
    def result(self, value) -> None:
        self._result = value

    @property
    def event(self) -> threading.Event:
        """The event that will be set when the async task is finished."""
        return self._event

    @event.setter
    def event(self, value) -> None:
        self._event = value

    @property
    def requires_connection_pool(self) -> bool:
        """Whether the task requires a connection pool."""
        return self._requires_connection_pool

    @property
    def retry_on_connection_error(self) -> bool:
        """Whether the task may be repeated after a dead pooled connection."""
        return self._retry_on_connection_error


SHUTDOWN_TIMEOUT_S = 15
# How many pool-backed tasks may be in flight at once. Requests beyond it wait
# in the loop rather than opening more connections than the pool holds, so the
# bound belongs with the pool size the client configures.
_logger = logging.getLogger(__name__)

DEFAULT_MAX_CONCURRENT_TASKS = 16
# Tells "no timeout given" from an explicit `timeout=None`, which means wait
# indefinitely.
_UNSET: Any = object()
# How long an unbounded wait sleeps before it checks that the thread serving it
# is still alive. Not a timeout: it only bounds how long a caller waits on a
# worker that has already stopped.
_LIVENESS_POLL_SECONDS = 0.5


def _is_never(_error: BaseException) -> bool:
    """Recognise no error as a connection failure, the default for a thread with no driver."""
    return False


class AsyncTaskThread(threading.Thread):
    """Generic thread class that can be used to run async tasks in a separate thread.

    The thread will create its own event loop and run submitted tasks in that loop.

    The thread also store and fetches a connection pool that can be used by the async tasks.

    Call `_shutdown()` when done with the thread.
    The owner is reachable from the running thread through the callbacks it is
    constructed with, and a running thread is a garbage collection root, so an
    owner that relies on its own `__del__` to shut this down is never collected
    and the thread and its connection pool live for the life of the process.
    """

    def __init__(
        self,
        connection_pool_initializer: Callable | None = None,
        connection_test: Callable | None = None,
        connection_pool_params: tuple = (),
        max_concurrent_tasks: int = DEFAULT_MAX_CONCURRENT_TASKS,
        is_connection_error: Callable[[BaseException], bool] | None = None,
        default_timeout: float | None = None,
        *thread_args,
        **thread_kwargs,
    ):
        """Construct an AsyncTaskThread.

        Parameters:
            connection_pool_initializer: A function that initializes a connection pool.
            connection_test: A function that tests the connection to the database, it should raise an exception if the connection is not healthy.
            connection_pool_params: The parameters to pass to the connection pool initializer.
            max_concurrent_tasks: How many pool-backed tasks may run at once.
            is_connection_error: Tells a dead pooled connection from any other
                failure. The driver's exception types stay with the caller that
                owns the driver, so this module needs no database dependency.
            default_timeout: Seconds `_submit` waits when a caller names no
                timeout. `None` waits indefinitely, which is what callers that
                predate this argument got.
            *thread_args: Arguments to be passed to the thread.
            **thread_kwargs: Key word arguments to be passed to the thread.
        """
        super().__init__(*thread_args, **thread_kwargs)
        self._event_loop: asyncio.AbstractEventLoop = asyncio.new_event_loop()
        self.stop_event = threading.Event()
        # Set by run() once startup is done. _shutdown waits on it so it cannot
        # stop the loop while run_until_complete is still initialising the pool.
        self._ready = threading.Event()
        self._connection_pool_initializer: Callable | None = connection_pool_initializer
        self._connection_test_function: Callable | None = connection_test
        self._connection_pool_params: tuple = connection_pool_params
        self._connection_pool = None
        self._max_concurrent_tasks = max_concurrent_tasks
        self._is_connection_error = is_connection_error or _is_never
        self._default_timeout = default_timeout
        # Created inside run(), on the loop that acquires it.
        self._pool_slots: asyncio.Semaphore | None = None
        # What run() failed with, so a caller waits for an answer rather than
        # for a thread that is never going to serve it.
        self._startup_error: BaseException | None = None
        self.daemon = True  # Setting the thread as a daemon thread by default, so it will be terminated when the main thread is terminated.

    def _schedule(self, task: AsyncTask) -> concurrent.futures.Future:
        """Hand one task to the loop from any thread.

        Each task becomes its own coroutine, so independent submissions run
        concurrently and one caller's round trip no longer holds up the next.
        """
        return asyncio.run_coroutine_threadsafe(self._run_task(task), self._event_loop)

    async def _run_task(self, task: AsyncTask) -> Any:
        """Run one submitted task and publish its outcome to whoever is waiting."""
        try:
            if task.requires_connection_pool and self.stop_event.is_set():
                # The pool is being closed; a read now would hold it open.
                raise RuntimeError("The async task thread is shutting down.")
            if task.requires_connection_pool:
                task.result = await self._run_pool_task(task)
            else:
                task.result = await task.task_function(
                    *task.task_args, **task.task_kwargs
                )
        except Exception as e:
            task.result = e
        finally:
            # Unblock a caller waiting on the event rather than on the future.
            task.event.set()
        return task.result

    async def _run_pool_task(self, task: AsyncTask) -> Any:
        """Run a task that needs a pooled connection, bounded and self-healing.

        There is no liveness round trip before the query. A pooled connection
        that died while idle surfaces as a connection error on the read itself,
        and a task that says it is safe to repeat is then run once more against
        a checked pool. Every other failure is the caller's to see.
        """
        async with self._pool_slots:
            try:
                return await self._call_with_pool(task)
            except Exception as error:
                if not (
                    task.retry_on_connection_error and self._is_connection_error(error)
                ):
                    raise
                if self._connection_test_function is not None:
                    await self._connection_test_function(self._connection_pool)
                return await self._call_with_pool(task)

    async def _call_with_pool(self, task: AsyncTask) -> Any:
        return await task.task_function(
            *task.task_args,
            **task.task_kwargs,
            connection_pool=self._connection_pool,
        )

    async def _close_connection_pool(self, pool) -> None:
        """Close every connection the pool holds, free and checked out alike."""
        pool.close()
        await pool.wait_closed()

    async def _cancel_in_flight(self) -> None:
        """Cancel whatever is still running and wait for it to unwind.

        A loop closed with tasks still pending abandons them: their connections
        are never released and asyncio reports each one as destroyed while
        pending. Cancelling and awaiting here is what makes a shutdown after a
        timed-out read leave nothing behind.
        """
        running = asyncio.current_task()
        pending = [task for task in asyncio.all_tasks() if task is not running]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    def _shutdown(self, timeout: float = SHUTDOWN_TIMEOUT_S) -> bool:
        """Close the connection pool, end the event loop and let the thread exit.

        Returns whether the shutdown finished: the pool closed, if there was one,
        and the event loop reached a closed state, both within the timeout. A
        caller that gets False still holds a pool worth retrying.

        Not named `_stop`.
        `threading.Thread._stop` is the internal method CPython calls from
        `_wait_for_tstate_lock` to mark a thread finished, so a subclass that
        defines `_stop` breaks `is_alive()` and `join()` for every instance.

        In-flight tasks are cancelled first.
        `wait_closed()` waits for every checked-out connection to come back, so a
        close issued under a running read waits for that read, which with no
        timeout can be forever.

        The pool is then closed from inside the loop, before the loop stops.
        `aiomysql.Connection.close()` only calls `transport.close()`, and a
        selector transport does not touch the socket itself: it schedules
        `_call_connection_lost` on the loop, which is where the socket is closed.
        Stopping the loop first leaves every connection open on the server.

        The loop is never closed from here. `run()` closes it in a `finally`, and
        closing a loop that is still running raises `RuntimeError`.
        """
        # Let run() finish starting, and give up rather than act on a loop that
        # is still starting. Stopping the loop under `run_until_complete`, or
        # cancelling the task it waits on, raises out of run(): the thread dies
        # with a traceback and the loop is never closed, so every wait below
        # would then time out anyway.
        if self.is_alive() and not self._ready.wait(timeout=timeout):
            return False

        loop = self._event_loop
        if loop.is_closed():
            return True
        if not self.is_alive():
            # The loop is open but nothing is running it, so the pool cannot be
            # closed from here. Say so and keep the handle for another attempt.
            return False

        # Refuse new work, then cancel what is running so its connections are
        # released before the pool waits for them.
        self.stop_event.set()
        with contextlib.suppress(RuntimeError, concurrent.futures.TimeoutError):
            asyncio.run_coroutine_threadsafe(self._cancel_in_flight(), loop).result(
                timeout=timeout
            )

        pool_closed = True
        pool = self._connection_pool
        if pool is not None:
            closing = AsyncTask(
                task_function=self._close_connection_pool, task_args=(pool,)
            )
            # Scheduled rather than bounded by the pool slots: a close must not
            # queue behind the reads it is closing the connections of.
            with contextlib.suppress(RuntimeError):
                self._schedule(closing)
            # Only let go of the pool once it is actually closed. Dropping the
            # handle on a timeout would leave its connections open on the server
            # with nothing left to retry the close.
            pool_closed = closing.event.wait(timeout=timeout)
            if pool_closed and isinstance(closing.result, BaseException):
                # The event says the task finished, not that it succeeded: a
                # task that raises publishes the exception as its result and
                # sets the event in a finally. Treating that as a clean close
                # would drop the only handle left to retry it while its
                # connections are still open on the server.
                _logger.warning(
                    "Closing the online store connection pool failed: %s",
                    closing.result,
                )
                pool_closed = False
            if pool_closed:
                self._connection_pool = None
            else:
                # Stopping the loop now would leave the pool with no loop to close it on, and a later shutdown would see the closed loop and report success.
                # The loop stays up so that shutdown can be retried.
                _logger.warning(
                    "Online store connection pool did not close within %s seconds; "
                    "the task thread is kept so a later shutdown can retry.",
                    timeout,
                )
                return False

        # Loop may already be closing under us; the wait below still settles it.
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(loop.stop)

        deadline = time.monotonic() + timeout
        while not loop.is_closed() and time.monotonic() < deadline:
            time.sleep(0.05)
        return pool_closed and loop.is_closed()

    def run(self):
        """Own the event loop the submitted tasks run on."""
        asyncio.set_event_loop(self._event_loop)
        try:
            self._pool_slots = asyncio.Semaphore(self._max_concurrent_tasks)
            # Initialize the connection pool by using loop.run_until_complete to make sure the connection pool is initialized before the event loop starts running forever.
            if self._connection_pool_initializer:
                # Creating the pool is the startup check: it opens its first
                # connections, so a host, port or credential that cannot serve
                # fails here, before traffic. A separate liveness round trip
                # here only widened the window in which a shutdown races
                # startup, and turned one transient connect failure into a
                # thread that stayed dead. A connection that goes stale later is
                # recovered on the read that finds it.
                self._connection_pool = self._event_loop.run_until_complete(
                    self._connection_pool_initializer(*self._connection_pool_params)
                )
            # The pool exists and the loop is about to run, so a shutdown from
            # another thread can now see the pool and stop the loop cleanly.
            self._ready.set()
            self._event_loop.run_forever()
        except Exception as e:
            # Recorded so a caller is told why nothing will run, rather than
            # waiting on a thread that has already given up.
            self._startup_error = e
            _logger.error(
                "The online store task thread could not start and has stopped: %s",
                e,
                exc_info=e,
            )
            self._event_loop.stop()
            self._event_loop.close()
            # raise e
        finally:
            # Never leave a shutdown waiting on a thread that is already done.
            self._ready.set()
            self._event_loop.close()

    def _submit(self, task: AsyncTask, timeout: float | None = _UNSET) -> Any:
        """Submit an async task to the thread and block until it has finished.

        Parameters:
            task: The async task to be executed in the thread.
            timeout: Seconds to wait. Defaults to the thread's `default_timeout`.
                `None` waits indefinitely.

        Returns:
            The result of the async task.

        Raises:
            TimeoutError: The task did not finish within the timeout. The work
                is cancelled rather than left to run unobserved.
        """
        wait_for = self._default_timeout if timeout is _UNSET else timeout
        # Waiting for startup spends the caller's deadline rather than being
        # added to it: the pool is built before any task can run, so a slow or
        # stuck initializer is time the caller is waiting for its answer.
        started = time.monotonic()
        self._raise_startup_error(wait_for)
        if wait_for is not None:
            wait_for = max(wait_for - (time.monotonic() - started), 0.0)
        future = self._schedule(task)
        try:
            result = self._wait_for(future, wait_for)
        except concurrent.futures.TimeoutError:
            # Cancels the coroutine too: the future returned by
            # run_coroutine_threadsafe is chained to the task on the loop.
            future.cancel()
            raise TimeoutError(
                f"The async task did not finish within {wait_for} seconds."
            ) from None
        except concurrent.futures.CancelledError as e:
            raise TimeoutError("The async task was cancelled.") from e

        if isinstance(result, Exception):
            raise result
        # Return the result of the task.
        return result

    def _wait_for(
        self, future: concurrent.futures.Future, timeout: float | None
    ) -> Any:
        """Wait for a submitted task, and stop waiting if the thread stops.

        A task scheduled on a loop that then closes never completes, so a caller
        that named no timeout would wait for an answer nobody is going to give.
        The wait is therefore taken in slices, and a dead thread ends it with
        whatever killed the thread.
        """
        if timeout is not None:
            return future.result(timeout=timeout)
        while True:
            try:
                return future.result(timeout=_LIVENESS_POLL_SECONDS)
            except concurrent.futures.TimeoutError:
                if not self.is_alive() and not future.done():
                    if self._startup_error is not None:
                        raise self._startup_error from None
                    raise RuntimeError(
                        "The async task thread stopped before the task completed."
                    ) from None

    def _raise_startup_error(self, timeout: float | None = None) -> None:
        """Fail a submission to a thread whose startup failed, rather than wait for it.

        Parameters:
            timeout: Seconds to wait for startup to finish. `None` waits
                indefinitely, which is what a caller that names no deadline
                asks for. A caller that named one gets `TimeoutError` rather
                than a wait that outlasts it, because an initializer that never
                returns would otherwise hold every submission open.
        """
        if self.is_alive() and not self._ready.wait(timeout=timeout):
            raise TimeoutError(
                f"The online store connection was still being established after "
                f"{timeout} seconds."
            )
        if self._startup_error is not None:
            raise self._startup_error

    @property
    def event_loop(self) -> asyncio.AbstractEventLoop:
        """The event loop used by the thread."""
        return self._event_loop

    @property
    def connection_pool(self):
        """The connection pool used by the thread."""
        return self._connection_pool
