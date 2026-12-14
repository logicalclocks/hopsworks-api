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
"""The feature group snapshot a training read opens, and the error when it no longer exists."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from hopsworks_common.client.exceptions import (
    FeatureStoreException,
    MissingSnapshotError,
)


_SNAPSHOT_KINDS = {
    "DELTA": "Delta version",
    "ICEBERG": "Iceberg snapshot",
    "HUDI": "Hudi instant",
}
_REMOVED = "Its history was removed by vacuum, log cleanup or snapshot expiry."
# The Query Service's refusal of a snapshot it cannot open, in flyingduck's snapshot.refused.
_REFUSED_START = "Feature group "
_REFUSED = " cannot be read at its recorded snapshot by the Hopsworks Query Service: "
_REFUSED_END = " Read it with the Spark engine."


def _missing(
    feature_group: Any, version: Any, commit_time: int | None
) -> MissingSnapshotError:
    """The error for a snapshot of `feature_group` that cannot be read any more."""
    kind = _SNAPSHOT_KINDS.get(
        str(getattr(feature_group, "time_travel_format", "")).upper(), "snapshot"
    )
    if commit_time is None:
        when = ""
    else:
        when = ", committed " + datetime.fromtimestamp(
            commit_time / 1000, tz=timezone.utc
        ).strftime("%Y-%m-%d %H:%M:%S UTC")
    return MissingSnapshotError(
        f"Feature group {feature_group.name} version {feature_group.version} no longer has the"
        f" snapshot it was read at ({kind} {version}{when}). {_REMOVED}"
    )


def _from_query_service(message: str) -> MissingSnapshotError | None:
    """The missing-snapshot error inside a Query Service error message, or None when there is none."""
    start = message.find(MissingSnapshotError.MARKER)
    if start < 0:
        return None
    text = message[start + len(MissingSnapshotError.MARKER) :]
    end = text.find(_REMOVED)
    if end >= 0:
        text = text[: end + len(_REMOVED)]
    return MissingSnapshotError(text)


def _refused_by_query_service(message: str) -> FeatureStoreException | None:
    """The Query Service's refusal to open a recorded snapshot it cannot read, or None when there is none."""
    end = message.find(_REFUSED_END)
    start = message.rfind(_REFUSED_START, 0, end)
    if end < 0 or start < 0 or _REFUSED not in message[start:end]:
        return None
    return FeatureStoreException(message[start : end + len(_REFUSED_END)])


def _for_training_dataset(
    error: MissingSnapshotError,
    feature_view_obj: Any,
    training_dataset_version: int,
    new_version: bool = False,
) -> MissingSnapshotError:
    """`error` as it applies to re-creating a training dataset version, or to creating it when `new_version`.

    A new version reads the snapshot of each feature group's latest recorded commit, so another new version would fail alike: only a commit recorded after the removal helps.
    """
    version = (
        f"Training dataset version {training_dataset_version} of feature view"
        f" {feature_view_obj.name} version {feature_view_obj.version}"
    )
    if new_version:
        return MissingSnapshotError(
            f"{version} cannot be created. {error} A new version reads each feature group at"
            " its latest recorded commit, so creating another fails alike until the feature"
            " group's next write records a commit."
        )
    return MissingSnapshotError(
        f"{version} cannot be re-created exactly. {error} Create a new training dataset"
        " version to read the current data."
    )


def _reject_time_travel_options(
    feature_group: Any,
    read_options: dict[str, Any] | None,
    keys: set[str],
    prefix: str = "",
) -> None:
    """Refuse read options that would open a pinned feature group at another snapshot.

    Spark matches option names without regard to case, so this does too.
    """
    lowered = {key.lower() for key in keys}
    clashing = sorted(
        key
        for key in (read_options or {})
        if isinstance(key, str)
        and (
            key[len(prefix) :] if prefix and key.lower().startswith(prefix) else key
        ).lower()
        in lowered
    )
    if clashing:
        raise FeatureStoreException(
            f"Read options {clashing} would read feature group {feature_group.name} version"
            f" {feature_group.version} at another snapshot than the training dataset recorded."
            " Remove them."
        )
