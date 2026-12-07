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
"""hopsworks-native, the optional Rust extension, and the switch that turns it off part by part.

`HOPSWORKS_DISABLE_NATIVE=1` turns every part off; a comma-separated list such as `HOPSWORKS_DISABLE_NATIVE=produce,read` turns off only those:

- `encode`: the Avro encoding of the Kafka rows of an insert or an online delete, which fastavro does instead.
- `produce`: their Kafka producer, which confluent-kafka's replaces.
- `read`: feature vector reads through the RonDB REST server, which urllib3 and the Python engine do instead.
"""

from __future__ import annotations

import contextlib
import functools
import os
import warnings
from typing import TYPE_CHECKING

from hopsworks_common.client.exceptions import FeatureStoreException
from hopsworks_common.core.constants import HAS_HOPSWORKS_NATIVE


if TYPE_CHECKING:
    from collections.abc import Iterator
    from types import ModuleType


_DISABLE_ENV = "HOPSWORKS_DISABLE_NATIVE"
_PARTS = ("encode", "produce", "read")


def _module(part: str) -> ModuleType | None:
    """The extension module, `hopsworks_common._native`, or `None` when it is not installed or `HOPSWORKS_DISABLE_NATIVE` turns `part` off.

    Read on every call, so the variable switches it at any time; a multi-part insert keeps the producer it started with until it is finalized.
    """
    if not HAS_HOPSWORKS_NATIVE or part in _disabled_parts():
        return None
    from hopsworks_common import _native

    return _native


def _disabled_parts() -> frozenset[str]:
    value = os.environ.get(_DISABLE_ENV, "").strip().lower()
    if value in ("", "0", "false", "no"):
        return frozenset()
    parts = frozenset(part.strip() for part in value.split(","))
    if parts <= set(_PARTS):
        return parts
    if value not in ("1", "true", "yes", "all"):
        _warn_unknown_value(value)
    return frozenset(_PARTS)


@functools.cache
def _warn_unknown_value(value: str) -> None:
    warnings.warn(
        f"{_DISABLE_ENV}={value!r} names no part of hopsworks-native, so every part is turned off. "
        f"Set it to 1 for every part, or to a comma-separated list of {', '.join(_PARTS)}.",
        stacklevel=4,
    )


@contextlib.contextmanager
def _bug_report(*parts: str) -> Iterator[None]:
    """Raise a panic of hopsworks-native, which is a bug in it, as an exception that says how to turn `parts` off.

    pyo3 raises a panic as `PanicException`, which derives from `BaseException`, so `except Exception` would not catch it.
    """
    try:
        yield
    except BaseException as e:
        if type(e).__name__ != "PanicException":
            raise
        raise FeatureStoreException(
            f"hopsworks-native failed: {e}. This is a bug in hopsworks-native; to use the "
            f"Python code instead, set the environment variable {_DISABLE_ENV}={','.join(parts)}."
        ) from e
