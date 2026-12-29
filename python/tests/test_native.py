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
"""HOPSWORKS_DISABLE_NATIVE, the switch that turns hopsworks-native off part by part."""

from __future__ import annotations

import sys
import types
import warnings

import hopsworks_common
import pytest
from hopsworks_common.client.exceptions import FeatureStoreException
from hopsworks_common.core import native


@pytest.fixture
def installed(monkeypatch):
    """A stand-in extension module, so the switch is tested whether or not the extension is built."""
    module = types.ModuleType("hopsworks_common._native")
    monkeypatch.setitem(sys.modules, "hopsworks_common._native", module)
    # An earlier import of the real extension leaves it as an attribute of the package.
    monkeypatch.setattr(hopsworks_common, "_native", module, raising=False)
    monkeypatch.setattr(native, "HAS_HOPSWORKS_NATIVE", True)
    native._warn_unknown_value.cache_clear()
    return module


EVERY_PART = None


@pytest.mark.parametrize(
    ("value", "off"),
    [
        ("", set()),
        ("0", set()),
        ("false", set()),
        ("1", EVERY_PART),
        ("TRUE", EVERY_PART),
        ("all", EVERY_PART),
        ("produce", {"produce"}),
        (" produce , Encode ", {"produce", "encode"}),
    ],
)
def test_turns_off_the_parts_it_names(installed, monkeypatch, value, off):
    monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", value)

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        enabled = {part for part in native._PARTS if native._module(part) is not None}

    assert enabled == (set() if off is EVERY_PART else set(native._PARTS) - off)


def test_it_is_the_module_inside_hopsworks_common(installed, monkeypatch):
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE", raising=False)

    assert native._module("encode") is installed


def test_a_value_naming_no_part_turns_everything_off(installed, monkeypatch):
    monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "producer")

    with pytest.warns(UserWarning, match="contains an unrecognized value"):
        assert native._module("encode") is None
    assert native._module("produce") is None


def test_changing_invalid_settings_warns_once(installed, monkeypatch):
    with pytest.warns(UserWarning, match="contains an unrecognized value") as emitted:
        for value in ("invalid-one", "invalid-two", "invalid-three"):
            monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", value)
            assert native._module("encode") is None
            assert native._module("read") is None
    assert len(emitted) == 1


def test_nothing_is_on_when_it_is_not_installed(monkeypatch):
    monkeypatch.setattr(native, "HAS_HOPSWORKS_NATIVE", False)
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE", raising=False)

    assert native._module("encode") is None


class PanicException(BaseException):
    """What pyo3 raises for a panic in Rust; a BaseException, as pyo3's is."""


def test_a_panic_says_how_to_turn_the_part_off():
    with (
        pytest.raises(FeatureStoreException) as error,
        native._bug_report("encode", "produce"),
    ):
        raise PanicException("index out of bounds")

    assert "HOPSWORKS_DISABLE_NATIVE=encode,produce" in str(error.value)
    assert "index out of bounds" in str(error.value)
    assert isinstance(error.value.__cause__, PanicException)


@pytest.mark.parametrize("raised", [ValueError("bad"), KeyboardInterrupt()])
def test_other_exceptions_pass_through(raised):
    with pytest.raises(type(raised)), native._bug_report("encode"):
        raise raised
