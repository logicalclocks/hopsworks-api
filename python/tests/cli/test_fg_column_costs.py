"""Feature-group conversion and display costs with valid, wide inputs."""

import json
from unittest import mock

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
from hopsworks.cli import output
from hopsworks.cli.commands import fg


def test_dense_integer_arrays_do_not_flatten_the_entire_column(monkeypatch):
    values = pd.Series([[300 + i for i in range(512)]] * 256, dtype=object)
    original = fg._as_feature_type
    scalar_batches = []

    def observe(values, kind, epoch_unit=None):
        if kind == "int":
            scalar_batches.append(len(values))
        return original(values, kind, epoch_unit)

    monkeypatch.setattr(fg, "_as_feature_type", observe)
    result = observe(values, "array<int>")
    assert all(row.dtype == np.int32 for row in result)
    np.testing.assert_array_equal(result.iloc[-1], values.iloc[-1])
    assert max(scalar_batches, default=0) < len(values) * 512


def test_signed_bigints_parse_plain_csv_integers_together(monkeypatch):
    values = pd.Series(["-9007199254740993", "-42", "+7", None, "0"])
    scalar = mock.Mock(wraps=fg._exact_int)
    monkeypatch.setattr(fg, "_exact_int", scalar)
    result = fg._as_feature_type(values, "bigint")
    assert result.dtype == pd.Int64Dtype()
    assert result.tolist() == [-9007199254740993, -42, 7, pd.NA, 0]
    scalar.assert_not_called()


def test_integer_import_preserves_exact_bounds_and_written_decimals():
    result = fg._as_feature_type(
        pd.Series(["-9223372036854775808", "9223372036854775807.0", "7e0"]), "bigint"
    )
    assert result.tolist() == [-(2**63), 2**63 - 1, 7]
    for token in ("-9223372036854775809", "9223372036854775808", "1.1", "1_2"):
        with pytest.raises((ValueError, TypeError, OverflowError)):
            fg._as_feature_type(pd.Series([token]), "bigint")

    arrays = fg._as_feature_type(pd.Series([["-3", 7, None], [], None]), "array<int>")
    assert pa.array(arrays).to_pylist() == [[-3, 7, None], [], None]
    for bad in (2**31, -(2**31) - 1, True):
        with pytest.raises((ValueError, TypeError, OverflowError)):
            fg._as_feature_type(pd.Series([[bad]]), "array<int>")


def test_infinity_import_does_not_build_a_scalar_converter_per_cell(monkeypatch):
    values = pd.Series(["+INF", "-inFiniTy", "inf", " -inf ", None] * 8)
    factory = mock.Mock(wraps=fg._float_in)
    monkeypatch.setattr(fg, "_float_in", factory)
    result = fg._as_feature_type(values, "double")
    np.testing.assert_equal(
        result.to_numpy(), [np.inf, -np.inf, np.inf, -np.inf, np.nan] * 8
    )
    assert factory.call_count <= 1

    for kind, token in [("double", "1e999"), ("float", "1e100")]:
        with pytest.raises(ValueError, match="out of range"):
            fg._as_feature_type(
                pd.Series([float("inf"), fg._json_float(token)], dtype=object), kind
            )


def test_json_preview_skips_pandas_missing_checks_for_native_values(
    monkeypatch, capsys
):
    frame = pd.DataFrame({"value": [[1.25, -0.0, 7, False, "x", None, np.inf]]})
    original = pd.isna
    calls = []

    def missing(value):
        if value is None or type(value) in (str, int, float, bool):
            calls.append(value)
        return original(value)

    monkeypatch.setattr(output, "JSON_MODE", True)
    monkeypatch.setattr(pd, "isna", missing)
    output.print_frame(frame)
    assert json.loads(capsys.readouterr().out) == [
        {"value": [1.25, -0.0, 7, False, "x", None, None]}
    ]
    assert not calls


def test_text_preview_reads_only_displayed_vector_values():
    seen = []

    class Vector(list):
        def __iter__(self):
            for value in super().__iter__():
                seen.append(value)
                yield value

    assert fg._truncate_cell(Vector(range(100))) == "[len=100] 0, 1, 2, …"
    assert len(seen) <= 3
    assert fg._truncate_cell(np.array(3)) == "3"
