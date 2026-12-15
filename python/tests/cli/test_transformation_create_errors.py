"""`hops transformation`: what `create` refuses before and after loading the source, and how `list` renders types."""

from __future__ import annotations

import importlib.util
import json
from types import SimpleNamespace
from unittest import mock

import pytest
from hsfs.hopsworks_udf import udf
from hsfs.transformation_function import TransformationFunction

from tests.cli.helpers import invoke


_UDF = "@udf(float)\ndef plus_one(value):\n    return value + 1\n"


def test_list_failure_is_a_clean_error(fs):
    fs.get_transformation_functions.side_effect = RuntimeError("denied")
    result = invoke("transformation", "list")
    assert result.exit_code == 1
    assert "Could not list transformations: denied" in result.output


def _saved(udf_function, id, version=1):
    """A transformation function as the store returns it."""
    return TransformationFunction(
        featurestore_id=67, hopsworks_udf=udf_function, version=version, id=id
    )


@udf(float)
def doubled(value):
    return value * 2


@udf([int, str])
def split(value):
    return value, str(value)


def test_list_shows_each_functions_return_types(fs):
    fs.get_transformation_functions.return_value = [
        _saved(doubled, id=1),
        _saved(split, id=2, version=3),
    ]
    result = invoke("transformation", "list", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [
        {"ID": 1, "NAME": "doubled", "VERSION": 1, "OUTPUT TYPE": "double"},
        {"ID": 2, "NAME": "split", "VERSION": 3, "OUTPUT TYPE": "bigint, string"},
    ]


def test_inline_code_is_registered_from_a_source_file(fs):
    fs.create_transformation_function.return_value = SimpleNamespace(
        version=3, save=mock.Mock()
    )
    result = invoke("transformation", "create", "--code", _UDF, "--version", "3")
    assert result.exit_code == 0, result.output
    assert "Created transformation plus_one v3" in result.stderr
    registered = fs.create_transformation_function.call_args.kwargs
    assert registered["version"] == 3
    assert registered["transformation_function"].function_name == "plus_one"


def test_inline_code_in_a_declared_encoding_keeps_its_text(fs):
    code = (
        "# coding: latin-1\n@udf(str)\ndef greet(value):\n    return 'café ' + value\n"
    )
    result = invoke("transformation", "create", "--code", code)
    assert result.exit_code == 0, result.output
    registered = fs.create_transformation_function.call_args.kwargs
    assert "'café ' + value" in registered["transformation_function"]._function_source


@pytest.mark.parametrize(
    ("source", "staged"),
    [
        ("name = 'café'\r\n", "name = 'café'\r\n".encode()),
        ("# coding: latin-1\nname = 'café'\n", "# coding: latin-1\nname = 'café'\n".encode("latin-1")),
    ],
    ids=["utf-8-with-crlf", "latin-1"],
)  # fmt: skip
def test_inline_code_is_staged_as_python_reads_it(source, staged):
    from hopsworks.cli.commands import transformation

    assert transformation._as_python_reads_it(source) == staged


def test_inline_code_its_declared_encoding_cannot_hold_is_refused(fs):
    code = "# coding: latin-1\n@udf(str)\ndef price(value):\n    return '€' + value\n"
    result = invoke("transformation", "create", "--code", code)
    assert result.exit_code == 1
    assert "Invalid Python source" in result.output
    fs.create_transformation_function.assert_not_called()


def test_a_failed_registration_is_a_clean_error(fs):
    fs.create_transformation_function.side_effect = RuntimeError("exists")
    result = invoke("transformation", "create", "--code", _UDF)
    assert result.exit_code == 1
    assert "Could not create transformation: exists" in result.output


@pytest.mark.parametrize(
    ("code", "message"),
    [
        ("def broken(:\n", "Invalid Python source"),
        ("@staticmethod\ndef plain(x):\n    return x\n", "No @udf-decorated function found"),
        ("@udf(float)\ndef bad(x):\n    return x\nraise RuntimeError('import time')\n", "UDF import failed: import time"),
        ("@udf(float)\ndef gone(x):\n    return x\ndel gone\n", "Function 'gone' disappeared after import"),
    ],
)  # fmt: skip
def test_create_refuses_source_it_cannot_load(fs, code, message):
    result = invoke("transformation", "create", "--code", code)
    assert result.exit_code == 1
    assert message in result.output
    fs.create_transformation_function.assert_not_called()


def test_create_refuses_both_a_file_and_code(mock_project, tmp_path):
    source = tmp_path / "tf.py"
    source.write_text(_UDF)
    result = invoke("transformation", "create", "--file", str(source), "--code", _UDF)
    assert result.exit_code == 2
    assert "Provide --file or --code, not both." in result.output


def test_create_reads_a_file_in_the_encoding_it_declares(fs, tmp_path):
    fs.create_transformation_function.return_value = SimpleNamespace(
        version=1, save=mock.Mock()
    )
    source = tmp_path / "tf.py"
    code = '# -*- coding: latin-1 -*-\n@udf(str)\ndef greet(value):\n    return "Hej då " + value\n'
    source.write_bytes(code.encode("latin-1"))
    result = invoke("transformation", "create", "--file", str(source))
    assert result.exit_code == 0, result.output
    registered = fs.create_transformation_function.call_args.kwargs
    assert registered["transformation_function"].function_name == "greet"


def test_create_refuses_a_file_that_is_not_in_its_encoding(fs, tmp_path):
    source = tmp_path / "tf.py"
    source.write_bytes(_UDF.replace("value + 1", "'Malmö'").encode("latin-1"))
    result = invoke("transformation", "create", "--file", str(source))
    assert result.exit_code == 1
    assert "Invalid Python source" in result.output
    fs.create_transformation_function.assert_not_called()


def test_create_reports_a_missing_import_spec(mock_project, monkeypatch):
    """`spec_from_loader` returns a spec for any name today, so this guards a future change."""
    monkeypatch.setattr(importlib.util, "spec_from_loader", lambda *a, **kw: None)
    result = invoke("transformation", "create", "--code", _UDF)
    assert result.exit_code == 1
    assert "Could not build an import spec for the UDF." in result.output
