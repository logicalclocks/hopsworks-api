"""The CLI reads and writes text as UTF-8 on every platform.

Without an explicit encoding Python uses the locale's, which on Windows is the ANSI code page, such as cp1252.
"""

from __future__ import annotations

import ast
import io
import os
import sys
from pathlib import Path

import hopsworks.cli
import pytest
from hopsworks.cli import output


CLI_SOURCES = sorted(Path(hopsworks.cli.__file__).parent.rglob("*.py"))

# Modules whose `open` is not a text file's.
_OTHER_OPENS = {"os", "tokenize", "webbrowser"}
# Modules whose `open` takes a path and then a mode, as the builtin does.
_PATH_FIRST_OPENS = {"fsspec"}


def _mode(call: ast.Call, position: int) -> ast.expr | None:
    if len(call.args) > position:
        return call.args[position]
    for keyword in call.keywords:
        if keyword.arg == "mode":
            return keyword.value
    return None


def _names_encoding(call: ast.Call) -> bool:
    # A **kwargs argument may hold it.
    return any(keyword.arg in ("encoding", None) for keyword in call.keywords)


def _opens_text_with_locale_encoding(call: ast.Call, mode_position: int) -> bool:
    mode = _mode(call, mode_position)
    binary = isinstance(mode, ast.Constant) and "b" in str(mode.value)
    return not binary and not _names_encoding(call)


def _uses_locale_encoding(call: ast.Call) -> bool:
    """Whether `call` reads or writes text in the locale's encoding."""
    func = call.func
    if isinstance(func, ast.Name) and func.id == "open":
        return _opens_text_with_locale_encoding(call, mode_position=1)
    if not isinstance(func, ast.Attribute):
        return False
    if func.attr == "read_text":
        return not call.args and not _names_encoding(call)
    if func.attr == "write_text":
        return len(call.args) < 2 and not _names_encoding(call)
    if func.attr == "open":
        owner = func.value
        if isinstance(owner, ast.Name) and owner.id in _OTHER_OPENS:
            return False
        if isinstance(owner, ast.Name) and owner.id in _PATH_FIRST_OPENS:
            return _opens_text_with_locale_encoding(call, mode_position=1)
        return _opens_text_with_locale_encoding(call, mode_position=0)
    if isinstance(func.value, ast.Name) and func.value.id == "subprocess":
        text_mode = any(
            keyword.arg in ("text", "universal_newlines")
            and isinstance(keyword.value, ast.Constant)
            and keyword.value.value is True
            for keyword in call.keywords
        )
        return text_mode and not _names_encoding(call)
    return False


def test_every_text_file_and_child_process_names_its_encoding():
    found = []
    for path in CLI_SOURCES:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and _uses_locale_encoding(node):
                found.append(f"{path.name}:{node.lineno}: {ast.unparse(node.func)}")
    assert found == []


def _redirected(encoding: str, data: bytes = b"") -> io.TextIOWrapper:
    """A standard stream redirected to a pipe, as Windows opens it: in the ANSI code page."""
    return io.TextIOWrapper(io.BytesIO(data), encoding=encoding, errors="strict")


def test_redirected_streams_are_utf8(monkeypatch):
    monkeypatch.delenv("PYTHONIOENCODING", raising=False)
    # Windows PowerShell 5.1 starts UTF-8 it pipes with a byte order mark.
    stdin = _redirected("cp1252", '﻿["→ ✓"]'.encode())
    stdout, stderr = _redirected("cp1252"), _redirected("cp1252")
    monkeypatch.setattr(sys, "stdin", stdin)
    monkeypatch.setattr(sys, "stdout", stdout)
    monkeypatch.setattr(sys, "stderr", stderr)

    output.use_utf8_streams()

    assert sys.stdin.read() == '["→ ✓"]'
    sys.stdout.write("hops-agent-task → 日本\n")
    sys.stdout.flush()
    # A text stream writes \n as the platform's line end, \r\n on Windows.
    assert stdout.buffer.getvalue() == f"hops-agent-task → 日本{os.linesep}".encode()
    assert sys.stderr.encoding == "utf-8"


def test_utf8_stdin_skips_a_byte_order_mark(monkeypatch):
    monkeypatch.delenv("PYTHONIOENCODING", raising=False)
    monkeypatch.setattr(sys, "stdin", _redirected("utf-8", "\ufeff[1]".encode()))
    output.use_utf8_streams()
    assert sys.stdin.read() == "[1]"


def test_pythonioencoding_decides_the_stream_encoding(monkeypatch):
    monkeypatch.setenv("PYTHONIOENCODING", "cp1252")
    stdout = _redirected("cp1252")
    monkeypatch.setattr(sys, "stdout", stdout)
    output.use_utf8_streams()
    assert sys.stdout.encoding == "cp1252"


@pytest.mark.parametrize("encoding", ["utf-8", "UTF8"])
def test_utf8_streams_are_left_as_they_are(monkeypatch, encoding):
    monkeypatch.delenv("PYTHONIOENCODING", raising=False)
    stdout = _redirected(encoding)
    monkeypatch.setattr(sys, "stdout", stdout)
    output.use_utf8_streams()
    assert sys.stdout is stdout
    assert sys.stdout.encoding == encoding
