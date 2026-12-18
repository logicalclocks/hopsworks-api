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
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest import mock

import pytest


pytest.importorskip("fastmcp")

from hopsworks.mcp.tools.project import ProjectTools  # noqa: E402


def _project(name, description):
    return SimpleNamespace(
        name=name, id=1, owner="o", description=description, created="2026-12-14"
    )


def test_list_projects_accepts_projects_without_a_description():
    # A project created without a description, the SDK's default, has none.
    conn = SimpleNamespace(
        _get_projects=lambda: [_project("p1", None), _project("p2", "Churn")]
    )
    tools = ProjectTools(mock.MagicMock())

    with mock.patch(
        "hopsworks.mcp.tools.project.client._get_connection", return_value=conn
    ):
        result = asyncio.run(tools.list_projects())

    assert [p.description for p in result.projects] == [None, "Churn"]


def test_list_projects_before_login_says_it_is_not_connected():
    tools = ProjectTools(mock.MagicMock())

    with (
        mock.patch(
            "hopsworks.mcp.tools.project.client._get_connection", return_value=None
        ),
        pytest.raises(ConnectionError, match="Not connected to Hopsworks"),
    ):
        asyncio.run(tools.list_projects())


def test_the_server_without_the_mcp_extra_says_how_to_install_it(monkeypatch):
    import importlib
    import sys

    monkeypatch.delitem(sys.modules, "hopsworks.mcp")
    monkeypatch.setitem(sys.modules, "uvicorn", None)

    with pytest.raises(ModuleNotFoundError, match=r"hopsworks\[mcp\]"):
        importlib.import_module("hopsworks.mcp")
