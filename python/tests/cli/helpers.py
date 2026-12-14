"""Helpers shared by the CLI tests."""

from __future__ import annotations

import json
import subprocess
from typing import Any

import requests
from click.testing import CliRunner, Result
from hopsworks.cli.main import cli
from hopsworks_common.client.exceptions import RestAPIError
from hsfs import engine
from hsfs.engine.python import Engine


def invoke(*args: str, input: str | None = None, **kwargs: Any) -> Result:
    """Run `hops <args>` in this process with `input` on its standard input, and return Click's result."""
    return CliRunner().invoke(cli, list(args), input=input, **kwargs)


def rest_error(status: int, body: dict | str = "", reason: str = "err") -> RestAPIError:
    """The error the SDK raises for an HTTP `status` answered with `body`, a JSON object or text."""
    response = requests.Response()
    response.status_code = status
    response.reason = reason
    text = json.dumps(body) if isinstance(body, dict) else body
    response._content = text.encode()
    return RestAPIError("https://hops.example/hopsworks-api/api", response)


def set_outcome(method: Any, outcome: Any) -> None:
    """Make the mock `method` raise `outcome` when it is an exception, and return it otherwise."""
    if isinstance(outcome, BaseException):
        method.side_effect = outcome
    else:
        method.return_value = outcome


def enter_pod(monkeypatch, secrets_dir, endpoint: str, project: str) -> None:
    """Make the CLI see a Hopsworks pod: its mounted REST endpoint, secrets directory and project."""
    monkeypatch.setenv("REST_ENDPOINT", endpoint)
    monkeypatch.setenv("SECRETS_DIR", str(secrets_dir))
    monkeypatch.setenv("PROJECT_NAME", project)


def completed(
    returncode: int = 0, stdout: str = "", stderr: str = ""
) -> subprocess.CompletedProcess:
    """A finished process, as `subprocess.run` returns it."""
    return subprocess.CompletedProcess([], returncode, stdout=stdout, stderr=stderr)


def run_git(repo, *args: str) -> str:
    """Run `git <args>` in the existing directory `repo`, and return its output."""
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
    ).stdout


def without_git(monkeypatch, tmp_path) -> None:
    """Run the test as on a machine without git, as Windows comes."""
    programs = tmp_path / "programs-without-git"
    programs.mkdir()
    monkeypatch.setenv("PATH", str(programs))


def use_python_engine(monkeypatch) -> Engine:
    """Make the SDK run on a fresh Python engine, and return it."""
    python_engine = Engine()
    monkeypatch.setattr(engine, "_get_type", lambda: "python")
    monkeypatch.setattr(engine, "_get_instance", lambda: python_engine)
    return python_engine


def llm_models(**overrides: Any) -> dict:
    """A project's LLM gateway models as `ModelServing.get_llm_models` returns them.

    The project default is the external openai/gpt-5.4; qwen is a stopped vLLM deployment of the project, and the embedding model serves no chat API.
    """
    chat = {"chat": True, "messages": True, "responses": False}
    return {
        "available": True,
        "reason": None,
        "default_model": {"source": "EXTERNAL", "id": "openai/gpt-5.4"},
        "default_inherited": False,
        "default_routable": True,
        "models": [
            {
                "source": "EXTERNAL",
                "id": "openai/gpt-5.4",
                "name": "gpt-5.4",
                "apis": chat,
                "status": "RUNNING",
            },
            {
                "source": "PROJECT",
                "id": "qwen",
                "name": "qwen",
                "apis": chat,
                "status": "STOPPED",
            },
            {
                "source": "EXTERNAL",
                "id": "openai/text-embedding-3-small",
                "name": "text-embedding-3-small",
                "apis": {"chat": False, "messages": False, "responses": False},
                "status": "RUNNING",
            },
        ],
        **overrides,
    }
