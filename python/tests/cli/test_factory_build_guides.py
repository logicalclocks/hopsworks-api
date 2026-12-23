"""What the build command and the factories' guides say about slow work, waiting and measuring."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace

from hopsworks.cli import scaffold


CLI = Path(scaffold.__file__).resolve().parent
REFERENCES = CLI.parent / "skills" / "ml" / "hops-reqs" / "references"
RECOMMENDER = REFERENCES / "recommender"


def _load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def test_the_build_command_waits_on_exits():
    build = (CLI / "templates" / "hops-build.md").read_text()
    assert "**Start slow work first and go on.**" in build
    assert "**Wait on an exit, never on a process search.**" in build
    # Two logins in one certificate folder can read half-written files.
    assert "HOPSWORKS_CERT_FOLDER=$(mktemp -d)" in build


def test_the_recommender_benchmark_asks_for_customers_that_exist():
    module = _load(RECOMMENDER / "benchmark_requests.py", "recs_benchmark_requests")
    ids = [f"c{i}" for i in range(30)]
    group = SimpleNamespace(
        select=lambda columns: SimpleNamespace(read=lambda: {"customer_id": ids})
    )
    store = SimpleNamespace(get_feature_group=lambda name, version: group)
    project = SimpleNamespace(get_feature_store=lambda: store)
    requests = module.requests(project, 10)
    assert len(requests) == 10
    assert all(r[0]["customer_id"] in ids and r[0]["k"] == 12 for r in requests)
    assert requests == module.requests(project, 10)


def test_the_recommender_is_resized_before_it_is_measured():
    guide = (REFERENCES / "recommender.md").read_text()
    infer = guide[guide.index("## infer") : guide.index("## app")]
    assert infer.index("scaling.min_instances = 2") < infer.index("bench-1")
    order = guide[guide.index("## Build order") : guide.index("## data")]
    assert "before `reqs`" in order
    recipe = guide[guide.index("## The environments") : guide.index("## The jobs")]
    # A search for the process finds the shell that runs the search.
    assert "pgrep" not in recipe
    assert recipe.index("-jobs-env --from") < recipe.index("-inference-env --from")
    assert recipe.index("env-jobs.exit") < recipe.index("hops job deploy")
    assert recipe.count("HOPSWORKS_CERT_FOLDER=$(mktemp -d)") == 1


# region The help desk agent's guide


AGENT_GUIDE = REFERENCES / "rag-agent.md"
TEMPLATE = REFERENCES / "system_template"


def _expand(word: str) -> list[str]:
    """`word` with its first `{a,b}` group expanded, as the shell does."""
    import re

    found = re.search(r"\{([^{}]+)\}", word)
    if not found:
        return [word]
    return [
        path
        for option in found.group(1).split(",")
        for path in _expand(word[: found.start()] + option + word[found.end() :])
    ]


def test_the_agent_guide_removes_only_files_the_template_ships():
    import re

    guide = AGENT_GUIDE.read_text()
    command = re.search(r"```bash\nrm -f (.*?)```", guide, re.S).group(1)
    words = command.replace("\\\n", " ").split()
    paths = [path for word in words for path in _expand(word)]
    assert len(paths) == 13
    for path in paths:
        assert (TEMPLATE / path.replace("<slug_pkg>", "slug_pkg")).is_file(), path


def test_the_agents_environments_start_first_and_are_waited_on_by_their_exit_files():
    guide = AGENT_GUIDE.read_text()
    order = guide[guide.index("## Build order") : guide.index("## What `system.yaml`")]
    assert order.index("start both environments") < order.index("the backfill job")
    recipe = guide[guide.index("## The environments") : guide.index("## train")]
    # A search for the process finds the shell that runs the search.
    assert "pgrep" not in recipe
    assert recipe.count('.exit"') >= 3
    assert "until [ -s" in recipe
    # Each chain has its own certificate folder: two logins in one can read half-written files.
    assert recipe.count("HOPSWORKS_CERT_FOLDER=$(mktemp -d)") == 2
    # An agent on the agent SDK is served from the base that ships it.
    assert "-agent-env --from python-agent-pipeline" in recipe


def test_the_agent_guide_names_the_gateway_and_no_account_variable():
    guide = AGENT_GUIDE.read_text()
    assert "LLM_URL" not in guide and "LLM_API_KEY" not in guide
    infer = guide[guide.index("## infer") : guide.index("## app")]
    assert "--llm <default | source:id>" in infer
    assert "provider:\ngateway" in infer or "provider: gateway" in infer


# endregion
