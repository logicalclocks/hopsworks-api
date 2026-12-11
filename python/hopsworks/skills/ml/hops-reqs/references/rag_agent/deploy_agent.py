# ruff: noqa: INP001
"""Deploy the help desk agent, with every tier of the agent SDK's memory.

`python deploy_agent.py --entry agent.py --name helpdeskagent --environment <slug>-agent-env`
creates the agent deployment, or updates it, and starts it.

Memory is the deployment's policy, never a store built in the agent's code:

| Tier | What it holds | Needs |
| --- | --- | --- |
| Working memory | the turns of this conversation | on by default |
| Short-term memory | older turns folded into a rolling summary | a summarizer |
| Semantic memory | facts the agent remembers about a customer, across conversations | on by default |
| Episodic memory | search over the customer's earlier conversations | on by default |

The summarizer is the one tier that is off unless named: a summary carries the
conversation, so it goes to the same LLM the agent answers with. That LLM is in
the user's account environment variables (`LLM_URL`, `LLM_MODEL`, `LLM_API_KEY`),
so the policy names its endpoint and model. No key is written in the policy:
Hopsworks sets `LLM_API_KEY` in the deployment, and `agent.py` binds it to the
summarizer at that endpoint (`bind_summarizer_key`). Without those variables the agent is deployed with the other
three tiers, and this says how to add the fourth.
"""

from __future__ import annotations

import argparse
import logging
import os

_logger = logging.getLogger("deploy_agent")

EMBEDDER = "helpdesk_embedder"  # the registered model: agent.py's EMBEDDER
MEMORY_MB = 3072  # torch and the embedder; the 1 GB default is OOM-killed


def summarizer(env_vars: dict) -> dict | None:
    """The policy's summarizer, the agent's own LLM, or None when the account names no LLM.

    `env_vars` are the user's account environment variables by name.
    """
    url, model = env_vars.get("LLM_URL"), env_vars.get("LLM_MODEL")
    # Where this runs the variables are set too, which gives a value the API withheld.
    base_url = (url and url.value) or os.environ.get("LLM_URL")
    model_name = (model and model.value) or os.environ.get("LLM_MODEL")
    if not (base_url and model_name and "LLM_API_KEY" in env_vars):
        return None
    # No key here: agent.py gives the summarizer at this endpoint the deployment's
    # LLM_API_KEY, the key paired with it.
    return {"provider": "openai", "base_url": base_url, "model": model_name}


def memory_policy(summarize: dict | None, embedder: str = EMBEDDER):
    """Every tier on: the conversation, the summary when there is an LLM, facts and search.

    Search embeds with the model the system registered (`register_embedder.py`),
    the one the agent retrieves with: it is in the project's registry, so a pod
    without internet loads it, where the SDK's default model would not be found.
    """
    from hsml.deployment_memory_config import DeploymentMemoryConfig

    return DeploymentMemoryConfig(summarize=summarize, long_term=True, search={"model": embedder})


def deploy(entry: str, name: str, environment: str, start: bool = True, embedder: str = EMBEDDER):
    """Create or update the agent deployment `name` from `entry`, and start it."""
    import hopsworks
    from hsml.resources import PredictorResources, Resources

    project = hopsworks.login()
    env_vars = {v.name: v for v in hopsworks.get_env_vars_api().get_env_vars()}
    summarize = summarizer(env_vars)
    if summarize is None:
        _logger.warning(
            "No LLM in the account environment variables (LLM_URL, LLM_MODEL and "
            "LLM_API_KEY): deploying without short-term memory. Add them "
            "in Account settings, Environment variables, and run this again."
        )
    agent = project.get_agent_serving().deploy_agent(
        entry,
        name=name,
        environment=environment,
        framework="langgraph",  # the same value as AgentApp(framework=...)
        chat_config="hopsworks",  # AgentApp speaks the Hopsworks agent protocol
        tracing={"enabled": True},
        memory=memory_policy(summarize, embedder),
        resources=PredictorResources(limits=Resources(cores=None, memory=MEMORY_MB, gpus=None)),
    )
    if start:
        if agent.is_running():
            agent.restart()
        else:
            agent.start(await_running=900)
    return agent


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--entry", default="agent.py")
    parser.add_argument("--name", default="helpdeskagent")
    parser.add_argument("--environment", required=True)
    parser.add_argument("--embedder", default=EMBEDDER, help="the registered embedding model")
    parser.add_argument("--no-start", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    agent = deploy(
        args.entry, args.name, args.environment, start=not args.no_start, embedder=args.embedder
    )
    memory = "not started"
    if not args.no_start:
        try:
            hopsworks_part = (
                agent.manifest().get("capabilities", {}).get("custom", {}).get("hopsworks", {})
            )
            memory = hopsworks_part.get("memory", "unknown")
        except Exception:  # noqa: BLE001 - the agent is deployed; only the report is missing
            memory = "unknown"
    print(f"{agent.name}: {agent.url}\nmemory: {memory}")


if __name__ == "__main__":
    main()
