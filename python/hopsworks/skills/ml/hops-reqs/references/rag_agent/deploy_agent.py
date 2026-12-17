# ruff: noqa: INP001
"""Deploy the help desk agent, with every tier of the agent SDK's memory.

`python deploy_agent.py --entry agent.py --name helpdeskagent --environment <slug>-agent-env --llm default`
creates the agent deployment, or updates it, and starts it.
`--llm` is the model of the project's LLM gateway the agent answers with:
`default` for the project's default model, or `<source>:<id>` as
`ModelServing.get_llm_models()` lists it, such as `EXTERNAL:openai/gpt-5.4`.

Memory is the deployment's policy, never a store built in the agent's code:

| Tier | What it holds | Needs |
| --- | --- | --- |
| Working memory | the turns of this conversation | on by default |
| Short-term memory | older turns folded into a rolling summary | a summarizer |
| Semantic memory | facts the agent remembers about a customer, across conversations | on by default |
| Episodic memory | search over the customer's earlier conversations | on by default |

The summarizer is the one tier that is off unless named: a summary carries the
conversation, so it goes to the same LLM the agent answers with, the agent's
model of the project's LLM gateway. The policy names the gateway and nothing
else, no address and no key: Hopsworks gives the deployment the gateway's
address and the model, and the pod calls it with its own serving key. When the
project has no LLM gateway the agent is deployed with the other three tiers, and
this says how to add the fourth.
"""

from __future__ import annotations

import argparse
import logging

_logger = logging.getLogger("deploy_agent")

EMBEDDER = "helpdesk_embedder"  # the registered model: agent.py's EMBEDDER
MEMORY_MB = 3072  # torch and the embedder; the 1 GB default is OOM-killed
LLM_SOURCES = ("PROJECT", "SHARED", "EXTERNAL")


def llm_pick(value: str) -> dict:
    """`--llm` as `deploy_agent` takes it: `default`, or `<source>:<id>` split at the first colon."""
    if value.strip().lower() == "default":
        return {"source": "DEFAULT"}
    source, colon, model_id = value.partition(":")
    if not colon or source.strip().upper() not in LLM_SOURCES or not model_id.strip():
        raise ValueError(
            f"--llm is default, or <source>:<id> with a source of {', '.join(LLM_SOURCES)}"
        )
    return {"source": source.strip().upper(), "id": model_id.strip()}


def summarizer(models: dict) -> dict | None:
    """The policy's summarizer, the agent's own model, or None when the project has no LLM gateway.

    `models` is `ModelServing.get_llm_models()`.
    A default model that is missing or stopped now does not take the tier away: the
    summary is tried again at each fold, and works once the model answers.
    """
    if not models.get("available"):
        return None
    # No address, model or key here: the pod is given all three for its gateway.
    return {"provider": "gateway"}


def memory_policy(summarize: dict | None, embedder: str = EMBEDDER):
    """Every tier on: the conversation, the summary when there is an LLM, facts and search.

    Search embeds with the model the system registered (`register_embedder.py`),
    the one the agent retrieves with: it is in the project's registry, so a pod
    without internet loads it, where the SDK's default model would not be found.
    """
    from hsml.deployment_memory_config import DeploymentMemoryConfig

    return DeploymentMemoryConfig(summarize=summarize, long_term=True, search={"model": embedder})


def deploy(
    entry: str,
    name: str,
    environment: str,
    start: bool = True,
    embedder: str = EMBEDDER,
    llm: str = "default",
):
    """Create or update the agent deployment `name` from `entry`, and start it."""
    import hopsworks
    from hsml.resources import PredictorResources, Resources

    project = hopsworks.login()
    pick = llm_pick(llm)
    models = project.get_model_serving().get_llm_models()
    summarize = summarizer(models)
    if summarize is None:
        _logger.warning(
            "This project has no LLM gateway (%s): deploying without short-term "
            "memory, and the agent answers with the passages it found. Once a "
            "cluster administrator publishes the gateway, run this again.",
            models.get("reason") or "it is not available",
        )
    agent = project.get_agent_serving().deploy_agent(
        entry,
        name=name,
        environment=environment,
        # Starts with the system's slug: deleting the system with its assets
        # deletes only a deployment whose description names it.
        description="helpdesk-example: answers support questions from the help desk "
        "documents and the customers' events, citing the passages it read",
        llm=pick,  # the model agent.py answers with, and the summarizer folds with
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
    parser.add_argument(
        "--llm",
        default="default",
        help="the agent's model of the project's LLM gateway: default, or <source>:<id>",
    )
    parser.add_argument("--no-start", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    agent = deploy(
        args.entry,
        args.name,
        args.environment,
        start=not args.no_start,
        embedder=args.embedder,
        llm=args.llm,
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
