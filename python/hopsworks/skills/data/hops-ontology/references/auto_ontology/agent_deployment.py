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
"""The name of an ontology system's chat agent deployment, and whether a deployment of that name is the system's.

A deployment's name is lowercase letters and digits, starting with a letter: `deploy_agent` refuses any other (`_DEPLOYMENT_NAME_RE` in `hsml/model_serving.py`).
The backend takes letters and digits with no leading digit, since the name is a segment of the inference URL, and lowercase only, since it names the Kubernetes resources.
Neither checks the length, but the Kubernetes objects the backend makes from the name do.
The deployment's Kubernetes label holds the name (`getBaseServingLabels` in `KubeLabelsUtils.java`), and a label value takes at most 63 characters.
The Services `<name>-predictor`, `<name>-a2a-grpc` and `<name>-keda-interceptor` (`KubeKedaUtils.java`, `AgentExposure.java`) are DNS labels of at most 63 characters, so the name takes at most 46.
The chat app `<name>_chat` is a job name of at most 64 characters (`APP_NAME` in `AgentChatAppController.java`), which leaves 59.
`MAX_NAME` is therefore 46.

Run as a script in the system's directory with the slug, it prints the agent's name as `name_for` reads it from `system.yaml`.
"""

import hashlib
import sys

import yaml


# The longest agent name whose Kubernetes objects all fit: the module docstring says which.
MAX_NAME = 46
# Hex digits of the slug's sha256 a long slug's name ends with.
DIGEST = 12


class AgentConflict(Exception):
    """A deployment of the agent's name is not this system's chat agent; the message tells the user what to do."""


def description(slug):
    """The description the app phase deploys the system's chat agent with, which names the system."""
    return f"Chat agent of the ontology system {slug}"


def agent_name(slug):
    """The agent deployment's name for a system whose `system.yaml` records none yet.

    A slug is lowercase letters, digits and dashes, starting with a letter (`SLUG` in `hopsworks/cli/factory_spec.py`).
    A slug without dashes gives `<slug>agent`; one with dashes gives the slug without them, `agent`, and the positions of its dashes in the slug joined by `x`, so `sales-us` gives `salesusagent5`.
    That name ends in `agent` exactly when the slug has no dash, and after its last `agent` come only digits and `x`, so it gives the slug back: two slugs never share one.
    A name longer than `MAX_NAME` gives way to the slug's first letters and digits, `agent`, and the first `DIGEST` hex digits of the slug's sha256, `MAX_NAME` characters at most.
    After its last `agent` come those `DIGEST` hex digits, which are neither one dash position below `MAX_NAME` nor several joined by `x`, so it is never the name of a slug whose name fits.
    Two long slugs share a name only when their digests' first `DIGEST` hex digits agree.
    """
    dashes = [str(i) for i, c in enumerate(slug) if c == "-"]
    name = slug.replace("-", "") + "agent" + "x".join(dashes)
    if len(name) <= MAX_NAME:
        return name
    digest = hashlib.sha256(slug.encode()).hexdigest()[:DIGEST]
    prefix = slug.replace("-", "")[: MAX_NAME - len("agent") - DIGEST]
    return prefix + "agent" + digest


def recorded_name(system):
    """The agent deployment `system` (the parsed `system.yaml`) records under `serving.deployments`, None before a build recorded one."""
    for entry in ((system or {}).get("serving") or {}).get("deployments") or []:
        if entry.get("role") == "agent":
            return entry["deployment"]
    return None


def name_for(slug, system):
    """The system's agent deployment: the name `system.yaml` records, else the one `agent_name` gives the slug."""
    return recorded_name(system) or agent_name(slug)


def check_agent(deployment, slug):
    """Refuse to update or restart `deployment` unless its description says it is the chat agent of the system `slug`.

    Raises:
        AgentConflict: The deployment is another system's, or no ontology system's; the message names it and what the user does.
    """
    if deployment.description == description(slug):
        return
    raise AgentConflict(
        f"The deployment {deployment.name} is not the chat agent of the ontology system {slug}: "
        f"its description is {deployment.description!r}, not {description(slug)!r}, so it is left as it is. "
        "Record another name for this system's agent in system.yaml, "
        "as {deployment: <name>, role: agent, chat_app: <name>_chat} under serving.deployments, "
        "with lowercase letters and digits starting with a letter, and run the step again."
    )


if __name__ == "__main__":
    with open("system.yaml") as system_yaml:
        print(name_for(sys.argv[1], yaml.safe_load(system_yaml)))
