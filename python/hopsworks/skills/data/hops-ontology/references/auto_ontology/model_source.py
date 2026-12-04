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
"""Where the ontology factory's models phase gets each model it serves in the project.

A model comes from the project's Model Registry when a version is there, and from Hugging Face only when none is and the cluster can download it.
An air-gapped cluster therefore serves the models a user saved into the registry by hand, and stops with what to do when one is missing.
"""

import re

import requests
from hopsworks.client.exceptions import HuggingFaceImportException, RestAPIError


# Seconds: long enough for huggingface.co to answer, short enough that an
# air-gapped cluster does not wait for a backend import to fail.
REACH_SECONDS = 10


class ModelUnavailable(Exception):
    """The model is not in the project's Model Registry and the cluster cannot get it; the message tells the user what to do."""


class DeploymentConflict(Exception):
    """The deployment of the model's name serves another model or version; the message tells the user what to do."""


def model_for(
    mr,
    registry_name,
    *,
    repo=None,
    revision=None,
    version=None,
    hf_token=None,
    role="embedding model",
):
    """The model to serve, and whether its description names `revision`.

    With `version`, that version of `registry_name`; without, the newest version under that name whose description names `revision`, else the newest version, one a user saved by hand.
    Only when the registry has none, and `repo` is given, is `repo` imported from Hugging Face at `revision`, and only when `huggingface.co` answers within `REACH_SECONDS`.

    Raises:
        ModelUnavailable: The registry has no such version and the model cannot be imported; the message names the model, why, and what the user does, with `role` the kind of model to choose instead.
    """
    models = mr.get_models(registry_name) or []
    if version is not None:
        models = [m for m in models if m.version == version]
    pinned = [m for m in models if revision and revision in (m.description or "")]
    if models:
        return max(pinned or models, key=lambda m: m.version), bool(pinned)
    if repo is None:
        named = f"Version {version} of {registry_name}" if version else registry_name
        raise ModelUnavailable(
            f"{named} is not in this project's Model Registry. "
            f"Save the sentence-transformers model directory there as a Python model named {registry_name} before the app can run, "
            f"or choose another {role} in the factory."
        )
    unreachable = _unreachable_reason(repo, revision)
    if unreachable is not None:
        raise ModelUnavailable(
            _unreachable(repo, revision, registry_name, role, unreachable)
        )
    try:
        return mr.hf_download(repo, hf_token=hf_token, revision=revision), True
    except (HuggingFaceImportException, RestAPIError) as e:
        raise ModelUnavailable(
            _unreachable(repo, revision, registry_name, role, f"the import failed: {e}")
        ) from e


def deployment_name(registry_name):
    """The CPU embedding deployment of a Model Registry model: `mr`, the name's letters and digits in lowercase, at most 24, and `embed`.

    A deployment name is letters and digits starting with a letter, and the `mr` keeps it apart from `e5baseembed`, `e5smallembed` and `nemotronembed`.
    """
    return "mr" + re.sub(r"[^a-z0-9]", "", registry_name.lower())[:24] + "embed"


def check_deployment(deployment, model):
    """Refuse to reuse `deployment` for `model` unless it serves that model at that version.

    Two registry names that differ only in case and punctuation, or after their first 24 letters and digits, get one `deployment_name`, and the project's systems share a deployment, so one that serves another model or version is left as it is.

    Raises:
        DeploymentConflict: The deployment serves another model or version; the message names both and what the user does.
    """
    served = (deployment.model_name, deployment.model_version)
    if served == (model.name, model.version):
        return
    raise DeploymentConflict(
        f"The deployment {deployment.name} serves {served[0]} version {served[1]}, "
        f"not {model.name} version {model.version}, and the project's ontology systems share it, so it is left as it is. "
        f"Choose {served[0]} version {served[1]} or another embedding model in the factory, "
        f"or delete {deployment.name} once no system embeds with it, so that this phase creates it again."
    )


def _unreachable_reason(repo, revision):
    """Why `huggingface.co` cannot be reached from here, or None when it answers at all."""
    try:
        requests.get(
            f"https://huggingface.co/api/models/{repo}/revision/{revision}",
            timeout=REACH_SECONDS,
        )
    except requests.Timeout:
        return f"huggingface.co did not answer within {REACH_SECONDS} s"
    except requests.RequestException as e:
        return f"huggingface.co could not be reached: {type(e).__name__}"
    return None


def _unreachable(repo, revision, registry_name, role, reason):
    return (
        f"{repo} at revision {revision} is not in this project's Model Registry, "
        f"and the cluster cannot download it from Hugging Face ({reason}). "
        f"Put it into the Model Registry under the name {registry_name} before the app can run: "
        "download the model directory on a machine with internet access, bring it into the cluster, "
        f"and save it as a Python model named {registry_name} with {repo} and {revision} in its description, "
        "as the hops-ontology skill's README shows under 'A model the cluster cannot download'. "
        f"Or choose another {role} in the factory."
    )
