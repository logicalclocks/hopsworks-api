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
"""Print, as one JSON line, the ontology app and the relate the environment running it ships.

`{"version": ..., "commit": ..., "ref": ..., "agent": ..., "relate": ...}`: the installed `auto-ontology-server`'s version, and the git commit and the ref it was asked for that pip recorded for it in `direct_url.json`, both `null` for a package installed from a wheel; all three `null` when it is not installed.
`ref` is a branch name when the app was installed from a branch, and the commit itself when it was installed at a commit.
`agent` is whether the app's chat agent, `auto_ontology.agent.app`, can be imported there, which the launcher the app phase deploys does first.
`relate` is the version `relate --version` reports, `null` without a `relate` on the PATH.
The ontology factory's env phase runs it as a Python job in `python-agent-pipeline`, since the environment's library list can lag an image pushed after it.
"""

import importlib
import json
import re
import subprocess
from importlib import metadata


def installed() -> dict:
    try:
        found = metadata.distribution("auto-ontology-server")
    except metadata.PackageNotFoundError:
        return {"version": None, "commit": None, "ref": None}
    origin = json.loads(found.read_text("direct_url.json") or "{}")
    vcs = origin.get("vcs_info") or {}
    return {
        "version": found.version,
        "commit": vcs.get("commit_id"),
        "ref": vcs.get("requested_revision"),
    }


def agent() -> bool:
    try:
        importlib.import_module("auto_ontology.agent.app")
    except Exception:  # noqa: BLE001 - whatever stops the import stops the launcher too
        return False
    return True


def relate_cli() -> str | None:
    try:
        done = subprocess.run(
            ["relate", "--version"],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    # `Relate v1.5.0` and a license line
    found = re.match(r"Relate v(\S+)", done.stdout)
    return found.group(1) if found else None


if __name__ == "__main__":
    print(json.dumps({**installed(), "agent": agent(), "relate": relate_cli()}))
