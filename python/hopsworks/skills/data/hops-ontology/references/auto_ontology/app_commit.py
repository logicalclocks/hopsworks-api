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
"""Print, as one JSON line, the ontology app the environment running it ships.

`{"version": ..., "commit": ...}`: the installed `auto-ontology-server`'s version and the git commit pip recorded for it in `direct_url.json`, `null` for a package installed from a wheel; `{"version": null, "commit": null}` when it is not installed.
The ontology factory's env phase runs it as a Python job in `python-feature-pipeline`.
"""

import json
from importlib import metadata


def installed() -> dict:
    try:
        found = metadata.distribution("auto-ontology-server")
    except metadata.PackageNotFoundError:
        return {"version": None, "commit": None}
    origin = json.loads(found.read_text("direct_url.json") or "{}")
    return {
        "version": found.version,
        "commit": (origin.get("vcs_info") or {}).get("commit_id"),
    }


if __name__ == "__main__":
    print(json.dumps(installed()))
