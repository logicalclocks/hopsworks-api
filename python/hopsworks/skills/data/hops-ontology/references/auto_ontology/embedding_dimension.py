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
"""Load a sentence-transformers model of the project's Model Registry on CPU, as the ontology app does, and print the size of its vectors.

The ontology factory's models phase runs it as a Python job in the system's environment for `embedding.mode: cpu`, with the model's registry name and version as its arguments.
It prints one JSON line, such as `{"dimension": 768, "load_seconds": 9.8, "peak_mib": 1310}`, and fails with the import error when the environment has no torch or sentence-transformers.
"""

import json
import sys
import tempfile
import time
from pathlib import Path

import hopsworks


def model_directory(root):
    """The sentence-transformers directory under `root`: the shallowest holding a `modules.json`, else `root`, as the app finds it."""
    found = sorted(Path(root).glob("**/modules.json"), key=lambda path: len(str(path)))
    return found[0].parent if found else Path(root)


def _peak_mib():
    """The process's peak memory in MiB; None on Windows, which has no `resource` module and where the script is only tried out."""
    try:
        import resource
    except ImportError:
        return None
    # Linux reports ru_maxrss in KiB.
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024


def measure(name, version):
    """Load version `version` of the registry model `name` and embed one text; the size of its vector, the seconds the download and load took, and the process's peak memory in MiB."""
    from sentence_transformers import SentenceTransformer

    model = hopsworks.login().get_model_registry().get_model(name, version)
    if model is None:
        raise SystemExit(
            f"Version {version} of {name} is not in this project's Model Registry."
        )
    started = time.monotonic()
    with tempfile.TemporaryDirectory() as local:
        encoder = SentenceTransformer(
            str(model_directory(model.download(local))),
            device="cpu",
            local_files_only=True,
        )
        dimension = len(encoder.encode(["dimension"])[0])
    return {
        "dimension": dimension,
        "load_seconds": round(time.monotonic() - started, 1),
        "peak_mib": _peak_mib(),
    }


if __name__ == "__main__":
    print(json.dumps(measure(sys.argv[1], int(sys.argv[2]))))
