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
"""The system's chat agent, as its agent deployment runs it.

The app phase writes this beside `ontology.yaml` with the system's directory in place of `<SYSTEM_DIR>`, and deploys it.
The agent is an `AgentApp` of the Hopsworks agent SDK: it asks the system's app for whoever is chatting, so it needs the app running.
"""

from auto_ontology.agent.app import build_app


# The system's directory, as the deployment mounts the project.
SYSTEM = "/hopsfs/<SYSTEM_DIR>"

agent_app = build_app(SYSTEM)

if __name__ == "__main__":
    import uvicorn

    uvicorn.run(agent_app, host="0.0.0.0", port=8080)
