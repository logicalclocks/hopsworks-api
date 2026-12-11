# ruff: noqa: INP001
"""Create the help desk app for an agent deployment, or restart it with new files.

    python deploy_app.py --name helpdesk --agent helpdeskagent --path Resources/helpdesk/app

`--path` is the project folder holding `app.py`, `start.sh` and `web/` (upload
this folder there first). The app is created with `agent=`: Hopsworks then tells it
where the agent is inside the cluster and gives it the key the proxy signs members'
names with, which is what the chat server needs to know who is chatting.
"""

from __future__ import annotations

import argparse


def deploy(project, name: str, agent_name: str, path: str, environment: str):
    """The running app `name`, created for the agent or restarted."""
    apps = project.get_app_api()
    app = apps.get_app(name)
    if app is not None:
        app.redeploy() if app.serving else app.run()
        return app
    agent = project.get_agent_serving().get_agent(agent_name)
    if agent is None:
        raise SystemExit(f"the agent {agent_name} is not deployed")
    app = apps.create_app(
        name,
        app_path=f"{path.rstrip('/')}/app.py",
        app_kind="CUSTOM",
        entrypoint_command="bash $APP_DIR/start.sh",
        app_port=8080,
        environment=environment,
        agent=agent,
        readiness_probe_path="/health",
        db_access=False,
    )
    app.run()  # created stopped
    return app


if __name__ == "__main__":
    import hopsworks

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--name", required=True)
    parser.add_argument("--agent", required=True)
    parser.add_argument("--path", required=True)
    parser.add_argument("--environment", default="python-app-pipeline")
    args = parser.parse_args()
    created = deploy(hopsworks.login(), args.name, args.agent, args.path, args.environment)
    print(created.app_url)
