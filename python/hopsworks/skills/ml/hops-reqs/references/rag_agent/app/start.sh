#!/usr/bin/env bash
# Starts the help desk app: the chat server, the page, then the app's own server.
# The app's command is `bash $APP_DIR/start.sh` (see deploy_app.py).
set -euo pipefail
cd "$(dirname "$0")"

export CHAT_PORT="${CHAT_PORT:-8081}"
export CHAT_TITLE="${CHAT_TITLE:-Help desk}"
export HELPDESK_PAGE_DIR="${HELPDESK_PAGE_DIR:-/tmp/helpdesk-page}"

# Hopsworks' chat server alone, no page: it speaks AG-UI with the agent. Not on
# $APP_PORT, which is this app's own; app.py forwards chat/* to it.
hopsworks-agent-chat --port "$CHAT_PORT" --base-path chat/ &

# The page, from web/main.jsx: React and CopilotKit come from the package. The
# folder is given whole: the build refuses a relative one.
node -e "import('@hopsworks/agent-chat').then((m) => m.buildPage(process.cwd(), process.env.HELPDESK_PAGE_DIR))"

exec uvicorn app:app --host 0.0.0.0 --port "${APP_PORT:-8080}"
