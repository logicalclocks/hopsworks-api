# Memory for an agent on the Claude Agent SDK

The Claude Agent SDK is a harness: inside one run it holds the tool calls and their results, and compacts when the context fills.
Between turns it keeps the conversation in a session, which the CLI writes as a transcript on the pod's disk.

`ctx.claude_session()` keeps that session on HopsFS, under `Resources/agent_sessions/<deployment id>/<session id>/`; the deployment's folder is readable by its owner alone.
It gives the conversation a session id of its own, puts the latest transcript back before the turn when the pod's copy is missing or older (a restart, a scale to zero, a new revision, another replica's turn), and `AgentApp` saves it to HopsFS when the turn ends, failed turns included; a save that fails is logged, and that turn is then in managed memory only.
Deleting the conversation deletes the transcript, and the deployment's message retention applies to it: a session older than the retention is dropped and the conversation goes on from `ctx.history`.
A stored transcript that cannot be read fails the turn with a retryable 503 rather than answering without it.

| Tier | Who holds it |
|---|---|
| Working memory inside a run (tool calls, results, compaction) | the harness |
| Working memory between turns (the conversation) | the harness session, kept on HopsFS: `ctx.claude_session()` |
| Short-term memory (older turns) | the harness, which compacts the session itself |
| Long-term memory (facts, earlier conversations) | managed memory: `ctx.system_context()` and `memory_tools("claude_agents")` |

Managed memory still records every turn: it is what the chat panel's Memory tab shows, and the fallback when a session is lost.

Five rules follow:

- Spread `session.options` into the `ClaudeAgentOptions` of the `query()` that answers the user, and only that one: it holds `session_id` on the first turn and `resume` after, and `cwd` when you passed one to `claude_session(cwd=...)` (then do not pass `cwd` again).
- Put `ctx.history` in the prompt only when `session.resumed` is false (a first turn, or a lost transcript): a resumed session already holds the earlier turns, and the model would read them twice.
- A nested `query()`, such as an analyst the coordinator calls as a tool, gets no session options: it is a run of its own, not the conversation.
- Leave `memory=` off `AgentApp`, as for any agent: an agent that calls `claude_session()` gets the deployment's default policy without a summarizer, since the session carries the conversation.
  `deploy_agent(memory=False)` still makes it stateless: without memory every turn gets a new session that is kept nowhere.
- Pass `tools=[]`: without it every built-in Claude Code tool (Read, Bash, Edit, ...) is available to the model, reading the pod's working directory included. Add built-ins by name only where the agent needs them.

The memory tools are Claude Agent SDK tools, so they go on an in-process MCP server and into `allowed_tools` under their `mcp__<server>__<tool>` names.
`claude_session()` reads and writes files, so an `async` handler calls it in a thread.

```python
# my_agent.py
import asyncio

from claude_agent_sdk import (
    AssistantMessage,
    ClaudeAgentOptions,
    TextBlock,
    create_sdk_mcp_server,
    query,
)
from hopsworks_agents.protocol import AgentApp, AgentError, memory_tools

SYSTEM_PROMPT = "You are a research assistant for the project's data."
SERVER = "memory"
TOOLS = memory_tools("claude_agents")          # remember / recall / forget / search

agent_app = AgentApp(
    name="Research assistant",
    framework="claude_agents",
    # No memory= here: the deployment's policy configures it.
    tool_events=True,
)


def _prompt(history, text):
    """This turn's message after the turns before it, for a session that lost them."""
    lines = [
        f"{'user' if turn.get('role') == 'user' else 'assistant'}: {turn['content']}"
        for turn in history
        if str(turn.get("content") or "").strip()
    ]
    if not lines:
        return text
    return "Conversation so far:\n" + "\n".join(lines) + f"\n\nuser: {text}"


@agent_app.stream
async def stream(request, ctx):
    if not request.text:
        raise AgentError("The message cannot be empty.", status_code=400)
    session = await asyncio.to_thread(ctx.claude_session)
    options = ClaudeAgentOptions(
        **session.options,                     # this conversation's session, kept on HopsFS
        system_prompt=SYSTEM_PROMPT + await ctx.asystem_context(),  # stored facts
        mcp_servers={
            SERVER: create_sdk_mcp_server(name=SERVER, version="1.0.0", tools=TOOLS)
        },
        tools=[],                              # no built-ins: Read, Bash, Edit, ... stay off
        allowed_tools=[f"mcp__{SERVER}__{tool.name}" for tool in TOOLS],
        setting_sources=[],                    # no CLAUDE.md or hooks from the pod's disk
    )
    prompt = (
        request.text
        if session.resumed
        else _prompt(await ctx.ahistory(), request.text)
    )
    async for message in query(prompt=prompt, options=options):
        if isinstance(message, AssistantMessage):
            for block in message.content:
                if isinstance(block, TextBlock):
                    yield block.text


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(agent_app, host="0.0.0.0", port=8080)
```

Add the agent's own tools to `TOOLS`, and a built-in tool only by naming it in both `tools=` and `allowed_tools`.
To give it the Hopsworks skills as well, merge `agent_app.platform_skills.claude_options()` into the options (see **Let the deployed agent use Hopsworks skills** in the skill).

Turns of one conversation answered by different replicas one after another are all kept.
Two replicas answering the same conversation at the same moment save one turn only: HopsFS lets exactly one of them publish, and the other turn is missing from the session though not from managed memory.
On one pod a second turn of a conversation that is still answering is refused with a retryable 409 (`conversation_busy`), since two CLI processes on one transcript would interleave.

Who the long-term facts belong to is decided the same way as for any agent: see **Who long-term memory belongs to** in the skill.
