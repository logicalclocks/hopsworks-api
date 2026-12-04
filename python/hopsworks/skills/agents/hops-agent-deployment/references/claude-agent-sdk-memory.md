# Memory for an agent on the Claude Agent SDK

The Claude Agent SDK is a harness: inside one run it holds the tool calls and their results, and compacts when the context fills.
That is its working memory for the turn, and nothing here replaces it.

What the harness does not give a deployment is the conversation **between** turns.
Its session is a transcript on the pod's local disk, so a restart, a scale to zero or a second replica starts without it.
On Hopsworks the conversation between turns therefore comes from managed memory, exactly as for an agent without a harness:

| Tier | Who holds it |
|---|---|
| Working memory inside a run (tool calls, results, compaction) | the harness |
| Working memory between turns (the conversation) | managed memory: `ctx.history` in the prompt |
| Short-term memory (older turns, folded) | managed memory: `ctx.system_context()` |
| Long-term memory (facts, earlier conversations) | managed memory: `memory_tools("claude_agents")` |

Four rules follow:

- Open a fresh client or `query()` per turn, and do not pass `resume=` or `continue_conversation`: the turns already arrive through `ctx.history`, and a resumed session would hand them to the model a second time.
- Leave `memory=` off `AgentApp`, as for any agent: the deployment's default policy folds with Anthropic, on `ANTHROPIC_API_KEY` or the connected Claude login when the deployment holds no key, and `deploy_agent(memory=False)` still makes it stateless.
- Pass `tools=[]`: without it every built-in Claude Code tool (Read, Bash, Edit, ...) is available to the model, reading the pod's working directory included. Add built-ins by name only where the agent needs them.
- The memory tools are Claude Agent SDK tools, so they go on an in-process MCP server and into `allowed_tools` under their `mcp__<server>__<tool>` names.

```python
# my_agent.py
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
    """This turn's message after the turns before it: every run is a new session."""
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
    options = ClaudeAgentOptions(
        system_prompt=SYSTEM_PROMPT + await ctx.asystem_context(),  # summary + stored facts
        mcp_servers={
            SERVER: create_sdk_mcp_server(name=SERVER, version="1.0.0", tools=TOOLS)
        },
        tools=[],                              # no built-ins: Read, Bash, Edit, ... stay off
        allowed_tools=[f"mcp__{SERVER}__{tool.name}" for tool in TOOLS],
        setting_sources=[],                    # no CLAUDE.md or hooks from the pod's disk
    )
    prompt = _prompt(await ctx.ahistory(), request.text)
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

Who the long-term facts belong to is decided the same way as for any agent: see **Who long-term memory belongs to** in the skill.
