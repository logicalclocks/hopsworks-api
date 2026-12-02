# A minimal agent on managed memory

The smallest agent that uses every tier: one model call per turn, no framework, about forty lines.
Each numbered comment is one of the hooks; an agent on a framework has the same four, in the places its framework gives them.

```python
# minimal_agent.py
from hopsworks_agents.protocol import AgentApp
from openai import OpenAI

SYSTEM_PROMPT = "You are a helpful assistant. Use what you know about the user."
client = OpenAI()                              # OPENAI_API_KEY from the deployment

agent_app = AgentApp(
    name="Minimal agent",
    framework="custom",                        # one model call: a framework adds nothing
    # 1. The store: no memory= here. The deployment's policy builds it, with
    #    every tier on by default and storage found in the project database.
)


@agent_app.chat                                # a `def` handler runs in a worker thread
def chat(request, ctx):
    # 2. Short-term and long-term memory, read: the rolling summary and the
    #    stored facts as one block. "" when there is nothing yet.
    system = SYSTEM_PROMPT + ctx.system_context()

    # 3. Working memory, read: the turns since the last fold. This turn's
    #    message is not in it yet.
    messages = [
        {"role": "system", "content": system},
        *ctx.history,
        {"role": "user", "content": request.text},
    ]
    reply = client.chat.completions.create(model="gpt-6", messages=messages)
    answer = reply.choices[0].message.content

    # 4. Long-term memory, written: under the user by default, so their next
    #    conversation starts with it; scope="session" keeps it to this one.
    if "call me " in request.text.lower():
        ctx.remember("preferred_name", request.text.lower().split("call me ", 1)[1])

    return answer                              # recorded for you, with the user message


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(agent_app, host="0.0.0.0", port=8080)
```

What the SDK does without being asked, once the store is there:

- records the user message when the turn opens and the reply when it closes, so nothing in the handler writes the conversation;
- folds older turns into the summary after the reply is sent, every `summarize_after_messages` messages;
- serves the conversation list, the transcript and the stored facts to the chat panel's Memory tab.

What stays yours is reading (hooks 2 and 3) and deciding what is worth keeping (hook 4).

**Let the model decide what to remember** instead of hook 4's rule: give it the memory tools.
`memory_tools("plain")` returns `remember`, `recall`, `forget` and `search` as bare functions for a tool-calling loop you write, and `memory_tools("langgraph" | "llamaindex" | "openai_agents" | "claude_agents")` returns them in that framework's tool type.
They take no store or user argument: both come from the turn.

**In an `async def` handler** use the awaited forms, `await ctx.asystem_context()`, `await ctx.ahistory()` and `await ctx.aremember(...)`, so a database round trip does not block the other conversations.

**Check that it is wired.**
`agent.manifest()["capabilities"]["custom"]["hopsworks"]["memory"]` reports `summary` and `state` as true and `source` as `deployment`.
`search` says whether earlier conversations are searched by meaning: the default policy turns it on, with the embedding model registered in the project; off, the `search` tool matches by keyword.
Then say something in one conversation, start a second one as the same `subject`, and ask for it back: `agent.memory_facts(subject)` shows what was stored.

Deploy it like any agent. It imports only `openai`, so the default policy folds the summary with OpenAI on the pod's `OPENAI_API_KEY`:

```bash
hops agent create minimal_agent.py --name minimal_agent --framework custom --chat-contract hopsworks
hops agent start minimal_agent
```

`deploy_agent(..., memory=False)` deploys the same file stateless, since nothing in it builds a store of its own.
`hops agent create` has no option for that or for naming a summarizer (its `--memory` is the pod's memory limit in MB), so use the SDK or the deployment form:

```python
agents.deploy_agent("minimal_agent.py", name="minimal_agent", memory=False)
```
