# ruff: noqa: INP001
"""Benchmark the help desk agent against requirements.sla.agent (helpdesk-example).

Sends `--n` chat turns with `agent.chat`, `--concurrency` at a time, and prints one
line, `BENCHMARK {...}`, with what `inference.measured` records:

- `p50_ms`, `p99_ms`: over every turn; a turn that fails counts as the slowest.
- `throughput_qps`: turns completed over the sending window.
- `error_rate`: the share of turns that failed.
- `doc_cited_rate`: of the questions the documents answer, the share whose answer
  links a passage that was read (`[doc p.N ¶M](<url>)`).
- `events_rate`: of the questions about one customer, the share whose reply
  carries that customer's events.

Questions alternate between the documents and one customer (a user id from 1 to
500). A question only events can answer, such as which customers bought a
product, is in neither score.

    hops job deploy helpdesk-example-benchmark benchmarks/benchmark_agent.py \
        --env helpdesk-example-agent-env \
        --args "--agent helpdeskagent --n 50 --concurrency 4" --run --wait
"""

from __future__ import annotations

import argparse
import json
import math
import re
import time
from concurrent.futures import ThreadPoolExecutor


DOCUMENTS = [
    "How long do I have to return an item?",
    "How long does a card refund take?",
    "What can't be returned?",
    "How do I start a return?",
    "What happens if my delivery is late?",
    "How do I change my billing address?",
    "How are PayPal refunds handled?",
    "Do you refund the delivery fee for a late parcel?",
]
CUSTOMER = [
    "Where is their refund?",
    "What did this customer buy recently?",
    "Was any of their deliveries late, and what can we offer?",
    "Can they still return their last purchase?",
]
CITED = re.compile(r"\[[^\[\]]+ p\.\d+ ¶\d+\]\(")


def questions(n: int) -> list[dict]:
    """`n` turns, alternating a question for the documents and one about a customer."""
    turns = []
    for i in range(n):
        if i % 2:
            user_id = 1 + (i * 37) % 500
            turns.append(
                {"q": CUSTOMER[i // 2 % len(CUSTOMER)], "context": {"user_id": user_id}}
            )
        else:
            turns.append({"q": DOCUMENTS[i // 2 % len(DOCUMENTS)], "context": {}})
    return turns


def quantile(values: list[float], q: float) -> float:
    """The q-quantile by nearest rank."""
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, max(0, math.ceil(q * len(ordered)) - 1))]


def summary(rows: list[dict], wall_s: float, concurrency: int) -> dict:
    """What one run measured, from its turns: `{ms, ok, cited, events, kind}` each."""
    slowest = max(r["ms"] for r in rows)
    # A failed turn is not dropped: it counts as the slowest one.
    latencies = [r["ms"] if r["ok"] else slowest for r in rows]
    docs = [r for r in rows if r["kind"] == "documents"]
    customers = [r for r in rows if r["kind"] == "customer"]
    return {
        "turns": len(rows),
        "concurrency": concurrency,
        "p50_ms": round(quantile(latencies, 0.5)),
        "p99_ms": round(quantile(latencies, 0.99)),
        "throughput_qps": round(len(rows) / wall_s, 3),
        "error_rate": round(sum(not r["ok"] for r in rows) / len(rows), 3),
        "doc_cited_rate": round(sum(r["cited"] for r in docs) / max(1, len(docs)), 3),
        "events_rate": round(
            sum(r["events"] for r in customers) / max(1, len(customers)), 3
        ),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--agent", default="helpdeskagent")
    parser.add_argument("--n", type=int, default=50)
    parser.add_argument("--concurrency", type=int, default=4)
    args = parser.parse_args()

    import hopsworks

    agent = hopsworks.login().get_agent_serving().get_agent(args.agent)

    def turn(item: dict) -> dict:
        kind = "customer" if item["context"] else "documents"
        start = time.perf_counter()
        try:
            reply = agent.chat(item["q"], subject="benchmark", context=item["context"])
        except Exception as exc:
            print(f"error: {type(exc).__name__}: {str(exc)[:200]}")
            ms = (time.perf_counter() - start) * 1000
            failed = {"ok": False, "cited": False, "events": False}
            return {"ms": ms, "kind": kind, **failed}
        return {
            "ms": (time.perf_counter() - start) * 1000,
            "ok": True,
            "cited": bool(CITED.search(reply.text or "")),
            "events": bool((reply.metadata or {}).get("events")),
            "kind": kind,
        }

    # One turn that is not counted: the first call sets up the client's connection
    # to the agent, which clients before 5.3 did not share safely between threads.
    agent.chat(DOCUMENTS[0], subject="benchmark")
    began = time.perf_counter()
    with ThreadPoolExecutor(args.concurrency) as pool:
        rows = list(pool.map(turn, questions(args.n)))
    wall_s = time.perf_counter() - began
    print("BENCHMARK " + json.dumps(summary(rows, wall_s, args.concurrency)))


if __name__ == "__main__":
    main()
