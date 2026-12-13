"""Requests for benchmarks/benchmark_inference.py in the recommender deployment's own shape."""

from __future__ import annotations

import random


def requests(project, n: int) -> list[list[dict]]:
    """`n` requests `[{customer_id, k: 12}]` over customers drawn from `customers`."""
    fg = project.get_feature_store().get_feature_group("customers", version=1)
    ids = list(fg.select(["customer_id"]).read()["customer_id"])
    rng = random.Random(20261211)
    return [
        [{"customer_id": customer_id, "k": 12}] for customer_id in rng.sample(ids, min(n, len(ids)))
    ]
