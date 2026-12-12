"""Request metrics of an agent deployment, for Prometheus.

A model deployment's predictor is the KServe model server, which times every prediction into `request_predict_seconds` and serves it on `/metrics`.
An agent deployment runs its own server, so it publishes the same histogram for the turns it serves: the deployment dashboards and alerts that read a model's request rate and latency read an agent's with the same queries.
Nothing is recorded or served when `prometheus_client` is not installed.
"""

from __future__ import annotations

import bisect
import threading
import time
from typing import Any


#: The histogram the KServe model server publishes for predictions.
REQUEST_SECONDS = "request_predict_seconds"

# A turn is a model call or several, with tools in between: the KServe default bounds stop at 10 s, where most turns would land in the last bucket.
_BUCKETS_SECONDS = (0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 30, 60, 120, 300, 600)

_A2A_SENDS = ("/message:send", "/message:stream")

_lock = threading.Lock()
# model_name -> [count per bucket, the last being +Inf], and -> total seconds
_counts: dict[str, list[int]] = {}
_sums: dict[str, float] = {}
_registered = False


def _is_turn(scope: dict) -> bool:
    """True for the requests that ask the agent for work: a chat turn, an AG-UI run, an A2A call.

    The probes, the manifest, the Agent Card and the conversation routes are not counted: they would drown the turns in the rate and pull the latency quantiles down.
    """
    if scope.get("method") != "POST":
        return False
    path = scope.get("path") or ""
    if path in ("/v1/chat", "/v1/run", "/a2a"):
        return True
    return path.startswith("/a2a/") and path.endswith(_A2A_SENDS)


def _observe(model_name: str, seconds: float) -> None:
    with _lock:
        counts = _counts.get(model_name)
        if counts is None:
            counts = _counts[model_name] = [0] * (len(_BUCKETS_SECONDS) + 1)
            _sums[model_name] = 0.0
        counts[bisect.bisect_left(_BUCKETS_SECONDS, seconds)] += 1
        _sums[model_name] += seconds


class _Collector:
    """Publishes the request times when Prometheus scrapes the agent."""

    def describe(self) -> list:
        # Claims no name in the registry: an agent that also imports kserve, whose own histogram has this name, must still start.
        return []

    def collect(self):
        from prometheus_client.core import HistogramMetricFamily
        from prometheus_client.utils import floatToGoString

        histogram = HistogramMetricFamily(
            REQUEST_SECONDS,
            "Time the agent took to serve a request, to the end of the reply or of its stream",
            labels=["model_name"],
        )
        with _lock:
            series = {name: (list(_counts[name]), _sums[name]) for name in _counts}
        for name, (counts, total) in series.items():
            cumulative = 0
            buckets = []
            for bound, count in zip(
                [*_BUCKETS_SECONDS, float("inf")], counts, strict=True
            ):
                cumulative += count
                buckets.append((floatToGoString(bound), cumulative))
            histogram.add_metric([name], buckets, total)
        yield histogram


def _register() -> bool:
    """Expose the request times in the default registry, once per process.

    Returns:
        Whether `prometheus_client` is installed, so there is something to serve.
    """
    global _registered
    try:
        from prometheus_client import REGISTRY
    except ImportError:
        return False
    with _lock:
        if not _registered:
            _registered = True
            REGISTRY.register(_Collector())
    return True


def _exposition() -> tuple[bytes, str]:
    """The default registry in the Prometheus text format, and its content type."""
    from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, generate_latest

    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST


class _RequestTimer:
    """ASGI middleware that times every turn request, to the last byte of its reply.

    ASGI rather than a route dependency so a streamed run is timed to the end of its stream, and so a request refused before its route (too large, no caller) is still counted.
    """

    def __init__(self, app: Any, model_name: str):
        self._app = app
        self._model_name = model_name
        # A deployment that has served nothing yet still publishes its series, at zero, so a rate over it is 0 and not "no data".
        with _lock:
            if model_name not in _counts:
                _counts[model_name] = [0] * (len(_BUCKETS_SECONDS) + 1)
                _sums[model_name] = 0.0

    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        if scope.get("type") != "http" or not _is_turn(scope):
            await self._app(scope, receive, send)
            return
        started = time.perf_counter()
        try:
            await self._app(scope, receive, send)
        finally:
            _observe(self._model_name, time.perf_counter() - started)
