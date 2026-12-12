"""Request metrics of an agent deployment, for Prometheus.

A model deployment's predictor is the KServe model server, which times every prediction into `request_predict_seconds` and serves it on `/metrics`.
An agent deployment runs its own server, so it publishes the same histogram for the turns it serves, with the same bucket bounds: the deployment dashboards and alerts that read a model's request rate and latency read an agent's with the same queries, and a query that sums the buckets of predictors and agents together stays a valid distribution.
Those bounds stop at 10 s, which a turn made of model calls and tools often passes, so every turn is also timed into `hopsworks_agent_request_seconds`, whose bounds reach 10 minutes.
Nothing is recorded or served when `prometheus_client` is not installed.
"""

from __future__ import annotations

import sys
import threading
import time
from typing import Any


#: The histogram the KServe model server publishes for predictions.
REQUEST_SECONDS = "request_predict_seconds"
#: The same turns over bounds wide enough for an agent's latency.
AGENT_REQUEST_SECONDS = "hopsworks_agent_request_seconds"

_AGENT_BUCKETS_SECONDS = (
    0.05,
    0.1,
    0.25,
    0.5,
    1,
    2.5,
    5,
    10,
    20,
    30,
    60,
    120,
    300,
    600,
)

_TURN_PATHS = ("/v1/chat", "/v1/run")

_lock = threading.Lock()
# Created by _register, and held outside the registry: see _Collector.
_shared: Any = None
_agent: Any = None


def _is_turn(scope: dict) -> bool:
    """True for the HTTP requests that ask the agent for a turn: a chat turn or an AG-UI run.

    The probes, the manifest and the conversation routes are not counted: they would drown the turns in the rate and pull the latency quantiles down.
    A2A is not timed here but where a message is handled, since a path cannot tell a message from a task read on its JSON-RPC route and gRPC has no path at all.
    The path is read below where the app is mounted, so an agent mounted in another app counts its turns too.
    """
    if scope.get("method") != "POST":
        return False
    path = scope.get("path") or ""
    root = scope.get("root_path") or ""
    if root and path.startswith(root):
        path = path[len(root) :]
    return path in _TURN_PATHS


def _kserve_histogram() -> Any:
    """KServe's own `request_predict_seconds`, when the process has loaded it."""
    module = sys.modules.get("kserve.metrics")
    return getattr(module, "PREDICT_HIST_TIME", None)


def _declare(model_name: str) -> None:
    """Publish a deployment's series before its first turn.

    A deployment that has served nothing then shows a rate of 0 and not "no data".
    """
    if _shared is None:
        return
    (_kserve_histogram() or _shared).labels(model_name)
    _agent.labels(model_name)


def _observe(model_name: str, seconds: float) -> None:
    """Count one turn of a deployment that took `seconds`."""
    if _shared is None:
        return
    (_kserve_histogram() or _shared).labels(model_name).observe(seconds)
    _agent.labels(model_name).observe(seconds)


class _Collector:
    """Publishes the request times when Prometheus scrapes the agent.

    `request_predict_seconds` has one owner in a registry, or the exposition holds the family twice and Prometheus refuses the scrape.
    An agent that imports `kserve` loads KServe's histogram of that name into the same registry, so from then on the turns are counted into KServe's and this collector leaves the family to it.
    What was counted before that stays behind, which Prometheus reads as a counter reset.
    """

    def describe(self) -> list:
        # Claims no name: a claim would make a later `import kserve` fail on a duplicated time series.
        return []

    def collect(self):
        if _kserve_histogram() is None:
            yield from _shared.collect()
        yield from _agent.collect()


def _register() -> bool:
    """Expose the request times in the default registry, once per process.

    Returns:
        Whether `prometheus_client` is installed, so there is something to serve.
    """
    global _shared, _agent
    try:
        from prometheus_client import REGISTRY, Histogram
    except ImportError:
        return False
    with _lock:
        if _shared is None:
            _agent = Histogram(
                AGENT_REQUEST_SECONDS,
                "Time the agent took to serve a turn, to the end of the reply or of its stream",
                ["model_name"],
                buckets=_AGENT_BUCKETS_SECONDS,
                registry=None,
            )
            # The default bounds, which are the ones KServe's histogram has.
            _shared = Histogram(
                REQUEST_SECONDS,
                "Time the agent took to serve a turn, to the end of the reply or of its stream",
                ["model_name"],
                registry=None,
            )
            REGISTRY.register(_Collector())
    return True


def _exposition() -> tuple[bytes, str]:
    """The default registry in the Prometheus text format, and its content type."""
    from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, generate_latest

    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST


class _RequestTimer:
    """ASGI middleware that times every chat turn and AG-UI run, to the last byte of its reply.

    ASGI rather than a route dependency so a streamed run is timed to the end of its stream, and so a turn refused before its route (too large, no caller) is still counted.
    """

    def __init__(self, app: Any, model_name: str):
        self._app = app
        self._model_name = model_name
        _declare(model_name)

    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        if scope.get("type") != "http" or not _is_turn(scope):
            await self._app(scope, receive, send)
            return
        started = time.perf_counter()
        try:
            await self._app(scope, receive, send)
        finally:
            _observe(self._model_name, time.perf_counter() - started)
