"""Request metrics of an agent deployment, for Prometheus.

A model deployment's predictor is the KServe model server, which times every prediction into `request_predict_seconds` and serves it on `/metrics`.
An agent deployment runs its own server, so it publishes the same histogram for the turns it serves, with the same bucket bounds: the deployment dashboards and alerts that read a model's request rate and latency read an agent's with the same queries, and a query that sums the buckets of predictors and agents together stays a valid distribution.
Those bounds stop at 10 s, which a turn made of model calls and tools often passes, so every turn is also timed into `hopsworks_agent_request_seconds`, whose bounds reach 10 minutes.
Nothing is recorded or served when `prometheus_client` is not installed.
"""

from __future__ import annotations

import contextvars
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
    An A2A message is not told by its path, which it shares with a task read on the JSON-RPC route: the request handler says so, with `_mark_turn`.
    The path is read below where the app is mounted, so an agent mounted in another app counts its turns too.
    """
    if scope.get("method") != "POST":
        return False
    path = scope.get("path") or ""
    root = scope.get("root_path") or ""
    if root and path.startswith(root):
        path = path[len(root) :]
    return path in _TURN_PATHS


class _HttpRequest:
    """One HTTP request being served, which whatever handles it may declare a turn."""

    __slots__ = ("turn",)

    def __init__(self) -> None:
        self.turn = False


# The request the current task serves, set by _RequestTimer. An object rather than a flag: a streamed reply is
# produced in a child task, whose changes to a context variable its parent never sees.
_http_request: contextvars.ContextVar[_HttpRequest | None] = contextvars.ContextVar(
    "hopsworks_agent_http_request", default=None
)


def _mark_turn() -> bool:
    """Declare the HTTP request being served a turn, which its timer then counts when the reply has been sent.

    Returns:
        Whether there is such a request; `False` for a call that came another way, such as gRPC, which the caller times itself.
    """
    request = _http_request.get()
    if request is None:
        return False
    request.turn = True
    return True


def _kserve_histogram() -> Any:
    """KServe's own `request_predict_seconds`, when the process has loaded it."""
    module = sys.modules.get("kserve.metrics")
    return getattr(module, "PREDICT_HIST_TIME", None)


def _adopt_kserve() -> Any:
    """Stop KServe's histogram publishing itself, so `_Collector` publishes it; `None` when it is not loaded.

    The histogram stays in the default registry, where it holds its name, and collects nothing there from now on.
    Taking it out of the registry instead would be late for an exposition already being generated: the registry has listed its collectors by then, and would publish the family twice that once.
    Silenced, it publishes nothing later in that same exposition either, since this collector is registered when the app is built and so comes first.
    """
    histogram = _kserve_histogram()
    if histogram is not None and "collect" not in vars(histogram):
        histogram.collect = list
    return histogram


def _merge(family: Any, theirs: Any) -> None:
    """Add the samples of `theirs` to `family`, both collected from a histogram of the same name.

    A series both have, which is one deployment name used by the agent and by a model served in the same process, is published once: its buckets, count and sum are added up.
    Published twice, Prometheus would refuse the whole scrape.
    """
    at = {
        (sample.name, frozenset(sample.labels.items())): index
        for index, sample in enumerate(family.samples)
    }
    for sample in theirs.samples:
        key = (sample.name, frozenset(sample.labels.items()))
        index = at.get(key)
        if index is None:
            at[key] = len(family.samples)
            family.samples.append(sample)
            continue
        ours = family.samples[index]
        if sample.name.endswith("_created"):
            # when the series began, which is when the earlier of the two did
            value = min(ours.value, sample.value)
        else:
            value = ours.value + sample.value
        family.samples[index] = ours._replace(value=value)


def _declare(model_name: str) -> None:
    """Publish a deployment's series before its first turn.

    A deployment that has served nothing then shows a rate of 0 and not "no data".
    """
    if _shared is None:
        return
    _shared.labels(model_name)
    _agent.labels(model_name)


def _observe(model_name: str, seconds: float) -> None:
    """Count one turn of a deployment that took `seconds`."""
    if _shared is None:
        return
    _shared.labels(model_name).observe(seconds)
    _agent.labels(model_name).observe(seconds)


class _Collector:
    """Publishes the request times when Prometheus scrapes the agent.

    `request_predict_seconds` has one owner in a registry, or the exposition holds the family twice and Prometheus refuses the scrape.
    An agent that imports `kserve` loads KServe's histogram of that name into the same registry, at any time.
    This collector is the owner: it silences KServe's histogram and publishes its series with the agent's own, as one family, whoever generates the exposition.
    The agent's turns stay in the agent's histogram throughout, so their series is the same before and after the import.
    """

    def describe(self) -> list:
        # Claims no name: a claim would make a later `import kserve` fail on a duplicated time series.
        return []

    def collect(self):
        families = _shared.collect()
        kserve = _adopt_kserve()
        if kserve is not None:
            for family in families:
                # the class's own collect: the instance's is silenced
                for theirs in type(kserve).collect(kserve):
                    _merge(family, theirs)
        yield from families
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
            # Loaded before the agent: it is ahead of the collector in the registry, so silenced now.
            _adopt_kserve()
    return True


def _exposition() -> tuple[bytes, str]:
    """The default registry in the Prometheus text format, and its content type."""
    from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, generate_latest

    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST


class _RequestTimer:
    """ASGI middleware that times every turn that arrives over HTTP, to the last byte of its reply.

    ASGI rather than a route dependency so a streamed reply is timed to the end of its stream, and so a turn refused before its route (too large, no caller) is still counted.
    A chat turn and an AG-UI run are told by their path; an A2A message by the request handler, which marks the request while this still times it, so the time means the same over every HTTP route.
    """

    def __init__(self, app: Any, model_name: str):
        self._app = app
        self._model_name = model_name
        _declare(model_name)

    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self._app(scope, receive, send)
            return
        request = _HttpRequest()
        request.turn = _is_turn(scope)
        token = _http_request.set(request)
        started = time.perf_counter()
        try:
            await self._app(scope, receive, send)
        finally:
            _http_request.reset(token)
            if request.turn:
                _observe(self._model_name, time.perf_counter() - started)
