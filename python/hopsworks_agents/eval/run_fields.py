"""Fields every runner reads off a run row, spelled once.

A module of its own so the three runners can share it without importing each
other: the suite runner imports the sample runner, so a helper in either is a
cycle for the third.
"""

from __future__ import annotations

from typing import Any


def _run_trials(run: dict[str, Any], default: int) -> int:
    """The run's trial budget, however the server spelled it.

    The field is ``nTrials``; a backend before the wire name was pinned sent it as
    ``ntrials`` (Jackson's reading of a getter with two leading capitals), and a
    review that read neither ran with its ceiling instead of its budget.
    """
    for key in ("nTrials", "ntrials", "n_trials"):
        if run.get(key) not in (None, ""):
            try:
                return int(run[key])
            except (TypeError, ValueError):
                return default
    return default


def _deployment_ready_timeout_s(run: dict[str, Any], default: float) -> float:
    """How long to wait for the run's deployment to answer at all.

    A deployment reached through the KEDA interceptor is held there for its cold-start timeout while it wakes, and the run row says how long that is.
    Giving up sooner would refuse a suite for an agent the interceptor was still, rightly, waiting for.
    Never shorter than the default, which is what a deployment restarted by an update needs.
    """
    try:
        cold_start = float(run.get("agentColdStartTimeoutS") or 0)
    except (TypeError, ValueError):
        return default
    return max(default, cold_start)
