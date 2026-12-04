"""Retrying the platform calls an evaluation job cannot finish without.

Under load the platform can refuse a call it would answer a second later: twelve
monitors of one execution start together, every one of them lists traces and
writes trials, and each of those opens a fresh connection to the online store
after a fresh service lookup. Three of twelve runs failed that way in one
execution -- a 500 on the listing, a 500 fetching the trials feature group --
and the shared-sample guarantee went with them, since three evaluators then
graded nothing.

Only what is safe to repeat goes through here: reads, and online inserts, which
are upserts by primary key. A refusal that is about the request (4xx) is not
retried; it would be refused again. The exception is a rate limit's 429,
which refused the turn before the agent ran it: that is sent again after a
jittered wait (``_until_admitted``).
"""

from __future__ import annotations

import logging
import random
import time
from typing import TYPE_CHECKING, Any, TypeVar


if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

log = logging.getLogger(__name__)

T = TypeVar("T")

#: Waits between attempts, in seconds: three tries over about seven seconds.
TRANSIENT_DELAYS: tuple[float, ...] = (2.0, 5.0)


def _status_of(err: BaseException) -> int | None:
    response = getattr(err, "response", None)
    status = getattr(response, "status_code", None)
    try:
        return int(status) if status is not None else None
    except (TypeError, ValueError):
        return None


def _transient(err: BaseException) -> bool:
    """A server error, or no answer at all; not a refusal of the request itself."""
    status = _status_of(err)
    return status is None or status >= 500


def _retrying(
    call: Callable[[], T],
    *,
    what: str,
    delays: Sequence[float] = TRANSIENT_DELAYS,
    sleep: Callable[[float], Any] = time.sleep,
) -> T:
    """Run ``call``, retrying a transient failure after each of ``delays``."""
    for delay in (*delays, None):
        try:
            return call()
        except Exception as err:  # noqa: BLE001 -- classified below, re-raised when final
            if delay is None or not _transient(err):
                raise
            log.warning("%s failed (%s); retrying in %.0f s", what, err, delay)
            sleep(delay)
    raise AssertionError("unreachable")  # pragma: no cover


#: A turn refused by a rate limit: five tries at most, each wait drawn between
#: zero and 0.5 s doubled per try, capped at 8 s. The full jitter spreads a
#: run's concurrent trials apart instead of sending them back together.
RATE_LIMIT_TRIES = 5
RATE_LIMIT_BASE_S = 0.5
RATE_LIMIT_CAP_S = 8.0


def _until_admitted(
    send: Callable[[], Any],
    *,
    what: str,
    sleep: Callable[[float], Any] = time.sleep,
    jitter: Callable[[], float] = random.random,
) -> Any:
    """Run ``send`` until its response is not a retryable 429, or the tries run out.

    Returns the last response whatever its status, for the caller to classify.
    """
    for attempt in range(RATE_LIMIT_TRIES):
        response = send()
        if response.status_code != 429 or attempt == RATE_LIMIT_TRIES - 1:
            return response
        # Imported here: the SDK package imports hopsworks, which a run that is
        # never rate limited does not need.
        from .sdk._transport import _refusal

        refusal = _refusal(response)
        if not refusal.retryable:
            return response
        if refusal.retry_after is not None:
            wait = float(refusal.retry_after)
        else:
            wait = jitter() * min(RATE_LIMIT_CAP_S, RATE_LIMIT_BASE_S * 2**attempt)
        log.warning("%s rate limited; try %d in %.1f s", what, attempt + 2, wait)
        sleep(wait)
    raise AssertionError("unreachable")  # pragma: no cover
