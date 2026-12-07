"""What an evaluation job retries, and what it lets fail.

Twelve monitors of one execution start together; under that load the platform
refused three of them a listing or a feature-group read it would have answered a
moment later, and those three graded nothing.
"""

import json

import pytest
import requests
from hopsworks_agents.eval._retry import (
    RATE_LIMIT_BASE_S,
    RATE_LIMIT_CAP_S,
    RATE_LIMIT_TRIES,
    _retrying,
    _until_admitted,
)


class Refused(Exception):
    def __init__(self, status):
        super().__init__(f"HTTP {status}")
        self.response = type("Response", (), {"status_code": status})()


def flaky(*failures, result="ok"):
    calls = []

    def call():
        calls.append(1)
        if len(calls) <= len(failures):
            raise failures[len(calls) - 1]
        return result

    return call, calls


def test_a_server_error_is_retried_until_it_answers():
    call, calls = flaky(Refused(500), Refused(503))
    assert _retrying(call, what="listing", sleep=lambda _s: None) == "ok"
    assert len(calls) == 3


def test_no_answer_at_all_is_retried_too():
    call, calls = flaky(ConnectionError("reset"))
    assert _retrying(call, what="listing", sleep=lambda _s: None) == "ok"
    assert len(calls) == 2


def test_a_refusal_of_the_request_is_not():
    call, calls = flaky(Refused(404))
    with pytest.raises(Refused):
        _retrying(call, what="listing", sleep=lambda _s: None)
    assert len(calls) == 1


def test_it_gives_up_after_the_last_wait():
    call, calls = flaky(Refused(500), Refused(500), Refused(500))
    with pytest.raises(Refused):
        _retrying(call, what="listing", sleep=lambda _s: None)
    assert len(calls) == 3


def response(status, body="", headers=None):
    r = requests.Response()
    r.status_code = status
    r._content = body.encode()
    r.headers.update(headers or {})
    return r


NGINX_429 = "<html><head><title>429 Too Many Requests</title></head></html>"


def sending(*responses):
    sent = []

    def send():
        sent.append(1)
        return responses[min(len(sent), len(responses)) - 1]

    return send, sent


def test_a_rate_limited_turn_is_sent_again_after_a_jittered_wait():
    send, sent = sending(
        response(429, NGINX_429), response(429, NGINX_429), response(200)
    )
    waits = []
    got = _until_admitted(send, what="turn", sleep=waits.append, jitter=lambda: 1.0)
    assert got.status_code == 200
    assert len(sent) == 3
    # full jitter at its top: the base, doubled once
    assert waits == [RATE_LIMIT_BASE_S, RATE_LIMIT_BASE_S * 2]


def test_the_wait_is_drawn_below_a_capped_ceiling_and_the_tries_are_bounded():
    send, sent = sending(response(429, NGINX_429))
    waits = []
    got = _until_admitted(send, what="turn", sleep=waits.append, jitter=lambda: 0.999)
    assert got.status_code == 429
    assert len(sent) == RATE_LIMIT_TRIES == 5
    assert len(waits) == RATE_LIMIT_TRIES - 1
    assert all(0 <= w <= RATE_LIMIT_CAP_S for w in waits)
    assert waits == sorted(waits)


def test_a_retry_after_is_honoured():
    send, _ = sending(response(429, NGINX_429, {"Retry-After": "3"}), response(200))
    waits = []
    _until_admitted(send, what="turn", sleep=waits.append, jitter=lambda: 0.0)
    assert waits == [3.0]


def test_an_agents_own_429_that_says_not_retryable_is_not_sent_again():
    envelope = {"detail": {"code": "quota", "message": "no", "retryable": False}}
    send, sent = sending(response(429, json.dumps(envelope)), response(200))
    waits = []
    got = _until_admitted(send, what="turn", sleep=waits.append)
    assert got.status_code == 429
    assert len(sent) == 1
    assert waits == []


def test_other_failures_are_returned_at_once():
    send, sent = sending(response(503, "<html>down</html>"), response(200))
    assert _until_admitted(send, what="turn", sleep=lambda _s: None).status_code == 503
    assert len(sent) == 1
