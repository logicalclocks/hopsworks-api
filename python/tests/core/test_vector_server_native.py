#
#   Copyright 2026 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#
"""hopsworks-native's feature vector reads against the Python REST engine they replace.

A stand-in server answers from rows the RonDB REST server returned for a feature of every type
it serves, and each read is made with hopsworks-native and without it.
"""

from __future__ import annotations

import datetime
import json
import math
import queue
import signal
import threading
import time
import types
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import requests
from hopsworks_common import client
from hopsworks_common.client import online_store_rest_client
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.core.constants import HAS_HOPSWORKS_NATIVE, HAS_POLARS
from hsfs import feature, feature_group, serving_key, training_dataset_feature
from hsfs.core import online_store_rest_client_engine, vector_server


if HAS_POLARS:
    import polars.testing


pytestmark = pytest.mark.skipif(
    not HAS_HOPSWORKS_NATIVE, reason="hopsworks-native is not installed"
)

FIXTURE = json.loads(
    (
        Path(__file__).parents[1] / "fixtures" / "rdrs_feature_vector_fixtures.json"
    ).read_text()
)
FEATURES = FIXTURE["features"]
ROWS = FIXTURE["rows"]
FG_ID = 30

# The Avro types of the complex features, which their decoders are built from.
COMPLEX_AVRO = {
    "f_arr_int": {"type": "array", "items": ["null", "int"]},
    "f_arr_double": {"type": "array", "items": ["null", "double"]},
    "f_arr_str": {"type": "array", "items": ["null", "string"]},
    "f_arr_arr": {
        "type": "array",
        "items": ["null", {"type": "array", "items": ["null", "long"]}],
    },
    "f_struct": {
        "type": "record",
        "name": "f_struct_struct",
        "fields": [
            {"name": "a", "type": ["null", "int"]},
            {"name": "b", "type": ["null", "string"]},
            {
                "name": "c",
                "type": ["null", {"type": "array", "items": ["null", "double"]}],
            },
        ],
    },
}


class _RdrsStandIn(BaseHTTPRequestHandler):
    """Answers as the RonDB REST server does, from the recorded rows: a key it has no row for is MISSING with a 404 read.

    The key 503 gets a 503 with a reason phrase of the server's own and a Latin-1 header, the key 101 the same after an interim 100 Continue, the key 302 a redirect to another host, the key 500 a 200 whose body has no features, the key 600 a 200 whose body is not JSON, and the key 700 its answer after three seconds; `requests` records the path of every POST and `headers` its headers.
    """

    protocol_version = "HTTP/1.1"
    requests: list[str] = []
    headers: list[dict[str, str]] = []
    # The recorded columns it answers with, a view's features.
    features = FEATURES
    # Rows a batch answer carries beyond one per key: a copy of its first row each, or fewer rows when negative.
    extra_rows = 0
    # JSON literals json.dumps cannot write, as the string values they replace in an answer.
    literals: dict[str, str] = {}
    # Headers of every answer with feature vectors, as `(name, value)` written as they are.
    answer_headers: list[tuple[str, str]] = []

    def log_message(self, *args):
        pass

    def _send(self, body, status=200, headers=(), reason=None):
        if isinstance(body, bytes):
            payload = body
        else:
            text = json.dumps(body)
            for marker, literal in _RdrsStandIn.literals.items():
                text = text.replace(json.dumps(marker), literal)
            payload = text.encode()
        self.send_response(status, reason)
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        self._send({})

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        _RdrsStandIn.requests.append(self.path)
        # ureq writes header names in lower case.
        _RdrsStandIn.headers.append({k.lower(): v for k, v in self.headers.items()})
        entries = request["entries"]
        ids = {
            e.get("id") for e in (entries if isinstance(entries, list) else [entries])
        }
        if 101 in ids:
            self.wfile.write(b"HTTP/1.1 100 Continue\r\n\r\n")
        if 503 in ids or 101 in ids:
            self._send(
                {"message": "unavailable"},
                status=503,
                headers=[("X-Info", "café")],
                reason="service in maintenance",
            )
            return
        if 700 in ids:
            time.sleep(3)
        if 600 in ids:
            self._send(b"<html>maintenance</html>")
            return
        if 302 in ids:
            self._send({}, status=302, headers=[("Location", "http://login.example/")])
            return
        if 500 in ids:
            self._send({"status": "ERROR"})
            return
        detailed = request["options"]["includeDetailedStatus"]

        kept = [i for i, f in enumerate(FEATURES) if f in _RdrsStandIn.features]

        def answer(entry):
            row = ROWS.get(str(entry.get("id")))
            if row is not None:
                row = [row[i] for i in kept]
            if row is None:
                missing = [entry.get("id")] + [None] * (len(kept) - 1)
                return (
                    missing,
                    "MISSING",
                    [{"featureGroupId": FG_ID, "httpStatus": 404}],
                )
            return row, "COMPLETE", [{"featureGroupId": FG_ID, "httpStatus": 200}]

        if self.path.endswith("/batch_feature_store"):
            answers = [answer(entry) for entry in request["entries"]]
            if _RdrsStandIn.extra_rows >= 0:
                answers += answers[:1] * _RdrsStandIn.extra_rows
            else:
                answers = answers[: _RdrsStandIn.extra_rows]
            body = {
                "features": [a[0] for a in answers],
                "metadata": [],
                "status": [a[1] for a in answers],
            }
            if detailed:
                body["detailedStatus"] = [a[2] for a in answers]
        else:
            row, status, read = answer(request["entries"])
            body = {"features": row, "metadata": [], "status": status}
            if detailed:
                body["detailedStatus"] = read
        self._send(body, headers=_RdrsStandIn.answer_headers)


@pytest.fixture
def rdrs():
    _RdrsStandIn.requests.clear()
    _RdrsStandIn.headers.clear()
    _RdrsStandIn.features = FEATURES
    _RdrsStandIn.extra_rows = 0
    _RdrsStandIn.literals = {}
    _RdrsStandIn.answer_headers = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _RdrsStandIn)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server.server_address[1]
    server.shutdown()


@pytest.fixture
def server(rdrs, monkeypatch):
    """A vector server over the recorded feature view, reading through the REST client from the stand-in."""
    return _vector_server(rdrs, monkeypatch, FEATURES)


@pytest.fixture
def server_without_decimal(rdrs, monkeypatch):
    """The same over the view without its decimal feature, whose batches come back as Arrow."""
    features = [f for f in FEATURES if not f[1].lower().startswith("decimal")]
    _RdrsStandIn.features = features
    return _vector_server(rdrs, monkeypatch, features)


def _vector_server(rdrs, monkeypatch, view_features):
    import hopsworks_common.connection

    monkeypatch.setattr(hopsworks_common.connection, "_hsfs_engine_type", "python")
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE", raising=False)
    monkeypatch.setattr(client, "_is_external", lambda: False)
    singleton = online_store_rest_client.OnlineStoreRestClientSingleton
    monkeypatch.setattr(singleton, "_check_hopsworks_connection", lambda self: None)
    monkeypatch.setattr(
        singleton,
        "_get_default_dynamic_parameters_config",
        lambda self: {
            singleton.HOST: "127.0.0.1",
            singleton.PORT: rdrs,
            singleton.CA_CERTS: None,
        },
    )
    monkeypatch.setattr(online_store_rest_client, "_online_store_rest_client", None)

    fg = feature_group.FeatureGroup(
        name="types_probe",
        version=1,
        featurestore_id=1,
        primary_key=["id"],
        features=[feature.Feature(name, type_) for name, type_ in view_features],
        online_enabled=True,
        id=FG_ID,
    )
    fg._subject = {
        "id": 1,
        "schema": json.dumps(
            {
                "type": "record",
                "name": "types_probe_1",
                "namespace": "test_featurestore.db",
                "fields": [{"name": "id", "type": ["null", "long"]}]
                + [{"name": n, "type": ["null", t]} for n, t in COMPLEX_AVRO.items()],
            }
        ),
    }
    features = [
        training_dataset_feature.TrainingDatasetFeature(
            name=name,
            type=type_,
            index=i,
            featuregroup=fg,
            feature_group_feature_name=name,
        )
        for i, (name, type_) in enumerate(view_features)
    ]
    view = types.SimpleNamespace(
        name="types_probe_nomap",
        version=1,
        features=features,
        labels=[],
        logging_enabled=False,
        transformation_functions=[],
        _on_demand_transformation_functions=[],
        query=types.SimpleNamespace(_left_feature_group=fg),
        get_parent_feature_groups=lambda: types.SimpleNamespace(accessible=[fg]),
    )
    server = vector_server.VectorServer(
        feature_store_id=1,
        features=features,
        serving_keys=[
            serving_key.ServingKey(feature_name="id", join_index=0, feature_group=fg)
        ],
        feature_store_name="test_featurestore",
        feature_view_name=view.name,
        feature_view_version=1,
    )
    server._init_serving(
        view,
        training_dataset_version=None,
        external=False,
        init_sql_client=False,
        init_rest_client=True,
        reset_rest_client=True,
        config_rest_client={"api_key": "key", "use_ssl": False, "verify_certs": False},
        default_client="rest",
    )
    return server


@pytest.mark.parametrize("native_reads", [True, False], ids=["native", "python"])
def test_logout_closes_rondb_connections(rdrs, monkeypatch, native_reads):
    import hopsworks

    closed = queue.Queue()
    finish = _RdrsStandIn.finish

    def record_disconnect(handler):
        try:
            finish(handler)
        finally:
            closed.put(handler.client_address)

    monkeypatch.setattr(_RdrsStandIn, "finish", record_disconnect)
    monkeypatch.setattr(
        online_store_rest_client.OnlineStoreRestClientSingleton,
        "_DEFAULT_ONLINE_STORE_REST_CLIENT_MAX_CONNECTIONS",
        1,
    )
    server = _vector_server(rdrs, monkeypatch, FEATURES)
    if not native_reads:
        monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "read")

    # Retain the traceback through logout, as a caller handling a failed read can.
    with pytest.raises(RestAPIError) as failure:
        server._get_feature_vector(
            entry={"id": 503},
            return_type="list",
            vector_db_features=None,
            force_rest_client=True,
        )
    previous = online_store_rest_client._get_instance()
    assert (previous._native is not None) == native_reads
    assert closed.empty()
    hopsworks.logout()

    assert failure.value.response.status_code == 503
    assert online_store_rest_client._online_store_rest_client is None
    expected = 2 if native_reads else 1
    assert len({closed.get(timeout=5) for _ in range(expected)}) == expected
    hopsworks.logout()

    online_store_rest_client._init_or_reset_online_store_rest_client(
        optional_config={"api_key": "new-key", "use_ssl": False, "verify_certs": False}
    )
    assert online_store_rest_client._get_instance() is not previous
    hopsworks.logout()
    assert closed.get(timeout=5)


@pytest.mark.parametrize("native_reads", [True, False], ids=["native", "python"])
def test_a_read_in_flight_finishes_after_logout(server, monkeypatch, native_reads):
    from concurrent.futures import ThreadPoolExecutor

    import hopsworks

    received = threading.Event()
    reply = threading.Event()
    post = _RdrsStandIn.do_POST

    def wait_for_logout(handler):
        received.set()
        if reply.wait(timeout=5):
            post(handler)

    monkeypatch.setattr(_RdrsStandIn, "do_POST", wait_for_logout)
    if not native_reads:
        monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "read")
    with ThreadPoolExecutor(max_workers=1) as executor:
        read = executor.submit(
            server._get_feature_vector,
            entry={"id": 3},
            return_type="list",
            vector_db_features=None,
            force_rest_client=True,
            timeout=10,
        )
        try:
            assert received.wait(timeout=5)
            hopsworks.logout()
        finally:
            reply.set()
        assert read.result(timeout=5)[0] == 3


def _record_native_reads(server, monkeypatch):
    """The list every result of the engine's native read is appended to."""
    engine = server.rest_client_engine
    read = engine._native_read
    results = []

    def recorded(*args, **kwargs):
        results.append(read(*args, **kwargs))
        return results[-1]

    monkeypatch.setattr(engine, "_native_read", recorded)
    return results


def _outcome(call):
    try:
        return call()
    except Exception as e:  # noqa: BLE001 - an error is compared as a result
        return e


def _both_ways(server, mocker, monkeypatch, call):
    """What `call` returns or raises without hopsworks-native and with it, and what each native read returned."""
    monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "1")
    python = _outcome(call)
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE")
    native_results = _record_native_reads(server, monkeypatch)
    rust = _outcome(call)
    assert native_results, "the read did not go through hopsworks-native"
    assert all(
        r is not online_store_rest_client_engine._NOT_NATIVE for r in native_results
    )
    return python, rust, native_results


def _assert_same_values(rust, python):
    """Equal, and the same Python type for every feature of every vector."""
    assert rust == python
    rust_rows = rust if rust and isinstance(rust[0], list) else [rust]
    python_rows = python if python and isinstance(python[0], list) else [python]
    for r, p in zip(rust_rows, python_rows, strict=True):
        if r is None:
            continue
        assert [type(v) for v in r] == [type(v) for v in p]


def _assert_same(rust, python, return_type):
    if isinstance(python, Exception) or isinstance(rust, Exception):
        # numpy cannot hold the ragged arrays of this view, with hopsworks-native or without.
        assert type(rust) is type(python)
        assert str(rust) == str(python)
    elif return_type == "list":
        _assert_same_values(rust, python)
    elif return_type == "pandas":
        pd.testing.assert_frame_equal(rust, python)
    elif return_type == "polars":
        polars.testing.assert_frame_equal(rust, python)
    else:
        assert rust.dtype == python.dtype
        assert rust.tolist() == python.tolist()


RETURN_TYPES = ["list", "pandas", "numpy"] + (["polars"] if HAS_POLARS else [])
PRESENT = [0, 1, 3, 7, 12, 30]


# allow_missing reads through the Python engine (test_allow_missing_reads_through_the_python_engine).
@pytest.mark.parametrize("return_type", RETURN_TYPES)
@pytest.mark.parametrize(
    "keys", [PRESENT, [0, 999999, 3], [7]], ids=["present", "one_missing", "all_null"]
)
def test_a_batch_reads_as_the_python_engine_reads_it(
    server, mocker, monkeypatch, keys, return_type
):
    def call():
        return server._get_feature_vectors(
            entries=[{"id": i} for i in keys],
            return_type=return_type,
            allow_missing=False,
            vector_db_features=[],
            force_rest_client=True,
        )

    python, rust, _ = _both_ways(server, mocker, monkeypatch, call)

    _assert_same(rust, python, return_type)


@pytest.mark.parametrize("return_type", RETURN_TYPES)
@pytest.mark.parametrize("key", [3, 7, 999999], ids=["present", "all_null", "missing"])
def test_a_single_vector_reads_as_the_python_engine_reads_it(
    server, mocker, monkeypatch, key, return_type
):
    def call():
        return server._get_feature_vector(
            entry={"id": key},
            return_type=return_type,
            allow_missing=False,
            vector_db_features=None,
            force_rest_client=True,
        )

    python, rust, _ = _both_ways(server, mocker, monkeypatch, call)

    _assert_same(rust, python, return_type)


@pytest.mark.parametrize("return_type", ["pandas"] + (["polars"] if HAS_POLARS else []))
def test_a_frame_is_built_from_arrow(
    server_without_decimal, mocker, monkeypatch, return_type
):
    import pyarrow as pa

    server = server_without_decimal

    def call():
        return server._get_feature_vectors(
            entries=[{"id": i} for i in PRESENT],
            return_type=return_type,
            vector_db_features=[],
            force_rest_client=True,
        )

    python, rust, native_results = _both_ways(server, mocker, monkeypatch, call)

    assert isinstance(native_results[0], pa.RecordBatch)
    _assert_same(rust, python, return_type)


@pytest.mark.parametrize("return_type", ["pandas"] + (["polars"] if HAS_POLARS else []))
def test_a_frame_with_a_decimal_is_built_from_python_values(
    server, mocker, monkeypatch, return_type
):
    """A decimal keeps the type json gives it, int or float, as the frame of the Python engine does."""

    def call():
        return server._get_feature_vectors(
            entries=[{"id": i} for i in PRESENT],
            return_type=return_type,
            vector_db_features=[],
            force_rest_client=True,
        )

    python, rust, native_results = _both_ways(server, mocker, monkeypatch, call)

    assert isinstance(native_results[0], list)
    _assert_same(rust, python, return_type)


def test_floats_the_server_writes_as_whole_numbers_are_floats(server, monkeypatch):
    """The server writes 0.0 as 0, which json reads as an int."""
    monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "1")
    vector = server._get_feature_vector(
        entry={"id": 0},
        return_type="list",
        vector_db_features=None,
        force_rest_client=True,
    )
    names = [name for name, _ in FEATURES]

    for name in ("f_float", "f_double"):
        assert type(vector[names.index(name)]) is float, name


def test_an_integral_decimal_is_left_exact():
    assert online_store_rest_client_engine._float_coercer("decimal(20,0)") is None
    assert (
        online_store_rest_client_engine._float_coercer("array<decimal(20,0)>") is None
    )


def test_passed_features_are_read_without_native(server, mocker, monkeypatch):
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE", raising=False)
    spy = mocker.spy(server.rest_client_engine, "_native_read")

    server._get_feature_vectors(
        entries=[{"id": 3}],
        return_type="list",
        passed_features=[{"f_int": 5}],
        vector_db_features=[],
        force_rest_client=True,
    )

    spy.assert_not_called()


@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
def test_numpy_keys_are_read_natively(server, mocker, monkeypatch, batch):
    """Sent as int() of them, as the Python client's encoder sends them."""
    keys = [np.int32(3), np.int64(7), np.uint64(12)]

    def call():
        if batch:
            return server._get_feature_vectors(
                entries=[{"id": k} for k in keys],
                return_type="list",
                vector_db_features=[],
                force_rest_client=True,
            )
        return server._get_feature_vector(
            entry={"id": keys[0]},
            return_type="list",
            vector_db_features=None,
            force_rest_client=True,
        )

    python, rust, _ = _both_ways(server, mocker, monkeypatch, call)

    _assert_same_values(rust, python)


def test_finite_numpy_floats_are_keys_hopsworks_native_sends():
    sends = online_store_rest_client_engine._native_sends_keys

    assert sends({"k": np.float32(1.5), "n": np.uint8(3)})
    assert not sends({"k": np.float32("nan")})
    assert not sends({"k": np.bool_(True)})


@pytest.mark.parametrize("key", [503, 302])
def test_an_error_status_is_raised_without_sending_the_read_again(server, key):
    """A redirect is not followed either, as urllib3 does not follow it, so the API key reaches no other host."""
    with pytest.raises(RestAPIError) as error:
        server._get_feature_vectors(
            entries=[{"id": key}],
            return_type="list",
            vector_db_features=[],
            force_rest_client=True,
        )

    assert str(key) in str(error.value)
    assert len(_RdrsStandIn.requests) == 1
    assert _RdrsStandIn.requests[0].endswith("/batch_feature_store")
    if key == 302:
        assert error.value.response.headers["Location"] == "http://login.example/"
    else:
        # The server's own reason phrase, as urllib3 reports it.
        assert error.value.response.reason == "service in maintenance"
        assert "service in maintenance" in str(error.value)


@pytest.mark.parametrize("key", [503, 101], ids=["final", "after_100_continue"])
def test_an_error_response_reads_as_without_native(server, monkeypatch, key):
    """The reason phrase of the final status line, and a header value decoded as Latin-1."""

    def call():
        with pytest.raises(RestAPIError) as error:
            server._get_feature_vector(
                entry={"id": key},
                return_type="list",
                vector_db_features=None,
                force_rest_client=True,
            )
        return error.value.response

    monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "1")
    python = call()
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE")
    rust = call()

    assert _RdrsStandIn.headers[-1]["user-agent"].startswith("ureq/")
    assert rust.reason == python.reason == "service in maintenance"
    assert rust.headers["X-Info"] == python.headers["X-Info"] == "café"


def test_a_feature_declared_in_upper_case_reads_as_the_python_engine_reads_it(
    rdrs, mocker, monkeypatch
):
    """The Python engine decodes a date, timestamp or binary only when its type is written in lower case."""
    upper = {"timestamp": "TIMESTAMP", "date": "DATE", "binary": "BINARY"}
    server = _vector_server(
        rdrs, monkeypatch, [[name, upper.get(t, t)] for name, t in FEATURES]
    )

    def call():
        return server._get_feature_vector(
            entry={"id": 3},
            return_type="list",
            vector_db_features=None,
            force_rest_client=True,
        )

    python, rust, _ = _both_ways(server, mocker, monkeypatch, call)

    _assert_same_values(rust, python)
    names = [name for name, _ in FEATURES]
    for name in ("f_ts", "f_date", "f_binary"):
        assert type(rust[names.index(name)]) is str, name


@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
def test_a_body_that_is_not_json_raises_as_without_native(server, monkeypatch, batch):
    """It raises the JSONDecodeError of `requests`, which `except requests.RequestException` catches."""

    def call():
        if batch:
            return server._get_feature_vectors(
                entries=[{"id": 600}],
                return_type="list",
                vector_db_features=[],
                force_rest_client=True,
            )
        return server._get_feature_vector(
            entry={"id": 600},
            return_type="list",
            vector_db_features=None,
            force_rest_client=True,
        )

    monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "1")
    python = _outcome(call)
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE")
    rust = _outcome(call)

    assert isinstance(python, requests.exceptions.JSONDecodeError)
    assert type(rust) is type(python)
    assert [h["user-agent"].split("/")[0] for h in _RdrsStandIn.headers] == [
        "python-urllib3",
        "ureq",
    ]


@pytest.mark.parametrize("return_type", ["list", "pandas"])
@pytest.mark.parametrize("extra_rows", [1, -1], ids=["a_row_more", "a_row_less"])
def test_a_batch_with_another_number_of_rows_than_keys_reads_as_without_native(
    server_without_decimal, mocker, monkeypatch, extra_rows, return_type
):
    """The assembly takes one row per key: an unrequested row is left out, and a missing one raises."""
    server = server_without_decimal
    _RdrsStandIn.extra_rows = extra_rows

    def call():
        return server._get_feature_vectors(
            entries=[{"id": 0}, {"id": 3}],
            return_type=return_type,
            vector_db_features=[],
            force_rest_client=True,
        )

    monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "1")
    python = _outcome(call)
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE")
    native_results = _record_native_reads(server, monkeypatch)
    rust = _outcome(call)

    # Read by name, as without hopsworks-native.
    assert isinstance(native_results[0][0], dict)
    if extra_rows > 0:
        assert len(python) == 2
    _assert_same(rust, python, return_type)


def test_a_native_read_waits_for_a_connection_slot(server):
    rest = online_store_rest_client._get_instance()
    slots = rest._connection_slots
    for _ in range(rest._max_connections):
        slots.acquire()
    try:
        with pytest.raises(TimeoutError, match="waiting for one of"):
            server._get_feature_vector(
                entry={"id": 3},
                return_type="list",
                vector_db_features=None,
                force_rest_client=True,
                timeout=0.2,
            )
    finally:
        for _ in range(rest._max_connections):
            slots.release()


def test_a_decimal_beyond_64_bits_is_read_exactly(server, mocker, monkeypatch):
    names = [name for name, _ in FEATURES]
    row = list(ROWS["3"])
    row[names.index("f_decimal")] = 2**64 + 1
    monkeypatch.setitem(ROWS, "998", row)
    row[0] = 998

    def call():
        return server._get_feature_vector(
            entry={"id": 998},
            return_type="list",
            vector_db_features=None,
            force_rest_client=True,
        )

    python, rust, _ = _both_ways(server, mocker, monkeypatch, call)

    assert rust == python
    assert rust[names.index("f_decimal")] == 2**64 + 1


def test_a_key_hopsworks_native_refuses_takes_no_connection_slot(server):
    rest = online_store_rest_client._get_instance()
    slots = rest._connection_slots
    for _ in range(rest._max_connections):
        slots.acquire()
    try:
        result = server.rest_client_engine._native_read(
            {"id": datetime.datetime(2026, 1, 1)}, False, None, timeout=5.0
        )
    finally:
        for _ in range(rest._max_connections):
            slots.release()

    assert result is online_store_rest_client_engine._NOT_NATIVE


@pytest.mark.parametrize("return_type", ["pandas"] + (["polars"] if HAS_POLARS else []))
def test_a_struct_with_other_fields_than_declared_is_read_as_rows(
    server_without_decimal, mocker, monkeypatch, return_type
):
    """The rows keep the fields the server sent, where Arrow would keep the declared ones."""
    server = server_without_decimal
    names = [name for name, _ in FEATURES]
    row = list(ROWS["3"])
    row[names.index("f_struct")] = {"a": 3, "b": "x3", "c": [4.5], "d": 1}
    monkeypatch.setitem(ROWS, "3", row)

    def call():
        return server._get_feature_vectors(
            entries=[{"id": 3}],
            return_type=return_type,
            vector_db_features=[],
            force_rest_client=True,
        )

    python, rust, native_results = _both_ways(server, mocker, monkeypatch, call)

    assert isinstance(native_results[0], list)
    _assert_same(rust, python, return_type)


def test_a_timestamp_beyond_nanoseconds_builds_the_frame_from_rows():
    import pyarrow as pa

    late = datetime.datetime(2500, 1, 1)
    batch = pa.RecordBatch.from_pydict(
        {"id": [1], "ts": pa.array([late], pa.timestamp("us"))}
    )

    frame = vector_server.VectorServer._frame_from_arrow(batch, "pandas")

    pd.testing.assert_frame_equal(
        frame, pd.DataFrame([[1, late]], columns=["id", "ts"])
    )


def test_platform_trust_reads_through_urllib3(server):
    rest = online_store_rest_client._get_instance()
    rest._current_config[rest.USE_SSL] = True
    rest._current_config[rest.VERIFY_CERTS] = True
    rest._current_config[rest.CA_CERTS] = None

    assert rest._native_client() is None


def test_a_timeout_that_is_no_duration_is_refused():
    from hopsworks_common import _native as hopsworks_native

    with pytest.raises(ValueError, match="not a duration"):
        hopsworks_native.RestClient(
            "http://127.0.0.1:1/0.1.0", [], False, None, -1.0, 1
        )


def test_on_demand_features_are_computed_whenever_transform_asks(server, mocker):
    """`transform` computes on-demand features too, so neither read by position may skip them."""
    server._on_demand_transformation_functions = [mocker.Mock()]
    arguments = {
        "transform": True,
        "on_demand_features": False,
        "passed_features": None,
        "vector_db_features": None,
        "logging_meta_data": None,
    }

    assert server._prepared_native_read(**arguments) is None
    assert server._prepared_rest_projection(**arguments) is None


def test_allow_missing_reads_through_the_python_engine(server, monkeypatch):
    """It fills a missing row's serving keys from the entry, which a read by position would leave null."""
    native_reads = _record_native_reads(server, monkeypatch)

    vector = server._get_feature_vector(
        entry={"id": 997},
        return_type="list",
        vector_db_features=None,
        force_rest_client=True,
        allow_missing=True,
    )

    assert vector[0] == 997
    assert native_reads == []


def test_a_feature_without_a_type_reads_through_the_python_engine(server, monkeypatch):
    engine = server.rest_client_engine
    monkeypatch.setattr(
        type(engine),
        "response_types",
        property(lambda self: [None] * len(self._is_inference_helpers_list)),
    )

    assert server._native_read_plan(server._output_columns(True, True)) is None


def test_a_body_without_features_raises_as_without_native(server, monkeypatch):
    def call():
        return _outcome(
            lambda: server._get_feature_vector(
                entry={"id": 500},
                return_type="list",
                vector_db_features=None,
                force_rest_client=True,
            )
        )

    monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "1")
    python = call()
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE")
    rust = call()

    assert isinstance(python, KeyError)
    assert type(rust) is type(python)
    assert [h["user-agent"].split("/")[0] for h in _RdrsStandIn.headers] == [
        "python-urllib3",
        "ureq",
    ]


def test_the_request_asks_for_an_uncompressed_body(server):
    server._get_feature_vector(
        entry={"id": 3},
        return_type="list",
        vector_db_features=None,
        force_rest_client=True,
    )

    assert _RdrsStandIn.headers[-1]["user-agent"].startswith("ureq/")
    assert _RdrsStandIn.headers[-1]["accept-encoding"] == "identity"


class _Unreachable:
    def __init__(self, error):
        self._error = error

    def read(self, *args, **kwargs):
        raise self._error


@pytest.mark.parametrize(
    ("error", "raised"),
    [
        ("ConnectionError", requests.exceptions.ConnectionError),
        ("ConnectTimeout", requests.exceptions.ConnectTimeout),
        ("TlsError", requests.exceptions.SSLError),
    ],
)
def test_a_read_with_a_timeout_that_cannot_reach_the_server_raises(
    server, monkeypatch, error, raised
):
    """No second try through urllib3, which would run past the caller's deadline."""
    from hopsworks_common import _native as hopsworks_native

    error = getattr(hopsworks_native, error, ConnectionError)("unreachable")
    rest = online_store_rest_client._get_instance()
    monkeypatch.setattr(rest, "_native_client", lambda: _Unreachable(error))

    with pytest.raises(raised):
        server._get_feature_vector(
            entry={"id": 3},
            return_type="list",
            vector_db_features=None,
            force_rest_client=True,
            timeout=5,
        )
    assert _RdrsStandIn.requests == []


def test_a_read_with_a_timeout_that_is_refused_names_the_sql_client(
    server, monkeypatch
):
    rest = online_store_rest_client._get_instance()
    monkeypatch.setattr(
        rest, "_native_client", lambda: _Unreachable(ConnectionError("refused"))
    )

    with pytest.raises(requests.exceptions.ConnectionError) as e_info:
        server._get_feature_vector(
            entry={"id": 3},
            return_type="list",
            vector_db_features=None,
            force_rest_client=True,
            timeout=5,
        )
    assert "force_sql_client=True" in str(e_info.value)


def test_a_read_without_a_timeout_that_cannot_reach_the_server_tries_urllib3(
    server, monkeypatch
):
    rest = online_store_rest_client._get_instance()
    monkeypatch.setattr(
        rest, "_native_client", lambda: _Unreachable(ConnectionError("refused"))
    )

    vector = server._get_feature_vector(
        entry={"id": 3},
        return_type="list",
        vector_db_features=None,
        force_rest_client=True,
    )

    assert vector[0] == 3
    assert len(_RdrsStandIn.requests) == 1


def test_a_ca_file_the_native_client_cannot_take_reads_through_urllib3(
    server, tmp_path
):
    ca = tmp_path / "ca.pem"
    ca.write_text(
        "-----BEGIN TRUSTED CERTIFICATE-----\nAAAA\n-----END TRUSTED CERTIFICATE-----\n"
    )
    rest = online_store_rest_client._get_instance()
    rest._current_config[rest.USE_SSL] = True
    rest._current_config[rest.VERIFY_CERTS] = True
    rest._current_config[rest.CA_CERTS] = str(ca)
    rest._native = None

    assert rest._native_client() is None


def test_plain_http_does_not_read_the_ca_file(server, tmp_path):
    rest = online_store_rest_client._get_instance()
    rest._current_config[rest.USE_SSL] = False
    rest._current_config[rest.VERIFY_CERTS] = True
    rest._current_config[rest.CA_CERTS] = str(tmp_path / "gone.pem")
    rest._native = None

    assert rest._native_client() is not None


def test_a_frame_with_nested_values_builds_on_pandas_without_isetitem(monkeypatch):
    import pyarrow as pa

    # pandas 1.5 added isetitem.
    monkeypatch.delattr(pd.DataFrame, "isetitem")
    batch = pa.RecordBatch.from_pydict(
        {"id": [1, 2], "xs": pa.array([[3, -3, None], []], pa.list_(pa.int64()))}
    )

    frame = vector_server.VectorServer._frame_from_arrow(batch, "pandas")

    assert frame["xs"].tolist() == [[3, -3, None], []]


def test_rows_of_late_timestamps_keep_columns_of_the_same_name():
    import pyarrow as pa

    late = datetime.datetime(2500, 1, 1)
    batch = pa.RecordBatch.from_arrays(
        [pa.array([1]), pa.array([late], pa.timestamp("us")), pa.array([2])],
        names=["id", "ts", "id"],
    )

    frame = vector_server.VectorServer._frame_from_arrow(batch, "pandas")

    assert frame.columns.tolist() == ["id", "ts", "id"]
    assert frame.iloc[0].tolist() == [1, late, 2]


def test_a_client_built_across_a_reset_is_not_kept(server, monkeypatch, tmp_path):
    rest = online_store_rest_client._get_instance()
    rest._current_config[rest.USE_SSL] = True
    rest._current_config[rest.VERIFY_CERTS] = True
    rest._current_config[rest.CA_CERTS] = str(tmp_path / "ca.pem")
    rest._native = None

    class ResetWhileReading:
        def __init__(self, *args, **kwargs):
            pass

        def __enter__(self):
            # The configuration changes while the CA file is read.
            rest._native_configuration = object()
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return b""

    monkeypatch.setattr(
        online_store_rest_client, "open", ResetWhileReading, raising=False
    )

    # Neither kept nor used: urllib3 sends the request.
    assert rest._native_client() is None
    assert rest._native is None


def test_a_client_is_not_built_while_a_reset_is_under_way(server):
    rest = online_store_rest_client._get_instance()
    rest._native = None
    # As _setup_rest_client leaves it until the configuration is complete.
    rest._native_configuration = None

    assert rest._native_client() is None
    assert rest._native is None


def test_preparing_a_native_read_counts_against_its_timeout(server, monkeypatch):
    import time

    def slow(entries):
        time.sleep(0.3)
        return True

    monkeypatch.setattr(online_store_rest_client_engine, "_native_sends_keys", slow)

    with pytest.raises(TimeoutError):
        server._get_feature_vector(
            entry={"id": 3},
            return_type="list",
            vector_db_features=None,
            force_rest_client=True,
            timeout=0.2,
        )


class _Interrupted(Exception):
    pass


@pytest.mark.skipif(not hasattr(signal, "setitimer"), reason="no interval timer")
def test_a_signal_interrupts_a_native_read(server):
    """Python's signal handlers run while the read waits, so Ctrl-C stops it as it stops a read through urllib3."""

    def interrupt(signum, frame):
        raise _Interrupted

    previous = signal.signal(signal.SIGALRM, interrupt)
    signal.setitimer(signal.ITIMER_REAL, 0.3)
    started = time.monotonic()
    try:
        with pytest.raises(_Interrupted):
            server._get_feature_vector(
                entry={"id": 700},
                return_type="list",
                vector_db_features=None,
                force_rest_client=True,
            )
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)

    # The stand-in answers after three seconds.
    assert time.monotonic() - started < 1.5
    assert _RdrsStandIn.headers[-1]["user-agent"].startswith("ureq/")


@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
def test_a_key_that_is_not_utf8_reads_through_urllib3(server, monkeypatch, batch):
    """The Python client sends a lone surrogate as a JSON escape, and the server answers that it has no such row."""

    def call():
        if batch:
            return server._get_feature_vectors(
                entries=[{"id": "\ud800"}],
                return_type="list",
                vector_db_features=[],
                force_rest_client=True,
            )
        return server._get_feature_vector(
            entry={"id": "\ud800"},
            return_type="list",
            vector_db_features=None,
            force_rest_client=True,
        )

    monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "1")
    python = call()
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE")
    native_results = _record_native_reads(server, monkeypatch)
    rust = call()

    assert native_results == [online_store_rest_client_engine._NOT_NATIVE]
    assert rust == python


def test_a_response_the_native_client_cannot_parse_is_read_through_urllib3(
    server, monkeypatch
):
    """Even under a caller's timeout, as a key it refuses is: http.client takes a folded header line, which ureq refuses."""
    _RdrsStandIn.answer_headers = [("X-Folded", "a\r\n b")]
    native_results = _record_native_reads(server, monkeypatch)

    vector = server._get_feature_vector(
        entry={"id": 3},
        return_type="list",
        vector_db_features=None,
        force_rest_client=True,
        timeout=5,
    )

    assert native_results == [online_store_rest_client_engine._NOT_NATIVE]
    assert vector[0] == 3
    assert [h["user-agent"].split("/")[0] for h in _RdrsStandIn.headers] == [
        "ureq",
        "python-urllib3",
    ]


@pytest.fixture
def server_read_by_position(rdrs, monkeypatch):
    """The view without its timestamp and complex features, whose value handlers keep the Python engine's projection out."""
    features = [f for f in FEATURES if f[1] != "timestamp" and "<" not in f[1]]
    _RdrsStandIn.features = features
    return _vector_server(rdrs, monkeypatch, features)


@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
def test_allow_missing_reads_natively_where_the_python_engine_reads_by_position(
    server_read_by_position, mocker, monkeypatch, batch
):
    server = server_read_by_position
    projection_arguments = {
        "transform": True,
        "on_demand_features": True,
        "passed_features": None,
        "vector_db_features": None,
        "logging_meta_data": None,
    }
    assert server._prepared_rest_projection(**projection_arguments) is not None

    def call():
        if batch:
            return server._get_feature_vectors(
                entries=[{"id": 3}, {"id": 997}],
                return_type="list",
                vector_db_features=[],
                force_rest_client=True,
                allow_missing=True,
            )
        return server._get_feature_vector(
            entry={"id": 997},
            return_type="list",
            vector_db_features=None,
            force_rest_client=True,
            allow_missing=True,
        )

    python, rust, _ = _both_ways(server, mocker, monkeypatch, call)

    _assert_same_values(rust, python)


def _with_value(monkeypatch, name, value, keys=(3,)):
    """The rows of `keys` with the feature `name` set to `value`, a JSON literal when it is one of `_RdrsStandIn.literals`."""
    names = [n for n, _ in FEATURES]
    for key in keys:
        row = list(ROWS[str(key)])
        row[names.index(name)] = value
        monkeypatch.setitem(ROWS, str(key), row)


@pytest.mark.parametrize(
    ("name", "literal"),
    [
        ("f_double", "1e400"),
        ("f_double", "-1E400"),
        ("f_bigint", "1E400"),
        ("f_decimal", "1e400"),
        ("f_arr_double", "[1e400, 2]"),
        ("f_double", "1" + "0" * 400),
        ("f_arr_double", "[1" + "0" * 400 + "]"),
    ],
)
def test_a_number_beyond_the_float_range_reads_as_without_native(
    server, monkeypatch, name, literal
):
    """Such a float literal reads as infinity, as json reads it, and such an integer in a float feature raises the OverflowError of float()."""
    _RdrsStandIn.literals = {"@literal": literal}
    _with_value(monkeypatch, name, "@literal")

    def call():
        return _outcome(
            lambda: server._get_feature_vector(
                entry={"id": 3},
                return_type="list",
                vector_db_features=None,
                force_rest_client=True,
            )
        )

    monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "1")
    python = call()
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE")
    rust = call()

    assert _RdrsStandIn.headers[-1]["user-agent"].startswith("ureq/")
    if isinstance(python, Exception):
        assert isinstance(python, OverflowError)
        assert type(rust) is type(python)
    else:
        _assert_same_values(rust, python)
        value = python[[n for n, _ in FEATURES].index(name)]
        assert math.isinf(value if isinstance(value, float) else value[0])


@pytest.mark.parametrize(
    "return_type", ["list", "pandas"] + (["polars"] if HAS_POLARS else [])
)
def test_json_booleans_in_an_integer_feature_read_as_without_native(
    server_without_decimal, mocker, monkeypatch, return_type
):
    """The Python engine keeps them Python bools, which a frame keeps as booleans."""
    server = server_without_decimal
    _with_value(monkeypatch, "f_bool", True, keys=PRESENT)

    def call():
        return server._get_feature_vectors(
            entries=[{"id": i} for i in PRESENT],
            return_type=return_type,
            vector_db_features=[],
            force_rest_client=True,
        )

    python, rust, _ = _both_ways(server, mocker, monkeypatch, call)

    _assert_same(rust, python, return_type)


@pytest.mark.parametrize("return_type", ["pandas"] + (["polars"] if HAS_POLARS else []))
def test_a_struct_in_another_order_than_declared_is_read_as_rows(
    server_without_decimal, mocker, monkeypatch, return_type
):
    """The rows keep the server's order, where Arrow would put the declared one."""
    server = server_without_decimal
    _with_value(monkeypatch, "f_struct", {"b": "x3", "a": 3, "c": [4.5]})

    def call():
        return server._get_feature_vectors(
            entries=[{"id": 3}],
            return_type=return_type,
            vector_db_features=[],
            force_rest_client=True,
        )

    python, rust, native_results = _both_ways(server, mocker, monkeypatch, call)

    assert isinstance(native_results[0], list)
    _assert_same(rust, python, return_type)


@pytest.mark.parametrize("return_type", RETURN_TYPES)
@pytest.mark.parametrize(
    ("name", "value"),
    [("f_date", "0000-01-01"), ("f_ts", "0000-01-01 00:00:00")],
)
def test_year_0_raises_as_without_native(
    server_without_decimal, monkeypatch, name, value, return_type
):
    """Python's date and datetime hold no year 0."""
    server = server_without_decimal
    _with_value(monkeypatch, name, value)

    def call():
        return _outcome(
            lambda: server._get_feature_vectors(
                entries=[{"id": 3}],
                return_type=return_type,
                vector_db_features=[],
                force_rest_client=True,
            )
        )

    monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "1")
    python = call()
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE")
    rust = call()

    assert isinstance(python, ValueError)
    assert type(rust) is type(python)
    assert str(rust) == str(python)
