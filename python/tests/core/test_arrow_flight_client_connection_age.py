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
"""A client reconnects after max_connection_age, against a real local Flight server."""

import gc
import os
import threading
import time

import pyarrow
import pyarrow.flight
import pytest
from hsfs.core import arrow_flight_client


class _Server(pyarrow.flight.FlightServerBase):
    """Serves a 10-batch stream, slowly when asked, and records the client address of each call."""

    def __init__(self, location="grpc://127.0.0.1:0"):
        super().__init__(location)
        self.peers = []

    def get_flight_info(self, context, descriptor):
        self.peers.append(context.peer())
        endpoint = pyarrow.flight.FlightEndpoint(descriptor.command, [])
        return pyarrow.flight.FlightInfo(pyarrow.schema([]), descriptor, [endpoint], -1, -1)

    def do_get(self, context, ticket):
        # a read is two calls, so with two addresses round_robin can send every get_flight_info to the same one
        self.peers.append(context.peer())
        delay = 0.1 if ticket.ticket == b"slow" else 0

        def batches():
            for i in range(10):
                time.sleep(delay)
                yield pyarrow.record_batch({"x": [i] * 100})

        return pyarrow.flight.GeneratorStream(pyarrow.schema([("x", pyarrow.int64())]), batches())


@pytest.fixture
def server():
    server = _Server()
    thread = threading.Thread(target=server.serve, daemon=True)
    thread.start()
    yield server
    server.shutdown()
    thread.join(5)


def _client(server, mocker, age, host="127.0.0.1", jitter=False):
    if not jitter:
        mocker.patch("hsfs.core.arrow_flight_client.random.uniform", return_value=1.0)
    client = arrow_flight_client.ArrowFlightClient.__new__(arrow_flight_client.ArrowFlightClient)
    client._host_url = f"grpc://{host}:{server.port}"
    client._service_discovery_domain = "consul"
    client._health_check_timeout = 5
    client._timeout = 30
    client._max_connection_age = age
    client._connected_at = None
    client._server_version = b"test"
    client._connection_lock = threading.Lock()
    mocker.patch.object(client, "_extract_certs", return_value=(None, None, None))
    client._initialize_flight_client()
    return client


def _read(client, command):
    descriptor = pyarrow.flight.FlightDescriptor.for_command(command)
    return len(client._get_dataset(descriptor, headers=[]))


def test_a_read_after_the_age_opens_a_new_connection(server, mocker):
    client = _client(server, mocker, age=0.3)
    first = client._connection

    assert _read(client, b"fast") == 1000
    assert client._connection is first
    time.sleep(0.4)
    assert _read(client, b"fast") == 1000

    assert client._connection is not first
    # each connection is its own TCP connection, so the service can place it on another replica
    assert len(set(server.peers)) == 2


def test_a_read_in_flight_finishes_on_its_old_connection(server, mocker):
    client = _client(server, mocker, age=0.3)
    old = client._connection
    stream = client._stream_dataset(pyarrow.flight.FlightDescriptor.for_command(b"slow"), headers=[])
    rows = next(stream).num_rows
    time.sleep(0.4)

    # the next read rebuilds the connection while the first is mid-stream
    assert _read(client, b"fast") == 1000
    assert client._connection is not old
    del old
    rows += sum(batch.num_rows for batch in stream)
    assert rows == 1000


def test_rebuilds_leave_no_descriptors_open(server, mocker):
    client = _client(server, mocker, age=0.000001)
    _read(client, b"fast")
    gc.collect()
    before = len(os.listdir("/dev/fd"))
    for _ in range(100):
        _read(client, b"fast")
    gc.collect()
    after = len(os.listdir("/dev/fd"))

    assert len(set(server.peers)) == 101
    assert after - before <= 2, (before, after)


def test_cost_of_a_read_on_a_new_connection(server, mocker):
    reused = _client(server, mocker, age=0)
    renewed = _client(server, mocker, age=0.000001)
    _read(reused, b"fast")
    _read(renewed, b"fast")

    def median(client):
        times = []
        for _ in range(30):
            start = time.perf_counter()
            _read(client, b"fast")
            times.append(time.perf_counter() - start)
        return sorted(times)[15]

    reused_connection, renewed_connection = reused._connection, renewed._connection
    same, new = median(reused), median(renewed)
    # Printed for the record only: a wall-clock bound flakes on a loaded host.
    print(f"median read: same connection {same * 1000:.2f} ms, new connection {new * 1000:.2f} ms")
    assert reused._connection is reused_connection
    assert renewed._connection is not renewed_connection


def test_age_zero_keeps_one_connection(server, mocker):
    client = _client(server, mocker, age=0)
    first = client._connection
    _read(client, b"fast")
    time.sleep(0.2)
    _read(client, b"fast")

    assert client._connection is first
    assert len(set(server.peers)) == 1


def test_a_server_without_get_version_gets_the_certificates_on_the_new_connection(server, mocker):
    client = _client(server, mocker, age=0.1)
    client._server_version = None
    registered = []
    mocker.patch.object(client, "_register_certificates", side_effect=lambda: registered.append(client._connection))
    time.sleep(0.2)

    _read(client, b"fast")

    assert registered == [client._connection]


def test_the_age_of_each_connection_is_drawn_between_half_and_one_and_a_half_times(server, mocker):
    client = _client(server, mocker, age=60, jitter=True)
    factors = []
    for _ in range(200):
        client._initialize_flight_client()
        factors.append(client._age_factor)

    assert 0.5 <= min(factors) and max(factors) <= 1.5
    assert len(set(factors)) > 150


def test_one_connection_spreads_its_calls_over_every_address_of_the_name(mocker):
    """localhost resolves to ::1 and 127.0.0.1; a server on both sees calls of one connection from both."""
    server = _Server("grpc://[::]:0")
    thread = threading.Thread(target=server.serve, daemon=True)
    thread.start()
    try:
        client = _client(server, mocker, age=0, host="localhost")
        for _ in range(20):
            _read(client, b"fast")
        families = {peer.split(":")[0] for peer in server.peers}
        assert families == {"ipv4", "ipv6"}, server.peers[:4]
    finally:
        server.shutdown()
        thread.join(5)
