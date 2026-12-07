"""The CLI's versions of SDK flows give the same results as the SDK's public calls.

Each test runs the CLI's code and the SDK's public path on the same inputs.
Only the I/O boundary is faked: the query service, the REST transport and the connection's network setup.
When the SDK changes what its path does, these tests fail instead of letting the CLI drift from it.
"""

from __future__ import annotations

import builtins
import json
from types import SimpleNamespace
from unittest.mock import Mock

import click
import hopsworks
import pandas as pd
import pytest
from click.testing import CliRunner
from hopsworks.cli import auth
from hopsworks.cli.commands import fv
from hopsworks.cli.commands.agent import _query_chat
from hopsworks.cli.commands.fv import _read_bounded_batch
from hopsworks.cli.config import HopsConfig
from hopsworks_agents.eval.sdk._transport import AgentServingError
from hopsworks_agents.eval.sdk.agent import Agent
from hopsworks_common import client, util
from hopsworks_common.connection import Connection
from hsfs.constructor.query import Query
from hsfs.core import arrow_flight_client
from hsfs.feature import Feature
from hsfs.feature_group import FeatureGroup
from hsfs.feature_view import FeatureView
from hsfs.hopsworks_udf import udf
from hsfs.training_dataset import TrainingDataset
from hsfs.transformation_function import TransformationFunction, TransformationType

from tests.cli.helpers import use_python_engine


# region Batch read


@pytest.mark.parametrize(
    ("unit", "ticks"),
    [
        ("us", 1773730800123456),
        pytest.param(
            "ns",
            1773730800123456789,
            marks=pytest.mark.xfail(
                strict=True,
                raises=click.ClickException,
                reason="PR 1539: fv read loses nanosecond map units in the Flight-to-pandas conversion",
            ),
        ),
    ],
)
def test_flight_map_timestamps_survive_feature_view_parquet_export(
    tmp_path, mock_project, unit, ticks
):
    import pyarrow as pa
    import pyarrow.parquet as pq

    column = pa.array(
        [[("visited", ticks)], [], None], type=pa.map_(pa.string(), pa.timestamp(unit))
    )
    table = pa.table({"clocks": column})
    flight = Mock()
    flight._get_flight_info.return_value.endpoints = [SimpleNamespace(ticket=b"test")]
    flight._connection.do_get.return_value = table.to_reader()

    def batch(**kwargs):
        return arrow_flight_client.ArrowFlightClient._get_dataset(
            flight,
            "test",
            timeout=1,
            headers=[],
            dataframe_type=kwargs["dataframe_type"],
        )

    view = mock_project.get_feature_store.return_value.get_feature_view.return_value
    view.get_batch_data.side_effect = batch
    view.get_training_dataset_schema.return_value = [
        SimpleNamespace(name="clocks", type="map<string,timestamp>")
    ]
    path = tmp_path / "events.parquet"
    result = CliRunner().invoke(
        fv.fv_group,
        ["read", "events", "--version", "1", "--output", str(path)],
        standalone_mode=False,
    )
    if result.exception:
        assert "cannot recover the unit of an integer map timestamp" in str(
            result.exception
        )
        raise result.exception
    assert pq.read_table(path).column("clocks").combine_chunks().equals(column)


ROWS = pd.DataFrame(
    {
        # Beyond 2**53, so a float conversion anywhere changes the value.
        "id": pd.Series([2**53 + i for i in range(7)], dtype="int64"),
        "amount": [1.5, None, 3.25, 4.0, 10.0, 0.5, 7.75],
        "category": ["a", None, "b", "a", "c", "b", "a"],
        "ts": pd.to_datetime(
            [f"2026-03-0{d} 01:02:03.123456" for d in range(1, 8)]
        ).astype("datetime64[us]"),
    }
)


class _QueryService:
    """The backend's query builder and the query service, serving `ROWS`.

    The builder records each query it is asked to build.
    The service returns as many rows as the query's limit asks for.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.plans: list[dict] = []
        python_engine = use_python_engine(monkeypatch)
        # The read's progress animation waits half a second between frames; the output is not compared.
        monkeypatch.setattr(util, "_loading_animation", lambda message, stop: None)
        monkeypatch.setattr(
            python_engine, "_is_flyingduck_query_supported", lambda *args: True
        )
        api = Mock(_project_id=7)
        api._send_request.side_effect = self._build
        monkeypatch.setattr(client, "_get_instance", lambda: api)
        flight = Mock()
        flight._read_query.side_effect = self._read
        monkeypatch.setattr(arrow_flight_client, "_get_instance", lambda: flight)

    def _build(self, method, path, *, headers, query_params, data):
        assert method == "PUT"
        assert query_params["hqs"]
        plan = json.loads(data)
        self.plans.append(plan)
        return {
            "query": "fixture",
            "hqsPayload": json.dumps(plan.get("limit")),
            "onDemandFeatureGroups": [],
            "hudiCachedFeatureGroups": [],
        }

    def _read(self, plan, config, kind):
        limit = json.loads(plan.hqs_payload)
        return ROWS.head(limit).copy() if limit else ROWS.copy()


def _transformations(kinds: tuple[str, ...]) -> list[TransformationFunction]:
    """New model-dependent transformations of `amount`, so no state is shared between the two clients."""

    @udf(float, mode="python")
    def doubled(amount):
        return amount * 2

    # Batch-dependent: each value depends on every row the function sees.
    @udf(float, mode="pandas")
    def centered(amount):
        return amount - amount.mean()

    # Default mode runs as pandas in a batch read and row by row online.
    @udf(float)
    def spread(amount):
        return amount - amount.min()

    functions = {"python": doubled, "pandas": centered, "default": spread}
    return [
        TransformationFunction(
            featurestore_id=1,
            hopsworks_udf=functions[kind]("amount"),
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )
        for kind in kinds
    ]


def _feature_view(kinds: tuple[str, ...]) -> tuple[FeatureView, Mock]:
    """A new feature view over `ROWS`, and its REST call that returns the batch query."""
    group = FeatureGroup(
        "events",
        1,
        1,
        id=7,
        event_time="ts",
        features=[
            Feature("id", type="bigint"),
            Feature("amount", type="double"),
            Feature("category", type="string"),
            Feature("ts", type="timestamp"),
        ],
    )
    query = Query(group, group.columns, "store", 1)
    view = FeatureView(
        "events_fv",
        query,
        featurestore_id=1,
        version=1,
        transformation_functions=_transformations(kinds),
    )
    batch_query = Mock(return_value=Query(group, group.columns, "store", 1))
    view._feature_view_engine._feature_view_api._get_batch_query = batch_query
    return view, batch_query


@pytest.mark.parametrize(
    "kinds",
    [(), ("python",), ("pandas",), ("default",), ("python", "pandas", "default")],
    ids=str,
)
@pytest.mark.parametrize(
    "window",
    [(None, None), ("2026-03-02", "2026-03-05 12:00:00")],
    ids=["all", "window"],
)
@pytest.mark.parametrize("n", [1, 3, 10])
def test_bounded_read_matches_get_batch_data(monkeypatch, kinds, window, n):
    """`hops fv read --n` gives the first rows of `get_batch_data`, built from the same query."""
    start, end = window
    cli_service = _QueryService(monkeypatch)
    cli_view, cli_batch_query = _feature_view(kinds)
    cli_rows = _read_bounded_batch(cli_view, start, end, n)

    sdk_service = _QueryService(monkeypatch)
    sdk_view, sdk_batch_query = _feature_view(kinds)
    sdk_rows = sdk_view.get_batch_data(start, end, dataframe_type="pandas")

    pd.testing.assert_frame_equal(
        cli_rows.reset_index(drop=True),
        sdk_rows.head(n).reset_index(drop=True),
        check_exact=True,
    )
    assert cli_batch_query.call_args == sdk_batch_query.call_args
    # The CLI asks the query service for only the rows it shows, unless a pandas UDF needs them all.
    [cli_plan], [sdk_plan] = cli_service.plans, sdk_service.plans
    assert cli_plan.pop("limit") == (n if set(kinds) <= {"python"} else None)
    assert sdk_plan.pop("limit") is None
    assert cli_plan == sdk_plan


# endregion

# region Login


SETTINGS = (
    "host",
    "port",
    "engine",
    "hostname_verification",
    "trust_store_path",
    "cert_folder",
    "api_key_file",
    "api_key_value",
)


class _Connected(Exception):
    """Stops a login once its connection holds its settings, before any network call."""


def _connection_settings(monkeypatch, connect) -> dict:
    seen = {}

    def capture(self):
        seen.update({name: getattr(self, f"_{name}") for name in SETTINGS})
        raise _Connected

    monkeypatch.setattr(Connection, "_connect", capture)
    monkeypatch.setattr(hopsworks, "_hw_connection", hopsworks._make_connection)
    with pytest.raises(_Connected):
        connect()
    # The SDK passes `HOPSWORKS_PORT` as text and the CLI as a number; the client formats both into the same URL.
    seen["port"] = int(seen["port"])
    return seen


@pytest.mark.parametrize("host_port", [None, 4443])
@pytest.mark.parametrize("port_env", [None, "8181"])
@pytest.mark.parametrize("trust_store", [None, "/certs/trust.jks"])
@pytest.mark.parametrize("cert_folder", [None, "/certs/folder"])
@pytest.mark.parametrize("verify", [True, False])
@pytest.mark.parametrize("verify_env", [None, "true", "false"])
def test_login_connects_like_hopsworks_login(
    monkeypatch, host_port, port_env, trust_store, cert_folder, verify, verify_env
):
    """Both CLI connections get the SDK's settings; only the TLS flag differs, by design."""
    monkeypatch.delenv("REST_ENDPOINT", raising=False)
    for name, value in (
        ("HOPSWORKS_PORT", port_env),
        ("HOPSWORKS_TRUST_STORE_PATH", trust_store),
        ("HOPSWORKS_CERT_FOLDER", cert_folder),
        ("HOPSWORKS_HOSTNAME_VERIFICATION", verify_env),
    ):
        if value is None:
            monkeypatch.delenv(name, raising=False)
        else:
            monkeypatch.setenv(name, value)
    host = "cluster.invalid" + (f":{host_port}" if host_port else "")

    sdk = _connection_settings(
        monkeypatch,
        lambda: hopsworks.login(
            host="cluster.invalid",
            port=host_port or 443,
            api_key_value="fixture-key",
            project="desk",
            hostname_verification=verify,
            engine="python",
        ),
    )
    login = _connection_settings(
        monkeypatch,
        lambda: auth.login(
            host=host,
            api_key_value="fixture-key",
            project="desk",
            hostname_verification=verify,
        ),
    )
    memberships = _connection_settings(
        monkeypatch,
        lambda: auth.project_teams(
            HopsConfig(host=host, api_key="fixture-key", hostname_verification=verify)
        ),
    )

    # The CLI resolves --verify/--no-verify, the variable and its config file itself, so its flag wins over the variable.
    # Without HOPSWORKS_CERT_FOLDER it keeps its certificates out of the SDK's shared default folder, which an exiting SDK process empties.
    expected = {
        **sdk,
        "hostname_verification": verify,
        "cert_folder": cert_folder or auth._own_cert_folder(),
    }
    assert login == expected
    assert memberships == expected


def test_headless_login_refuses_where_the_sdk_would_prompt(monkeypatch):
    """Without a terminal and with several projects, the CLI refuses; the SDK asks on stdin."""
    monkeypatch.delenv("REST_ENDPOINT", raising=False)
    monkeypatch.setattr(builtins, "input", Mock(side_effect=AssertionError("prompt")))
    projects = [Mock(), Mock()]
    projects[0].name, projects[1].name = "one", "two"
    connection = Mock()
    connection._project_api._get_projects.return_value = projects
    # The SDK's login starts from a logged-out state, which resets `_hw_connection` to `_make_connection`.
    connect = Mock(return_value=connection)
    monkeypatch.setattr(hopsworks, "_make_connection", connect)
    monkeypatch.setattr(hopsworks, "_hw_connection", connect)
    monkeypatch.setattr(hopsworks, "_connected_project", None)
    with pytest.raises(AssertionError, match="prompt"):
        hopsworks.login(
            host="cluster.invalid", api_key_value="fixture-key", engine="python"
        )

    monkeypatch.setattr(
        auth,
        "project_teams",
        lambda cfg, ca_bundle=None: [{"project": {"name": p.name}} for p in projects],
    )
    monkeypatch.setattr(auth.sys.stdin, "isatty", lambda: False, raising=False)
    connect.reset_mock()
    with pytest.raises(ValueError, match="Choices: one, two"):
        auth.verify("cluster.invalid", "fixture-key")
    connect.assert_not_called()


# endregion

# region Agent chat


REPLY = {
    "message": {"role": "assistant", "content": [{"type": "text", "text": "hi"}]},
    "conversation_id": "c-1",
}


def _agent_serving(manifest: dict | None) -> Mock:
    """The serving client's transport to one agent, which serves `manifest` if it has one."""
    serving = Mock()
    serving.http.gateway_url = "https://gateway.invalid"

    def request(method, segments, **kwargs):
        if method == "GET":
            if segments[3:] == [".well-known", "hopsworks-agent.json"] and manifest:
                return manifest
            raise AgentServingError("Not Found", 404)
        return REPLY

    serving.http.agent_request.side_effect = request
    return serving


def _posts(serving: Mock) -> list[tuple]:
    return [
        (call.args, call.kwargs["json"])
        for call in serving.http.agent_request.call_args_list
        if call.args[0] == "POST"
    ]


@pytest.mark.parametrize(
    "manifest",
    [
        None,
        {"protocol_version": "1"},
        {"protocol_version": "1", "endpoints": {"chat": "/assist/turn"}},
    ],
    ids=["no-manifest", "default-route", "manifest-route"],
)
def test_prompt_query_sends_what_agent_chat_sends(manifest):
    """`hops agent query --data '{"prompt": ...}'` posts `Agent.chat()`'s request."""
    cli_serving = _agent_serving(manifest)
    project = Mock()
    project.get_agent_serving.return_value = cli_serving
    deployment = Mock(id=5, project_namespace="desk")
    deployment.name = "helper"
    assert _query_chat(project, deployment, {"prompt": "hello"}, {}) == REPLY

    sdk_serving = _agent_serving(manifest)
    agent = Agent(
        sdk_serving, 5, serving={"name": "helper", "projectNamespace": "desk"}
    )
    agent.chat("hello")

    assert _posts(cli_serving) == _posts(sdk_serving)
    assert len(_posts(cli_serving)) == 1


# endregion

# region Training data splits


def test_single_in_memory_split_uses_the_same_computation_as_the_full_sdk_read(
    monkeypatch,
):
    engine = use_python_engine(monkeypatch)
    group = FeatureGroup("events", 1, 1, id=7, features=[Feature("id", type="int")])
    view = FeatureView(
        "events_fv",
        Query(group, group.columns, "store", 1),
        featurestore_id=1,
        version=1,
        labels=["label"],
    )
    dataset = TrainingDataset(
        "events_fv_1",
        1,
        "parquet",
        1,
        splits={"train": 0.6, "validation": 0.2, "test": 0.2},
        training_dataset_type=TrainingDataset.IN_MEMORY,
    )
    fv_engine = view._feature_view_engine
    monkeypatch.setattr(
        fv_engine, "_get_training_dataset_metadata", lambda *args: dataset
    )
    monkeypatch.setattr(fv_engine, "_get_batch_query", Mock())
    monkeypatch.setattr(fv_engine, "_check_feature_group_accessibility", Mock())
    partitions = {
        part.name: pd.DataFrame({"id": [i], "label": [part.name]})
        for i, part in enumerate(dataset.splits)
    }
    compute = Mock(side_effect=lambda *a, **k: partitions.copy())
    stats = Mock()
    monkeypatch.setattr(engine, "_get_training_data", compute)
    monkeypatch.setattr(fv_engine, "_compute_training_dataset_statistics", stats)
    with pytest.raises(ValueError, match="get_train_validation_test_split"):
        view.get_train_test_split(1)
    full = view.get_train_validation_test_split(1, dataframe_type="pandas")
    selected = view.get_training_data(1, dataframe_type="pandas", split="test")
    pd.testing.assert_frame_equal(selected[0], full[2])
    pd.testing.assert_frame_equal(selected[1], full[5])
    assert compute.call_count == stats.call_count == 2
    assert all(len(call.args[0].splits) == 3 for call in compute.call_args_list)
    assert all(len(call.args[2]) == 3 for call in stats.call_args_list)
    with pytest.raises(ValueError, match="no 'other' split"):
        view.get_training_data(1, split="other")
    assert compute.call_count == 2


# endregion
