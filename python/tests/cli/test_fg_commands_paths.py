"""`hops fg`: store resolution, creation, inserts, derivation, statistics, search and the errors of each command."""

from __future__ import annotations

import io
import json
import os
import sys
from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest import mock

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
from hopsworks.cli import output, session
from hsfs.core.feature_descriptive_statistics import FeatureDescriptiveStatistics
from hsfs.feature import Feature
from hsfs.feature_group import ExternalFeatureGroup, FeatureGroup
from hsfs.statistics import Statistics

from tests.cli.helpers import invoke


def _fg(cls=FeatureGroup, name="txn", version=1, **attrs):
    """A feature group whose methods keep the SDK's signatures."""
    fg = mock.create_autospec(cls, instance=True)
    fg.name, fg.version, fg.stream = name, version, False
    for key, value in attrs.items():
        setattr(fg, key, value)
    return fg


@pytest.fixture
def fg(mock_project):
    group = _fg()
    mock_project.get_feature_store.return_value.get_feature_group.return_value = group
    return group


# region Store resolution


def _stores(monkeypatch, **groups_by_store):
    """Stores in order, the first the project's own; each maps feature group names to versions."""
    stores = []
    for store_name, groups in groups_by_store.items():
        store = mock.MagicMock(name=store_name)
        store.name = store_name
        store.get_feature_groups.side_effect = lambda name, groups=groups: groups.get(
            name, []
        )
        store._get_feature_group_in_store.side_effect = (
            lambda name, version, groups=groups: next(
                (fg for fg in groups.get(name, []) if fg.version == version), None
            )
        )
        stores.append(store)
    session.get_feature_store.return_value = stores[0]
    monkeypatch.setattr(session, "get_accessible_feature_stores", lambda ctx: stores)
    return stores


def test_list_shows_only_the_store_featurestore_names(mock_project, monkeypatch):
    own, partner = _stores(monkeypatch, own={}, partner={})
    own.get_feature_groups.side_effect = None
    own.get_feature_groups.return_value = [_fg(name="mine")]
    partner.get_feature_groups.side_effect = None
    partner.get_feature_groups.return_value = [_fg(name="theirs")]
    result = invoke("--json", "fg", "--featurestore", "partner", "list")
    assert result.exit_code == 0, result.output
    assert [row["NAME"] for row in json.loads(result.stdout)] == ["theirs"]
    result = invoke("fg", "--featurestore", "nope", "list")
    assert result.exit_code == 1
    assert "No feature store 'nope' is accessible" in result.output


@pytest.mark.parametrize("mode", [[], ["--json"]], ids=["text", "json"])
def test_shared_stores_that_cannot_be_listed_are_reported(
    mock_project, monkeypatch, mode
):
    from hsfs.core.feature_store_api import FeatureStoreApi

    monkeypatch.setattr(
        FeatureStoreApi, "_get_all", mock.Mock(side_effect=RuntimeError("HTTP 500"))
    )
    result = invoke(*mode, "fg", "list")
    assert result.exit_code == 0, result.output
    assert (
        "Could not list the feature stores shared with this project (HTTP 500)"
        in result.stderr
    )
    if mode:
        json.loads(result.stdout)


def test_a_group_only_in_one_shared_store_resolves_there(mock_project, monkeypatch):
    shared = _fg(name="sales")
    _stores(monkeypatch, own={}, partner={"sales": [shared]})
    result = invoke("fg", "features", "sales")
    assert result.exit_code == 0, result.output
    shared.get_tags.assert_not_called()


@pytest.mark.parametrize(
    ("options", "column"),
    [
        ([], "own_v3"),
        (["--version", "1"], "own_v1"),
        (["--version", "0"], None),
        (["--version", "2"], "partner_v2"),
        (["--featurestore", "partner", "--version", "3"], "partner_v3"),
    ],
)
def test_group_lookup_resolves_the_store_and_version_together(
    mock_project, monkeypatch, options, column
):
    from hopsworks_common import client
    from hsfs.core.feature_store_api import FeatureStoreApi
    from hsfs.feature_store import FeatureStore

    own, partner = [
        FeatureStore(
            featurestore_id=i,
            featurestore_name=name,
            created="2026-01-01",
            project_name="demo",
            project_id=119,
            offline_featurestore_name=name,
            online_enabled=False,
        )
        for i, name in [(11, "own"), (12, "partner")]
    ]
    session.get_feature_store.return_value = own
    FeatureStoreApi._get_all.return_value = [partner, own]
    groups = {11: ("own", [3, 1]), 12: ("partner", [4, 3, 2, 1])}

    def get(method, path, query):
        assert method == "GET" and path[-2:] == ["featuregroups", "sales"]
        expected_version = (
            int(options[options.index("--version") + 1])
            if "--version" in options
            else None
        )
        assert query.get("version") == expected_version
        store, versions = groups[path[3]]
        return [
            {
                "type": "cachedFeaturegroupDTO",
                "name": "sales",
                "id": path[3] * 10 + version,
                "version": version,
                "featurestoreId": path[3],
                "features": [{"name": f"{store}_v{version}", "type": "bigint"}],
            }
            for version in versions
            if query.get("version") in (None, version)
        ]

    transport = SimpleNamespace(_project_id=119, _send_request=get)
    monkeypatch.setattr(client, "_get_instance", lambda: transport)
    result = invoke("--json", "fg", "features", "sales", *options)
    if column is None:
        assert result.exit_code == 1
        assert "Feature group 'sales' version 0 not found" in result.output
        return
    assert result.exit_code == 0, result.output
    assert [row["NAME"] for row in json.loads(result.stdout)] == [column]
    if column.startswith("own_"):
        FeatureStoreApi._get_all.assert_not_called()


@pytest.mark.parametrize(
    ("version", "named"),
    [([], "'sales'"), (["--version", "2"], "'sales' version 2")],
)
def test_a_group_found_nowhere_is_a_clean_error(
    mock_project, monkeypatch, version, named
):
    _stores(monkeypatch, own={}, partner={})
    result = invoke("fg", "features", "sales", *version)
    assert result.exit_code == 1
    assert (
        f"Feature group {named} not found in any accessible feature store."
        in result.output
    )


def test_a_pinned_store_must_be_accessible(mock_project, monkeypatch):
    _stores(monkeypatch, own={})
    result = invoke("fg", "features", "sales", "--featurestore", "elsewhere")
    assert result.exit_code == 1
    assert (
        "Feature store 'elsewhere' is not accessible from this project."
        in result.output
    )


def test_a_pinned_store_resolves_a_group_shared_with_several(mock_project, monkeypatch):
    first, second = _fg(name="sales"), _fg(name="sales")
    second.features = [Feature("id", type="bigint")]
    _stores(monkeypatch, own={}, a={"sales": [first]}, b={"sales": [second]})
    result = invoke("fg", "features", "sales", "--featurestore", "b", "--json")
    assert result.exit_code == 0, result.output
    assert [row["NAME"] for row in json.loads(result.stdout)] == ["id"]


# region Reads


def test_test_access_prints_the_stored_state_as_json(mock_project):
    external = _fg(ExternalFeatureGroup, name="sales")
    external.test_data_source_access.return_value = {"status": "OK"}
    mock_project.get_feature_store.return_value.get_feature_group.return_value = (
        external
    )
    result = invoke("fg", "test-access", "sales", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"status": "OK"}


def test_test_access_failure_is_a_clean_error(mock_project):
    external = _fg(ExternalFeatureGroup, name="sales")
    external.test_data_source_access.side_effect = RuntimeError("timeout")
    mock_project.get_feature_store.return_value.get_feature_group.return_value = (
        external
    )
    result = invoke("fg", "test-access", "sales")
    assert result.exit_code == 1
    assert "Access test failed: timeout" in result.output


def test_preview_collapses_arrays_and_truncates_long_text(fg):
    fg.select_all.return_value.show.return_value = pd.DataFrame(
        {"v": [np.array(5), [1, 2, 3, 4], "x" * 70]}
    )
    result = invoke("fg", "preview", "txn")
    assert result.exit_code == 0, result.output
    cells = [line.rstrip() for line in result.stdout.splitlines()[2:]]
    assert cells == ["5", "[len=4] 1, 2, 3, …", "x" * 59 + "…"]


def test_preview_failure_is_a_clean_error(fg):
    fg.select_all.return_value.show.side_effect = RuntimeError("no data")
    result = invoke("fg", "preview", "txn")
    assert result.exit_code == 1
    assert "Could not read feature group: no data" in result.output


# region Create


def test_create_builds_features_from_the_schema_spec(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.create_feature_group.return_value = _fg(name="docs", version=1, id=5)
    result = invoke(
        "fg", "create", "docs",
        "--primary-key", "id, ,",
        "--partition-key", "day",
        "--features", "id:bigint:Doc id: primary, ,day:date",
        "--json",
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    kwargs = fs.create_feature_group.call_args.kwargs
    assert [(f.name, f.type, f.description) for f in kwargs["features"]] == [
        ("id", "bigint", "Doc id: primary"),
        ("day", "date", None),
    ]
    assert kwargs["primary_key"] == ["id"]
    assert kwargs["partition_key"] == ["day"]
    assert kwargs["online_enabled"] is False
    assert kwargs["embedding_index"] is None
    assert json.loads(result.stdout)["name"] == "docs"


def test_create_reads_types_whose_brackets_hold_commas_and_colons(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.create_feature_group.return_value = _fg(name="docs", version=1, id=5)
    spec = (
        "attrs:map<string,string>:Tags, a: b,price:decimal(10,2),"
        "s:struct<a:int,b:array<string>>,id:bigint"
    )
    result = invoke("fg", "create", "docs", "--features", spec)
    assert result.exit_code == 0, result.output
    kwargs = fs.create_feature_group.call_args.kwargs
    assert [(f.name, f.type, f.description) for f in kwargs["features"]] == [
        ("attrs", "map<string,string>", "Tags"),
        ("a", "b", None),
        ("price", "decimal(10,2)", None),
        ("s", "struct<a:int,b:array<string>>", None),
        ("id", "bigint", None),
    ]


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--embedding", "vec"], "must be 'col:dim[:metric]'"),
        (["--embedding", "vec:x"], "Embedding dim must be int"),
        (["--embedding", "vec:3:euclid"], "Embedding metric must be one of"),
        (["--features", "id"], "Feature 'id' must be 'name:type[:description]'"),
        (["--features", "id,x:int"], "Feature 'id' must be 'name:type[:description]'"),
        (["--features", "id:,x:int"], "Feature 'id' must be 'name:type[:description]'"),
        (["--features", "id:"], "Feature 'id' must be 'name:type[:description]'"),
        (["--features", "m:map<string,int"], "Type 'map<string,int' does not match"),
        (["--features", "m:int>,x:int"], "Type 'int>' does not match"),
    ],
)
def test_create_rejects_malformed_specs(mock_project, args, message):
    result = invoke("fg", "create", "docs", *args)
    assert result.exit_code == 2
    assert message in result.output
    mock_project.get_feature_store.return_value.create_feature_group.assert_not_called()


@pytest.mark.parametrize(
    ("spec", "metric"),
    [("vec:3", "cosine"), ("vec:3:dot_product", "dot_product")],
)
def test_create_indexes_the_embedding_column(mock_project, spec, metric):
    fs = mock_project.get_feature_store.return_value
    fs.create_feature_group.return_value = _fg(name="docs", version=1)
    result = invoke(
        "fg", "create", "docs", "--primary-key", "id", "--features", "id:bigint",
        "--embedding", spec,
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    kwargs = fs.create_feature_group.call_args.kwargs
    embedding = kwargs["embedding_index"].get_embedding("vec")
    assert (embedding.name, embedding.dimension) == ("vec", 3)
    assert embedding.similarity_function_type == metric
    assert [(f.name, f.type) for f in kwargs["features"]] == [
        ("id", "bigint"),
        ("vec", "array<float>"),
    ]
    assert kwargs["online_enabled"] is True


def test_create_without_json_reports_on_stderr_only(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.create_feature_group.return_value = _fg(name="docs", version=2)
    result = invoke("fg", "create", "docs", "--online")
    assert result.exit_code == 0, result.output
    assert "Created feature group docs v2" in result.stderr
    assert result.stdout == ""
    assert fs.create_feature_group.call_args.kwargs["online_enabled"] is True


def test_create_failure_is_a_clean_error(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.create_feature_group.return_value.save.side_effect = RuntimeError("exists")
    result = invoke("fg", "create", "docs")
    assert result.exit_code == 1
    assert "Could not create feature group: exists" in result.output


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--query", "q", "--path", "p"], "Pass either --query or --path, not both."),
        (["--path", "sales/"], "--data-format is required when --path is set."),
        (["--database", "db"], "Provide one of --query"),
    ],
)
def test_create_external_needs_exactly_one_source(mock_project, args, message):
    result = invoke("fg", "create-external", "sales", "--connector", "s3", *args)
    assert result.exit_code == 2
    assert message in result.output


def test_create_external_puts_the_whole_source_on_the_data_source(mock_project):
    fs = mock_project.get_feature_store.return_value
    source = fs.get_data_source.return_value
    result = invoke(
        "fg", "create-external", "sales", "--connector", "mongo",
        "--database", "shop", "--table", "orders",
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    assert (source.database, source.table) == ("shop", "orders")
    assert fs.create_external_feature_group.call_args.kwargs["data_source"] is source


def test_create_external_with_an_unknown_connector_is_a_clean_error(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.get_data_source.side_effect = RuntimeError("404")
    result = invoke(
        "fg", "create-external", "sales", "--connector", "s3", "--query", "q"
    )
    assert result.exit_code == 1
    assert "Connector 's3' not found: 404" in result.output


def test_create_external_warns_with_the_servers_reason_when_statistics_fail(
    mock_project,
):
    class _Rest(Exception):
        response = SimpleNamespace(json=lambda: {"errorMsg": "no compute quota"})

    fs = mock_project.get_feature_store.return_value
    created = _fg(ExternalFeatureGroup, name="sales", id=9)
    created.save.side_effect = _Rest("HTTP 500")
    fs.create_external_feature_group.return_value = created
    result = invoke(
        "fg", "create-external", "sales", "--connector", "s3", "--query", "q"
    )
    assert result.exit_code == 0, result.output
    assert "Statistics were not computed: no compute quota" in result.stderr


# region Insert


@pytest.mark.parametrize(
    ("name", "content"),
    [("rows.csv", "id,amount\n1,2.5\n"), ("rows.json", '[{"id": 1, "amount": 2.5}]')],
)
def test_insert_reads_csv_and_json_files(fg, tmp_path, name, content):
    fg.columns = [Feature("id", "bigint"), Feature("amount", "double")]
    path = tmp_path / name
    path.write_text(content)
    fg.insert.return_value = (
        SimpleNamespace(name="txn_1_offline_fg_materialization"),
        None,
    )
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    assert frame.to_dict("records") == [{"id": 1, "amount": 2.5}]
    assert "Materialization job: txn_1_offline_fg_materialization" in result.stderr


def _sdk_types(frame: pd.DataFrame) -> dict[str, str]:
    """The feature types the SDK derives from `frame` when it checks an insert against the group's schema."""
    from hsfs.engine import python

    return {f.name: f.type for f in python.Engine()._parse_schema_feature_group(frame)}


@pytest.mark.parametrize(
    ("name", "content"),
    [
        ("rows.json", '[{"id": 1, "emb": [1, 0.5, 0.1]}, {"id": 2, "emb": null}]'),
        ("rows.csv", 'id,emb\n1,"[1, 0.5, 0.1]"\n2,\n'),
    ],
    ids=["json", "csv"],
)
def test_insert_hands_the_sdk_an_embedding_of_its_declared_type(
    fg, tmp_path, name, content
):
    fg.columns = [Feature("id", "bigint"), Feature("emb", "array<float>")]
    fg.insert.return_value = (None, None)
    path = tmp_path / name
    path.write_text(content)
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    assert _sdk_types(frame)["emb"] == "array<float>"
    assert frame["emb"][0].tolist() == pytest.approx([1, 0.5, 0.1])
    assert frame["emb"][1] is None


@pytest.mark.parametrize(
    ("feature_type", "cell", "kept"),
    [
        ("array<double>", [1, 0.5], [1.0, 0.5]),
        ("array<double>", [1, None, 0.5], [1.0, None, 0.5]),
        ("array<bigint>", [9007199254740993, None], [9007199254740993, None]),
        ("array<string>", ["a", None], ["a", None]),
        ("array<array<float>>", [[1, 2], [0.5]], [[1.0, 2.0], [0.5]]),
    ],
)
def test_insert_hands_the_sdk_other_arrays_of_their_declared_type(
    fg, feature_type, cell, kept
):
    fg.columns = [Feature("id", "bigint"), Feature("values", feature_type)]
    fg.insert.return_value = (None, None)
    rows = json.dumps([{"id": 1, "values": cell}])
    result = invoke("fg", "insert", "txn", input=rows)
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    assert _sdk_types(frame)["values"] == feature_type
    values = frame["values"][0]
    assert [v.tolist() if isinstance(v, np.ndarray) else v for v in values] == kept


def test_insert_keeps_dense_and_nullable_float_rows_in_order(fg):
    fg.columns = [Feature("values", "array<float>")]
    fg.insert.return_value = (None, None)
    vectors = [[0.25, 1.0], None, [0.5, None], [], [0.75]]
    rows = json.dumps([{"values": row} for row in vectors])
    result = invoke("fg", "insert", "txn", input=rows)
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    column = pa.Array.from_pandas(frame["values"])
    assert column.type == pa.list_(pa.float32())
    assert column.to_pylist() == vectors


def test_insert_preserves_nested_type_when_every_array_is_null(fg):
    fg.columns = [Feature("values", "array<array<int>>")]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", input='[{"values":null},{"values":null}]')
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    column = pa.Array.from_pandas(frame["values"])
    assert column.type == pa.list_(pa.list_(pa.int32()))
    assert column.to_pylist() == [None, None]


# The Avro types of an online feature group's complex features, by the feature type of an element.
_AVRO_TYPES = {
    "boolean": "boolean",
    "bigint": "long",
    "int": "int",
    "smallint": "int",
    "float": "float",
    "timestamp": {"type": "long", "logicalType": "timestamp-micros"},
    "date": {"type": "int", "logicalType": "date"},
}


def _avro_schema(feature_type: str) -> list:
    """The Avro schema of a feature of `feature_type`, every value of which may be null."""
    if feature_type.startswith("array<"):
        element = _avro_schema(feature_type[len("array<") : -1])
        return ["null", {"type": "array", "items": element}]
    return ["null", _AVRO_TYPES[feature_type]]


def _avro_writer(library: str, schema: list, monkeypatch):
    """A complex feature's writer, as the SDK makes one with fastavro or, where fastavro is missing, with Apache Avro."""
    import sys

    from hsfs.core import kafka_engine

    if library == "fastavro":
        pytest.importorskip("fastavro")
    else:
        # The SDK imports Apache Avro only where fastavro is missing.
        pytest.importorskip("avro.io")
        pytest.importorskip("avro.schema")
        monkeypatch.setattr(kafka_engine, "HAS_AVRO", True)
        monkeypatch.setattr(kafka_engine, "avro", sys.modules["avro"], raising=False)
    monkeypatch.setattr(kafka_engine, "HAS_FAST_AVRO", library == "fastavro")
    return kafka_engine._get_encoder_func(json.dumps(schema))


@pytest.mark.parametrize("library", ["fastavro", "avro"])
@pytest.mark.parametrize(
    ("feature_type", "cell"),
    [
        ("array<boolean>", [True, False]),
        ("array<boolean>", [True, None]),
        ("array<bigint>", [9007199254740993, None]),
        ("array<int>", [3, 5]),
        ("array<int>", [3, None, 5]),
        ("array<smallint>", [3, None]),
        ("array<float>", [0.5, None]),
        ("array<array<float>>", [[1, 2], [0.5]]),
        ("array<array<int>>", [[1, None], [2]]),
        ("array<timestamp>", [1704153600000, None]),
        ("array<timestamp>", ["2024-01-02T12:00:00+02:00"]),
        ("array<date>", ["2024-01-02", None]),
    ],
)
def test_insert_hands_the_sdk_arrays_its_avro_writers_take(
    fg, monkeypatch, library, feature_type, cell
):
    """An insert writes each array with the group's Avro schema, and Apache Avro takes only Python values."""
    from hsfs.core import kafka_engine
    from hsfs.engine import python

    # The SDK writes a stream group's rows through Kafka.
    fg.stream = True
    fg.columns = [Feature("values", feature_type)]
    fg.insert.return_value = (None, None)
    rows = json.dumps([{"values": cell}, {"values": None}])
    result = invoke("fg", "insert", "txn", input=rows)
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    if feature_type != "array<smallint>":
        # The SDK reads a NumPy int16 as int, so it refuses an array<smallint> insert whatever the CLI hands it.
        assert _sdk_types(frame)["values"] == feature_type
    writers = {"values": _avro_writer(library, _avro_schema(feature_type), monkeypatch)}
    for row in python.Engine._iter_dataframe_rows(frame):
        kafka_engine._encode_row(writers, lambda record, outf: None, dict(row))


@pytest.mark.parametrize(
    ("cell", "written"),
    [
        ([1704153600000, None], [datetime(2024, 1, 2), None]),
        (["2024-01-02T12:00:00+02:00"], [datetime(2024, 1, 2, 10)]),
    ],
)
def test_insert_hands_the_sdk_times_in_arrays_an_iceberg_table_takes(
    fg, tmp_path, cell, written
):
    """The SDK writes an offline Iceberg table directly, whose timestamps hold no time zone, and PyIceberg takes only the table's own types."""
    catalog_module = pytest.importorskip("pyiceberg.catalog.sql")
    import pyarrow as pa
    from hopsworks_common.core.type_systems import (
        _convert_offline_type_to_pyarrow_type,
    )
    from hsfs.core.delta_engine import DeltaEngine
    from hsfs.core.iceberg_engine import IcebergEngine

    fg.online_enabled, fg.time_travel_format = False, "ICEBERG"
    fg.columns = [Feature("values", "array<timestamp>")]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", input=json.dumps([{"values": cell}]))
    assert result.exit_code == 0, result.output
    catalog = catalog_module.SqlCatalog(
        "t", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{tmp_path}"
    )
    catalog.create_namespace("demo")
    arrow_type = _convert_offline_type_to_pyarrow_type("array<timestamp>")
    table = catalog.create_table(
        "demo.txn", schema=pa.schema([pa.field("values", arrow_type)])
    )
    frame = DeltaEngine._prepare_df_for_delta(fg.insert.call_args.args[0])
    table.append(IcebergEngine._reconcile_timestamp_tz(frame, table))
    assert table.scan().to_arrow().to_pylist() == [{"values": written}]


_ROUTES = [
    (FeatureGroup, {"stream": True, "online_enabled": False}, None),
    (FeatureGroup, {"stream": True, "online_enabled": True}, "online"),
    (FeatureGroup, {"time_travel_format": "ICEBERG", "online_enabled": True}, None),
    (
        FeatureGroup,
        {"time_travel_format": "ICEBERG", "online_enabled": True},
        "online",
    ),
    (FeatureGroup, {"time_travel_format": "ICEBERG", "online_enabled": False}, None),
    (FeatureGroup, {"time_travel_format": "DELTA", "online_enabled": True}, None),
    (FeatureGroup, {"time_travel_format": "HUDI", "online_enabled": True}, None),
    (FeatureGroup, {"time_travel_format": "HUDI", "online_enabled": False}, None),
    (ExternalFeatureGroup, {"online_enabled": True}, None),
    (ExternalFeatureGroup, {"online_enabled": False}, None),
]


@pytest.mark.parametrize(("cls", "attrs", "storage"), _ROUTES)
def test_insert_paths_are_the_python_engines(monkeypatch, cls, attrs, storage):
    """The CLI's view of an insert's writes is the one the SDK's Python engine takes."""
    from hopsworks.cli.commands import fg as fg_cmd
    from hsfs.engine import python

    group = _fg(cls, **{"stream": False, **attrs})
    engine = python.Engine()
    writes = set()
    monkeypatch.setattr(
        engine, "_run_materialization_job", lambda *a, **k: writes.add("kafka")
    )
    monkeypatch.setattr(
        engine, "_write_dataframe_kafka", lambda *a, **k: writes.add("kafka")
    )
    monkeypatch.setattr(engine, "_legacy_save_dataframe", lambda *a, **k: None)
    iceberg = mock.Mock()
    iceberg.return_value._save_iceberg_fg.side_effect = lambda *a, **k: writes.add(
        "iceberg"
    )
    monkeypatch.setattr(python.iceberg_engine, "IcebergEngine", iceberg)
    monkeypatch.setattr(python.delta_engine, "DeltaEngine", mock.Mock())
    engine._save_dataframe(
        group, pd.DataFrame(), "insert", group.online_enabled, storage, {}, {}
    )
    assert fg_cmd._insert_paths(group, storage) == (
        "kafka" in writes,
        "iceberg" in writes,
    )


_UTC_TIMES = [datetime(2024, 1, 2, 10, tzinfo=timezone.utc), None]


@pytest.mark.parametrize("library", ["fastavro", "avro"])
def test_insert_into_a_kafka_group_hands_aware_times_inside_arrays(
    fg, monkeypatch, library
):
    """The SDK takes a naive time inside an array in the local time zone (fastavro) or refuses it (Apache Avro)."""
    from hsfs.engine import python

    fg.stream = True
    fg.columns = [Feature("values", "array<timestamp>")]
    fg.insert.return_value = (None, None)
    rows = json.dumps([{"values": ["2024-01-02T12:00:00+02:00", None]}])
    result = invoke("fg", "insert", "txn", input=rows)
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    assert list(frame["values"]) == [_UTC_TIMES]
    assert _sdk_types(frame)["values"] == "array<timestamp>"
    schema = _avro_schema("array<timestamp>")
    writer = _avro_writer(library, schema, monkeypatch)
    fastavro = pytest.importorskip("fastavro")
    for row in python.Engine._iter_dataframe_rows(frame):
        stream = io.BytesIO()
        writer(row["values"], stream)
        stream.seek(0)
        assert fastavro.schemaless_reader(stream, fastavro.parse_schema(schema)) == (
            _UTC_TIMES
        )


@pytest.mark.parametrize("library", ["fastavro", "avro"])
def test_insert_into_a_kafka_group_hands_aware_times_inside_arrow_structs(
    fg, tmp_path, monkeypatch, library
):
    """A struct with a binary field arrives as an Arrow column, whose naive times the SDK would take as it does in an object column."""
    from hsfs.engine import python

    fg.stream = True
    feature_type = "struct<at:timestamp,raw:binary>"
    fg.columns = [Feature("details", feature_type)]
    fg.insert.return_value = (None, None)
    path = tmp_path / "events.csv"
    cell = {"at": pd.Timestamp("2024-01-02 10:00"), "raw": b"\xff"}
    output.write_dataframe(pd.DataFrame({"details": [cell]}), str(path))
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    assert isinstance(frame["details"].dtype, pd.ArrowDtype)
    assert _sdk_types(frame)["details"] == feature_type
    record = {
        "type": "record",
        "name": "details",
        "fields": [
            {"name": "at", "type": ["null", _AVRO_TYPES["timestamp"]]},
            {"name": "raw", "type": ["null", "bytes"]},
        ],
    }
    schema = ["null", record]
    writer = _avro_writer(library, schema, monkeypatch)
    fastavro = pytest.importorskip("fastavro")
    expected = {"at": datetime(2024, 1, 2, 10, tzinfo=timezone.utc), "raw": b"\xff"}
    for row in python.Engine._iter_dataframe_rows(frame):
        stream = io.BytesIO()
        writer(row["details"], stream)
        stream.seek(0)
        assert fastavro.schemaless_reader(stream, fastavro.parse_schema(schema)) == (
            expected
        )


@pytest.mark.parametrize("library", ["fastavro", "avro"])
def test_derive_into_a_kafka_group_hands_aware_times_inside_numpy_time_arrays(
    mock_project, monkeypatch, library
):
    """A read returns an array<timestamp> cell as a NumPy time array, whose list the SDK would take as naive times."""
    from hsfs.engine import python

    base = _fg(name="txn")
    fs = _groups(mock_project, {"txn": base})
    derived = _fg(name="enriched", stream=True)
    derived.insert.return_value = (None, None)
    fs.create_feature_group.return_value = derived
    times = pa.array([[datetime(2024, 1, 2, 10), None]], pa.list_(pa.timestamp("us")))
    read = pa.table({"id": [1], "values": times}).to_pandas()
    # pandas 2 keeps the microseconds, pandas 1 reads nanoseconds.
    assert read["values"].iloc[0].dtype.kind == "M"
    base.select_all.return_value.read.return_value = read
    result = invoke("fg", "derive", "enriched", "--base", "txn", "--primary-key", "id")
    assert result.exit_code == 0, result.output
    frame = derived.insert.call_args.args[0]
    assert list(frame["values"]) == [_UTC_TIMES]
    schema = _avro_schema("array<timestamp>")
    writer = _avro_writer(library, schema, monkeypatch)
    fastavro = pytest.importorskip("fastavro")
    for row in python.Engine._iter_dataframe_rows(frame):
        stream = io.BytesIO()
        writer(row["values"], stream)
        stream.seek(0)
        assert fastavro.schemaless_reader(stream, fastavro.parse_schema(schema)) == (
            _UTC_TIMES
        )


def test_kafka_rows_read_numpy_times_in_microseconds_and_leave_numpy_days():
    from hopsworks.cli.commands import fg as fg_cmd

    times = np.array(["2024-01-02T10:00:00.123456789"], dtype="datetime64[ns]")
    days = np.array(["2024-01-02"], dtype="datetime64[D]")
    rows = fg_cmd._kafka_rows(pd.DataFrame({"times": [times], "days": [days]}))
    assert rows["times"].iloc[0] == [
        datetime(2024, 1, 2, 10, 0, 0, 123456, tzinfo=timezone.utc)
    ]
    # The list of a NumPy day array holds dates, which the SDK writes as they are.
    assert rows["days"].iloc[0] is days


def test_insert_into_an_online_iceberg_group_writes_each_store_from_its_own_rows(fg):
    """PyIceberg takes the naive times of the offline table, and Kafka the aware ones, so each store gets its own rows."""
    fg.online_enabled, fg.time_travel_format = True, "ICEBERG"
    fg.columns = [Feature("values", "array<timestamp>")]
    fg.insert.return_value = (None, None)
    rows = json.dumps([{"values": ["2024-01-02T12:00:00+02:00", None]}])
    result = invoke("fg", "insert", "txn", input=rows)
    assert result.exit_code == 0, result.output
    offline, online = fg.insert.call_args_list
    assert offline.kwargs["storage"] == "offline"
    assert list(offline.args[0]["values"]) == [[datetime(2024, 1, 2, 10), None]]
    assert online.kwargs["storage"] == "online"
    assert online.kwargs["validation_options"] == {"run_validation": False}
    assert list(online.args[0]["values"]) == [_UTC_TIMES]


def test_insert_into_an_online_iceberg_group_without_nested_times_is_one_write(fg):
    fg.online_enabled, fg.time_travel_format = True, "ICEBERG"
    fg.columns = [Feature("id", "bigint")]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", input=json.dumps([{"id": 1}]))
    assert result.exit_code == 0, result.output
    assert fg.insert.call_count == 1
    assert "storage" not in fg.insert.call_args.kwargs


def test_insert_reports_an_online_write_failing_after_the_offline_table(fg):
    fg.online_enabled, fg.time_travel_format = True, "ICEBERG"
    fg.columns = [Feature("values", "array<timestamp>")]
    fg.insert.side_effect = [(None, None), RuntimeError("broker down")]
    rows = json.dumps([{"values": ["2024-01-02T12:00:00Z"]}])
    result = invoke("fg", "insert", "txn", input=rows)
    assert result.exit_code == 1
    assert (
        "Insert failed: the offline table was written, but the online write failed: "
        "broker down"
    ) in result.output


@pytest.mark.parametrize("fast_avro", [True, False])
def test_insert_without_fastavro_hands_kafka_python_numbers(fg, monkeypatch, fast_avro):
    """Apache Avro refuses the NumPy scalars of a nullable column, which fastavro takes."""
    from hopsworks_common.core import constants
    from hsfs.core import kafka_engine
    from hsfs.engine import python

    monkeypatch.setattr(constants, "HAS_FAST_AVRO", fast_avro)
    fg.stream = True
    fg.columns = [Feature("count", "int"), Feature("score", "float")]
    fg.insert.return_value = (None, None)
    rows = json.dumps([{"count": 3, "score": 0.5}, {"count": None, "score": None}])
    result = invoke("fg", "insert", "txn", input=rows)
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    assert _sdk_types(frame) == {"count": "int", "score": "float"}
    assert isinstance(frame["count"].dtype, pd.ArrowDtype) is not fast_avro
    if not fast_avro:
        schema = {
            "type": "record",
            "name": "row",
            "fields": [
                {"name": "count", "type": ["null", "int"]},
                {"name": "score", "type": ["null", "float"]},
            ],
        }
        writer = _avro_writer("avro", schema, monkeypatch)
        for row in python.Engine._iter_dataframe_rows(frame):
            kafka_engine._encode_row({}, writer, row)


def test_insert_refuses_a_null_in_a_vector_of_an_embedding(fg):
    from hsfs import embedding

    fg.columns = [Feature("emb", "array<float>")]
    fg.embedding_index = embedding.EmbeddingIndex()
    fg.embedding_index.add_embedding("emb", 2)
    result = invoke("fg", "insert", "txn", input=json.dumps([{"emb": [1, None]}]))
    assert result.exit_code == 1
    assert (
        "Column 'emb' holds a vector with a null; its embedding takes 2 numbers."
        in (result.output)
    )
    fg.insert.assert_not_called()


@pytest.mark.parametrize(
    ("cell", "reason"),
    [
        ("[1, 2", "Expecting"),
        (3, "3 is not an array"),
        (["a"], "'a'"),
        ([1, True], "True is not a number"),
        ([1, 3.5e38], "3.5e+38 is out of range for float32"),
        ([10**400], "int too large to convert to float"),
    ],
)
def test_insert_refuses_a_value_that_is_no_float_array(fg, cell, reason):
    fg.columns = [Feature("emb", "array<float>")]
    rows = json.dumps([{"emb": cell}])
    result = invoke("fg", "insert", "txn", input=rows)
    assert result.exit_code == 1
    assert "Column 'emb' does not hold array<float> values" in result.output
    assert reason in result.output
    fg.insert.assert_not_called()


@pytest.mark.parametrize("feature_type", ["array<float>", "array<double>"])
def test_insert_converts_a_vector_of_plain_numbers_whole(fg, monkeypatch, feature_type):
    """Element by element, an embedding of hundreds of elements a row takes seconds a thousand rows."""
    from hopsworks.cli.commands import fg as fg_commands

    fg.columns = [Feature("emb", feature_type)]
    fg.insert.return_value = (None, None)
    monkeypatch.setattr(fg_commands, "_float_in", None)
    result = invoke("fg", "insert", "txn", input=json.dumps([{"emb": [1, 0.5]}]))
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["emb"][0]) == [1.0, 0.5]


def test_insert_refuses_a_vector_of_another_dimension_than_its_embedding(fg):
    """The vector index drops such a row, while the insert would report it written."""
    from hsfs import embedding

    fg.columns = [Feature("emb", "array<float>")]
    fg.embedding_index = embedding.EmbeddingIndex()
    fg.embedding_index.add_embedding("emb", 4)
    rows = json.dumps([{"emb": [1, 0, 0, 0]}, {"emb": [1, 0, 0]}])
    result = invoke("fg", "insert", "txn", input=rows)
    assert result.exit_code == 1
    assert "Column 'emb' holds a vector of 3 values; its embedding takes 4." in (
        result.output
    )
    fg.insert.assert_not_called()


# Windows editors start UTF-8 files with a byte order mark.
@pytest.mark.parametrize("bom", [b"", b"\xef\xbb\xbf"], ids=["plain", "bom"])
def test_insert_reads_a_json_file_as_utf8(fg, tmp_path, bom):
    fg.columns = [Feature("id", "bigint"), Feature("city", "string")]
    fg.insert.return_value = (None, None)
    path = tmp_path / "rows.json"
    rows = json.dumps([{"id": 1, "city": "Łódź → 日本"}], ensure_ascii=False)
    path.write_bytes(bom + rows.encode("utf-8"))
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 0, result.output
    assert fg.insert.call_args.args[0]["city"].tolist() == ["Łódź → 日本"]


def test_insert_refuses_a_json_file_that_is_not_utf8(fg, tmp_path):
    path = tmp_path / "rows.json"
    path.write_bytes('[{"id": 1, "city": "Malmö"}]'.encode("latin-1"))
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 1
    assert f"{path} is not UTF-8 text" in result.output
    fg.insert.assert_not_called()


SCHEMA = [
    Feature("id", "bigint"),
    Feature("amount", "double"),
    Feature("flag", "boolean"),
    Feature("ts", "timestamp"),
    Feature("day", "date"),
    Feature("code", "string"),
]
CSV = """id,amount,flag,ts,day,code,extra
9007199254740993,0.1,true,2026-03-01T01:02:03.123456,2026-03-01,007,x
,,,,,,
-4,1e300,False,2026-03-02 00:00:00,2026-03-02,abc,y
"""
JSON = [
    {"id": 9007199254740993, "amount": 0.1, "flag": True, "ts": "2026-03-01T01:02:03.123456", "day": "2026-03-01", "code": 7, "extra": "x"},
    {"id": None, "amount": None, "flag": None, "ts": None, "day": None, "code": None, "extra": None},
    {"id": -4, "amount": 1e300, "flag": False, "ts": 1772409600000, "day": "2026-03-02", "code": "abc", "extra": "y"},
]  # fmt: skip


@pytest.mark.parametrize(
    ("name", "content"),
    [("rows.csv", CSV), ("rows.json", json.dumps(JSON)), ("-", json.dumps(JSON))],
    ids=["csv", "json", "stdin"],
)
def test_insert_types_the_rows_as_the_schema_declares(fg, tmp_path, name, content):
    """Neither CSV nor JSON carries the group's types, so the rows are typed by its schema before the SDK checks them."""
    fg.columns = SCHEMA
    fg.insert.return_value = (None, None)
    if name == "-":
        result = invoke("fg", "insert", "txn", input=content)
    else:
        (tmp_path / name).write_text(content)
        result = invoke("fg", "insert", "txn", "--file", str(tmp_path / name))
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    assert {c: str(t) for c, t in frame.dtypes.items() if c != "ts"} == {
        "id": "Int64",
        "amount": "float64",
        "flag": "boolean",
        "day": "object",
        "code": "object",
        "extra": "object",
    }
    assert pd.api.types.is_datetime64_dtype(frame["ts"])
    assert list(frame["id"]) == [2**53 + 1, pd.NA, -4]
    assert frame["amount"].iloc[2] == 1e300
    assert np.isnan(frame["amount"].iloc[1])
    assert list(frame["flag"]) == [True, pd.NA, False]
    assert list(frame["ts"]) == [
        pd.Timestamp("2026-03-01 01:02:03.123456"),
        pd.NaT,
        pd.Timestamp("2026-03-02"),
    ]
    assert frame["day"].iloc[0] == pd.Timestamp("2026-03-01").date()
    assert frame["code"].iloc[0] in ("007", "7")
    assert frame["code"].iloc[1] is None
    assert frame["extra"].iloc[0] == "x"


@pytest.mark.parametrize(
    ("epoch", "stored"),
    [
        (1700000000, "2023-11-14 22:13:20"),
        (1700000000000, "2023-11-14 22:13:20"),
        (1700000000123456, "2023-11-14 22:13:20.123456"),
        (-315619200000, "1960-01-01"),
    ],
    ids=["seconds", "milliseconds", "microseconds", "milliseconds before 1970"],
)
def test_insert_reads_an_epoch_number_in_the_unit_it_fits(fg, epoch, stored):
    """A feature's name does not decide the unit: `ts` reads as `event_time` would."""
    fg.columns = [Feature("ts", "timestamp")]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", input=json.dumps([{"ts": epoch}]))
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["ts"]) == [pd.Timestamp(stored)]


def test_insert_reads_the_epoch_numbers_of_a_column_in_one_unit(fg):
    """1970-01-02 in milliseconds would fit as seconds, but the column's other value does not."""
    fg.columns = [Feature("ts", "timestamp")]
    fg.insert.return_value = (None, None)
    rows = [{"ts": 86400000}, {"ts": 1704067200000}]
    result = invoke("fg", "insert", "txn", input=json.dumps(rows))
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["ts"]) == [
        pd.Timestamp("1970-01-02"),
        pd.Timestamp("2024-01-01"),
    ]


@pytest.mark.parametrize(
    ("feature_type", "epoch", "stored"),
    [
        ("timestamp", 1000, pd.Timestamp("1970-01-01 00:00:01")),
        ("date", 5097600000, pd.Timestamp("1970-03-01").date()),
    ],
    ids=["timestamp", "date"],
)
def test_insert_reads_epoch_numbers_in_the_unit_given(fg, feature_type, epoch, stored):
    """Without the unit, both numbers fit as seconds and read decades apart."""
    fg.columns = [Feature("ts", feature_type)]
    fg.insert.return_value = (None, None)
    rows = json.dumps([{"ts": epoch}])
    result = invoke("fg", "insert", "txn", "--epoch-unit", "ms", input=rows)
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["ts"]) == [stored]


def test_insert_reads_csv_epoch_numbers_in_the_unit_given(fg, tmp_path):
    fg.columns = [Feature("ts", "timestamp")]
    fg.insert.return_value = (None, None)
    path = tmp_path / "rows.csv"
    path.write_text("ts\n2000\n1735689600000\n")
    result = invoke("fg", "insert", "txn", "--file", str(path), "--epoch-unit", "ms")
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["ts"]) == [
        pd.Timestamp("1970-01-01 00:00:02"),
        pd.Timestamp("2025-01-01"),
    ]


def test_insert_reads_csv_time_text_as_iso_8601_without_a_unit(fg, tmp_path):
    """2000 is the year, so a number no ISO 8601 form matches is refused."""
    fg.columns = [Feature("ts", "timestamp")]
    path = tmp_path / "rows.csv"
    path.write_text("ts\n2000\n1735689600000\n")
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 1
    assert "'1735689600000' is not an ISO 8601 timestamp" in result.output
    fg.insert.assert_not_called()


@pytest.mark.parametrize(
    ("feature_type", "epoch"),
    [("date", 253402214400000), ("timestamp", 10413792000000)],
    ids=["9999-12-31", "2300-01-01"],
)
def test_insert_refuses_to_guess_the_unit_of_milliseconds_pandas_cannot_hold(
    fg, feature_type, epoch
):
    """As pandas guesses the unit, they would read as microseconds, in 1978 and 1970."""
    fg.columns = [Feature("ts", feature_type)]
    rows = json.dumps([{"ts": epoch}, {"ts": 1704153600000}])
    result = invoke("fg", "insert", "txn", input=rows)
    assert result.exit_code == 1
    assert "give the unit with --epoch-unit" in result.output
    fg.insert.assert_not_called()


@pytest.mark.skipif(
    int(pd.__version__.split(".")[0]) < 2, reason="pandas 1 holds no day after 2262"
)
def test_insert_reads_any_day_in_milliseconds_given(fg):
    fg.columns = [Feature("ts", "date")]
    fg.insert.return_value = (None, None)
    rows = json.dumps([{"ts": 253402214400000}, {"ts": -14831769600000}])
    result = invoke("fg", "insert", "txn", "--epoch-unit", "ms", input=rows)
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["ts"]) == [
        pd.Timestamp("9999-12-31").date(),
        pd.Timestamp("1500-01-01").date(),
    ]


@pytest.mark.parametrize(
    ("feature_type", "unit", "epoch", "years"),
    [
        ("timestamp", "s", 1704067200000, "1677 to 2262"),
        ("timestamp", "ms", 10413792000000, "1677 to 2262"),
        ("timestamp", "ms", -14831769600000, "1677 to 2262"),
        ("date", "s", 10**15, "1 to 9999"),
    ],
    ids=["seconds", "2300", "1500", "date"],
)
def test_insert_refuses_epoch_numbers_out_of_range_in_the_unit_given(
    fg, feature_type, unit, epoch, years
):
    """A timestamp holds only the times pandas holds, while a date holds any day of a datetime."""
    fg.columns = [Feature("ts", feature_type)]
    rows = json.dumps([{"ts": epoch}])
    result = invoke("fg", "insert", "txn", "--epoch-unit", unit, input=rows)
    assert result.exit_code == 1
    assert (
        f"out of range for a {feature_type}, which holds the years {years}"
        in result.output
    )
    fg.insert.assert_not_called()


def test_epoch_unit_help_says_what_each_column_holds():
    result = invoke("fg", "insert", "--help")
    help_text = " ".join(result.output.split())
    assert (
        "a date column of milliseconds after 2262 or before 1677 needs it" in help_text
    )
    assert "a timestamp holds only the years 1677 to 2262" in help_text


def test_insert_reads_a_fraction_of_a_millisecond_exactly(fg):
    """A float would land a microsecond early on the SDK's truncation to microseconds."""
    fg.columns = [Feature("ts", "timestamp")]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", input='[{"ts": 1704067200123.457}]')
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["ts"]) == [
        pd.Timestamp("2024-01-01 00:00:00.123457")
    ]


def test_integer_epoch_column_keeps_nanoseconds_on_both_sides_of_1970(fg):
    values = [None, -1_704_067_200_000_000_001, 0, 1_704_067_200_123_456_789]
    fg.columns = [Feature("event_time", "timestamp")]
    fg.insert.return_value = (None, None)
    result = invoke(
        "fg", "insert", "txn", input=json.dumps([{"event_time": v} for v in values])
    )
    assert result.exit_code == 0, result.output
    series = fg.insert.call_args.args[0]["event_time"]
    assert pd.isna(series.iloc[0])
    assert [timestamp.value for timestamp in series.iloc[1:]] == values[1:]


def test_json_file_preserves_numeric_tokens_and_ragged_array_rows(fg, tmp_path):
    fg.columns = [
        Feature("key", "string"),
        Feature("ids", "array<bigint>"),
        Feature("vector", "array<double>"),
        Feature("text", "string"),
    ]
    path = tmp_path / "events.json"
    path.write_text(
        '[{"key":9.007199254740993e15,"ids":[9007199254740993.0,null],'
        '"vector":[0.25,-0.0],"text":"café\\n東京"},'
        '{"key":"b","ids":[],"vector":null,"text":""},'
        '{"key":"c","ids":null,"vector":[],"text":null},'
        '{"key":"d","ids":[-3],"vector":[4,0.5],"text":"last"}]',
        encoding="utf-8",
    )
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    assert _sdk_types(frame) == {feature.name: feature.type for feature in fg.columns}
    assert frame["key"].tolist() == ["9.007199254740993e15", "b", "c", "d"]
    assert frame["ids"].tolist() == [[2**53 + 1, None], [], None, [-3]]
    assert frame["vector"].tolist() == [[0.25, -0.0], None, [], [4.0, 0.5]]
    assert np.signbit(frame["vector"].iloc[0][1])
    assert frame["text"].tolist() == ["café\n東京", "", None, "last"]


def test_vector_import_keeps_numeric_spelling_in_later_scalar_fields(fg):
    fg.columns = [
        Feature("id", "bigint"),
        Feature("label", "string"),
        Feature("ts", "timestamp"),
        Feature("vector", "array<double>"),
    ]
    fg.insert.return_value = (None, None)
    data = (
        '[{"id":1,"label":"first","ts":null,"vector":[0.2500,null]},'
        '{"id":9007199254740993.0,"label":2.5000,"ts":1704067200123.457,"vector":[-0.00]}]'
    )
    result = invoke("fg", "insert", "txn", input=data)
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    assert frame["id"].tolist() == [1, 9007199254740993]
    assert frame["label"].tolist() == ["first", "2.5000"]
    assert frame["ts"].iloc[1] == pd.Timestamp("2024-01-01 00:00:00.123457")
    assert frame["vector"].tolist() == [[0.25, None], [-0.0]]
    assert np.signbit(frame["vector"].iloc[1][0])


def test_vector_import_rejects_a_boolean_decimal_rounded_to_one(fg):
    fg.columns = [Feature("vector", "array<double>"), Feature("flag", "boolean")]
    result = invoke(
        "fg",
        "insert",
        "txn",
        input='[{"vector":[0.2500],"flag":1.00000000000000001}]',
    )
    assert result.exit_code == 1
    assert "1.00000000000000001" in result.output
    fg.insert.assert_not_called()


@pytest.mark.parametrize(
    ("element", "token"), [("float", "1.2000e39"), ("double", "1.2000e309")]
)
def test_vector_import_reports_the_original_overflowing_token(fg, element, token):
    fg.columns = [Feature("vector", f"array<{element}>")]
    data = '[{"vector":[0.2500,null]},{"vector":[' + token + "]}]"
    result = invoke("fg", "insert", "txn", input=data)
    assert result.exit_code == 1
    assert f"{token} is out of range" in result.output
    fg.insert.assert_not_called()


def test_truncated_json_file_never_inserts_the_valid_prefix(fg, tmp_path):
    fg.columns = [Feature("id", "bigint"), Feature("text", "string")]
    path = tmp_path / "events.json"
    path.write_text('[{"id":1,"text":"complete"},{"id":2,"text":', encoding="utf-8")
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code != 0
    fg.insert.assert_not_called()


def test_nested_binary_csv_export_reimports_as_the_declared_feature_type(fg, tmp_path):
    dtype = pa.list_(pa.binary())
    values = [[b"hello", bytes.fromhex("ff 8a"), b"", None], []]
    path = tmp_path / "events.csv"
    output.write_dataframe(pd.DataFrame({"payloads": values}), str(path))
    fg.columns = [Feature("payloads", "array<binary>")]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 0, result.output
    rows = fg.insert.call_args.args[0]["payloads"]
    assert pa.array(rows, type=dtype).to_pylist() == values


def test_csv_binary_inside_a_struct_and_map(fg, tmp_path):
    field = pa.struct(
        [
            ("label", pa.string()),
            ("at", pa.timestamp("us")),
            ("blobs", pa.map_(pa.string(), pa.binary())),
        ]
    )
    cells = [
        {
            "label": "hello",
            "at": pd.Timestamp("2026-03-17 01:02:03.123456"),
            "blobs": [("empty", b""), ("raw", b"\xff"), ("text", b"hello")],
        }
    ]
    path = tmp_path / "events.csv"
    output.write_dataframe(pd.DataFrame({"details": cells}), str(path))
    fg.columns = [
        Feature("details", "struct<label:string,at:timestamp,blobs:map<string,binary>>")
    ]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 0, result.output
    restored = fg.insert.call_args.args[0]["details"]
    assert pa.array(restored, type=field).to_pylist() == cells


def test_times_beside_a_binary_field_guess_their_epoch_unit_per_field(fg):
    """As in a time column, the unit comes from every number of the field, not from each value."""
    fg.columns = [Feature("details", "struct<at:timestamp,seen:timestamp,raw:binary>")]
    # Offline, the group takes the naive UTC times its table holds.
    fg.online_enabled = False
    fg.insert.return_value = (None, None)
    rows = [
        {"details": {"at": 86400000, "seen": 86400, "raw": [1]}},
        {"details": {"at": 1767225600000, "seen": 1767225600, "raw": [2]}},
    ]
    result = invoke("fg", "insert", "txn", input=json.dumps(rows))
    assert result.exit_code == 0, result.output
    details = fg.insert.call_args.args[0]["details"].tolist()
    expected = [datetime(1970, 1, 2), datetime(2026, 1, 1)]
    assert [cell["at"] for cell in details] == expected
    assert [cell["seen"] for cell in details] == expected
    assert [cell["raw"] for cell in details] == [b"\x01", b"\x02"]


@pytest.mark.parametrize("text", ["01/02/2024", "now", "Jan 2 2024 10:00"])
def test_times_beside_a_binary_field_must_be_iso_8601(fg, text):
    fg.columns = [Feature("details", "struct<at:timestamp,raw:binary>")]
    rows = [{"details": {"at": text, "raw": [1]}}]
    result = invoke("fg", "insert", "txn", input=json.dumps(rows))
    assert result.exit_code == 1
    assert f"{text!r} is not an ISO 8601 timestamp" in result.output
    fg.insert.assert_not_called()


def test_csv_double_column_preserves_precision_and_rejects_late_overflow(fg, tmp_path):
    fg.columns = [Feature("id", "bigint"), Feature("value", "double")]
    fg.insert.return_value = (None, None)
    path = tmp_path / "events.csv"
    valid = "id,value\n1,-0.0\n2,\n3,1.0000000000000002\n4,5e-324\n"
    path.write_text(valid, encoding="utf-8")
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 0, result.output
    values = fg.insert.call_args.args[0]["value"]
    assert values.dtype == np.dtype("float64")
    assert values.iloc[0] == 0 and np.signbit(values.iloc[0])
    assert np.isnan(values.iloc[1])
    assert values.iloc[2:].tolist() == [1.0000000000000002, 5e-324]

    fg.insert.reset_mock()
    path.write_text(valid + "5,1e400\n", encoding="utf-8")
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 1
    assert "out of range for float64" in result.output
    fg.insert.assert_not_called()


@pytest.mark.parametrize(
    ("number", "stored"),
    [("9007199254740993.0", 2**53 + 1), ("9.007199254740993e15", 2**53 + 1)],
)
def test_insert_keeps_a_large_integer_written_with_a_fraction_exact(fg, number, stored):
    fg.columns = [Feature("id", "bigint")]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", input=f'[{{"id": {number}}}]')
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["id"]) == [stored]


@pytest.mark.parametrize(
    ("text", "stored"),
    [("12", 12), ("12.0", 12), ("2.2e1", 22), (" -7 ", -7)],
)
def test_insert_reads_a_whole_number_written_as_text(fg, text, stored):
    fg.columns = [Feature("id", "bigint")]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", input=json.dumps([{"id": text}]))
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["id"]) == [stored]


@pytest.mark.parametrize(
    ("text", "refusal"),
    [
        ("12.5", "12.5 is not a whole number"),
        ("twelve", "'twelve' is not a number"),
        ("1e999999999", "1e999999999 is out of range for an integer feature"),
    ],
)
def test_insert_refuses_text_that_is_not_a_whole_number(fg, text, refusal):
    fg.columns = [Feature("id", "bigint")]
    result = invoke("fg", "insert", "txn", input=json.dumps([{"id": text}]))
    assert result.exit_code == 1
    assert refusal in result.output
    fg.insert.assert_not_called()


def test_insert_keeps_the_digits_of_a_number_in_a_string_feature(fg):
    """`fv get --entry` binds a JSON number by its written digits, so an insert stores those digits."""
    fg.columns = [Feature("id", "string")]
    fg.insert.return_value = (None, None)
    rows = '[{"id": 9007199254740993.0}, {"id": 9007199254740992.0}]'
    result = invoke("fg", "insert", "txn", input=rows)
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["id"]) == [
        "9007199254740993.0",
        "9007199254740992.0",
    ]


@pytest.mark.parametrize(
    ("number", "stored"), [("1", True), ("0", False), ("1.0", True), ("0e5", False)]
)
def test_insert_takes_a_number_that_is_exactly_0_or_1_as_a_boolean(fg, number, stored):
    fg.columns = [Feature("flag", "boolean")]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", input=f'[{{"flag": {number}}}]')
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["flag"]) == [stored]


def test_insert_fills_a_feature_from_a_csv_header_with_a_space(fg, tmp_path):
    """The SDK matches `user id` to the feature `user_id`, so the CLI types it as that feature."""
    fg.columns = [Feature("user_id", "bigint"), Feature("v", "double")]
    fg.insert.return_value = (None, None)
    (tmp_path / "rows.csv").write_text("User Id,v\n1,2.5\n2,3.5\n")
    result = invoke("fg", "insert", "txn", "--file", str(tmp_path / "rows.csv"))
    assert result.exit_code == 0, result.output
    assert str(fg.insert.call_args.args[0]["User Id"].dtype) == "Int64"


@pytest.mark.parametrize(
    ("row", "message"),
    [
        ({"id": 1.5}, "Column 'id' does not hold bigint values"),
        ({"flag": "maybe"}, "Column 'flag' does not hold boolean values"),
        ('{"flag": 0.999999999999999979}', "0.999999999999999979 is not a boolean"),
        ('{"flag": 1e-500}', "1e-500 is not a boolean"),
        ({"flag": 2}, "2 is not a boolean"),
        ({"ts": "yesterday"}, "Column 'ts' does not hold timestamp values"),
        # Day or month first: pandas 1 would guess.
        ({"ts": "01/02/2024"}, "Column 'ts' does not hold timestamp values"),
        ('{"id": 1.0000000000000001}', "1.0000000000000001 is not a whole number"),
        ('{"ratio": 3.5e38}', "3.5e38 is out of range for float32"),
        ('{"amount": 1e400}', "1e400 is out of range for float64"),
        ({"id": True}, "Column 'id' does not hold bigint values: True is not a number"),
        ({"amount": False}, "Column 'amount' does not hold double values"),
        (
            {"code": {"a": 1}},
            "Column 'code' does not hold string values: {\"a\": 1} is not text",
        ),
    ],
)
def test_insert_refuses_values_its_schema_cannot_hold(fg, row, message):
    fg.columns = [*SCHEMA, Feature("ratio", "float")]
    rows = f"[{row}]" if isinstance(row, str) else json.dumps([row])
    result = invoke("fg", "insert", "txn", input=rows)
    assert result.exit_code == 1
    assert message in result.output
    fg.insert.assert_not_called()


@pytest.mark.parametrize("ratio", ["3.4028235e+38", "-3.4028235e+38"])
def test_insert_takes_the_float32_endpoints_its_export_writes(fg, ratio):
    fg.columns = [Feature("ratio", "float")]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", input=f'[{{"ratio": {ratio}}}]')
    assert result.exit_code == 0, result.output
    assert np.isfinite(fg.insert.call_args.args[0]["ratio"].iloc[0])


@pytest.mark.parametrize("first", ["naive", "offset"])
def test_insert_reads_a_naive_timestamp_as_utc_whatever_the_other_rows(fg, first):
    fg.columns = [Feature("ts", "timestamp")]
    fg.insert.return_value = (None, None)
    rows = [{"ts": "2026-03-28T08:00:00"}, {"ts": "2026-03-30T08:00:00+02:00"}]
    if first == "offset":
        rows.reverse()
    result = invoke("fg", "insert", "txn", input=json.dumps(rows))
    assert result.exit_code == 0, result.output
    assert sorted(fg.insert.call_args.args[0]["ts"]) == [
        pd.Timestamp("2026-03-28 08:00"),
        pd.Timestamp("2026-03-30 06:00"),
    ]


def test_insert_reads_a_date_as_the_day_it_names(fg):
    fg.columns = [Feature("day", "date")]
    fg.insert.return_value = (None, None)
    rows = [{"day": "2026-03-28T23:00:00-05:00"}, {"day": "2026-03-29"}]
    result = invoke("fg", "insert", "txn", input=json.dumps(rows))
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["day"]) == [
        pd.Timestamp("2026-03-28").date(),
        pd.Timestamp("2026-03-29").date(),
    ]


@pytest.mark.parametrize("pandas_version", ["1.5.3", pd.__version__])
def test_insert_reads_the_basic_iso_form(fg, monkeypatch, pandas_version):
    fg.columns = [Feature("ts", "timestamp")]
    fg.insert.return_value = (None, None)
    monkeypatch.setattr(pd, "__version__", pandas_version)
    result = invoke("fg", "insert", "txn", input='[{"ts": "20240102T123456Z"}]')
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["ts"]) == [
        pd.Timestamp("2024-01-02 12:34:56")
    ]


@pytest.mark.parametrize(
    ("text", "stored"),
    [
        ("2024", "2024-01-01"),
        ("2024-01", "2024-01-01"),
        ("2024-01-02T10", "2024-01-02 10:00"),
        ("2024-01-02 10+02", "2024-01-02 08:00"),
        ("20240102T10", "2024-01-02 10:00"),
    ],
)
def test_insert_reads_an_iso_time_that_stops_early(fg, text, stored):
    fg.columns = [Feature("ts", "timestamp")]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", input=json.dumps([{"ts": text}]))
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["ts"]) == [pd.Timestamp(stored)]


@pytest.mark.parametrize("text", ["2024-01-02Z", "20240102-0130"])
def test_insert_refuses_an_offset_without_a_time(fg, text):
    """An offset belongs to a time: pandas cannot read these, or reads the offset as the time."""
    fg.columns = [Feature("ts", "timestamp")]
    result = invoke("fg", "insert", "txn", input=json.dumps([{"ts": text}]))
    assert result.exit_code == 1
    assert "is not an ISO 8601 timestamp" in result.output
    fg.insert.assert_not_called()


@pytest.mark.skipif(os.name == "nt", reason="a Windows file name cannot hold a colon")
def test_insert_reads_a_local_file_whose_name_looks_like_a_url_chain(fg, tmp_path):
    fg.columns = [Feature("id", "bigint")]
    fg.insert.return_value = (None, None)
    path = tmp_path / "x::y.json"
    path.write_bytes(b'[{"id": 42}]')
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["id"]) == [42]


@pytest.mark.parametrize("suffix", [".gz", ".bz2", ".xz", ".zip"])
def test_insert_refuses_a_file_its_suffix_misnames(fg, tmp_path, suffix):
    path = tmp_path / f"rows.json{suffix}"
    path.write_bytes(b'[{"id": 42}]')
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 1
    assert f"Cannot read {path}" in result.output
    fg.insert.assert_not_called()


@pytest.mark.parametrize(
    ("suffix", "codec"),
    [(".GZ", "gzip"), (".bz2", "bz2"), (".xz", "lzma"), (".zst", "zstandard")],
)
def test_insert_reads_a_compressed_json_file(fg, tmp_path, suffix, codec):
    compressor = pytest.importorskip(codec)
    fg.columns = [Feature("id", "bigint")]
    fg.insert.return_value = (None, None)
    path = tmp_path / f"rows.json{suffix}"
    path.write_bytes(compressor.compress('[{"id": 42}]'.encode("utf-8-sig")))
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["id"]) == [42]


def test_insert_explains_how_to_read_zst_without_the_optional_codec(
    fg, tmp_path, monkeypatch
):
    path = tmp_path / "rows.json.zst"
    path.touch()
    monkeypatch.setitem(sys.modules, "zstandard", None)
    result = invoke("fg", "insert", "txn", "--file", str(path))
    assert result.exit_code == 1
    assert "Install zstandard to read .zst files." in result.output
    fg.insert.assert_not_called()


def test_insert_leaves_types_it_does_not_convert_to_the_sdk(fg):
    fg.columns = [Feature("scores", "array<bigint>")]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", input=json.dumps([{"scores": [1, 2]}]))
    assert result.exit_code == 0, result.output
    assert fg.insert.call_args.args[0]["scores"].tolist() == [[1, 2]]


def test_insert_without_data_on_stdin_is_refused(fg):
    result = invoke("fg", "insert", "txn", input="  \n")
    assert result.exit_code == 1
    assert "No data provided." in result.output
    fg.insert.assert_not_called()


def test_generated_rows_follow_the_declared_types(fg, monkeypatch):
    """The SDK refuses an insert whose column types are not the group's."""
    declared = {
        "id": "bigint",
        "count": "int",
        "score": "double",
        "flag": "boolean",
        "day": "date",
        "seen": "timestamp",
        "city": "string",
    }
    fg.features = [Feature(name, type=t) for name, t in declared.items()]
    fg.features.append(SimpleNamespace(name=None, type="int"))
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", "--generate", "2")
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    assert _sdk_types(frame) == declared
    assert frame["id"].tolist() == [1, 2]
    assert frame["score"].between(0, 100).all()
    assert frame["flag"].tolist() == [False, True]
    assert frame["day"].tolist() == [date(2026, 1, 1), date(2026, 1, 2)]
    assert frame["city"].tolist() == ["val_0", "val_1"]


@pytest.mark.parametrize(
    ("feature_type", "largest"), [("tinyint", 127), ("smallint", 32767)]
)
def test_generated_small_integers_are_numbers_within_their_type(
    fg, feature_type, largest
):
    fg.features = [
        Feature("small", type=feature_type),
        Feature("smalls", type=f"array<{feature_type}>"),
    ]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", "--generate", "200")
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    assert frame["small"].tolist() == [i % largest + 1 for i in range(200)]
    assert all(
        all(1 <= element <= largest for element in array) for array in frame["smalls"]
    )


def test_generated_vectors_have_the_dimension_of_their_index(fg):
    from hsfs import embedding

    fg.features = [Feature("id", "bigint"), Feature("emb", "array<float>")]
    fg.embedding_index = embedding.EmbeddingIndex()
    fg.embedding_index.add_embedding("emb", 5)
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", "--generate", "2")
    assert result.exit_code == 0, result.output
    frame = fg.insert.call_args.args[0]
    assert _sdk_types(frame)["emb"] == "array<float>"
    assert [len(vector) for vector in frame["emb"]] == [5, 5]


# region Derive


def _groups(mock_project, groups):
    fs = mock_project.get_feature_store.return_value

    def get_group(name, version=None):
        if name == "boom":
            raise RuntimeError("down")
        return groups.get(name)

    fs.get_feature_group.side_effect = get_group
    return fs


def test_derive_joins_its_parents_and_inserts_the_joined_rows(mock_project):
    base, users = _fg(name="txn"), _fg(name="users")
    fs = _groups(mock_project, {"txn": base, "users": users})
    result = invoke(
        "fg", "derive", "enriched", "--base", "txn",
        "--join", "users:2 INNER user_id", "--primary-key", "id",
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    assert "Derived feature group enriched from txn" in result.stderr
    joined = base.select_all.return_value.join
    joined.assert_called_once_with(
        users.select_all.return_value,
        on=["user_id"],
        left_on=None,
        right_on=None,
        join_type="inner",
        prefix=None,
    )
    kwargs = fs.create_feature_group.call_args.kwargs
    assert kwargs["parents"] == [base, users]
    assert kwargs["description"] == "Derived from txn"
    fs.create_feature_group.return_value.insert.assert_called_once_with(
        joined.return_value.read.return_value
    )


@pytest.mark.parametrize(
    ("args", "code", "message"),
    [
        (["--base", "nope"], 1, "Base FG 'nope' not found."),
        (["--base", "boom"], 1, "Base FG 'boom' not found: down"),
        (["--base", "txn", "--join", "users SIDEWAYS id"], 2, "--join"),
        (["--base", "txn", "--join", "nope INNER id"], 1, "Joined FG 'nope' not found."),
        (["--base", "txn", "--join", "boom:1 INNER id"], 1, "Joined FG 'boom' not found: down"),
    ],
)  # fmt: skip
def test_derive_refuses_groups_it_cannot_resolve(mock_project, args, code, message):
    fs = _groups(mock_project, {"txn": _fg()})
    result = invoke("fg", "derive", "enriched", "--primary-key", "id", *args)
    assert result.exit_code == code, result.output
    assert message in result.output
    fs.create_feature_group.assert_not_called()


def test_derive_reads_its_parents_from_the_named_store(mock_project, monkeypatch):
    own = _groups(mock_project, {"events": _fg(name="events")})
    shared = mock.MagicMock()
    shared.name = "shared"
    events = _fg(name="events")
    shared.get_feature_groups.return_value = [events]
    monkeypatch.setattr(
        session, "get_accessible_feature_stores", lambda ctx: [own, shared]
    )
    result = invoke(
        "fg", "--featurestore", "shared", "derive", "enriched", "--base", "events",
        "--primary-key", "id",
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    assert own.create_feature_group.call_args.kwargs["parents"] == [events]
    own.create_feature_group.return_value.insert.assert_called_once_with(
        events.select_all.return_value.read.return_value
    )


def test_derive_refuses_a_store_the_project_cannot_reach(mock_project, monkeypatch):
    fs = _groups(mock_project, {"events": _fg()})
    monkeypatch.setattr(session, "get_accessible_feature_stores", lambda ctx: [fs])
    result = invoke(
        "fg", "--featurestore", "elsewhere", "derive", "enriched", "--base", "events",
        "--primary-key", "id",
    )  # fmt: skip
    assert result.exit_code == 1
    assert "Feature store 'elsewhere' is not accessible from this project." in (
        result.output
    )
    fs.create_feature_group.assert_not_called()


def test_derive_failure_is_a_clean_error(mock_project):
    fs = _groups(mock_project, {"txn": _fg()})
    fs.create_feature_group.side_effect = RuntimeError("exists")
    result = invoke("fg", "derive", "enriched", "--base", "txn", "--primary-key", "id")
    assert result.exit_code == 1
    assert "Could not derive feature group: exists" in result.output


# region Append, delete, statistics and search


def test_append_without_columns_is_a_usage_error(fg):
    result = invoke("fg", "append-features", "txn", "--features", " , ")
    assert result.exit_code == 2
    assert "Provide at least one new column via --features." in result.output
    fg.append_features.assert_not_called()


@pytest.mark.parametrize(
    ("flag", "warning"),
    [
        ("--delete-feature-views", "Any feature views using it (and their training data) will also be deleted."),
        ("--force", "those feature views are left in place but will no longer work."),
    ],
)  # fmt: skip
def test_delete_prompt_says_what_happens_to_feature_views(fg, flag, warning):
    result = invoke("fg", "delete", "txn", flag, input="y\n")
    assert result.exit_code == 0, result.output
    assert warning in " ".join(result.output.split())
    fg.delete.assert_called_once()


def test_stats_table_formats_each_statistic(fg):
    fg.statistics = Statistics(
        computation_time=1,
        feature_descriptive_statistics=[
            FeatureDescriptiveStatistics(
                "amount", count=10.0, completeness=1.0, min=0.5, max=123456.789,
                mean=12.3456, std_dev=None,
            ),
            FeatureDescriptiveStatistics("city", count=10, min="Berlin"),
        ],
    )  # fmt: skip
    result = invoke("fg", "stats", "txn", "--json")
    assert result.exit_code == 0, result.output
    assert (
        json.loads(result.stdout)["featureDescriptiveStatistics"][0]["featureName"]
        == "amount"
    )
    table = invoke("fg", "stats", "txn")
    assert table.exit_code == 0, table.output
    rows = [line.split() for line in table.stdout.splitlines()[2:]]
    assert rows == [
        ["amount", "10", "1", "0.5", "1.235e+05", "12.35", "-"],
        ["city", "10", "-", "Berlin", "-", "-", "-"],
    ]


def test_stats_without_descriptive_statistics_prints_the_summary(fg):
    fg.statistics = None
    result = invoke("fg", "stats", "txn", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"stats": "None"}
    assert invoke("fg", "stats", "txn").stderr.strip() == "None"


def test_stats_read_failure_is_a_clean_error(fg):
    type(fg).statistics = mock.PropertyMock(side_effect=RuntimeError("not computed"))
    result = invoke("fg", "stats", "txn")
    assert result.exit_code == 1
    assert "Could not read stats: not computed" in result.output


def test_info_shows_the_embedding_index(fg):
    from hsfs import embedding

    fg.features = [Feature("id", "bigint"), Feature("emb", "array<float>")]
    fg.embedding_index = embedding.EmbeddingIndex()
    fg.embedding_index.add_embedding("emb", 4, similarity_function_type="l2_norm")
    as_json = invoke("--json", "fg", "info", "txn")
    assert as_json.exit_code == 0, as_json.output
    assert json.loads(as_json.stdout)["embeddings"] == [
        {"name": "emb", "dimension": 4, "similarity_function_type": "l2_norm"}
    ]
    table = invoke("fg", "info", "txn")
    assert "emb (4, l2_norm)" in table.output


def test_search_returns_scored_rows(fg):
    fg.find_neighbors.return_value = [(0.98765, ("doc1", 3))]
    as_json = invoke("fg", "search", "txn", "--vector", "0.1, 0.2,", "--json")
    assert as_json.exit_code == 0, as_json.output
    assert json.loads(as_json.stdout) == [{"score": 0.98765, "row": ["doc1", 3]}]
    fg.find_neighbors.assert_called_with(embedding=[0.1, 0.2], col=None, k=5)
    table = invoke("fg", "search", "txn", "--vector", "0.1")
    assert table.stdout.splitlines()[2].split() == ["0.9877", "doc1,", "3"]


def test_search_rejects_a_non_numeric_vector(fg):
    result = invoke("fg", "search", "txn", "--vector", "0.1,abc")
    assert result.exit_code == 2
    assert "Invalid vector" in result.output
    fg.find_neighbors.assert_not_called()


def test_keywords_as_json(fg):
    fg.get_keywords_metadata.return_value = {"pii": None}
    result = invoke("fg", "keywords", "txn", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"pii": None}


@pytest.mark.parametrize(
    ("args", "method", "message"),
    [
        (["append-features", "txn", "--features", "x:int"], "append_features", "Append failed"),
        (["delete", "txn", "--yes"], "delete", "Delete failed"),
        (["stats", "txn", "--compute"], "compute_statistics", "Stats compute failed"),
        (["search", "txn", "--vector", "1"], "find_neighbors", "KNN search failed"),
        (["keywords", "txn"], "get_keywords_metadata", "Could not read keywords"),
        (["add-keyword", "txn", "pii"], "add_keywords", "Could not add keyword"),
        (["remove-keyword", "txn", "pii"], "delete_keyword", "Could not remove keyword"),
        (["tags", "txn"], "get_tags_metadata", "Could not read tags"),
        (["add-tag", "txn", "owner", "--value", "x"], "add_tag", "Could not add tag"),
        (["remove-tag", "txn", "owner"], "delete_tag", "Could not remove tag"),
    ],
)  # fmt: skip
def test_sdk_failures_are_clean_errors(fg, args, method, message):
    getattr(fg, method).side_effect = RuntimeError("denied")
    result = invoke("fg", *args)
    assert result.exit_code == 1
    assert f"{message}: denied" in result.output


@pytest.mark.parametrize("extension", ["zip", "tar", "tar.gz", "tar.bz2", "TAR.XZ"])
@pytest.mark.parametrize("count", [0, 1, 2])
def test_archive_import_requires_one_json_file_before_any_write(
    fg, tmp_path, extension, count
):
    import io
    import tarfile
    import zipfile

    path = tmp_path / f"rows.{extension}"
    data = b'[{"id": 9007199254740993}]'
    if extension == "zip":
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("data/", b"")
            for index in range(count):
                archive.writestr(f"data/{index}.json", data)
    else:
        compression = extension.lower().partition(".")[2]
        with tarfile.open(path, f"w:{compression}") as archive:
            directory = tarfile.TarInfo("data")
            directory.type = tarfile.DIRTYPE
            archive.addfile(directory)
            for index in range(count):
                entry = tarfile.TarInfo(f"data/{index}.json")
                entry.size = len(data)
                archive.addfile(entry, io.BytesIO(data))
    fg.columns = [Feature("id", "bigint")]
    fg.insert.return_value = (None, None)
    result = invoke("fg", "insert", "txn", "--file", str(path))
    if count == 1:
        assert result.exit_code == 0, result.output
        assert list(fg.insert.call_args.args[0]["id"]) == [9007199254740993]
    else:
        assert result.exit_code == 1
        assert "Cannot read" in result.output
        fg.insert.assert_not_called()


@pytest.mark.parametrize("reverse", [False, True])
def test_temporal_arrays_share_one_unit_across_rows(fg, reverse):
    # An offline group's rows reach the SDK as the CLI reads them.
    fg.online_enabled = False
    fg.columns = [Feature("ts", "array<array<timestamp>>")]
    rows = [[[86400000, None]], None, [[]], [[1704067200000]]]
    expected = [[[datetime(1970, 1, 2), None]], None, [[]], [[datetime(2024, 1, 1)]]]
    if reverse:
        rows.reverse()
        expected.reverse()
    fg.insert.return_value = (None, None)
    result = invoke(
        "fg", "insert", "txn", input=json.dumps([{"ts": row} for row in rows])
    )
    assert result.exit_code == 0, result.output
    assert list(fg.insert.call_args.args[0]["ts"]) == expected
