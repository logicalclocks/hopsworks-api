"""Read and export behavior of the feature-view and training-data commands."""

import json
from decimal import Decimal, localcontext
from unittest.mock import Mock

import click
import fsspec
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner
from hopsworks.cli import output
from hopsworks.cli.commands import fv as fv_command
from hopsworks.cli.commands.td import _parse_splits
from hopsworks.cli.main import cli
from hopsworks_common import client
from hsfs import engine
from hsfs.constructor.lookback import Lookback
from hsfs.constructor.query import Query
from hsfs.core import arrow_flight_client
from hsfs.core.feature_view_api import FeatureViewApi
from hsfs.engine.python import Engine
from hsfs.feature import Feature
from hsfs.feature_group import FeatureGroup
from hsfs.feature_view import FeatureView
from hsfs.hopsworks_udf import udf
from hsfs.serving_key import ServingKey
from hsfs.transformation_function import TransformationFunction, TransformationType

from tests.cli.helpers import use_python_engine


def run(*args):
    result = CliRunner().invoke(cli, list(args))
    assert result.exit_code == 0, (result.exception, result.output)
    return result.stdout


def _batch_view(mock_project, query=None, transformations=()):
    """Serve a real feature view, which the CLI initializes for batch scoring through the SDK.

    The CLI's bounded read uses private SDK attributes.
    The tests never write those names: the SDK constructor and `init_batch_scoring` set them.
    An SDK rename therefore fails these tests instead of passing on a fake that keeps the old name.
    """
    if query is None:
        group = FeatureGroup("events", 1, 1, id=7, features=[Feature("id", type="int")])
        query = Query(group, group.columns, "store", 1)
    view = FeatureView(
        "events_fv",
        query,
        featurestore_id=1,
        version=1,
        transformation_functions=list(transformations),
    )
    mock_project.get_feature_store.return_value.get_feature_view.return_value = view
    return view


def _serve_batch_query(monkeypatch, view, query):
    """Replace the engine's I/O; `monkeypatch.setattr` refuses a name the engine lacks."""
    fv_engine = view._feature_view_engine
    monkeypatch.setattr(
        fv_engine, "_check_feature_group_accessibility", lambda *args: None
    )
    monkeypatch.setattr(fv_engine, "_get_batch_query", lambda *args, **kw: query)


# The `--start-time` the limit tests pass, 2026-03-02, in epoch milliseconds.
START_MS = 1772409600000


@pytest.mark.parametrize(
    ("explicit", "existing_limit", "expected", "returned"),
    [(2, None, 2, 2), (None, None, 100, 100), (5, 1, 1, 1), (0, None, 1, 0)],
)
def test_feature_view_query_limit_reaches_reader(
    mock_project, monkeypatch, tmp_path, explicit, existing_limit, expected, returned
):
    """Use the SDK query builder, Python engine and MDT graph. Fake the transport."""
    reader = use_python_engine(monkeypatch)
    monkeypatch.setattr(reader, "_is_flyingduck_query_supported", lambda *args: True)
    api = Mock(_project_id=7)
    monkeypatch.setattr(client, "_get_instance", lambda: api)
    root = FeatureGroup("events", 1, 1, id=7, features=[Feature("id", type="int")])
    other = FeatureGroup("scores", 1, 1, id=8, features=[Feature("score", type="int")])
    query = Query(root, root.columns, "store", 1, limit=existing_limit)
    query.join(Query(other, other.columns, "store", 1), on=["id"], prefix="right_")
    query.lookback = Lookback.from_user_input(
        {"key": "PARTITION_KEY", "start": "2026-03-01"}
    )
    planned = []

    def build(method, path, *, headers, query_params, data):
        assert method == "PUT"
        assert query_params["hqs"]
        payload = json.loads(data)
        planned.append(payload)
        return {
            "query": "bounded fixture",
            "hqsPayload": str(payload["limit"]),
            "onDemandFeatureGroups": [],
            "hudiCachedFeatureGroups": [],
        }

    api._send_request.side_effect = build
    flight = Mock()
    monkeypatch.setattr(arrow_flight_client, "_get_instance", lambda: flight)
    flight._read_query.side_effect = lambda plan, config, kind: pd.DataFrame(
        {"right_score": range(int(plan.hqs_payload))}
    )

    @udf(int, mode="python")
    def increment(right_score):
        return right_score + 1

    tf = TransformationFunction(
        featurestore_id=1,
        hopsworks_udf=increment,
        transformation_type=TransformationType.MODEL_DEPENDENT,
    )
    fv = _batch_view(mock_project, query, [tf])
    batch_query = Mock(return_value=query)
    monkeypatch.setattr(
        fv._feature_view_engine._feature_view_api, "_get_batch_query", batch_query
    )
    args = [
        "fv",
        "read",
        "events_fv",
        "--version",
        "1",
        "--start-time",
        "2026-03-02",
        "--end-time",
        "2026-03-03",
        "--json",
    ]
    if explicit is None:
        rows = json.loads(run(*args))
    else:
        dest = tmp_path / "sample.json"
        run(*args, "--n", str(explicit), "--output", str(dest))
        rows = json.loads(dest.read_text())
    assert len(planned) == 1
    assert planned[0]["limit"] == expected
    assert len(planned[0]["joins"]) == 1
    assert planned[0]["lookback"] == query.lookback.to_dict()
    call = batch_query.call_args
    assert call.args[:4] == ("events_fv", 1, START_MS, START_MS + 86_400_000)
    # A new feature view is initialized like `get_batch_data` does, without a training dataset version.
    assert call.kwargs["training_dataset_version"] is None
    assert not any(
        call.kwargs[k]
        for k in (
            "with_label",
            "primary_keys",
            "event_time",
            "inference_helper_columns",
        )
    )
    assert [row[tf.output_column_names[0]] for row in rows] == list(
        range(1, returned + 1)
    )


def _read_rows(path) -> list[dict]:
    """The rows an export wrote to `path`, read by its extension, with JSON decimals kept exact."""
    if path.suffix == ".parquet":
        return pd.read_parquet(path).to_dict("records")
    if path.suffix == ".csv":
        return pd.read_csv(path, dtype=str).to_dict("records")
    text = path.read_text()
    if path.suffix == ".jsonl":
        return [json.loads(line, parse_float=Decimal) for line in text.splitlines()]
    return json.loads(text, parse_float=Decimal)


@pytest.mark.parametrize("ext", ["json", "jsonl", "csv", "parquet"])
@pytest.mark.parametrize("source", ["fv", "td"])
def test_full_frame_export_preserves_rows_and_values(
    mock_project, tmp_path, ext, source
):
    times = pd.to_datetime(["2026-03-01 01:02:03.123111", "2026-03-01 01:02:03.123999"])
    amounts = [Decimal("9007199254740993.01"), Decimal("9007199254740993.02")]
    scores = [1.1e-11, 4e-11]
    df = pd.DataFrame(
        {
            "amount": amounts,
            "score": scores,
            "ts": times.astype("datetime64[us]"),
            "ns": times.astype("datetime64[ns]"),
        }
    )
    df = pd.concat([df] * 51, ignore_index=True)
    view = mock_project.get_feature_store.return_value.get_feature_view.return_value
    view.get_batch_data.return_value = df
    view.get_training_data.return_value = (
        df,
        pd.DataFrame({"target": [True] * len(df)}),
    )
    dest = tmp_path / f"rows.{ext}"
    args = (
        ["fv", "read", "events", "--version", "1"]
        if source == "fv"
        else ["td", "read", "events", "1", "--td-version", "1"]
    )
    run(*args, "--output", str(dest))
    data = _read_rows(dest)
    assert len(data) == 102
    assert [Decimal(str(r["amount"])) for r in data[:2]] == amounts
    assert [float(r["score"]) for r in data[:2]] == scores
    assert [r["ts"] for r in data[:2]] == [r["ns"] for r in data[:2]]
    assert data[0]["ts"] != data[1]["ts"]
    if source == "td":
        assert str(data[0]["target"]).lower() == "true"


@pytest.mark.parametrize("ext", ["json", "jsonl", "csv", "parquet"])
def test_failed_export_preserves_previous_file(tmp_path, monkeypatch, ext):
    destination = tmp_path / f"previous.{ext}"
    destination.write_bytes(b"previous bytes")
    frame = pd.DataFrame({"score": [10]})

    def fail_after_write(staged, *args, **kwargs):
        staged.write_bytes(b"partial output")
        raise OSError("interrupted")

    if ext in ("json", "jsonl"):
        monkeypatch.setattr(
            output,
            "_write_frame_json",
            lambda frame, path, **kw: fail_after_write(path),
        )
    else:
        monkeypatch.setattr(frame, f"to_{ext}", fail_after_write)

    with pytest.raises(click.ClickException, match="interrupted"):
        output.write_dataframe(frame, str(destination))
    assert destination.read_bytes() == b"previous bytes"
    assert list(tmp_path.iterdir()) == [destination]


@pytest.mark.parametrize("split", ["train", "validation", "test"])
def test_three_way_split_reads_corresponding_labels(mock_project, split):
    fv = mock_project.get_feature_store.return_value.get_feature_view.return_value
    fv.get_train_test_split.side_effect = ValueError(
        "Use feature_view.get_train_validation_test_split"
    )
    features = [pd.DataFrame({"feature": [index]}) for index in range(3)]
    labels = [pd.DataFrame({"target": [index]}) for index in range(3)]
    fv.get_train_validation_test_split.return_value = (*features, *labels)
    index = ("train", "validation", "test").index(split)
    rows = json.loads(
        run("td", "read", "view", "1", "--td-version", "1", "--split", split, "--json")
    )
    assert rows == [{"feature": index, "target": index}]


@pytest.mark.parametrize(("split", "index"), [("train", 0), ("test", 1)])
def test_two_way_split_reads_corresponding_labels(mock_project, split, index):
    fv = mock_project.get_feature_store.return_value.get_feature_view.return_value
    features = [pd.DataFrame({"feature": [i]}) for i in range(2)]
    labels = [pd.DataFrame({"target": [i]}) for i in range(2)]
    fv.get_train_test_split.return_value = (*features, *labels)
    rows = json.loads(
        run("td", "read", "view", "1", "--td-version", "1", "--split", split, "--json")
    )
    assert rows == [{"feature": index, "target": index}]


def test_three_way_split_creation(mock_project):
    fv = mock_project.get_feature_store.return_value.get_feature_view.return_value
    fv.create_train_validation_test_split.return_value = (3, None)
    result = json.loads(
        run(
            "td",
            "compute",
            "view",
            "1",
            "--split",
            "train:0.6,validation:0.25,test:0.15",
            "--json",
        )
    )
    fv.create_train_validation_test_split.assert_called_once_with(
        validation_size=0.25, test_size=0.15, description="", data_format="parquet"
    )
    assert result["splits"] == {"train": 0.6, "validation": 0.25, "test": 0.15}


def test_key_schema_preserves_joined_text_and_numeric_keys(mock_project):
    view = mock_project.get_feature_store.return_value.get_feature_view.return_value
    first = Mock(id=8)
    second = Mock(id=9)
    first.get_feature.return_value = Feature("id", type="bigint")
    second.get_feature.return_value = Feature("id", type="string")
    view.query.featuregroups = [first, second]
    view.serving_keys = [
        ServingKey("id", 0, feature_group=Mock(id=8)),
        ServingKey("id", 1, prefix="card_", feature_group=Mock(id=9)),
    ]
    view.get_feature_vector.return_value = [17]
    result = json.loads(
        run(
            "fv", "get", "view", "--entry", "id=9007199254740993,card_id=0007", "--json"
        )
    )
    assert result["entry"] == {"id": 9007199254740993, "card_id": "0007"}
    view.get_feature_vector.assert_called_once_with(
        serving_keys=result["entry"], return_type="list"
    )


@pytest.mark.parametrize("source", ["fv", "td"])
def test_console_preserves_bigint_next_to_double(mock_project, monkeypatch, source):
    ids = [2**53, 2**53 + 1]
    frame = pd.DataFrame({"customer_id": ids, "score": [0.25, 0.75]})
    view = mock_project.get_feature_store.return_value.get_feature_view.return_value
    view.get_training_data.return_value = (frame, None)
    monkeypatch.setattr(fv_command, "_read_bounded_batch", lambda *args: frame)
    args = (
        ["fv", "read", "v"]
        if source == "fv"
        else ["td", "read", "v", "1", "--td-version", "1"]
    )
    assert [int(line.split()[0]) for line in run(*args).splitlines()[2:]] == ids


def test_frame_json_with_nonfinite_missing_and_array_values(capsys, monkeypatch):
    frame = pd.DataFrame(
        {
            "score": [np.inf, np.nan],
            "time": [pd.NaT, pd.NaT],
            "v": [np.array([1.0, np.nan]), None],
        }
    )
    monkeypatch.setattr(output, "JSON_MODE", True)
    output.print_frame(frame)
    assert json.loads(capsys.readouterr().out, parse_constant=pytest.fail) == [
        {"score": None, "time": None, "v": [1.0, None]},
        {"score": None, "time": None, "v": None},
    ]


def test_json_binding_preserves_commas_spaces_and_exact_decimals(mock_project):
    fv = mock_project.get_feature_store.return_value.get_feature_view.return_value
    fg = Mock(id=8)
    fg.get_feature.side_effect = lambda name: Feature(
        name, type={"amount": "decimal(18,2)", "customer": "string"}[name]
    )
    fv.query.featuregroups = [fg]
    fv.serving_keys = [
        ServingKey(name, 0, feature_group=fg) for name in ("amount", "customer")
    ]
    fv.get_feature_vector.return_value = [17]
    raw = '{"amount":9007199254740993.01,"customer":" 0007,9 "}'
    result = json.loads(run("fv", "get", "view", "--entry", raw, "--json"))
    assert result["entry"] == {"amount": "9007199254740993.01", "customer": " 0007,9 "}


def test_split_materialization_progress_keeps_json_parseable(mock_project, monkeypatch):
    fv = mock_project.get_feature_store.return_value.get_feature_view.return_value
    python_engine = Engine()
    job = Mock(href="https://cluster.example/hopsworks-api/api/project/7/jobs/td")
    monkeypatch.setattr(FeatureViewApi, "_compute_training_dataset", lambda *args: job)
    monkeypatch.setattr(engine, "_get_type", lambda: "python")
    monkeypatch.setattr(client, "_get_instance", lambda: Mock(_project_id=7))
    monkeypatch.setattr(arrow_flight_client, "_is_query_supported", lambda *args: False)
    training_dataset = Mock(version=1, splits=["train", "test"], data_source=None)
    fv.featurestore_id = 1

    def create(**kwargs):
        python_engine._write_training_dataset(
            training_dataset, Mock(), {}, "overwrite", feature_view_obj=fv
        )
        return training_dataset.version, job

    fv.create_train_test_split.side_effect = create
    result = CliRunner().invoke(
        cli, ["--json", "td", "compute", "view", "1", "--split", "test:0.2"]
    )
    assert result.exit_code == 0, (result.exception, result.output)
    assert json.loads(result.stdout)["td_version"] == 1
    assert "Training dataset job started" in result.stderr


def test_nested_temporal_arrays_match_scalar_units(tmp_path, capsys, monkeypatch):
    moment = pd.Timestamp("2026-03-01 01:02:03.123456789")
    elapsed = pd.Timedelta("123456789ns")
    table = pa.table(
        {
            "time": pa.array([moment], type=pa.timestamp("ns")),
            "times": pa.array([[moment, None]], type=pa.list_(pa.timestamp("ns"))),
            "delta": pa.array([elapsed], type=pa.duration("ns")),
            "deltas": pa.array([[elapsed, None]], type=pa.list_(pa.duration("ns"))),
        }
    )
    frame = table.to_pandas()
    monkeypatch.setattr(output, "JSON_MODE", True)
    output.print_frame(frame)
    destination = tmp_path / "nested.jsonl"
    output.write_dataframe(frame, str(destination))
    for raw in (capsys.readouterr().out, destination.read_text()):
        record = json.loads(raw, parse_float=Decimal)
        if isinstance(record, list):
            record = record[0]
        assert record["times"] == [record["time"], None]
        assert record["deltas"] == [record["delta"], None]


def test_fv_json_refuses_duplicate_projected_column_names(mock_project, monkeypatch):
    frame = pd.DataFrame([[1, 2]], columns=["id", "id"])
    monkeypatch.setattr(fv_command, "_read_bounded_batch", lambda *args: frame)
    result = CliRunner().invoke(cli, ["--json", "fv", "read", "v", "--version", "1"])
    assert result.exit_code != 0
    assert "unique column names" in result.output
    assert result.stdout == ""


def test_zero_row_parquet_keeps_value_types_from_the_bounded_query(
    mock_project, monkeypatch, tmp_path
):
    use_python_engine(monkeypatch)
    fv = _batch_view(mock_project)
    source = Mock(_limit=None)
    _serve_batch_query(monkeypatch, fv, source)
    monkeypatch.setattr(fv, "get_training_dataset_schema", lambda version: [])
    sample = pa.table(
        {
            "amount": [Decimal("12.34")],
            "tags": [["blue", "green"]],
            "note": ["user event"],
        }
    ).to_pandas()
    source.limit.return_value.read.return_value = sample
    path = tmp_path / "empty.parquet"
    run("fv", "read", "v", "--version", "1", "--n", "0", "--output", str(path))
    source.limit.assert_called_once_with(1)
    exported = pq.read_table(path)
    assert exported.num_rows == 0
    assert exported.schema.equals(
        pa.Table.from_pandas(sample, preserve_index=False).schema
    )


def test_td_negative_preview_size_is_rejected_before_fetching(mock_project):
    result = CliRunner().invoke(
        cli, ["td", "read", "v", "1", "--td-version", "1", "--n", "-1"]
    )
    assert result.exit_code == 2
    assert "--n" in result.output
    mock_project.get_feature_store.assert_not_called()


@pytest.mark.parametrize(("limit", "centered"), [(0, []), (1, [-10.0])])
def test_bounded_batch_preserves_batch_dependent_features(
    mock_project, monkeypatch, limit, centered
):
    @udf(float, mode="pandas")
    def center(value):
        return value - value.iloc[1]

    transformation = TransformationFunction(
        featurestore_id=1,
        hopsworks_udf=center,
        transformation_type=TransformationType.MODEL_DEPENDENT,
    )
    query = Mock(_limit=None)
    population = pd.DataFrame({"value": [10.0, 20.0, 30.0]})
    query.read.return_value = population
    query.limit.side_effect = lambda n: Mock(read=Mock(return_value=population.head(n)))
    use_python_engine(monkeypatch)
    fv = _batch_view(mock_project, transformations=[transformation])
    _serve_batch_query(monkeypatch, fv, query)
    rows = json.loads(
        run("fv", "read", "v", "--version", "1", "--n", str(limit), "--json")
    )
    query.limit.assert_not_called()
    assert [row[transformation.output_column_names[0]] for row in rows] == centered


@pytest.mark.parametrize("size", [0, 1, 2])
@pytest.mark.parametrize("entirely_empty", [True, False])
def test_sparse_parquet_preserves_declared_types(
    mock_project, monkeypatch, tmp_path, size, entirely_empty
):
    use_python_engine(monkeypatch)
    view = _batch_view(mock_project)
    source = Mock(_limit=None)
    _serve_batch_query(monkeypatch, view, source)
    schema = pa.schema(
        [
            ("price", pa.decimal128(18, 2)),
            ("tags", pa.list_(pa.string())),
            ("note", pa.string()),
            ("age", pa.int32()),
        ]
    )
    sample = pa.Table.from_pylist(
        []
        if entirely_empty
        else [
            dict.fromkeys(schema.names),
            {"price": Decimal("12.34"), "tags": ["blue"], "note": "active", "age": 17},
        ],
        schema=schema,
    )
    source.limit.return_value.read.return_value = sample.slice(
        0, max(size, 1)
    ).to_pandas()
    declared = [
        Feature(name, type=kind)
        for name, kind in zip(
            schema.names,
            ["decimal(18,2)", "array<string>", "string", "int"],
            strict=True,
        )
    ]
    monkeypatch.setattr(view, "get_training_dataset_schema", lambda version: declared)
    path = tmp_path / "sparse.parquet"
    run("fv", "read", "v", "--version", "1", "--n", str(size), "--output", str(path))
    data = pq.read_table(path)
    assert data.equals(sample.slice(0, size))


def test_td_parquet_uses_the_one_hot_schema_for_the_requested_version(
    mock_project, monkeypatch, tmp_path
):
    from hsfs.builtin_transformations import one_hot_encoder
    from hsfs.core.feature_descriptive_statistics import FeatureDescriptiveStatistics
    from hsfs.training_dataset_feature import TrainingDatasetFeature

    use_python_engine(monkeypatch)
    group = FeatureGroup(
        "events",
        1,
        1,
        id=7,
        featurestore_name="demo_featurestore",
        features=[Feature("city", type="string")],
    )
    view = _batch_view(
        mock_project,
        Query(group, group.columns, "demo_featurestore", 1),
        [one_hot_encoder("city")],
    )
    view.schema = [TrainingDatasetFeature("city", type="string", index=0)]
    cities = {1: ["Lund", "Oslo"], 2: ["Lund", "Oslo", "Umeå"]}

    metadata_versions = []
    statistics_versions = []

    def metadata(feature_view, version):
        metadata_versions.append(version)
        return Mock(
            version=version,
            splits=[],
            data_format="parquet",
            training_dataset_type="HOPSFS_TRAINING_DATASET",
            missing_mandatory_tags=[],
        )

    def statistics(feature_view, *, before_transformation, training_dataset_version):
        statistics_versions.append(training_dataset_version)
        return Mock(
            feature_descriptive_statistics=[
                FeatureDescriptiveStatistics(
                    feature_name="city",
                    extended_statistics={
                        "unique_values": cities[training_dataset_version]
                    },
                )
            ]
        )

    def read_materialized(dataset, *args, **kwargs):
        # A sparse materialized batch provides column names but no values to infer their types from.
        return pd.DataFrame(
            {
                f"one_hot_encoder_city_{i}": [None]
                for i in range(len(cities[dataset.version]))
            }
        )

    monkeypatch.setattr(
        view._feature_view_engine, "_get_training_dataset_metadata", metadata
    )
    monkeypatch.setattr(view._statistics_engine, "_get", statistics)
    monkeypatch.setattr(
        view._feature_view_engine, "_read_from_storage_connector", read_materialized
    )
    path = tmp_path / "training.parquet"
    for version in (1, 2):
        run(
            "td",
            "read",
            "events_fv",
            "1",
            "--td-version",
            str(version),
            "--output",
            str(path),
        )
        names = [f"one_hot_encoder_city_{i}" for i in range(len(cities[version]))]
        expected = pa.table({name: pa.array([None], type=pa.bool_()) for name in names})
        assert pq.read_table(path).equals(expected)

    assert metadata_versions == [1, 2]
    assert statistics_versions == [1, 2]


@pytest.mark.parametrize("source", ["fv", "td"])
@pytest.mark.parametrize("extension", ["csv", "json", "jsonl", "parquet"])
def test_exports_support_storage_urls(mock_project, tmp_path, source, extension):
    fs = fsspec.filesystem("memory")
    view = mock_project.get_feature_store.return_value.get_feature_view.return_value
    df = pd.DataFrame({"id": [17]})
    view.get_batch_data.return_value = df
    view.get_training_data.return_value = (df, None)
    url = f"memory://{tmp_path.name}/rows.{extension}"
    args = (
        ["fv", "read", "v", "--version", "1"]
        if source == "fv"
        else ["td", "read", "v", "1", "--td-version", "1"]
    )
    run(*args, "--output", url)
    with fs.open(url, "rb") as stream:
        if extension == "parquet":
            assert pd.read_parquet(stream)["id"].tolist() == [17]
        elif extension == "csv":
            assert pd.read_csv(stream)["id"].tolist() == [17]
        else:
            assert json.load(stream) == (
                {"id": 17} if extension == "jsonl" else [{"id": 17}]
            )


def test_integral_epoch_tokens_and_fractional_milliseconds(tmp_path):
    moments = pd.to_datetime(
        [1700000000000000000, -1000000, -1000050, -50, 1700000000000000050], unit="ns"
    )
    df = pd.DataFrame({"t": moments})
    path = tmp_path / "time.json"
    with localcontext() as context:
        context.prec = 6
        output.write_dataframe(df, str(path))
    values = [row["t"] for row in json.loads(path.read_text(), parse_float=Decimal)]
    assert values == [
        1700000000000,
        -1,
        Decimal("-1.00005"),
        Decimal("-0.00005"),
        Decimal("1700000000000.00005"),
    ]
    assert [type(value) for value in values] == [int, int, Decimal, Decimal, Decimal]


def test_storage_url_keeps_previous_file_on_encoding_failure(monkeypatch, tmp_path):
    url = f"memory://{tmp_path.name}/rows.csv"
    fs = fsspec.filesystem("memory")
    fs.pipe(url, b"id\n7\n")
    frame = pd.DataFrame({"id": [3]})

    def fail(stream, **kwargs):
        stream.write("partial")
        raise ValueError("fixture encoding error")

    monkeypatch.setattr(frame, "to_csv", fail)
    with pytest.raises(click.ClickException, match="fixture encoding error"):
        output.write_dataframe(frame, url)
    assert fs.cat(url) == b"id\n7\n"


def test_optional_serving_key_preserves_its_declared_type(mock_project):
    view = mock_project.get_feature_store.return_value.get_feature_view.return_value
    group = Mock(id=8)
    group.get_feature.side_effect = lambda name: Feature(
        name, type="bigint" if name == "id" else "string"
    )
    view.query.featuregroups = [group]
    view.serving_keys = [
        ServingKey("id", 1, feature_group=group, required=False, join_on="store_id"),
        ServingKey("region", 0, feature_group=group),
    ]
    view.get_feature_vector.return_value = [17]
    result = json.loads(
        run("fv", "get", "view", "--entry", " store_id = 7 , region = eu , ", "--json")
    )
    assert result["entry"] == {"store_id": 7, "region": "eu"}


def test_split_shorthand_accepts_final_comma():
    assert _parse_splits("train:0.8,test:0.2, ") == {"train": 0.8, "test": 0.2}


@pytest.mark.parametrize("extension", ["json", "jsonl"])
@pytest.mark.parametrize("with_event_time", [False, True])
def test_bulk_float_json_preserves_precision_and_boundaries(
    tmp_path, extension, with_event_time
):
    count = 8200
    values = [np.nextafter(1.0, 2.0), float("inf"), -0.0, None]
    df = pd.DataFrame(
        {
            "id": np.arange(count, dtype=np.int64) + 2**53,
            "score": values * (count // 4),
            "name": ["x"] * count,
        }
    )
    times = [-1, 0, None, 1772409600000] * (count // 4)
    if with_event_time:
        df["event_time"] = pd.to_datetime(times, unit="ms", utc=True)
    path = tmp_path / f"numeric.{extension}"
    output.write_dataframe(df, str(path))
    text = path.read_text()
    rows = (
        json.loads(text, parse_constant=pytest.fail)
        if extension == "json"
        else [
            json.loads(line, parse_constant=pytest.fail) for line in text.splitlines()
        ]
    )
    assert len(rows) == count
    assert [r["score"] for r in rows[:4]] == [values[0], None, -0.0, None]
    assert np.signbit(rows[2]["score"])
    assert [r["id"] for r in rows] == list(range(2**53, 2**53 + count))
    if with_event_time:
        assert [r["event_time"] for r in rows] == times
        assert all(
            r["event_time"] is None or type(r["event_time"]) is int for r in rows
        )
