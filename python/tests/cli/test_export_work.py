"""Operation counts and output parity for file exports and materialized split reads."""

import json
from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock

import click
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hopsworks.cli import output
from hopsworks.cli.commands import td
from hsfs.constructor.query import Query
from hsfs.feature import Feature
from hsfs.feature_group import FeatureGroup
from hsfs.feature_view import FeatureView
from hsfs.training_dataset_feature import TrainingDatasetFeature

from tests.cli.helpers import invoke, use_python_engine


@pytest.mark.parametrize(
    ("names", "requested"),
    [
        (("train", "test"), "train"),
        (("train", "test"), "test"),
        (("train", "validation", "test"), "validation"),
        (("train", "validation", "test"), "test"),
    ],
)
def test_td_selected_materialized_split_reads_one_partition(
    monkeypatch, names, requested
):
    use_python_engine(monkeypatch)
    group = FeatureGroup(
        "events",
        1,
        1,
        id=7,
        featurestore_name="demo_featurestore",
        features=[Feature("id", type="int")],
    )
    view = FeatureView(
        "events_fv",
        Query(group, group.columns, "store", 1),
        featurestore_id=1,
        version=1,
        labels=["label"],
    )
    view.schema = [
        TrainingDatasetFeature("id", "int", index=0),
        TrainingDatasetFeature("label", "string", index=1, label=True),
    ]
    dataset = Mock(
        version=2,
        splits=[SimpleNamespace(name=name) for name in names],
        data_format="parquet",
        training_dataset_type="HOPSFS_TRAINING_DATASET",
        location="/dataset",
        missing_mandatory_tags=[],
    )
    metadata = Mock(return_value=dataset)
    engine = view._feature_view_engine
    monkeypatch.setattr(engine, "_get_training_dataset_metadata", metadata)
    opened = []

    def read(_dataset, path, *args):
        opened.append(path)
        return pd.DataFrame({"id": [17], "label": [path.rsplit("/", 1)[-1]]})

    monkeypatch.setattr(engine, "_read_dir_from_storage_connector", read)
    monkeypatch.setattr(td, "_get_fv", lambda *args: view)
    result = invoke(
        "td", "read", "view", "1", "--td-version", "2", "--split", requested, "--json"
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [{"id": 17, "label": requested}]
    assert opened == [f"/dataset/{requested}"]
    metadata.assert_called_once_with(view, 2)


def test_schema_restores_multiple_fields_without_rebuilding_after_each_column(
    monkeypatch, tmp_path
):
    columns = {f"x{i}": [1.0, np.nan] for i in range(64)}
    frame = pd.DataFrame(columns)
    features = [
        SimpleNamespace(name=name, type="bigint" if i % 2 else "double")
        for i, name in enumerate(columns)
    ]
    infer = pa.Schema.from_pandas
    replacements = []

    class TrackedSchema:
        def __init__(self, schema):
            self.schema = schema

        def __getattr__(self, name):
            return getattr(self.schema, name)

        def __iter__(self):
            return iter(self.schema)

        def set(self, index, field):
            replacements.append(index)
            return TrackedSchema(self.schema.set(index, field))

    with monkeypatch.context() as scoped:
        scoped.setattr(
            pa,
            "Schema",
            SimpleNamespace(
                from_pandas=lambda *args, **kw: TrackedSchema(infer(*args, **kw))
            ),
        )
        output._parquet_schema(frame, lambda: features, False)
    assert not replacements, "Each immutable Schema.set copies the full field list"
    path = tmp_path / "wide.parquet"
    output.write_dataframe(frame, str(path), parquet_features=lambda: features)
    table = pq.read_table(path)
    assert table.schema.names == list(columns)
    assert table.schema.types == [
        pa.int64() if i % 2 else pa.float64() for i in range(64)
    ]
    assert all(column.to_pylist() == [1, None] for column in table.columns)
    assert b"pandas" in table.schema.metadata


@pytest.mark.parametrize("kind", ["date", "binary"])
def test_object_dates_and_binary_export_without_generic_scalar_encoding(
    monkeypatch, tmp_path, kind
):
    if kind == "date":
        values = [date(1, 1, 1), None, date(9999, 12, 31)]
        expected = [-62135596800000, None, 253402214400000]
        arrow_type = pa.date32()
    else:
        values = [b'\x00/,"', None, "Ü".encode()]
        expected = ['\x00/,"', None, "Ü"]
        arrow_type = pa.binary()
    frame = pa.table({"value": pa.array(values, type=arrow_type)}).to_pandas()
    scalar = Mock(wraps=output._exact_json)
    monkeypatch.setattr(output, "_exact_json", scalar)
    path = tmp_path / "result.json"
    output.write_dataframe(frame, str(path))
    assert json.loads(path.read_bytes()) == [{"value": value} for value in expected]
    scalar.assert_not_called()


def test_invalid_binary_keeps_previous_json(tmp_path):
    path = tmp_path / "result.json"
    path.write_bytes(b"previous")
    with pytest.raises(click.ClickException):
        output.write_dataframe(pd.DataFrame({"v": [b"ok", b"\xff"]}), str(path))
    assert path.read_bytes() == b"previous"


def test_strings_beside_exact_floats_do_not_write_one_field_records(
    monkeypatch, tmp_path
):
    values = ['a,/\\"\n', None, "å", ""]
    frame = pd.DataFrame(
        {
            "a": values,
            "b": pd.Series(values, dtype="string"),
            "score": [0.1 + 0.2, np.inf, -0.0, 0.5],
        }
    )
    wrapped = []
    encode = pd.DataFrame.to_json

    def track(df, *args, **kwargs):
        if list(df.columns) == ["v"]:
            wrapped.append(len(df))
        return encode(df, *args, **kwargs)

    monkeypatch.setattr(pd.DataFrame, "to_json", track)
    path = tmp_path / "result.jsonl"
    output.write_dataframe(frame, str(path))
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    assert rows == [
        {"a": v, "b": v, "score": score}
        for v, score in zip(values, [0.30000000000000004, None, -0.0, 0.5], strict=True)
    ]
    assert wrapped == []
