"""Tests for the preview ``hops datasource infer-metadata`` hands the SDK: the samples the inference endpoint reads, a cell per feature."""

from __future__ import annotations

import json
import re
from unittest.mock import MagicMock, patch

import pytest
from hopsworks.cli.commands import datasource as ds
from hsfs import feature
from hsfs.core import data_source_api
from hsfs.core.data_source_data import DataSourceData


def _sent_columns(preview: DataSourceData) -> list[dict]:
    """The columns the SDK sends the inference endpoint for the CLI's preview of `preview`."""
    transport = MagicMock(_project_id=1)
    transport._send_request.return_value = {"features": [], "suggestedPrimaryKey": []}
    with patch(
        "hsfs.core.data_source_api.client._get_instance", return_value=transport
    ):
        data_source_api.DataSourceApi()._infer_metadata(
            MagicMock(), ds._inference_preview(preview)
        )
    return json.loads(transport._send_request.call_args.kwargs["data"])["columns"]


@pytest.mark.parametrize(("width", "sample_rows"), [(2, 50), (20, 14), (40, 3)])
def test_inference_keeps_the_samples_visible_in_the_backend_prompt(width, sample_rows):
    names = ["memo", "row_id", *(f"extra_{i}" for i in range(width - 2))]
    # A long multiline cell, an internal nonbreaking space, and an exact-length cell.
    memos = ["\t head\n🧾  " + "x" * 200, "a\N{NO-BREAK SPACE}b", "y" * 120]
    expected = ["head 🧾 " + "x" * 112 + "…", "a\N{NO-BREAK SPACE}b", "y" * 120]
    rows = [
        {
            "values": [
                {"value0": "row_id", "value1": str(i)},
                {"value0": "memo", "value1": memos[i % len(memos)]},
            ]
        }
        for i in range(50)
    ]
    # The backend nests the rows in an object of their own.
    preview = DataSourceData.from_response_json(
        {
            "features": [{"name": name, "type": "string"} for name in names],
            "preview": {"preview": rows},
        }
    )
    columns = _sent_columns(preview)
    assert [c["name"] for c in columns] == names
    assert all(len(column["values"]) == sample_rows for column in columns)
    assert max(map(len, columns[0]["values"])) <= 121

    # DataSourceInferenceController consumes the first samples in row order.
    # It folds ASCII whitespace and clips a cell at 120 UTF-16 code units.
    def prompt_cell(value):
        normalized = re.sub(r"\s+", " ", value, flags=re.ASCII).strip()
        encoded = normalized.encode("utf-16-le")
        if len(encoded) <= 240:
            return normalized
        return encoded[:240].decode("utf-16-le") + "…"

    assert [prompt_cell(v) for v in columns[0]["values"]] == [
        expected[i % len(expected)] for i in range(sample_rows)
    ]
    assert columns[1]["values"] == [str(i) for i in range(sample_rows)]
    for column in columns[2:]:
        assert column["values"] == [None] * sample_rows


def test_inference_stops_normalizing_after_a_complete_sample(monkeypatch):
    whitespace = MagicMock(wraps=ds._INFERENCE_WHITESPACE)
    monkeypatch.setattr(ds, "_INFERENCE_WHITESPACE", whitespace)
    value = "word   " * 50_000
    assert ds._inference_value(value) == ("word " * 24) + "…"
    assert all(len(call.args[1]) < len(value) for call in whitespace.sub.call_args_list)


@pytest.mark.parametrize(
    "value",
    [
        " " * 4096 + "🧾" * 122,
        "a" * 119 + "\n" * 4096 + "b",
        "a" * 120 + "\r\n" * 2048,
        "\x00" * 4096 + " head " + "\x1c" * 1000 + " tail ",
        "a" * 119 + " " + "🧾" * 130,
    ],
)
def test_inference_keeps_collapsed_and_trimmed_boundaries(value):
    normalized = re.sub(r"\s+", " ", value, flags=re.ASCII).strip(
        "".join(map(chr, range(33)))
    )
    expected = normalized[:120] + "…" if len(normalized) > 120 else normalized
    assert ds._inference_value(value) == expected


@pytest.mark.parametrize(
    ("names", "sent"),
    [
        (["id", "status"], {"id": ["17", None], "status": ["active", "pending"]}),
        # The one cell of a name two features share is of either.
        (["id", "ID"], {"id": [None, None], "ID": [None, None]}),
        (
            ["id", "ID", "status"],
            {"id": [None, None], "ID": [None, None], "status": ["active", "pending"]},
        ),
    ],
    ids=["by-name", "one-name", "one-name-beside-another"],
)
def test_inference_samples_each_column_from_its_own_cells(names, sent):
    # A document store's row holds only its own document's fields, in its own order.
    preview = DataSourceData(
        features=[feature.Feature(name=name, type="string") for name in names],
        preview=[
            {
                "values": [
                    {"value0": "status", "value1": "active"},
                    {"value0": "id", "value1": "17"},
                ]
            },
            {"values": [{"value0": "status", "value1": "pending"}]},
        ],
    )
    assert {c["name"]: c["values"] for c in _sent_columns(preview)} == sent


def test_inference_samples_columns_of_one_name_only_where_a_row_holds_each():
    preview = DataSourceData(
        features=[
            feature.Feature(name="customer id", type="string"),
            feature.Feature(name="customer_id", type="string"),
        ],
        preview=[
            {
                "values": [
                    {"value0": "customer id", "value1": "A"},
                    {"value0": "customer_id", "value1": "B"},
                ]
            },
            {"values": [{"value0": "customer id", "value1": "C"}]},
            {"values": [{"value0": "customer_id", "value1": "D"}]},
        ],
    )
    assert [c["values"] for c in _sent_columns(preview)] == [
        ["A", None, None],
        ["B", None, None],
    ]
