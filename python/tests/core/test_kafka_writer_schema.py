"""Kafka writer setup for feature groups with multiple complex fields."""

import json

from hsfs.core import kafka_engine
from hsfs.feature import Feature
from hsfs.feature_group import FeatureGroup


def test_writer_decodes_the_full_feature_group_schema_once(monkeypatch):
    fields = [{"name": "id", "type": ["null", "long"]}]
    fields.extend(
        {"name": f"a{i}", "type": ["null", {"type": "array", "items": "long"}]}
        for i in range(8)
    )
    schema = json.dumps({"type": "record", "name": "test_fg", "fields": fields})
    group = FeatureGroup.__new__(FeatureGroup)
    group._subject = {"schema": schema}
    group._features = [Feature("id", "bigint")] + [
        Feature(f"a{i}", "array<bigint>") for i in range(8)
    ]
    original = json.loads
    reads = []

    def loads(value, *args, **kwargs):
        if value == schema:
            reads.append(value)
        return original(value, *args, **kwargs)

    monkeypatch.setattr(json, "loads", loads)
    complex_writers, writer = kafka_engine._get_writer_function(group)
    row = {"id": 13, **{f"a{i}": [i] for i in range(8)}}
    encoded = kafka_engine._encode_row(complex_writers, writer, row)
    # Nullable long id, then eight nullable byte fields, each wrapping its nullable array.
    assert encoded == bytes([2, 26]) + b"".join(
        bytes([2, 8, 2, 2, i * 2, 0]) for i in range(8)
    )
    assert len(reads) == 1
