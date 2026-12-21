"""Lineage rendering of sections that hold a plain list of artifacts, or no edge at all."""

from __future__ import annotations

import json
from types import SimpleNamespace

from hopsworks.cli import lineage, output


def test_a_list_is_accessible_and_a_missing_edge_is_left_out(capsys, monkeypatch):
    monkeypatch.setattr(output, "JSON_MODE", True)
    lineage.render(
        "model m v1",
        [
            ("upstream", "feature_view", [SimpleNamespace(name="fv", version=2)]),
            ("upstream", "training_dataset", None),
            ("downstream", "deployment", (SimpleNamespace(name="dep"),)),
        ],
    )
    assert json.loads(capsys.readouterr().out) == {
        "entity": "model m v1",
        "links": [
            {
                "direction": "upstream",
                "relationship": "feature_view",
                "artifacts": [{"name": "fv", "version": 2, "status": "accessible"}],
            },
            {
                "direction": "downstream",
                "relationship": "deployment",
                "artifacts": [{"name": "dep", "version": None, "status": "accessible"}],
            },
        ],
    }


def test_the_table_shows_placeholders_for_missing_names_and_versions(capsys):
    lineage.render("model m v1", [("downstream", "deployment", [object()])])
    row = capsys.readouterr().out.splitlines()[2].split()
    assert row == ["downstream", "deployment", "?", "-", "accessible"]


def test_an_absent_accessor_has_no_result():
    assert lineage.fetch(None) is None
