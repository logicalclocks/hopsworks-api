"""`hops search`: a search needs a term or a filter, tag filters need every field, and SDK failures are clean errors."""

from __future__ import annotations

import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli


def test_a_search_without_term_or_filter_is_a_usage_error(mock_project):
    result = CliRunner().invoke(cli, ["search"])
    assert result.exit_code == 2
    assert (
        "Provide a search TERM, or at least one --keyword / --tag filter."
        in result.output
    )
    mock_project.get_search_api.assert_not_called()


@pytest.mark.parametrize("tag", [" :key=value", "name: =value", "name:key= "])
def test_a_tag_filter_with_an_empty_field_is_rejected(mock_project, tag):
    result = CliRunner().invoke(cli, ["search", "--tag", tag])
    assert result.exit_code == 2
    assert "--tag fields must be non-empty" in result.output
    mock_project.get_search_api.assert_not_called()


def test_a_failed_search_is_a_clean_error(mock_project):
    mock_project.get_search_api.return_value._search.side_effect = RuntimeError("503")
    result = CliRunner().invoke(cli, ["search", "churn"])
    assert result.exit_code == 1
    assert "Search failed: 503" in result.output
