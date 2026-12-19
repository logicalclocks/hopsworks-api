"""The dashboard's files hold together: every panel names metrics, dimensions, queries, components and filters that exist.

Runs without Hopsworks. `python -m dashboard_runtime.check --live`, from app/, also runs every panel's query.
"""

import sys
from pathlib import Path


APP = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(APP))

from dashboard_runtime import content  # noqa: E402


def test_the_dashboard_files_have_no_problems():
    assert content.load(APP.parent).problems == []
