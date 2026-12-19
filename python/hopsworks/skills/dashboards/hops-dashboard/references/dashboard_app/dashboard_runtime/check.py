"""Check a dashboard's files, and with --live run every panel and dropdown on Hopsworks.

    python -m dashboard_runtime.check [DIR] [--live]

DIR is the dashboard directory (default: the parent of app/). Prints one line per problem, empty panel
or failed panel, and exits 1 when any panel failed or a file has a problem. An empty panel is reported
and does not fail the check: a filter or a young table can make one legitimately empty.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from . import content, data


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m dashboard_runtime.check")
    parser.add_argument("dir", nargs="?", default=str(Path(__file__).resolve().parents[2]))
    parser.add_argument("--live", action="store_true", help="run every panel and dropdown on Hopsworks")
    args = parser.parse_args(argv)
    dashboard = content.load(args.dir)
    for problem in dashboard.problems:
        print(f"problem: {problem}")
    if dashboard.problems:
        return 1
    panels = sum(len(p.panels) for p in dashboard.pages.values())
    print(f"ok: {len(dashboard.pages)} pages, {panels} panels, {len(dashboard.metrics)} metrics")
    if not args.live:
        return 0
    from . import engines

    runner = data.Runner(dashboard, *engines.readers(dashboard))
    failed = 0
    for page in dashboard.ordered_pages():
        for name, flt in page.filters.items():
            if flt["tag"] != "Dropdown":
                continue
            try:
                options = runner.options(page, name)
                print(f"{page.name}/{name}: {len(options)} options" if options else f"empty: {page.name}/{name} offers no value")
            except Exception as exc:  # noqa: BLE001 - every failure is reported, then the check fails
                failed += 1
                print(f"failed: {page.name}/{name}: {exc}")
        filters = runner.resolve(page, {})
        for panel_id in page.panels:
            try:
                result = runner.panel(page, panel_id, filters)
            except Exception as exc:  # noqa: BLE001
                failed += 1
                print(f"failed: {page.name}/{panel_id}: {exc}")
                continue
            rows = len(result.get("rows") or []) or (1 if result.get("value") is not None else 0)
            print(f"{page.name}/{panel_id}: {rows} rows" if rows else f"empty: {page.name}/{panel_id} has no rows")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
