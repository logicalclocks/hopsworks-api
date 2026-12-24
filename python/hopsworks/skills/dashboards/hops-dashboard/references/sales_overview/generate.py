"""Generated order lines of Pipeworks Supply, a fictional plumbing-supply wholesaler: the data of the sales overview blueprint.

Writes one offline Delta feature group per dashboard system, `<slug>_order_lines` version 1 (`feature_group_name`),
with two years of order lines up to the last midnight (UTC): about 60,000 orders from 8,000 accounts in three
segments (Trade, Retail, Institutional) and five regions, over five product categories. Orders peak in spring
and summer and dip in December; Trade buys most; the Midwest and Northeast grow while the South shrinks, so
the dashboard's change-by-region panel has rises and falls to show.

The group's description says which system generated it (`owned`). When a group of that name exists and does
not say this system generated it, the generator stops with an error and writes nothing.
The generator is seeded, so a rerun for the same system with the same --end writes the same rows (an upsert on the key).

With --content it writes the blueprint's dashboard files into a directory instead, their query reading the
system's group, and touches no data.

    python generate.py --system <slug> [--end YYYY-MM-DD] [--days 730] [--scale 1.0]
    python generate.py --system <slug> --content <dir>
"""

from __future__ import annotations

import argparse
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd


# The group the blueprint's files read; write_content puts the system's group in its place.
TEMPLATE_NAME = "pipeworks_order_lines"
CONTENT = ("partials", "metrics", "components", "queries", "pages", "connection.yaml", "theme.yaml")
# A factory system's slug (hopsworks.cli.factory_spec.SLUG), so two slugs never share a group name.
SLUG = re.compile(r"[a-z][a-z0-9-]*")
# Hopsworks' longest feature group name.
MAX_NAME = 63
SEED = 20261218
ACCOUNTS = 8000
ORDERS_PER_DAY = 97
REGIONS = {
    # weight, yearly growth
    "Midwest": (0.27, 0.12),
    "Northeast": (0.24, 0.08),
    "South": (0.22, -0.10),
    "West": (0.17, -0.02),
    "International": (0.10, -0.04),
}
SEGMENTS = {"Trade": 0.62, "Retail": 0.24, "Institutional": 0.14}
PRODUCTS = {
    "Pipes & Fittings": {"Copper Pipe": 42.0, "PEX Tubing": 31.0, "Elbow Fitting": 6.5, "Flange Kit": 58.0},
    "Valves": {"Check Valve": 74.0, "Ball Valve": 39.0, "Gate Valve": 61.0},
    "Fixtures": {"Kitchen Faucet": 189.0, "Shower Valve": 142.0, "Toilet Kit": 215.0},
    "Water Heaters": {"Tank Heater": 920.0, "Tankless Heater": 1340.0},
    "Tools": {"Pipe Wrench": 48.0, "Drain Snake": 86.0, "Press Tool": 610.0},
}
CATEGORY_WEIGHTS = {"Pipes & Fittings": 0.46, "Valves": 0.24, "Fixtures": 0.15, "Water Heaters": 0.02, "Tools": 0.13}
# Within a category, cheaper products sell more often: weights fall with the square root of the price.
PRODUCT_WEIGHTS = {
    c: (lambda w: list(w / w.sum()))(np.array([price**-0.5 for price in items.values()]))
    for c, items in PRODUCTS.items()
}
FEATURES = {
    "order_id": "The order.",
    "line_number": "The line of the order, from 1.",
    "order_date": "When the order was placed, UTC.",
    "account_id": "The ordering account.",
    "segment": "The account's segment: Trade, Retail or Institutional.",
    "region": "The account's region.",
    "category": "The product's category.",
    "product": "The product.",
    "quantity": "Units ordered.",
    "net_amount": "The line's revenue after discounts, in USD.",
}


def order_lines(end: date, days: int, scale: float = 1.0) -> pd.DataFrame:
    """Every order line of the `days` days before `end`, as a frame of the feature group's columns."""
    rng = np.random.default_rng(SEED)
    regions = list(REGIONS)
    segments = list(SEGMENTS)
    account_region = rng.choice(len(regions), ACCOUNTS, p=[w for w, _ in REGIONS.values()])
    account_segment = rng.choice(len(segments), ACCOUNTS, p=list(SEGMENTS.values()))
    start = end - timedelta(days=days)
    frames = []
    order_id = 0
    for offset in range(days):
        day = start + timedelta(days=offset)
        years = offset / 365.0
        season = 1.0 + 0.28 * np.sin(2 * np.pi * (day.timetuple().tm_yday - 80) / 365.0)
        if day.month == 12:
            season *= 0.75
        weekday = 0.35 if day.weekday() >= 5 else 1.0
        orders = rng.poisson(ORDERS_PER_DAY * scale * season * weekday)
        if orders == 0:
            continue
        # Regions grow or shrink by drawing their accounts' orders more or less often.
        growth = np.array([(1 + g) ** years for _, g in REGIONS.values()])
        weights = growth[account_region] * np.where(account_segment == 0, 1.6, 1.0)
        accounts = rng.choice(ACCOUNTS, orders, p=weights / weights.sum())
        lines = rng.integers(1, 5, orders)
        rows = int(lines.sum())
        ids = np.repeat(np.arange(order_id, order_id + orders), lines)
        numbers = np.concatenate([np.arange(1, n + 1) for n in lines])
        line_accounts = np.repeat(accounts, lines)
        categories = rng.choice(list(CATEGORY_WEIGHTS), rows, p=list(CATEGORY_WEIGHTS.values()))
        products = [rng.choice(list(PRODUCTS[c]), p=PRODUCT_WEIGHTS[c]) for c in categories]
        prices = np.array([PRODUCTS[c][p] for c, p in zip(categories, products, strict=True)])
        trade = account_segment[line_accounts] == 0
        quantity = rng.integers(1, 3, rows) + np.where(trade, rng.integers(0, 3, rows), 0)
        discount = np.where(trade, 0.12, np.where(account_segment[line_accounts] == 2, 0.08, 0.0))
        seconds = rng.integers(7 * 3600, 19 * 3600, orders)
        frames.append(
            pd.DataFrame(
                {
                    "order_id": ids + 1,
                    "line_number": numbers,
                    "order_date": pd.to_datetime(
                        np.repeat([datetime(day.year, day.month, day.day) + timedelta(seconds=int(s)) for s in seconds], lines)
                    ),
                    "account_id": line_accounts + 1,
                    "segment": [segments[i] for i in account_segment[line_accounts]],
                    "region": [regions[i] for i in account_region[line_accounts]],
                    "category": categories,
                    "product": products,
                    "quantity": quantity,
                    "net_amount": np.round(prices * quantity * (1 - discount), 2),
                }
            )
        )
        order_id += orders
    return pd.concat(frames, ignore_index=True)


def history_days(end: date) -> int:
    """Days back to the first of the month two years before `end`: the dashboard's year-on-year comparison never starts on a partial month."""
    return (end - date(end.year - 2, end.month, 1)).days


def feature_group_name(system: str) -> str:
    """The feature group of the system's data, version 1: the slug with underscores for dashes, then `_order_lines`.

    Raises:
        ValueError: For a system that is not a factory slug, or a slug too long for a feature group name.
    """
    if not isinstance(system, str) or not SLUG.fullmatch(system):
        raise ValueError(f"{system!r} is not a system slug: lowercase letters, digits and dashes, starting with a letter")
    name = system.replace("-", "_") + "_order_lines"
    if len(name) > MAX_NAME:
        raise ValueError(f"{name} is longer than the {MAX_NAME} characters of a feature group name")
    return name


def _marker(system: str) -> str:
    return f"generated by the dashboard system {system}."


def description(system: str) -> str:
    """The description the group is created with: its last sentence makes it the system's, for this generator (`owned`) and for the system's teardown."""
    return f"Order lines of Pipeworks Supply, a fictional plumbing-supply wholesaler; {_marker(system)}"


def owned(group_description: str | None, system: str) -> bool:
    """Whether a group's description says the dashboard system `system` generated it."""
    return _marker(system) in (group_description or "")


def write_content(target: Path, system: str) -> None:
    """Copy the blueprint's dashboard files into `target`, reading the system's group wherever they name the template's."""
    here = Path(__file__).resolve().parent
    name = feature_group_name(system)
    for part in CONTENT:
        source = here / part
        files = [source] if source.is_file() else sorted(p for p in source.rglob("*") if p.is_file())
        for path in files:
            copy = Path(target) / path.relative_to(here)
            copy.parent.mkdir(parents=True, exist_ok=True)
            copy.write_text(path.read_text(encoding="utf-8").replace(TEMPLATE_NAME, name), encoding="utf-8")


def main(argv: list[str] | None = None) -> None:
    """Generate the system's data into its group, or with --content write its dashboard files.

    Raises:
        SystemExit: For a slug that cannot name a group, or a group of the system's name that another system or a user made.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--system", required=True, help="the slug of the dashboard system the data is for: it names the group and owns it"
    )
    parser.add_argument("--end", help="the day after the last day of history (UTC, YYYY-MM-DD); by default today")
    parser.add_argument(
        "--days", type=int, help="days of history; by default from the first of the month two years before --end"
    )
    parser.add_argument("--scale", type=float, default=1.0, help="orders per day as a multiple of the default")
    parser.add_argument("--content", metavar="DIR", help="write the dashboard's files for the system into DIR, and no data")
    args = parser.parse_args(argv)
    try:
        name = feature_group_name(args.system)
    except ValueError as exc:
        parser.error(str(exc))
    if args.content:
        write_content(Path(args.content), args.system)
        print(f"wrote the dashboard's files into {args.content}, reading {name}_1", flush=True)
        return

    import hopsworks

    fs = hopsworks.login().get_feature_store()
    fg = fs.get_or_create_feature_group(
        name=name,
        version=1,
        description=description(args.system),
        primary_key=["order_id", "line_number"],
        event_time="order_date",
        online_enabled=False,
        time_travel_format="DELTA",
        statistics_config=False,
    )
    created = fg.id is None
    if not created and not owned(fg.description, args.system):
        raise SystemExit(
            f"{name} version 1 exists and its description does not say {_marker(args.system)!r}: "
            "another system or a user made it, so nothing was written. Build the dashboard under another slug."
        )
    end = date.fromisoformat(args.end) if args.end else datetime.now(timezone.utc).date()
    days = args.days or history_days(end)
    df = order_lines(end, days, args.scale)
    print(f"{name}: {df['order_id'].nunique()} orders, {len(df)} lines up to {end.isoformat()}", flush=True)
    fg.insert(df, write_options={"wait_for_job": True})
    if created:
        for feature, text in FEATURES.items():
            fg.update_feature_description(feature, text)
    print(f"{name}: wrote {len(df)} rows", flush=True)


if __name__ == "__main__":
    main()
