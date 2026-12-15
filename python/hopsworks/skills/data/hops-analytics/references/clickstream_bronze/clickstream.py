"""Synthetic clickstream bronze tables for a web shop, and the fact tables its metrics read.

One program for the layer's three jobs, picked with --mode:

- backfill: create the feature groups and fill them with the 30 days of history up to the
  last midnight (UTC): 10,000 customers, 1,000 products, 20,000 orders and 1,000,000 clicks.
- clicks: write one hour of clicks, at the history's rate: about 1,400 an hour, more in the
  evening than at night.
- daily: write one day of new customers, products and orders, and the day's updates to them:
  profile changes, price changes, discontinued products and order status changes.

A scheduled run writes the window Hopsworks passes in HOPS_START_TIME and HOPS_END_TIME;
without them, clicks writes the last full hour and daily the last full day.
The rows of a window are drawn from a generator seeded with the window's start, and every key
is derived from the window, so a replayed window rewrites the same rows.

Bronze holds the data as it arrived: about 0.001% of clicks arrive twice (the same click_id
under a new ingest_id, as an at-least-once collector delivers them), an order's lines are a
JSON array in its items column, and a changed customer, product or order is a further row with
a new updated_at beside the earlier ones.

Metrics cannot be defined on that, so each job also keeps three fact tables current, with one
row per key: fct_sessions, fct_product_activity and fct_order_lines. The semantic layer in
dbt/ is defined on them.

Every table is an offline Delta feature group tagged analytics_table, with the layer bronze,
or gold for the fact tables.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd


N_CUSTOMERS = 10_000
N_PRODUCTS = 1_000
N_ORDERS = 20_000
N_CLICKS = 1_000_000
HISTORY_DAYS = 30
DUPLICATE_RATE = 0.00001  # 0.001% of clicks arrive twice
# A day's changes, as Poisson means.
DAILY = {
    "new_customers": 35,
    "customer_updates": 15,
    "new_products": 2,
    "price_changes": 25,
    "discontinued": 1,
    "new_orders": 650,
}
PREFIX = "clickstream_"
TAG = "analytics_table"

COUNTRIES = {
    "SE": ["Stockholm", "Gothenburg", "Malmo", "Uppsala"],
    "DE": ["Berlin", "Munich", "Hamburg", "Cologne"],
    "GB": ["London", "Manchester", "Leeds", "Bristol"],
    "US": ["New York", "Chicago", "Seattle", "Austin"],
    "FR": ["Paris", "Lyon", "Marseille", "Lille"],
    "IE": ["Dublin", "Cork", "Galway", "Limerick"],
}
COUNTRY_WEIGHTS = [0.25, 0.2, 0.2, 0.2, 0.1, 0.05]
CURRENCY = {
    "SE": "SEK",
    "DE": "EUR",
    "GB": "GBP",
    "US": "USD",
    "FR": "EUR",
    "IE": "EUR",
}
FIRST_NAMES = (
    "Alex Anna Ben Clara David Elin Emma Erik Felix Hanna Isak Jonas Julia Karin Leo Lina "
    "Liam Maja Marco Mia Noah Nora Olivia Oscar Paula Sara Sofia Tom Vera William"
).split()
LAST_NAMES = (
    "Andersson Berg Brown Dubois Fischer Garcia Johansson Keane Larsen Martin Meyer Moreau "
    "Murphy Nilsson Novak Olsen Petit Rossi Schmidt Smith Taylor Walsh Weber Wilson"
).split()
EMAIL_DOMAINS = ["gmail.com", "outlook.com", "yahoo.com", "proton.me", "icloud.com"]
SEGMENTS = ["new", "regular", "loyal", "vip"]
CATEGORIES = {
    "shoes": ["Nike", "Adidas", "Puma", "Asics"],
    "apparel": ["Uniqlo", "H&M", "Levi's", "Patagonia"],
    "electronics": ["Sony", "Samsung", "Apple", "Anker"],
    "home": ["IKEA", "Muji", "Bodum", "Philips"],
    "beauty": ["Nivea", "L'Oreal", "Clinique", "Weleda"],
    "sports": ["Wilson", "Garmin", "Decathlon", "Osprey"],
}
PRICE_RANGE = {
    "shoes": (40, 180),
    "apparel": (10, 120),
    "electronics": (20, 900),
    "home": (5, 250),
    "beauty": (4, 60),
    "sports": (15, 400),
}
NOUNS = {
    "shoes": ["Runner", "Sneaker", "Trail Shoe", "Boot"],
    "apparel": ["T-Shirt", "Hoodie", "Jeans", "Jacket"],
    "electronics": ["Headphones", "Charger", "Speaker", "Smartwatch"],
    "home": ["Mug", "Lamp", "Kettle", "Throw"],
    "beauty": ["Moisturizer", "Serum", "Lip Balm", "Cleanser"],
    "sports": ["Racket", "Backpack", "Bottle", "Yoga Mat"],
}
ADJECTIVES = ["Classic", "Pro", "Lite", "Eco", "Ultra", "Urban", "Studio", "Max"]
EVENT_TYPES = [
    "page_view",
    "product_view",
    "search",
    "add_to_cart",
    "remove_from_cart",
    "begin_checkout",
    "purchase",
]
EVENT_WEIGHTS = [0.32, 0.36, 0.1, 0.1, 0.03, 0.05, 0.04]
# The fact tables' count of each event type.
SESSION_EVENTS = {
    "page_view": "page_views",
    "search": "searches",
    "product_view": "product_views",
    "add_to_cart": "add_to_carts",
    "begin_checkout": "checkouts",
    "purchase": "purchases",
}
PRODUCT_EVENTS = {
    "product_view": "views",
    "add_to_cart": "add_to_carts",
    "remove_from_cart": "cart_removals",
}
SEARCH_TERMS = [
    "running shoes",
    "hoodie",
    "headphones",
    "lamp",
    "serum",
    "backpack",
    "gift",
]
REFERRERS = ["direct", "google", "instagram", "newsletter", "tiktok", "affiliate"]
REFERRER_WEIGHTS = [0.3, 0.35, 0.12, 0.1, 0.08, 0.05]
DEVICES = ["mobile", "desktop", "tablet"]
DEVICE_WEIGHTS = [0.62, 0.32, 0.06]
PAYMENTS = ["card", "paypal", "klarna", "apple_pay"]


def _epoch(when: datetime) -> int:
    return int(when.replace(tzinfo=timezone.utc).timestamp())


def _rng(start: datetime, salt: int) -> np.random.Generator:
    """A generator seeded with the window's start, so a replayed window draws the same rows."""
    return np.random.default_rng([_epoch(start), salt])


def _traffic(hour):
    """How busy an hour of the day is against the average hour: 0.2 at 07:00 to 1.8 at 19:00, averaging 1."""
    return 1 + 0.8 * np.sin((hour - 13) / 24 * 2 * np.pi)


def clicks_between(start: datetime, end: datetime) -> int:
    """How many clicks the hours of [start, end) get: the history's rate, shaped as its days are."""
    per_hour = N_CLICKS / (HISTORY_DAYS * 24)
    hours = pd.date_range(start, end, freq="h", inclusive="left")
    return max(1, round(float((per_hour * _traffic(hours.hour.to_numpy())).sum())))


def _times(
    rng: np.random.Generator, start: datetime, end: datetime, n: int
) -> pd.Series:
    """N sorted timestamps in [start, end); over whole days, more of them in the evening, as shop traffic is."""
    seconds = (end - start).total_seconds()
    days = int(seconds // 86400)
    if days < 1:
        offsets = rng.uniform(0, seconds, n)
    else:
        hours = np.arange(24)
        shape = _traffic(hours)
        hour = rng.choice(hours, n, p=shape / shape.sum())
        offsets = (
            rng.integers(0, days, n) * 86400.0 + hour * 3600.0 + rng.uniform(0, 3600, n)
        )
        offsets = np.minimum(offsets, seconds - 1)
    return pd.Series(pd.Timestamp(start) + pd.to_timedelta(np.sort(offsets), unit="s"))


def make_customers(
    rng: np.random.Generator, first_id: int, n: int, signup: pd.Series
) -> pd.DataFrame:
    """N customers with ids from first_id, signed up at the given times."""
    countries = rng.choice(list(COUNTRIES), n, p=COUNTRY_WEIGHTS)
    first = rng.choice(FIRST_NAMES, n)
    last = rng.choice(LAST_NAMES, n)
    ids = np.arange(first_id, first_id + n)
    return pd.DataFrame(
        {
            "customer_id": ids,
            "email": [
                f"{f.lower()}.{s.lower()}{i % 1000}@{d}"
                for f, s, i, d in zip(
                    first, last, ids, rng.choice(EMAIL_DOMAINS, n), strict=True
                )
            ],
            "first_name": first,
            "last_name": last,
            "country": countries,
            "city": [rng.choice(COUNTRIES[c]) for c in countries],
            "segment": rng.choice(SEGMENTS, n, p=[0.4, 0.35, 0.2, 0.05]),
            "marketing_opt_in": rng.random(n) < 0.55,
            "signup_ts": signup.values,
            "updated_at": signup.values,
        }
    )


def make_products(
    rng: np.random.Generator, first_id: int, n: int, created: pd.Series
) -> pd.DataFrame:
    """N active products with ids from first_id, created at the given times."""
    categories = rng.choice(list(CATEGORIES), n)
    low = np.array([PRICE_RANGE[c][0] for c in categories])
    high = np.array([PRICE_RANGE[c][1] for c in categories])
    # Prices skew low within each category's range, and end in .99 or .49.
    price = np.floor(low + (high - low) * rng.beta(1.5, 4, n)) + rng.choice(
        [0.49, 0.99], n
    )
    ids = np.arange(first_id, first_id + n)
    return pd.DataFrame(
        {
            "product_id": ids,
            "sku": [
                f"SKU-{c[:3].upper()}-{i:06d}"
                for c, i in zip(categories, ids, strict=True)
            ],
            "name": [
                f"{rng.choice(ADJECTIVES)} {rng.choice(NOUNS[c])}" for c in categories
            ],
            "category": categories,
            "brand": [rng.choice(CATEGORIES[c]) for c in categories],
            "price": price.round(2),
            "currency": "EUR",
            "is_active": True,
            "created_at": created.values,
            "updated_at": created.values,
        }
    )


def _popularity(rng: np.random.Generator, n: int) -> np.ndarray:
    """Zipf-like weights over n items in random order: a few best sellers, a long tail."""
    weights = 1 / np.arange(1, n + 1) ** 1.1
    rng.shuffle(weights)
    return weights / weights.sum()


def _status(age_days: np.ndarray, rng: np.random.Generator) -> np.ndarray:
    """An order's status from its age: placed, paid, shipped, then delivered, cancelled or returned."""
    status = np.where(
        age_days < 0.1, "placed", np.where(age_days < 1, "paid", "shipped")
    ).astype(object)
    settled = age_days >= 4
    outcome = rng.choice(
        ["delivered", "cancelled", "returned"], len(age_days), p=[0.9, 0.06, 0.04]
    )
    status[settled] = outcome[settled]
    # An order is cancelled before it ships.
    early = (age_days >= 1) & (age_days < 4) & (rng.random(len(age_days)) < 0.03)
    status[early] = "cancelled"
    return status


def make_orders(
    rng: np.random.Generator,
    first_id: int,
    order_ts: pd.Series,
    customers: pd.DataFrame,
    products: pd.DataFrame,
    now: datetime,
) -> pd.DataFrame:
    """Orders with ids from first_id at the given times, by customers signed up before each, of active products."""
    n = len(order_ts)
    order_ts = order_ts.reset_index(drop=True)
    signup = customers["signup_ts"].to_numpy()
    buyer_weights = _popularity(rng, len(customers))
    buyers = rng.choice(len(customers), n, p=buyer_weights)
    # A customer who signed up after the order's time cannot have placed it: pick the earliest.
    too_new = signup[buyers] > order_ts.to_numpy()
    buyers[too_new] = int(np.argmin(signup))
    active = products[products["is_active"]].reset_index(drop=True)
    product_weights = _popularity(rng, len(active))
    lines = rng.choice([1, 1, 1, 2, 2, 3, 4], n)
    items, totals = [], []
    for k in lines:
        picked = active.iloc[
            rng.choice(len(active), k, replace=False, p=product_weights)
        ]
        quantity = rng.choice([1, 1, 1, 2, 3], k)
        line_items = [
            {"product_id": int(p), "quantity": int(q), "unit_price": float(u)}
            for p, q, u in zip(
                picked["product_id"], quantity, picked["price"], strict=True
            )
        ]
        items.append(json.dumps(line_items))
        totals.append(round(float((quantity * picked["price"].to_numpy()).sum()), 2))
    age_days = (pd.Timestamp(now) - order_ts).dt.total_seconds().to_numpy() / 86400
    status = _status(age_days, rng)
    chosen = customers.iloc[buyers].reset_index(drop=True)
    updated = order_ts + pd.to_timedelta(
        np.where(status == "placed", 0, np.minimum(age_days, 6) * 86400 * 0.8), unit="s"
    )
    return pd.DataFrame(
        {
            "order_id": np.arange(first_id, first_id + n),
            "customer_id": chosen["customer_id"].to_numpy(),
            "order_ts": order_ts.values,
            "status": status,
            "items": items,
            "n_items": lines,
            "total_amount": totals,
            "currency": "EUR",
            "payment_method": rng.choice(PAYMENTS, n, p=[0.5, 0.2, 0.2, 0.1]),
            "shipping_country": chosen["country"].to_numpy(),
            "updated_at": updated.values,
        }
    )


def make_clicks(
    rng: np.random.Generator,
    start: datetime,
    end: datetime,
    n: int,
    customers: pd.DataFrame,
    products: pd.DataFrame,
    source: str = "h",
) -> pd.DataFrame:
    """N click events in [start, end), in sessions, about 0.001% of them delivered twice.

    `source` starts every key, so the backfill's keys never meet an hourly run's.
    """
    # Sessions of about eight events each, 60% of them by a logged-in customer.
    n_sessions = max(1, n // 8)
    session_start = _times(rng, start, end, n_sessions)
    session_of = np.sort(rng.integers(0, n_sessions, n))
    logged_in = rng.random(n_sessions) < 0.6
    session_customer = np.where(
        logged_in, rng.choice(customers["customer_id"].to_numpy(), n_sessions), -1
    )
    session_country = rng.choice(list(COUNTRIES), n_sessions, p=COUNTRY_WEIGHTS)
    session_device = rng.choice(DEVICES, n_sessions, p=DEVICE_WEIGHTS)
    session_referrer = rng.choice(REFERRERS, n_sessions, p=REFERRER_WEIGHTS)
    window = _epoch(start)
    # A click lands a few seconds to a minute after the previous one in its session.
    first = np.arange(n) == np.searchsorted(session_of, session_of)
    elapsed = (
        pd.Series(np.where(first, 0.0, rng.exponential(25, n)))
        .groupby(session_of)
        .cumsum()
    )
    # A session that would run past the window starts early enough to end inside it.
    duration = (
        elapsed.groupby(session_of).max().reindex(range(n_sessions), fill_value=0.0)
    )
    latest = pd.Timestamp(end) - pd.to_timedelta(duration.to_numpy() + 1, unit="s")
    session_start = np.minimum(session_start.to_numpy(), latest.to_numpy())
    event_ts = pd.Series(session_start[session_of]) + pd.to_timedelta(
        elapsed.to_numpy(), unit="s"
    )
    event_type = rng.choice(EVENT_TYPES, n, p=EVENT_WEIGHTS)
    active = products[products["is_active"]]["product_id"].to_numpy()
    product = rng.choice(active, n, p=_popularity(rng, len(active)))
    has_product = np.isin(
        event_type, ["product_view", "add_to_cart", "remove_from_cart"]
    )
    terms = rng.choice(SEARCH_TERMS, n)
    page = np.select(
        [
            has_product,
            event_type == "search",
            event_type == "begin_checkout",
            event_type == "purchase",
        ],
        [
            np.char.add("/product/", product.astype(str)),
            np.char.add("/search?q=", np.char.replace(terms.astype(str), " ", "+")),
            "/checkout",
            "/checkout/confirmation",
        ],
        default=rng.choice(["/", "/category/new", "/sale", "/cart"], n),
    )
    customer = session_customer[session_of]
    clicks = pd.DataFrame(
        {
            "ingest_id": [f"{source}{window}-{i:07d}" for i in range(n)],
            "click_id": [f"c{source}{window:x}{i:07x}" for i in range(n)],
            "session_id": [f"s{source}{window:x}{s:06x}" for s in session_of],
            "customer_id": pd.array(
                np.where(customer < 0, None, customer), dtype="Int64"
            ),
            "anonymous_id": [f"a{source}{window:x}{s:06x}" for s in session_of],
            "event_type": event_type,
            "product_id": pd.array(np.where(has_product, product, None), dtype="Int64"),
            "page_url": page,
            "referrer": session_referrer[session_of],
            "device": session_device[session_of],
            "country": session_country[session_of],
            "event_ts": event_ts.values,
        }
    )
    # The collector stamps a click when it lands, up to a few seconds later.
    clicks["ingested_at"] = clicks["event_ts"] + pd.to_timedelta(
        rng.exponential(2, n), unit="s"
    )
    duplicates = clicks.iloc[_duplicates(rng, n)].copy()
    duplicates["ingest_id"] = duplicates["ingest_id"] + "-r"
    duplicates["ingested_at"] = duplicates["ingested_at"] + pd.Timedelta(seconds=30)
    clicks = pd.concat([clicks, duplicates], ignore_index=True)
    clicks["event_date"] = clicks["event_ts"].dt.strftime("%Y-%m-%d")
    return clicks


def as_of(rows: pd.DataFrame, key: str, before: datetime) -> pd.DataFrame:
    """The version of each customer, product or order that was current just before a time, in key order.

    Bronze keeps every version. Versions written later are left out, so a replayed window
    starts from the same rows and draws the same changes.
    """
    known = rows[rows["updated_at"] < pd.Timestamp(before)]
    return (
        known.sort_values([key, "updated_at"])
        .drop_duplicates(key, keep="last")
        .reset_index(drop=True)
    )


def _duplicates(rng: np.random.Generator, n: int) -> np.ndarray:
    """The rows delivered twice: DUPLICATE_RATE of n, drawn so an hour of 1,400 clicks gets one about every three days."""
    expected = n * DUPLICATE_RATE
    count = (
        int(round(expected)) if expected >= 1 else int(rng.binomial(n, DUPLICATE_RATE))
    )
    return rng.choice(n, count, replace=False)


def daily_changes(
    rng: np.random.Generator,
    start: datetime,
    end: datetime,
    customers: pd.DataFrame,
    products: pd.DataFrame,
    orders: pd.DataFrame,
) -> dict[str, pd.DataFrame]:
    """One day's new and changed rows of customers, products and orders.

    The tables are given with every version of their rows, as bronze keeps them.
    """
    customers = as_of(customers, "customer_id", start)
    products = as_of(products, "product_id", start)
    orders = as_of(orders, "order_id", start)

    signups = _times(rng, start, end, int(rng.poisson(DAILY["new_customers"])))
    new_customers = make_customers(
        rng, int(customers["customer_id"].max()) + 1, len(signups), signups
    )

    changed = customers.sample(
        n=min(len(customers), int(rng.poisson(DAILY["customer_updates"]))),
        random_state=rng.integers(1 << 31),
    ).copy()
    moved = rng.random(len(changed)) < 0.5
    changed.loc[moved, "city"] = [
        rng.choice(COUNTRIES[c]) for c in changed.loc[moved, "country"]
    ]
    changed.loc[~moved, "marketing_opt_in"] = ~changed.loc[~moved, "marketing_opt_in"]
    changed["updated_at"] = _times(rng, start, end, len(changed)).values

    created = _times(rng, start, end, int(rng.poisson(DAILY["new_products"])))
    new_products = make_products(
        rng, int(products["product_id"].max()) + 1, len(created), created
    )
    active = products[products["is_active"]]
    repriced = active.sample(
        n=min(len(active), int(rng.poisson(DAILY["price_changes"]))),
        random_state=rng.integers(1 << 31),
    ).copy()
    factor = 1 + rng.choice([-1, 1], len(repriced), p=[0.6, 0.4]) * rng.uniform(
        0.05, 0.2, len(repriced)
    )
    repriced["price"] = (np.floor(repriced["price"] * factor) + 0.99).round(2)
    repriced["updated_at"] = _times(rng, start, end, len(repriced)).values
    kept = active[~active["product_id"].isin(repriced["product_id"])]
    gone = kept.sample(
        n=min(len(kept), int(rng.poisson(DAILY["discontinued"]))),
        random_state=rng.integers(1 << 31),
    ).copy()
    gone["is_active"] = False
    gone["updated_at"] = _times(rng, start, end, len(gone)).values

    catalog = pd.concat(
        [products[~products["product_id"].isin(gone["product_id"])], new_products]
    )
    everyone = pd.concat([customers, new_customers], ignore_index=True)
    new_orders = make_orders(
        rng,
        int(orders["order_id"].max()) + 1,
        _times(rng, start, end, int(rng.poisson(DAILY["new_orders"]))),
        everyone,
        catalog,
        end,
    )

    # Open orders move on as they age, judged at the end of the day.
    open_orders = orders[orders["status"].isin(["placed", "paid", "shipped"])].copy()
    age = (
        pd.Timestamp(end) - open_orders["order_ts"]
    ).dt.total_seconds().to_numpy() / 86400
    moved_on = _status(age, rng)
    progressed = open_orders[moved_on != open_orders["status"].to_numpy()].copy()
    progressed["status"] = moved_on[moved_on != open_orders["status"].to_numpy()]
    progressed["updated_at"] = _times(rng, start, end, len(progressed)).values

    return {
        "customers": pd.concat([new_customers, changed], ignore_index=True),
        "products": pd.concat([new_products, repriced, gone], ignore_index=True),
        "orders": pd.concat([new_orders, progressed], ignore_index=True),
    }


# region Fact tables


def session_facts(clicks: pd.DataFrame) -> pd.DataFrame:
    """One row per browsing session: who, from where, and how many events of each type; a click delivered twice counts once."""
    clicks = clicks.drop_duplicates("click_id").sort_values(["session_id", "event_ts"])
    by_session = clicks.groupby("session_id")
    facts = by_session.agg(
        started_at=("event_ts", "min"),
        ended_at=("event_ts", "max"),
        anonymous_id=("anonymous_id", "first"),
        customer_id=("customer_id", "first"),
        device=("device", "first"),
        country=("country", "first"),
        referrer=("referrer", "first"),
        clicks=("click_id", "size"),
    )
    facts["visitor"] = np.where(facts["customer_id"].isna(), "anonymous", "customer")
    facts["duration_s"] = (
        facts.pop("ended_at") - facts["started_at"]
    ).dt.total_seconds()
    events = pd.crosstab(clicks["session_id"], clicks["event_type"]).reindex(
        columns=EVENT_TYPES, fill_value=0
    )
    for event, column in SESSION_EVENTS.items():
        facts[column] = events[event]
    return facts.reset_index()


def product_facts(clicks: pd.DataFrame, products: pd.DataFrame) -> pd.DataFrame:
    """One row per product and hour with events: how often it was viewed, and put in and taken out of a cart."""
    clicks = clicks.drop_duplicates("click_id")
    clicks = clicks[clicks["product_id"].notna()]
    keys = {
        "product_id": clicks["product_id"].astype("int64"),
        "hour": clicks["event_ts"].dt.floor("h"),
    }
    events = (
        pd.crosstab([keys["product_id"], keys["hour"]], clicks["event_type"])
        .reindex(columns=list(PRODUCT_EVENTS), fill_value=0)
        .rename(columns=PRODUCT_EVENTS)
        .rename_axis(index=["product_id", "hour"], columns=None)
        .reset_index()
    )
    return events.merge(_catalog(products), on="product_id")


def order_line_facts(
    orders: pd.DataFrame, customers: pd.DataFrame, products: pd.DataFrame
) -> pd.DataFrame:
    """One row per product in each order, with the order's status and the customer and product it is reported by."""
    lines = pd.DataFrame(
        [
            (order, number, line["product_id"], line["quantity"], line["unit_price"])
            for order, items in zip(orders["order_id"], orders["items"], strict=True)
            for number, line in enumerate(json.loads(items), 1)
        ],
        columns=["order_id", "line_number", "product_id", "quantity", "unit_price"],
    )
    lines["amount"] = (lines["quantity"] * lines["unit_price"]).round(2)
    order = orders[
        [
            "order_id",
            "customer_id",
            "order_ts",
            "status",
            "payment_method",
            "shipping_country",
        ]
    ]
    customer = customers[["customer_id", "country", "segment"]].rename(
        columns={"country": "customer_country", "segment": "customer_segment"}
    )
    return (
        lines.merge(order, on="order_id")
        .merge(customer, on="customer_id")
        .merge(_catalog(products), on="product_id")
    )


def changed_order_lines(
    current: dict[str, pd.DataFrame], changes: dict[str, pd.DataFrame], end: datetime
) -> pd.DataFrame:
    """The fact rows of the orders a day changed, each order line with the order's new status, by the customers and products as the day ended."""
    customers, products = (
        as_of(pd.concat([current[table], changes[table]]), key, end)
        for table, key in (("customers", "customer_id"), ("products", "product_id"))
    )
    return order_line_facts(changes["orders"], customers, products)


def _catalog(products: pd.DataFrame) -> pd.DataFrame:
    return products[["product_id", "name", "category", "brand"]].rename(
        columns={"name": "product_name"}
    )


# endregion

# region Feature groups

TABLES = {
    "customers": {
        "primary_key": ["customer_id"],
        "event_time": "updated_at",
        "description": "Bronze: shop customers as the CRM exports them; a changed profile arrives as the whole row again with a new updated_at.",
        "features": {
            "customer_id": "The customer's id in the shop.",
            "email": "Email address, as the customer typed it.",
            "first_name": "First name.",
            "last_name": "Last name.",
            "country": "ISO 3166 country code of the customer's address.",
            "city": "City of the customer's address.",
            "segment": "CRM segment: new, regular, loyal or vip.",
            "marketing_opt_in": "Whether the customer accepts marketing email.",
            "signup_ts": "When the customer signed up (UTC).",
            "updated_at": "When the row last changed in the CRM (UTC).",
        },
    },
    "products": {
        "primary_key": ["product_id"],
        "event_time": "updated_at",
        "description": "Bronze: the shop's product catalog; a price change or a discontinued product arrives as the whole row again.",
        "features": {
            "product_id": "The product's id in the shop.",
            "sku": "Stock keeping unit.",
            "name": "Product name.",
            "category": "Catalog category.",
            "brand": "Brand.",
            "price": "List price, in currency.",
            "currency": "ISO 4217 currency of price.",
            "is_active": "False once the product is discontinued.",
            "created_at": "When the product was added to the catalog (UTC).",
            "updated_at": "When the row last changed in the catalog (UTC).",
        },
    },
    "orders": {
        "primary_key": ["order_id"],
        "event_time": "updated_at",
        "description": "Bronze: shop orders as the order system exports them; a status change arrives as the whole row again. items is the order's lines as a JSON array.",
        "features": {
            "order_id": "The order's id.",
            "customer_id": "The customer who placed it.",
            "order_ts": "When it was placed (UTC).",
            "status": "placed, paid, shipped, delivered, cancelled or returned.",
            "items": "The order lines, a JSON array of {product_id, quantity, unit_price}.",
            "n_items": "Number of lines.",
            "total_amount": "Sum of quantity times unit_price over the lines.",
            "currency": "ISO 4217 currency of the amounts.",
            "payment_method": "card, paypal, klarna or apple_pay.",
            "shipping_country": "ISO 3166 country code it ships to.",
            "updated_at": "When the row last changed in the order system (UTC).",
        },
    },
    "clicks": {
        "primary_key": ["ingest_id"],
        "event_time": "event_ts",
        "partition_key": ["event_date"],
        "description": "Bronze: web shop click events as the collector delivered them; about 0.001% arrive twice, the same click_id under a new ingest_id.",
        "features": {
            "ingest_id": "The collector's id of this delivery; a click delivered twice has two.",
            "click_id": "The click's id from the browser; the same in a duplicate delivery.",
            "session_id": "The browsing session.",
            "customer_id": "The logged-in customer, null for an anonymous visitor.",
            "anonymous_id": "The browser's cookie id.",
            "event_type": "page_view, product_view, search, add_to_cart, remove_from_cart, begin_checkout or purchase.",
            "product_id": "The product of a product_view, add_to_cart or remove_from_cart, else null.",
            "page_url": "Path of the page.",
            "referrer": "Where the session came from.",
            "device": "mobile, desktop or tablet.",
            "country": "ISO 3166 country code from the visitor's IP address.",
            "event_ts": "When the click happened in the browser (UTC).",
            "ingested_at": "When the collector received it (UTC).",
            "event_date": "The UTC date of event_ts, the partition.",
        },
    },
    # No event time: a row written again replaces the earlier one.
    "fct_sessions": {
        "layer": "gold",
        "primary_key": ["session_id"],
        "description": "One row per browsing session of the web shop, from the clicks delivered for it, each counted once.",
        "features": {
            "session_id": "The browsing session.",
            "started_at": "Its first event (UTC).",
            "anonymous_id": "The browser's cookie id.",
            "customer_id": "The logged-in customer, null for an anonymous visitor.",
            "device": "mobile, desktop or tablet.",
            "country": "ISO 3166 country code from the visitor's IP address.",
            "referrer": "Where the session came from.",
            "clicks": "Events in the session.",
            "visitor": "customer when logged in, else anonymous.",
            "duration_s": "Seconds from its first event to its last.",
            "page_views": "page_view events.",
            "searches": "search events.",
            "product_views": "product_view events.",
            "add_to_carts": "add_to_cart events.",
            "checkouts": "begin_checkout events.",
            "purchases": "purchase events.",
        },
    },
    "fct_product_activity": {
        "layer": "gold",
        "primary_key": ["product_id", "hour"],
        "description": "One row per product and hour in which it was viewed, or put in or taken out of a cart.",
        "features": {
            "product_id": "The product's id in the shop.",
            "hour": "The hour the events happened in (UTC).",
            "views": "product_view events.",
            "add_to_carts": "add_to_cart events.",
            "cart_removals": "remove_from_cart events.",
            "product_name": "Product name.",
            "category": "Catalog category.",
            "brand": "Brand.",
        },
    },
    "fct_order_lines": {
        "layer": "gold",
        "primary_key": ["order_id", "line_number"],
        "description": "One row per product in an order, with the order's latest status. Amounts are in EUR.",
        "features": {
            "order_id": "The order's id.",
            "line_number": "The line's place in the order, from 1.",
            "product_id": "The product's id in the shop.",
            "quantity": "Units ordered.",
            "unit_price": "Price of one unit, in EUR.",
            "amount": "quantity times unit_price, in EUR.",
            "customer_id": "The customer who placed the order.",
            "order_ts": "When it was placed (UTC).",
            "status": "The order's latest status: placed, paid, shipped, delivered, cancelled or returned.",
            "payment_method": "card, paypal, klarna or apple_pay.",
            "shipping_country": "ISO 3166 country code it ships to.",
            "customer_country": "ISO 3166 country code of the customer's address.",
            "customer_segment": "CRM segment: new, regular, loyal or vip.",
            "product_name": "Product name.",
            "category": "Catalog category.",
            "brand": "Brand.",
        },
    },
}


def _feature_group(fs, table: str, lifecycle: str):
    """The feature group of a table, created and tagged on first use."""
    spec = TABLES[table]
    return fs.get_or_create_feature_group(
        name=PREFIX + table,
        version=1,
        description=spec["description"],
        primary_key=spec["primary_key"],
        event_time=spec.get("event_time"),
        partition_key=spec.get("partition_key", []),
        online_enabled=False,
        time_travel_format="DELTA",
        statistics_config=False,
    )


def _insert(fg, df: pd.DataFrame, lifecycle: str) -> None:
    """Upsert rows on the primary key and event time; a new feature group gets its feature descriptions and tag."""
    created = fg.id is None
    fg.insert(df, write_options={"wait_for_job": True})
    print(f"{fg.name}: wrote {len(df)} rows", flush=True)
    if created:
        table = fg.name[len(PREFIX) :]
        for feature, description in TABLES[table]["features"].items():
            fg.update_feature_description(feature, description)
        layer = TABLES[table].get("layer", "bronze")
        fg.add_tag(TAG, {"layer": layer, "lifecycle": lifecycle})


def _read(fg, columns: list[str]) -> pd.DataFrame:
    return fg.select(columns).read(dataframe_type="pandas")


# endregion


def _utc(text: str) -> datetime:
    """An ISO 8601 time as naive UTC, the way every timestamp here is kept."""
    when = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if when.tzinfo:
        when = when.astimezone(timezone.utc).replace(tzinfo=None)
    return when


def _window(hours: int) -> tuple[datetime, datetime]:
    """The scheduled window, else the last full one of the given length ending now."""
    start, end = os.environ.get("HOPS_START_TIME"), os.environ.get("HOPS_END_TIME")
    if start and end:
        return _utc(start), _utc(end)
    now = datetime.now(timezone.utc).replace(
        minute=0, second=0, microsecond=0, tzinfo=None
    )
    if hours == 24:
        now = now.replace(hour=0)
    return now - timedelta(hours=hours), now


def _naive(df: pd.DataFrame) -> pd.DataFrame:
    """Timestamps as naive UTC, as the feature store may read them back with a zone."""
    for column in df.columns:
        if isinstance(df[column].dtype, pd.DatetimeTZDtype):
            df[column] = df[column].dt.tz_convert("UTC").dt.tz_localize(None)
    return df


def backfill(fs, lifecycle: str, end: datetime) -> None:
    start = end - timedelta(days=HISTORY_DAYS)
    rng = _rng(start, 1)
    # Customers signed up over three years, a tenth of them within the history window.
    signup = pd.concat(
        [
            _times(rng, end - timedelta(days=3 * 365), start, int(N_CUSTOMERS * 0.9)),
            _times(rng, start, end, N_CUSTOMERS - int(N_CUSTOMERS * 0.9)),
        ],
        ignore_index=True,
    )
    customers = make_customers(rng, 1, N_CUSTOMERS, signup)
    products = make_products(
        rng,
        1,
        N_PRODUCTS,
        _times(rng, end - timedelta(days=2 * 365), start, N_PRODUCTS),
    )
    orders = make_orders(
        rng, 1, _times(rng, start, end, N_ORDERS), customers, products, end
    )
    clicks = make_clicks(rng, start, end, N_CLICKS, customers, products, source="b")
    for table, df in (
        ("customers", customers),
        ("products", products),
        ("orders", orders),
        ("clicks", clicks),
        ("fct_sessions", session_facts(clicks)),
        ("fct_product_activity", product_facts(clicks, products)),
        ("fct_order_lines", order_line_facts(orders, customers, products)),
    ):
        _insert(_feature_group(fs, table, lifecycle), _naive(df), lifecycle)


def hourly_clicks(fs, lifecycle: str, start: datetime, end: datetime) -> None:
    # As the day began: the daily job writes the day's changes only after it has ended.
    today = datetime(start.year, start.month, start.day)
    customers, products = (
        as_of(_naive(_read(_feature_group(fs, table, lifecycle), columns)), key, today)
        for table, key, columns in (
            ("customers", "customer_id", ["customer_id", "updated_at"]),
            (
                "products",
                "product_id",
                ["product_id", "name", "category", "brand", "is_active", "updated_at"],
            ),
        )
    )
    clicks = make_clicks(
        _rng(start, 2), start, end, clicks_between(start, end), customers, products
    )
    for table, df in (
        ("clicks", clicks),
        ("fct_sessions", session_facts(clicks)),
        ("fct_product_activity", product_facts(clicks, products)),
    ):
        _insert(_feature_group(fs, table, lifecycle), _naive(df), lifecycle)


def daily_update(fs, lifecycle: str, start: datetime, end: datetime) -> None:
    groups = {
        t: _feature_group(fs, t, lifecycle) for t in ("customers", "products", "orders")
    }
    current = {t: _read(fg, list(TABLES[t]["features"])) for t, fg in groups.items()}
    for frame in current.values():
        _naive(frame)
    changes = daily_changes(
        _rng(start, 3),
        start,
        end,
        current["customers"],
        current["products"],
        current["orders"],
    )
    for table, fg in groups.items():
        _insert(fg, _naive(changes[table]), lifecycle)
    lines = changed_order_lines(current, changes, end)
    _insert(
        _feature_group(fs, "fct_order_lines", lifecycle), _naive(lines), lifecycle
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--mode", choices=["backfill", "clicks", "daily"], required=True
    )
    parser.add_argument(
        "--lifecycle", default="dev", choices=["dev", "staging", "prod"]
    )
    parser.add_argument(
        "--end",
        help="backfill only: the end of the history (UTC, ISO 8601); by default the last midnight",
    )
    # A scheduled run also gets the instant it fired appended; the window comes
    # from HOPS_START_TIME and HOPS_END_TIME instead.
    parser.add_argument("-start_time", dest="_fired_at", help=argparse.SUPPRESS)
    parser.add_argument("-end_time", dest="_fired_end", help=argparse.SUPPRESS)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)

    import hopsworks

    fs = hopsworks.login().get_feature_store()
    if args.mode == "backfill":
        # Ending at midnight keeps the backfill out of every daily window, so a day's new
        # ids follow on from the rows written before it.
        end = _utc(args.end) if args.end else _window(24)[1]
        print(f"backfill: {HISTORY_DAYS} days to {end.isoformat()}Z", flush=True)
        backfill(fs, args.lifecycle, end)
    elif args.mode == "clicks":
        start, end = _window(1)
        print(f"clicks: window [{start.isoformat()}Z, {end.isoformat()}Z)", flush=True)
        hourly_clicks(fs, args.lifecycle, start, end)
    else:
        start, end = _window(24)
        print(f"daily: window [{start.isoformat()}Z, {end.isoformat()}Z)", flush=True)
        daily_update(fs, args.lifecycle, start, end)


if __name__ == "__main__":
    main()
