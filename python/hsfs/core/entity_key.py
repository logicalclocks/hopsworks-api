#
#   Copyright 2026 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#
from __future__ import annotations

import contextlib
import decimal
import numbers
from datetime import date, datetime, timezone
from typing import Any

from hopsworks_common.client.exceptions import FeatureStoreException


def _coerce_for_feature_type(value: Any, feature_type: str | None) -> Any:
    """Coerce an entity-key value to its schema type before literal rendering.

    Rejects values that do not fit the typed column instead of letting RonSQL and
    MySQL apply diverging implicit conversions.
    Values with no known schema type pass through to runtime-type rendering.
    """
    base_type = (feature_type or "").split("(")[0].strip().lower()
    if not base_type:
        return value
    if base_type in ("int", "integer", "bigint", "smallint", "tinyint", "long"):
        if isinstance(value, (bool, int)):
            return int(value)
        if isinstance(value, numbers.Integral):
            # numpy integer scalars and other exact Integral types
            return int(value)
        if isinstance(value, str):
            try:
                return int(value)
            except ValueError:
                pass
        raise FeatureStoreException(
            f"Entity-key value {value!r} is not valid for a {feature_type} serving key."
        )
    if base_type == "decimal":
        # exact parsing: coercing through float would silently query the wrong
        # high-precision key
        if isinstance(value, decimal.Decimal):
            return value
        if isinstance(value, (int, str)) and not isinstance(value, bool):
            try:
                return decimal.Decimal(value)
            except decimal.InvalidOperation:
                pass
        if isinstance(value, float):
            return decimal.Decimal(str(value))
        raise FeatureStoreException(
            f"Entity-key value {value!r} is not valid for a {feature_type} serving key."
        )
    if base_type in ("float", "double"):
        if isinstance(value, decimal.Decimal):
            return float(value)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return float(value)
        if isinstance(value, numbers.Real) and not isinstance(value, bool):
            return float(value)
        if isinstance(value, str):
            try:
                return float(value)
            except ValueError:
                pass
        raise FeatureStoreException(
            f"Entity-key value {value!r} is not valid for a {feature_type} serving key."
        )
    if base_type in ("string", "varchar", "char", "text"):
        if isinstance(value, (datetime, date)):
            return value.strftime("%Y-%m-%d %H:%M:%S")
        return value if isinstance(value, str) else str(value)
    if base_type in ("timestamp", "date", "datetime"):
        if isinstance(value, (datetime, date, str)):
            return value
        raise FeatureStoreException(
            f"Entity-key value {value!r} is not valid for a {feature_type} serving "
            "key; pass a datetime, date, or preformatted string."
        )
    if base_type == "boolean":
        if isinstance(value, bool):
            return value
        if isinstance(value, int) and value in (0, 1):
            return bool(value)
        raise FeatureStoreException(
            f"Entity-key value {value!r} is not valid for a boolean serving key."
        )
    return value


def _feature_value(value: Any, feature_type: str | None) -> Any:
    """An entry's value for a key as the online store returns it: 7 for the "7" that selects a BIGINT of 7."""
    if value is None:
        return None
    base_type = (feature_type or "").split("(")[0].strip().lower()
    with contextlib.suppress(FeatureStoreException, ValueError):
        if base_type in ("timestamp", "datetime"):
            return _entity_key(value, feature_type)
        if base_type == "date":
            key = _entity_key(value, feature_type)
            return key.date() if isinstance(key, datetime) else value
        return _coerce_for_feature_type(value, feature_type)
    return value


def _entity_key(value: Any, feature_type: str | None) -> Any:
    """The value that a request and a returned row share when they name the same entity.

    Both come in several spellings: 1 and "1" for a BIGINT, 1.00 and 1 for a DECIMAL, a datetime and its wire string for a TIMESTAMP.
    """
    value = _coerce_for_feature_type(value, feature_type)
    base_type = (feature_type or "").split("(")[0].strip().lower()
    if isinstance(value, str) and base_type in ("timestamp", "datetime", "date"):
        with contextlib.suppress(ValueError):
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
    elif isinstance(value, date):
        value = datetime(value.year, value.month, value.day)
    return value


def _case_folded(key: tuple) -> tuple:
    """The key as a case-insensitive collation compares it."""
    return tuple(v.casefold() if isinstance(v, str) else v for v in key)


def _selects(features, feature_group_id: int | None, name: str) -> bool:
    """Whether the feature view selects the feature `name` of a feature group under its own name."""
    return any(
        feature.name == name
        and getattr(feature.feature_group, "id", None) == feature_group_id
        for feature in features or []
    )
