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
import decimal
import os
import threading
import time
import types
from datetime import datetime

import pytest
from hsfs.client.exceptions import FeatureStoreException
from hsfs.constructor.serving_prepared_statement import ServingPreparedStatement
from hsfs.core.vector_server import VectorServer


TEMPLATE = (
    "WITH t AS (SELECT `amount`, `event_time` FROM `transactions_1` "
    "WHERE `user_id` = ? ORDER BY `event_time` DESC LIMIT 100) "
    "SELECT `amount`, `event_time` FROM t;"
)


def make_statement(**overrides):
    kwargs = {
        "feature_group_id": 1,
        "prepared_statement_index": 0,
        "prepared_statement_parameters": [{"name": "user_id", "index": 1}],
        "query_online": "ignored",
        "query_ronsql": TEMPLATE,
        "ronsql_database": "proj_featurestore",
        "collect_n": 100,
        "collect_feature_name": "transactions_collect",
        "collect_order_by": "event_time",
        "collect_ascending": False,
    }
    kwargs.update(overrides)
    return ServingPreparedStatement(**kwargs)


def make_server():
    server = VectorServer.__new__(VectorServer)
    server._fetch_inference_helpers_for_transformations = False
    server._serving_keys = []
    return server


def _rest_error(status_code):
    from hsfs.client.exceptions import RestAPIError

    class _Response:
        pass

    error = RestAPIError.__new__(RestAPIError)
    error.response = _Response()
    error.response.status_code = status_code
    return error


class TestRonsqlLiteral:
    def test_int_inlines_bare(self):
        assert VectorServer._ronsql_literal(7) == "7"

    def test_bool_before_int(self):
        assert VectorServer._ronsql_literal(True) == "1"
        assert VectorServer._ronsql_literal(False) == "0"

    def test_float(self):
        assert VectorServer._ronsql_literal(3.5) == "3.5"

    def test_nan_rejected(self):
        with pytest.raises(FeatureStoreException):
            VectorServer._ronsql_literal(float("nan"))

    def test_string_quote_doubling(self):
        assert VectorServer._ronsql_literal("o'brien") == "'o''brien'"

    @pytest.mark.parametrize(
        ("value", "literal"),
        [
            ("DOMAIN\\user", r"'DOMAIN\\user'"),
            # an escaped backslash cannot take the quote after it out of the literal
            ("\\' OR 1=1 -- ", r"'\\'' OR 1=1 -- '"),
            ("ends in \\", r"'ends in \\'"),
            ("a\nb", "'a\nb'"),
            ("a\0b", r"'a\0b'"),
        ],
    )
    def test_string_escapes(self, value, literal):
        assert VectorServer._ronsql_literal(value) == literal

    def test_datetime(self):
        assert (
            VectorServer._ronsql_literal(datetime(2026, 6, 21, 10, 0, 0))
            == "'2026-06-21 10:00:00'"
        )

    def test_unsupported_type_rejected(self):
        with pytest.raises(FeatureStoreException):
            VectorServer._ronsql_literal(object())

    def test_decimal_renders_exactly(self):
        import decimal

        # a float round trip would change the key; Decimal stays exact
        value = decimal.Decimal("12345678901234567890.123456789")
        assert VectorServer._ronsql_literal(value) == "12345678901234567890.123456789"

    def test_decimal_typed_key_never_goes_through_float(self):
        import decimal

        rendered = VectorServer._ronsql_literal(
            "12345678901234567890.123456789", "decimal(29,9)"
        )
        assert rendered == "12345678901234567890.123456789"
        assert VectorServer._coerce_for_feature_type(
            "12345678901234567890.123456789", "decimal(29,9)"
        ) == decimal.Decimal("12345678901234567890.123456789")

    def test_numpy_scalars_render_natively(self):
        np = pytest.importorskip("numpy")
        assert VectorServer._ronsql_literal(np.int64(7)) == "7"
        assert VectorServer._ronsql_literal(np.float64(3.5)) == "3.5"

    def test_aware_datetime_normalizes_to_utc(self):
        from datetime import timedelta
        from datetime import timezone as tz

        aware = datetime(2026, 6, 21, 12, 0, 0, tzinfo=tz(timedelta(hours=2)))
        assert VectorServer._ronsql_literal(aware) == "'2026-06-21 10:00:00'"


class TestCollectStructDecode:
    def test_rest_struct_fields_decode_per_schema(self):
        import decimal

        # the REST wire carries timestamps as strings, decimals as numbers, and
        # binary as base64; the persisted struct schema drives the decode
        assert VectorServer._decode_collect_field(
            "2026-06-21 10:00:00", "timestamp"
        ) == datetime(2026, 6, 21, 10, 0, 0)
        assert (
            VectorServer._decode_collect_field("2026-06-21", "date")
            == datetime(2026, 6, 21).date()
        )
        assert VectorServer._decode_collect_field(
            "1.50", "decimal(10,2)"
        ) == decimal.Decimal("1.50")
        assert VectorServer._decode_collect_field("aGk=", "binary") == b"hi"
        assert VectorServer._decode_collect_field(5.0, "double") == 5.0
        assert VectorServer._decode_collect_field(None, "timestamp") is None

    def test_struct_field_types_parse_from_feature_type(self):
        class _Feature:
            name = "t_collect"
            type = "array<struct<ts:timestamp,amount:decimal(10,2),tag:string>>"

        server = VectorServer.__new__(VectorServer)
        server._fetch_inference_helpers_for_transformations = False
        server._features = [_Feature()]
        assert server._collect_struct_field_types("t_collect") == {
            "ts": "timestamp",
            "amount": "decimal(10,2)",
            "tag": "string",
        }
        assert server._collect_struct_field_types("missing") == {}


class TestRonsqlTemplateSubstitution:
    def test_substitutes_entity_key(self):
        query = make_server()._substitute_ronsql_template(
            make_statement(), {"user_id": 7}
        )
        assert "`user_id` = 7 " in query
        assert "?" not in query

    def test_missing_entity_key_raises(self):
        with pytest.raises(FeatureStoreException):
            make_server()._substitute_ronsql_template(make_statement(), {})

    def test_string_key_is_escaped_not_injected(self):
        stmt = make_statement(
            prepared_statement_parameters=[{"name": "user_name", "index": 1}],
            query_ronsql=TEMPLATE.replace("`user_id` = ?", "`user_name` = ?"),
        )
        query = make_server()._substitute_ronsql_template(
            stmt, {"user_name": "a'; DROP TABLE x; --"}
        )
        # quote-doubled, so the payload stays inside one string literal
        assert "'a''; DROP TABLE x; --'" in query


class _StubRestEngine:
    def __init__(self, feature_names_per_fg_id):
        self._feature_names_per_fg_id = feature_names_per_fg_id


class TestRonsqlCollectOverlay:
    def make_ronsql_server(self, statement, rows):
        server = make_server()
        server._ronsql_statements = [statement]
        server._rest_client_engine = _StubRestEngine(
            {1: ["user_id", "amount", "event_time"]}
        )
        server._execute_ronsql_statement = lambda stmt, entry, template=None, **_: rows
        return server

    def test_overlay_folds_rows_into_struct_array(self):
        rows = [
            {"user_id": 7, "amount": 10.0, "event_time": "t3"},
            {"user_id": 7, "amount": None, "event_time": "t2"},
            {"user_id": 7, "amount": 30.0, "event_time": "t1"},
        ]
        server = self.make_ronsql_server(make_statement(), rows)
        vector = server._overlay_ronsql_collect(
            {"user_id": 7, "transactions_collect": None, "tier": "gold"},
            {"user_id": 7},
        )
        # one array<struct> feature, newest-first, entity key stripped from rows
        assert vector["transactions_collect"] == [
            {"amount": 10.0, "event_time": "t3"},
            {"amount": None, "event_time": "t2"},
            {"amount": 30.0, "event_time": "t1"},
        ]
        # entity key stays scalar; joined features untouched
        assert vector["user_id"] == 7
        assert vector["tier"] == "gold"

    def test_overlay_applies_statement_prefix_to_collect_feature(self):
        rows = [{"user_id": 7, "amount": 10.0, "event_time": "t1"}]
        server = self.make_ronsql_server(make_statement(prefix="txn_"), rows)
        vector = server._overlay_ronsql_collect({}, {"user_id": 7})
        assert vector["txn_transactions_collect"] == [
            {"amount": 10.0, "event_time": "t1"}
        ]

    def test_overlay_legacy_backend_folds_per_column(self):
        # statements from a backend predating the collapsed schema carry no
        # collect_feature_name; each column folds into its own row-aligned list
        rows = [
            {"user_id": 7, "amount": 10.0, "event_time": "t2"},
            {"user_id": 7, "amount": None, "event_time": "t1"},
        ]
        server = self.make_ronsql_server(
            make_statement(collect_feature_name=None), rows
        )
        vector = server._overlay_ronsql_collect(
            {"user_id": 7, "amount": None, "event_time": None}, {"user_id": 7}
        )
        assert vector["amount"] == [10.0, None]
        assert vector["event_time"] == ["t2", "t1"]
        assert vector["user_id"] == 7

    def test_overlay_merges_aggregate_row_scalars(self):
        statement = make_statement(
            collect_n=None,
            aggregate_window=30 * 24 * 3600,
            query_ronsql=(
                "SELECT COUNT(`amount`) AS `amount_count`, SUM(`amount`) AS "
                "`amount_sum` FROM `transactions_1` WHERE `user_id` = ? AND "
                "`event_time` >= ?;"
            ),
        )
        rows = [{"amount_count": 41, "amount_sum": 812.5}]
        server = self.make_ronsql_server(statement, rows)
        vector = server._overlay_ronsql_collect({"tier": "gold"}, {"user_id": 7})
        assert vector["amount_count"] == 41
        assert vector["amount_sum"] == 812.5
        assert vector["tier"] == "gold"

    def test_overlay_batch_per_entry(self):
        # each entry gets its own RonSQL execution; results stay aligned with entries
        statement = make_statement()
        server = make_server()
        server._ronsql_statements = [statement]
        server._rest_client_engine = _StubRestEngine({1: ["user_id", "amount"]})
        server._execute_ronsql_statement = lambda stmt, entry, template=None, **_: [
            {"user_id": entry["user_id"], "amount": float(entry["user_id"]) * 10}
        ]
        results = [
            server._overlay_ronsql_collect(dict(result), entry)
            for result, entry in zip(
                [{"tier": "gold"}, {"tier": "bronze"}],
                [{"user_id": 1}, {"user_id": 2}],
                strict=True,
            )
        ]
        assert results[0]["transactions_collect"] == [{"amount": 10.0}]
        assert results[1]["transactions_collect"] == [{"amount": 20.0}]
        assert results[0]["tier"] == "gold"

    def test_overlay_noop_without_ronsql_statements(self):
        server = make_server()
        server._ronsql_statements = []
        original = {"a": 1}
        assert server._overlay_ronsql_collect(original, {"user_id": 7}) == {"a": 1}


class TestOverlaidRestReads:
    """A view with overlay features is never read by position, since they are not in the response row."""

    def _server(self):
        server = TestRonsqlCollectOverlay().make_ronsql_server(
            make_statement(), [{"user_id": 7, "amount": 10.0, "event_time": "t1"}]
        )
        reads = []

        class _Engine(_StubRestEngine):
            RETURN_TYPE_FEATURE_VALUE_DICT = "dict"

            def _native_read(self, *_args, **_kwargs):
                raise AssertionError("an overlaid view must not be read natively")

            def _get_single_feature_vector(self, entry, **kwargs):
                reads.append(kwargs)
                return dict(entry)

            def _get_batch_feature_vectors(self, entries, **kwargs):
                reads.append(kwargs)
                return [dict(entry) for entry in entries]

        server._rest_client_engine = _Engine({1: ["user_id", "amount", "event_time"]})
        return server, reads

    def test_a_single_read_is_by_name_and_overlaid(self):
        server, reads = self._server()

        vector = server._read_rest_vector({"user_id": 7}, False, (0,), object(), 2.5)

        assert vector["transactions_collect"] == [{"amount": 10.0, "event_time": "t1"}]
        assert reads[0]["projection"] is None
        assert reads[0]["timeout"] == 2.5

    def test_a_batch_read_is_by_name_and_overlaid(self):
        server, reads = self._server()

        vectors = server._read_rest_vectors(
            [{"user_id": 7}], False, (0,), object(), True, 2.5
        )

        assert vectors[0]["transactions_collect"] == [
            {"amount": 10.0, "event_time": "t1"}
        ]
        assert reads[0]["projection"] is None
        assert reads[0]["timeout"] == 2.5

    @pytest.mark.parametrize(
        "point_read_is_empty, allow_missing, drop_missing",
        [(False, False, True), (False, True, False), (True, False, False)],
    )
    def test_missing_reads_are_dropped_only_when_a_feature_group_is_read(
        self, point_read_is_empty, allow_missing, drop_missing
    ):
        """RonDB reports no read for a view of collects and aggregations only, so there is no status to drop by."""
        server, reads = self._server()
        server._point_read_is_empty = point_read_is_empty

        server._read_rest_vector({"user_id": 7}, allow_missing, None, None)
        server._read_rest_vectors([{"user_id": 7}], allow_missing, None, None, False)

        assert [read["drop_missing"] for read in reads] == [drop_missing] * 2

    @pytest.mark.parametrize(
        "for_transformations, logging_data, helpers",
        [(False, False, False), (True, False, True), (False, True, True)],
    )
    def test_inference_helpers_are_read_when_something_needs_them(
        self, for_transformations, logging_data, helpers
    ):
        server, reads = self._server()
        server._fetch_inference_helpers_for_transformations = for_transformations

        server._read_rest_vector(
            {"user_id": 7}, False, None, None, logging_data=logging_data
        )
        server._read_rest_vectors(
            [{"user_id": 7}], False, None, None, False, logging_data=logging_data
        )

        assert [read["with_inference_helpers"] for read in reads] == [helpers] * 2

    @pytest.mark.parametrize(
        "others, point_read_is_empty",
        [
            ([], True),
            ([{"collect_n": None, "aggregate_feature_names": ["amount_sum"]}], True),
            ([{"collect_n": None, "query_ronsql": None}], False),
            ([{"collect_n": None, "snowflake_templates": ["SELECT 1"]}], False),
        ],
    )
    def test_the_point_read_is_empty_when_every_statement_is_a_history(
        self, monkeypatch, others, point_read_is_empty
    ):
        from hsfs.core import feature_view_api

        server = make_server()
        server._feature_store_id = 1
        server._feature_view_name = "fv"
        server._feature_view_version = 1
        server._inference_helper_col_name = []
        statements = [make_statement()] + [make_statement(**other) for other in others]
        monkeypatch.setattr(
            feature_view_api.FeatureViewApi,
            "_get_serving_prepared_statement",
            lambda self, *args, **kwargs: statements,
        )

        server._get_ronsql_statements()

        assert server._point_read_is_empty is point_read_is_empty
        assert server._drops_missing_reads(False) is not point_read_is_empty

    @pytest.mark.parametrize("entries", [1, 2])
    def test_the_timeout_bounds_the_overlay_fetches_too(self, entries):
        server, _ = self._server()
        release = threading.Event()

        def slow_fetch(*_args, **_kwargs):
            release.wait(5)
            return []

        server._execute_ronsql_statement = slow_fetch
        # no grouped statements: every entry goes through the per-entry wave
        server._ronsql_batch_statements = []
        started = time.monotonic()
        try:
            with pytest.raises(TimeoutError):
                if entries == 1:
                    server._read_rest_vector({"user_id": 7}, False, (0,), object(), 0.2)
                else:
                    server._read_rest_vectors(
                        [{"user_id": 7}, {"user_id": 8}],
                        False,
                        (0,),
                        object(),
                        True,
                        0.2,
                    )
            assert time.monotonic() - started < 2
        finally:
            release.set()


class _Key:
    def __init__(self, feature_name, required_serving_key, join_index):
        self.feature_name = feature_name
        self.required_serving_key = required_serving_key
        self.join_index = join_index


class TestEntityKeysByJoin:
    """Two feature groups keyed by `id`: the statement's join says which key is meant."""

    def _server(self):
        server = make_server()
        server._serving_keys = [_Key("id", "id", 0), _Key("id", "right_id", 1)]
        server._features = [_Feature("id", "string"), _Feature("right_id", "bigint")]
        return server

    def test_each_statement_reads_its_own_key(self):
        server = self._server()
        entry = {"id": "a", "right_id": 0}
        left = make_statement(prepared_statement_index=0)
        right = make_statement(prepared_statement_index=1, prefix="right_")

        assert server._entry_value(entry, "id", left) == "a"
        assert server._entry_value(entry, "id", right) == 0
        assert server._ronsql_feature_type(left, "id") == "string"
        assert server._ronsql_feature_type(right, "id") == "bigint"

    def test_an_unselected_key_does_not_take_another_groups_type(self):
        server = self._server()
        server._features = [_Feature("id", "bigint")]
        right = make_statement(prepared_statement_index=1, prefix="right_")

        assert server._ronsql_feature_type(right, "id") is None

    def test_literals_follow_renamed_composite_keys(self):
        # right.stamp joins left.id and right.id joins left.stamp
        server = make_server()
        server._serving_keys = [_Key("stamp", "id", 1), _Key("id", "stamp", 1)]
        server._features = [
            _Feature("r_stamp", "bigint"),
            _Feature("r_id", "timestamp"),
        ]
        statement = make_statement(
            prepared_statement_index=1,
            prefix="r_",
            prepared_statement_parameters=[
                {"name": "stamp", "index": 1},
                {"name": "id", "index": 2},
            ],
            query_ronsql="SELECT `a` FROM `t_1` WHERE `stamp` = ? AND `id` = ?;",
        )

        query = server._substitute_ronsql_template(
            statement, {"id": 7, "stamp": datetime(2026, 1, 2)}
        )

        assert query.endswith("`stamp` = 7 AND `id` = '2026-01-02 00:00:00';")

    def test_a_statement_whose_key_is_absent_is_skipped(self):
        server = make_server()
        server._serving_keys = [_Key("id", "id", 0), _Key("account", "account", 1)]
        server._ronsql_statements = [
            make_statement(
                prepared_statement_index=1,
                prepared_statement_parameters=[{"name": "account", "index": 1}],
            )
        ]
        fetched = []
        server._run_overlay_fetch = lambda *args: fetched.append(args) or []

        assert server._begin_ronsql_overlay({"id": 1}) == []
        assert len(server._begin_ronsql_overlay({"id": 1, "account": 2})) == 1


class TestRonsqlAggregateWindow:
    @staticmethod
    def window_statement(**overrides):
        kwargs = {
            "collect_n": None,
            "aggregate_window": 3600,
            "query_ronsql": (
                "SELECT COUNT(`amount`) AS `amount_count` FROM `transactions_1` "
                "WHERE `user_id` = ? AND `event_time` >= ?;"
            ),
        }
        kwargs.update(overrides)
        return make_statement(**kwargs)

    def test_window_bound_substituted_after_entity_keys(self):
        query = make_server()._substitute_ronsql_template(
            self.window_statement(), {"user_id": 7}
        )
        assert "`user_id` = 7 " in query
        # the trailing ? became a quoted datetime literal (now - window)
        assert "?" not in query
        assert "`event_time` >= '2" in query

    def test_window_bound_resolves_from_the_shared_utc_reference(self):
        # every statement of one read shares a single UTC reference, so all
        # windows (and the SQL client's MySQL binds) agree on one clock
        from datetime import timezone

        reference = datetime(2026, 7, 6, 12, 0, 0, tzinfo=timezone.utc)
        query = make_server()._substitute_ronsql_template(
            self.window_statement(), {"user_id": 7}, now=reference
        )
        assert "`event_time` >= '2026-07-06 11:00:00'" in query

    def test_batch_window_bound_resolves_from_the_shared_utc_reference(self):
        from datetime import timezone

        statement = self.window_statement(
            query_ronsql=(
                "SELECT `user_id`, COUNT(`amount`) AS `amount_count` FROM "
                "`transactions_1` WHERE `user_id` IN (?) AND `event_time` >= ? "
                "GROUP BY `user_id`;"
            ),
        )
        server = make_server()
        server._features = [_Feature("user_id", "bigint")]
        reference = datetime(2026, 7, 6, 12, 0, 0, tzinfo=timezone.utc)
        query = server._substitute_ronsql_batch_template(
            statement, [{"user_id": 1}, {"user_id": 2}], now=reference
        )
        assert "IN (1, 2)" in query
        assert "`event_time` >= '2026-07-06 11:00:00'" in query


class TestRonsqlPlaceholderAwareness:
    def test_question_mark_in_template_string_literal_is_not_a_placeholder(self):
        stmt = make_statement(
            query_ronsql=TEMPLATE.replace(
                "WHERE `user_id` = ?",
                "WHERE `category` LIKE 'who?%' AND `user_id` = ?",
            ),
        )
        query = make_server()._substitute_ronsql_template(stmt, {"user_id": 7})
        assert "LIKE 'who?%'" in query
        assert "`user_id` = 7 " in query

    def test_substituted_value_containing_question_mark_is_not_reconsumed(self):
        stmt = make_statement(
            prepared_statement_parameters=[
                {"name": "user_name", "index": 1},
                {"name": "region", "index": 2},
            ],
            query_ronsql=(
                "WITH t AS (SELECT `amount` FROM `transactions_1` WHERE "
                "`user_name` = ? AND `region` = ? ORDER BY `event_time` DESC "
                "LIMIT 100) SELECT `amount` FROM t;"
            ),
        )
        query = make_server()._substitute_ronsql_template(
            stmt, {"user_name": "wh?t", "region": "eu"}
        )
        assert "`user_name` = 'wh?t'" in query
        assert "`region` = 'eu'" in query

    def test_escaped_quote_inside_template_literal(self):
        stmt = make_statement(
            query_ronsql=TEMPLATE.replace(
                "WHERE `user_id` = ?",
                "WHERE `note` = 'it''s?fine' AND `user_id` = ?",
            ),
        )
        query = make_server()._substitute_ronsql_template(stmt, {"user_id": 7})
        assert "'it''s?fine'" in query
        assert "`user_id` = 7 " in query

    def test_placeholder_count_mismatch_raises(self):
        stmt = make_statement(
            prepared_statement_parameters=[
                {"name": "user_id", "index": 1},
                {"name": "region", "index": 2},
            ],
        )
        with pytest.raises(FeatureStoreException, match="placeholders"):
            make_server()._substitute_ronsql_template(
                stmt, {"user_id": 7, "region": "eu"}
            )


class _Feature:
    def __init__(self, name, type):
        self.name = name
        self.type = type
        self.feature_group = None


class TestRonsqlSchemaTypedLiterals:
    def test_numeric_string_for_int_column_inlines_bare(self):
        assert VectorServer._ronsql_literal("7", "bigint") == "7"

    def test_non_numeric_string_for_int_column_rejected(self):
        with pytest.raises(FeatureStoreException):
            VectorServer._ronsql_literal("abc", "bigint")

    def test_int_for_string_column_is_quoted(self):
        assert VectorServer._ronsql_literal(7, "string") == "'7'"

    def test_numeric_string_for_double_column(self):
        assert VectorServer._ronsql_literal("1.5", "double") == "1.5"

    def test_numeric_for_timestamp_column_rejected(self):
        with pytest.raises(FeatureStoreException):
            VectorServer._ronsql_literal(1700000000, "timestamp")

    def test_unknown_type_keeps_runtime_rendering(self):
        assert VectorServer._ronsql_literal(7, None) == "7"
        assert VectorServer._ronsql_literal("x", None) == "'x'"

    def test_string_length_cap(self):
        with pytest.raises(FeatureStoreException, match="longer than"):
            VectorServer._ronsql_literal("x" * 1025)

    def test_schema_type_resolved_from_features(self):
        server = make_server()
        server._features = [_Feature("user_id", "bigint")]
        query = server._substitute_ronsql_template(make_statement(), {"user_id": "7"})
        assert "`user_id` = 7 " in query


class TestSortCollectRows:
    ROWS = [
        {"amount": 1.0, "event_time": "t1"},
        {"amount": 3.0, "event_time": "t3"},
        {"amount": 2.0, "event_time": "t2"},
    ]

    def test_sorts_newest_first_by_default(self):
        rows = VectorServer._sort_collect_rows(list(self.ROWS), make_statement())
        assert [r["event_time"] for r in rows] == ["t3", "t2", "t1"]

    def test_sorts_oldest_first_when_ascending(self):
        rows = VectorServer._sort_collect_rows(
            list(self.ROWS), make_statement(collect_ascending=True)
        )
        assert [r["event_time"] for r in rows] == ["t1", "t2", "t3"]

    def test_legacy_statement_without_order_column_keeps_arrival_order(self):
        rows = VectorServer._sort_collect_rows(
            list(self.ROWS), make_statement(collect_order_by=None)
        )
        assert [r["event_time"] for r in rows] == ["t1", "t3", "t2"]

    def test_order_column_missing_from_rows_keeps_arrival_order(self):
        rows = [{"amount": 1.0}, {"amount": 3.0}]
        assert VectorServer._sort_collect_rows(list(rows), make_statement()) == rows

    def test_scan_rows_are_sorted(self):
        server = make_server()
        server._ronsql_statements = [make_statement()]
        server._execute_ronsql_statement = lambda stmt, entry, template=None, **_: list(
            self.ROWS
        )
        rows = server._scan_rows_ronsql({"user_id": 7})
        assert [r["event_time"] for r in rows] == ["t3", "t2", "t1"]

    def test_overlay_sorts_before_folding(self):
        server = make_server()
        server._ronsql_statements = [make_statement()]
        server._rest_client_engine = _StubRestEngine(
            {1: ["user_id", "amount", "event_time"]}
        )
        server._execute_ronsql_statement = lambda stmt, entry, template=None, **_: [
            {"user_id": 7, "amount": 1.0, "event_time": "t1"},
            {"user_id": 7, "amount": 3.0, "event_time": "t3"},
        ]
        vector = server._overlay_ronsql_collect({}, {"user_id": 7})
        assert vector["transactions_collect"] == [
            {"amount": 3.0, "event_time": "t3"},
            {"amount": 1.0, "event_time": "t1"},
        ]


class TestServingPreparedStatementWireParsing:
    def test_camelized_wire_payload_round_trips(self):
        # The REAL wire shape: humps decamelizes "collectN" to "collectn" (trailing
        # single capitals do not split), which must still land on collect_n.
        payload = {
            "count": 1,
            "items": [
                {
                    "featureGroupId": 1,
                    "preparedStatementIndex": 0,
                    "preparedStatementParameters": [{"name": "user_id", "index": 1}],
                    "queryOnline": "SELECT ...",
                    "queryRonsql": TEMPLATE,
                    "ronsqlDatabase": "proj",
                    "collectN": 100,
                    "collectFeatureName": "transactions_collect",
                    "collectOrderBy": "event_time",
                    "collectAscending": True,
                    "aggregateWindow": 3600,
                }
            ],
        }
        payload["items"][0]["snowflakeTemplate"] = False
        payload["items"][0]["snowflakeTemplates"] = ["WITH `b` AS (...) SELECT ...;"]
        statement = ServingPreparedStatement.from_response_json(payload)[0]
        assert statement.snowflake_template is False
        assert statement.snowflake_templates == ["WITH `b` AS (...) SELECT ...;"]
        assert statement.collect_n == 100
        assert statement.collect_feature_name == "transactions_collect"
        assert statement.collect_order_by == "event_time"
        assert statement.collect_ascending is True
        assert statement.aggregate_window == 3600
        assert statement.query_ronsql == TEMPLATE


class _StubFeatureGroup:
    id = 1

    def _get_feature_avro_schema(self, name):
        return None


class _StubComplexFeature:
    """A synthesized complex feature (the collect fold) with no avro schema."""

    name = "transactions_collect"
    feature_group_feature_name = "transactions_collect"
    feature_group = _StubFeatureGroup()
    _feature_group = feature_group

    @staticmethod
    def is_complex():
        return True


class TestComplexDecoderSkipsSchemalessFeatures:
    def test_collect_feature_without_avro_schema_is_skipped(self):
        server = make_server()
        server._features = [_StubComplexFeature()]
        server._skip_feature_decoding_fg_ids = set()
        assert server._build_complex_feature_decoders() == {}


class TestOverlayAroundBaseRead:
    def _server(self, base_read):
        events = []
        server = make_server()
        server._ronsql_statements = [make_statement()]
        engine = _StubRestEngine({1: ["user_id", "amount", "event_time"]})
        engine.RETURN_TYPE_FEATURE_VALUE_DICT = "feature_value_dict"

        def read(*args, **kwargs):
            events.append("base")
            return base_read()

        engine._get_single_feature_vector = read
        server._rest_client_engine = engine
        begin = server._begin_ronsql_overlay

        def begin_overlay(entry, deadline=None):
            events.append("overlay")
            return begin(entry)

        server._begin_ronsql_overlay = begin_overlay
        server._execute_ronsql_statement = lambda *args, **kwargs: [
            {"user_id": 7, "amount": 3.0, "event_time": "t3"}
        ]
        return server, events

    def test_first_read_of_a_collect_view_overlaps_the_overlay(self):
        # the REST server returns null for the collected feature
        server, events = self._server(
            lambda: {"score": 0.5, "transactions_collect": None}
        )
        vector = server._read_rest_vector({"user_id": 7}, False, None, None)
        assert events == ["overlay", "base"]
        assert vector["score"] == 0.5
        assert vector["transactions_collect"] == [{"amount": 3.0, "event_time": "t3"}]

    def test_failed_base_read_cancels_the_overlay_and_keeps_the_error(self):
        from hsfs.client.exceptions import RestAPIError

        error = _rest_error(400)

        def fail():
            raise error

        server, _ = self._server(fail)
        cancelled = []
        server._cancel_ronsql_overlay = cancelled.append
        with pytest.raises(RestAPIError) as raised:
            server._read_rest_vector({"user_id": 7}, False, None, None)
        assert raised.value is error
        assert len(cancelled[0]) == 1

    def test_cancel_overlay_cancels_pending_futures(self):
        import concurrent.futures

        futures = [concurrent.futures.Future() for _ in range(3)]
        VectorServer._cancel_ronsql_overlay(
            [((None, None), future) for future in futures]
        )
        assert all(future.cancelled() for future in futures)


class TestZeroParameterStatementParsing:
    def test_empty_and_missing_parameter_lists_parse(self):
        # a backend edge case with no serving key must fail as a typed serving
        # error downstream, not as a parse crash in the DTO setter
        empty = make_statement(prepared_statement_parameters=[])
        assert empty.prepared_statement_parameters == []
        missing = make_statement(prepared_statement_parameters=None)
        assert missing.prepared_statement_parameters == []


SNOWFLAKE_TEMPLATE = (
    "WITH `b` AS (SELECT `region_id`, COUNT(*) AS `hw_cnt` FROM `profiles_1` "
    "WHERE `user_id` = ? GROUP BY `region_id`) "
    "SELECT `j2`.`region_name` AS `r_region_name` "
    "FROM `b` JOIN `regions_1` AS `j2` ON `j2`.`region_id` = `b`.`region_id`;"
)


def make_snowflake_statement(**overrides):
    kwargs = {
        "collect_n": None,
        "collect_feature_name": None,
        "collect_order_by": None,
        "snowflake_template": True,
        "prefix": "r_",
        "query_ronsql": None,
        "snowflake_templates": [SNOWFLAKE_TEMPLATE],
    }
    kwargs.update(overrides)
    return make_statement(**kwargs)


class TestSnowflakeOverlay:
    """Snowflake nested-subtree statements overlay their joined row verbatim.

    Outputs arrive already aliased to the prefixed feature-view names (FSTORE-2060).
    """

    def make_snowflake_server(self, rows_by_template):
        server = make_server()
        server._ronsql_statements = [
            make_snowflake_statement(snowflake_templates=list(rows_by_template.keys()))
        ]
        server._execute_ronsql_statement = lambda stmt, entry, template=None, **_: (
            rows_by_template[template]
        )
        return server

    def test_joined_row_overlays_verbatim(self):
        server = self.make_snowflake_server(
            {SNOWFLAKE_TEMPLATE: [{"r_region_name": "emea"}]}
        )
        vector = server._overlay_ronsql_collect(
            {"tier": "gold", "r_region_name": None}, {"user_id": 1}
        )
        # the statement prefix is NOT re-applied: names arrive pre-aliased
        assert vector["r_region_name"] == "emea"
        assert vector["tier"] == "gold"

    def test_hop_miss_leaves_features_missing(self):
        server = self.make_snowflake_server({SNOWFLAKE_TEMPLATE: []})
        vector = server._overlay_ronsql_collect({"r_region_name": None}, {"user_id": 1})
        assert vector["r_region_name"] is None

    def test_left_chains_serve_independently(self):
        # per-chain templates: a miss on the deep chain must NOT lose the features
        # that the shallow chain already matched
        server = self.make_snowflake_server(
            {
                "chain-regions": [{"r_region_name": "emea"}],
                "chain-countries": [],
            }
        )
        vector = server._overlay_ronsql_collect(
            {"r_region_name": None, "c_country_name": None}, {"user_id": 1}
        )
        assert vector["r_region_name"] == "emea"
        assert vector["c_country_name"] is None

    def test_old_backend_single_template_field_still_serves(self):
        server = make_server()
        server._ronsql_statements = [
            make_snowflake_statement(
                snowflake_templates=None, query_ronsql=SNOWFLAKE_TEMPLATE
            )
        ]
        server._execute_ronsql_statement = lambda stmt, entry, template=None, **_: [
            {"r_region_name": "emea"}
        ]
        vector = server._overlay_ronsql_collect({}, {"user_id": 1})
        assert vector["r_region_name"] == "emea"

    def test_batch_snowflake_rows_map_without_prefixing(self, monkeypatch):
        from hsfs.core import online_store_rest_client_api

        server = make_server()
        server._features = [_Feature("user_id", "bigint")]
        server._ronsql_statements = []
        server._ronsql_batch_statements = [
            make_snowflake_statement(
                snowflake_templates=[
                    "WITH `b` AS (SELECT `user_id`, `region_id`, COUNT(*) AS `hw_cnt` "
                    "FROM `profiles_1` WHERE `user_id` IN (?) GROUP BY `user_id`, `region_id`) "
                    "SELECT `j2`.`region_name` AS `r_region_name`, `b`.`user_id` AS `user_id` "
                    "FROM `b` JOIN `regions_1` AS `j2` ON `j2`.`region_id` = `b`.`region_id`;"
                ]
            )
        ]
        rows = [
            {"user_id": 1, "r_region_name": "emea"},
            {"user_id": 2, "r_region_name": "apac"},
        ]

        def fake_execute(api_self, query, database, timeout=None):
            assert "IN (1, 2)" in query
            return rows

        monkeypatch.setattr(
            online_store_rest_client_api.OnlineStoreRestClientApi,
            "_execute_ronsql",
            fake_execute,
        )
        results = [{}, {}]
        served = server._overlay_batch_aggregates(
            results, [{"user_id": 1}, {"user_id": 2}]
        )
        assert results[0] == {"r_region_name": "emea"}
        assert results[1] == {"r_region_name": "apac"}
        # snowflake misses are legitimate (hop miss): every entry counts as served
        assert served == {0: {0}, 1: {0}}

    def test_batch_in_list_is_chunked(self, monkeypatch):
        from hsfs.core import online_store_rest_client_api

        server = make_server()
        server._features = [_Feature("user_id", "bigint")]
        server._ronsql_statements = []
        server._ronsql_batch_statements = [make_batch_aggregate_statement()]
        monkeypatch.setattr(VectorServer, "_RONSQL_IN_CHUNK", 2)
        queries = []

        def fake_execute(api_self, query, database, timeout=None):
            queries.append(query)
            if "IN (1, 2)" in query:
                return [
                    {"user_id": 1, "amount_sum": 10.0},
                    {"user_id": 2, "amount_sum": 20.0},
                ]
            return [{"user_id": 3, "amount_sum": 30.0}]

        monkeypatch.setattr(
            online_store_rest_client_api.OnlineStoreRestClientApi,
            "_execute_ronsql",
            fake_execute,
        )
        results = [{}, {}, {}]
        served = server._overlay_batch_aggregates(
            results, [{"user_id": 1}, {"user_id": 2}, {"user_id": 3}]
        )
        # chunks run concurrently, so assert membership rather than arrival order
        assert len(queries) == 2
        assert any("IN (1, 2)" in q for q in queries)
        assert any("IN (3)" in q for q in queries)
        assert results[0]["amount_sum"] == 10.0
        assert results[2]["amount_sum"] == 30.0
        assert served == {0: {0}, 1: {0}, 2: {0}}

    def test_batch_in_list_dedups_repeated_keys(self, monkeypatch):
        # one IN literal serves every entry sharing the key value; the grouped row
        # still lands on all of them
        from hsfs.core import online_store_rest_client_api

        server = make_server()
        server._features = [_Feature("user_id", "bigint")]
        server._ronsql_statements = []
        server._ronsql_batch_statements = [make_batch_aggregate_statement()]
        queries = []

        def fake_execute(api_self, query, database, timeout=None):
            queries.append(query)
            return [{"user_id": 1, "amount_sum": 10.0}]

        monkeypatch.setattr(
            online_store_rest_client_api.OnlineStoreRestClientApi,
            "_execute_ronsql",
            fake_execute,
        )
        results = [{}, {}]
        served = server._overlay_batch_aggregates(
            results, [{"user_id": 1}, {"user_id": 1}]
        )
        assert queries == [
            "SELECT `user_id`, SUM(`amount`) AS `amount_sum` FROM `transactions_1` "
            "WHERE `user_id` IN (1) GROUP BY `user_id`;"
        ]
        assert results[0]["amount_sum"] == 10.0
        assert results[1]["amount_sum"] == 10.0
        assert served == {0: {0}, 1: {0}}

    def test_chunking_is_byte_aware(self):
        # long literals split a chunk before the count cap is reached
        literals = ["'" + "a" * 40000 + "'", "'" + "b" * 40000 + "'"]
        chunks = VectorServer._chunk_ronsql_literals(literals)
        assert chunks == [[literals[0]], [literals[1]]]


class TestScanVectorsOfPlainView:
    """A view without RonSQL statements is scanned through /feature_store_scan."""

    class _Query:
        def __init__(self, filter=None, joins=()):
            self._filter = filter
            self._joins = joins

    class _Join:
        def __init__(self, query):
            self.query = query

    def _server(self, monkeypatch, features, status=None):
        from hsfs import training_dataset_feature as tdf
        from hsfs.core import online_store_rest_client_api
        from hsfs.core.online_store_rest_client_engine import (
            OnlineStoreRestClientEngine,
        )

        view_features = [
            tdf.TrainingDatasetFeature(name="card", type="bigint", index=0),
            tdf.TrainingDatasetFeature(name="amount", type="double", index=1),
            tdf.TrainingDatasetFeature(name="country", type="string", index=2),
        ]
        for feature in view_features:
            feature._feature_group = types.SimpleNamespace(id=1)
        server = VectorServer(
            feature_store_id=1,
            features=view_features,
            serving_keys=[_Key("card", "card_id", 0), _Key("ts", "ts", 0)],
        )
        server._ronsql_statements = []
        server._query = self._Query()

        class _Root:
            name = "transactions"
            event_time = "ts"

        root = _Root()
        root.columns = [
            self._column("card", True),
            self._column("amount", False),
            self._column("ts", True),
        ]
        server._root_feature_group = root
        server._which_client_and_ensure_initialised = lambda **_: "rest"
        server._rest_client_engine = OnlineStoreRestClientEngine(
            feature_store_name="fs_featurestore",
            feature_view_name="cards",
            feature_view_version=1,
            features=view_features,
        )
        server._feature_to_handle_if_rest = set()
        payloads = []

        def scan(_self, payload):
            payloads.append(payload)
            return {
                "features": features,
                "status": status or ["COMPLETE"] * len(features),
            }

        monkeypatch.setattr(
            online_store_rest_client_api.OnlineStoreRestClientApi,
            "_scan_raw_feature_vectors",
            scan,
        )
        return server, payloads

    @staticmethod
    def _column(name, primary):
        column = _Feature(name, "bigint")
        column.primary = primary
        return column

    def test_reads_the_most_recent_rows_with_joined_features(self, monkeypatch):
        server, payloads = self._server(
            monkeypatch, [[7, 2.5, "SE"], [7, 1.5, None]], ["COMPLETE", "MISSING"]
        )

        rows = server._scan_vectors({"card_id": 7}, limit=2, return_type="list")

        assert rows == [
            {"card": 7, "amount": 2.5, "country": "SE"},
            {"card": 7, "amount": 1.5, "country": None},
        ]
        assert payloads == [
            {
                "featureStoreName": "fs",
                "featureViewName": "cards",
                "featureViewVersion": 1,
                "options": {"includeStatus": True},
                "index": {
                    "name": "PRIMARY",
                    "key_columns": ["card", "ts"],
                    "ranges": [
                        {
                            "lower": {"values": [7], "inclusive": True},
                            "upper": {"values": [7], "inclusive": True},
                        }
                    ],
                    "order": "desc",
                },
                "limit": 2,
            }
        ]

    def test_a_row_the_server_could_not_read_fails_the_scan(self, monkeypatch):
        server, _ = self._server(monkeypatch, [[7, None, None]], ["ERROR"])

        with pytest.raises(FeatureStoreException, match="could not read"):
            server._scan_vectors({"card_id": 7}, limit=1, return_type="list")

    def test_a_limit_is_required(self, monkeypatch):
        server, payloads = self._server(monkeypatch, [])

        with pytest.raises(ValueError, match="needs a limit"):
            server._scan_vectors({"card_id": 7}, return_type="list")
        assert payloads == []

    def test_the_entity_key_is_required(self, monkeypatch):
        server, _ = self._server(monkeypatch, [])

        with pytest.raises(FeatureStoreException, match="Missing entity key 'card'"):
            server._scan_vectors({"other": 7}, limit=1, return_type="list")

    @pytest.mark.parametrize("on_the_join", [False, True])
    def test_a_filtered_view_is_refused(self, monkeypatch, on_the_join):
        server, _ = self._server(monkeypatch, [])
        filtered = self._Query(filter=object())
        server._query = (
            self._Query(joins=[self._Join(filtered)]) if on_the_join else filtered
        )

        with pytest.raises(FeatureStoreException, match="filters"):
            server._scan_vectors({"card_id": 7}, limit=1, return_type="list")

    def test_a_root_without_history_is_refused(self, monkeypatch):
        server, _ = self._server(monkeypatch, [])
        server._root_feature_group.columns = [self._column("card", True)]

        with pytest.raises(FeatureStoreException, match="keeps no history"):
            server._scan_vectors({"card_id": 7}, limit=1, return_type="list")

    def test_a_hash_only_key_names_the_online_config(self, monkeypatch):
        server, _ = self._server(monkeypatch, [])
        error = _rest_error(400)
        error.response.text = "[Scan] Index does not exist. Index: PRIMARY"

        def fail(*_args):
            raise error

        server._rest_client_engine._scan_feature_vectors = fail

        with pytest.raises(FeatureStoreException, match="primary_key_index_type"):
            server._scan_vectors({"card_id": 7}, limit=1, return_type="list")

    def test_an_aggregate_view_is_refused(self, monkeypatch):
        server, payloads = self._server(monkeypatch, [])
        statement = make_statement()
        statement._collect_n = None
        server._ronsql_statements = [statement]

        with pytest.raises(FeatureStoreException, match="aggregations"):
            server._scan_vectors({"card_id": 7}, limit=1, return_type="list")
        assert payloads == []


class TestScanVectorsLimitValidation:
    def make_limit_server(self):
        server = make_server()
        server._which_client_and_ensure_initialised = lambda **kwargs: "sql"

        class _SqlClient:
            def _get_scan_rows(self, entry, limit=None):
                return []

        server._sql_client = _SqlClient()
        return server

    @pytest.mark.parametrize("bad_limit", [0, -1, True, "5", 2.5])
    def test_invalid_limits_rejected(self, bad_limit):
        server = self.make_limit_server()
        with pytest.raises(ValueError, match="positive integer"):
            server._scan_vectors({"user_id": 7}, limit=bad_limit, return_type="list")

    @pytest.mark.parametrize("good_limit", [None, 1, 100])
    def test_valid_limits_accepted(self, good_limit):
        server = self.make_limit_server()
        assert (
            server._scan_vectors({"user_id": 7}, limit=good_limit, return_type="list")
            == []
        )


class TestBatchOverlayConcurrency:
    def test_batch_overlay_preserves_entry_alignment(self):
        server = make_server()
        server._ronsql_statements = [make_statement()]
        server._ronsql_batch_statements = []
        server._rest_client_engine = _StubRestEngine({1: ["user_id", "amount"]})
        server._execute_ronsql_statement = lambda stmt, entry, template=None, **_: [
            {"user_id": entry["user_id"], "amount": float(entry["user_id"]) * 10}
        ]
        entries = [{"user_id": i} for i in range(1, 21)]
        results = server._overlay_ronsql_collect_batch(
            [{"tier": str(i)} for i in range(1, 21)], entries
        )
        for i, result in enumerate(results, start=1):
            assert result["tier"] == str(i)
            assert result["transactions_collect"] == [{"amount": float(i) * 10}]


def make_batch_aggregate_statement(**overrides):
    kwargs = {
        "collect_n": None,
        "collect_feature_name": None,
        "collect_order_by": None,
        "aggregate_window": None,
        "query_ronsql": (
            "SELECT `user_id`, SUM(`amount`) AS `amount_sum` FROM `transactions_1` "
            "WHERE `user_id` IN (?) GROUP BY `user_id`;"
        ),
    }
    kwargs.update(overrides)
    return make_statement(**kwargs)


class TestBatchAggregateGrouping:
    def make_grouping_server(self, monkeypatch, rows, batch_statement=None):
        from hsfs.core import online_store_rest_client_api

        server = make_server()
        server._features = [_Feature("user_id", "bigint")]
        server._ronsql_statements = []
        server._ronsql_batch_statements = [
            batch_statement
            if batch_statement is not None
            else make_batch_aggregate_statement()
        ]
        calls = []

        def fake_execute(api_self, query, database, timeout=None):
            calls.append(query)
            if isinstance(rows, Exception):
                raise rows
            return rows

        monkeypatch.setattr(
            online_store_rest_client_api.OnlineStoreRestClientApi,
            "_execute_ronsql",
            fake_execute,
        )
        return server, calls

    def test_one_grouped_statement_serves_the_batch(self, monkeypatch):
        rows = [
            {"user_id": 1, "amount_sum": 10.0},
            {"user_id": 2, "amount_sum": 20.0},
        ]
        server, calls = self.make_grouping_server(monkeypatch, rows)
        results = [{"tier": "a"}, {"tier": "b"}]
        entries = [{"user_id": 1}, {"user_id": 2}]
        served = server._overlay_batch_aggregates(results, entries)
        assert len(calls) == 1
        assert "IN (1, 2)" in calls[0]
        assert results[0]["amount_sum"] == 10.0
        assert results[1]["amount_sum"] == 20.0
        # the key column itself is not overlaid; served statements are skipped per-entry
        assert "user_id" not in results[0]
        assert served == {0: {0}, 1: {0}}

    def test_equal_keys_of_different_types_share_their_row(self, monkeypatch):
        rows = [{"user_id": 1, "amount_sum": 10.0}]
        server, calls = self.make_grouping_server(monkeypatch, rows)
        results = [{}, {}]

        server._overlay_batch_aggregates(results, [{"user_id": 1}, {"user_id": "1"}])

        assert "IN (1)" in calls[0]
        assert results == [{"amount_sum": 10.0}, {"amount_sum": 10.0}]

    @pytest.mark.parametrize(
        ("type_", "requested", "returned"),
        [
            ("decimal(10,2)", "1.00", 1),
            ("decimal(10,2)", decimal.Decimal("1.00"), 1.0),
            ("double", -0.0, 0.0),
            (
                "timestamp",
                datetime(2026, 1, 1, 0, 0, 0, 5000),
                "2026-01-01 00:00:00.005",
            ),
            ("boolean", True, 1),
            (None, datetime(2026, 1, 1), "2026-01-01 00:00:00"),
            (None, "7", 7),
        ],
    )
    def test_a_row_matches_its_request_in_any_spelling(
        self, monkeypatch, type_, requested, returned
    ):
        rows = [{"user_id": returned, "amount_sum": 10.0}]
        server, _ = self.make_grouping_server(monkeypatch, rows)
        server._features = [_Feature("user_id", type_)]
        results = [{}]

        server._overlay_batch_aggregates(results, [{"user_id": requested}])

        assert results == [{"amount_sum": 10.0}]

    @pytest.mark.parametrize(
        ("requested", "returned"),
        [
            ([7, "7"], 7),
            ([7, "7"], "7"),
            ([datetime(2026, 1, 1), "2026-01-01 00:00:00"], "2026-01-01 00:00:00"),
        ],
    )
    def test_one_entity_spelled_two_ways_in_a_batch_fills_both_entries(
        self, monkeypatch, requested, returned
    ):
        rows = [{"user_id": returned, "amount_sum": 10.0}]
        server, _ = self.make_grouping_server(monkeypatch, rows)
        server._features = [_Feature("user_id", None)]
        results = [{}, {}]

        server._overlay_batch_aggregates(
            results, [{"user_id": value} for value in requested]
        )

        assert results == [{"amount_sum": 10.0}, {"amount_sum": 10.0}]

    def test_the_in_list_byte_cap_counts_utf8_bytes(self):
        ascii_keys = [f"'{'a' * 400}{i}'" for i in range(65)]
        wide_keys = [f"'{'界' * 400}{i}'" for i in range(65)]

        for keys in (ascii_keys, wide_keys):
            for chunk in VectorServer._chunk_ronsql_literals(keys):
                size = sum(len(literal.encode("utf-8")) + 2 for literal in chunk)
                assert size <= VectorServer._RONSQL_IN_MAX_BYTES

    def test_an_empty_window_counts_zero_over_a_null_base_value(self, monkeypatch):
        # with allow_missing the point read returns the aggregate's name with None
        server, _ = self.make_grouping_server(
            monkeypatch,
            [],
            make_batch_aggregate_statement(
                aggregate_feature_names=["amount_count", "amount_sum"]
            ),
        )
        results = [{"amount_count": None, "amount_sum": None}]

        server._overlay_batch_aggregates(results, [{"user_id": 1}])

        assert results == [{"amount_count": 0, "amount_sum": None}]

    def test_grouped_outputs_carry_the_statement_prefix(self, monkeypatch):
        rows = [{"user_id": 1, "amount_sum": 10.0}]
        server, _ = self.make_grouping_server(
            monkeypatch, rows, make_batch_aggregate_statement(prefix="txn_")
        )
        results = [{}]
        server._overlay_batch_aggregates(results, [{"user_id": 1}])
        # with the entity key, which the feature view can select under the prefix
        assert results[0] == {"txn_amount_sum": 10.0, "txn_user_id": 1}

    def test_missing_entity_defers_to_per_entry_pass(self, monkeypatch):
        # LEGACY backend only (no aggregate_feature_names on the statement): GROUP BY
        # omits entities with no rows and the client cannot synthesize their outputs,
        # so ONLY those entries stay uncovered for the per-entry pass
        rows = [{"user_id": 1, "amount_sum": 10.0}]
        server, _ = self.make_grouping_server(monkeypatch, rows)
        results = [{}, {}]
        served = server._overlay_batch_aggregates(
            results, [{"user_id": 1}, {"user_id": 2}]
        )
        assert results[0]["amount_sum"] == 10.0
        assert served == {0: {0}}

    def test_missing_entity_synthesizes_empty_row(self, monkeypatch):
        # With aggregate_feature_names on the statement, an entity the
        # grouped result omits gets its exact empty-window row synthesized (count
        # outputs 0, everything else NULL) and is covered — a sparse batch sends
        # ZERO per-entry retries
        statement = make_batch_aggregate_statement(
            prefix="txn_",
            aggregate_feature_names=["txn_amount_sum", "txn_count"],
        )
        rows = [{"user_id": 1, "amount_sum": 10.0, "count": 3}]
        server, calls = self.make_grouping_server(monkeypatch, rows, statement)
        results = [{}, {}]
        served = server._overlay_batch_aggregates(
            results, [{"user_id": 1}, {"user_id": 2}]
        )
        assert results[0] == {"txn_user_id": 1, "txn_amount_sum": 10.0, "txn_count": 3}
        assert results[1] == {"txn_user_id": 2, "txn_amount_sum": None, "txn_count": 0}
        assert served == {0: {0}, 1: {0}}
        assert len(calls) == 1  # the grouped chunk; no per-entry retries

    def test_begin_finish_matches_direct_overlay(self, monkeypatch):
        # The split submit/finish path used to overlap the base batch
        # read must produce exactly what the one-step overlay produces
        statement = make_batch_aggregate_statement(
            aggregate_feature_names=["amount_sum"],
        )
        rows = [{"user_id": 1, "amount_sum": 10.0}]
        entries = [{"user_id": 1}, {"user_id": 2}]
        server, _ = self.make_grouping_server(monkeypatch, rows, statement)
        begun = server._begin_overlay_ronsql_collect_batch(entries)
        split_results = server._finish_overlay_ronsql_collect_batch(
            begun, [{}, {}], entries
        )
        server2, _ = self.make_grouping_server(monkeypatch, rows, statement)
        direct_results = [{}, {}]
        server2._overlay_batch_aggregates(direct_results, entries)
        assert split_results == direct_results

    def test_composite_key_statement_stays_per_entry(self, monkeypatch):
        statement = make_batch_aggregate_statement(
            prepared_statement_parameters=[
                {"name": "user_id", "index": 1},
                {"name": "region", "index": 2},
            ]
        )
        server, calls = self.make_grouping_server(monkeypatch, [], statement)
        served = server._overlay_batch_aggregates([{}], [{"user_id": 1, "region": 2}])
        assert served == {}
        assert calls == []


class TestAggregatePrefix:
    def test_single_entity_aggregate_outputs_carry_prefix(self):
        statement = make_statement(
            collect_n=None,
            collect_feature_name=None,
            collect_order_by=None,
            prefix="txn_",
            query_ronsql=(
                "SELECT SUM(`amount`) AS `amount_sum` FROM `transactions_1` "
                "WHERE `user_id` = ?;"
            ),
        )
        server = make_server()
        server._ronsql_statements = [statement]
        server._execute_ronsql_statement = lambda stmt, entry, template=None, **_: [
            {"amount_sum": 5.0}
        ]
        vector = server._overlay_ronsql_collect({"tier": "gold"}, {"user_id": 7})
        assert vector["txn_amount_sum"] == 5.0
        assert "amount_sum" not in vector


class TestScanRowsRonsql:
    ROWS = [
        {"user_id": 7, "event_time": f"2026-01-0{day}", "amount": day}
        for day in (3, 2, 1)
    ]

    @pytest.mark.parametrize(
        ("ascending", "amounts"), [(False, [3, 2]), (True, [2, 3])]
    )
    def test_a_limit_keeps_the_most_recent_rows(self, ascending, amounts):
        server = _overlay_server(
            [make_statement(collect_ascending=ascending)], {0: self.ROWS}
        )
        rows = server._scan_rows_ronsql({"user_id": 7}, limit=2)
        assert [row["amount"] for row in rows] == amounts

    def test_multiple_collect_sources_are_refused(self):
        # a flat row list over several collect sources is ambiguous and a global
        # limit would silently drop later sources
        server = _overlay_server(
            [
                make_statement(),
                make_statement(feature_group_id=2, prepared_statement_index=1),
            ],
            {0: self.ROWS, 1: self.ROWS},
        )
        with pytest.raises(FeatureStoreException, match="multiple"):
            server._scan_rows_ronsql({"user_id": 7}, limit=5)

    def test_a_view_without_a_collect_is_refused(self):
        with pytest.raises(FeatureStoreException, match="no collect feature group"):
            _overlay_server([], {})._scan_rows_ronsql({"user_id": 7})


class TestStatementFetch:
    def test_every_statement_with_a_template_is_served_without_a_probe(
        self, monkeypatch
    ):
        from hsfs.core import feature_view_api, online_store_rest_client_api

        server = make_server()
        server._feature_store_id = 1
        server._feature_view_name = "fv"
        server._feature_view_version = 1
        collect = make_statement()
        snowflake = make_snowflake_statement(prepared_statement_index=1)
        regular = make_statement(
            prepared_statement_index=2, collect_n=None, query_ronsql=None
        )
        monkeypatch.setattr(
            feature_view_api.FeatureViewApi,
            "_get_serving_prepared_statement",
            lambda self, *args, **kwargs: [collect, snowflake, regular],
        )
        sent = []
        monkeypatch.setattr(
            online_store_rest_client_api.OnlineStoreRestClientApi,
            "_execute_ronsql",
            lambda self, *args: sent.append(args),
        )

        assert server._get_ronsql_statements() == [collect, snowflake]
        assert server._get_ronsql_batch_statements() == [snowflake]
        assert sent == []


class TestReadErrors:
    def test_a_read_error_propagates(self, monkeypatch):
        from hsfs.client.exceptions import RestAPIError
        from hsfs.core import online_store_rest_client_api

        server = make_server()
        statement = make_statement()
        server._ronsql_statements = [statement]
        error = _rest_error(503)

        def fake_ronsql(api_self, query, database, timeout=None):
            raise error

        monkeypatch.setattr(
            online_store_rest_client_api.OnlineStoreRestClientApi,
            "_execute_ronsql",
            fake_ronsql,
        )
        with pytest.raises(RestAPIError):
            server._overlay_ronsql_collect({}, {"user_id": 7})
        assert server._ronsql_statements == [statement]


class TestUnservableSnowflakeInitGate:
    """A snowflake subtree without servable templates must fail REST init.

    The backend marks every nested-subtree statement with snowflake_template; one
    carrying no templates (mixed INNER/LEFT joins, partial-key hops, ...) cannot be
    served correctly by the typed REST read, so continuing would silently return
    wrong nested features.
    """

    def test_marked_statement_without_templates_raises_guidance(self):
        unservable = make_statement(
            collect_n=None,
            collect_feature_name=None,
            collect_order_by=None,
            query_ronsql=None,
            snowflake_template=True,
            snowflake_templates=None,
        )
        with pytest.raises(FeatureStoreException, match="SQL client"):
            VectorServer._raise_if_unservable_snowflake([unservable])

    def test_statement_with_templates_passes(self):
        VectorServer._raise_if_unservable_snowflake([make_snowflake_statement()])

    def test_a_batch_without_grouped_templates_falls_back_per_entry(self, mocker):
        # a composite root key has single templates only
        server = make_server()
        server._feature_store_id = 1
        server._feature_view_name, server._feature_view_version = "fv", 1
        server._inference_helper_col_name = ["helper"]
        fetch = mocker.patch(
            "hsfs.core.feature_view_api.FeatureViewApi._get_serving_prepared_statement",
            return_value=[
                make_statement(
                    collect_n=None,
                    query_ronsql=None,
                    snowflake_template=True,
                    snowflake_templates=None,
                )
            ],
        )

        assert server._get_ronsql_batch_statements() == []
        assert fetch.call_args.kwargs["feature_vector_with_inference_helpers"] is True

    def test_old_backend_statement_without_marker_passes(self):
        # an old backend never sets the marker without templates: no false failures
        VectorServer._raise_if_unservable_snowflake([make_statement(query_ronsql=None)])


class TestSharedRonsqlPool:
    def test_task_results_preserve_item_order(self):
        import time

        def slow_first(item):
            if item == 0:
                time.sleep(0.05)
            return item * 10

        results = make_server()._run_ronsql_tasks(slow_first, [0, 1, 2, 3])
        assert results == [0, 10, 20, 30]

    def test_single_item_runs_inline(self):
        import threading as threading_module

        caller = threading_module.current_thread().name
        seen = []
        make_server()._run_ronsql_tasks(
            lambda item: seen.append(threading_module.current_thread().name), [1]
        )
        assert seen == [caller]

    def test_exceptions_surface_in_item_order(self):
        def fail_on_two(item):
            if item == 2:
                raise ValueError("two")
            if item == 1:
                raise KeyError("one")
            return item

        with pytest.raises(KeyError):
            make_server()._run_ronsql_tasks(fail_on_two, [0, 1, 2])


class TestBoundedRonsqlSubmission:
    """Task waves keep at most a bounded window of futures outstanding."""

    def test_order_preserved_beyond_outstanding_bound(self):
        server = make_server()
        items = list(range(VectorServer._RONSQL_MAX_OUTSTANDING * 3 + 7))
        results = server._run_ronsql_tasks(lambda item: item * 2, items)
        assert results == [item * 2 for item in items]

    def test_failure_stops_the_wave(self):
        server = make_server()

        def boom(item):
            if item == 5:
                raise ValueError("boom")
            return item

        with pytest.raises(ValueError, match="boom"):
            server._run_ronsql_tasks(boom, list(range(200)))


class TestRonsqlWaveOverlap:
    """A wave submits before the finisher, one item included."""

    def test_single_item_starts_before_finish(self):
        import threading as threading_module

        started = threading_module.Event()
        release = threading_module.Event()

        def task(item):
            started.set()
            release.wait(5)
            return item * 3

        finish = make_server()._start_ronsql_tasks(task, [7])
        # The ordinary batch shape is exactly one grouped task. It has to be running
        # while the caller does its base read, not waiting for finish().
        assert started.wait(5), "single-item wave did not start before finish()"
        release.set()
        assert finish() == [21]

    def test_wave_runs_off_the_calling_thread(self):
        import threading as threading_module

        caller = threading_module.current_thread().name
        seen = []
        finish = make_server()._start_ronsql_tasks(
            lambda item: seen.append(threading_module.current_thread().name), [1]
        )
        finish()
        assert seen and seen[0] != caller


class TestRonsqlCompletionDrivenReplenishment:
    """A slow early call must not idle the workers behind it."""

    def test_later_items_are_submitted_before_a_slow_first_completes(self):
        import threading as threading_module

        server = make_server()
        release_first = threading_module.Event()
        tail_reached = threading_module.Event()
        # one more item than the outstanding window, so the last one can only be
        # submitted after some earlier item completes
        items = list(range(server._RONSQL_MAX_OUTSTANDING + 1))
        last = items[-1]

        def task(item):
            if item == 0:
                # Blocks until the test releases it. No timeout: a timeout here would
                # let item 0 finish on its own and the tail be submitted late, which
                # makes the assertion below a race rather than a proof.
                release_first.wait(60)
            elif item == last:
                tail_reached.set()
            return item

        finish = server._start_ronsql_tasks(task, items)
        drain = threading_module.Thread(target=finish)
        drain.start()
        try:
            # With submission-order draining the tail waits on item 0, which is still
            # blocked; with completion-driven replenishment the fast items free a slot
            # immediately and the tail runs.
            assert tail_reached.wait(5), "tail task never submitted while item 0 ran"
        finally:
            release_first.set()
            drain.join(30)

    def test_lowest_failing_index_is_raised_not_the_first_observed(self):
        import threading as threading_module

        server = make_server()
        late = threading_module.Event()

        def task(item):
            if item == 0:
                # completes last, but owns the lowest index
                late.wait(5)
                raise KeyError("zero")
            if item == 3:
                late.set()
                raise ValueError("three")
            return item

        with pytest.raises(KeyError):
            server._start_ronsql_tasks(task, [0, 1, 2, 3])()


class TestRonsqlProcessWideAdmission:
    """Queued-or-running calls are bounded across the process."""

    def test_concurrent_waves_cannot_exceed_the_process_bound(self, monkeypatch):
        import threading as threading_module

        server = make_server()
        monkeypatch.setattr(VectorServer, "_RONSQL_MAX_INFLIGHT", 8, raising=False)
        monkeypatch.setattr(
            VectorServer,
            "_RONSQL_INFLIGHT_SLOTS",
            threading_module.BoundedSemaphore(8),
            raising=False,
        )
        release = threading_module.Event()
        saturated = threading_module.Event()
        live = {"now": 0, "peak": 0}
        guard = threading_module.Lock()

        def task(item):
            with guard:
                live["now"] += 1
                live["peak"] = max(live["peak"], live["now"])
                if live["now"] >= 8:
                    saturated.set()
            release.wait(10)
            with guard:
                live["now"] -= 1
            return item

        waves = [server._start_ronsql_tasks(task, list(range(40))) for _ in range(3)]
        try:
            # Wait for the bound to be reached, so the assertion is not trivially true
            # before any task has run. Admission is process-wide, so three waves of 40
            # cannot put more than the bound in flight between them.
            assert saturated.wait(10), f"never saturated, peak={live['peak']}"
            assert live["peak"] == 8
        finally:
            release.set()
            # Under an 8-slot bound the later waves admitted zero items at begin, so
            # this also proves the finisher drives their submission rather than
            # returning a list of Nones (the bug the while-inflight loop had).
            for wave in waves:
                assert wave() == list(range(40))

    def test_wave_admitted_nothing_at_begin_still_produces_results(self, monkeypatch):
        import threading as threading_module

        server = make_server()
        slots = threading_module.BoundedSemaphore(2)
        monkeypatch.setattr(VectorServer, "_RONSQL_MAX_INFLIGHT", 2, raising=False)
        monkeypatch.setattr(
            VectorServer, "_RONSQL_INFLIGHT_SLOTS", slots, raising=False
        )

        # Exhaust every slot before the wave begins: begin's non-blocking admission
        # gets nothing, which used to make finish() return [None, None, None].
        slots.acquire()
        slots.acquire()
        finish = server._start_ronsql_tasks(lambda item: item * 2, [1, 2, 3])

        def free_slots_soon():
            slots.release()
            slots.release()

        threading_module.Timer(0.2, free_slots_soon).start()
        assert finish() == [2, 4, 6]

    def test_slots_are_released_when_a_task_raises(self):
        server = make_server()
        before = server._RONSQL_INFLIGHT_SLOTS._value

        def boom(item):
            raise ValueError("boom")

        with pytest.raises(ValueError, match="boom"):
            server._start_ronsql_tasks(boom, [1, 2, 3])()
        assert server._RONSQL_INFLIGHT_SLOTS._value == before


def _overlay_server(statements, rows, features=()):
    """A REST server whose RonSQL statements return `rows[statement index]`."""
    server = make_server()
    server._features = list(features)
    server._ronsql_statements = statements
    server._execute_ronsql_statement = lambda stmt, entry, template=None, **_: rows[
        stmt.prepared_statement_index
    ]
    return server


class TestStatementsWithoutTemplate:
    """The backend sends no RonSQL for what RonSQL would answer wrongly."""

    @pytest.mark.parametrize(
        "statement",
        [
            {"collect_n": 3},
            {
                "collect_n": None,
                "collect_feature_name": None,
                "aggregate_feature_names": ["amount_sum"],
            },
        ],
    )
    def test_rest_is_refused_with_guidance(self, monkeypatch, statement):
        from hsfs.core import feature_view_api

        server = make_server()
        server._feature_store_id = 1
        server._feature_view_name = "fv"
        server._feature_view_version = 1
        monkeypatch.setattr(
            feature_view_api.FeatureViewApi,
            "_get_serving_prepared_statement",
            lambda self, *args, **kwargs: [
                make_statement(query_ronsql=None, **statement)
            ],
        )
        with pytest.raises(FeatureStoreException, match="force_sql_client=True"):
            server._get_ronsql_statements()


class TestHistoryKeys:
    def test_a_prefixed_history_returns_its_selected_key(self):
        aggregate = make_statement(
            prefix="t_",
            collect_n=None,
            collect_feature_name=None,
            collect_order_by=None,
            aggregate_feature_names=["t_amount_sum"],
        )
        server = _overlay_server([aggregate], {0: [{"amount_sum": 3.0}]})
        assert server._overlay_ronsql_collect({"t_user_id": None}, {"user_id": 7}) == {
            "t_user_id": 7,
            "t_amount_sum": 3.0,
        }


class TestSameFeatureGroupTwice:
    def test_a_served_aggregate_does_not_hide_the_collect(self):
        # both joins read feature group 1 without a prefix; only the index tells them apart
        collect = make_statement(prepared_statement_index=1)
        server = _overlay_server(
            [collect], {1: [{"amount": 1.0, "event_time": "2026-01-01 00:00:00"}]}
        )
        server._serving_keys = []
        vector = server._overlay_ronsql_collect({}, {"user_id": 7}, skip=frozenset({0}))
        assert len(vector["transactions_collect"]) == 1


class TestSnowflakeDates:
    def test_dates_and_binaries_are_decoded(self):
        from datetime import date

        server = _overlay_server(
            [make_snowflake_statement()],
            {0: [{"r_opened": "2026-01-02", "r_code": "AQI=", "r_name": "2026-01-02"}]},
            [
                _Feature("r_opened", "date"),
                _Feature("r_code", "binary"),
                _Feature("r_name", "string"),
            ],
        )
        assert server._overlay_ronsql_collect({}, {"user_id": 1}) == {
            "r_opened": date(2026, 1, 2),
            "r_code": b"\x01\x02",
            "r_name": "2026-01-02",
        }


class TestNestedInferenceHelpers:
    @pytest.mark.parametrize("batch", [False, True])
    def test_rest_reads_them_from_the_snowflake_statement(self, batch):
        server = _overlay_server(
            [
                make_snowflake_statement(),
                # a history has no helpers, so it is not read
                make_statement(prepared_statement_index=1),
            ],
            {0: [{"r_name": "emea", "r_other": 1}]},
        )
        server._inference_helper_col_name = ["tier", "r_name", "seen"]
        server._feature_to_handle_if_rest = {"seen"}
        server._return_feature_value_handlers = {
            "seen": server._handle_timestamp_based_on_dtype
        }
        server._untransformed_feature_vector_col_name = []
        server._which_client_and_ensure_initialised = lambda *args: "rest"

        class _Engine:
            RETURN_TYPE_FEATURE_VALUE_DICT = "dict"

            def _get_single_feature_vector(self, *args, **kwargs):
                return {"tier": "gold", "r_name": None, "seen": "2026-01-02 03:04:05"}

            def _get_batch_feature_vectors(self, entries, **kwargs):
                return [self._get_single_feature_vector() for _ in entries]

        server._rest_client_engine = _Engine()
        expected = {
            "tier": "gold",
            "r_name": "emea",
            "seen": datetime(2026, 1, 2, 3, 4, 5),
        }
        if batch:
            entries = [{"user_id": 1}, {"user_id": 2}]
            helpers = server._get_inference_helpers(entries, "dict", True, False)
            assert helpers == [expected, expected]
        else:
            helpers = server._get_inference_helper({"user_id": 1}, "dict", True, False)
            assert helpers == expected


class TestScanVectorsRows:
    def test_rest_rows_are_decoded(self):
        statement = make_statement(prefix="t_")
        server = _overlay_server(
            [statement],
            {0: [{"user_id": 7, "event_time": "2026-01-02 03:04:05", "amount": 1.5}]},
            [
                _Feature(
                    "t_transactions_collect",
                    "array<struct<event_time:timestamp,amount:decimal(10,2)>>",
                )
            ],
        )
        import decimal

        assert server._scan_rows_ronsql({"user_id": 7}) == [
            {
                "user_id": 7,
                "event_time": datetime(2026, 1, 2, 3, 4, 5),
                "amount": decimal.Decimal("1.5"),
            }
        ]


class TestNumpyOfCollectedFeatures:
    ROWS = [[1, [{"amount": 1.0}, {"amount": 2.0}]], [2, []]]

    def test_a_collected_feature_is_one_element(self):
        single = VectorServer._to_numpy(self.ROWS[0], batch=False)
        assert single.shape == (2,)
        assert single[1] == self.ROWS[0][1]
        batch = VectorServer._to_numpy(self.ROWS, batch=True)
        assert batch.shape == (2, 2)
        assert batch[1, 1] == []

    def test_plain_vectors_keep_their_type(self):
        assert VectorServer._to_numpy([1.0, 2.0], batch=False).dtype == float
        assert VectorServer._to_numpy([[1.0, 2.0]], batch=True).shape == (1, 2)


class TestKeyTypeFromTheStatement:
    def test_the_parameter_types_the_key(self):
        statement = ServingPreparedStatement.from_response_json(
            {
                "count": 1,
                "items": [
                    {
                        "featureGroupId": 1,
                        "preparedStatementIndex": 0,
                        "preparedStatementParameters": [
                            {"name": "user_id", "index": 1, "type": "bigint"}
                        ],
                        "queryRonsql": "SELECT `a` FROM `t` WHERE `user_id` = ?;",
                    }
                ],
            }
        )[0]
        server = make_server()
        assert (
            server._substitute_ronsql_template(statement, {"user_id": "7"})
            == "SELECT `a` FROM `t` WHERE `user_id` = 7;"
        )


class TestOverlayValues:
    """RonSQL prints a whole-number float without a fraction, and a date as a string."""

    FEATURES = (("amount_sum", "double"), ("day_max", "date"), ("count", "bigint"))

    def _rows(self, **key):
        return [{**key, "amount_sum": 5, "day_max": "2026-01-02", "count": 2}]

    def _check(self, vector):
        from datetime import date

        assert vector == {"amount_sum": 5.0, "day_max": date(2026, 1, 2), "count": 2}
        assert type(vector["amount_sum"]) is float
        assert type(vector["count"]) is int

    def test_single_aggregate(self):
        statement = make_statement(
            collect_n=None, aggregate_feature_names=["amount_sum", "day_max", "count"]
        )
        server = _overlay_server(
            [statement], {0: self._rows()}, [_Feature(*f) for f in self.FEATURES]
        )
        self._check(server._overlay_ronsql_collect({}, {"user_id": 1}))

    def test_grouped_aggregate(self, monkeypatch):
        server, _ = TestBatchAggregateGrouping().make_grouping_server(
            monkeypatch, self._rows(user_id=1)
        )
        server._features = [_Feature(*f) for f in self.FEATURES]
        results = [{}]
        server._overlay_batch_aggregates(results, [{"user_id": 1}])
        self._check(results[0])

    def test_collected_struct(self):
        server = _overlay_server(
            [make_statement()],
            {0: [{"event_time": "2026-01-01 00:00:00", "amount": 5}]},
            [
                _Feature(
                    "transactions_collect",
                    "array<struct<event_time:timestamp,amount:double>>",
                )
            ],
        )
        vector = server._overlay_ronsql_collect({}, {"user_id": 1})
        amount = vector["transactions_collect"][0]["amount"]
        assert (amount, type(amount)) == (5.0, float)


class TestCaseInsensitiveKeys:
    """The collation of a string key can return the row of `ABC` for `abc`."""

    @pytest.mark.parametrize("entries", [["abc"], ["abc", "ABC"]])
    def test_the_entry_is_left_to_the_per_entry_read(self, monkeypatch, entries):
        rows = [{"user_id": "ABC", "amount_sum": 10.0}]
        server, _ = TestBatchAggregateGrouping().make_grouping_server(monkeypatch, rows)
        server._features = [_Feature("user_id", "string")]
        results = [{} for _ in entries]
        served = server._overlay_batch_aggregates(
            results, [{"user_id": key} for key in entries]
        )
        assert 0 not in served
        assert results[0] == {}
        assert all(served[i] == {0} for i in range(1, len(entries)))


class TestInnerNestedMiss:
    """An all-INNER nested join has no row for an entity with a missing hop, as in the SQL client."""

    STATEMENT = {"snowflake_root_features": ["tier"]}

    def test_single(self):
        server = _overlay_server([make_snowflake_statement(**self.STATEMENT)], {0: []})
        assert server._overlay_ronsql_collect(
            {"tier": "gold", "label": 1}, {"user_id": 1}
        ) == {"label": 1}

    def test_batch(self, monkeypatch):
        from hsfs.core import online_store_rest_client_api

        server = make_server()
        server._features = [_Feature("user_id", "bigint")]
        server._ronsql_batch_statements = [
            make_snowflake_statement(
                snowflake_templates=["SELECT 1 FROM t WHERE k IN (?)"], **self.STATEMENT
            )
        ]
        monkeypatch.setattr(
            online_store_rest_client_api.OnlineStoreRestClientApi,
            "_execute_ronsql",
            lambda *_, **__: [{"user_id": 1, "r_region_name": "emea"}],
        )
        results = [{"tier": "gold"}, {"tier": "silver", "label": 1}]
        served = server._overlay_batch_aggregates(
            results, [{"user_id": 1}, {"user_id": 2}]
        )
        assert results == [{"tier": "gold", "r_region_name": "emea"}, {"label": 1}]
        assert served == {0: {0}, 1: {0}}


class TestUnprefixedHistoryKey:
    @pytest.mark.parametrize(("feature_group_id", "served"), [(1, True), (2, False)])
    def test_only_the_key_the_view_selects_is_returned(self, feature_group_id, served):
        feature = _Feature("user_id", "bigint")
        feature.feature_group = types.SimpleNamespace(id=feature_group_id)
        aggregate = make_statement(
            collect_n=None, aggregate_feature_names=["amount_sum"]
        )
        server = _overlay_server([aggregate], {0: [{"amount_sum": 3.0}]}, [feature])
        # joined on a key of another name
        server._serving_keys = [
            types.SimpleNamespace(
                feature_name="user_id", required_serving_key="cc_num", join_index=0
            )
        ]
        vector = server._overlay_ronsql_collect({}, {"cc_num": 7})
        assert vector == {"amount_sum": 3.0, **({"user_id": 7} if served else {})}


class TestOverlayDeadline:
    def test_a_request_gets_the_time_left_of_the_read(self, monkeypatch):
        from hsfs.core import online_store_rest_client_api

        timeouts = []

        def fake_execute(api_self, query, database, timeout=None):
            timeouts.append(timeout)
            return []

        monkeypatch.setattr(
            online_store_rest_client_api.OnlineStoreRestClientApi,
            "_execute_ronsql",
            fake_execute,
        )
        server = _overlay_server([make_statement()], {})
        del server._execute_ronsql_statement
        server._overlay_ronsql_collect(
            {}, {"user_id": 1}, deadline=time.monotonic() + 30
        )
        server._overlay_ronsql_collect({}, {"user_id": 1})
        assert 0 < timeouts[0] <= 30
        assert timeouts[1] is None


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
@pytest.mark.filterwarnings("ignore:.*fork.*:DeprecationWarning")
def test_the_pool_works_in_a_forked_child():
    server = make_server()
    assert server._start_ronsql_tasks(lambda item: item, [1, 2])() == [1, 2]
    pid = os.fork()
    if pid == 0:
        status = 1
        try:
            finish = server._start_ronsql_tasks(lambda item: item, [1, 2])
            status = 0 if finish(time.monotonic() + 5) == [1, 2] else 1
        finally:
            os._exit(status)
    assert os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == 0
