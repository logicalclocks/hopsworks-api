#
#   Copyright 2025 Hopsworks AB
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
import os
import sys
import types
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest import mock

import pandas as pd
import pyarrow as pa
import pytest
from hopsworks_common.client.exceptions import FeatureStoreException
from hsfs.core.delta_engine import DeltaEngine
from hsfs.feature_group_commit import FeatureGroupCommit

from tests import util


class _FakeType:
    """A Spark-data-type stand-in: a struct carries `.fields`, else a leaf."""

    def __init__(self, children=None):
        if children is not None:
            self.fields = [_FakeField(name, None) for name in children]


class _FakeField:
    def __init__(self, name, children):
        self.name = name
        self.dataType = _FakeType(children)


class _FakeSchema:
    def __init__(self, fields):
        self.fields = [_FakeField(name, children) for name, children in fields]


def _fake_schema(fields):
    """Build a schema stand-in from (name, children) pairs.

    `children=None` is a scalar leaf; a list of names is a struct with those
    (leaf) fields, so the flattened statistics ordinal can be exercised.
    """
    return _FakeSchema(fields)


def _make_fg(location: str):
    fg = mock.MagicMock()
    fg.location = location
    fg.name = "fg"
    fg.version = 1
    # Non-partitioned and unclustered by default so grain materialization and
    # the clustered-writer guards short-circuit; tests set these explicitly.
    fg.partitioned_by = None
    fg.clustered_by = None
    return fg


def _patch_apis(
    mocker,
    lb_domain: str = None,
    username: str = None,
    datanode_lb: str = None,
    namenode_lb: str = None,
):
    # variable_api mock
    var_api = mocker.Mock()

    # Configure per-service responses if provided; else fallback to lb_domain or error
    def _lb_side_effect(service: str):
        if service == "datanode" and datanode_lb is not None:
            return datanode_lb
        if service == "namenode" and namenode_lb is not None:
            return namenode_lb
        if lb_domain is not None:
            return lb_domain
        raise FeatureStoreException("no lb")

    var_api._get_loadbalancer_external_domain.side_effect = _lb_side_effect
    mocker.patch("hsfs.core.variable_api.VariableApi", return_value=var_api)

    # project_api mock
    proj_api = mocker.Mock()
    if username is not None:
        proj_api._get_user_info.return_value = {"username": username}
    else:
        proj_api._get_user_info.return_value = {}
    mocker.patch("hopsworks_common.core.project_api.ProjectApi", return_value=proj_api)

    return var_api, proj_api


def _patch_client(
    mocker, is_external: bool, project_name: str = "proj", certs: str = "/pems"
):
    client = mocker.Mock()
    client._is_external.return_value = is_external
    client.project_name = project_name
    client._get_certs_folder.return_value = certs
    mocker.patch("hopsworks_common.client._get_instance", return_value=client)
    return client


def _force_missing_delta_spark(monkeypatch):
    import builtins

    original_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name == "delta.tables":
            raise ImportError("missing delta-spark")
        return original_import(name, *args, **kwargs)

    for mod in ("delta", "delta.tables"):
        if mod in sys.modules:
            monkeypatch.delitem(sys.modules, mod, raising=False)
    monkeypatch.setattr(builtins, "__import__", fake_import)


def _force_missing_deltalake(monkeypatch):
    import builtins

    original_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name.startswith("deltalake"):
            raise ImportError("missing deltalake")
        return original_import(name, *args, **kwargs)

    for mod in ("deltalake", "deltalake.exceptions"):
        if mod in sys.modules:
            monkeypatch.delitem(sys.modules, mod, raising=False)
    monkeypatch.setattr(builtins, "__import__", fake_import)


def _patch_deltalake_modules(mocker, monkeypatch, table_factory):
    table_not_found_error = type("TableNotFoundError", (Exception,), {})
    fake_deltalake = types.ModuleType("deltalake")
    fake_deltalake.__path__ = []
    fake_deltalake.DeltaTable = table_factory
    fake_deltalake.write_deltalake = mocker.Mock()

    fake_exceptions = types.ModuleType("deltalake.exceptions")
    fake_exceptions.TableNotFoundError = table_not_found_error
    fake_deltalake.exceptions = fake_exceptions

    monkeypatch.setitem(sys.modules, "deltalake", fake_deltalake)
    monkeypatch.setitem(sys.modules, "deltalake.exceptions", fake_exceptions)

    return fake_deltalake, table_not_found_error


class TestDeltaEngine:
    def test_setup_delta_rs_internal_noop(self, mocker, monkeypatch):
        # Arrange
        _patch_client(mocker, is_external=False)
        var_api, proj_api = _patch_apis(
            mocker, lb_domain="dn.example.com", username="u"
        )
        fg = _make_fg("hopsfs://nn:8020/projects/p1")

        # Act
        DeltaEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=fg,
            spark_session=None,
            spark_context=None,
        )

        # Assert
        # internal -> no LB lookups performed during setup
        var_api._get_loadbalancer_external_domain.assert_not_called()
        proj_api._get_user_info.assert_not_called()

    def test_setup_delta_rs_external_success(self, mocker, monkeypatch):
        # Arrange
        cl = _patch_client(
            mocker, is_external=True, project_name="prj", certs="/tmp/pems"
        )
        _patch_apis(mocker, lb_domain="dn.example.com", username="user1")
        fg = _make_fg("hopsfs://nn:8020/projects/p1")

        # Act
        DeltaEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=fg,
            spark_session=None,
            spark_context=None,
        )

        # Assert
        # env should be set
        assert os.environ["PEMS_DIR"] == "/tmp/pems"
        assert os.environ["HOPSFS_CLOUD_DATANODE_HOSTNAME_OVERRIDE"] == "dn.example.com"
        assert os.environ["LIBHDFS_DEFAULT_USER"] == f"{cl.project_name}__user1"

    def test_setup_delta_rs_external_no_datanode_lb(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=True)
        _patch_apis(mocker, lb_domain=None, username="user1")
        fg = _make_fg("hopsfs://nn:8020/projects/p1")

        # Act & Assert
        with pytest.raises(FeatureStoreException) as e:
            DeltaEngine(
                feature_store_id=1,
                feature_store_name="fs",
                feature_group=fg,
                spark_session=None,
                spark_context=None,
            )
        assert "datanode load balancer" in str(e.value)

    def test_setup_delta_rs_external_empty_datanode_lb(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=True)
        _patch_apis(mocker, datanode_lb="", username="user1")
        fg = _make_fg("hopsfs://nn:8020/projects/p1")

        # Act & Assert
        with pytest.raises(FeatureStoreException) as e:
            DeltaEngine(
                feature_store_id=1,
                feature_store_name="fs",
                feature_group=fg,
                spark_session=None,
                spark_context=None,
            )
        assert "datanode load balancer" in str(e.value)
        assert "contact your system administrator" in str(e.value.__cause__)

    @pytest.mark.parametrize("spark_context", [mock.Mock(), None])
    def test_setup_delta_rs_external_spark_skipped(self, mocker, spark_context):
        # Arrange
        cl = _patch_client(mocker, is_external=True)
        var_api, proj_api = _patch_apis(mocker, lb_domain=None, username="user1")
        fg = _make_fg("hopsfs://nn:8020/projects/p1")

        # Act
        DeltaEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=fg,
            spark_session=mock.Mock(),
            spark_context=spark_context,
        )

        # Assert
        cl._get_certs_folder.assert_not_called()
        var_api._get_loadbalancer_external_domain.assert_not_called()
        proj_api._get_user_info.assert_not_called()

    def test_setup_delta_rs_external_no_username(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=True, project_name="prj")
        _patch_apis(mocker, lb_domain="dn.example.com", username=None)
        fg = _make_fg("hopsfs://nn:8020/projects/p1")

        # Act & Assert
        with pytest.raises(FeatureStoreException) as e:
            DeltaEngine(
                feature_store_id=1,
                feature_store_name="fs",
                feature_group=fg,
                spark_session=None,
                spark_context=None,
            )
        assert "Cannot get user name" in str(e.value)

    def test_get_delta_rs_location_internal(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        _patch_apis(mocker, lb_domain="nn.example.com", username="user1")
        fg = _make_fg("hopsfs://nn:8020/projects/p1")
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act
        loc = engine._get_delta_rs_location()

        # Assert
        assert loc == "hdfs://nn:8020/projects/p1"

    def test_get_delta_rs_location_external_success(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=True)
        _patch_apis(mocker, lb_domain="nn.lb.example.com", username="user1")
        fg = _make_fg("hopsfs://nn:8020/projects/p1")
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act
        loc = engine._get_delta_rs_location()

        # Assert
        assert loc == "hdfs://nn.lb.example.com:8020/projects/p1"

    def test_get_delta_rs_location_external_error(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=True)
        # Allow _setup_delta_rs to succeed (needs datanode), but fail on namenode during location
        _patch_apis(
            mocker,
            username="user1",
            datanode_lb="dn.example.com",
            namenode_lb=None,
        )
        fg = _make_fg("hopsfs://nn:8020/projects/p1")
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act & Assert
        with pytest.raises(FeatureStoreException) as e:
            engine._get_delta_rs_location()
        assert "namenode load balancer" in str(e.value)

    def test_get_delta_rs_location_external_empty_namenode_lb(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=True)
        _patch_apis(
            mocker,
            username="user1",
            datanode_lb="dn.example.com",
            namenode_lb="",
        )
        fg = _make_fg("hopsfs://nn:8020/projects/p1")
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act & Assert
        with pytest.raises(FeatureStoreException) as e:
            engine._get_delta_rs_location()
        assert "namenode load balancer" in str(e.value)
        assert "contact your system administrator" in str(e.value.__cause__)

    def test_setup_delta_read_opts_snapshot_query(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)
        alias = mock.Mock()
        alias.left_feature_group_end_timestamp = None
        alias.left_feature_group_end_version = None
        alias.left_feature_group_start_timestamp = None

        # Act
        result = engine._setup_delta_read_opts(alias, None)

        # Assert
        assert result == {}

    def test_setup_delta_read_opts_time_travel_query(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)
        alias = mock.Mock()
        alias.left_feature_group_end_timestamp = 1234567890
        alias.left_feature_group_end_version = None
        alias.left_feature_group_start_timestamp = None
        mocker.patch("hsfs.util._get_delta_datestr_from_timestamp", return_value="t")

        # Act
        result = engine._setup_delta_read_opts(alias, None)

        # Assert
        assert result == {engine.DELTA_QUERY_TIME_TRAVEL_AS_OF_INSTANT: "t"}

    def test_setup_delta_read_opts_merges_options(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)
        alias = mock.Mock()
        alias.left_feature_group_end_timestamp = 1234567890
        alias.left_feature_group_end_version = None
        alias.left_feature_group_start_timestamp = None
        mocker.patch("hsfs.util._get_delta_datestr_from_timestamp", return_value="t")

        # Act
        opts = engine._setup_delta_read_opts(alias, read_options={"k": "v"})

        # Assert
        assert opts[engine.DELTA_QUERY_TIME_TRAVEL_AS_OF_INSTANT] == "t"
        assert opts["k"] == "v"

    @staticmethod
    def _cdf_alias(start, end, end_version=None):
        alias = mock.Mock()
        alias.left_feature_group_start_timestamp = start
        alias.left_feature_group_end_timestamp = end
        alias.left_feature_group_end_version = end_version
        return alias

    def test_setup_delta_read_opts_cdf_end_at_a_delta_rs_commit_time_includes_that_commit(
        self, mocker
    ):
        # Delta resolves an endingTimestamp against the commit file time, which follows a delta-rs commit's recorded commitInfo time, so v1's recorded time resolved to v0.
        _patch_client(mocker, is_external=False)
        engine = DeltaEngine(1, "fs", _make_fg("hopsfs://nn:8020/p"), None, None)
        mocker.patch.object(
            engine,
            "_get_delta_commits",
            return_value=[(0, 1765836988000), (1, 1765838089000)],
        )

        result = engine._setup_delta_read_opts(
            self._cdf_alias(1765800000000, 1765838089000), "hopsfs://nn:8020/p"
        )

        assert result == {
            "readChangeFeed": "true",
            "startingVersion": 0,
            "endingVersion": 1,
        }

    def test_setup_delta_read_opts_cdf_end_uses_the_backend_table_version(self, mocker):
        _patch_client(mocker, is_external=False)
        engine = DeltaEngine(1, "fs", _make_fg("hopsfs://nn:8020/p"), None, None)
        mocker.patch.object(engine, "_delta_starting_version", return_value=2)
        resolve = mocker.patch.object(engine, "_delta_resolve_version")

        result = engine._setup_delta_read_opts(
            self._cdf_alias(1000, 5000, end_version=5), "hopsfs://nn:8020/p"
        )

        assert result == {
            "readChangeFeed": "true",
            "startingVersion": 2,
            "endingVersion": 5,
        }
        resolve.assert_not_called()

    def test_setup_delta_read_opts_cdf_start_is_exclusive(self, mocker):
        # the backend counts the commits after the start, so a commit recorded at the start is out of the window
        _patch_client(mocker, is_external=False)
        engine = DeltaEngine(1, "fs", _make_fg("hopsfs://nn:8020/p"), None, None)
        mocker.patch.object(
            engine,
            "_get_delta_commits",
            return_value=[(0, 1000), (1, 2000), (2, 3000)],
        )

        at_commit = engine._setup_delta_read_opts(
            self._cdf_alias(2000, 3000), "hopsfs://nn:8020/p"
        )
        between_commits = engine._setup_delta_read_opts(
            self._cdf_alias(1500, 3000), "hopsfs://nn:8020/p"
        )

        assert at_commit["startingVersion"] == 2
        assert between_commits["startingVersion"] == 1

    def test_setup_delta_read_opts_cdf_start_past_the_end_reads_the_end_commit(
        self, mocker
    ):
        _patch_client(mocker, is_external=False)
        engine = DeltaEngine(1, "fs", _make_fg("hopsfs://nn:8020/p"), None, None)
        mocker.patch.object(engine, "_delta_starting_version", return_value=3)

        result = engine._setup_delta_read_opts(
            self._cdf_alias(2050, 2100, end_version=2), "hopsfs://nn:8020/p"
        )

        assert result["startingVersion"] == 2
        assert result["endingVersion"] == 2

    def test_setup_delta_read_opts_cdf_without_an_end_starts_at_most_at_the_latest_version(
        self, mocker
    ):
        _patch_client(mocker, is_external=False)
        engine = DeltaEngine(1, "fs", _make_fg("hopsfs://nn:8020/p"), None, None)
        mocker.patch.object(
            engine, "_get_delta_commits", return_value=[(0, 1000), (1, 2000)]
        )

        result = engine._setup_delta_read_opts(
            self._cdf_alias(2050, None), "hopsfs://nn:8020/p"
        )

        assert result == {"readChangeFeed": "true", "startingVersion": 1}

    def test_setup_delta_read_opts_cdf_unreadable_log_uses_timestamps(self, mocker):
        _patch_client(mocker, is_external=False)
        engine = DeltaEngine(1, "fs", _make_fg("hopsfs://nn:8020/p"), None, None)
        mocker.patch.object(engine, "_get_delta_commits", return_value=None)
        mocker.patch("hsfs.util._get_delta_datestr_from_timestamp", return_value="t")

        with_end = engine._setup_delta_read_opts(
            self._cdf_alias(1000, 5000), "hopsfs://nn:8020/p"
        )
        without_end = engine._setup_delta_read_opts(
            self._cdf_alias(1000, None), "hopsfs://nn:8020/p"
        )

        assert with_end == {
            "readChangeFeed": "true",
            "startingTimestamp": "t",
            "endingTimestamp": "t",
        }
        assert without_end == {"readChangeFeed": "true", "startingTimestamp": "t"}

    def test_setup_delta_read_opts_cdf_resolves_each_bound_on_its_own(self, mocker):
        _patch_client(mocker, is_external=False)
        engine = DeltaEngine(1, "fs", _make_fg("hopsfs://nn:8020/p"), None, None)
        mocker.patch("hsfs.util._get_delta_datestr_from_timestamp", return_value="t")
        mocker.patch.object(engine, "_delta_resolve_version", return_value=None)
        starting = mocker.patch.object(
            engine, "_delta_starting_version", return_value=None
        )

        unresolved_start = engine._setup_delta_read_opts(
            self._cdf_alias(1000, 5000, end_version=4), "hopsfs://nn:8020/p"
        )
        starting.return_value = 2
        unresolved_end = engine._setup_delta_read_opts(
            self._cdf_alias(1000, 5000), "hopsfs://nn:8020/p"
        )

        assert unresolved_start == {
            "readChangeFeed": "true",
            "startingTimestamp": "t",
            "endingVersion": 4,
        }
        assert unresolved_end == {
            "readChangeFeed": "true",
            "startingVersion": 2,
            "endingTimestamp": "t",
        }

    def test_setup_delta_read_opts_cdf_user_bounds_replace_both_of_ours(self, mocker):
        _patch_client(mocker, is_external=False)
        engine = DeltaEngine(1, "fs", _make_fg("hopsfs://nn:8020/p"), None, None)
        mocker.patch.object(engine, "_delta_starting_version", return_value=1)

        result = engine._setup_delta_read_opts(
            self._cdf_alias(1000, 5000, end_version=4),
            "hopsfs://nn:8020/p",
            read_options={"startingVersion": 0, "delta.endingTimestamp": "y"},
        )

        assert result == {
            "readChangeFeed": "true",
            "startingVersion": 0,
            "endingTimestamp": "y",
        }

    def test_setup_delta_read_opts_cdf_user_end_keeps_the_start(self, mocker):
        # the start is clamped to our end only, so a user end must not pull it back
        _patch_client(mocker, is_external=False)
        engine = DeltaEngine(1, "fs", _make_fg("hopsfs://nn:8020/p"), None, None)
        mocker.patch.object(engine, "_delta_starting_version", return_value=3)

        result = engine._setup_delta_read_opts(
            self._cdf_alias(2050, 2100, end_version=2),
            "hopsfs://nn:8020/p",
            read_options={"endingVersion": 4},
        )

        assert result == {
            "readChangeFeed": "true",
            "startingVersion": 3,
            "endingVersion": 4,
        }

    def test_setup_delta_read_opts_cdf_user_prefix_in_any_case(self, mocker):
        _patch_client(mocker, is_external=False)
        engine = DeltaEngine(1, "fs", _make_fg("hopsfs://nn:8020/p"), None, None)
        mocker.patch.object(engine, "_delta_starting_version", return_value=1)

        result = engine._setup_delta_read_opts(
            self._cdf_alias(1000, 5000, end_version=4),
            "hopsfs://nn:8020/p",
            read_options={"DELTA.ENDINGTIMESTAMP": "y"},
        )

        assert result == {
            "readChangeFeed": "true",
            "startingVersion": 1,
            "ENDINGTIMESTAMP": "y",
        }

    def test_setup_delta_read_opts_cdf_user_bound_replaces_ours(self, mocker):
        _patch_client(mocker, is_external=False)
        engine = DeltaEngine(1, "fs", _make_fg("hopsfs://nn:8020/p"), None, None)
        mocker.patch.object(engine, "_delta_starting_version", return_value=1)

        prefixed = engine._setup_delta_read_opts(
            self._cdf_alias(1000, 5000, end_version=4),
            "hopsfs://nn:8020/p",
            read_options={"delta.startingTimestamp": "x"},
        )
        other_case = engine._setup_delta_read_opts(
            self._cdf_alias(1000, 5000, end_version=4),
            "hopsfs://nn:8020/p",
            read_options={"ENDINGTIMESTAMP": "y"},
        )

        assert prefixed == {
            "readChangeFeed": "true",
            "startingTimestamp": "x",
            "endingVersion": 4,
        }
        assert other_case == {
            "readChangeFeed": "true",
            "startingVersion": 1,
            "ENDINGTIMESTAMP": "y",
        }

    def test_setup_delta_read_opts_end_before_earliest_uses_version(self, mocker):
        # Snapshot-with-end counterpart of the same skew: an end time before the
        # Delta log's first commit pins versionAsOf on the earliest commit.
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)
        alias = mock.Mock()
        alias.left_feature_group_start_timestamp = None
        alias.left_feature_group_end_timestamp = 1000
        alias.left_feature_group_end_version = None
        mocker.patch.object(engine, "_get_delta_commits", return_value=[(3, 2000)])

        # Act
        result = engine._setup_delta_read_opts(alias, "hopsfs://nn:8020/p")

        # Assert
        assert result == {engine.DELTA_QUERY_TIME_TRAVEL_AS_OF_VERSION: 3}

    def test_setup_delta_read_opts_end_resolves_version_between_commits(self, mocker):
        # Delta resolves timestampAsOf against commit-file modification times,
        # which can be tens of milliseconds after the history()'s in-commit
        # timestamps the backend records: an end bound equal to commit N's
        # recorded time could silently resolve to version N-1. The end-only read
        # therefore resolves the version against history() itself.
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)
        alias = mock.Mock()
        alias.left_feature_group_start_timestamp = None
        alias.left_feature_group_end_timestamp = 2000
        alias.left_feature_group_end_version = None
        mocker.patch.object(
            engine, "_get_delta_commits", return_value=[(0, 1000), (1, 2000), (2, 3000)]
        )

        # Act
        result = engine._setup_delta_read_opts(alias, "hopsfs://nn:8020/p")

        # Assert: end == commit 1's recorded time resolves to exactly version 1
        assert result == {engine.DELTA_QUERY_TIME_TRAVEL_AS_OF_VERSION: 1}

    def test_setup_delta_read_opts_end_unreadable_history_uses_timestamp(self, mocker):
        # When the Delta history cannot be read the timestamp bound is kept.
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)
        alias = mock.Mock()
        alias.left_feature_group_start_timestamp = None
        alias.left_feature_group_end_timestamp = 2000
        alias.left_feature_group_end_version = None
        mocker.patch.object(engine, "_get_delta_commits", return_value=None)
        mocker.patch("hsfs.util._get_delta_datestr_from_timestamp", return_value="t")

        # Act
        result = engine._setup_delta_read_opts(alias, "hopsfs://nn:8020/p")

        # Assert
        assert result == {engine.DELTA_QUERY_TIME_TRAVEL_AS_OF_INSTANT: "t"}

    def test_generate_merge_query_primary_key_only(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.primary_key = ["id"]
        fg.partition_key = []
        fg.event_time = None
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act
        q = engine._generate_merge_query("s", "u")

        # Assert
        assert q == "s.id == u.id"

    def test_generate_merge_query_with_event_time(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.primary_key = ["id"]
        fg.partition_key = []
        fg.event_time = "ts"
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act
        q = engine._generate_merge_query("s", "u")

        # Assert
        assert q == "s.id == u.id AND s.ts == u.ts"

    def test_generate_merge_query_with_partition_keys(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.primary_key = ["id"]
        fg.partition_key = ["p1", "p2"]
        fg.event_time = None
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act
        q = engine._generate_merge_query("s", "u")

        # Assert
        assert q == "s.id == u.id AND s.p1 == u.p1 AND s.p2 == u.p2"

    def test_generate_merge_query_all_key_types(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.primary_key = ["id"]
        fg.partition_key = ["p1", "p2"]
        fg.event_time = "ts"
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act
        q = engine._generate_merge_query("s", "u")

        # Assert
        assert q == "s.id == u.id AND s.ts == u.ts AND s.p1 == u.p1 AND s.p2 == u.p2"

    def test_generate_merge_query_with_partition_values_adds_in_clause(self, mocker):
        # Arrange - verify Option A: literal IN filters are appended so DataFusion
        # can prune Parquet files to only the overlapping partitions.
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.primary_key = ["id"]
        fg.partition_key = ["month"]
        fg.event_time = None
        engine = DeltaEngine(1, "fs", fg, None, None)

        partition_values = {"month": ["2024-01", "2024-02"]}

        # Act
        q = engine._generate_merge_query("src", "upd", partition_values)

        # Assert - join predicates first, then IN filter for partition pruning
        assert "src.id == upd.id" in q
        assert "src.month == upd.month" in q
        assert "src.month IN ('2024-01', '2024-02')" in q

    def test_generate_merge_query_no_partition_values_unchanged(self, mocker):
        # Arrange - when partition_values is None (e.g. no partition key or
        # unpartitioned table), the query must match the baseline without IN clauses.
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.primary_key = ["id"]
        fg.partition_key = ["month"]
        fg.event_time = None
        engine = DeltaEngine(1, "fs", fg, None, None)

        q_no_pv = engine._generate_merge_query("s", "u", partition_values=None)
        q_baseline = engine._generate_merge_query("s", "u")

        assert q_no_pv == q_baseline
        assert "IN" not in q_no_pv

    def test_register_temporary_table_calls_spark_read(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        spark = mock.Mock()
        spark.read.format.return_value.options.return_value.load.return_value.createOrReplaceTempView.return_value = None
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.prepare_spark_location.return_value = "loc"
        engine = DeltaEngine(1, "fs", fg, spark, None)
        mocker.patch.object(engine, "_setup_delta_read_opts", return_value={"a": 1})
        alias = mock.Mock()
        alias.alias = "tmp"
        alias.left_feature_group_end_version = None

        # Act
        engine._register_temporary_table(alias, {"b": 2})

        # Assert
        spark.read.format.assert_called_once_with(engine.DELTA_SPARK_FORMAT)

    def _patch_pyspark_col(self, mocker):
        """Patch pyspark.sql.functions.col so tests don't need a live SparkContext.

        The CDF branch of _register_temporary_table does
        ``from pyspark.sql.functions import col`` inside the method body, so the
        name ``col`` is bound at call time from the real ``pyspark.sql.functions``
        module. We replace the ``col`` attribute on that module so the import
        resolves to a lightweight mock without touching sys.modules.
        """
        import pyspark.sql.functions as _psf

        fake_col = mock.Mock(return_value=mock.Mock())
        fake_col.return_value.isin.return_value = mock.Mock()
        mocker.patch.object(_psf, "col", fake_col)
        return fake_col

    def test_register_temporary_table_cdf_reads_the_change_feed(self, mocker):
        _patch_client(mocker, is_external=False)
        fake_col = self._patch_pyspark_col(mocker)
        spark = mock.Mock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.prepare_spark_location.return_value = "loc"
        engine = DeltaEngine(1, "fs", fg, spark, None)
        options = {"readChangeFeed": "true", "startingVersion": 1, "endingVersion": 2}
        mocker.patch.object(engine, "_setup_delta_read_opts", return_value=options)
        alias = mock.Mock()
        alias.alias = "tmp"

        engine._register_temporary_table(alias, read_options=None, is_cdc_query=True)

        reader = spark.read.format.return_value
        reader.options.assert_called_once_with(**options)
        reader.options.return_value.load.assert_called_once_with("loc")
        fake_col.assert_called_once_with("_change_type")
        fake_col.return_value.isin.assert_called_once_with("update_postimage", "insert")
        reader.options.return_value.load.return_value.filter.return_value.createOrReplaceTempView.assert_called_once_with(
            "tmp"
        )

    def test_save_delta_fg_calls_write_and_commit_spark(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        spark = mock.Mock()
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, spark, None)
        mock_commit = mocker.patch(
            "hsfs.core.feature_group_api.FeatureGroupApi._commit"
        )
        mocker.patch.object(engine, "_write_delta_dataset", return_value=mock.Mock())

        # Act
        result = engine._save_delta_fg(
            dataset=mock.Mock(), write_options={"x": 1}, validation_id="vid"
        )

        # Assert
        assert mock_commit.called
        assert result == mock_commit.return_value

    def test_save_delta_fg_calls_write_and_commit_rs(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)
        mock_commit = mocker.patch(
            "hsfs.core.feature_group_api.FeatureGroupApi._commit"
        )
        mocker.patch.object(engine, "_write_delta_rs_dataset", return_value=mock.Mock())

        # Act
        result = engine._save_delta_fg(
            dataset=mock.Mock(), write_options=None, validation_id=None
        )

        # Assert
        assert mock_commit.called
        assert result == mock_commit.return_value

    def test_delete_record_importerror_spark_delta_spark_missing(
        self, mocker, monkeypatch
    ):
        # Arrange
        _patch_client(mocker, is_external=False)
        spark = mock.Mock()
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, spark, None)
        _force_missing_delta_spark(monkeypatch)

        # Act & Assert
        with pytest.raises(ImportError) as e:
            engine._delete_record(delete_df=mock.Mock())
        assert "delta-spark" in str(e.value)

    def test_save_empty_table_uses_pyspark_path(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        spark = mock.Mock()
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, spark, mock.Mock())
        pyspark_mock = mocker.patch.object(engine, "_save_empty_delta_table_pyspark")
        python_mock = mocker.patch.object(engine, "_save_empty_delta_table_python")

        # Act
        engine._save_empty_table()

        # Assert
        pyspark_mock.assert_called_once_with(write_options=None)
        python_mock.assert_not_called()

    def test_save_empty_table_uses_python_path(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)
        pyspark_mock = mocker.patch.object(engine, "_save_empty_delta_table_pyspark")
        python_mock = mocker.patch.object(engine, "_save_empty_delta_table_python")

        # Act
        engine._save_empty_table()

        # Assert
        python_mock.assert_called_once_with(write_options=None)
        pyspark_mock.assert_not_called()

    def test_delete_record_importerror_rs_deltalake_missing(self, mocker, monkeypatch):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)

        _force_missing_deltalake(monkeypatch)

        # Act & Assert
        with pytest.raises(ImportError) as e:
            engine._delete_record(delete_df=mock.Mock())
        assert "hops-deltalake" in str(e.value)

    def test_write_delta_dataset_importerror_missing_delta_spark(
        self, mocker, monkeypatch
    ):
        # Arrange
        _patch_client(mocker, is_external=False)
        spark = mock.Mock()
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, spark, None)
        _force_missing_delta_spark(monkeypatch)

        # Act & Assert
        with pytest.raises(ImportError) as e:
            engine._write_delta_dataset(dataset=mock.Mock(), write_options=None)
        assert "delta-spark" in str(e.value)

    def test_write_delta_rs_dataset_importerror_missing_deltalake(
        self, mocker, monkeypatch
    ):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)

        _force_missing_deltalake(monkeypatch)

        # Act & Assert
        with pytest.raises(ImportError) as e:
            engine._write_delta_rs_dataset(dataset=mock.Mock())
        assert "hops-deltalake" in str(e.value)

    def test_cluster_columns_from_clustered_by(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.clustered_by = ["ts", "id"]
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act & Assert: clustering columns come straight from clustered_by
        assert engine._cluster_columns() == ["ts", "id"]

    def test_cluster_columns_empty_when_unclustered(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act & Assert: clustered_by is the only clustering source;
        # partitioned_by no longer feeds it (Delta rejects partitioned_by)
        assert engine._cluster_columns() == []
        fg.partitioned_by = ["day(ts)"]
        assert engine._cluster_columns() == []

    def test_create_clustered_delta_table_builds_builder(self, mocker, monkeypatch):
        # Arrange
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.clustered_by = ["ts", "id"]
        engine = DeltaEngine(1, "fs", fg, spark, None)

        fake_delta_table_cls = mocker.MagicMock()
        fake_delta = types.ModuleType("delta")
        fake_delta_tables = types.ModuleType("delta.tables")
        fake_delta_tables.DeltaTable = fake_delta_table_cls
        monkeypatch.setitem(sys.modules, "delta", fake_delta)
        monkeypatch.setitem(sys.modules, "delta.tables", fake_delta_tables)

        dataset = mocker.MagicMock()
        # the postcondition probe reads the clustering columns back
        spark.sql.return_value.select.return_value.collect.return_value = [
            (["ts", "id"],)
        ]

        # Act
        engine._create_clustered_delta_table(
            dataset,
            "hopsfs://nn:8020/p",
            {"delta.enableChangeDataFeed": "true", "mode": "append"},
        )

        # Assert: builder chain create -> location -> schema -> clusterBy
        fake_delta_table_cls.createIfNotExists.assert_called_once_with(spark)
        builder = fake_delta_table_cls.createIfNotExists.return_value
        builder.location.assert_called_once_with("hopsfs://nn:8020/p")
        builder.location.return_value.addColumns.assert_called_once_with(dataset.schema)
        clustered = builder.location.return_value.addColumns.return_value
        clustered.clusterBy.assert_called_once_with("ts", "id")
        # only delta.* write options become table properties
        clustered.clusterBy.return_value.property.assert_called_once_with(
            "delta.enableChangeDataFeed", "true"
        )
        clustered.clusterBy.return_value.property.return_value.execute.assert_called_once_with()
        # the clustering postcondition is verified through DESCRIBE DETAIL
        spark.sql.assert_called_once_with("DESCRIBE DETAIL delta.`hopsfs://nn:8020/p`")

    def test_create_clustered_delta_table_postcondition_mismatch_raises(
        self, mocker, monkeypatch
    ):
        # Arrange: a table already existed at the location, so
        # createIfNotExists was a no-op and the table stays unclustered
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.clustered_by = ["ts", "id"]
        engine = DeltaEngine(1, "fs", fg, spark, None)

        fake_delta_table_cls = mocker.MagicMock()
        fake_delta = types.ModuleType("delta")
        fake_delta_tables = types.ModuleType("delta.tables")
        fake_delta_tables.DeltaTable = fake_delta_table_cls
        monkeypatch.setitem(sys.modules, "delta", fake_delta)
        monkeypatch.setitem(sys.modules, "delta.tables", fake_delta_tables)

        spark.sql.return_value.select.return_value.collect.return_value = [(None,)]

        # Act & Assert
        with pytest.raises(FeatureStoreException, match="instead of clustered_by") as e:
            engine._create_clustered_delta_table(
                mocker.MagicMock(), "hopsfs://nn:8020/p", {}
            )
        assert "createIfNotExists" in str(e.value)

    def test_required_indexed_cols_flat_and_nested(self, mocker):
        # Delta counts leaf columns for dataSkippingNumIndexedCols: it descends
        # into structs (each nested field counted) but treats a top-level
        # column as one leaf otherwise.
        _patch_client(mocker, is_external=False)
        engine = DeltaEngine(
            1, "fs", _make_fg("hopsfs://nn:8020/p"), mocker.Mock(), None
        )
        flat = _fake_schema([(f"c{i}", None) for i in range(40)])  # c0..c39
        assert engine._required_indexed_cols(flat, ["c0", "c5"]) == 6
        assert engine._required_indexed_cols(flat, ["c31"]) == 32  # 32nd
        assert engine._required_indexed_cols(flat, ["c32"]) == 33  # 33rd
        assert (
            engine._required_indexed_cols(flat, ["c5", "C34"]) == 35
        )  # case-insensitive
        assert engine._required_indexed_cols(flat, ["missing"]) == 0

        # A scalar column after a 32-leaf struct sits at flattened ordinal 33,
        # even though it is only the 2nd top-level column.
        nested = _fake_schema([("s", [f"f{i}" for i in range(32)]), ("scalar", None)])
        assert engine._required_indexed_cols(nested, ["scalar"]) == 33

    def test_reconcile_indexed_cols_only_widens(self, mocker):
        _patch_client(mocker, is_external=False)
        engine = DeltaEngine(
            1, "fs", _make_fg("hopsfs://nn:8020/p"), mocker.Mock(), None
        )
        # nothing required -> leave config alone
        assert engine._reconcile_indexed_cols(0, None) is None
        # within the default 32 -> leave default
        assert engine._reconcile_indexed_cols(5, None) is None
        # past default -> widen
        assert engine._reconcile_indexed_cols(33, None) == 33
        # existing value already covers -> keep it (never shrink)
        assert engine._reconcile_indexed_cols(33, 50) is None
        # existing value too small -> widen
        assert engine._reconcile_indexed_cols(33, 10) == 33
        # existing -1 (all columns) -> already sufficient
        assert engine._reconcile_indexed_cols(33, -1) is None

    def test_create_clustered_delta_table_widens_statistics(self, mocker, monkeypatch):
        # Arrange: the clustering column is the 33rd, past Delta's default
        # indexed range, so statistics must be widened to cover it.
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.clustered_by = ["c32"]
        engine = DeltaEngine(1, "fs", fg, spark, None)

        fake_delta_table_cls = mocker.MagicMock()
        fake_delta = types.ModuleType("delta")
        fake_delta_tables = types.ModuleType("delta.tables")
        fake_delta_tables.DeltaTable = fake_delta_table_cls
        monkeypatch.setitem(sys.modules, "delta", fake_delta)
        monkeypatch.setitem(sys.modules, "delta.tables", fake_delta_tables)

        dataset = mocker.MagicMock()
        dataset.schema = _fake_schema([(f"c{i}", None) for i in range(40)])
        spark.sql.return_value.select.return_value.collect.return_value = [(["c32"],)]

        # Act
        engine._create_clustered_delta_table(dataset, "hopsfs://nn:8020/p", {})

        # Assert: the statistics property is set to the clustering column's ordinal
        clustered = fake_delta_table_cls.createIfNotExists.return_value.location.return_value.addColumns.return_value.clusterBy.return_value
        clustered.property.assert_any_call("delta.dataSkippingNumIndexedCols", "33")

    def test_create_clustered_delta_table_preserves_adequate_user_stats(
        self, mocker, monkeypatch
    ):
        # A user-provided value that already covers the clustering column must
        # not be overwritten (only the user's option is applied, no override).
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.clustered_by = ["c32"]
        engine = DeltaEngine(1, "fs", fg, spark, None)

        fake_delta_table_cls = mocker.MagicMock()
        fake_delta = types.ModuleType("delta")
        fake_delta_tables = types.ModuleType("delta.tables")
        fake_delta_tables.DeltaTable = fake_delta_table_cls
        monkeypatch.setitem(sys.modules, "delta", fake_delta)
        monkeypatch.setitem(sys.modules, "delta.tables", fake_delta_tables)

        dataset = mocker.MagicMock()
        dataset.schema = _fake_schema([(f"c{i}", None) for i in range(40)])
        spark.sql.return_value.select.return_value.collect.return_value = [(["c32"],)]

        # Act: user sets 50, which already covers ordinal 33
        engine._create_clustered_delta_table(
            dataset,
            "hopsfs://nn:8020/p",
            {"delta.dataSkippingNumIndexedCols": "50"},
        )

        # Assert: the user's 50 is applied and never overwritten with 33
        clustered = fake_delta_table_cls.createIfNotExists.return_value.location.return_value.addColumns.return_value.clusterBy.return_value
        clustered.property.assert_any_call("delta.dataSkippingNumIndexedCols", "50")
        for call in clustered.property.mock_calls:
            assert call.args != ("delta.dataSkippingNumIndexedCols", "33")

    def test_write_delta_dataset_creates_clustered_table(self, mocker, monkeypatch):
        # Arrange: no table at the location yet and clustering columns set
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.prepare_spark_location.return_value = "hopsfs://nn:8020/p"
        fg.clustered_by = ["ts"]
        fg.partition_key = []
        engine = DeltaEngine(1, "fs", fg, spark, None)

        fake_delta_table_cls = mocker.MagicMock()
        fake_delta_table_cls.isDeltaTable.return_value = False
        fake_delta = types.ModuleType("delta")
        fake_delta_tables = types.ModuleType("delta.tables")
        fake_delta_tables.DeltaTable = fake_delta_table_cls
        monkeypatch.setitem(sys.modules, "delta", fake_delta)
        monkeypatch.setitem(sys.modules, "delta.tables", fake_delta_tables)

        create_mock = mocker.patch.object(engine, "_create_clustered_delta_table")
        mocker.patch.object(engine, "_get_last_commit_metadata", return_value="commit")
        dataset = mocker.MagicMock()

        # Act
        result = engine._write_delta_dataset(dataset, {}, "upsert")

        # Assert: clustered create first, then a plain append without
        # partitionBy columns (clustering replaces hive-style partitioning)
        assert result == "commit"
        create_mock.assert_called_once_with(dataset, "hopsfs://nn:8020/p", {})
        writer = dataset.write.format.return_value.options.return_value
        writer.partitionBy.assert_called_once_with([])
        writer.partitionBy.return_value.mode.assert_called_once_with("append")

    def test_write_delta_dataset_unclustered_create_keeps_partition_by(
        self, mocker, monkeypatch
    ):
        # Arrange: no partitioned_by -> the partition_key path is unchanged
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.partition_key = ["pk"]
        engine = DeltaEngine(1, "fs", fg, spark, None)

        fake_delta_table_cls = mocker.MagicMock()
        fake_delta_table_cls.isDeltaTable.return_value = False
        fake_delta = types.ModuleType("delta")
        fake_delta_tables = types.ModuleType("delta.tables")
        fake_delta_tables.DeltaTable = fake_delta_table_cls
        monkeypatch.setitem(sys.modules, "delta", fake_delta)
        monkeypatch.setitem(sys.modules, "delta.tables", fake_delta_tables)

        create_mock = mocker.patch.object(engine, "_create_clustered_delta_table")
        mocker.patch.object(engine, "_get_last_commit_metadata", return_value="commit")
        dataset = mocker.MagicMock()

        # Act
        engine._write_delta_dataset(dataset, {}, "upsert")

        # Assert
        create_mock.assert_not_called()
        writer = dataset.write.format.return_value.options.return_value
        writer.partitionBy.assert_called_once_with(["pk"])

    def _rs_engine(self, mocker, partition_key=None, features=None):
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.partition_key = partition_key or []
        fg.features = features or []
        engine = DeltaEngine(1, "fs", fg, None, None)
        mocker.patch.object(
            engine, "_get_delta_rs_location", return_value="hopsfs://nn:8020/p"
        )
        mocker.patch.object(engine, "_get_delta_rs_storage_options", return_value={})
        mocker.patch.object(engine, "_cluster_columns", return_value=[])
        return engine, fg

    def test_vacuum_on_python_actually_deletes(self, mocker):
        # hops-deltalake is linux and darwin-arm64 only; this reaches the real module.
        pytest.importorskip("deltalake")
        # Arrange
        engine, _ = self._rs_engine(mocker)
        table = mocker.MagicMock()
        table.vacuum.return_value = ["one.parquet"]
        mocker.patch("deltalake.DeltaTable", return_value=table)

        # Act
        deleted = engine._vacuum(24)

        # Assert: delta-rs defaults dry_run to True, which would delete nothing.
        table.vacuum.assert_called_once_with(
            retention_hours=24, dry_run=False, enforce_retention_duration=False
        )
        assert deleted == ["one.parquet"]

    def test_vacuum_on_spark_lifts_the_retention_check(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        spark.conf.get.return_value = None
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.prepare_spark_location.return_value = "hopsfs://nn:8020/p"
        engine = DeltaEngine(1, "fs", fg, spark, None)

        # Act
        engine._vacuum(24)

        # Assert
        spark.conf.set.assert_any_call(DeltaEngine.RETENTION_CHECK_CONF, "false")
        spark.sql.assert_called_once_with("VACUUM 'hopsfs://nn:8020/p' RETAIN 24 HOURS")

    def test_compact_on_python_bounds_its_own_concurrency(self, mocker):
        # hops-deltalake is linux and darwin-arm64 only; this reaches the real module.
        pytest.importorskip("deltalake")
        # Arrange
        engine, _ = self._rs_engine(mocker)
        table = mocker.MagicMock()
        table.optimize.compact.return_value = {"numFilesRemoved": 120}
        mocker.patch("deltalake.DeltaTable", return_value=table)

        # Act
        result = engine._optimize_compact()

        # Assert
        table.optimize.compact.assert_called_once_with(
            partition_filters=None, max_concurrent_tasks=1, target_size=None
        )
        assert result == {"numFilesRemoved": 120}

    def test_compact_filters_on_a_date_partition(self, mocker):
        # hops-deltalake is linux and darwin-arm64 only; this reaches the real module.
        pytest.importorskip("deltalake")
        # Arrange
        engine, _ = self._rs_engine(
            mocker,
            partition_key=["log_date"],
            features=[SimpleNamespace(name="log_date", type="date")],
        )
        table = mocker.MagicMock()
        mocker.patch("deltalake.DeltaTable", return_value=table)

        # Act
        engine._optimize_compact(after_ingest_date="2026-09-10")

        # Assert
        table.optimize.compact.assert_called_once_with(
            partition_filters=[("log_date", ">=", "2026-09-10")],
            max_concurrent_tasks=1,
            target_size=None,
        )

    def test_a_date_filter_without_a_date_partition_is_refused(self, mocker):
        # Arrange: the logging group's own layout, partitioned by model not by date.
        engine, _ = self._rs_engine(
            mocker,
            partition_key=["model_name", "model_version"],
            features=[SimpleNamespace(name="model_name", type="string")],
        )

        # Act / Assert
        with pytest.raises(FeatureStoreException, match="date column"):
            engine._optimize_compact(after_ingest_date="2026-09-10")

    def test_compact_on_spark_runs_optimize_with_the_predicate(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        spark.sql.return_value.collect.return_value = []
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.prepare_spark_location.return_value = "hopsfs://nn:8020/p"
        fg.partition_key = ["log_date"]
        fg.features = [SimpleNamespace(name="log_date", type="date")]
        engine = DeltaEngine(1, "fs", fg, spark, None)

        # Act
        engine._optimize_compact(after_ingest_date="2026-09-10")

        # Assert
        spark.sql.assert_called_once_with(
            "OPTIMIZE delta.`hopsfs://nn:8020/p` WHERE log_date >= '2026-09-10'"
        )

    def test_compact_on_spark_sets_and_restores_the_tuning_conf(self, mocker):
        # OPTIMIZE takes neither as syntax, so on Spark they are session settings; the
        # session is shared, so they have to go back afterwards.
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        spark.sql.return_value.collect.return_value = []
        spark.conf.get.return_value = None
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.prepare_spark_location.return_value = "hopsfs://nn:8020/p"
        engine = DeltaEngine(1, "fs", fg, spark, None)

        engine._optimize_compact(max_concurrent_tasks=4, target_size=134217728)

        assert (
            mocker.call(DeltaEngine.OPTIMIZE_THREADS_CONF, "4")
            in spark.conf.set.call_args_list
        )
        assert (
            mocker.call(DeltaEngine.OPTIMIZE_FILE_SIZE_CONF, "134217728")
            in spark.conf.set.call_args_list
        )
        # Nothing was set before, so both are unset again rather than pinned.
        unset = [c.args[0] for c in spark.conf.unset.call_args_list]
        assert DeltaEngine.OPTIMIZE_THREADS_CONF in unset
        assert DeltaEngine.OPTIMIZE_FILE_SIZE_CONF in unset

    def test_compact_refuses_a_date_that_is_not_one(self, mocker):
        # The value lands in an OPTIMIZE predicate, so anything that is not a date is a
        # rewritten predicate: this one would compact the whole table.
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.partition_key = ["log_date"]
        fg.features = [SimpleNamespace(name="log_date", type="date")]
        engine = DeltaEngine(1, "fs", fg, spark, None)

        with pytest.raises(FeatureStoreException, match="YYYY-MM-DD"):
            engine._optimize_compact(after_ingest_date="2026-09-10' OR '1'='1")
        spark.sql.assert_not_called()

    def test_compact_accepts_a_date_object(self, mocker):
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        spark.sql.return_value.collect.return_value = []
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.prepare_spark_location.return_value = "hopsfs://nn:8020/p"
        fg.partition_key = ["log_date"]
        fg.features = [SimpleNamespace(name="log_date", type="date")]
        engine = DeltaEngine(1, "fs", fg, spark, None)

        engine._optimize_compact(after_ingest_date=date(2026, 9, 10))

        spark.sql.assert_called_once_with(
            "OPTIMIZE delta.`hopsfs://nn:8020/p` WHERE log_date >= '2026-09-10'"
        )

    def test_vacuum_coerces_the_retention(self, mocker):
        # Same reason as the compaction predicate: this is formatted into a statement.
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.prepare_spark_location.return_value = "hopsfs://nn:8020/p"
        engine = DeltaEngine(1, "fs", fg, spark, None)

        with pytest.raises(ValueError):
            engine._vacuum("24 HOURS; DROP TABLE x")

    def test_active_file_count_on_python(self, mocker):
        # hops-deltalake is linux and darwin-arm64 only; this reaches the real module.
        pytest.importorskip("deltalake")
        # Arrange
        engine, _ = self._rs_engine(mocker)
        table = mocker.MagicMock()
        table.file_uris.return_value = ["a", "b", "c"]
        mocker.patch("deltalake.DeltaTable", return_value=table)

        # Act / Assert
        assert engine._active_file_count() == 3

    def test_last_optimize_at_reads_the_history(self, mocker):
        # hops-deltalake is linux and darwin-arm64 only; this reaches the real module.
        pytest.importorskip("deltalake")
        # Arrange
        engine, _ = self._rs_engine(mocker)
        table = mocker.MagicMock()
        table.history.return_value = [
            {"operation": "WRITE", "timestamp": 1_700_000_000_000},
            {"operation": "OPTIMIZE", "timestamp": 1_700_000_500_000},
        ]
        mocker.patch("deltalake.DeltaTable", return_value=table)

        # Act / Assert: delta-rs reports milliseconds.
        assert engine._last_optimize_at() == 1_700_000_500.0

    def test_last_optimize_at_is_none_when_never_compacted(self, mocker):
        # hops-deltalake is linux and darwin-arm64 only; this reaches the real module.
        pytest.importorskip("deltalake")
        # Arrange
        engine, _ = self._rs_engine(mocker)
        table = mocker.MagicMock()
        table.history.return_value = [{"operation": "WRITE", "timestamp": 1}]
        mocker.patch("deltalake.DeltaTable", return_value=table)

        # Act / Assert
        assert engine._last_optimize_at() is None

    def test_checkpoint_writes_a_checkpoint(self, mocker):
        # hops-deltalake is linux and darwin-arm64 only; this reaches the real module.
        pytest.importorskip("deltalake")
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)
        mocker.patch.object(
            engine, "_get_delta_rs_location", return_value="hopsfs://nn:8020/p"
        )
        mocker.patch.object(engine, "_get_delta_rs_storage_options", return_value={})
        table = mocker.MagicMock()
        table.version.return_value = 11
        mocker.patch("deltalake.DeltaTable", return_value=table)

        # Act
        result = engine._checkpoint()

        # Assert
        # The checkpoint writes; expiring the log is a separate call.
        table.create_checkpoint.assert_called_once_with()
        table.cleanup_metadata.assert_not_called()
        assert result == {"version": 11}

    def test_cleanup_metadata_expires_the_log(self, mocker):
        # hops-deltalake is linux and darwin-arm64 only; this reaches the real module.
        pytest.importorskip("deltalake")
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)
        mocker.patch.object(
            engine, "_get_delta_rs_location", return_value="hopsfs://nn:8020/p"
        )
        mocker.patch.object(engine, "_get_delta_rs_storage_options", return_value={})
        table = mocker.MagicMock()
        table.version.return_value = 12
        mocker.patch("deltalake.DeltaTable", return_value=table)

        # Act
        result = engine._cleanup_metadata()

        # Assert
        table.cleanup_metadata.assert_called_once_with()
        assert result == {"version": 12}

    def test_optimize_spark_runs_optimize_sql(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.prepare_spark_location.return_value = "hopsfs://nn:8020/p"
        engine = DeltaEngine(1, "fs", fg, spark, None)

        # Act
        engine._optimize()

        # Assert
        spark.sql.assert_called_once_with("OPTIMIZE delta.`hopsfs://nn:8020/p`")

    def test_optimize_spark_full_runs_optimize_full_sql(self, mocker):
        # Arrange: OPTIMIZE FULL is the liquid-clustering recluster
        # operation, so it needs a clustered feature group
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.prepare_spark_location.return_value = "hopsfs://nn:8020/p"
        fg.clustered_by = ["ts"]
        engine = DeltaEngine(1, "fs", fg, spark, None)

        # Act
        engine._optimize(full=True)

        # Assert
        spark.sql.assert_called_once_with("OPTIMIZE delta.`hopsfs://nn:8020/p` FULL")

    def test_optimize_full_requires_clustered_fg(self, mocker):
        # Arrange: OPTIMIZE FULL reclusters; without clustered_by there is
        # nothing to recluster
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, spark, None)

        # Act & Assert
        with pytest.raises(
            FeatureStoreException, match="requires a clustered feature group"
        ):
            engine._optimize(full=True)
        spark.sql.assert_not_called()

    def test_optimize_spark_zorder_runs_zorder_by_sql(self, mocker):
        # Arrange: legacy OPTIMIZE ZORDER BY on an unclustered table
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.prepare_spark_location.return_value = "hopsfs://nn:8020/p"
        engine = DeltaEngine(1, "fs", fg, spark, None)

        # Act
        engine._optimize(strategy="zorder", columns=["ts", "id"])

        # Assert
        spark.sql.assert_called_once_with(
            "OPTIMIZE delta.`hopsfs://nn:8020/p` ZORDER BY (ts, id)"
        )

    def test_optimize_zorder_rejected_on_clustered_fg(self, mocker):
        # Arrange: Delta rejects ZORDER BY on a liquid-clustered table
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.clustered_by = ["ts"]
        engine = DeltaEngine(1, "fs", fg, spark, None)

        # Act & Assert
        with pytest.raises(FeatureStoreException, match="incompatible with liquid"):
            engine._optimize(strategy="zorder", columns=["id"])

    def test_optimize_sort_strategy_rejected_with_iceberg_pointer(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, mocker.MagicMock(), None)

        # Act & Assert
        with pytest.raises(FeatureStoreException, match="is an Iceberg rewrite"):
            engine._optimize(strategy="sort")

    def test_optimize_unknown_strategy_rejected(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, mocker.MagicMock(), None)

        # Act & Assert
        with pytest.raises(FeatureStoreException, match="not a Delta strategy"):
            engine._optimize(strategy="binpack")

    def test_optimize_columns_require_zorder_strategy(self, mocker):
        # Arrange: liquid clustering columns change through
        # update_clustering(), not optimize(columns=...)
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, mocker.MagicMock(), None)

        # Act & Assert
        with pytest.raises(FeatureStoreException, match="only applies to"):
            engine._optimize(columns=["ts"])

    def test_optimize_full_with_where_rejected(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.clustered_by = ["ts"]
        engine = DeltaEngine(1, "fs", fg, mocker.MagicMock(), None)

        # Act & Assert
        with pytest.raises(
            FeatureStoreException, match="cannot be\\s+combined with a where"
        ):
            engine._optimize(full=True, where="ts > 0")

    def test_optimize_python_rejects_clustered_fg(self, mocker):
        # Arrange: delta-rs does not implement the Clustering/DomainMetadata
        # writer table features, so a clustered feature group is rejected
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.clustered_by = ["ts", "id"]
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act & Assert
        with pytest.raises(FeatureStoreException, match="Cannot optimize") as e:
            engine._optimize()
        assert "without Spark" in str(e.value)

    def test_optimize_python_full_requires_spark(self, mocker):
        # Arrange: OPTIMIZE FULL needs a clustered feature group, and a
        # clustered feature group cannot be optimized by delta-rs at all
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.clustered_by = ["ts"]
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act & Assert
        with pytest.raises(FeatureStoreException, match="without Spark"):
            engine._optimize(full=True)

    def test_optimize_python_compacts_without_cluster_columns(
        self, mocker, monkeypatch
    ):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)
        delta_table = mocker.MagicMock()
        _patch_deltalake_modules(
            mocker, monkeypatch, mocker.MagicMock(return_value=delta_table)
        )

        # Act
        engine._optimize()

        # Assert
        delta_table.optimize.compact.assert_called_once_with()

    def test_update_clustering_runs_alter_table_sql(self, mocker):
        # Arrange: ts and id are early columns, so no statistics widening; the
        # schema is read for the ordinal check and TBLPROPERTIES is probed.
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.prepare_spark_location.return_value = "hopsfs://nn:8020/p"
        engine = DeltaEngine(1, "fs", fg, spark, None)
        spark.read.format.return_value.load.return_value.schema = _fake_schema(
            [("ts", None), ("id", None)]
        )
        spark.sql.return_value.collect.return_value = []  # no existing property

        # Act
        engine._update_clustering(["ts", "id"])

        # Assert: the CLUSTER BY runs and, since ts/id are within the default
        # indexed range, no statistics-widening SET TBLPROPERTIES is issued
        spark.sql.assert_any_call(
            "ALTER TABLE delta.`hopsfs://nn:8020/p` CLUSTER BY (ts, id)"
        )
        for call in spark.sql.mock_calls:
            assert "SET TBLPROPERTIES" not in str(call)

    def test_update_clustering_none_disables(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.prepare_spark_location.return_value = "hopsfs://nn:8020/p"
        engine = DeltaEngine(1, "fs", fg, spark, None)

        # Act
        engine._update_clustering(None)

        # Assert
        spark.sql.assert_called_once_with(
            "ALTER TABLE delta.`hopsfs://nn:8020/p` CLUSTER BY NONE"
        )

    def test_update_clustering_requires_spark(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act & Assert
        with pytest.raises(FeatureStoreException, match="require Spark"):
            engine._update_clustering(["ts"])

    def test_write_delta_rs_dataset_rejects_clustered_fg(self, mocker, monkeypatch):
        # Arrange: the delta-rs write path must refuse clustered feature
        # groups instead of silently dropping the clustering table features
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.clustered_by = ["ts"]
        engine = DeltaEngine(1, "fs", fg, None, None)
        fake_deltalake, _ = _patch_deltalake_modules(
            mocker, monkeypatch, mocker.MagicMock()
        )

        # Act & Assert
        with pytest.raises(FeatureStoreException, match="Cannot write to"):
            engine._write_delta_rs_dataset(dataset=mocker.Mock())
        fake_deltalake.write_deltalake.assert_not_called()

    def test_delete_record_python_rejects_clustered_fg(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.clustered_by = ["ts"]
        engine = DeltaEngine(1, "fs", fg, None, None)

        # Act & Assert
        with pytest.raises(FeatureStoreException, match="Cannot delete from"):
            engine._delete_record(delete_df=mocker.Mock())

    def test_write_delta_rs_dataset_append_mode_skips_merge(self, mocker, monkeypatch):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.partition_key = []
        fg.primary_key = ["id"]
        fg.event_time = None
        engine = DeltaEngine(1, "fs", fg, None, None)
        delta_table = mocker.MagicMock()
        fake_deltalake, _ = _patch_deltalake_modules(
            mocker, monkeypatch, mocker.MagicMock(return_value=delta_table)
        )
        dataset = mocker.Mock()
        mocker.patch.object(engine, "_prepare_df_for_delta", return_value=dataset)
        mock_commit = mocker.patch.object(
            engine, "_get_last_commit_metadata", return_value="commit"
        )

        # Act
        result = engine._write_delta_rs_dataset(
            dataset=mocker.Mock(), write_options={"mode": "append"}
        )

        # Assert
        assert result == "commit"
        fake_deltalake.write_deltalake.assert_called_once_with(
            "hdfs://nn:8020/p",
            dataset,
            mode="append",
            storage_options=None,
            commit_properties=None,
        )
        delta_table.merge.assert_not_called()
        mock_commit.assert_called_once_with(
            None, "hdfs://nn:8020/p", storage_options={}
        )

    def test_write_delta_rs_dataset_existing_table_uses_merge_by_default(
        self, mocker, monkeypatch
    ):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.partition_key = []
        fg.primary_key = ["id"]
        fg.event_time = None
        engine = DeltaEngine(1, "fs", fg, None, None)
        delta_table = mocker.MagicMock()
        merge_builder = delta_table.merge.return_value
        fake_deltalake, _ = _patch_deltalake_modules(
            mocker, monkeypatch, mocker.MagicMock(return_value=delta_table)
        )
        dataset = mocker.Mock()
        mocker.patch.object(engine, "_prepare_df_for_delta", return_value=dataset)
        mock_commit = mocker.patch.object(
            engine, "_get_last_commit_metadata", return_value="commit"
        )

        # Act
        result = engine._write_delta_rs_dataset(
            dataset=mocker.Mock(), write_options={"mode": "overwrite"}
        )

        # Assert
        assert result == "commit"
        delta_table.merge.assert_called_once_with(
            source=dataset,
            predicate="fg_1_source.id == fg_1_updates.id",
            source_alias="fg_1_updates",
            target_alias="fg_1_source",
        )
        merge_builder.when_matched_update_all.assert_called_once()
        insert_builder = merge_builder.when_matched_update_all.return_value.when_not_matched_insert_all
        insert_builder.assert_called_once()
        insert_builder.return_value.execute.assert_called_once()
        fake_deltalake.write_deltalake.assert_not_called()
        mock_commit.assert_called_once_with(
            None, "hdfs://nn:8020/p", storage_options={}
        )

    def test_prepare_df_for_delta_importerror(self, monkeypatch):
        # Arrange
        # Force ImportError by ensuring pandas/pyarrow imports fail
        import builtins

        original_import = builtins.__import__

        def fake_import(name, *args, **kwargs):
            if name in ("pyarrow",):
                raise ImportError("missing")
            return original_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", fake_import)

        # Act & Assert
        with pytest.raises(ImportError):
            DeltaEngine._prepare_df_for_delta(df=mock.Mock())

    @pytest.mark.parametrize("input_precision", ["s", "ms", "us", "ns"])
    @pytest.mark.parametrize("target_precision", ["s", "ms", "us", "ns"])
    def test_prepare_df_for_delta_all_precisions(
        self, input_precision, target_precision
    ):
        # Arrange
        import pyarrow as pa

        ts_values = pd.to_datetime(
            [
                "2025-01-01 00:00:00.123456789",
                "2025-01-02 00:00:00.987654321",
                "2025-01-03 00:00:00.555555555",
            ]
        )
        ts_values = ts_values.astype(f"datetime64[{input_precision}]")

        df = pd.DataFrame(
            {"ts": ts_values, "val": [1.0, 2.5, 3.5], "name": ["a", "b", "c"]}
        )

        # Act
        table = DeltaEngine._prepare_df_for_delta(
            df, timestamp_precision=target_precision
        )

        # Assert
        assert isinstance(table, pa.Table)
        # Timestamp column should be cast to target precision
        for field in table.schema:
            if pa.types.is_timestamp(field.type):
                assert field.type.unit == target_precision
        # Other columns should remain unchanged
        assert len(table.columns) == df.shape[1]

    def test_prepare_df_for_delta_date64_cast_to_date32(self):
        # Arrange — date64 (milliseconds since epoch) must be cast to date32
        # (days since epoch) because the Delta kernel statistics parser rejects
        # millisecond values when decoding date fields.
        import pyarrow as pa

        df = pd.DataFrame(
            {
                "id": [1, 2, 3],
                "date32_col": pd.array(
                    [date(2022, 1, 1), date(2022, 6, 15), date(2022, 12, 31)],
                    dtype=pd.ArrowDtype(pa.date32()),
                ),
                "date64_col": pd.array(
                    [date(2022, 1, 1), date(2022, 6, 15), date(2022, 12, 31)],
                    dtype=pd.ArrowDtype(pa.date64()),
                ),
            }
        )

        # Act
        table = DeltaEngine._prepare_df_for_delta(df)

        # Assert — both date columns must be date32 in the output
        assert isinstance(table, pa.Table)
        for field in table.schema:
            if pa.types.is_date(field.type):
                assert field.type == pa.date32(), (
                    f"Column '{field.name}' has type {field.type}, expected date32"
                )
        # Calendar values must be preserved after the cast
        assert table.column("date64_col").to_pylist() == [
            date(2022, 1, 1),
            date(2022, 6, 15),
            date(2022, 12, 31),
        ]
        assert len(table.columns) == df.shape[1]

    def test_prepare_df_for_delta_arrow_table_casts_float16(self):
        # PyArrow tables (e.g. produced from polars.DataFrame.to_arrow()) must be
        # accepted directly so the float16->float32 cast still runs; Delta Lake
        # rejects Float16 outright.
        import pyarrow as pa

        table = pa.table(
            {
                "id": pa.array([1, 2], type=pa.int32()),
                "f16": pa.array([1.5, 2.5], type=pa.float16()),
            }
        )

        result = DeltaEngine._prepare_df_for_delta(table)

        assert isinstance(result, pa.Table)
        assert result.schema.field("f16").type == pa.float32()
        assert result.column("f16").to_pylist() == [1.5, 2.5]

    def test_prepare_df_for_delta_does_not_mutate_shallow_copy_input(self):
        # Arrange
        # Simulate the real call path: convert_to_default_dataframe produces a
        # shallow copy (deep=False), which is then passed to _prepare_df_for_delta.
        # Column assignment inside the function must only update the copy's column
        # reference and must never propagate back to the original via shared arrays.
        df = pd.DataFrame(
            {
                "ts": pd.to_datetime(["2024-01-01", "2024-01-02"]).tz_localize("UTC"),
                "value": [1.0, 2.0],
            }
        )
        shallow = df.copy(deep=False)
        original_tz = df["ts"].dt.tz

        # Act
        DeltaEngine._prepare_df_for_delta(shallow)

        # Assert - the original df's tz-aware column must be untouched
        assert df["ts"].dt.tz == original_tz

    def test_vacuum_executes_sql(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        spark = mock.Mock()
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, spark, None)
        fg.prepare_spark_location.return_value = "/loc"

        # Act
        engine._vacuum(24)

        # Assert
        spark.sql.assert_called_once()
        assert "VACUUM '/loc' RETAIN 24 HOURS" in spark.sql.call_args[0][0]

    def test_table_size_unreadable_leaves_it_unset(self):
        # a commit is registered without a size rather than failing the write
        def unreadable():
            raise RuntimeError("no detail")

        assert DeltaEngine._table_size(unreadable) is None
        assert DeltaEngine._table_size(lambda: 1734) == 1734

    def test_get_last_commit_metadata_importerror_spark(self, monkeypatch, mocker):
        # Arrange — classic (non-Connect) Spark session that can't import
        # delta-spark; the engine should raise a clear ImportError.
        _force_missing_delta_spark(monkeypatch)
        mocker.patch(
            "hopsworks_common.spark_connect_utils._is_spark_connect_session",
            return_value=False,
        )

        # Act & Assert
        with pytest.raises(ImportError) as e:
            DeltaEngine._get_last_commit_metadata(
                spark_context=mock.Mock(), base_path="/p"
            )
        assert "delta-spark" in str(e.value)

    def test_get_last_commit_metadata_delta_rs_importerror(self, monkeypatch):
        # Arrange
        _force_missing_deltalake(monkeypatch)

        # Act & Assert
        with pytest.raises(ImportError) as e:
            DeltaEngine._get_last_commit_metadata(None, "s3://some/path")
        assert "hops-deltalake" in str(e.value)

    def test_get_last_commit_metadata_spark(self, mocker):
        # Arrange — classic Spark path uses ``DeltaTable.forPath(...).history()``.
        mocker.patch(
            "hopsworks_common.spark_connect_utils._is_spark_connect_session",
            return_value=False,
        )
        mock_history_data = [
            {"version": 1, "operation": "WRITE", "timestamp": "2024-01-01T00:00:00Z"},
            {"version": 2, "operation": "MERGE", "timestamp": "2024-01-02T00:00:00Z"},
            {
                "version": 3,
                "operation": "OPTIMIZE",
                "timestamp": "2024-01-03T00:00:00Z",
            },
        ]

        # Create fake Rows with asDict()
        mock_rows = [
            mocker.MagicMock(asDict=lambda row=row: row) for row in mock_history_data
        ]

        # Mock Spark DataFrame
        mock_spark_df = mocker.MagicMock()
        mock_spark_df.collect.return_value = mock_rows

        # Mock DeltaTable
        mock_delta_table = mocker.MagicMock()
        mock_delta_table.history.return_value = mock_spark_df

        mocker_get_delta_feature_group_commit = mocker.patch(
            "hsfs.core.delta_engine.DeltaEngine._get_delta_feature_group_commit",
            return_value="result",
        )

        # Patch DeltaTable
        mocker.patch("delta.tables.DeltaTable.forPath", return_value=mock_delta_table)
        # the size of the table's live files, read from the table detail
        mock_delta_table.detail.return_value.select.return_value.first.return_value = [
            4096
        ]

        # Act
        result = DeltaEngine._get_last_commit_metadata(
            mocker.MagicMock(), "s3://some/path"
        )

        # Assert
        assert result == "result"
        mocker_get_delta_feature_group_commit.assert_called_once()
        mocker_get_delta_feature_group_commit.assert_called_once_with(
            mock_history_data[1], mock_history_data[0], 4096
        )

    def test_get_last_commit_metadata_spark_connect(self, mocker):
        # Arrange — Connect path bypasses Hive by reading ``_delta_log/*.json``.
        # pyspark's functions (F.col, F.input_file_name) require an active
        # SparkContext even against mocked DataFrames; create one so the test
        # does not depend on an earlier test having started Spark.
        util.get_or_create_local_spark_session()
        mocker.patch(
            "hopsworks_common.spark_connect_utils._is_spark_connect_session",
            return_value=True,
        )
        mock_history_data = [
            {"version": 1, "operation": "WRITE", "timestamp": "2024-01-01T00:00:00Z"},
            {"version": 2, "operation": "MERGE", "timestamp": "2024-01-02T00:00:00Z"},
            {
                "version": 3,
                "operation": "OPTIMIZE",
                "timestamp": "2024-01-03T00:00:00Z",
            },
        ]

        # asDict must accept ``recursive=True`` because the engine recurses to
        # convert nested ``operationMetrics`` structs into dicts.
        mock_rows = [
            mocker.MagicMock(
                asDict=lambda recursive=True, row=row: row  # noqa: ARG005
            )
            for row in mock_history_data
        ]

        mock_projected_df = mocker.MagicMock()
        mock_projected_df.collect.return_value = mock_rows

        mock_log_df = mocker.MagicMock()
        mock_log_df.columns = ["commitInfo", "metaData", "add"]
        chained = mocker.MagicMock()
        mock_log_df.withColumn.return_value = chained
        chained.filter.return_value = chained
        chained.withColumn.return_value = chained
        chained.select.return_value = mock_projected_df

        mocker_get_delta_feature_group_commit = mocker.patch(
            "hsfs.core.delta_engine.DeltaEngine._get_delta_feature_group_commit",
            return_value="result",
        )

        mock_spark = mocker.MagicMock()
        mock_spark.read.json.return_value = mock_log_df

        # Act
        result = DeltaEngine._get_last_commit_metadata(mock_spark, "s3://some/path")

        # Assert: the engine read ``_delta_log/*.json`` instead of routing
        # through ``DESCRIBE HISTORY`` (which would hit the Hive Metastore).
        mock_spark.read.json.assert_called_once_with("s3://some/path/_delta_log/*.json")
        assert result == "result"
        mocker_get_delta_feature_group_commit.assert_called_once_with(
            mock_history_data[1], mock_history_data[0], None
        )

    def test_get_last_commit_metadata_deltars(self, mocker):
        # Arrange
        mock_history_data = [
            {"version": 1, "operation": "WRITE", "timestamp": "2024-01-01T00:00:00Z"},
            {"version": 2, "operation": "MERGE", "timestamp": "2024-01-02T00:00:00Z"},
            {
                "version": 3,
                "operation": "OPTIMIZE",
                "timestamp": "2024-01-03T00:00:00Z",
            },
        ]

        # Fake the deltalake module
        fake_deltalake = types.SimpleNamespace(DeltaTable=mocker.MagicMock())
        sys.modules["deltalake"] = fake_deltalake

        mock_delta_rs_table = mocker.MagicMock()
        mock_delta_rs_table.history.return_value = mock_history_data
        # the sizes of the table's live files, from its add actions
        mock_delta_rs_table.get_add_actions.return_value.column.return_value.to_pylist.return_value = [
            100,
            200,
        ]
        fake_deltalake.DeltaTable.return_value = mock_delta_rs_table

        mocker_get_delta_feature_group_commit = mocker.patch(
            "hsfs.core.delta_engine.DeltaEngine._get_delta_feature_group_commit",
            return_value="result",
        )

        # Act
        result = DeltaEngine._get_last_commit_metadata(None, "s3://some/path")

        # Assert
        assert result == "result"
        mocker_get_delta_feature_group_commit.assert_called_once()
        mocker_get_delta_feature_group_commit.assert_called_once_with(
            mock_history_data[1], mock_history_data[0], 300
        )

    def test_get_last_commit_metadata_empty_history(self, mocker):
        # Arrange
        mock_history_data = []

        # Fake the deltalake module
        fake_deltalake = types.SimpleNamespace(DeltaTable=mocker.MagicMock())
        sys.modules["deltalake"] = fake_deltalake

        mock_delta_rs_table = mocker.MagicMock()
        mock_delta_rs_table.history.return_value = mock_history_data
        # the sizes of the table's live files, from its add actions
        mock_delta_rs_table.get_add_actions.return_value.column.return_value.to_pylist.return_value = [
            100,
            200,
        ]
        fake_deltalake.DeltaTable.return_value = mock_delta_rs_table

        mocker_get_delta_feature_group_commit = mocker.patch(
            "hsfs.core.delta_engine.DeltaEngine._get_delta_feature_group_commit",
            return_value="result",
        )

        # Act
        result = DeltaEngine._get_last_commit_metadata(None, "s3://some/path")

        # Assert
        assert result is None
        mocker_get_delta_feature_group_commit.assert_not_called()

    def test_get_last_commit_metadata_one_history_entry(self, mocker):
        # Arrange
        mock_history_data = [
            {"version": 1, "operation": "WRITE", "timestamp": "2024-01-01T00:00:00Z"},
        ]

        # Fake the deltalake module
        fake_deltalake = types.SimpleNamespace(DeltaTable=mocker.MagicMock())
        sys.modules["deltalake"] = fake_deltalake

        mock_delta_rs_table = mocker.MagicMock()
        mock_delta_rs_table.history.return_value = mock_history_data
        # the sizes of the table's live files, from its add actions
        mock_delta_rs_table.get_add_actions.return_value.column.return_value.to_pylist.return_value = [
            100,
            200,
        ]
        fake_deltalake.DeltaTable.return_value = mock_delta_rs_table

        mocker_get_delta_feature_group_commit = mocker.patch(
            "hsfs.core.delta_engine.DeltaEngine._get_delta_feature_group_commit",
            return_value="result",
        )

        # Act
        result = DeltaEngine._get_last_commit_metadata(None, "s3://some/path")

        # Assert
        assert result == "result"
        mocker_get_delta_feature_group_commit.assert_called_once()
        mocker_get_delta_feature_group_commit.assert_called_once_with(
            mock_history_data[0], mock_history_data[0], 300
        )

    def test_get_last_commit_metadata_one_history_entry_optimize(self, mocker):
        # Arrange
        mock_history_data = [
            {
                "version": 1,
                "operation": "OPTIMIZE",
                "timestamp": "2024-01-01T00:00:00Z",
            },
        ]

        # Fake the deltalake module
        fake_deltalake = types.SimpleNamespace(DeltaTable=mocker.MagicMock())
        sys.modules["deltalake"] = fake_deltalake

        mock_delta_rs_table = mocker.MagicMock()
        mock_delta_rs_table.history.return_value = mock_history_data
        # the sizes of the table's live files, from its add actions
        mock_delta_rs_table.get_add_actions.return_value.column.return_value.to_pylist.return_value = [
            100,
            200,
        ]
        fake_deltalake.DeltaTable.return_value = mock_delta_rs_table

        mocker_get_delta_feature_group_commit = mocker.patch(
            "hsfs.core.delta_engine.DeltaEngine._get_delta_feature_group_commit",
            return_value="result",
        )

        # Act
        result = DeltaEngine._get_last_commit_metadata(None, "s3://some/path")

        # Assert
        assert result is None
        mocker_get_delta_feature_group_commit.assert_not_called()

    def test_get_delta_feature_group_commit_merge(self, mocker):
        # Arrange
        last_commit = {
            "operation": "MERGE",
            "timestamp": "2024-01-02T12:00:00Z",
            "operationMetrics": {
                "numTargetRowsInserted": 10,
                "numTargetRowsUpdated": 5,
                "numTargetRowsDeleted": 2,
            },
        }
        oldest_commit = {
            "timestamp": "2024-01-01T08:00:00Z",
        }

        mocker.patch(
            "hsfs.core.delta_engine.util._convert_event_time_to_timestamp",
            side_effect=lambda ts: ts,
        )
        mocker.patch(
            "hsfs.core.delta_engine.util._get_hudi_datestr_from_timestamp",
            side_effect=lambda ts: f"date-{ts}",
        )

        # Act
        fg_commit = DeltaEngine._get_delta_feature_group_commit(
            last_commit, oldest_commit
        )

        # Assert
        assert isinstance(fg_commit, FeatureGroupCommit)
        assert fg_commit.commit_time == "2024-01-02T12:00:00Z"
        assert fg_commit.commit_date_string == "date-2024-01-02T12:00:00Z"
        assert fg_commit.rows_inserted == 10
        assert fg_commit.rows_updated == 5
        assert fg_commit.rows_deleted == 2
        assert fg_commit.last_active_commit_time == "2024-01-01T08:00:00Z"

    def test_get_delta_feature_group_commit_write(self, mocker):
        # Arrange
        last_commit = {
            "operation": "WRITE",
            "timestamp": "2024-01-02T12:00:00Z",
            "operationMetrics": {"numOutputRows": 10},
        }
        oldest_commit = {
            "timestamp": "2024-01-01T08:00:00Z",
        }

        mocker.patch(
            "hsfs.core.delta_engine.util._convert_event_time_to_timestamp",
            side_effect=lambda ts: ts,
        )
        mocker.patch(
            "hsfs.core.delta_engine.util._get_hudi_datestr_from_timestamp",
            side_effect=lambda ts: f"date-{ts}",
        )

        # Act
        fg_commit = DeltaEngine._get_delta_feature_group_commit(
            last_commit, oldest_commit
        )

        # Assert
        assert isinstance(fg_commit, FeatureGroupCommit)
        assert fg_commit.commit_time == "2024-01-02T12:00:00Z"
        assert fg_commit.commit_date_string == "date-2024-01-02T12:00:00Z"
        assert fg_commit.rows_inserted == 10
        assert fg_commit.rows_updated == 0
        assert fg_commit.rows_deleted == 0
        assert fg_commit.last_active_commit_time == "2024-01-01T08:00:00Z"

    def test_get_delta_feature_group_commit_other(self, mocker):
        # Arrange
        last_commit = {
            "operation": "OPTIMIZE",
            "timestamp": "2024-01-02T12:00:00Z",
            "operationMetrics": {},
        }
        oldest_commit = {
            "timestamp": "2024-01-01T08:00:00Z",
        }

        mocker.patch(
            "hsfs.core.delta_engine.util._convert_event_time_to_timestamp",
            side_effect=lambda ts: ts,
        )
        mocker.patch(
            "hsfs.core.delta_engine.util._get_hudi_datestr_from_timestamp",
            side_effect=lambda ts: f"date-{ts}",
        )

        # Act
        fg_commit = DeltaEngine._get_delta_feature_group_commit(
            last_commit, oldest_commit
        )

        # Assert
        assert isinstance(fg_commit, FeatureGroupCommit)
        assert fg_commit.commit_time == "2024-01-02T12:00:00Z"
        assert fg_commit.commit_date_string == "date-2024-01-02T12:00:00Z"
        assert fg_commit.rows_inserted == 0
        assert fg_commit.rows_updated == 0
        assert fg_commit.rows_deleted == 0
        assert fg_commit.last_active_commit_time == "2024-01-01T08:00:00Z"

    def test_get_delta_feature_group_commit_merge_delta_rs(self, mocker):
        # Arrange
        last_commit = {
            "operation": "MERGE",
            "timestamp": "2024-01-02T12:00:00Z",
            "operationMetrics": {
                "num_target_rows_inserted": 10,
                "num_target_rows_updated": 5,
                "num_target_rows_deleted": 2,
            },
        }
        oldest_commit = {
            "timestamp": "2024-01-01T08:00:00Z",
        }

        mocker.patch(
            "hsfs.core.delta_engine.util._convert_event_time_to_timestamp",
            side_effect=lambda ts: ts,
        )
        mocker.patch(
            "hsfs.core.delta_engine.util._get_hudi_datestr_from_timestamp",
            side_effect=lambda ts: f"date-{ts}",
        )

        # Act
        fg_commit = DeltaEngine._get_delta_feature_group_commit(
            last_commit, oldest_commit
        )

        # Assert
        assert isinstance(fg_commit, FeatureGroupCommit)
        assert fg_commit.commit_time == "2024-01-02T12:00:00Z"
        assert fg_commit.commit_date_string == "date-2024-01-02T12:00:00Z"
        assert fg_commit.rows_inserted == 10
        assert fg_commit.rows_updated == 5
        assert fg_commit.rows_deleted == 2
        assert fg_commit.last_active_commit_time == "2024-01-01T08:00:00Z"

    def test_get_delta_feature_group_commit_write_delta_rs(self, mocker):
        # Arrange
        last_commit = {
            "operation": "WRITE",
            "timestamp": "2024-01-02T12:00:00Z",
            "operationMetrics": {"num_added_rows": 10},
        }
        oldest_commit = {
            "timestamp": "2024-01-01T08:00:00Z",
        }

        mocker.patch(
            "hsfs.core.delta_engine.util._convert_event_time_to_timestamp",
            side_effect=lambda ts: ts,
        )
        mocker.patch(
            "hsfs.core.delta_engine.util._get_hudi_datestr_from_timestamp",
            side_effect=lambda ts: f"date-{ts}",
        )

        # Act
        fg_commit = DeltaEngine._get_delta_feature_group_commit(
            last_commit, oldest_commit
        )

        # Assert
        assert isinstance(fg_commit, FeatureGroupCommit)
        assert fg_commit.commit_time == "2024-01-02T12:00:00Z"
        assert fg_commit.commit_date_string == "date-2024-01-02T12:00:00Z"
        assert fg_commit.rows_inserted == 10
        assert fg_commit.rows_updated == 0
        assert fg_commit.rows_deleted == 0
        assert fg_commit.last_active_commit_time == "2024-01-01T08:00:00Z"

    def test_get_delta_feature_group_commit_other_delta_rs(self, mocker):
        # Arrange
        last_commit = {
            "operation": "OPTIMIZE",
            "timestamp": "2024-01-02T12:00:00Z",
            "operationMetrics": {},
        }
        oldest_commit = {
            "timestamp": "2024-01-01T08:00:00Z",
        }

        mocker.patch(
            "hsfs.core.delta_engine.util._convert_event_time_to_timestamp",
            side_effect=lambda ts: ts,
        )
        mocker.patch(
            "hsfs.core.delta_engine.util._get_hudi_datestr_from_timestamp",
            side_effect=lambda ts: f"date-{ts}",
        )

        # Act
        fg_commit = DeltaEngine._get_delta_feature_group_commit(
            last_commit, oldest_commit
        )

        # Assert
        assert isinstance(fg_commit, FeatureGroupCommit)
        assert fg_commit.commit_time == "2024-01-02T12:00:00Z"
        assert fg_commit.commit_date_string == "date-2024-01-02T12:00:00Z"
        assert fg_commit.rows_inserted == 0
        assert fg_commit.rows_updated == 0
        assert fg_commit.rows_deleted == 0
        assert fg_commit.last_active_commit_time == "2024-01-01T08:00:00Z"

    # ------------------------------------------------------------------
    # _can_use_append
    # ------------------------------------------------------------------

    def test_can_use_append_no_partition_key_returns_false(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn/p")
        fg.partition_key = []
        engine = DeltaEngine(1, "fs", fg, None, None)
        fg_source_table = mock.Mock()

        # Act
        result = engine._can_use_append(fg_source_table, mock.Mock())

        # Assert
        assert result is False
        fg_source_table.file_uris.assert_not_called()

    def test_can_use_append_no_overlap_returns_true(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn/p")
        fg.partition_key = ["month"]
        engine = DeltaEngine(1, "fs", fg, None, None)

        dataset = pa.table(
            {"month": ["2024-01", "2024-01", "2024-02"], "val": [1, 2, 3]}
        )
        fg_source_table = mock.Mock()
        fg_source_table.file_uris.return_value = []

        # Act
        result = engine._can_use_append(fg_source_table, dataset)

        # Assert
        assert result is True
        fg_source_table.file_uris.assert_called_once_with(
            partition_filters=[("month", "in", ["2024-01", "2024-02"])]
        )

    def test_can_use_append_overlap_returns_false(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn/p")
        fg.partition_key = ["month"]
        engine = DeltaEngine(1, "fs", fg, None, None)

        dataset = pa.table({"month": ["2024-01"], "val": [1]})
        fg_source_table = mock.Mock()
        fg_source_table.file_uris.return_value = [
            "hdfs://nn/p/month=2024-01/part-0.parquet"
        ]

        # Act
        result = engine._can_use_append(fg_source_table, dataset)

        # Assert
        assert result is False

    def test_can_use_append_exception_falls_back_to_false(self, mocker):
        # Arrange - any error in the overlap check must not crash the write path
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn/p")
        fg.partition_key = ["month"]
        engine = DeltaEngine(1, "fs", fg, None, None)

        dataset = pa.table({"month": ["2024-01"], "val": [1]})
        fg_source_table = mock.Mock()
        fg_source_table.file_uris.side_effect = RuntimeError("HDFS unavailable")

        # Act
        result = engine._can_use_append(fg_source_table, dataset)

        # Assert
        assert result is False

    # ------------------------------------------------------------------
    # _write_delta_rs_dataset routing: append vs merge
    # ------------------------------------------------------------------

    def _setup_fake_deltalake(self, mocker):
        """Inject a fake deltalake module and return the key mocks."""
        fake_write = mocker.Mock()
        fake_delta_table = mocker.Mock()
        fake_delta_table.merge.return_value.when_matched_update_all.return_value.when_not_matched_insert_all.return_value.execute = mocker.Mock()

        class _FakeTableNotFoundError(Exception):
            pass

        fake_deltalake = types.SimpleNamespace(
            DeltaTable=mocker.Mock(return_value=fake_delta_table),
            write_deltalake=fake_write,
        )
        fake_exceptions = types.SimpleNamespace(
            TableNotFoundError=_FakeTableNotFoundError,
        )
        mocker.patch.dict(
            sys.modules,
            {"deltalake": fake_deltalake, "deltalake.exceptions": fake_exceptions},
        )
        return fake_write, fake_delta_table

    def test_write_delta_rs_uses_append_when_no_overlap(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/projects/p1")
        fg.partition_key = ["month"]
        engine = DeltaEngine(1, "fs", fg, None, None)

        fake_write, _ = self._setup_fake_deltalake(mocker)
        mocker.patch.object(
            engine, "_get_delta_rs_location", return_value="hdfs://nn/p"
        )
        mocker.patch.object(engine, "_can_use_append", return_value=True)
        mocker.patch.object(
            engine, "_get_last_commit_metadata", return_value=mock.Mock()
        )

        dataset = pa.table({"month": ["2024-01"], "id": [1]})

        # Act
        engine._write_delta_rs_dataset(dataset)

        # Assert - plain append used, merge chain never invoked
        fake_write.assert_called_once()
        assert fake_write.call_args.kwargs.get("mode") == "append"

    def test_write_delta_rs_uses_merge_when_overlap(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/projects/p1")
        fg.partition_key = ["month"]
        fg.primary_key = ["id"]
        fg.event_time = None
        engine = DeltaEngine(1, "fs", fg, None, None)

        fake_write, fake_delta_table = self._setup_fake_deltalake(mocker)
        mocker.patch.object(
            engine, "_get_delta_rs_location", return_value="hdfs://nn/p"
        )
        mocker.patch.object(engine, "_can_use_append", return_value=False)
        mocker.patch.object(
            engine, "_get_last_commit_metadata", return_value=mock.Mock()
        )

        dataset = pa.table({"month": ["2024-01"], "id": [1]})

        # Act
        engine._write_delta_rs_dataset(dataset)

        # Assert - merge executed, plain append not called
        fake_delta_table.merge.assert_called_once()
        fake_delta_table.merge.return_value.when_matched_update_all.return_value.when_not_matched_insert_all.return_value.execute.assert_called_once()
        fake_write.assert_not_called()

    def _setup_fake_deltalake_insert(self, mocker):
        """Minimal fake deltalake module for operation=insert tests.

        Only sets up write_deltalake and a table that exists — no merge builder chain needed.
        """
        fake_write = mocker.Mock()

        class _FakeTableNotFoundError(Exception):
            pass

        fake_deltalake = types.SimpleNamespace(
            DeltaTable=mocker.Mock(return_value=mocker.Mock()),
            write_deltalake=fake_write,
        )
        fake_exceptions = types.SimpleNamespace(
            TableNotFoundError=_FakeTableNotFoundError,
        )
        mocker.patch.dict(
            sys.modules,
            {"deltalake": fake_deltalake, "deltalake.exceptions": fake_exceptions},
        )
        return fake_write

    def test_write_delta_rs_insert_operation_skips_merge(self, mocker):
        # Arrange: existing table, operation="insert" should append directly, bypassing merge
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/projects/p1")
        fg.primary_key = ["id"]
        fg.event_time = None
        engine = DeltaEngine(1, "fs", fg, None, None)

        fake_write = self._setup_fake_deltalake_insert(mocker)
        mocker.patch.object(
            engine, "_get_delta_rs_location", return_value="hdfs://nn/p"
        )
        mocker.patch.object(
            engine, "_get_last_commit_metadata", return_value=mock.Mock()
        )

        dataset = pa.table({"id": [1]})

        # Act
        engine._write_delta_rs_dataset(dataset, operation="insert")

        # Assert - plain append used
        fake_write.assert_called_once()
        assert fake_write.call_args.kwargs.get("mode") == "append"

    def test_write_delta_dataset_insert_operation_skips_merge(
        self, mocker, monkeypatch
    ):
        # Arrange: existing Spark delta table, operation="insert" should use append not merge
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        fg = _make_fg("hopsfs://nn:8020/p")
        fg.partition_key = []
        fg.primary_key = ["id"]
        fg.event_time = None
        engine = DeltaEngine(1, "fs", fg, spark, None)

        fake_delta_table_cls = mocker.MagicMock()
        fake_delta_table_cls.isDeltaTable.return_value = True

        fake_delta = types.ModuleType("delta")
        fake_delta_tables = types.ModuleType("delta.tables")
        fake_delta_tables.DeltaTable = fake_delta_table_cls
        monkeypatch.setitem(sys.modules, "delta", fake_delta)
        monkeypatch.setitem(sys.modules, "delta.tables", fake_delta_tables)

        mocker.patch.object(engine, "_get_last_commit_metadata", return_value="commit")

        dataset = mocker.MagicMock()

        # Act
        result = engine._write_delta_dataset(
            dataset, write_options={}, operation="insert"
        )

        # Assert - append write used, merge builder never invoked
        assert result == "commit"
        dataset.write.format.return_value.options.return_value.mode.assert_called_with(
            "append"
        )
        fake_delta_table_cls.forPath.assert_not_called()

    def test_save_delta_fg_passes_operation_spark(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        spark = mock.Mock()
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, spark, None)
        mocker.patch("hsfs.core.feature_group_api.FeatureGroupApi._commit")
        write_mock = mocker.patch.object(
            engine, "_write_delta_dataset", return_value=mock.Mock()
        )

        # Act
        engine._save_delta_fg(
            dataset=mock.Mock(),
            write_options={},
            validation_id=None,
            operation="insert",
        )

        # Assert - operation forwarded to _write_delta_dataset
        write_mock.assert_called_once()
        assert write_mock.call_args.args[2] == "insert"

    def test_save_delta_fg_passes_operation_rs(self, mocker):
        # Arrange
        _patch_client(mocker, is_external=False)
        fg = _make_fg("hopsfs://nn:8020/p")
        engine = DeltaEngine(1, "fs", fg, None, None)
        mocker.patch("hsfs.core.feature_group_api.FeatureGroupApi._commit")
        write_mock = mocker.patch.object(
            engine, "_write_delta_rs_dataset", return_value=mock.Mock()
        )

        # Act
        engine._save_delta_fg(
            dataset=mock.Mock(),
            write_options=None,
            validation_id=None,
            operation="insert",
        )

        # Assert - operation forwarded to _write_delta_rs_dataset
        write_mock.assert_called_once()
        assert write_mock.call_args.kwargs.get("operation") == "insert"


class TestDeltaEngineConnectMode:
    """Tests for DeltaEngine initialization in Spark Connect mode."""

    def test_warns_when_delta_extension_missing(self, mocker, caplog):
        """In Connect mode, warn if DeltaSparkSessionExtension is not configured."""
        _patch_apis(mocker)
        _patch_client(mocker, is_external=False)

        spark_session = mock.MagicMock()
        spark_session.conf.get.return_value = ""

        import logging

        with caplog.at_level(logging.WARNING, logger="hsfs.core.delta_engine"):
            DeltaEngine(
                feature_store_id=1,
                feature_store_name="fs",
                feature_group=_make_fg("hdfs:///path"),
                spark_session=spark_session,
                spark_context=None,
            )

        assert "Delta SQL extension not configured" in caplog.text

    def test_no_warning_when_delta_extension_present(self, mocker, caplog):
        """No warning when the extension is already on the session."""
        _patch_apis(mocker)
        _patch_client(mocker, is_external=False)

        spark_session = mock.MagicMock()
        spark_session.conf.get.return_value = "io.delta.sql.DeltaSparkSessionExtension"

        import logging

        with caplog.at_level(logging.WARNING, logger="hsfs.core.delta_engine"):
            DeltaEngine(
                feature_store_id=1,
                feature_store_name="fs",
                feature_group=_make_fg("hdfs:///path"),
                spark_session=spark_session,
                spark_context=None,
            )

        assert "Delta SQL extension not configured" not in caplog.text

    def test_classic_mode_skips_extension_check(self, mocker, caplog):
        """In classic Spark mode, the extension check is skipped entirely."""
        _patch_apis(mocker)
        _patch_client(mocker, is_external=False)

        spark_session = mock.MagicMock()
        spark_context = mock.MagicMock()

        import logging

        with caplog.at_level(logging.WARNING, logger="hsfs.core.delta_engine"):
            DeltaEngine(
                feature_store_id=1,
                feature_store_name="fs",
                feature_group=_make_fg("hdfs:///path"),
                spark_session=spark_session,
                spark_context=spark_context,
            )

        # conf.get should NOT have been called for extensions
        spark_session.conf.get.assert_not_called()
        assert "Delta SQL extension not configured" not in caplog.text

    def test_classic_mode_sets_delta_catalog(self, mocker):
        """In classic Spark mode, set spark.sql.catalog.spark_catalog at runtime."""
        _patch_apis(mocker)
        _patch_client(mocker, is_external=False)

        spark_session = mock.MagicMock()
        spark_context = mock.MagicMock()

        DeltaEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=_make_fg("hdfs:///path"),
            spark_session=spark_session,
            spark_context=spark_context,
        )

        spark_session.conf.set.assert_called_once_with(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )


class TestDeltaEngineGlueSync:
    def _glue_fg(self, mocker):
        from hsfs import storage_connector
        from hsfs.core import data_source

        connector = storage_connector.GlueConnector(
            id=2,
            name="glue",
            featurestore_id=1,
            access_key="ak",
            secret_key="sk",
            region="eu-north-1",
            database="hopsworks_featurestore",
        )
        fg = _make_fg("s3://ralfsbucket/iceberg-warehouse/ralfsglue.db/fg_1")
        fg.data_source = data_source.DataSource(
            storage_connector=connector, database="ralfsglue", table="fg_1"
        )
        fg.storage_connector = connector
        fg.features = [
            mock.MagicMock(name="id", type="bigint"),
            mock.MagicMock(name="text", type="string"),
        ]
        # MagicMock's ``name`` kwarg names the mock; set the attribute explicitly.
        fg.features[0].name = "id"
        fg.features[1].name = "text"
        return fg

    def test_sync_glue_catalog_registers_table(self, mocker):
        # Arrange
        _patch_apis(mocker)
        _patch_client(mocker, is_external=False)
        spark_session = mock.MagicMock()
        spark_context = mock.MagicMock()
        glue_client = mock.MagicMock()
        mocker.patch("boto3.client", return_value=glue_client)
        engine = DeltaEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=self._glue_fg(mocker),
            spark_session=spark_session,
            spark_context=spark_context,
        )

        # Act
        engine._sync_glue_catalog(
            "s3://ralfsbucket/iceberg-warehouse/ralfsglue.db/fg_1"
        )

        # Assert — registers via the Glue API, not Spark SQL DDL (a named Delta
        # catalog would NPE on its null delegate).
        spark_session.sql.assert_not_called()
        glue_client.create_table.assert_called_once()
        _, kwargs = glue_client.create_table.call_args
        assert kwargs["DatabaseName"] == "ralfsglue"
        table_input = kwargs["TableInput"]
        assert table_input["Name"] == "fg_1"
        assert table_input["Parameters"]["table_type"] == "DELTA"
        assert (
            table_input["StorageDescriptor"]["Location"]
            == "s3://ralfsbucket/iceberg-warehouse/ralfsglue.db/fg_1"
        )
        assert table_input["StorageDescriptor"]["Columns"] == [
            {"Name": "id", "Type": "bigint"},
            {"Name": "text", "Type": "string"},
        ]

    def test_sync_glue_catalog_noop_without_glue(self, mocker):
        # Arrange — non-Glue feature group must not touch the catalog.
        _patch_apis(mocker)
        _patch_client(mocker, is_external=False)
        spark_session = mock.MagicMock()
        engine = DeltaEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=_make_fg("hopsfs://nn:8020/p"),
            spark_session=spark_session,
            spark_context=mock.MagicMock(),
        )
        spark_session.sql.reset_mock()

        # Act
        engine._sync_glue_catalog("hopsfs://nn:8020/p")

        # Assert
        spark_session.sql.assert_not_called()


def test_commit_properties_become_a_delta_application_transaction(monkeypatch):
    import sys

    # The fake goes first: other tests leave one in sys.modules, and importorskip would
    # find it and not skip, leaving this to fail on an interpreter that has no real
    # deltalake. hops-deltalake is linux and darwin-arm64 only, so Windows is exactly
    # that interpreter.
    monkeypatch.delitem(sys.modules, "deltalake", raising=False)
    pytest.importorskip("deltalake")

    from hsfs.core.delta_engine import DeltaEngine

    assert DeltaEngine._commit_properties(None) is None
    assert DeltaEngine._commit_properties({"mode": "append"}) is None
    properties = DeltaEngine._commit_properties(
        {"commit_properties": {"app_id": "hopsworks_feature_log_7", "version": "3"}}
    )
    (transaction,) = properties.app_transactions
    assert (transaction.app_id, transaction.version) == ("hopsworks_feature_log_7", 3)
    several = DeltaEngine._commit_properties(
        {
            "commit_properties": {
                "transactions": [
                    {"app_id": "fg/chunk/a", "version": 1},
                    {"app_id": "fg/chunk/b", "version": 1},
                ]
            }
        }
    )
    assert [(t.app_id, t.version) for t in several.app_transactions] == [
        ("fg/chunk/a", 1),
        ("fg/chunk/b", 1),
    ]


class TestDeltaVersionAt:
    """The log-tail version resolution reads the newest commit files first."""

    @pytest.fixture(autouse=True)
    def _client(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        # the constructor also configures delta-rs from the feature store's connector
        mocker.patch.object(DeltaEngine, "_setup_delta_rs")

    @staticmethod
    def _engine_with_log(
        mocker, commit_timestamps_by_version, extra_files=(), file_times_by_version=None
    ):
        # The JVM gateway is emulated with mocks: a log listing plus one reader per file.
        # A commit file is written after its commitInfo timestamp, so its time defaults to a little later.
        file_times = {
            version: (timestamp or 0) + 7
            for version, timestamp in commit_timestamps_by_version.items()
        }
        file_times.update(file_times_by_version or {})
        files = [f"{version:020d}.json" for version in commit_timestamps_by_version]
        files.extend(extra_files)
        statuses = []
        for name in files:
            status = mocker.Mock()
            status.getPath.return_value.getName.return_value = name
            version = name.split(".")[0]
            status.getModificationTime.return_value = (
                file_times[int(version)] if name == f"{version}.json" else 0
            )
            statuses.append(status)
        fs = mocker.Mock()
        fs.listStatus.return_value = statuses
        fs.exists.side_effect = lambda path: path.name in files
        opened = []

        def open_file(path):
            opened.append(path.name)
            return mocker.Mock()

        fs.open.side_effect = open_file

        def make_path(*args):
            path = mocker.Mock()
            path.name = args[-1] if len(args) > 1 else args[0]
            path.getFileSystem.return_value = fs
            return path

        jvm = mocker.Mock()
        jvm.org.apache.hadoop.fs.Path.side_effect = make_path

        def make_reader(_stream_reader):
            reader = mocker.Mock()
            name = opened[-1]
            version = int(name.split(".")[0])
            timestamp = commit_timestamps_by_version[version]
            lines = ['{"add": {"path": "part-0.parquet"}}']
            if timestamp is not None:
                lines.append(
                    f'{{"commitInfo": {{"timestamp": {timestamp}, "operation": "WRITE"}}}}'
                )
            lines.append(None)
            reader.readLine.side_effect = lines
            return reader

        jvm.java.io.BufferedReader.side_effect = make_reader
        session = mocker.Mock()
        session._jvm = jvm
        session._jsc = mocker.Mock()
        fg = mocker.Mock()
        fg.name, fg.version = "fg", 1
        # the constructor configures a real session; the mock is attached afterwards
        engine = DeltaEngine(1, "fs", fg, None, None)
        engine._spark_session = session
        return engine, opened

    def test_latest_commit_needs_one_file(self, mocker):
        engine, opened = self._engine_with_log(mocker, {0: 1000, 1: 2000, 2: 3000})

        assert engine._delta_version_at("hdfs:///fg", 3000) == 2
        assert opened == ["00000000000000000002.json"]

    def test_walks_back_until_a_commit_at_or_before_the_end_time(self, mocker):
        engine, opened = self._engine_with_log(mocker, {0: 1000, 1: 2000, 2: 3000})

        assert engine._delta_version_at("hdfs:///fg", 2500) == 1
        # within the clock skew of the bound an older version may still be the one recorded at it
        assert opened == [
            "00000000000000000002.json",
            "00000000000000000001.json",
            "00000000000000000000.json",
        ]

    def test_the_walk_stops_a_clock_skew_below_the_bound(self, mocker):
        hour = 3600 * 1000
        engine, opened = self._engine_with_log(
            mocker, {0: 1 * hour, 1: 2 * hour, 2: 3 * hour}
        )

        assert engine._delta_version_at("hdfs:///fg", 3 * hour - 1) == 1
        assert opened == ["00000000000000000002.json", "00000000000000000001.json"]

    def test_a_recorded_commit_time_below_a_newer_backdated_version_resolves_to_its_version(
        self, mocker
    ):
        # version 3 was written by a writer with a clock behind version 2's, so it is stamped before it
        engine, _ = self._engine_with_log(mocker, {0: 900, 1: 1000, 2: 1200, 3: 950})

        assert engine._delta_version_at("hdfs:///fg", 1000) == 1

    def test_a_commit_file_time_resolves_to_its_version(self, mocker):
        # a Spark writer records the commit file's time, after the commitInfo timestamp
        engine, opened = self._engine_with_log(
            mocker, {0: 1000, 1: 2000, 2: 3000}, file_times_by_version={1: 2100}
        )

        assert engine._delta_version_at("hdfs:///fg", 2100) == 1
        assert opened == ["00000000000000000002.json", "00000000000000000001.json"]

    def test_a_skewed_older_commit_does_not_hide_the_version_that_recorded_the_bound(
        self, mocker
    ):
        # version 1 was written by a writer with a clock ahead of version 2's writer
        engine, _ = self._engine_with_log(mocker, {0: 1000, 1: 3500, 2: 3000, 3: 4000})

        assert engine._delta_version_at("hdfs:///fg", 3000) == 2

    def test_end_time_before_every_commit_pins_the_earliest_version(self, mocker):
        engine, _ = self._engine_with_log(mocker, {3: 1000, 4: 2000})

        assert engine._delta_version_at("hdfs:///fg", 10) == 3

    def test_checkpoints_and_compacted_files_are_not_commits(self, mocker):
        engine, opened = self._engine_with_log(
            mocker,
            {0: 1000, 1: 2000},
            extra_files=[
                "00000000000000000001.checkpoint.parquet",
                "00000000000000000002.checkpoint.0000000000000000abcd.json",
                "00000000000000000000.00000000000000000001.compacted.json",
                "_last_checkpoint",
            ],
        )

        assert engine._delta_version_at("hdfs:///fg", 5000) == 1
        assert opened == ["00000000000000000001.json", "00000000000000000000.json"]

    def test_a_commit_file_without_commit_info_leaves_the_version_to_the_full_scan(
        self, mocker
    ):
        # commitInfo past the line limit reads as none; skipping it would pin the version before it
        engine, _ = self._engine_with_log(mocker, {0: 1000, 1: None, 2: 3000})

        assert engine._delta_version_at("hdfs:///fg", 2500) is None

    def test_a_bound_further_back_than_the_tail_leaves_the_version_to_the_full_scan(
        self, mocker
    ):
        engine, opened = self._engine_with_log(mocker, {v: 1000 + v for v in range(10)})
        engine._DELTA_LOG_TAIL_MAX_VERSIONS = 3

        assert engine._delta_version_at("hdfs:///fg", 1005) is None
        assert len(opened) == 3
        # within the tail the version is found
        assert engine._delta_version_at("hdfs:///fg", 1007) == 7

    def test_the_starting_version_leaves_out_the_commit_recorded_at_the_start(
        self, mocker
    ):
        engine, _ = self._engine_with_log(mocker, {0: 1000, 1: 2000, 2: 3000})

        assert engine._delta_starting_version("hdfs:///fg", 2000) == 2
        assert engine._delta_starting_version("hdfs:///fg", 2500) == 2
        assert engine._delta_starting_version("hdfs:///fg", 1500) == 1

    def test_the_starting_version_leaves_out_a_commit_recorded_at_its_file_time(
        self, mocker
    ):
        # a Spark writer records the commit file's time, after the commitInfo timestamp
        engine, _ = self._engine_with_log(
            mocker, {0: 1000, 1: 2000, 2: 3000}, file_times_by_version={1: 2100}
        )

        assert engine._delta_starting_version("hdfs:///fg", 2100) == 2

    def test_a_start_past_the_latest_commit_info_starts_at_the_latest_version(
        self, mocker
    ):
        # A Spark writer records the commit file's time, so the backend can place the latest commit after a start that its commitInfo timestamp precedes.
        engine, _ = self._engine_with_log(
            mocker, {0: 1000, 1: 2000}, file_times_by_version={1: 2100}
        )

        assert engine._delta_starting_version("hdfs:///fg", 2050) == 1

    def test_a_bound_far_back_reads_only_the_commits_around_it(self, mocker):
        hour = 3600 * 1000
        engine, opened = self._engine_with_log(
            mocker, {v: v * hour for v in range(1, 1001)}
        )

        assert engine._delta_version_at("hdfs:///fg", 2 * hour) == 2
        assert engine._delta_starting_version("hdfs:///fg", 2 * hour + 1) == 3
        assert set(opened) <= {f"{v:020d}.json" for v in (1, 2, 3)}

    def test_a_start_before_every_commit_starts_at_the_earliest_version(self, mocker):
        engine, _ = self._engine_with_log(mocker, {3: 1000, 4: 2000})

        assert engine._delta_starting_version("hdfs:///fg", 10) == 3

    def test_the_starting_version_falls_back_to_the_full_scan(self, mocker):
        fg = mocker.Mock()
        fg.name, fg.version = "fg", 1
        engine = DeltaEngine(1, "fs", fg, None, None)
        engine._spark_session = mocker.Mock(spec=[])  # Spark Connect: no _jvm
        mocker.patch.object(
            engine, "_get_delta_commits", return_value=[(0, 1000), (1, 2000)]
        )

        assert engine._delta_starting_version("hdfs:///fg", 500) == 0
        assert engine._delta_starting_version("hdfs:///fg", 1000) == 1
        assert engine._delta_starting_version("hdfs:///fg", 1500) == 1
        # Delta rejects a starting version past the latest one
        assert engine._delta_starting_version("hdfs:///fg", 2050) == 1

    def test_without_a_jvm_the_caller_falls_back(self, mocker):
        fg = mocker.Mock()
        fg.name, fg.version = "fg", 1
        engine = DeltaEngine(1, "fs", fg, None, None)
        engine._spark_session = mocker.Mock(spec=[])  # Spark Connect: no _jvm

        assert engine._delta_version_at("hdfs:///fg", 1000) is None

    def test_read_options_use_the_tail_before_the_full_scan(self, mocker):
        fg = mocker.Mock()
        fg.name, fg.version = "fg", 1
        engine = DeltaEngine(1, "fs", fg, None, None)
        mocker.patch.object(engine, "_delta_version_at", return_value=7)
        full_scan = mocker.patch.object(engine, "_get_delta_commits")
        alias = mocker.Mock()
        alias.left_feature_group_start_timestamp = None
        alias.left_feature_group_end_timestamp = 3000
        alias.left_feature_group_end_version = None

        options = engine._setup_delta_read_opts(alias, location="hdfs:///fg")

        assert options == {engine.DELTA_QUERY_TIME_TRAVEL_AS_OF_VERSION: 7}
        full_scan.assert_not_called()

    def test_read_options_fall_back_to_the_full_scan(self, mocker):
        fg = mocker.Mock()
        fg.name, fg.version = "fg", 1
        engine = DeltaEngine(1, "fs", fg, None, None)
        mocker.patch.object(engine, "_delta_version_at", return_value=None)
        mocker.patch.object(
            engine, "_get_delta_commits", return_value=[(0, 1000), (1, 2000)]
        )
        alias = mocker.Mock()
        alias.left_feature_group_start_timestamp = None
        alias.left_feature_group_end_timestamp = 1500
        alias.left_feature_group_end_version = None

        options = engine._setup_delta_read_opts(alias, location="hdfs:///fg")

        assert options == {engine.DELTA_QUERY_TIME_TRAVEL_AS_OF_VERSION: 0}


class TestDeltaRsStorageOptionsS3:
    @staticmethod
    def _options(mocker, **connector_fields):
        from hsfs import storage_connector

        _patch_client(mocker, is_external=False)
        _patch_apis(mocker)
        fg = _make_fg("s3://landing/fg")
        fg.storage_connector = storage_connector.S3Connector(
            id=1,
            name="s3",
            featurestore_id=1,
            bucket="landing",
            access_key="ak",
            secret_key="sk",
            region="us-east-1",
            **connector_fields,
        )
        engine = DeltaEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=fg,
            spark_session=None,
            spark_context=None,
        )
        return engine._get_delta_rs_storage_options()

    def test_aws_data_source_gets_only_credentials_and_region(self, mocker):
        assert self._options(mocker) == {
            "AWS_ACCESS_KEY_ID": "ak",
            "AWS_SECRET_ACCESS_KEY": "sk",
            "AWS_REGION": "us-east-1",
        }

    def test_path_style_endpoint_is_used_as_given(self, mocker):
        options = self._options(
            mocker, endpoint="https://s3.example.com:9021", path_style_access=True
        )

        assert options["AWS_ENDPOINT_URL"] == "https://s3.example.com:9021"
        assert options["AWS_VIRTUAL_HOSTED_STYLE_REQUEST"] == "false"
        assert "AWS_ALLOW_HTTP" not in options

    def test_virtual_hosted_endpoint_names_the_bucket(self, mocker):
        options = self._options(mocker, endpoint="https://s3.example.com:9021")

        assert options["AWS_ENDPOINT_URL"] == "https://landing.s3.example.com:9021"
        assert options["AWS_VIRTUAL_HOSTED_STYLE_REQUEST"] == "true"

    def test_http_endpoint_allows_http(self, mocker):
        options = self._options(
            mocker,
            endpoint="http://minio.hopsworks.svc.cluster.local:9000",
            path_style_access=True,
        )

        assert options["AWS_ALLOW_HTTP"] == "true"


class TestReplaceWrite:
    """`write_options["replace"]` on a local delta-rs table: one overwrite commit, with a predicate built from a typed bound."""

    @pytest.fixture
    def deltalake(self, monkeypatch):
        # The fake goes first: other tests leave one in sys.modules, and importorskip
        # would find it and not skip where there is no real deltalake.
        monkeypatch.delitem(sys.modules, "deltalake", raising=False)
        monkeypatch.delitem(sys.modules, "deltalake.exceptions", raising=False)
        return pytest.importorskip("deltalake")

    @pytest.fixture
    def engine(self, mocker, tmp_path, deltalake):
        _patch_client(mocker, is_external=False)
        fg = _make_fg(str(tmp_path))
        fg.primary_key = ["country"]
        fg.event_time = "metric_time__day"
        fg.partition_key = []
        fg.online_enabled = False
        engine = DeltaEngine(1, "fs", fg, None, None)
        mocker.patch.object(
            engine, "_get_delta_rs_location", return_value=str(tmp_path)
        )
        mocker.patch.object(engine, "_get_delta_rs_storage_options", return_value={})
        mocker.patch.object(engine, "_cluster_columns", return_value=[])
        return engine

    @staticmethod
    def _table(rows, time_type=None):
        time_type = time_type or pa.timestamp("us")
        return pa.table(
            {
                "country": pa.array([r[0] for r in rows], pa.string()),
                "metric_time__day": pa.array([r[1] for r in rows], time_type),
                "revenue": pa.array([r[2] for r in rows], pa.float64()),
            }
        )

    @staticmethod
    def _rows(location, deltalake):
        table = deltalake.DeltaTable(location).to_pyarrow_table()
        return sorted(
            (r["country"], r["metric_time__day"], r["revenue"])
            for r in table.to_pylist()
        )

    def _seed(self, engine, deltalake, time_type=None, day=None):
        day = day or (lambda d: datetime(2026, 11, d))
        deltalake.write_deltalake(
            engine._get_delta_rs_location(),
            self._table(
                [("SE", day(1), 1.0), ("SE", day(2), 2.0), ("NO", day(3), 3.0)],
                time_type,
            ),
        )

    def test_true_replaces_every_row_in_one_commit(self, engine, deltalake):
        self._seed(engine, deltalake)
        location = engine._get_delta_rs_location()
        before = deltalake.DeltaTable(location).version()

        commit = engine._write_delta_rs_dataset(
            self._table([("DK", datetime(2026, 11, 5), 5.0)]),
            write_options={"replace": True},
        )

        assert self._rows(location, deltalake) == [("DK", datetime(2026, 11, 5), 5.0)]
        assert deltalake.DeltaTable(location).version() == before + 1
        assert commit.rows_inserted == 1

    def test_an_empty_dataset_replaces_every_row_with_nothing(self, engine, deltalake):
        self._seed(engine, deltalake)

        engine._write_delta_rs_dataset(self._table([]), write_options={"replace": True})

        assert self._rows(engine._get_delta_rs_location(), deltalake) == []

    @pytest.mark.parametrize(
        "bound",
        [
            datetime(2026, 11, 2),
            date(2026, 11, 2),
            datetime(2026, 11, 2, 1, 0, tzinfo=timezone(timedelta(hours=1))),
        ],
        ids=["naive_is_utc", "date", "aware_is_converted_to_utc"],
    )
    def test_a_bound_replaces_only_the_rows_at_or_after_it(
        self, engine, deltalake, bound
    ):
        self._seed(engine, deltalake)

        engine._write_delta_rs_dataset(
            self._table([("NO", datetime(2026, 11, 3), 30.0)]),
            write_options={"replace": bound},
        )

        # SE on the 2nd is gone although the new rows do not name it; the 1st is untouched.
        assert self._rows(engine._get_delta_rs_location(), deltalake) == [
            ("NO", datetime(2026, 11, 3), 30.0),
            ("SE", datetime(2026, 11, 1), 1.0),
        ]

    def test_a_date_event_time_takes_the_same_bound(self, engine, deltalake):
        self._seed(engine, deltalake, pa.date32(), day=lambda d: date(2026, 11, d))

        engine._write_delta_rs_dataset(
            self._table([], pa.date32()), write_options={"replace": date(2026, 11, 3)}
        )

        assert self._rows(engine._get_delta_rs_location(), deltalake) == [
            ("SE", date(2026, 11, 1), 1.0),
            ("SE", date(2026, 11, 2), 2.0),
        ]

    def test_a_row_before_the_bound_fails_the_write_and_changes_nothing(
        self, engine, deltalake
    ):
        self._seed(engine, deltalake)
        location = engine._get_delta_rs_location()
        before = self._rows(location, deltalake)
        from deltalake.exceptions import DeltaError

        with pytest.raises(DeltaError, match="Invalid data"):
            engine._write_delta_rs_dataset(
                self._table([("SE", datetime(2026, 11, 1), 9.0)]),
                write_options={"replace": datetime(2026, 11, 2)},
            )

        assert self._rows(location, deltalake) == before

    def test_the_first_write_creates_the_table(self, engine, deltalake):
        engine._write_delta_rs_dataset(
            self._table([("SE", datetime(2026, 11, 1), 1.0)]),
            write_options={"replace": datetime(2026, 11, 1)},
        )

        assert self._rows(engine._get_delta_rs_location(), deltalake) == [
            ("SE", datetime(2026, 11, 1), 1.0)
        ]

    @pytest.mark.parametrize(
        "write_options",
        [{"replace": True}, {"mode": "append"}],
        ids=["replace", "append"],
    )
    def test_a_table_with_zoned_timestamps_takes_zone_less_rows(
        self, engine, deltalake, write_options
    ):
        # Spark and Hopsworks create the table with zoned timestamps and no timestampNtz table feature, and delta-rs refuses zone-less ones on an overwrite or an append.
        utc = pa.timestamp("us", tz="UTC")
        self._seed(engine, deltalake, utc)
        location = engine._get_delta_rs_location()
        protocol = deltalake.DeltaTable(location).protocol()

        engine._write_delta_rs_dataset(
            self._table([("DK", datetime(2026, 11, 5), 5.0)]),
            write_options=write_options,
        )

        rows = self._rows(location, deltalake)
        assert ("DK", datetime(2026, 11, 5, tzinfo=timezone.utc), 5.0) in rows
        assert len(rows) == (1 if "replace" in write_options else 4)
        table = deltalake.DeltaTable(location)
        assert table.protocol() == protocol
        assert (
            pa.schema(table.schema().to_arrow()).field("metric_time__day").type == utc
        )

    @staticmethod
    def _nested(shape, tz):
        ts = pa.timestamp("us", tz=tz)
        return {
            "struct": pa.struct(
                [pa.field("created_at", ts), pa.field("source", pa.string())]
            ),
            "list": pa.list_(ts),
            "map": pa.map_(pa.string(), ts),
        }[shape]

    @staticmethod
    def _nested_value(shape, day):
        return {
            "struct": {"created_at": day, "source": "crm"},
            "list": [day, day],
            "map": [("created", day)],
        }[shape]

    @pytest.mark.parametrize("shape", ["struct", "list", "map"])
    @pytest.mark.parametrize(
        "write_options",
        [{"replace": True}, {"mode": "append"}],
        ids=["replace", "append"],
    )
    def test_a_nested_zoned_timestamp_takes_zone_less_rows(
        self, engine, deltalake, shape, write_options
    ):
        # The timestampNtz table feature is needed for a zone-less timestamp at any depth.
        location = engine._get_delta_rs_location()

        def table(day, tz):
            return pa.table(
                {
                    "country": pa.array(["SE"], pa.string()),
                    "payload": pa.array(
                        [self._nested_value(shape, day)], self._nested(shape, tz)
                    ),
                }
            )

        deltalake.write_deltalake(
            location, table(datetime(2026, 11, 1, tzinfo=timezone.utc), "UTC")
        )
        protocol = deltalake.DeltaTable(location).protocol()

        engine._write_delta_rs_dataset(
            table(datetime(2026, 11, 5), None), write_options=write_options
        )

        written = deltalake.DeltaTable(location)
        assert written.protocol() == protocol
        assert pa.schema(written.schema().to_arrow()).field(
            "payload"
        ).type == self._nested(shape, "UTC")
        payloads = written.to_pyarrow_table().column("payload").to_pylist()
        expected = self._nested_value(shape, datetime(2026, 11, 5, tzinfo=timezone.utc))
        if shape == "map":
            expected = [tuple(entry) for entry in expected]
            payloads = [[tuple(entry) for entry in p] for p in payloads]
        assert expected in payloads
        assert len(payloads) == (1 if "replace" in write_options else 2)

    def test_a_dataset_without_zone_less_timestamps_does_not_read_the_schema(
        self, mocker
    ):
        dataset = pa.table(
            {
                "id": pa.array([1]),
                "ts": pa.array([0], pa.timestamp("us", tz="UTC")),
                "payload": pa.array([[0]], pa.list_(pa.timestamp("us", tz="UTC"))),
            }
        )
        delta_table = mocker.Mock()

        assert DeltaEngine._match_table_timestamp_zones(dataset, delta_table) is dataset
        delta_table.schema.assert_not_called()

    def test_save_records_the_feature_group_commit(self, engine, deltalake, mocker):
        self._seed(engine, deltalake)
        commit = mocker.patch("hsfs.core.feature_group_api.FeatureGroupApi._commit")

        engine._save_delta_fg(
            pd.DataFrame(
                {
                    "country": ["SE", "NO"],
                    "metric_time__day": pd.to_datetime(["2026-11-04", "2026-11-04"]),
                    "revenue": [4.0, 5.0],
                }
            ),
            write_options={"replace": True},
        )

        fg, fg_commit = commit.call_args.args
        assert fg is engine._feature_group
        assert fg_commit.rows_inserted == 2

    @pytest.mark.parametrize(
        ("value", "message"),
        [
            ("2026-11-02' OR '1'='1", "must be True or a date or datetime"),
            (1794050000, "must be True or a date or datetime"),
        ],
    )
    def test_a_bound_that_is_not_a_date_is_refused(self, engine, value, message):
        with pytest.raises(FeatureStoreException, match=message):
            engine._replace_predicate(value)

    def test_the_predicate_is_built_from_the_typed_bound(self, engine):
        assert engine._replace_predicate(True) is None
        assert engine._replace_predicate(datetime(2026, 11, 2, 3, 4, 5, 6)) == (
            "\"metric_time__day\" >= '2026-11-02T03:04:05.000006'"
        )

    def test_a_bound_needs_an_event_time(self, engine):
        engine._feature_group.event_time = None

        with pytest.raises(FeatureStoreException, match="no event time"):
            engine._replace_predicate(date(2026, 11, 2))

    def test_an_event_time_name_outside_identifiers_is_refused(self, engine):
        engine._feature_group.event_time = 'day" OR 1=1 --'

        with pytest.raises(FeatureStoreException, match="cannot be used"):
            engine._replace_predicate(date(2026, 11, 2))

    def test_an_online_feature_group_is_refused(self, engine):
        engine._feature_group.online_enabled = True

        with pytest.raises(FeatureStoreException, match="online"):
            engine._replace_predicate(True)

    def test_spark_refuses_rather_than_upserting(self, mocker):
        _patch_client(mocker, is_external=False)
        spark = mocker.MagicMock()
        engine = DeltaEngine(1, "fs", _make_fg("hopsfs://nn:8020/p"), spark, None)

        with pytest.raises(FeatureStoreException, match="Python engine only"):
            engine._write_delta_dataset(mocker.Mock(), {"replace": True})


class _DeltaLog:
    """A Delta log as delta-rs reads it: the version of each commit's `export` transaction, and the data files at the head."""

    def __init__(self, transactions, files=("part-0.parquet",)):
        self.transactions = transactions
        self.files = list(files)
        self.at = len(transactions) - 1
        self.loaded = []

    def __call__(self, location, storage_options=None):
        return self

    def version(self):
        return self.at

    def load_as_version(self, version):
        self.loaded.append(version)
        self.at = version

    def transaction_version(self, app_id):
        assert app_id == "export"
        return self.transactions[self.at]

    def file_uris(self):
        return self.files


class TestDeltaRsLog:
    @pytest.fixture
    def engine(self, mocker):
        _patch_client(mocker, is_external=False)
        _patch_apis(mocker, lb_domain="nn.example.com", username="user1")
        engine = DeltaEngine(1, "fs", _make_fg("hopsfs://nn:8020/p"), None, None)
        mocker.patch.object(engine, "_get_delta_rs_storage_options", return_value={})
        return engine

    @pytest.fixture
    def log(self, mocker, monkeypatch):
        def install(*args, **kwargs):
            delta_log = _DeltaLog(*args, **kwargs)
            _patch_deltalake_modules(mocker, monkeypatch, delta_log)
            return delta_log

        return install

    def test_the_head_is_the_transactions_commit(self, engine, log):
        delta_log = log([None, 76, 77])

        assert engine._transaction_commit("export", 77, 100) == 2
        assert delta_log.loaded == [1]

    def test_a_later_commit_of_another_writer_is_skipped(self, engine, log):
        log([None, 76, 77, 77, 77])

        assert engine._transaction_commit("export", 77, 100) == 2

    def test_the_first_commit_of_the_table(self, engine, log):
        log([77])

        assert engine._transaction_commit("export", 77, 100) == 0

    def test_a_log_without_the_transaction(self, engine, log):
        log([None, 76, 78])

        assert engine._transaction_commit("export", 77, 100) is None

    def test_the_search_is_bounded(self, engine, log):
        log([77] * 10)

        assert engine._transaction_commit("export", 77, 3) is None

    def test_a_table_no_commit_created_has_no_data_and_no_transaction(
        self, engine, mocker, monkeypatch
    ):
        table = mocker.Mock()
        _, table_not_found_error = _patch_deltalake_modules(mocker, monkeypatch, table)
        table.side_effect = table_not_found_error("none")

        assert engine._has_data() is False
        assert engine._transaction_commit("export", 77, 100) is None

    def test_a_table_created_empty_has_no_data(self, engine, log):
        log([None], files=())

        assert engine._has_data() is False

    def test_a_table_with_a_data_file_has_data(self, engine, log):
        log([None, 77])

        assert engine._has_data() is True


class TestMergeKeyBounds:
    """A delta-rs upsert or delete on a local table reads only the files the source's keys can be in."""

    @pytest.fixture
    def deltalake(self, monkeypatch):
        monkeypatch.delitem(sys.modules, "deltalake", raising=False)
        monkeypatch.delitem(sys.modules, "deltalake.exceptions", raising=False)
        return pytest.importorskip("deltalake")

    @pytest.fixture
    def engine(self, mocker, tmp_path, deltalake):
        _patch_client(mocker, is_external=False)
        fg = _make_fg(str(tmp_path))
        fg.primary_key = ["id"]
        fg.event_time = None
        fg.partition_key = []
        fg.online_enabled = False
        engine = DeltaEngine(1, "fs", fg, None, None)
        mocker.patch.object(
            engine, "_get_delta_rs_location", return_value=str(tmp_path)
        )
        mocker.patch.object(engine, "_get_delta_rs_storage_options", return_value={})
        mocker.patch.object(engine, "_cluster_columns", return_value=[])
        return engine

    @staticmethod
    def _last_metrics(engine, deltalake):
        commit = deltalake.DeltaTable(engine._get_delta_rs_location()).history(1)[0]
        assert commit["operation"] == "MERGE"
        return commit["operationMetrics"]

    @staticmethod
    def _rows(engine, deltalake):
        table = deltalake.DeltaTable(engine._get_delta_rs_location()).to_pyarrow_table()
        return sorted((r["id"], r["v"]) for r in table.to_pylist())

    def _one_row_writes(self, engine, ids):
        for i in ids:
            engine._write_delta_rs_dataset(
                pa.table({"id": pa.array([i], pa.int64()), "v": [float(i)]})
            )

    def test_an_upsert_of_one_key_reads_one_file(self, engine, deltalake):
        self._one_row_writes(engine, range(20))

        engine._write_delta_rs_dataset(
            pa.table({"id": pa.array([7], pa.int64()), "v": [70.0]})
        )

        metrics = self._last_metrics(engine, deltalake)
        assert metrics["num_target_files_scanned"] == 1
        assert metrics["num_target_files_skipped_during_scan"] >= 19
        rows = self._rows(engine, deltalake)
        assert len(rows) == 20
        assert (7, 70.0) in rows

    def test_an_upsert_of_a_new_key_reads_no_file(self, engine, deltalake):
        self._one_row_writes(engine, range(20))

        engine._write_delta_rs_dataset(
            pa.table({"id": pa.array([100], pa.int64()), "v": [100.0]})
        )

        assert self._last_metrics(engine, deltalake)["num_target_files_scanned"] == 0
        assert len(self._rows(engine, deltalake)) == 21

    def test_a_pandas_delete_reads_one_file(self, engine, deltalake, mocker):
        self._one_row_writes(engine, range(20))
        mocker.patch.object(engine, "_feature_group_api")

        engine._delete_record(pd.DataFrame({"id": [3]}))

        metrics = self._last_metrics(engine, deltalake)
        assert metrics["num_target_files_scanned"] == 1
        assert [r[0] for r in self._rows(engine, deltalake)] == [
            i for i in range(20) if i != 3
        ]

    def test_string_keys_with_a_quote_are_bounded(self, engine, deltalake):
        for key in ["a", "o'neil", "z"]:
            engine._write_delta_rs_dataset(pa.table({"id": [key], "v": [1.0]}))

        engine._write_delta_rs_dataset(pa.table({"id": ["o'neil"], "v": [2.0]}))

        assert self._last_metrics(engine, deltalake)["num_target_files_scanned"] == 1
        assert self._rows(engine, deltalake) == [
            ("a", 1.0),
            ("o'neil", 2.0),
            ("z", 1.0),
        ]

    def test_date_keys_are_bounded(self, engine, deltalake):
        for day in range(1, 6):
            engine._write_delta_rs_dataset(
                pa.table({"id": [date(2026, 12, day)], "v": [float(day)]})
            )

        engine._write_delta_rs_dataset(
            pa.table({"id": [date(2026, 12, 2)], "v": [20.0]})
        )

        assert self._last_metrics(engine, deltalake)["num_target_files_scanned"] == 1
        assert (date(2026, 12, 2), 20.0) in self._rows(engine, deltalake)

    def test_a_float_key_gets_no_bound_and_still_upserts(self, engine, deltalake):
        for key in [1.5, 2.5]:
            engine._write_delta_rs_dataset(pa.table({"id": [key], "v": [1.0]}))

        engine._write_delta_rs_dataset(pa.table({"id": [2.5], "v": [2.0]}))

        assert self._last_metrics(engine, deltalake)["num_target_files_scanned"] == 2
        assert self._rows(engine, deltalake) == [(1.5, 1.0), (2.5, 2.0)]

    def test_a_partition_value_with_a_quote_upserts(self, engine, deltalake):
        engine._feature_group.partition_key = ["p"]
        for v in [1.0, 2.0]:
            engine._write_delta_rs_dataset(
                pa.table({"id": pa.array([1], pa.int64()), "p": ["it's"], "v": [v]})
            )

        table = deltalake.DeltaTable(engine._get_delta_rs_location()).to_pyarrow_table()
        assert table.to_pylist() == [{"id": 1, "p": "it's", "v": 2.0}]

    def test_a_delete_with_ints_on_a_string_key_deletes_what_base_deletes(
        self, engine, deltalake, mocker
    ):
        for key in ["9", "10", "11"]:
            engine._write_delta_rs_dataset(pa.table({"id": [key], "v": [1.0]}))
        mocker.patch.object(engine, "_feature_group_api")

        engine._delete_record(pd.DataFrame({"id": [9, 10]}))

        assert self._rows(engine, deltalake) == [("11", 1.0)]

    def test_an_upsert_with_strings_on_an_int_key_updates_and_does_not_insert(
        self, engine, deltalake
    ):
        self._one_row_writes(engine, [9, 10, 11])

        engine._write_delta_rs_dataset(pa.table({"id": ["10"], "v": [100.0]}))

        assert self._rows(engine, deltalake) == [(9, 9.0), (10, 100.0), (11, 11.0)]


class TestAutoCompact:
    """delta-rs writes through `_save_delta_fg` on a local table compact once they leave 50 small files."""

    @pytest.fixture
    def deltalake(self, monkeypatch):
        monkeypatch.delitem(sys.modules, "deltalake", raising=False)
        monkeypatch.delitem(sys.modules, "deltalake.exceptions", raising=False)
        return pytest.importorskip("deltalake")

    @pytest.fixture
    def engine(self, mocker, tmp_path, deltalake):
        _patch_client(mocker, is_external=False)
        fg = _make_fg(str(tmp_path))
        fg.primary_key = ["id"]
        fg.event_time = None
        fg.partition_key = []
        fg.online_enabled = False
        engine = DeltaEngine(1, "fs", fg, None, None)
        mocker.patch.object(
            engine, "_get_delta_rs_location", return_value=str(tmp_path)
        )
        mocker.patch.object(engine, "_get_delta_rs_storage_options", return_value={})
        mocker.patch.object(engine, "_cluster_columns", return_value=[])
        api = mocker.patch.object(engine, "_feature_group_api")
        api._commit.side_effect = lambda fg, commit: commit
        return engine

    @staticmethod
    def _write(engine, i, v=None):
        return engine._save_delta_fg(
            pa.table(
                {"id": pa.array([i], pa.int64()), "v": [float(i if v is None else v)]}
            ),
            write_options={},
        )

    @staticmethod
    def _table(engine, deltalake):
        return deltalake.DeltaTable(engine._get_delta_rs_location())

    def _files(self, engine, deltalake):
        return len(self._table(engine, deltalake).file_uris())

    def test_one_row_upserts_stay_under_the_small_file_bound(self, engine, deltalake):
        for i in range(60):
            self._write(engine, i)

        assert self._files(engine, deltalake) < DeltaEngine.AUTO_COMPACT_MIN_FILES
        rows = self._table(engine, deltalake).to_pyarrow_table().to_pylist()
        assert sorted(r["id"] for r in rows) == list(range(60))

    def test_the_table_property_turns_it_off(self, engine, deltalake):
        self._write(engine, 0)
        self._table(engine, deltalake).alter.set_table_properties(
            {DeltaEngine.AUTO_COMPACT_PROPERTY: "false"}
        )
        for i in range(1, 60):
            self._write(engine, i)

        assert self._files(engine, deltalake) >= 60
        operations = [c["operation"] for c in self._table(engine, deltalake).history()]
        assert "OPTIMIZE" not in operations

    def test_the_registered_commit_is_the_data_commit(self, engine, deltalake):
        commits = []
        for i in range(2 * DeltaEngine.AUTO_COMPACT_MIN_FILES):
            commits.append(self._write(engine, i))
            if self._table(engine, deltalake).history(1)[0]["operation"] == "OPTIMIZE":
                break

        assert self._table(engine, deltalake).history(1)[0]["operation"] == "OPTIMIZE"
        compacted_at = self._table(engine, deltalake).version()
        assert commits[-1].table_version == compacted_at - 1
        assert engine._feature_group_api._commit.call_count == len(commits)
        registered = [
            c.args[1].table_version
            for c in engine._feature_group_api._commit.call_args_list
        ]
        assert compacted_at not in registered

    def test_a_conflicting_compaction_keeps_the_write(
        self, engine, deltalake, mocker, caplog
    ):
        for i in range(DeltaEngine.AUTO_COMPACT_MIN_FILES - 1):
            self._write(engine, i)
        from deltalake.table import TableOptimizer

        real_compact = TableOptimizer.compact

        def compact_after_a_concurrent_delete(optimizer, *args, **kwargs):
            # Another writer commits between this engine's read of the table and its compaction's commit.
            self._table(engine, deltalake).delete("id = 0")
            return real_compact(optimizer, *args, **kwargs)

        mocker.patch.object(
            TableOptimizer, "compact", compact_after_a_concurrent_delete
        )
        before = self._table(engine, deltalake).version()

        commit = self._write(engine, 999)

        assert commit.table_version == before + 1
        history = [c["operation"] for c in self._table(engine, deltalake).history(3)]
        assert history[0] == "DELETE"
        assert "OPTIMIZE" not in history
        assert "the write itself is committed" in caplog.text

    def test_delta_rs_refuses_a_stale_writer_of_an_existing_key_after_a_compaction(
        self, engine, deltalake
    ):
        # Pins delta-rs's own conflict check, which hsfs does not retry: the user sees CommitFailedError.
        for i in range(DeltaEngine.AUTO_COMPACT_MIN_FILES - 1):
            self._write(engine, i)
        stale = self._table(engine, deltalake)
        self._write(engine, 999)
        assert self._table(engine, deltalake).history(1)[0]["operation"] == "OPTIMIZE"

        with pytest.raises(deltalake.exceptions.CommitFailedError):
            stale.merge(
                pa.table({"id": pa.array([3], pa.int64()), "v": [30.0]}),
                "t.id == s.id AND t.id >= 3 AND t.id <= 3",
                source_alias="s",
                target_alias="t",
            ).when_matched_update_all().when_not_matched_insert_all().execute()

    def test_a_write_that_also_sets_a_table_property_stays_bounded(
        self, engine, deltalake
    ):
        # Each insert sets delta.enableChangeDataFeed, a commit of its own beside the data commit.
        for i in range(130):
            engine._save_delta_fg(
                pa.table({"id": pa.array([i], pa.int64()), "v": [float(i)]}),
                write_options={"delta.enableChangeDataFeed": "true"},
            )

        assert self._files(engine, deltalake) <= DeltaEngine.AUTO_COMPACT_MIN_FILES
        operations = [c["operation"] for c in self._table(engine, deltalake).history()]
        assert operations.count("OPTIMIZE") >= 2

    def test_a_compaction_leaves_files_over_the_small_bound(self, engine, deltalake):
        big = DeltaEngine.SMALL_FILE_BYTES + 1024 * 1024
        for i in range(2):
            deltalake.write_deltalake(
                engine._get_delta_rs_location(),
                pa.table(
                    {
                        "id": pa.array([1000 + i], pa.int64()),
                        "v": [0.0],
                        "blob": [os.urandom(big)],
                    }
                ),
                mode="append",
                schema_mode="merge",
            )
        large = set(self._table(engine, deltalake).file_uris())
        for i in range(70):
            engine._save_delta_fg(
                pa.table(
                    {
                        "id": pa.array([i], pa.int64()),
                        "v": [float(i)],
                        "blob": pa.array([b""], pa.binary()),
                    }
                ),
                write_options={},
            )

        assert "OPTIMIZE" in [
            c["operation"] for c in self._table(engine, deltalake).history()
        ]
        assert large <= set(self._table(engine, deltalake).file_uris())
