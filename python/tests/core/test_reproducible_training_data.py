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
"""Reproducible training data: pinned snapshot reads, seeded splits and their errors."""

import contextlib
import copy
import decimal
import json
import sys
from types import SimpleNamespace
from unittest import mock

import numpy as np
import pandas as pd
import pyarrow
import pytest
from hopsworks_common.client.exceptions import FeatureStoreException
from hsfs import feature_group, feature_group_commit, training_dataset
from hsfs.constructor import query
from hsfs.core import (
    arrow_flight_client,
    feature_view_api,
    feature_view_engine,
    seeded_split,
    training_snapshot,
)
from hsfs.core.delta_engine import DeltaEngine, _CommitFileGone
from hsfs.core.hudi_engine import HudiEngine
from hsfs.core.iceberg_engine import IcebergEngine
from hsfs.engine import python

from tests import util


# the points of the first three rows of _read_like_frames at seed 42
POINTS = [0.9556875052487779, 0.3793422111840947, 0.9239813505415284]


REMOVED = "Its history was removed by vacuum, log cleanup or snapshot expiry."

lists_a_local_directory = pytest.mark.skipif(
    sys.platform == "win32",
    reason="Hadoop lists a local directory through a native library the Windows runner lacks",
)


def _fg(fmt="DELTA"):
    return SimpleNamespace(name="sales", version=2, time_travel_format=fmt)


def _snapshot(snapshot_id, parent_id, operation, committed_at):
    return {
        "snapshot_id": snapshot_id,
        "parent_id": parent_id,
        "operation": operation,
        "committed_at": committed_at,
    }


def _pinned_alias(version, end=1000, alias="fg0"):
    return SimpleNamespace(
        alias=alias,
        left_feature_group_start_timestamp=None,
        left_feature_group_end_timestamp=end,
        left_feature_group_end_version=version,
    )


class TestMissingSnapshotError:
    def test_names_the_feature_group_the_snapshot_and_when_it_was_committed(self):
        error = training_snapshot._missing(_fg(), 7, 0)
        assert str(error) == (
            "Feature group sales version 2 no longer has the snapshot it was read at"
            f" (Delta version 7, committed 1970-01-01 00:00:00 UTC). {REMOVED}"
        )

    def test_without_a_commit_time(self):
        assert "(Iceberg snapshot 99)" in str(
            training_snapshot._missing(_fg("ICEBERG"), 99, None)
        )

    def test_for_a_training_dataset_says_how_to_recover(self):
        fv = SimpleNamespace(name="fraud", version=1)
        error = training_snapshot._for_training_dataset(
            training_snapshot._missing(_fg(), 7, 0), fv, 3
        )
        assert str(error).startswith(
            "Training dataset version 3 of feature view fraud version 1 cannot be"
            " re-created exactly. Feature group sales version 2"
        )
        assert str(error).endswith(
            "Create a new training dataset version to read the current data."
        )

    def test_for_a_new_training_dataset_says_to_write_to_the_feature_group(self):
        fv = SimpleNamespace(name="fraud", version=1)
        error = training_snapshot._for_training_dataset(
            training_snapshot._missing(_fg(), 7, 0), fv, 3, new_version=True
        )
        assert str(error).startswith(
            "Training dataset version 3 of feature view fraud version 1 cannot be"
            " created. Feature group sales version 2"
        )
        assert "Create a new training dataset version" not in str(error)
        assert str(error).endswith(
            "so creating another fails alike until the feature group's next write records"
            " a commit."
        )

    def test_is_read_out_of_a_query_service_error(self):
        text = training_snapshot._missing(_fg(), 7, 0)
        message = (
            "Flight returned internal error, with message: "
            f"{training_snapshot.MissingSnapshotError.MARKER}{text}. Detail: Python exception"
        )
        error = training_snapshot._from_query_service(message)
        assert isinstance(error, training_snapshot.MissingSnapshotError)
        assert str(error) == str(text)
        assert training_snapshot._from_query_service("some other error") is None

    def test_a_query_service_refusal_keeps_its_message(self):
        refusal = (
            "Feature group sales version 2 cannot be read at its recorded snapshot by the Hopsworks"
            " Query Service: historical Hudi instants are not supported. Read it with the Spark engine."
        )
        error = training_snapshot._refused_by_query_service(
            f"Flight returned internal error, with message: {refusal}. Detail: Python exception"
        )
        assert type(error) is FeatureStoreException
        assert str(error) == refusal
        assert (
            training_snapshot._refused_by_query_service("Feature group x failed")
            is None
        )

    def test_conflicting_read_options_are_refused_with_their_prefix(self):
        with pytest.raises(FeatureStoreException, match="delta.versionAsOf"):
            training_snapshot._reject_time_travel_options(
                _fg(), {"delta.versionAsOf": 3}, {"versionAsOf"}, prefix="delta."
            )
        training_snapshot._reject_time_travel_options(
            _fg(), {"mergeSchema": "true"}, {"versionAsOf"}, prefix="delta."
        )


class TestPinnedSparkReads:
    def test_delta_opens_the_pinned_version_without_resolving_a_time(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        engine = DeltaEngine(1, "fs", _fg(), mock.Mock(), None)
        version_at = mocker.patch.object(engine, "_delta_version_at")

        options = engine._setup_delta_read_opts(
            _pinned_alias(7), location="loc", read_options={"mergeSchema": "true"}
        )

        assert options == {"versionAsOf": 7, "mergeSchema": "true"}
        version_at.assert_not_called()

    def test_delta_refuses_read_options_that_move_the_snapshot(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        engine = DeltaEngine(1, "fs", _fg(), mock.Mock(), None)
        with pytest.raises(FeatureStoreException, match="timestampAsOf"):
            engine._setup_delta_read_opts(
                _pinned_alias(7), location="loc", read_options={"timestampAsOf": "x"}
            )

    def test_delta_refuses_a_snapshot_option_in_any_case(self, mocker):
        # Delta strips the prefix in any case and Spark reads the name in any case, so either would replace the pinned version
        mocker.patch("hopsworks_common.client._get_instance")
        engine = DeltaEngine(1, "fs", _fg(), mock.Mock(), None)
        for name in ("DELTA.versionAsOf", "delta.VERSIONASOF", "versionasof"):
            with pytest.raises(FeatureStoreException, match=name):
                engine._setup_delta_read_opts(
                    _pinned_alias(7), location="loc", read_options={name: 3}
                )

    def test_delta_version_gone_from_the_log_is_a_missing_snapshot(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        spark, _ = self._spark_with_log([20, 31], [])
        spark.read.format.return_value.options.return_value.load.side_effect = (
            Exception(
                "VersionNotFoundException: Cannot time travel Delta table to version 7."
                " Available versions: [20, 31]."
            )
        )
        fg = mock.MagicMock()
        fg.name, fg.version, fg.time_travel_format = "sales", 2, "DELTA"
        engine = DeltaEngine(1, "fs", fg, spark, None)

        with pytest.raises(
            training_snapshot.MissingSnapshotError, match="Delta version 7"
        ):
            engine._register_temporary_table(_pinned_alias(7))

    def _spark_with_log(self, commit_versions, present):
        """A Spark session mock whose log holds `commit_versions` and whose directory /t holds `present`."""
        spark = mock.Mock()
        path = spark._jvm.org.apache.hadoop.fs.Path.return_value
        path.getParent.return_value.toString.return_value = "/t"
        path.getName.side_effect = ["part-0.parquet", "part-1.parquet"]
        fs = path.getFileSystem.return_value
        fs.exists.return_value = True
        commits = [
            mock.Mock(**{"getPath.return_value.getName.return_value": f"{v:020d}.json"})
            for v in commit_versions
        ]
        files = [
            mock.Mock(**{"getPath.return_value.getName.return_value": name})
            for name in present
        ]
        fs.listStatus.side_effect = [commits, files]
        return spark, fs

    def test_delta_vacuumed_files_of_the_pinned_version_are_a_missing_snapshot(
        self, mocker
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        spark, fs = self._spark_with_log([6, 7, 8, 9], ["part-1.parquet"])
        engine = DeltaEngine(1, "fs", _fg(), spark, None)
        removed = mocker.patch.object(
            engine,
            "_files_removed_after",
            return_value=["/t/part-0.parquet", "/t/part-1.parquet"],
        )

        with pytest.raises(training_snapshot.MissingSnapshotError):
            engine._check_pinned_files("loc", 7, 1000)

        assert removed.call_args.args[2] == [8, 9]
        # the log, then one listing for the directory, not one call per file
        assert fs.listStatus.call_count == 2

    def test_delta_files_removed_after_the_pin_that_still_exist_pass(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        spark, _ = self._spark_with_log([7, 8], ["part-0.parquet", "part-1.parquet"])
        engine = DeltaEngine(1, "fs", _fg(), spark, None)
        mocker.patch.object(
            engine,
            "_files_removed_after",
            return_value=["/t/part-0.parquet", "/t/part-1.parquet"],
        )

        engine._check_pinned_files("loc", 7, 1000)

    def test_delta_pinned_version_that_is_still_the_latest_is_not_checked(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        spark, fs = self._spark_with_log([5, 6, 7], [])
        engine = DeltaEngine(1, "fs", _fg(), spark, None)
        removed = mocker.patch.object(engine, "_files_removed_after")

        engine._check_pinned_files("loc", 7, 1000)

        removed.assert_not_called()
        assert fs.listStatus.call_count == 1

    def test_delta_files_removed_after_the_pin_leave_out_files_added_back(
        self, mocker, tmp_path
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        log = tmp_path / "_delta_log"
        log.mkdir()
        actions = {
            8: [
                {"commitInfo": {"timestamp": 1}},
                {"remove": {"path": "date%3D1/part-0.parquet"}},
                {"add": {"path": "part-9.parquet"}},
            ],
            9: [
                {"remove": {"path": "part-9.parquet"}},
                {"remove": {"path": "part-1.parquet"}},
                {"add": {"path": "part-1.parquet"}},
                {"metaData": {"id": "x"}},
            ],
        }
        for version, lines in actions.items():
            (log / f"{version:020d}.json").write_text(
                "\n".join(json.dumps(line) for line in lines)
            )
        engine = DeltaEngine(
            1, "fs", _fg(), util.get_or_create_local_spark_session(), None
        )

        removed = engine._files_removed_after(str(tmp_path), str(log), [8, 9])

        assert removed == [f"{tmp_path}/date=1/part-0.parquet"]

    @staticmethod
    def _write_commits(tmp_path, commits):
        log = tmp_path / "_delta_log"
        log.mkdir()
        for version, actions in commits.items():
            (log / f"{version:020d}.json").write_text(
                "\n".join(
                    action if isinstance(action, str) else json.dumps(action)
                    for action in actions
                )
            )

    @staticmethod
    def _later(tmp_path, version):
        """What `_versions_after` lists for the log `_write_commits` wrote."""
        return sorted(
            int(file.name[:20])
            for file in (tmp_path / "_delta_log").glob("*.json")
            if int(file.name[:20]) > version
        )

    OPTIMIZE = [
        {"commitInfo": {"operation": "OPTIMIZE"}},
        {"remove": {"path": "part-0.parquet", "dataChange": False}},
        {"remove": {"path": "part-1.parquet", "dataChange": False}},
        {"add": {"path": "part-2.parquet", "dataChange": False}},
    ]
    VACUUM_START = [{"commitInfo": {"operation": "VACUUM START"}}]
    VACUUM_END = [{"commitInfo": {"operation": "VACUUM END"}}]
    WRITE = [
        {"commitInfo": {"operation": "WRITE"}},
        {"add": {"path": "part-3.parquet", "dataChange": True}},
    ]

    def test_delta_reads_the_last_version_of_the_maintenance_after_the_pin(
        self, mocker, tmp_path
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        self._write_commits(
            tmp_path,
            {
                7: self.WRITE,
                8: self.OPTIMIZE,
                9: self.VACUUM_START,
                10: self.VACUUM_END,
                11: self.WRITE,
                12: self.OPTIMIZE,
            },
        )
        engine = DeltaEngine(
            1, "fs", _fg(), util.get_or_create_local_spark_session(), None
        )

        for pinned, read in ((7, 10), (10, 10), (11, 12)):
            later = self._later(tmp_path, pinned)
            assert engine._equivalent_version(str(tmp_path), pinned, later) == read

    @lists_a_local_directory
    def test_delta_lists_the_log_when_not_given_a_listing(self, mocker, tmp_path):
        mocker.patch("hopsworks_common.client._get_instance")
        self._write_commits(tmp_path, {8: self.OPTIMIZE, 9: self.WRITE})
        engine = DeltaEngine(
            1, "fs", _fg(), util.get_or_create_local_spark_session(), None
        )

        assert engine._equivalent_version(str(tmp_path), 7) == 8

    def test_delta_follows_maintenance_past_one_batch_of_commit_files(
        self, mocker, tmp_path
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch.object(DeltaEngine, "_DELTA_EQUIVALENT_BATCH", 2)
        self._write_commits(tmp_path, dict.fromkeys(range(8, 13), self.VACUUM_START))
        engine = DeltaEngine(
            1, "fs", _fg(), util.get_or_create_local_spark_session(), None
        )

        later = self._later(tmp_path, 7)
        assert engine._equivalent_version(str(tmp_path), 7, later) == 12

    def test_delta_follows_no_more_commits_than_its_cap(self, mocker, tmp_path):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch.object(DeltaEngine, "_DELTA_EQUIVALENT_MAX", 3)
        self._write_commits(tmp_path, dict.fromkeys(range(8, 13), self.VACUUM_START))
        engine = DeltaEngine(
            1, "fs", _fg(), util.get_or_create_local_spark_session(), None
        )

        later = self._later(tmp_path, 7)
        assert engine._equivalent_version(str(tmp_path), 7, later) == 10

    def test_delta_stays_at_the_pin_when_a_listed_commit_file_is_gone(
        self, mocker, tmp_path
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        self._write_commits(tmp_path, {8: self.OPTIMIZE})
        engine = DeltaEngine(
            1, "fs", _fg(), util.get_or_create_local_spark_session(), None
        )

        # version 9 was listed, and log cleanup removed its file before it was read
        with pytest.raises(_CommitFileGone):
            engine._equivalent_version(str(tmp_path), 7, later=[8, 9])

    def test_delta_lists_the_log_again_when_a_listed_commit_file_is_gone(
        self, mocker, tmp_path
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        self._write_commits(tmp_path, {8: self.OPTIMIZE})
        engine = DeltaEngine(
            1, "fs", _fg(), util.get_or_create_local_spark_session(), None
        )
        mocker.patch.object(engine, "_versions_after", side_effect=[[8, 9], [8]])

        assert engine._resolve_pinned_version(str(tmp_path), 7) == (8, [8])

    def test_delta_reads_the_pin_when_listed_commit_files_keep_going(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        engine = DeltaEngine(1, "fs", _fg(), mock.Mock(), None)
        mocker.patch.object(engine, "_versions_after", side_effect=[[8], [8], [9]])
        mocker.patch.object(engine, "_equivalent_version", side_effect=_CommitFileGone)

        assert engine._resolve_pinned_version("loc", 7) == (7, [9])

    @pytest.mark.parametrize("later", [[], [9, 10]])
    def test_delta_stays_at_a_pin_no_commit_follows(self, mocker, later):
        mocker.patch("hopsworks_common.client._get_instance")
        spark = mock.Mock()
        engine = DeltaEngine(1, "fs", _fg(), spark, None)

        # an empty listing is a pin that is the latest version, or one newer than the log
        assert engine._equivalent_version("loc", 7, later) == 7
        spark.read.text.assert_not_called()

    def test_delta_follows_maintenance_without_the_commit_file_of_the_pin(
        self, mocker, tmp_path
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        self._write_commits(tmp_path, {8: self.OPTIMIZE})
        engine = DeltaEngine(
            1, "fs", _fg(), util.get_or_create_local_spark_session(), None
        )

        later = self._later(tmp_path, 7)
        assert engine._equivalent_version(str(tmp_path), 7, later) == 8

    @pytest.mark.parametrize(
        "actions",
        [
            [{"add": {"path": "p", "dataChange": True}}],
            [{"remove": {"path": "p", "dataChange": True}}],
            [{"add": {"path": "p"}}],
            [{"add": {"path": "p", "dataChange": False}}, {"metaData": {"id": "x"}}],
            [{"protocol": {"minReaderVersion": 3}}],
            [{"cdc": {"path": "p", "dataChange": False}}],
            [{"anActionOfALaterProtocol": {}}],
            # a line holds one action: no writer produces these
            [{"txn": {"appId": "a"}, "add": {"path": "p", "dataChange": True}}],
            [{"txn": {"appId": "a"}, "anActionOfALaterProtocol": {}}],
            [
                {
                    "remove": {"path": "p", "dataChange": False},
                    "add": {"path": "q", "dataChange": False},
                }
            ],
            [{}],
            ["not json"],
            [[]],
            # the flag has to be the JSON value false
            [{"add": {"path": "p", "dataChange": "false"}}],
            [{"add": {"path": "p", "dataChange": None}}],
            [{"add": {"path": "p", "dataChange": 0}}],
            [{"add": {"path": "p", "dataChange": {}}}],
            ['{"add":{"path":"p","dataChange":false,"dataChange":true}}'],
            # and an action an object
            [{"add": '{"path":"p","dataChange":false}'}],
            [{"commitInfo": None}],
            [{"txn": 5}],
            [
                {
                    "remove": {
                        "path": "p",
                        "dataChange": False,
                        "deletionVector": {"storageType": "u"},
                    }
                }
            ],
        ],
    )
    def test_delta_stays_at_the_pin_when_the_next_commit_may_change_a_read(
        self, mocker, tmp_path, actions
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        self._write_commits(
            tmp_path, {8: [{"commitInfo": {}}, "", *actions], 9: self.VACUUM_END}
        )
        engine = DeltaEngine(
            1, "fs", _fg(), util.get_or_create_local_spark_session(), None
        )

        later = self._later(tmp_path, 7)
        assert engine._equivalent_version(str(tmp_path), 7, later) == 7

    def test_delta_follows_a_commit_with_domain_metadata_and_a_transaction_id(
        self, mocker, tmp_path
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        self._write_commits(
            tmp_path,
            {
                8: [
                    *self.OPTIMIZE,
                    {"domainMetadata": {"domain": "delta.clustering"}},
                    {"txn": {"appId": "a", "version": 1}},
                ]
            },
        )
        engine = DeltaEngine(
            1, "fs", _fg(), util.get_or_create_local_spark_session(), None
        )

        later = self._later(tmp_path, 7)
        assert engine._equivalent_version(str(tmp_path), 7, later) == 8

    def test_delta_stays_at_the_pin_when_the_next_commit_file_is_gone(
        self, mocker, tmp_path
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        self._write_commits(tmp_path, {9: self.OPTIMIZE})
        engine = DeltaEngine(
            1, "fs", _fg(), util.get_or_create_local_spark_session(), None
        )

        later = self._later(tmp_path, 7)
        assert engine._equivalent_version(str(tmp_path), 7, later) == 7

    def test_delta_stays_at_the_pin_without_a_table(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        spark, fs = self._spark_with_log([], [])
        fs.exists.return_value = False
        engine = DeltaEngine(1, "fs", _fg(), spark, None)

        assert engine._equivalent_version("loc", 7) == 7
        fs.listStatus.assert_not_called()

    @lists_a_local_directory
    def test_delta_follows_maintenance_on_a_session_without_a_jvm(
        self, mocker, tmp_path
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        self._write_commits(tmp_path, {8: self.OPTIMIZE, 9: self.WRITE})
        # Spark Connect has no JVM to list the log with, only the reader
        spark = util.get_or_create_local_spark_session()
        engine = DeltaEngine(1, "fs", _fg(), spark, None)
        engine._spark_session = SimpleNamespace(read=spark.read)

        assert engine._equivalent_version(str(tmp_path), 7) == 8
        assert engine._equivalent_version(str(tmp_path / "absent"), 7) == 7

    def test_delta_incremental_read_keeps_its_recorded_version(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        fg = mock.MagicMock()
        fg.name, fg.version, fg.time_travel_format = "sales", 2, "DELTA"
        engine = DeltaEngine(1, "fs", fg, mock.Mock(), None)
        equivalent = mocker.patch.object(engine, "_equivalent_version")
        mocker.patch.object(engine, "_check_pinned_files")
        alias = _pinned_alias(7)
        alias.left_feature_group_start_timestamp = 500

        engine._register_temporary_table(alias)

        equivalent.assert_not_called()

    def test_delta_opens_the_version_with_the_same_rows_and_checks_its_files(
        self, mocker
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        spark = mock.Mock()
        fg = mock.MagicMock()
        fg.name, fg.version, fg.time_travel_format = "sales", 2, "DELTA"
        fg.prepare_spark_location.return_value = "loc"
        engine = DeltaEngine(1, "fs", fg, spark, None)
        mocker.patch.object(
            engine, "_resolve_pinned_version", return_value=(10, [8, 9, 10, 11])
        )
        check = mocker.patch.object(engine, "_check_pinned_files")

        engine._register_temporary_table(_pinned_alias(7))

        spark.read.format.return_value.options.assert_called_once_with(versionAsOf=10)
        check.assert_called_once_with(
            "loc", 10, 1000, pinned_version=7, later=[8, 9, 10, 11]
        )

    @pytest.mark.parametrize("fails", ["load", "createOrReplaceTempView"])
    def test_delta_version_read_that_cannot_be_opened_names_the_recorded_version(
        self, mocker, fails
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        spark = mock.Mock()
        opened = spark.read.format.return_value.options.return_value.load
        # a classic session fails at the load, a Spark Connect session when the view is registered
        failing = opened if fails == "load" else getattr(opened.return_value, fails)
        failing.side_effect = Exception(
            "VersionNotFoundException: Cannot time travel Delta table to version 10."
        )
        fg = mock.MagicMock()
        fg.name, fg.version, fg.time_travel_format = "sales", 2, "DELTA"
        engine = DeltaEngine(1, "fs", fg, spark, None)
        mocker.patch.object(engine, "_resolve_pinned_version", return_value=(10, [8]))
        mocker.patch.object(engine, "_check_pinned_files")

        with pytest.raises(
            training_snapshot.MissingSnapshotError, match="Delta version 7,"
        ):
            engine._register_temporary_table(_pinned_alias(7))

    def test_delta_refuses_conflicting_read_options_before_reading_the_log(
        self, mocker
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        fg = mock.MagicMock()
        fg.name, fg.version, fg.time_travel_format = "sales", 2, "DELTA"
        engine = DeltaEngine(1, "fs", fg, mock.Mock(), None)
        listed = mocker.patch.object(engine, "_versions_after")

        # Spark would take either spelling as the version to open
        for option in ("versionAsOf", "delta.VERSIONASOF"):
            with pytest.raises(FeatureStoreException, match="another snapshot"):
                engine._register_temporary_table(
                    _pinned_alias(7), read_options={option: 12}
                )
        listed.assert_not_called()

    def test_delta_checks_the_files_removed_after_the_version_read(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        spark, fs = self._spark_with_log([], [])
        # the one listing left is the directory's
        fs.listStatus.side_effect = None
        fs.listStatus.return_value = [
            mock.Mock(**{"getPath.return_value.getName.return_value": "part-0.parquet"})
        ]
        engine = DeltaEngine(1, "fs", _fg(), spark, None)
        removed = mocker.patch.object(
            engine, "_files_removed_after", return_value=["/t/part-0.parquet"]
        )

        engine._check_pinned_files(
            "loc", 10, 1000, pinned_version=7, later=[8, 9, 10, 11]
        )

        assert removed.call_args.args[2] == [11]
        # the directory only: the log was listed by the caller
        assert fs.listStatus.call_count == 1

    def test_delta_listing_failure_on_a_session_without_a_jvm_is_raised(self, mocker):
        from pyspark.errors import AnalysisException

        class _Failure(AnalysisException):
            def __init__(self, condition, message):
                super().__init__(message)
                self._condition = condition

            def getCondition(self):
                return self._condition

        mocker.patch("hopsworks_common.client._get_instance")
        spark = mock.Mock(_jvm=None, _jsc=None)
        load = spark.read.format.return_value.option.return_value.load
        engine = DeltaEngine(1, "fs", _fg(), spark, None)

        load.side_effect = _Failure("PATH_NOT_FOUND", "Path does not exist: loc")
        assert engine._versions_after("loc", 7) == []
        # the condition decides, not a path that happens to spell it
        load.side_effect = _Failure("ACCESS_DENIED", "No access to /PATH_NOT_FOUND")
        with pytest.raises(AnalysisException):
            engine._versions_after("loc", 7)

    def test_delta_vacuumed_files_name_the_recorded_version(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        spark, _ = self._spark_with_log([10, 11], ["part-1.parquet"])
        engine = DeltaEngine(1, "fs", _fg(), spark, None)
        mocker.patch.object(
            engine,
            "_files_removed_after",
            return_value=["/t/part-0.parquet", "/t/part-1.parquet"],
        )

        with pytest.raises(
            training_snapshot.MissingSnapshotError, match="Delta version 7,"
        ):
            engine._check_pinned_files("loc", 10, 1000, pinned_version=7)

    def test_iceberg_opens_the_pinned_snapshot(self, mocker):
        engine = IcebergEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=_fg("ICEBERG"),
            spark_session=mock.Mock(),
            spark_context=None,
        )
        mocker.patch.object(engine, "_read_snapshots", return_value=[])

        options = engine._setup_iceberg_read_opts(_pinned_alias(123), "loc")

        assert options == {"versionAsOf": "123"}

    def test_iceberg_refuses_read_options_that_move_the_snapshot_in_any_case(
        self, mocker
    ):
        engine = IcebergEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=_fg("ICEBERG"),
            spark_session=mock.Mock(),
            spark_context=None,
        )
        mocker.patch.object(engine, "_read_snapshots", return_value=[])
        option = next(iter(IcebergEngine.PINNED_CONFLICTING_OPTIONS)).upper()

        with pytest.raises(FeatureStoreException, match="another snapshot"):
            engine._setup_iceberg_read_opts(
                _pinned_alias(123), "loc", read_options={option: 1}
            )

    def test_iceberg_resolves_the_compaction_through_the_catalog(self, mocker):
        engine = IcebergEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=_fg("ICEBERG"),
            spark_session=mock.Mock(),
            spark_context=None,
        )
        read_snapshots = mocker.patch.object(
            engine, "_read_snapshots", return_value=[_snapshot(124, 123, "replace", 2)]
        )

        options = engine._setup_iceberg_read_opts(_pinned_alias(123), "glue.db.t")

        assert options == {"versionAsOf": "124"}
        read_snapshots.assert_called_once_with("glue.db.t")

    def test_iceberg_opens_the_compaction_of_the_pinned_snapshot(self, mocker):
        engine = IcebergEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=_fg("ICEBERG"),
            spark_session=mock.Mock(),
            spark_context=None,
        )
        # snapshot 123 has expired: only its compaction is left
        mocker.patch.object(
            engine, "_read_snapshots", return_value=[_snapshot(124, 123, "replace", 2)]
        )

        options = engine._setup_iceberg_read_opts(_pinned_alias(123), "loc")

        assert options == {"versionAsOf": "124"}

    @pytest.mark.parametrize(
        "snapshots, expected",
        [
            ([], 1),
            ([_snapshot(1, None, "append", 1)], 1),
            ([_snapshot(1, None, "append", 1), _snapshot(2, 1, "replace", 2)], 2),
            (
                [
                    _snapshot(2, 1, "replace", 2),
                    _snapshot(3, 2, "replace", 3),
                    _snapshot(4, 3, "append", 4),
                    _snapshot(5, 4, "replace", 5),
                ],
                3,
            ),
            ([_snapshot(2, 1, "append", 2), _snapshot(3, 2, "replace", 3)], 1),
            ([_snapshot(2, 1, "overwrite", 2)], 1),
            ([_snapshot(2, 1, "delete", 2)], 1),
            # two compactions of one snapshot, as after a rollback: the newer one
            ([_snapshot(2, 1, "replace", 2), _snapshot(3, 1, "replace", 3)], 3),
            # a parent cycle, which a table should never hold, ends the walk
            ([_snapshot(2, 1, "replace", 2), _snapshot(1, 2, "replace", 3)], 1),
        ],
    )
    def test_iceberg_follows_only_compactions_of_the_pinned_snapshot(
        self, snapshots, expected
    ):
        assert IcebergEngine._equivalent_snapshot(snapshots, 1) == expected

    def test_iceberg_expired_snapshot_is_a_missing_snapshot(self, mocker):
        spark = mock.Mock()
        spark.read.format.return_value.options.return_value.load.side_effect = (
            Exception("Cannot find snapshot with ID 123")
        )
        fg = mock.MagicMock()
        fg.name, fg.version, fg.time_travel_format = "sales", 2, "ICEBERG"
        engine = IcebergEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=fg,
            spark_session=spark,
            spark_context=None,
        )
        mocker.patch.object(engine, "_glue_catalog", return_value=None)
        mocker.patch.object(engine, "_read_snapshots", return_value=[])

        with pytest.raises(
            training_snapshot.MissingSnapshotError, match="Iceberg snapshot 123"
        ):
            engine._register_temporary_table(_pinned_alias(123))

    def test_iceberg_glue_expired_snapshot_is_a_missing_snapshot(self, mocker):
        spark = mock.Mock()
        spark.read.format.return_value.options.return_value.table.side_effect = (
            Exception("Cannot find snapshot with ID 123")
        )
        fg = mock.MagicMock()
        fg.name, fg.version, fg.time_travel_format = "sales", 2, "ICEBERG"
        engine = IcebergEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=fg,
            spark_session=spark,
            spark_context=None,
        )
        mocker.patch.object(engine, "_glue_catalog", return_value=mock.Mock())
        mocker.patch.object(engine, "_prepare_glue_session", return_value="glue.db.t")
        mocker.patch.object(engine, "_read_snapshots", return_value=[])

        with pytest.raises(
            training_snapshot.MissingSnapshotError, match="Iceberg snapshot 123"
        ):
            engine._register_temporary_table(_pinned_alias(123))

    def test_hudi_opens_the_pinned_instant(self):
        engine = HudiEngine(
            feature_store_id=1,
            feature_store_name="fs",
            feature_group=_fg("HUDI"),
            spark_context=None,
            spark_session=None,
        )

        options = engine._setup_hudi_read_opts(_pinned_alias(20261206103000123), None)

        assert options == {
            engine.HUDI_QUERY_TYPE_OPT_KEY: engine.HUDI_QUERY_TYPE_SNAPSHOT_OPT_VAL,
            engine.HUDI_QUERY_TIME_TRAVEL_AS_OF_INSTANT: "20261206103000123",
        }
        with pytest.raises(FeatureStoreException):
            engine._setup_hudi_read_opts(
                _pinned_alias(20261206103000123), {"as.of.instant": "1"}
            )


class TestCommitTableVersion:
    def test_commit_sends_the_table_version(self):
        commit = feature_group_commit.FeatureGroupCommit(commit_time=1, table_version=7)
        assert commit.to_dict()["tableVersion"] == 7
        assert commit.table_version == 7

    def test_delta_commit_records_the_delta_version(self):
        last = {
            "operation": "WRITE",
            "timestamp": 1000,
            "operationMetrics": {"numOutputRows": 3},
            "version": 9,
        }
        oldest = {"operation": "WRITE", "timestamp": 10, "version": 0}
        commit = DeltaEngine._get_delta_feature_group_commit(last, oldest)
        assert commit.table_version == 9


class TestQueryRoundTrip:
    def test_the_end_commit_id_travels_back_until_a_time_replaces_it(
        self, mocker, backend_fixtures
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        response = copy.deepcopy(backend_fixtures["query"]["get"]["response"])
        response["leftFeatureGroupEndTime"] = 1000
        response["leftFeatureGroupEndCommitId"] = 1000

        q = query.Query.from_response_json(response)

        assert q.to_dict()["leftFeatureGroupEndCommitId"] == 1000
        q.left_feature_group_end_time = 2000
        assert "leftFeatureGroupEndCommitId" not in q.to_dict()

    def test_a_query_without_a_commit_id_sends_none(self, mocker, backend_fixtures):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        q = query.Query.from_response_json(backend_fixtures["query"]["get"]["response"])
        assert "leftFeatureGroupEndCommitId" not in q.to_dict()


class TestTrainingDatasetReproducibility:
    def test_a_new_training_dataset_asks_for_snapshots(self):
        td = training_dataset.TrainingDataset(
            name="fv_1", version=None, data_format="tsv", featurestore_id=99, splits={}
        )
        assert td.to_dict()["reproducibilityProtocol"] == 1

    def test_one_read_back_keeps_what_the_backend_recorded(self):
        pins = [{"feature_group_name": "sales", "commit_id": 1000, "table_version": 7}]
        td = training_dataset.TrainingDataset(
            name="fv_1",
            version=1,
            data_format="tsv",
            featurestore_id=99,
            created="2026-12-06T10:00:00Z",
            splits=[],
            statistics_config={},
            reproducibility_protocol=None,
            reproducible=False,
            not_reproducible_reasons=[
                "It was created without feature group snapshots."
            ],
            feature_group_commits=pins,
        )
        assert td.reproducibility_protocol is None
        assert td.reproducible is False
        assert td.not_reproducible_reasons == [
            "It was created without feature group snapshots."
        ]
        assert td.feature_group_commits == pins


class TestTrainingReadFlag:
    def test_the_flag_is_sent_only_when_asked(self, mocker):
        client = mocker.patch("hopsworks_common.client._get_instance").return_value
        mocker.patch("hsfs.constructor.query.Query.from_response_json")
        api = feature_view_api.FeatureViewApi(99)

        api._get_batch_query("fv", 1, None, None, training_dataset_version=3)
        api._get_batch_query(
            "fv", 1, None, None, training_dataset_version=3, training_data=True
        )

        first, second = client._send_request.call_args_list
        assert "training_data" not in first.args[2]
        assert second.args[2]["training_data"] is True

    def test_batch_data_reads_the_latest_data(self, mocker):
        mocker.patch("hsfs.core.feature_view_api.FeatureViewApi")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        get_batch_query = mocker.patch(
            "hsfs.core.feature_view_engine.FeatureViewEngine._get_batch_query"
        )
        mocker.patch(
            "hsfs.core.feature_view_engine.FeatureViewEngine._check_feature_group_accessibility"
        )
        fv_engine = feature_view_engine.FeatureViewEngine(feature_store_id=99)
        fv = mock.MagicMock()
        fv._schema_requires_training_statistics.return_value = False

        # the rest of the batch read is not under test; the query it asked for is
        with contextlib.suppress(Exception):
            fv_engine._get_batch_data(fv, None, None, 1, execution_graph=None)

        assert get_batch_query.call_args.kwargs.get("training_data", False) is False

    def test_compute_reads_the_recorded_snapshots(self, mocker):
        mocker.patch("hsfs.core.feature_view_api.FeatureViewApi")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        mocker.patch("hsfs.engine._get_instance")
        get_batch_query = mocker.patch(
            "hsfs.core.feature_view_engine.FeatureViewEngine._get_batch_query"
        )
        mocker.patch(
            "hsfs.core.feature_view_engine.FeatureViewEngine._get_training_dataset_schema"
        )
        mocker.patch(
            "hsfs.core.feature_view_engine.FeatureViewEngine._compute_training_dataset_statistics"
        )
        fv_engine = feature_view_engine.FeatureViewEngine(feature_store_id=99)
        td = mock.MagicMock()
        td.spine_anchored = False

        fv_engine._compute_training_dataset(
            feature_view_obj=mock.MagicMock(),
            user_write_options={},
            training_dataset_obj=td,
        )

        assert get_batch_query.call_args.kwargs["training_data"] is True

    def test_a_removed_snapshot_names_the_training_dataset_version(self, mocker):
        mocker.patch("hsfs.core.feature_view_api.FeatureViewApi")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        engine_instance = mocker.patch("hsfs.engine._get_instance").return_value
        engine_instance._write_training_dataset.side_effect = (
            training_snapshot._missing(_fg(), 7, 0)
        )
        mocker.patch("hsfs.core.feature_view_engine.FeatureViewEngine._get_batch_query")
        fv_engine = feature_view_engine.FeatureViewEngine(feature_store_id=99)
        td = mock.MagicMock()
        td.spine_anchored = False
        td.version = 3
        fv = SimpleNamespace(name="fraud", version=1)

        with pytest.raises(
            training_snapshot.MissingSnapshotError,
            match="^Training dataset version 3 of feature view fraud version 1"
            " cannot be re-created exactly",
        ):
            fv_engine._compute_training_dataset(
                feature_view_obj=fv, user_write_options={}, training_dataset_obj=td
            )

    def test_a_removed_snapshot_stops_a_new_training_dataset_from_being_created(
        self, mocker
    ):
        mocker.patch("hsfs.core.feature_view_api.FeatureViewApi")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        engine_instance = mocker.patch("hsfs.engine._get_instance").return_value
        engine_instance._write_training_dataset.side_effect = (
            training_snapshot._missing(_fg(), 7, 0)
        )
        mocker.patch("hsfs.core.feature_view_engine.FeatureViewEngine._get_batch_query")
        mocker.patch("hsfs.core.feature_view_engine.FeatureViewEngine._set_event_time")
        fv_engine = feature_view_engine.FeatureViewEngine(feature_store_id=99)
        td = mock.MagicMock()
        td.version = 3
        mocker.patch.object(fv_engine, "_create_training_data_metadata")
        fv = SimpleNamespace(name="fraud", version=1)

        with pytest.raises(
            training_snapshot.MissingSnapshotError,
            match="^Training dataset version 3 of feature view fraud version 1"
            " cannot be created",
        ):
            fv_engine._create_training_dataset(fv, td, {})

    @pytest.mark.parametrize(
        "version, outcome", [(None, "cannot be created"), (3, "cannot be re-created")]
    )
    def test_a_removed_snapshot_stops_a_training_data_read(
        self, mocker, version, outcome
    ):
        mocker.patch("hsfs.core.feature_view_api.FeatureViewApi")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        engine_instance = mocker.patch("hsfs.engine._get_instance").return_value
        engine_instance._get_training_data.side_effect = training_snapshot._missing(
            _fg(), 7, 0
        )
        for helper in (
            "_get_batch_query",
            "_set_event_time",
            "_check_feature_group_accessibility",
            "_training_spine",
            "_check_spine_matches",
        ):
            mocker.patch(
                f"hsfs.core.feature_view_engine.FeatureViewEngine.{helper}",
                return_value=None,
            )
        fv_engine = feature_view_engine.FeatureViewEngine(feature_store_id=99)
        td = mock.MagicMock()
        td.version, td.splits, td.coalesce = 3, [], False
        td.training_dataset_type = td.IN_MEMORY
        mocker.patch.object(
            fv_engine, "_create_training_data_metadata", return_value=td
        )
        mocker.patch.object(
            fv_engine, "_get_training_dataset_metadata", return_value=td
        )
        fv = mock.MagicMock()
        fv.name, fv.version = "fraud", 1

        with pytest.raises(training_snapshot.MissingSnapshotError, match=outcome):
            fv_engine._get_training_data(
                fv, training_dataset_obj=td, training_dataset_version=version
            )

    def test_a_backend_that_does_not_report_it_is_not_reproducible(self):
        td = training_dataset.TrainingDataset(
            name="fv_1",
            version=1,
            data_format="tsv",
            featurestore_id=99,
            created="2026-12-06T10:00:00Z",
            splits=[],
            statistics_config={},
        )
        assert td.reproducible is False
        assert (
            "does not record feature group snapshots" in td.not_reproducible_reasons[0]
        )


class TestTransformationStatistics:
    def _td(self, reproducible):
        return SimpleNamespace(reproducible=reproducible, splits=[])

    def test_a_reproducible_version_applies_its_stored_statistics(self, mocker):
        fit = mocker.patch(
            "hsfs.core.transformation_function_engine.TransformationFunctionEngine._fit_and_transform"
        )
        query_obj = mock.Mock()

        python.Engine()._get_training_data(
            self._td(True), mock.Mock(), query_obj, {}, "default", 3
        )

        assert fit.call_args.kwargs["training_dataset_version"] == 3

    def test_any_other_version_refits_them(self, mocker):
        fit = mocker.patch(
            "hsfs.core.transformation_function_engine.TransformationFunctionEngine._fit_and_transform"
        )

        python.Engine()._get_training_data(
            self._td(False), mock.Mock(), mock.Mock(), {}, "default", 3
        )
        python.Engine()._get_training_data(
            self._td(True), mock.Mock(), mock.Mock(), {}, "default", None
        )

        assert [c.kwargs["training_dataset_version"] for c in fit.call_args_list] == [
            None,
            None,
        ]


class TestQueryServiceSnapshots:
    @pytest.fixture(autouse=True)
    def _engine(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="python")
        mocker.patch("hsfs.engine._get_instance")
        # The DELTA feature groups below need deltalake under the python engine, which Windows does not install.
        mocker.patch(
            "hsfs.feature_group.FeatureGroup._has_deltalake", return_value=True
        )

    def _query(self, end_time=None, commit_id=None, start_time=None, joins=()):
        fg = feature_group.FeatureGroup(
            name="sales",
            version=1,
            featurestore_id=99,
            primary_key=["id"],
            time_travel_format="DELTA",
            features=[],
            partition_key=[],
        )
        return SimpleNamespace(
            _left_feature_group=fg,
            _left_feature_group_start_time=start_time,
            _left_feature_group_end_time=end_time,
            _left_feature_group_end_commit_id=commit_id,
            _joins=list(joins),
        )

    def test_pinned_reads_go_to_the_query_service_and_other_time_travel_does_not(
        self, mocker
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        pinned_join = SimpleNamespace(_query=self._query(1000, 1000))
        assert arrow_flight_client._is_query_supported_rec(
            self._query(1000, 1000, joins=[pinned_join])
        )
        assert arrow_flight_client._is_query_supported_rec(self._query())
        assert not arrow_flight_client._is_query_supported_rec(self._query(1000))
        assert not arrow_flight_client._is_query_supported_rec(
            self._query(1000, 1000, start_time=500)
        )

    def test_a_query_service_that_cannot_open_snapshots_is_refused(self, mocker):
        instance = mocker.patch(
            "hsfs.core.arrow_flight_client._get_instance"
        ).return_value
        instance._should_be_used.return_value = True
        instance._reads_snapshots = False
        instance._health_check_failed = False
        mocker.patch("hopsworks_common.client._get_instance")
        with pytest.raises(FeatureStoreException, match="Upgrade Hopsworks"):
            arrow_flight_client._is_query_supported(self._query(1000, 1000), {})
        instance._reads_snapshots = True
        assert arrow_flight_client._is_query_supported(self._query(1000, 1000), {})
        instance._reads_snapshots = False
        assert arrow_flight_client._is_query_supported(self._query(), {})

    def test_an_unreachable_query_service_is_not_reported_as_too_old(self, mocker):
        instance = mocker.patch(
            "hsfs.core.arrow_flight_client._get_instance"
        ).return_value
        instance._should_be_used.return_value = True
        instance._reads_snapshots = False
        instance._health_check_failed = True
        mocker.patch("hopsworks_common.client._get_instance")

        with pytest.raises(FeatureStoreException) as e_info:
            arrow_flight_client._is_query_supported(self._query(1000, 1000), {})

        assert "could not be reached" in str(e_info.value)
        assert "Upgrade Hopsworks" not in str(e_info.value)

    def test_a_failed_training_dataset_write_is_raised(self):
        client = object.__new__(arrow_flight_client.ArrowFlightClient)
        client._client = SimpleNamespace(_project_name="p")
        client._timeout = 10
        client._server_version = None
        client._connection = mock.Mock()
        missing = training_snapshot._missing(_fg(), 7, 0)
        client._connection.do_action.side_effect = pyarrow.lib.ArrowIOError(
            f"{training_snapshot.MissingSnapshotError.MARKER}{missing}"
        )
        query_obj = SimpleNamespace(hqs_payload="{}")
        fv = SimpleNamespace(name="fraud", version=1)
        td = SimpleNamespace(version=3)

        with pytest.raises(training_snapshot.MissingSnapshotError):
            client._create_training_dataset(fv, td, query_obj, None)

        client._connection.do_action.side_effect = pyarrow.lib.ArrowIOError("disk full")
        with pytest.raises(FeatureStoreException):
            client._create_training_dataset(fv, td, query_obj, None)


class TestSeededSplit:
    IDENTITY = [("amount", "double"), ("count", "bigint"), ("label", "bigint")]

    def _df(self, n=200):
        rng = np.random.default_rng(0)
        return pd.DataFrame(
            {
                "amount": rng.normal(size=n),
                "count": rng.integers(0, 1000, size=n),
                "label": rng.integers(0, 2, size=n),
            }
        )

    def test_a_row_falls_in_the_same_split_whatever_the_read_order(self):
        df = self._df()
        shuffled = df.sample(frac=1, random_state=7).reset_index(drop=True)

        first = df.assign(split=seeded_split._assign(df, self.IDENTITY, 42, [0.8, 0.2]))
        second = shuffled.assign(
            split=seeded_split._assign(shuffled, self.IDENTITY, 42, [0.8, 0.2])
        )

        pd.testing.assert_frame_equal(
            first.sort_values("amount").reset_index(drop=True),
            second.sort_values("amount").reset_index(drop=True),
        )

    def test_the_seed_changes_the_split(self):
        df = self._df()
        assert not np.array_equal(
            seeded_split._assign(df, self.IDENTITY, 1, [0.5, 0.5]),
            seeded_split._assign(df, self.IDENTITY, 2, [0.5, 0.5]),
        )

    def test_every_split_owns_an_interval_even_a_tiny_one(self):
        assert seeded_split._upper_bounds([3, 1]) == [0.75, 1.0]
        assert seeded_split._upper_bounds([0.99995, 0.00005]) == [0.99995, 1.0]

    @pytest.mark.parametrize(
        ("value", "feature_type", "text"),
        [
            (0.1, "double", "4591870180066957722"),
            (0.1, "float", "4591870180174331904"),
            (-0.0, "double", "0"),
            (float("inf"), "double", "9218868437227405312"),
            (float("nan"), "double", "~"),
            (None, "double", "~"),
            (3, "bigint", "4613937818241073152"),
            (3.0, "bigint", "4613937818241073152"),
            (2**53 + 1, "bigint", "4845873199050653696"),
            (True, "boolean", "true"),
            ("naïve", "string", "5:naïve"),
            (
                decimal.Decimal("12345678901234.123456789012345678"),
                "decimal(38,18)",
                "12345678901234123456789012345678",
            ),
            (decimal.Decimal("1E-7"), "decimal(38,18)", "100000000000"),
            (decimal.Decimal("-0.05"), "decimal(10,2)", "-5"),
            # Polars before 1.0 holds decimals as floats
            (-0.05, "decimal(38,18)", "-50000000000000000"),
            (12.3, "decimal(10,2)", "1230"),
        ],
    )
    def test_one_value_encodes_by_its_feature_type(self, value, feature_type, text):
        assert seeded_split._encode(value, feature_type) == text

    def test_identity_is_the_typed_features_and_labels(self):
        def feature(name, feature_type, helper=False):
            return SimpleNamespace(
                name=name,
                type=feature_type,
                inference_helper_column=False,
                training_helper_column=helper,
            )

        features = [
            feature("amount", "DOUBLE"),
            feature("helper", "bigint", helper=True),
            feature("embedding", "array<float>"),
            feature("address", "struct<city:string>"),
            feature("price", "decimal(10, 2)"),
            feature("label", "boolean"),
        ]
        assert seeded_split._identity(SimpleNamespace(features=features)) == [
            ("amount", "double"),
            ("embedding", "array<float>"),
            ("price", "decimal(10,2)"),
            ("label", "boolean"),
        ]

    def _read_like_frames(self):
        """The same rows as pandas and Polars hold them after a read, and as Spark holds them."""
        import datetime as dt  # noqa: PLC0415

        from pyspark.sql import types as T  # noqa: PLC0415

        identity = [
            ("i", "bigint"),
            ("d", "double"),
            ("f", "float"),
            ("s", "string"),
            ("b", "boolean"),
            ("ts", "timestamp"),
            ("dt", "date"),
            ("dec", "decimal(38,18)"),
            ("bin", "binary"),
            ("arr", "array<float>"),
            ("strs", "array<string>"),
        ]
        utc = dt.timezone.utc
        rows = [
            (
                1,
                0.1,
                1.5,
                "a|b",
                True,
                dt.datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=utc),
                dt.date(2026, 1, 1),
                decimal.Decimal("12345678901234.123456789012345678"),
                b"\x00\xff",
                [1.0, -0.5],
                ["x", None],
            ),
            (
                -7,
                -0.0,
                -2.25,
                "naïve 🚀",
                False,
                dt.datetime(1969, 12, 31, 23, 59, 59, tzinfo=utc),
                dt.date(1960, 2, 29),
                decimal.Decimal("0.000000100000000000"),
                b"",
                [],
                [],
            ),
            (None, None, None, None, None, None, None, None, None, None, None),
            (
                2**53 + 1,
                5e-324,
                3.4028234663852886e38,
                "",
                True,
                dt.datetime(2000, 2, 29, tzinfo=utc),
                dt.date(2000, 2, 29),
                decimal.Decimal("-0.050000000000000000"),
                b"abc",
                [0.1],
                ["", "~"],
            ),
            (
                3,
                float("inf"),
                float("-inf"),
                "~",
                False,
                dt.datetime(2026, 12, 7, tzinfo=utc),
                dt.date(1970, 1, 1),
                decimal.Decimal("0"),
                b"\x01",
                None,
                None,
            ),
        ]
        names = [name for name, _ in identity]
        table = pyarrow.table(
            {name: [row[i] for row in rows] for i, name in enumerate(names)},
            schema=pyarrow.schema(
                [
                    ("i", pyarrow.int64()),
                    ("d", pyarrow.float64()),
                    ("f", pyarrow.float32()),
                    ("s", pyarrow.string()),
                    ("b", pyarrow.bool_()),
                    ("ts", pyarrow.timestamp("us", tz="UTC")),
                    ("dt", pyarrow.date32()),
                    ("dec", pyarrow.decimal128(38, 18)),
                    ("bin", pyarrow.binary()),
                    ("arr", pyarrow.list_(pyarrow.float32())),
                    ("strs", pyarrow.list_(pyarrow.string())),
                ]
            ),
        )
        spark = util.get_or_create_local_spark_session()
        sdf = spark.createDataFrame(
            rows,
            T.StructType(
                [
                    T.StructField("i", T.LongType()),
                    T.StructField("d", T.DoubleType()),
                    T.StructField("f", T.FloatType()),
                    T.StructField("s", T.StringType()),
                    T.StructField("b", T.BooleanType()),
                    T.StructField("ts", T.TimestampType()),
                    T.StructField("dt", T.DateType()),
                    T.StructField("dec", T.DecimalType(38, 18)),
                    T.StructField("bin", T.BinaryType()),
                    T.StructField("arr", T.ArrayType(T.FloatType())),
                    T.StructField("strs", T.ArrayType(T.StringType())),
                ]
            ),
        )
        # a read converts Arrow as read_pandas and from_arrow do: the nullable bigint becomes float64 in pandas
        try:
            import polars as pl  # noqa: PLC0415
        except ImportError:
            pldf = None
        else:
            pldf = pl.from_arrow(table)
        return identity, table.to_pandas(), pldf, sdf

    @staticmethod
    def _polars_identity(identity, pldf):
        """The columns Polars can be compared on: all of them, less decimals that Polars before 1.0 holds as floats."""
        import polars as pl  # noqa: PLC0415

        return [
            (name, feature_type)
            for name, feature_type in identity
            if not (
                feature_type.startswith("decimal")
                and pldf.schema[name] in (pl.Float32, pl.Float64)
            )
        ]

    def test_pandas_polars_and_spark_encode_every_value_the_same(self):
        identity, pdf, pldf, sdf = self._read_like_frames()
        assert str(pdf["i"].dtype) == "float64"
        in_polars_too = (
            {name for name, _ in self._polars_identity(identity, pldf)}
            if pldf is not None
            else set()
        )

        for name, feature_type in identity:
            in_pandas = seeded_split._encode_column(pdf[name], feature_type)
            in_spark = [
                r[0] if r[0] is not None else seeded_split._NULL
                for r in sdf.selectExpr(
                    seeded_split._spark_encoding(f"`{name}`", feature_type)
                ).collect()
            ]
            assert in_pandas == in_spark, name
            if name in in_polars_too:
                in_polars = seeded_split._encode_column(
                    seeded_split._column(pldf, name, 0, len(pldf)), feature_type
                )
                assert in_polars == in_spark, name

    def test_pandas_polars_and_spark_place_every_row_at_the_same_point(self):
        identity, pdf, pldf, sdf = self._read_like_frames()

        def spark_points(identity):
            return [
                r[0]
                for r in sdf.select(
                    seeded_split._spark_point(sdf, identity, 42)
                ).collect()
            ]

        in_pandas = seeded_split._points(pdf, identity, 42).tolist()
        assert in_pandas == spark_points(identity)
        # pinned, so a change to the encoding or the hash fails here
        assert in_pandas[:3] == POINTS
        if pldf is not None:
            polars_identity = self._polars_identity(identity, pldf)
            assert seeded_split._points(
                pldf, polars_identity, 42
            ).tolist() == spark_points(polars_identity)

    def _td(self, protocol):
        td = mock.Mock()
        td.splits = [
            SimpleNamespace(name="train", percentage=0.8),
            SimpleNamespace(name="test", percentage=0.2),
        ]
        td.seed = 42
        td.reproducibility_protocol = protocol
        return td

    def test_python_split_is_the_same_whatever_the_read_order_and_extra_columns(self):
        engine = python.Engine()
        df = self._df()
        reread = df.sample(frac=1, random_state=3).reset_index(drop=True)
        reread["id"] = range(len(reread))  # a primary key the second read asked for

        first = engine._random_split(df, self._td(1), identity=self.IDENTITY)
        second = engine._random_split(reread, self._td(1), identity=self.IDENTITY)

        for split in ("train", "test"):
            pd.testing.assert_frame_equal(
                first[split].sort_values("amount").reset_index(drop=True),
                second[split]
                .drop(columns="id")
                .sort_values("amount")
                .reset_index(drop=True),
            )
        assert len(first["train"]) + len(first["test"]) == 200
        assert 20 < len(first["test"]) < 60

    def test_rows_with_the_same_features_and_labels_share_a_split(self):
        engine = python.Engine()
        df = pd.concat([self._df(40)] * 2, ignore_index=True)
        df["id"] = range(len(df))
        reread = df.iloc[::-1].reset_index(drop=True)

        first = engine._random_split(df, self._td(1), identity=self.IDENTITY)
        second = engine._random_split(reread, self._td(1), identity=self.IDENTITY)

        for split in ("train", "test"):
            assert sorted(first[split]["id"]) == sorted(second[split]["id"])
        train_ids = set(first["train"]["id"] % 40)
        test_ids = set(first["test"]["id"] % 40)
        assert not train_ids & test_ids

    def test_python_split_is_the_same_whatever_order_the_backend_lists_the_splits_in(
        self,
    ):
        engine = python.Engine()
        df = self._df()
        listed = self._td(1)
        reversed_td = self._td(1)
        reversed_td.splits = list(reversed(listed.splits))

        first = engine._random_split(df.copy(), listed, identity=self.IDENTITY)
        second = engine._random_split(df.copy(), reversed_td, identity=self.IDENTITY)

        for split in ("train", "test"):
            pd.testing.assert_frame_equal(first[split], second[split])

    def test_a_legacy_training_dataset_keeps_its_split_sizes(self):
        result = python.Engine()._random_split(self._df(), self._td(None))
        assert len(result["train"]) == 160
        assert len(result["test"]) == 40
