"""What the API sends, as the runner's models.

This seam had no tests, and a whole model change went through it unnoticed: the
runner kept building Tasks from expectedOutput, requiredTools, forbiddenTools and
rubric long after none of those existed on either side. It failed on the first
real run, after the four connection problems ahead of it had been fixed one at a
time.
"""

from __future__ import annotations

import json
import os

import pytest
from hopsworks_agents.eval.evaluator_spec import _evaluators_for_suite
from hopsworks_agents.eval.models import ExecutionMode, PassPolicy
from hopsworks_agents.eval.run_job import _tags, _to_suite


def run(**overrides):
    base = {
        "suiteId": "s1",
        "suiteVersion": 2,
        "executionMode": "read_only",
        "passPolicy": "all",
        "passThreshold": 0.7,
        "evaluators": [
            {
                "type": "contains",
                "name": "names_the_record",
                "position": 0,
                "config": "{}",
            },
        ],
    }
    base.update(overrides)
    return base


def task(**overrides):
    base = {
        "taskId": "t1",
        "version": 1,
        "inputMessages": json.dumps([{"role": "user", "content": "hi"}]),
        "taskType": "single_turn",
    }
    base.update(overrides)
    return base


class TestWritingTrialsAsTheyFinish:
    """A run that is stopped or killed used to leave no rows at all."""

    class FakeGroup:
        def __init__(self):
            self.frames = []
            self.features = []

        def insert(self, frame, storage=None, write_options=None):  # noqa: ARG002
            # Through the project's Kafka topic, which only a data owner may
            # produce to: an evaluation a data scientist ran failed writing.
            raise AssertionError("written through the feature group, not over SQL")

    @pytest.fixture(autouse=True)
    def _online_writes(self, monkeypatch):
        """What the job writes over SQL, kept on the group it was written to."""
        from hopsworks_agents.eval import online_tables

        def write(feature_store, group, frame):  # noqa: ARG001
            group.frames.append(frame)
            return len(frame)

        monkeypatch.setattr(online_tables, "_write_online", write)

    class FakeStore:
        def __init__(self):
            self.groups = {}

        def get_feature_group(self, name, version):  # noqa: ARG002
            return self.groups.setdefault(
                name, TestWritingTrialsAsTheyFinish.FakeGroup()
            )

    def trial(self, index):
        from hopsworks_agents.eval.models import TraceStatus, Trial, TrialStatus

        return Trial(
            trial_id=f"run-1/t1/1/{index}",
            run_id="run-1",
            task_id="t1",
            task_version=1,
            trial_index=index,
            deployment_id=7,
            status=TrialStatus.PASSED,
            trace_status=TraceStatus.RECEIVED,
        )

    def test_a_batch_writes_the_trial_and_result_rows_but_not_the_metrics(self):
        from hopsworks_agents.eval.run_job import (
            EVALUATOR_RESULTS_FG,
            RUN_METRICS_FG,
            TRIALS_FG,
            _write_trials,
        )

        store = self.FakeStore()
        _write_trials(store, [self.trial(0), self.trial(1)])

        assert len(store.groups[TRIALS_FG].frames) == 1
        assert len(store.groups[TRIALS_FG].frames[0]) == 2
        # Metrics are an aggregate over the whole run: written per batch, the
        # offline table would hold a different set of numbers for the same run
        # once per batch.
        assert RUN_METRICS_FG not in store.groups
        # no evaluator results on these trials, so nothing to write
        assert EVALUATOR_RESULTS_FG not in store.groups

    def test_the_final_write_skips_what_was_already_written(self):
        from hopsworks_agents.eval.run_job import TRIALS_FG, _write_results

        store = self.FakeStore()
        result = type(
            "R",
            (),
            {"run_id": "run-1", "trials": [self.trial(0), self.trial(1)]},
        )()
        _write_results(
            store,
            result,
            {"deploymentId": 7, "suiteId": "s1", "suiteVersion": 1},
            already_written={"run-1/t1/1/0"},
        )

        # Only the one that was not streamed. The online row would be replaced,
        # but the offline table appends, so a run would read as having run the
        # streamed trials twice.
        assert len(store.groups[TRIALS_FG].frames[0]) == 1
        assert list(store.groups[TRIALS_FG].frames[0]["trial_id"]) == ["run-1/t1/1/1"]


class TestReportingAFailure:
    def test_a_stack_trace_does_not_break_the_report_that_carries_it(self):
        # It travels as a query parameter and the column holds 1000 characters,
        # so the one request that says the run failed failed itself -- leaving
        # the run at RUNNING for ever, which is what the report exists to prevent.
        from hopsworks_agents.eval.run_job import MAX_ERROR_CHARS, _short

        short = _short("boom")
        assert short == "boom"
        long = _short("x" * 5000)
        assert len(long) == MAX_ERROR_CHARS
        assert long.endswith("\u2026")


class TestTasks:
    def test_expectations_are_copied_under_the_check_that_reads_them(self):
        # the same key results come back under, so this is a copy not a translation
        suite = _to_suite(run(), [task(expectations={"names_the_record": "UB40"})])
        assert suite.tasks[0]._expects_text("names_the_record") == "UB40"

    def test_a_blank_expectation_is_dropped_rather_than_stored(self):
        # an empty value reads as a check that has been answered, which is the
        # opposite of the truth
        suite = _to_suite(run(), [task(expectations={"names_the_record": ""})])
        assert suite.tasks[0].expectations == {}

    def test_a_task_with_no_expectations_is_still_a_task(self):
        # a suite whose checks judge the run itself expects nothing of its tasks
        suite = _to_suite(run(), [task()])
        assert suite.tasks[0].task_id == "t1"
        assert suite.tasks[0].expectations == {}

    def test_the_question_survives(self):
        suite = _to_suite(run(), [task()])
        assert suite.tasks[0].prompt == "hi"

    def test_tool_expectations_keep_both_directions(self):
        stored = json.dumps({"required": ["lookup"], "forbidden": ["refund"]})
        suite = _to_suite(run(), [task(expectations={"tool_call": stored})])
        assert suite.tasks[0]._expects_tools("tool_call") == (["lookup"], ["refund"])

    def test_a_bang_marks_a_tool_that_must_not_be_called(self):
        # The spelling the skill has documented from the start. Without it,
        # "refund_order, !delete_order" asked for a tool named
        # "!delete_order", so the check could never pass.
        suite = _to_suite(
            run(), [task(expectations={"tool_call": "refund_order, !delete_order"})]
        )
        assert suite.tasks[0]._expects_tools("tool_call") == (
            ["refund_order"],
            ["delete_order"],
        )


class TestSuite:
    def test_the_checks_arrive_as_rows_and_still_build(self):
        # the end of this path: rows in, evaluators out
        [evaluator] = _evaluators_for_suite(_to_suite(run(), [task()]))
        assert evaluator.type == "contains"
        assert evaluator.name == "names_the_record"

    def test_the_version_that_ran_is_the_one_recorded(self):
        # a result has to be able to say which version of the suite produced it
        assert _to_suite(run(), []).suite_version == 2

    def test_the_pass_policy_and_threshold_come_from_the_run(self):
        suite = _to_suite(run(passPolicy="threshold", passThreshold=0.9), [])
        assert suite.pass_policy is PassPolicy.THRESHOLD
        assert suite.pass_threshold == 0.9

    def test_the_execution_mode_comes_from_the_run(self):
        # what the runner refuses on depends on this, so a default is not harmless
        assert _to_suite(run(executionMode="sandboxed"), []).execution_mode is (
            ExecutionMode.SANDBOXED
        )

    def test_blocks_counting_as_success_survives(self):
        assert _to_suite(run(blocksAreSuccess=True), []).blocks_are_success


class TestTags:
    def test_a_json_array_becomes_a_list(self):
        # the column holds JSON; a raw string would make every character a tag
        assert _tags('["safety","regression"]') == ["safety", "regression"]

    def test_an_unreadable_value_is_no_tags(self):
        assert _tags("not json") == []

    def test_a_list_is_left_alone(self):
        assert _tags(["safety"]) == ["safety"]

    def test_nothing_is_no_tags(self):
        assert _tags(None) == []


class TestWritingResultsMatchesTheSchema:
    """Python has one integer type and pandas reads it as int64, so a column the.

    feature group declares `int` arrives as `bigint` and the insert is refused —
    after the whole suite has run, which is the most expensive moment to find out.
    """

    def frame(self, **columns):
        import pandas as pd

        return pd.DataFrame(columns)

    def group(self, **types):
        features = [
            type("F", (), {"name": name, "type": kind})()
            for name, kind in types.items()
        ]
        return type("G", (), {"features": features})()

    def test_an_int_column_is_narrowed_to_what_the_group_declares(self):
        from hopsworks_agents.eval.run_job import _match_schema

        frame = _match_schema(
            self.group(trial_index="int"), self.frame(trial_index=[0, 1])
        )
        assert str(frame["trial_index"].dtype) == "int32"

    def test_a_bigint_column_is_left_wide(self):
        from hopsworks_agents.eval.run_job import _match_schema

        frame = _match_schema(
            self.group(deployment_id="bigint"), self.frame(deployment_id=[1, 2])
        )
        assert str(frame["deployment_id"].dtype) == "int64"

    def test_a_column_with_nulls_gets_the_nullable_form_of_its_type(self):
        # pandas cannot hold a null in a plain integer type; the nullable one
        # keeps the declared width and the hole
        from hopsworks_agents.eval.run_job import _match_schema

        frame = _match_schema(
            self.group(input_tokens="bigint"), self.frame(input_tokens=[1, None])
        )
        assert str(frame["input_tokens"].dtype) == "Int64"
        assert frame["input_tokens"].isna().sum() == 1

    def test_an_all_null_column_is_typed_rather_than_left_as_null(self):
        # The case that lost a failed run's record: no trial got a trace, so
        # trace_id was None in every row, Arrow inferred `null`, and Delta refused
        # the write with "Invalid data type for Delta Lake: Null".
        import pytest

        pa = pytest.importorskip("pyarrow")  # what hsfs hands the frame to
        from hopsworks_agents.eval.run_job import _match_schema

        frame = _match_schema(
            self.group(trace_id="string", latency_ms="double", passed="boolean"),
            self.frame(
                trace_id=[None, None], latency_ms=[None, None], passed=[None, None]
            ),
        )
        table = pa.Table.from_pandas(frame, preserve_index=False)
        assert not any(pa.types.is_null(field.type) for field in table.schema)
        assert pa.types.is_string(
            table.schema.field("trace_id").type
        ) or pa.types.is_large_string(table.schema.field("trace_id").type)
        assert pa.types.is_float64(table.schema.field("latency_ms").type)
        assert pa.types.is_boolean(table.schema.field("passed").type)

    def test_a_column_the_frame_does_not_have_is_not_invented(self):
        from hopsworks_agents.eval.run_job import _match_schema

        frame = _match_schema(self.group(absent="int"), self.frame(present=[1]))
        assert list(frame.columns) == ["present"]

    def test_a_type_it_does_not_know_is_left_alone(self):
        from hopsworks_agents.eval.run_job import _match_schema

        frame = _match_schema(self.group(reason="string"), self.frame(reason=["ok"]))
        assert frame["reason"].tolist() == ["ok"]

    def test_a_group_that_reports_no_schema_is_not_an_error(self):
        # rather than failing the write over an introspection detail
        from hopsworks_agents.eval.run_job import _match_schema

        frame = _match_schema(type("G", (), {})(), self.frame(a=[1]))
        assert frame["a"].tolist() == [1]


class TestFindingTheDefaultJudgesKey:
    """A key set on a Hopsworks account is injected into every job container, so.

    by the time the runner starts it is already an environment variable.
    """

    def test_eval_judge_api_key_wins(self, monkeypatch):
        # so evaluation can be pointed at a separate key from everything else
        from hopsworks_agents.eval import run_job

        monkeypatch.setenv("EVAL_JUDGE_API_KEY", "for-evaluation")
        monkeypatch.setenv("ANTHROPIC_API_KEY", "for-everything")
        assert run_job._judge_for() is not None

    def test_the_providers_variable_is_used_otherwise(self, monkeypatch):
        from hopsworks_agents.eval import run_job

        monkeypatch.delenv("EVAL_JUDGE_API_KEY", raising=False)
        monkeypatch.setenv("ANTHROPIC_API_KEY", "for-everything")
        assert run_job._judge_for() is not None

    def test_with_no_key_it_says_where_to_put_one(self, monkeypatch, caplog):
        # not "no secret X": the reason a suite reported 100% while its only real
        # check never ran
        import logging

        from hopsworks_agents.eval import run_job

        monkeypatch.delenv("EVAL_JUDGE_API_KEY", raising=False)
        monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
        with caplog.at_level(logging.INFO):
            assert run_job._judge_for() is None
        assert "ANTHROPIC_API_KEY" in caplog.text
        assert "account's environment variables" in caplog.text


class TestOneExecutionManyRuns:
    """An evaluation job runs everything it is configured to run, in one execution.

    The resources are paid for once rather than per target, so a nightly job with
    three suites and a monitor is one pod, not four.
    """

    def test_run_id_is_repeatable(self):
        import argparse

        from hopsworks_agents.eval import run_job

        parser = argparse.ArgumentParser()
        parser.add_argument("--run-id", required=True, action="append", dest="run_ids")
        parsed = parser.parse_args(["--run-id", "a", "--run-id", "b"])
        assert parsed.run_ids == ["a", "b"]
        assert callable(run_job._execute)

    def test_one_failure_does_not_take_the_others_down(self, monkeypatch):
        # A suite that refuses must not stop the three beside it: each has its own
        # row, and stopping early would leave them saying nothing at all.
        from hopsworks_agents.eval import run_job

        seen = []

        def fake_execute(run_id, session, base, project, host, args):
            seen.append(run_id)
            return run_id != "bad"

        monkeypatch.setattr(run_job, "_execute", fake_execute)
        monkeypatch.setattr(run_job, "_hopsworks_session", lambda: object())
        monkeypatch.setattr(run_job, "_api", lambda host, pid: "base")

        import sys
        import types

        fake_hopsworks = types.ModuleType("hopsworks")
        fake_hopsworks.login = lambda: types.SimpleNamespace(id=1, name="p")
        monkeypatch.setitem(sys.modules, "hopsworks", fake_hopsworks)
        monkeypatch.setenv("HOPSWORKS_HOST", "https://h")
        monkeypatch.setattr(
            sys,
            "argv",
            ["run_job", "--run-id", "good", "--run-id", "bad", "--run-id", "also-good"],
        )

        with pytest.raises(SystemExit):
            run_job.main()
        # Every run was attempted, and the job still exits non-zero so an alert fires.
        assert seen == ["good", "bad", "also-good"]


class TestTheJobAsksATaskAsItsSubject:
    """The API's subject and context reach the runner's task, as sent."""

    def test_subject_and_a_context_given_as_json_text(self):
        suite = _to_suite(
            run(), [task(subject="marcus@example.com", context='{"plan": "pro"}')]
        )
        assert suite.tasks[0].subject == "marcus@example.com"
        assert suite.tasks[0].context == {"plan": "pro"}

    def test_a_context_given_as_an_object(self):
        suite = _to_suite(run(), [task(context={"seats": 3})])
        assert suite.tasks[0].context == {"seats": 3}

    def test_none_is_anonymous(self):
        suite = _to_suite(run(), [task()])
        assert suite.tasks[0].subject == "" and suite.tasks[0].context == {}

    def test_a_context_that_is_not_an_object_is_dropped(self):
        suite = _to_suite(run(), [task(context="[1, 2]")])
        assert suite.tasks[0].context == {}


class TestResultsTheStoreRefused:
    """A full online store is said as that, and the rows are kept as files."""

    FULL = Exception(1114, "The table 'agent_eval_evaluator_results_1' is full")

    def refuse(self, monkeypatch, refused):
        from hopsworks_agents.eval import run_job

        written = []

        def insert(store, name, rows):
            if name in refused:
                raise self.FULL
            written.append(name)

        monkeypatch.setattr(run_job, "_insert_online", insert)
        monkeypatch.setattr(run_job, "_retrying", lambda call, **_: call())
        return written

    def test_every_table_is_tried_and_the_refused_rows_are_carried(self, monkeypatch):
        from hopsworks_agents.eval.run_job import ResultsNotStored, _store_rows

        written = self.refuse(monkeypatch, {"results"})

        with pytest.raises(ResultsNotStored) as raised:
            _store_rows(
                None,
                [
                    ("trials", [{"a": 1}]),
                    ("results", [{"b": 2}]),
                    ("metrics", [{"c": 3}]),
                ],
            )

        assert written == ["trials", "metrics"]
        assert raised.value.unwritten == {"results": [{"b": 2}]}

    def test_a_full_store_is_named_as_a_capacity_problem(self, monkeypatch):
        from hopsworks_agents.eval.run_job import ResultsNotStored, _store_rows

        self.refuse(monkeypatch, {"results"})

        with pytest.raises(ResultsNotStored, match="out of space") as raised:
            _store_rows(None, [("results", [{"b": 2}])])

        assert "1 rows of results" in str(raised.value)
        assert "is full" in str(raised.value)

    def test_the_wrapped_driver_error_is_recognised_and_quoted_short(self):
        from hopsworks_agents.eval.run_job import _out_of_space, _storage_failure

        wrapped = Exception(
            "(pymysql.err.OperationalError) ... [SQL: INSERT " + "x" * 5000
        )
        wrapped.orig = self.FULL

        assert _out_of_space(wrapped)
        message = _storage_failure({"results": [{}]}, wrapped, kept="/Projects/p/x")
        assert "kept in /Projects/p/x" in message
        assert len(message) < 700

    def test_another_failure_is_not_called_a_capacity_problem(self):
        from hopsworks_agents.eval.run_job import _out_of_space, _storage_failure

        err = Exception(2003, "Can't connect to MySQL server")
        assert not _out_of_space(err)
        assert "out of space" not in _storage_failure({"results": [{}]}, err)

    def test_the_refused_rows_are_kept_as_json_lines(self):
        from datetime import datetime, timezone

        from hopsworks_agents.eval.run_job import _keep_unwritten

        uploads = {}

        class Datasets:
            def mkdir(self, path):
                pass

            def upload(self, local, remote, overwrite=False):
                with open(local, encoding="utf-8") as kept:
                    uploads[f"{remote}/{os.path.basename(local)}"] = kept.read()

        rows = [
            {"trial_id": "t", "created_at": datetime(2026, 1, 1, tzinfo=timezone.utc)}
        ]
        folder, uploaded = _keep_unwritten(
            Datasets(), "proj", "run-1", {"results": rows}
        )

        assert folder == "/Projects/proj/Resources/agent_evals/runs/run-1/unwritten"
        assert uploaded == {"results"}
        (line,) = uploads[f"{folder}/results-final.jsonl"].splitlines()
        assert json.loads(line)["trial_id"] == "t"

    def test_keeping_them_never_raises(self):
        from hopsworks_agents.eval.run_job import _keep_unwritten

        class Datasets:
            def mkdir(self, path):
                pass

            def upload(self, *args, **kwargs):
                raise OSError("no space left")

        assert (
            _keep_unwritten(Datasets(), "proj", "run-1", {"results": [{}]})[1] == set()
        )
        assert _keep_unwritten(None, "proj", "run-1", {"results": [{}]})[1] == set()

    def test_one_file_that_cannot_be_written_does_not_cost_the_next(self):
        from hopsworks_agents.eval.run_job import _keep_unwritten

        class Datasets:
            def mkdir(self, path):
                pass

            def upload(self, local, remote, overwrite=False):
                if "results" in local:
                    raise OSError("no")

        _, uploaded = _keep_unwritten(
            Datasets(), "proj", "run-1", {"results": [{}], "metrics": [{}]}
        )

        assert uploaded == {"metrics"}

    def test_the_message_says_what_is_in_no_file(self):
        from hopsworks_agents.eval.run_job import _storage_failure

        unwritten = {"results": [{}, {}], "metrics": [{}]}
        whole = _storage_failure(unwritten, self.FULL, kept="/f")
        part = _storage_failure(unwritten, self.FULL, kept="/f", lost={"results": 1})
        none = _storage_failure(unwritten, self.FULL, lost={"results": 2, "metrics": 1})

        assert "The rows were kept in /f." in whole
        assert "Only part was kept in /f: 1 rows of results could not be kept" in part
        assert "were kept" not in part
        assert "could not be kept as files either" in none


class TestRefusedBatchesAreKeptAsTheyHappen:
    """A run stopped before its final write still leaves the verdicts a full store refused."""

    class Datasets:
        def __init__(self):
            self.files = {}
            self.removed = []

        def mkdir(self, path):
            pass

        def upload(self, local, remote, overwrite=False):
            with open(local, encoding="utf-8") as kept:
                self.files[os.path.basename(local)] = [
                    json.loads(line) for line in kept.read().splitlines()
                ]

        def remove(self, path):
            self.removed.append(path)
            self.files.clear()

    def unwritten(self):
        from hopsworks_agents.eval.run_job import _Unwritten

        datasets = self.Datasets()
        return datasets, _Unwritten(datasets, "proj", "run-1")

    def test_each_refused_batch_gets_files_of_its_own(self):
        datasets, unwritten = self.unwritten()

        unwritten._batch({"results": [{"trial_id": "a"}]})
        unwritten._batch({"results": [{"trial_id": "b"}]})

        assert datasets.files == {
            "results-batch-0001.jsonl": [{"trial_id": "a"}],
            "results-batch-0002.jsonl": [{"trial_id": "b"}],
        }

    def test_the_final_file_holds_only_what_no_batch_file_does(self):
        datasets, unwritten = self.unwritten()
        unwritten._batch({"results": [{"trial_id": "a"}]})

        folder = unwritten._final(
            {
                "results": [{"trial_id": "a"}, {"trial_id": "c"}],
                # refused for the first time at the end: nothing of it was kept
                "trials": [{"trial_id": "a"}],
                "metrics": [{"metric": "pass_rate"}],
            }
        )

        assert folder == "/Projects/proj/Resources/agent_evals/runs/run-1/unwritten"
        assert datasets.files["results-final.jsonl"] == [{"trial_id": "c"}]
        assert datasets.files["trials-final.jsonl"] == [{"trial_id": "a"}]
        assert datasets.files["metrics-final.jsonl"] == [{"metric": "pass_rate"}]
        assert datasets.files["results-batch-0001.jsonl"] == [{"trial_id": "a"}]

    def test_a_final_write_with_nothing_new_still_names_the_folder(self):
        datasets, unwritten = self.unwritten()
        unwritten._batch({"results": [{"trial_id": "a"}]})

        assert unwritten._final({"results": [{"trial_id": "a"}]}) is not None
        assert "results-final.jsonl" not in datasets.files

    def test_the_files_go_once_the_final_write_stored_the_rows_after_all(self):
        datasets, unwritten = self.unwritten()
        unwritten._batch({"results": [{"trial_id": "a"}]})

        unwritten._clear()

        assert datasets.removed == [
            "/Projects/proj/Resources/agent_evals/runs/run-1/unwritten"
        ]
        assert unwritten.folder is None

    def test_nothing_is_removed_when_nothing_was_kept(self):
        datasets, unwritten = self.unwritten()

        unwritten._clear()

        assert datasets.removed == []

    def test_a_batch_that_could_not_be_kept_is_tried_again_at_the_end(self):
        from hopsworks_agents.eval.run_job import _Unwritten

        class Refusing(self.Datasets):
            refuse = True

            def upload(self, local, remote, overwrite=False):
                if self.refuse:
                    raise OSError("not now")
                super().upload(local, remote, overwrite)

        datasets = Refusing()
        unwritten = _Unwritten(datasets, "proj", "run-1")
        unwritten._batch({"results": [{"trial_id": "a"}]})
        datasets.refuse = False

        unwritten._final({"results": [{"trial_id": "a"}]})

        assert datasets.files == {"results-final.jsonl": [{"trial_id": "a"}]}

    def test_a_final_upload_that_fails_is_not_reported_as_kept(self):
        # one batch saved, then the final upload refused: the folder holds the
        # first result row only, and the report has to say so
        from hopsworks_agents.eval.run_job import _storage_failure, _Unwritten

        class FailsLater(self.Datasets):
            refuse = False

            def upload(self, local, remote, overwrite=False):
                if self.refuse:
                    raise OSError("no space left")
                super().upload(local, remote, overwrite)

        datasets = FailsLater()
        unwritten = _Unwritten(datasets, "proj", "run-1")
        unwritten._batch({"results": [{"trial_id": "a"}]})
        datasets.refuse = True
        refused = {
            "results": [{"trial_id": "a"}, {"trial_id": "b"}],
            "metrics": [{"metric": "pass_rate"}],
        }

        folder = unwritten._final(refused)

        assert list(datasets.files) == ["results-batch-0001.jsonl"]
        assert unwritten.lost == {"results": 1, "metrics": 1}
        message = _storage_failure(refused, Exception("x"), folder, unwritten.lost)
        assert "Only part was kept" in message
        assert "1 rows of results, 1 rows of metrics could not be kept" in message

    def test_nothing_kept_at_all_names_no_folder(self):
        from hopsworks_agents.eval.run_job import _Unwritten

        class Refusing(self.Datasets):
            def upload(self, local, remote, overwrite=False):
                raise OSError("no")

        unwritten = _Unwritten(Refusing(), "proj", "run-1")

        assert unwritten._final({"results": [{"trial_id": "a"}]}) is None
        assert unwritten.lost == {"results": 1}

    def test_everything_kept_loses_nothing(self):
        datasets, unwritten = self.unwritten()
        unwritten._batch({"results": [{"trial_id": "a"}]})

        unwritten._final({"results": [{"trial_id": "a"}, {"trial_id": "b"}]})

        assert unwritten.lost == {}
