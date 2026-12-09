import pytest
from hopsworks_agents.eval import forget_job as fj


deltalake = pytest.importorskip("deltalake")
pa = pytest.importorskip("pyarrow")


class FakeFeatureGroup:
    """A feature group over a Delta table in a local folder."""

    def __init__(self, path, rows, primary_key, partition_key, fail=False):
        self.id = 800 + len(str(path))
        self.path = str(path)
        self.primary_key = primary_key
        self.partition_key = partition_key
        self.event_time = None
        self.fail = fail
        self.removals = 0
        if rows is not None:
            deltalake.write_deltalake(
                self.path, pa.Table.from_pylist(rows), partition_by=partition_key
            )

    def table(self):
        if not deltalake.DeltaTable.is_deltatable(self.path):
            return None
        return deltalake.DeltaTable(self.path)

    def remove_rows(self, delete_df, write_options=None, storage=None):
        assert storage == "offline"
        if self.fail:
            raise RuntimeError("the table is locked")
        self.removals += 1
        keys = self.primary_key + [
            k for k in self.partition_key if k not in self.primary_key
        ]
        self.table().merge(
            source=delete_df,
            predicate=" AND ".join(f"t.{k} = s.{k}" for k in keys),
            source_alias="s",
            target_alias="t",
        ).when_matched_delete().execute()

    def rows(self):
        return self.table().to_pyarrow_table().to_pylist()


class FakeFeatureStore:
    def __init__(self, feature_groups):
        self.feature_groups = feature_groups

    def get_feature_group(self, name, version):
        return self.feature_groups.get(name)


def forget(feature_store, deployment_ids, named=None):
    """Run the job; Hopsworks names every feature group there is unless told otherwise."""
    if named is None:
        named = list(feature_store.feature_groups)
    ids = {name: feature_store.feature_groups[name].id for name in named}
    return fj._forget(feature_store, deployment_ids, ids)


@pytest.fixture(autouse=True)
def local_tables(monkeypatch):
    monkeypatch.setattr(fj, "_delta_table", lambda fg: fg.table())


def spans(tmp_path, **kwargs):
    return FakeFeatureGroup(
        tmp_path / "otel_spans",
        [
            {"deployment_id": 3, "trace_id": "a", "span_id": "1"},
            {"deployment_id": 3, "trace_id": "a", "span_id": "2"},
            {"deployment_id": 4, "trace_id": "b", "span_id": "1"},
        ],
        ["deployment_id", "trace_id", "span_id"],
        ["deployment_id"],
        **kwargs,
    )


def test_only_the_named_deployments_rows_are_deleted(tmp_path):
    fg = spans(tmp_path)

    failed = forget(FakeFeatureStore({"otel_spans": fg}), [3])

    assert failed == []
    assert fg.rows() == [{"deployment_id": 4, "trace_id": "b", "span_id": "1"}]


def test_a_feature_group_hopsworks_did_not_name_is_not_touched(tmp_path):
    # the project's own feature group that happens to be called otel_spans
    own = spans(tmp_path)
    trials, metrics, results = eval_tables(tmp_path)
    feature_store = store(trials, metrics, results)
    feature_store.feature_groups["otel_spans"] = own

    failed = forget(feature_store, [3], named=["agent_eval_trials"])

    assert failed == []
    assert len(own.rows()) == 3
    assert len(results.rows()) == 2
    assert len(metrics.rows()) == 2
    assert [r["run_id"] for r in trials.rows()] == ["r2"]


def test_a_feature_group_created_again_under_the_name_is_not_touched(tmp_path):
    # Hopsworks named the one it created; someone has since replaced it with their own
    replacement = spans(tmp_path)

    failed = fj._forget(
        FakeFeatureStore({"otel_spans": replacement}), [3], {"otel_spans": 1}
    )

    assert failed == ["otel_spans of deployment 3"]
    assert len(replacement.rows()) == 3


def test_memory_is_deleted_by_its_string_deployment_id(tmp_path):
    fg = FakeFeatureGroup(
        tmp_path / "agent_memory_messages",
        [
            {"deployment_id": "3", "id": 1, "content": "hello"},
            {"deployment_id": "33", "id": 2, "content": "other"},
        ],
        ["deployment_id", "id"],
        ["deployment_id"],
    )

    forget(FakeFeatureStore({"agent_memory_messages": fg}), [3])

    assert fg.rows() == [{"deployment_id": "33", "id": 2, "content": "other"}]


def test_a_feature_group_never_written_offline_is_skipped(tmp_path):
    never_written = FakeFeatureGroup(
        tmp_path / "otel_events", None, ["deployment_id"], ["deployment_id"]
    )

    failed = forget(FakeFeatureStore({"otel_events": never_written}), [3])

    assert failed == []
    assert never_written.removals == 0


def test_nothing_is_committed_for_a_deployment_with_no_offline_rows(tmp_path):
    fg = spans(tmp_path)

    forget(FakeFeatureStore({"otel_spans": fg}), [9])

    assert fg.removals == 0
    assert len(fg.rows()) == 3


def eval_tables(tmp_path):
    trials = FakeFeatureGroup(
        tmp_path / "trials",
        [
            {"run_id": "r1", "trial_id": "t1", "deployment_id": 3},
            {"run_id": "r2", "trial_id": "t2", "deployment_id": 4},
        ],
        ["run_id", "trial_id"],
        ["run_id"],
    )
    metrics = FakeFeatureGroup(
        tmp_path / "metrics",
        [
            {"run_id": "r1", "metric_name": "pass_rate", "deployment_id": 3},
            {"run_id": "r2", "metric_name": "pass_rate", "deployment_id": 4},
        ],
        ["run_id", "metric_name"],
        ["run_id"],
    )
    results = FakeFeatureGroup(
        tmp_path / "results",
        [
            {"run_id": "r1", "result_id": "x", "passed": True},
            {"run_id": "r2", "result_id": "y", "passed": False},
        ],
        ["run_id", "result_id"],
        ["run_id"],
    )
    return trials, metrics, results


def store(trials, metrics, results):
    return FakeFeatureStore(
        {
            "agent_eval_trials": trials,
            "agent_eval_run_metrics": metrics,
            "agent_eval_evaluator_results": results,
        }
    )


def test_evaluation_results_are_deleted_through_the_deployments_runs(tmp_path):
    trials, metrics, results = eval_tables(tmp_path)

    failed = forget(store(trials, metrics, results), [3])

    assert failed == []
    assert [r["run_id"] for r in trials.rows()] == ["r2"]
    assert [r["run_id"] for r in metrics.rows()] == ["r2"]
    assert [r["run_id"] for r in results.rows()] == ["r2"]


def test_results_are_deleted_for_the_runs_hopsworks_filed(tmp_path):
    # Only the results were ever written offline: the trials and the run metrics
    # that would name the deployment's runs are not there to ask.
    _, _, results = eval_tables(tmp_path)
    feature_store = FakeFeatureStore({"agent_eval_evaluator_results": results})

    failed = fj._forget(
        feature_store,
        [3],
        {"agent_eval_evaluator_results": results.id},
        frozenset({"r1"}),
    )

    assert failed == []
    assert [r["run_id"] for r in results.rows()] == ["r2"]


def test_without_filed_runs_results_alone_name_no_deployment(tmp_path):
    _, _, results = eval_tables(tmp_path)
    feature_store = FakeFeatureStore({"agent_eval_evaluator_results": results})

    assert forget(feature_store, [3]) == []
    assert len(results.rows()) == 2


def test_the_manifest_names_the_deployments_and_their_runs():
    assert fj._read_manifest('{"deployment_ids": [3, 4], "run_ids": ["r1"]}') == (
        [3, 4],
        frozenset({"r1"}),
    )
    assert fj._read_manifest('{"deployment_ids": [3]}') == ([3], frozenset())


def test_a_manifest_that_names_no_deployment_is_refused():
    with pytest.raises(ValueError, match="names no deployment"):
        fj._read_manifest('{"deployment_ids": [], "run_ids": ["r1"]}')


def test_the_runs_stay_findable_when_their_results_could_not_be_deleted(tmp_path):
    trials, metrics, results = eval_tables(tmp_path)
    results.fail = True

    failed = forget(store(trials, metrics, results), [3])

    assert failed == ["the evaluation results of deployment 3"]
    assert len(trials.rows()) == 2
    assert len(metrics.rows()) == 2


def test_one_failing_table_is_reported_and_the_rest_still_cleaned(tmp_path):
    broken = spans(tmp_path, fail=True)
    events = FakeFeatureGroup(
        tmp_path / "otel_events",
        [{"deployment_id": 3, "trace_id": "a", "span_id": "1", "event_id": 0}],
        ["deployment_id", "trace_id", "span_id", "event_id"],
        ["deployment_id"],
    )

    failed = forget(
        FakeFeatureStore({"otel_spans": broken, "otel_events": events}), [3]
    )

    assert failed == ["otel_spans of deployment 3"]
    assert events.rows() == []


def test_feature_groups_are_read_as_name_and_id_pairs():
    assert fj._feature_groups("otel_spans:812, agent_memory_facts:7") == {
        "otel_spans": 812,
        "agent_memory_facts": 7,
    }
    with pytest.raises(fj.argparse.ArgumentTypeError):
        fj._feature_groups("otel_spans")


def test_the_delete_matches_on_key_event_time_and_partition_columns():
    class Keys:
        primary_key = ["deployment_id", "trace_id"]
        event_time = "ts"
        partition_key = ["deployment_id"]

    assert fj._key_columns(Keys()) == ["deployment_id", "trace_id", "ts"]
