"""The campaign's evaluator: scores one model on the pinned holdout and writes metrics.json.

    python evaluate.py [--model-dir DIR] [--metrics PATH] [--slice-name NAME --slice-start TIME --slice-end TIME]

Copied by the build to research/evaluator/evaluate.py and run as the evaluator job (config.yaml's target.evaluator_job).
Each argument defaults to the variable loop.py sets on the execution.
AUTORESEARCH_MODEL_DIR is the directory the training run wrote its model to, and AUTORESEARCH_METRICS where to write metrics.json.
In `loop.py validate`, AUTORESEARCH_SLICE_NAME, AUTORESEARCH_SLICE_START and AUTORESEARCH_SLICE_END are one entry of evaluation.slices: a range of the feature view's event time, start included, end excluded.

metrics.json is one JSON object of numbers: the objective's metric and every guardrail's metric of config.yaml.
A run that cannot score writes nothing and exits non-zero; the loop records the iteration as failed.

`loop.py freeze` records this file's sha256, and the loop takes no score while the file differs.
Fill in every BUILDER line before freezing; never change the file after.
load_model reads the model with joblib, which runs code stored in the file; where scoring must stay apart from the candidate, have train.py write a format without code (the booster's own text or JSON format, ONNX) and load that here.
"""

from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path


# BUILDER: the feature view the holdout belongs to.
FEATURE_VIEW = "<feature view>"
FEATURE_VIEW_VERSION = 1
# BUILDER: the training dataset version frozen as the holdout; train.py never reads it.
HOLDOUT_VERSION = 1
# BUILDER: the event-time column of the feature view, for the validation slices.
EVENT_TIME = "<event time column>"
# BUILDER: the file train.py writes its model to, inside AUTORESEARCH_OUTPUT.
MODEL_FILE = "model.pkl"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    env = os.environ.get
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--model-dir", type=Path, default=env("AUTORESEARCH_MODEL_DIR"))
    parser.add_argument("--metrics", type=Path, default=env("AUTORESEARCH_METRICS"))
    parser.add_argument("--slice-name", default=env("AUTORESEARCH_SLICE_NAME"))
    parser.add_argument("--slice-start", default=env("AUTORESEARCH_SLICE_START"))
    parser.add_argument("--slice-end", default=env("AUTORESEARCH_SLICE_END"))
    args = parser.parse_args(argv)
    if args.model_dir is None or args.metrics is None:
        parser.error("--model-dir and --metrics, or AUTORESEARCH_MODEL_DIR and AUTORESEARCH_METRICS, are required")
    if args.slice_name and not (args.slice_start and args.slice_end):
        parser.error("a slice needs its start and its end")
    return args


def load_holdout(fv, start: str | None, end: str | None):
    """The holdout's features and labels; with `start` and `end`, only its rows in that event-time range."""
    import pandas as pd

    # BUILDER: read the pinned version, as hops-train's split section says.
    # A split dataset holds the holdout in its test part; a plain one is read with fv.get_training_data(version).
    _, X, _, y = fv.get_train_test_split(
        training_dataset_version=HOLDOUT_VERSION, event_time=bool(start)
    )
    if start:
        column = next(c for c in X.columns if c == EVENT_TIME or c.endswith("_" + EVENT_TIME))
        times = pd.to_datetime(X[column], utc=True)
        keep = (times >= pd.Timestamp(start, tz="UTC")) & (times < pd.Timestamp(end, tz="UTC"))
        X, y = X[keep].drop(columns=[column]), y[keep]
    return X, y


def load_model(model_dir: Path):
    """The model the training run wrote into AUTORESEARCH_OUTPUT."""
    # BUILDER: load it the way train.py saves it.
    # A model registered by train.py instead is read with project.get_model_registry().get_model(name, version).download().
    import joblib

    return joblib.load(model_dir / MODEL_FILE)


def model_mb(model_dir: Path) -> float:
    """The size of the model file in megabytes of 10**6 bytes, for a size guardrail."""
    return (model_dir / MODEL_FILE).stat().st_size / 1e6


def score(model, X, y, model_dir: Path) -> dict[str, float]:
    """Every metric config.yaml names: the objective's and each guardrail's."""
    # BUILDER: the task's metrics; the example is a binary classifier with latency, calibration and size guardrails.
    import time

    from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score

    started = time.perf_counter()
    proba = model.predict_proba(X) if hasattr(model, "predict_proba") else None
    ranked = proba[:, 1] if proba is not None else model.predict(X)
    latency_ms = 1000 * (time.perf_counter() - started) / max(len(X), 1)
    metrics = {
        "roc_auc": float(roc_auc_score(y, ranked)),
        "average_precision": float(average_precision_score(y, ranked)),
        "latency_ms_per_row": latency_ms,
        "model_mb": model_mb(model_dir),
        "rows": float(len(y)),
    }
    # The Brier score needs the probability of the positive class, which only a binary classifier gives.
    if proba is not None and proba.shape[1] == 2:
        metrics["brier"] = float(brier_score_loss(y, proba[:, 1]))
    return metrics


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    import hopsworks

    project = hopsworks.login()
    fv = project.get_feature_store().get_feature_view(FEATURE_VIEW, version=FEATURE_VIEW_VERSION)
    X, y = load_holdout(fv, args.slice_start, args.slice_end)
    if len(y) == 0:
        raise SystemExit(f"no holdout rows{f' in slice {args.slice_name}' if args.slice_name else ''}")
    metrics = score(load_model(args.model_dir), X, y, args.model_dir)
    if bad := sorted(k for k, v in metrics.items() if not isinstance(v, (int, float)) or not math.isfinite(v)):
        raise SystemExit(f"metrics that are not finite numbers: {bad}")
    args.metrics.parent.mkdir(parents=True, exist_ok=True)
    args.metrics.write_text(json.dumps(metrics, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"slice": args.slice_name, **metrics}))


if __name__ == "__main__":
    main()
