---
name: hops-job
description: Use when creating, configuring, scheduling, or running Hopsworks jobs or Airflow jobs/DAGs/workflows. Input a script in HopsFS plus job config; output a created/scheduled job and its executions.
---

# Creating Hopsworks Jobs

Run a HopsFS-resident Python/PySpark script as a Hopsworks job — created, scheduled, executed, and (optionally) chained via Airflow.

A Hopsworks job is a **job orchestrator**: it schedules and runs a single program (one FTI pipeline — feature, training, or batch-inference). For a DAG of dependent programs you need a **workflow orchestrator** (Airflow, below). A single job is usually enough; reach for Airflow only when one program must run after another or fire on an event.

## Contract
- **Input:** a script in HopsFS + job config (name, environment, schedule).
- **Output:** a created/scheduled job + executions.
- **Pre-condition:** the script is uploaded to HopsFS (`hops job deploy` uploads a local script for you).

## Smoke-test (cheap pre/post-flight)
```bash
hops job list            # confirm state before; verify the job exists after
hops job info <name>
```

Two equivalent interfaces:
- `hops job ...` CLI — preferred for one-off creation and scripted operations as jobs.
- `project.get_job_api()` Python SDK — preferred from inside a program / notebook / pipeline script that creates and runs the job

## Creating a job, with its environment

Hopsworks does **automatic containerization**: you pick a base environment and it
builds/reuses the container behind the scenes — no Dockerfile to write. One
customized environment can back many jobs.

`hops job deploy` is the one-shot: it uploads a local script, sets the Python
environment, schedules, and runs — everything `create` + `schedule` + `run` do
separately, plus the environment selection `create` cannot do.

```bash
# Positional args are NAME then SCRIPT (a local script is uploaded for you).
# --overwrite replaces the uploaded script so a re-run does not error on the
# existing file; without it a second deploy of the same name fails.
hops job deploy feature-pipeline feature_pipeline.py \
  --env python-feature-pipeline --cron @daily --run --wait --overwrite
```

`--description '<text>'` sets the job's description in the same call; later,
`hops job describe <name> '<text>'` changes it.

Key fact: a job created without an environment silently takes the job type's
default. Name it with `--env` on `hops job create` or `hops job deploy`, or,
from a program, via the SDK:

```python
api = project.get_job_api()
config = api.get_configuration("PYTHON")
config["appPath"] = "/Projects/<proj>/Resources/jobs/<name>/feature_pipeline.py"
config["environmentName"] = "python-feature-pipeline"
job = api.create_job(name="feature-pipeline", config=config)
job.run(await_termination=True)
```

A Python or Docker job gets 1 core and 2048 MB unless the deploy sizes it.
Size a job that embeds, trains or reads a large table when you deploy it; a
later deploy that names no size, such as one with a fixed script, keeps the
job's cores, memory and GPUs, and its description and LLM model:

```bash
hops job deploy telco-churn-features feature_pipeline.py --env python-feature-pipeline --cores 4 --memory 8192
```

`--gpus` asks for GPUs. A Spark job is sized by its `spark.*` settings, not by
these options. From Python:

```python
job = hopsworks.login().get_job_api().get_job("telco-churn-features")
job.config["resourceConfig"]["memory"] = 4096      # MB; "cores" beside it
job.save()
```

To give one run more (a backfill, a retry after an out-of-memory kill) without
changing the job, pass the fields to change for that run only. Everything not
given, and every later run, keeps the job's values:

```python
job.run(resources={"resourceConfig": {"memory": 16384, "gpus": 1}})
```

```bash
hops job run telco-churn-features --resources '{"resourceConfig": {"memory": 16384}}'
```

The names are those of `job.config`: `resourceConfig` and `hopsfsMountConfig`
for Python, ingestion and agent jobs, `spark.executor.memory`,
`spark.executor.instances`, ... for Spark, `workerMemory`, `workerGpus`, ... for
Ray. `execution.resources` shows what a run was given.

To choose the LLM the job's code gets from the project's LLM gateway, set the `llm` key of the config to `{"source": "PROJECT" | "SHARED" | "EXTERNAL", "id": ...}`, a model listed by `project.get_model_serving().get_llm_models()`; leave it out to follow the project default model. `hops job deploy` takes it as `--llm <source>:<id>`.
Inside the job, `project.get_model_serving().get_workload_llm_client()` returns an OpenAI client and the model name.

Pick the environment for the job's role: `python-feature-pipeline` (feature
pipelines), `pandas-training-pipeline` (training). Inference environments (e.g.
`pandas-inference-pipeline`) are deployment-only and cannot run as jobs.

## No Spark statistics jobs from a Python job

A Python job that computes with Polars, Pandas or DuckDB never starts a Spark
job. From the Python client, these start one:

- `fg.insert(...)` on a feature group with statistics enabled: after the
  ingestion the backend runs a statistics job over the feature group.
- `fv.create_training_data(...)`, `create_train_test_split(...)` and
  `create_train_validation_test_split(...)`: writing a materialized training
  dataset is itself a Spark job, whatever its statistics setting.
- `compute_statistics()` on a feature group or training dataset.

Reading training data never does: `get_training_data(version)` of a
materialized dataset reads its files without statistics, and the in-memory
`training_data()`, `train_test_split()` and `train_validation_test_split()`
compute their statistics in the job's own process, which still costs the job
time and memory on every call.

So a Python job turns statistics off on what it writes, uses in-memory
training data, and never calls `compute_statistics()`:

```python
fg = fs.get_or_create_feature_group(
    name="customer_features", version=1, primary_key=["customer_id"],
    online_enabled=False, statistics_config=False,   # no statistics job after insert
)
X_train, X_test, y_train, y_test = fv.train_test_split(
    test_size=0.2, statistics_config=False,          # in memory, no statistics
)
```

A feature group created before with statistics on is turned off once, before
the job inserts: `fg.statistics_config = False; fg.update_statistics_config()`.
Statistics a project needs are computed by a Spark job of their own, scheduled
where it is wanted.

## Arguments

A job's argument string (`--args`, `defaultArgs`) is split on whitespace and
quotes are passed through as characters, so `--description 'run 3'` reaches
the program as `'run`, `3'` and argparse fails. Keep every value free of
spaces (`run3_baseline`), or put free text in the bundle instead.

## Windows and backfill

A scheduled program processes one data window per fire. The scheduler sets
`HOPS_START_TIME` and `HOPS_END_TIME` (ISO-8601 with a trailing `Z`) on every
execution; the window is the previous fire to this one. A scheduled run also
gets `-start_time <fire instant>` (and may get `-end_time`) appended to its
arguments: that is the instant the schedule fired, the end of the window, not
its start. A program that parses its arguments strictly must accept those two
and ignore them, or argparse exits with "unrecognized arguments" before any
code runs: `parser.add_argument("-start_time", dest="_fired_at",
help=argparse.SUPPRESS)` and the same for `-end_time`. Never read the window
from them; and name them rather than switching to `parse_known_args`, so a
mistyped option still fails. Every scheduled program gets a unit test that
calls `main([..., "-start_time", "<fire>"])` with the two variables set and
checks the window comes from the variables. Do not move it with
offsets: current servers refuse a negative `--start-offset-seconds`
("startTimeOffsetSeconds must be non-negative") and no longer honour
`--end-offset-seconds`, although the CLI help still describes both. When the
data a fire needs is not the interval (a month closed on the 1st and scored on
the 4th, a weekly snapshot scored daily), keep the default window and derive
the read window in the program from `HOPS_END_TIME`, for example "the newest
snapshot in the 8 days before the window's end", recorded in `system.yaml`:

```bash
hops job schedule telco-churn-inference "0 0 4 1 * ?"         # server default window
hops job schedule-info telco-churn-inference                  # verify cron, enabled, next fire
hops job schedule-pause telco-churn-inference                 # stop firing; cron and settings kept
hops job schedule-resume telco-churn-inference
```

The **same program** serves history: `hops job backfill` runs it once over a past
interval with the same two variables set, so there is one code path.

```bash
hops job backfill telco-churn-features --start-time 2025-01-01 --end-time 2026-09-01 --wait
```

`--start-time` is not the first run: that is the first time the cron fires after
it, for the interval that ends then (hourly from 09:00 first runs at 10:00, for
09:00 to 10:00). `hops job schedule` prints the next run; with `--catchup` and a start
in the past it starts the first missed window at once and prints the next missed one.

`--catchup` with `--max-catchup-runs` replays fires missed during an outage
instead of skipping them; `--max-active-runs 1` (the default) keeps a slow run
from overlapping the next. Write the program so a replayed or retried window is
an upsert on the sink's primary key and event time, never a duplicate.

In a scheduled or backfill run, `fg.read()` without `start_time` and `end_time` reads only the window from a feature group that has an event time, whether one variable is set or both.
A program that needs the whole feature group, such as a lookup table or the full entity population, calls `fg.read(all_rows=True)` and never clears the variables.
`all_rows=True` together with `start_time` or `end_time` raises.

## Continuous jobs

A 24x7 program consuming a stream is a PySpark Structured Streaming job in
`spark-feature-pipeline`: it reads a Kafka connector or an online-enabled feature
group's topic, applies the model-independent transformations, and writes with
`fg.insert_stream(...)`, checkpointing under `Resources/<slug>/checkpoints/<job>`
so a restart resumes where it stopped.

```python
query = fg.insert_stream(
    features_df,
    query_name="usage_stream",
    output_mode="append",
    await_termination=True,
    checkpoint_dir="Resources/telco-churn/checkpoints/usage-stream",
)
```

```bash
hops job deploy telco-churn-usage-stream usage_stream.py --type pyspark --env spark-feature-pipeline --overwrite
hops job run telco-churn-usage-stream          # never scheduled: an execution that stays up
hops job history telco-churn-usage-stream      # the check is a RUNNING execution
hops job stop telco-churn-usage-stream
```

Hopsworks jobs have no restart policy. Whatever checks the system (`/hops-build verify`,
`/hops status`) looks for a running execution and, when there is none, reports it
and starts it again with `hops job run`; the failure alert covers the time in
between. A continuous job holds a driver and its executors for as long as it
runs, so count it against the system's `budget.operations.streams`.

## Alerts

Every job a system owns gets a failure alert, so a failed run reaches a person
without anyone watching a terminal:

```bash
hops alert receiver list
hops alert receiver create ml-oncall --email oncall@acme.example --slack "#ml-alerts"
hops alert job create telco-churn-features --receiver ml-oncall --status failed --severity critical
hops alert job create telco-churn-train --receiver ml-oncall --status long_running --severity warning
hops alert job list telco-churn-features
```

## Orchestrating Hopsworks Jobs with Airflow

Airflow is the **workflow orchestrator**: it runs a DAG of jobs (tasks) with dependencies between them. Use it when you want to chain Hopsworks jobs together — e.g. derived-feature pipelines that run only after their upstream parents succeed — or trigger a job in response to an event like a file landing in HopsFS. One DAG to monitor beats five separate jobs. For a single pipeline, a plain scheduled job is enough.

A minimal DAG that runs one Hopsworks job (`HopsworksJobSuccessSensor` / `HopsworksHdfsSensor` from `hopsworks.airflow.sensors` add the wait-for-job and file-landed triggers):

```python
from datetime import datetime
from airflow import DAG
from hopsworks.airflow.operators import HopsworksLaunchOperator

# Project-scoped Hopsworks API key. The operators / sensors below pick this up
# via the same env-var fallback that jobs / notebooks / terminal use. Re-key
# the DAG (regenerate from the UI) to rotate.

with DAG(
    dag_id="p_<project>_<id>__feature_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["hopsworks", "p:<project id>"],
) as dag:
    feature_pipeline = HopsworksLaunchOperator(
        task_id="feature_pipeline",
        project_id=<project id>,
        job_name="feature-pipeline",
        args="",
    )
```

---

## Next Steps

- What goes in the script: **hops-features** (feature pipeline), **hops-train** (training), **hops-batch-inference** (scoring).
- Custom libraries for the job: [hops-environments](../hops-environments/SKILL.md) — clone a base env and install requirements.
- Inspect runs: `hops job list`, `hops job info <name>`, `hops job logs <name>`, `hops job history <name>`.
  `hops job logs` downloads `logs-job-<name>-exec-<id>_*` into the working directory unless given `--stdout` (print, no files) or `--dir <dir>`; never download logs into a git work tree such as an ML system's directory (factory logs go to `${HOPSFS_USER_HOME_DIR:-$HOME}/Logs/factory/<slug>/`).
