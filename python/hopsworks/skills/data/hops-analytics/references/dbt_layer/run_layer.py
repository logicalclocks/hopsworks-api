"""An analytics layer's job: build one cadence's silver tables, or a gold data mart's, with dbt on Trino.

    python run_layer.py --cadence hourly|daily|weekly [--mart MART] [--code-dir DIR]

One program for every job of a silver layer, and with --mart for every job of a gold layer's
data marts. system.yaml names the cadence's tables and their order (silver: outputs.jobs; a
mart: its jobs), their sources, keys, columns and descriptions (outputs.tables; the mart's
tables), the tables of rejected rows (outputs.rejects; the mart's tables of kind quarantine) and
the settings. The SQL is in dbt/models/silver, or a mart's in marts/<mart>/models/gold: one
ephemeral model per table, one per table of rejected rows, and for silver with deletes:
propagate <table>_deletes, the keys to remove: the table's primary key, its event time if it
has one, and every partition column, which the delete matches on; a run stops before writing
anything when a model does not return a column it needs. A run:

1. takes the window from HOPS_START_TIME and HOPS_END_TIME and reads from the job's lookback
   before it (late_data.lookback, or the job's own `lookback`); without the variables it reads
   the whole history;
2. compares each source's schema with the one recorded at design (silver's schema_changes);
3. runs `dbt build` over the window: the data tests, schema.yml's and those in tests/, gate
   everything below, unless a mart's on_check_failure is warn; a dbt error always stops the run;
4. writes the rejected rows; a silver run then stops when a table's rejected share is over
   quality.max_reject_pct, before any silver table is written;
5. upserts each table on its key (and event time), creating its feature group on first use.

Running a window again reads the same rows and upserts the same rows.
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml


# Rows held as Python objects at a time while a result is read; the rest is compact Arrow.
BATCH = 100_000
INTERVALS = {
    "hourly": timedelta(hours=1),
    "daily": timedelta(days=1),
    "weekly": timedelta(days=7),
}
# Hopsworks refuses a longer description of a feature group or a feature.
DESCRIPTION_LIMIT = 256
REJECTS_FEATURES = [
    ("reject_key", "string", "The source row's key, or a hash of a row without one"),
    ("reject_reason", "string", "The first validation rule the row failed"),
    ("record", "string", "The row as it was checked, a JSON object of strings"),
    ("arrival_ts", "timestamp", "When the row arrived in its source (UTC)"),
]


def log(message: str) -> None:
    print(f"[{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ}] {message}", flush=True)


def parse_time(text: str) -> datetime:
    """An ISO 8601 time as naive UTC."""
    when = datetime.fromisoformat(text.strip().replace("Z", "+00:00"))
    if when.tzinfo:
        when = when.astimezone(timezone.utc).replace(tzinfo=None)
    return when


def fmt(when: datetime) -> str:
    return when.strftime("%Y-%m-%d %H:%M:%S")


def lookback_for(spec: dict, cadence: str, job: dict | None = None) -> timedelta:
    """A job's own `lookback`, else late_data.lookback: `interval`, 0, or a number of m, h, d or w; one value, or one per cadence.

    A gold mart's job with neither re-reads one interval, as a silver layer does by default.
    """
    default = "interval" if (spec.get("layer") or {}).get("kind") == "gold" else "0"
    value = (job or {}).get("lookback")
    if value is None:
        value = (spec.get("late_data") or {}).get("lookback", default)
    if isinstance(value, dict):
        value = value.get(cadence, "0")
    text = str(value or "0").strip()
    if text == "interval":
        return INTERVALS[cadence]
    if text == "0":
        return timedelta(0)
    match = re.fullmatch(r"(\d+)\s*([mhdw])", text)
    if not match:
        raise SystemExit(
            f"late_data.lookback {text!r}: use interval, 0, or a number of m, h, d or w"
        )
    unit = {"m": "minutes", "h": "hours", "d": "days", "w": "weeks"}[match.group(2)]
    return timedelta(**{unit: int(match.group(1))})


def read_window(env, lookback: timedelta):
    """The scheduled window and the one to read, which starts `lookback` earlier; None twice for the whole history."""
    start, end = env.get("HOPS_START_TIME"), env.get("HOPS_END_TIME")
    if not start or not end:
        return None, None
    window = (parse_time(start), parse_time(end))
    return window, (window[0] - lookback, window[1])


def cadence_job(holder: dict, cadence: str) -> dict:
    """The job of a cadence in silver's outputs or a mart, which lists its tables in the order to write them."""
    jobs = {j["cadence"]: j for j in holder.get("jobs") or []}
    if cadence not in jobs:
        raise SystemExit(f"no {cadence} job in system.yaml, which has {sorted(jobs)}")
    return jobs[cadence]


def cadence_tables(holder: dict, cadence: str) -> list[dict]:
    """The tables a cadence's job writes, in the order its job lists them."""
    tables = {t["name"]: t for t in holder["tables"]}
    return [tables[name] for name in cadence_job(holder, cadence)["tables"]]


def schema_diff(recorded: dict, actual: dict) -> tuple[list[str], list[str]]:
    """What breaks the models (columns removed or retyped) and what does not (columns added)."""
    broken = [f"column {c} removed" for c in recorded if c not in actual]
    broken += [
        f"column {c} changed from {kind} to {actual[c]}"
        for c, kind in recorded.items()
        if c in actual and actual[c].lower() != str(kind).lower()
    ]
    return broken, [
        f"column {c} added ({k})" for c, k in actual.items() if c not in recorded
    ]


def over_limit(counts: dict[str, tuple[int, int]], max_pct: float) -> list[str]:
    """The tables whose rejected share of (written, rejected) rows is over max_pct."""
    found = []
    for table, (written, rejected) in counts.items():
        pct = 100.0 * rejected / (written + rejected) if written + rejected else 0.0
        if pct > max_pct:
            found.append(
                f"{table}: {rejected} of {written + rejected} rows rejected ({pct:.2f}% > {max_pct:g}%)"
            )
    return found


def offline_type(kind: str) -> str:
    return {"integer": "int", "varchar": "string", "text": "string"}.get(kind, kind)


def coerce(df, columns: list[tuple[str, str]]):
    """The driver's Python values as the types the feature group declares, columns in its order."""
    import pandas as pd
    import pyarrow as pa

    out = {}
    for name, declared in columns:
        kind, values = offline_type(declared), df[name]
        if kind in ("tinyint", "smallint", "int", "bigint"):
            size = {"tinyint": "Int8", "smallint": "Int16", "int": "Int32"}
            out[name] = pd.array(values, dtype=size.get(kind, "Int64"))
        elif kind == "boolean":
            out[name] = pd.array(values, dtype="boolean")
        elif kind == "timestamp":
            out[name] = pd.to_datetime(values).astype("datetime64[us]")
        elif kind in ("float", "double"):
            out[name] = values.astype("float32" if kind == "float" else "float64")
        elif kind.startswith("decimal"):
            arrow = pa.decimal128(*map(int, re.findall(r"\d+", kind)))
            out[name] = pd.array(
                pa.array(values.tolist(), type=arrow), dtype=pd.ArrowDtype(arrow)
            )
        elif kind == "string":
            text = [None if v is None else str(v) for v in values]
            out[name] = pd.array(
                pa.array(text, type=pa.string()), dtype=pd.ArrowDtype(pa.string())
            )
        else:  # date, arrays and structs: as the driver returns them
            out[name] = values.astype("object").where(values.notna(), None)
    return pd.DataFrame(out, columns=[name for name, _ in columns])


def fetch(cur, sql: str, columns: list[tuple[str, str]], model: str):
    """A model's rows as a typed DataFrame, converted a batch at a time to keep the job small.

    A model that does not return one of `columns` stops the run before any of its rows are read.
    """
    import pandas as pd

    cur.execute(sql)
    names = [c[0] for c in cur.description]
    if missing := [n for n, _ in columns if n not in names]:
        raise SystemExit(f"model {model} does not return {', '.join(missing)}. Nothing written.")
    parts = []
    while rows := cur.fetchmany(BATCH):
        # Inferring types here would turn a bigint column holding a null into floats, which round past 2**53.
        frame = pd.DataFrame(rows, columns=names, dtype="object")
        parts.append(coerce(frame, columns))
    if not parts:
        return coerce(pd.DataFrame(columns=names, dtype="object"), columns)
    return parts[0] if len(parts) == 1 else pd.concat(parts, ignore_index=True)


def dbt_args(
    command: str,
    project: Path,
    target: Path,
    window: tuple[str, str] | None,
    select: str,
) -> list[str]:
    """dbt's command line for the models of `select` over the window, or over everything without one."""
    args = [command, "--project-dir", str(project), "--profiles-dir", str(project)]
    args += ["--target-path", str(target), "--log-path", str(target / "logs")]
    args += ["--select", *select.split()]
    if window:
        given = {"start_time": window[0], "end_time": window[1]}
        args += ["--vars", yaml.safe_dump(given, default_flow_style=True).strip()]
    return args


def only_data_tests_failed(done) -> bool:
    """Whether a dbt invocation that did not succeed ran to its end and found nothing but failed data tests.

    An exception, a node that could not run (`error`) and a failed unit test are not data test failures.
    A test dbt skipped is one whose model reads a model with a failed test, so it does not count against the run.
    """
    results = getattr(done.result, "results", None)
    if done.exception is not None or not results:
        return False
    held, failed = {"pass", "warn", "success", "no-op"}, False
    for result in results:
        status = result.status
        status = str(getattr(status, "value", status))
        if status in held:
            continue
        kind = getattr(getattr(result, "node", None), "resource_type", None)
        if str(getattr(kind, "value", kind)) != "test":
            return False
        if status not in ("fail", "skipped"):
            return False
        failed = failed or status == "fail"
    return failed


def compiled(project: Path, target: Path) -> Path:
    """Where dbt writes the compiled SQL of the layer's models, models/silver or a mart's models/gold."""
    name = yaml.safe_load((project / "dbt_project.yml").read_text(encoding="utf-8"))
    folder = "gold" if (project / "models" / "gold").is_dir() else "silver"
    return target / "compiled" / name["name"] / "models" / folder


def read_sql(path: Path) -> str:
    """A compiled model without its last semicolon, which Trino's driver refuses."""
    return path.read_text(encoding="utf-8").strip().rstrip(";")


def fit(text: str) -> str:
    """Text cut to the longest description Hopsworks takes, ending in an ellipsis when cut."""
    return text if len(text) <= DESCRIPTION_LIMIT else text[: DESCRIPTION_LIMIT - 1] + "…"


def describe(table: dict) -> str:
    """A table's description, with as many of its metrics' formulas as fit, as a gold table's carries; the mart's README has them all."""
    text = table.get("description") or ""
    added = []
    for m in table.get("metrics") or []:
        if not (m.get("name") and m.get("formula")):
            continue
        metric = f"{m['name']} = {m['formula']}" + (f" ({m['unit']})" if m.get("unit") else "")
        candidate = f"{text} Metrics: {'; '.join([*added, metric])}."
        if len(candidate) <= DESCRIPTION_LIMIT:
            added.append(metric)
    return f"{text} Metrics: {'; '.join(added)}." if added else fit(text)


def run_dir(slug: str) -> Path:
    """Where this run keeps dbt's artifacts: the Jobs UI reads an execution's graph from there."""
    job = os.environ.get("HOPSWORKS_JOB_NAME")
    execution = os.environ.get("HOPSWORKS_JOB_EXECUTION_ID")
    if job and execution and Path("/hopsfs").is_dir():
        return Path("/hopsfs/Resources/dbt_runs") / job / execution
    home = Path(os.environ.get("HOPSFS_USER_HOME_DIR") or Path.home())
    return (
        home
        / "Logs"
        / "factory"
        / slug
        / f"dbt-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    )


class Layer:
    """One run: the spec, the connections, and what the execution graph shows of the writes."""

    def __init__(self, code: Path, cadence: str, mart: str | None = None):
        self.code, self.cadence, self.mart = code, cadence, mart
        self.spec = yaml.safe_load((code / "system.yaml").read_text(encoding="utf-8"))
        self.slug = self.spec["layer"]["slug"]
        if mart is None:
            holder = self.spec["outputs"]
            self.dbt_dir = code / "dbt"
            rejects = holder.get("rejects") or []
            self.on_check_failure = "fail"
        else:
            marts = {m["slug"]: m for m in self.spec.get("marts") or []}
            if mart not in marts:
                raise SystemExit(f"no data mart {mart!r} in system.yaml, which has {sorted(marts)}")
            holder = marts[mart]
            self.dbt_dir = code / "marts" / mart
            rejects = [t for t in holder["tables"] if t.get("kind") == "quarantine"]
            requirements = holder.get("requirements") or {}
            self.on_check_failure = requirements.get("on_check_failure") or "fail"
        job = cadence_job(holder, cadence)
        self.title = job.get("name") or f"{self.slug} {cadence}"
        self.tables = [
            t for t in cadence_tables(holder, cadence) if t.get("kind") != "quarantine"
        ]
        names = {t["name"] for t in self.tables}
        self.rejects = {r["table"]: r for r in rejects if r.get("table") in names}
        self.sources = {s["name"]: s for s in self.spec["sources"]}
        self.used = sorted({s for t in self.tables for s in t["sources"]})
        self.window, self.read = read_window(
            os.environ, lookback_for(self.spec, cadence, job)
        )
        self.nodes: list[dict] = []

    def connect(self) -> None:
        import hopsworks

        project = hopsworks.login()
        self.fs = project.get_feature_store()
        self.schema = f"{project.name.lower()}_featurestore"
        trino = project.get_trino_api()
        self.conn = trino.connect(catalog="delta", schema=self.schema)
        self.cur = self.conn.cursor()
        user, password = trino.get_basic_auth()
        os.environ.update(
            DBT_TRINO_HOST=trino.get_host(),
            DBT_TRINO_PORT=str(trino.get_port()),
            DBT_TRINO_USER=user,
            DBT_TRINO_PASSWORD=password,
            DBT_TRINO_SCHEMA=self.schema,
            # Private on purpose: profiles.yml needs the certificate as a file.
            DBT_TRINO_CA=str(trino._get_ca_chain_path(True)),
        )

    def rows(self, sql: str) -> list:
        self.cur.execute(sql)
        return self.cur.fetchall()

    def check_sources(self) -> None:
        """Stop on a source schema the models were not written for, and log what the window holds."""
        evolve = self.spec.get("schema_changes") == "evolve"
        apply = f"/hops-gold {self.slug} {self.mart}" if self.mart else f"/hops-silver {self.slug} apply"
        for name in self.used:
            src = self.sources[name]
            table = f"{name}_{src.get('version', 1)}"
            # A source whose schema the design did not record is not checked.
            if src.get("schema"):
                actual = dict(
                    self.rows(
                        "select column_name, data_type from information_schema.columns "
                        f"where table_schema = '{self.schema}' and table_name = '{table}'"
                    )
                )
                broken, added = schema_diff(src["schema"], actual)
                if broken or (added and not evolve):
                    raise SystemExit(
                        f"the schema of {name} changed ({'; '.join(broken + added)}): run {apply}"
                    )
                if added:
                    log(f"{name}: {'; '.join(added)}, not read until the models use it")
            where = ""
            if self.read and src.get("arrival_column"):
                arrival = src["arrival_column"]
                where = (
                    f" where {arrival} >= timestamp '{fmt(self.read[0])}'"
                    f" and {arrival} < timestamp '{fmt(self.read[1])}'"
                )
            read = self.rows(f"select count(*) from {table}{where}")[0][0]
            log(f"read {name}: {read} rows")

    def feature_group(self, table: dict, description: str, features: list[tuple]):
        from hsfs.feature import Feature

        return self.fs.get_or_create_feature_group(
            name=table["name"],
            version=table.get("version", 1),
            description=description,
            primary_key=table["primary_key"],
            # Set only with history: full, where a key has one row per event_time.
            event_time=table.get("event_time") or None,
            partition_key=table.get("partition_key") or [],
            online_enabled=False,
            time_travel_format="DELTA",
            statistics_config=False,
            features=[
                Feature(n, type=offline_type(t), description=fit(d or ""))
                for n, t, d in features
            ],
            parents=[
                self.fs.get_feature_group(s, version=self.sources[s].get("version", 1))
                for s in table["sources"]
            ],
        )

    def write(
        self, table: dict, description: str, features: list[tuple], df, deletes=None
    ) -> None:
        """Upsert `df` and remove the keys in `deletes`, creating the feature group even when both are empty."""
        started = time.time()
        fg = self.feature_group(table, description, features)
        if fg.id is None and not len(df):
            fg.save()
        if len(df):
            fg.insert(df, write_options={"wait_for_job": True})
        if deletes is not None and len(deletes):
            fg.remove_rows(deletes, storage="offline")
        took = time.time() - started
        removed = len(deletes) if deletes is not None else 0
        log(f"{table['name']}: {len(df)} written, {removed} removed ({took:.1f}s)")
        self.nodes.append(
            {
                "id": f"external.hopsworks.{table['name']}_{table.get('version', 1)}",
                "label": f"feature group {table['name']} v{table.get('version', 1)}",
                "status": "success",
                "execution_time": took,
                "depends_on": [f"model.{self.project_name}.{table['name']}"],
                "detail": {"rows_affected": len(df) + removed},
            }
        )

    def run(self) -> None:
        from dbt.cli.main import dbtRunner

        if self.window:
            log(
                f"{self.title}: window [{fmt(self.window[0])}, {fmt(self.window[1])}) UTC, read from {fmt(self.read[0])}"
            )
        else:
            log(f"{self.title}: no window, the whole history")
        self.connect()
        scratch = Path(tempfile.mkdtemp(prefix="layer-"))
        target = run_dir(self.slug)
        target.mkdir(parents=True, exist_ok=True)
        project = scratch / "dbt"
        shutil.copytree(
            self.dbt_dir,
            project,
            ignore=shutil.ignore_patterns("target", "logs", "dashboards", "*.duckdb"),
        )
        models = compiled(project, target)
        self.project_name = models.parents[1].name
        try:
            self.check_sources()
            read = (fmt(self.read[0]), fmt(self.read[1])) if self.read else None
            dbt, select = dbtRunner(), f"tag:{self.cadence}"
            # compile writes the SQL of ephemeral models; build runs their data tests.
            for command in ("compile", "build"):
                done = dbt.invoke(dbt_args(command, project, target, read, select))
                if done.success:
                    continue
                warn = command == "build" and self.on_check_failure == "warn"
                if warn and only_data_tests_failed(done):
                    log("dbt data tests failed; on_check_failure is warn, so writing anyway")
                    continue
                raise SystemExit(f"dbt {command} failed, nothing written")
            self.land(models)
        finally:
            self.graph(target)
            self.conn.close()
            shutil.rmtree(scratch, ignore_errors=True)

    def land(self, models: Path) -> None:
        written, rejected, deleted = {}, {}, {}
        propagate = self.spec.get("deletes") == "propagate"
        if propagate:
            missing = [
                f"{t['name']} needs model {t['name']}_deletes"
                for t in self.tables
                if not (models / f"{t['name']}_deletes.sql").is_file()
            ]
            if missing:
                raise SystemExit(
                    "deletes is propagate, and dbt compiled no model of the keys to remove, "
                    f"tagged {self.cadence}: {'; '.join(missing)}. Nothing written."
                )
        for table in self.tables:
            name, started = table["name"], time.time()
            columns = [(c["name"], c["type"]) for c in table["columns"]]
            written[name] = fetch(
                self.cur, read_sql(models / f"{name}.sql"), columns, name
            )
            if name in self.rejects:
                model = self.rejects[name]["name"]
                kinds = [(n, t) for n, t, _ in REJECTS_FEATURES]
                rejected[name] = fetch(
                    self.cur, read_sql(models / f"{model}.sql"), kinds, model
                )
            if propagate:
                # The feature group's offline delete merges on all of these.
                keys = {
                    *table["primary_key"],
                    table.get("event_time"),
                    *(table.get("partition_key") or []),
                }
                deleted[name] = fetch(
                    self.cur,
                    read_sql(models / f"{name}_deletes.sql"),
                    [c for c in columns if c[0] in keys],
                    f"{name}_deletes",
                )
            log(
                f"{name}: {len(written[name])} rows, {len(rejected.get(name, []))} rejected ({time.time() - started:.1f}s)"
            )
        for name, df in rejected.items():
            if len(df):
                log(f"{name}: rejected for {df['reject_reason'].value_counts().to_dict()}")
            self.write(
                {"primary_key": ["reject_key", "reject_reason"], **self.rejects[name]},
                f"Rows a check of {name} refused, with the check.",
                REJECTS_FEATURES,
                df,
            )
        if self.mart is None:
            limit = float((self.spec.get("quality") or {}).get("max_reject_pct", 5))
            counts = {n: (len(written[n]), len(df)) for n, df in rejected.items()}
            if failed := over_limit(counts, limit):
                raise SystemExit(
                    f"too many rejected rows, no silver written: {'; '.join(failed)}"
                )
        for table in self.tables:
            features = [(c["name"], c["type"], c["description"]) for c in table["columns"]]
            name = table["name"]
            self.write(
                table, describe(table), features, written[name], deleted.get(name)
            )

    def graph(self, target: Path) -> None:
        """The execution graph the Jobs UI shows, on failure too; a run never fails for want of it."""
        try:
            import dbt_run_graph  # in the dbt-pipeline environment

            dbt_run_graph.write_execution_graph(
                target, external_nodes=self.nodes, title=self.title
            )
        except Exception as e:
            log(f"no execution graph: {e}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--cadence", required=True, choices=list(INTERVALS))
    parser.add_argument("--mart", help="the gold data mart to build; a silver layer has none")
    parser.add_argument(
        "--code-dir",
        type=Path,
        default=Path(__file__).resolve().parent,
        help="the directory holding system.yaml with dbt/ or marts/",
    )
    # A scheduled run appends the time it fired; its window is in HOPS_START_TIME and HOPS_END_TIME.
    parser.add_argument("-start_time", help=argparse.SUPPRESS)
    parser.add_argument("-end_time", help=argparse.SUPPRESS)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    layer = Layer(args.code_dir, args.cadence, args.mart)
    layer.run()
    log(f"{layer.title}: done")


if __name__ == "__main__":
    sys.exit(main())
