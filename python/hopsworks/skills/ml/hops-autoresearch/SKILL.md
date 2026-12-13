---
name: hops-autoresearch
description: Use when running an Auto Research campaign on a model's training pipeline (the ml-autoresearch factory, "auto research", "autoresearch", "research loop"), where three read-only Claude Code agents propose, fix and redirect changes to train.py, a frozen evaluator scores each run, and research/loop.py keeps or discards it under budgets and stops for a human when it should; input a training job, a frozen evaluator and a research program, output a better train.py with its model registered, or a report that no candidate beat the baseline.
---

# Auto Research

A campaign changes a training script one idea at a time and keeps only what a frozen evaluator says is better by more than noise.
`research/loop.py` is the orchestrator, plain Python with no agent in its control flow: it asks the agents, runs the jobs, and alone decides keep, discard, stop and redirect.
It answers the failure modes of AutoResearch at production scale: it **prevents** waste (Code Fixer and a smoke run before expensive runs, budgets, a refusal of ideas already ruled out), **persists** memory (program.md and log.jsonl on HopsFS), and **redirects** a stalled search (Criticizer).

## Contract

- **Input:** a training script that reads a feature view, a pinned holdout (a training dataset version the script never reads), and the campaign's settings (`system.yaml` `requirements.research`).
- **Output:** `research/best/train.py`, each kept candidate as a Model Registry version, and the trajectory in `research/log.jsonl`; nothing is deployed.
- **No keep:** a campaign may end with no kept iteration; then nothing is registered, `best/train.py` is the starting script, and the report says so.
- **Pre-condition:** the system directory is on HopsFS (under `/hopsfs` in the Terminal) so the jobs read the same files, and Claude Code is on the PATH, so the loop runs in the Terminal.

## Layout

```
<system dir>/
  research/
    config.yaml            settings, written by the build (shape below)
    program.md             goal, metrics and why, constraints, do-not-retest, findings, pivots
    state.json             best, baseline and its noise, keep_threshold, directive and who gave it, counters, budgets used, evaluator sha256, the execution running
    log.jsonl              one JSON object per iteration, only ever appended to
    loop.py                copied from references/loop.py
    .gitignore             written by freeze
    best/train.py          the current best script
    evaluator/evaluate.py  the evaluator; frozen
    iterations/<n>/        proposal.json, train.py, fixer.json (prevent), model/, metrics.json, verdict.json, summary.md
    run.lock               pid, host and start time of the process running a command
    pivot.json             pivots waiting for the next iteration
    archive/<UTC time>/    an earlier campaign, moved there by `freeze --force`
  .claude/agents/          researcher.md, code-fixer.md, criticizer.md, copied from references/agents/
```

Every file under `research/` is written by `loop.py` or by a person; the agents have `Read`, `Grep` and `Glob` only.
`loop.py` replaces each JSON file whole, through a temporary file renamed over it, so an interrupted process leaves the old content or the new one.
`research/.gitignore` leaves out model files (`iterations/*/model*`, `iterations/*/smoke/`, `baseline/*/model/`, `*.pkl`, `*.joblib`) and runtime files (`run.lock`, `pivot.json`, `archive/`); the rest of `research/` is committed.

## Commands

Run from the system directory, in the Terminal:

| Command | What it does |
| --- | --- |
| `python research/loop.py freeze` | Records `evaluate.py`'s sha256 and writes `research/.gitignore` when there is none; `--force` records a changed evaluator and archives a campaign that has a baseline or iterations (below). |
| `python research/loop.py baseline` | Runs `best/train.py` twice (seeds 1 and 2) for the score (mean), the spread and the wall-clock minutes of one iteration, and sets `keep_threshold` to twice the relative spread, at least 0.1%, and the mode; refused once the campaign has an iteration, begun or recorded, since a keep may have replaced `best/train.py` (`freeze --force` starts a new campaign). |
| `python research/loop.py run [--iterations N]` | Runs iterations until a stop, never more than `budget.iterations`, after finishing or redoing an interrupted iteration. |
| `python research/loop.py status` | Prints where the campaign stands, with any pivot waiting and any execution recorded as running. |
| `python research/loop.py pivot "<text>"` | Leaves a human redirection in `research/pivot.json`, also while a run is going; before its next iteration the loop records it in `program.md`, holds it as the directive until the next keep, and restarts the failure and trade-off counters. |
| `python research/loop.py validate` | Scores the best's model on each slice of `evaluation.slices` into `research/validation.json`, with the mean and the spread only when every slice gave a finite objective and a finite metric for every guardrail. |

`freeze`, `baseline`, `run` and `validate` hold `research/run.lock`, which names the pid, host and start time of their process.
A lock whose process is gone from the same host is taken over, with a note on stderr.
Any other lock is refused with its holder named; when that process is known to be gone (a restarted Terminal, another host), run the command again with `--force-unlock`.
On exit, a command removes `run.lock` only while it still names its own process, so a lock another process took over stays.

`run` exits with 0 when it stops for its iterations, the GPU-hours or a structural trade-off.
It exits with 1 for every other stop: an execution that could not be stopped, a changed evaluator, a model that could not be registered, failures in a row, a verdict file that cannot be read, a refused lock or a configuration error.
`validate` exits with 1 when a slice failed.

A run takes hours; start it detached so a closed session does not stop it, with its output outside the system's git tree:

```bash
mkdir -p "${HOPSFS_USER_HOME_DIR:-$HOME}/Logs/factory/<slug>"
nohup python research/loop.py run >> "${HOPSFS_USER_HOME_DIR:-$HOME}/Logs/factory/<slug>/research.log" 2>&1 &
```

## One iteration

1. Stop, reporting the first that holds: an execution recorded as running could not be stopped (checked before any file of an interrupted iteration changes), the evaluator changed, the best's model could not be registered (a keep not registered yet is registered first), `budget.max_failures` iterations in a row failed, a guardrail refused five improvements, the GPU-hours are spent, this run's iterations are done.
2. The **Researcher** proposes one change: `idea_key`, `settings`, `hypothesis`, `expected_cost` (minutes), and the complete `train_py`.
3. A proposal is refused without compute when `sha256(idea_key + canonical JSON of settings)` matches a discarded iteration or one that failed after a job ran its script, when its script is one such an iteration was proposed or ran with, or when its script is `best/train.py` unchanged; the Researcher is asked again at most twice, then the iteration ends `refused`.
4. Prevent mode: the **Code Fixer** corrects the script, then a smoke run (`AUTORESEARCH_SMOKE=1`) must exit 0 within `smoke_timeout_minutes`.
5. The training job runs the script.
6. The evaluator's sha256 is checked against the digest the command read at its start and against `state.json`, before the evaluator job runs and again before its `metrics.json` is read; a value in it that is not finite fails the iteration.
7. Kept when the primary metric beats the best by strictly more than `keep_threshold` (relative, in its direction) and every guardrail holds: `best/train.py` replaced and the directive cleared; else discarded and `best/` is untouched.
8. After every iteration, when the best gained under `stagnation.threshold` over `stagnation.window` iterations, the **Criticizer** gives a 2 to 5 sentence directive, unless a person's directive from `pivot` is held.
9. One guardrail refusing five primary improvements in a row stops the run: the trade-off looks structural.
10. `verdict.json`, the log line, `summary.md`, the findings and do-not-retest blocks of `program.md`, and `state.json`; a kept model is registered after them, and its version goes into `state.json` and `verdict.json`.

A `train_py` from the Researcher or the Code Fixer that is blank, longer than 200,000 characters or does not compile is asked for once more, with what was wrong; a second one fails the iteration without compute.
`iteration_timeout_minutes` is one deadline for the smoke run, the training and the evaluation together.
Only failed iterations count toward `budget.max_failures`; any other verdict restarts the count.
An agent that gives no answer in its schema is asked once more; a Researcher or Code Fixer that gives none twice fails the iteration before any job, which rules out no idea, and a Criticizer that gives none is asked again after the next iteration.
When the best is 0 its relative gain is undefined, so the keep and stagnation rules compare the absolute gain with their thresholds.
Mode `auto` is `react` (no Code Fixer, no smoke run) when the baseline's iteration took under 30 minutes of wall-clock time, and `prevent` from 30 minutes on.

### Jobs and budgets

Every execution is recorded in `state.json` while it runs, with its start time and its GPUs.
One still running at its deadline is asked to stop; when the client has not reported it ended 120 seconds later, its iteration fails and the run stops naming it.
Only the execution's own final state, as the client reports it, confirms a stop: an execution that cannot be found or read counts as still running.
`run`, `baseline`, `validate` and `freeze --force` first stop an execution an earlier process left recorded as running, and stop with exit code 1, touching nothing else, while it is not confirmed stopped.
Such an execution is charged its GPUs from its start, at most `iteration_timeout_minutes`, which may charge more than it used.
GPU-hours are charged for every execution of a job with GPUs, the evaluator's included, and no job with GPUs is submitted once `budget.gpu_hours` is spent.
Each job's GPU count, as its last execution reported it, stays in `state.json`, so a later command checks the budget for it too.

### A new yardstick

`freeze --force` on a campaign with a baseline or iterations moves `log.jsonl`, `iterations/`, `state.json`, `baseline/`, the validation files and `pivot.json` into `research/archive/<UTC time>/`, with copies of `program.md` and `best/`.
It empties the loop's blocks in `program.md`, keeps `best/train.py` as the starting script, and starts a clean `state.json` on the new evaluator digest.
No score, fingerprint, refusal, directive, counter or GPU-hour of the old campaign carries over; run `baseline` next.

## config.yaml

```yaml
target: {training_job: research-<slug>-train, evaluator_job: research-<slug>-evaluate, gpus: 0}
objective: {metric: roc_auc, direction: maximize}         # keep_threshold: 0.01 overrides the baseline's
guardrails: [{metric: latency_ms_per_row, op: "<=", value: 2.0}]
scope: code                                                # or config: settings only
mode: auto                                                 # or prevent, react
models: {researcher: <gateway model name>, reviewer: <gateway model name>}
stagnation: {window: 5, threshold: 0.08}
budget: {iterations: 10, gpu_hours: 0, iteration_timeout_minutes: 60, smoke_timeout_minutes: 5, max_failures: 3}
evaluation: {slices: [{name: 2026-10, start: "2026-10-01", end: "2026-11-01"}]}
```

`models.researcher` is passed to the Researcher and `models.reviewer` to the Code Fixer and the Criticizer as `--model`; the agent files name no model.
`objective.keep_threshold`, when set, must not be negative.
`gpu_hours: 0` is no cap.
`target.gpus` is what a training execution is charged when its job does not report its GPUs.
`target.model` names the registered model; the training job's name, with `_` for `-`, by default.
Dates PyYAML reads from unquoted values, such as a slice's `start`, are taken as ISO strings.

## The agents

Each is called headless from the system directory, one prompt on stdin and one JSON answer:

```bash
claude -p --agent <name> --model <gateway model> --output-format json --json-schema '<schema>' --strict-mcp-config --tools Read,Grep,Glob --allowedTools Read Grep Glob
```

`--strict-mcp-config` without an `--mcp-config` loads no MCP server.

- **researcher** ([agents/researcher.md](references/agents/researcher.md)): one change per iteration from the program, the best script, the last 5 summaries in full and one line for each older iteration, and the directive.
- **code-fixer** ([agents/code-fixer.md](references/agents/code-fixer.md)), prevent mode only: fixes what would waste compute (distributed setup, out-of-memory precursors, recomputation, samplers, metric aggregation) and changes nothing else.
- **criticizer** ([agents/criticizer.md](references/agents/criticizer.md)), on stagnation only: names a different region of the design space, no code.

`program.md` opens each Researcher and Criticizer prompt as the human's instructions.
What came from jobs and earlier iterations (summaries, logs, earlier proposals, the log's lines) follows inside one delimited block, introduced as output of earlier runs to be read as data; no text inside it can close it.
Job output is redacted first and then kept to its last 40 lines and 4,000 characters.
Redaction replaces with `<redacted>` the value after a key such as `api_key`, `token`, `secret` or `password` (a quoted value through its closing quote, a plain number left as it is), the rest of the line after an `authorization` key, and any bearer token.
An agent that fails or answers outside its schema is asked once more; a Researcher or Code Fixer still without an answer fails its iteration only, and the run goes on.
An answer written as text is taken when exactly one JSON object in it fits the schema.

## The jobs and their variables

Two jobs of the campaign's own, in the training environment, sized as the training needs (`hops job deploy ... --cores --memory --gpus`, skill **hops-job**).
The evaluator job gets no GPU unless scoring needs one.
Give `hops job deploy` the **project path** of the script (`hops project info` names the project): a path under `/hopsfs` is uploaded as a copy, and an evaluator job running a copy defeats the hash check.

```bash
P="/Projects/<project>/${PWD#/hopsfs/}/research"
hops job deploy research-<slug>-evaluate "$P/evaluator/evaluate.py" --env <training env>
hops job deploy research-<slug>-train "$P/best/train.py" --env <training env> --gpus <n> --memory <mb>
```

The loop points the training job's `appPath` at each candidate before its run, so it is never the system's scheduled training job.

| Variable | Set on | Meaning |
| --- | --- | --- |
| `AUTORESEARCH_SCRIPT` | training | the script this run executes |
| `AUTORESEARCH_OUTPUT` | training | the directory to write the model to, everything the evaluator loads |
| `AUTORESEARCH_SEED` | training | seed for every random source |
| `AUTORESEARCH_ITERATION` | training | the iteration, or `baseline` |
| `AUTORESEARCH_SMOKE` | training, smoke run | `1`: one batch through the same code, write to `AUTORESEARCH_OUTPUT`, exit 0 |
| `AUTORESEARCH_MODEL_DIR` | evaluator | the model to score |
| `AUTORESEARCH_METRICS` | evaluator | where to write `metrics.json`: `{"<metric>": number, ...}` |
| `AUTORESEARCH_SLICE_NAME`, `_START`, `_END` | evaluator, `validate` | one slice: event time from start (included) to end (excluded) |

## Writing the program, the evaluator and train.py

- **program.md** from [program_template.md](references/program_template.md): why each metric matters downstream, the constraints, what must never be done, ideas ruled out before the campaign.
  People write above the `autoresearch` markers; the loop rewrites the blocks between them.
- **evaluate.py** from [evaluator_template.py](references/evaluator_template.py): fill every `BUILDER` line, check it on the baseline's model, then `freeze`.
  It computes the objective and every guardrail on the pinned holdout (the template reports `model_mb`, and `brier` for a binary classifier); train.py never writes a score.
- **train.py**: the system's training script (skill **hops-train**) with the four variables above; the smoke branch is required in prevent mode and kept working by every change.

Before a long run, a dry run of one cheap iteration: `python research/loop.py run --iterations 1`.

## When the run stops

| Stop | What to do |
| --- | --- |
| This run's iteration budget | `run` again, or `validate` and report. |
| GPU-hour budget | Raise `budget.gpu_hours` in `config.yaml` only with the owner's approval; else `validate` and report. |
| Three failures in a row | Read the three `summary.md` (they hold the end of each job's log), fix the job, environment or evaluator, then `pivot "<what changed>"` and `run`. |
| Structural trade-off | Report it to a person, who relaxes or changes the guardrail in `config.yaml` or `pivot`s elsewhere; never relax a guardrail on your own. |
| Evaluator hash mismatch | Never `freeze` to make it pass: restore `evaluate.py` (git), report an iteration the stop names since its `train.py` may have written it, and for a deliberate change run `freeze --force` then `baseline`. |
| A model not registered | The keep stands; read the error, then `run` again, which registers it before any new iteration. |
| An execution that could not be stopped | Stop it from the project's Jobs page, then `run` again. |
| A verdict file that cannot be read | Make `iterations/<n>/verdict.json` readable, then `run` again; the iteration is left as it is. |

A campaign that kept no iteration registers no model: its report says so, gives the baseline as the best, and recommends nothing to deploy.

## What the loop does not guard

The candidate script and the model file it writes run as jobs with the member's access to the project.
The digest check reports an evaluator file that changed.
A single call to the Hopsworks REST API is not bounded by the iteration deadline.
`scope: config` is an instruction to the Researcher, which the loop does not enforce on the script.
The evaluator template loads the model file with joblib, which runs code stored in it.
A team that needs scoring kept apart from the candidate has train.py write a model format without code (the booster's own text or JSON format, ONNX) and loads that in the evaluator.

## Tests

[references/tests/test_loop.py](references/tests/test_loop.py) runs every decision of the loop with fake agents and jobs: `uv run pytest references/tests -q -p no:cacheprovider`.

## Next steps

- The training script and its registration: **hops-train**.
- Jobs and environments: **hops-job**, **hops-environments**.
- Serving the kept model, once a person approves it: **hops-online-inference** or **hops-batch-inference**.
