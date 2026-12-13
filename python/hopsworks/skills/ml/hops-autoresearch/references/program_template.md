# Research program: <slug>

<!--
BUILDER: copy to research/program.md and fill every <...> from system.yaml's requirements.research and the reqs chat.
The agents read this file; only people and loop.py write it.
loop.py rewrites the blocks between autoresearch markers, so write above them, never inside.
-->

## Goal

<What the model predicts, for whom, and the decision it feeds.>
<The result worth shipping, as a value of the primary metric on the holdout.>

## Metrics and why they matter

- **<primary metric>**, to <maximize | minimize>: <why this metric, and not another, matches what the model is used for downstream>.
- **<guardrail metric>**, held at <op> <value> (op is >= or <=): <what breaks downstream when it does not hold, such as a latency budget, a slice that must stay accurate, or a model size that must fit>.

The evaluator (`research/evaluator/evaluate.py`) computes every metric above on the frozen holdout.
train.py computes no score the loop reads.

## Constraints

- Data: train.py reads feature view `<name>` version <n>, training dataset version <n>.
  The holdout, training dataset version <n>, belongs to the evaluator and train.py never reads it.
- Compute: <runtime and environment>, <GPUs>, <iteration timeout> minutes a run.
- Scope: <code | config>: <what may change in train.py>.
- Never: <operations the agents must not use, such as reading the holdout, downloading data from outside the project, changing the label or the feature view, installing packages>.
- Every train.py writes its model to `AUTORESEARCH_OUTPUT`, seeds every random source from `AUTORESEARCH_SEED`, and with `AUTORESEARCH_SMOKE=1` runs one batch through the same code and exits 0.

## Do not retest

Ideas ruled out before the campaign, one per line, with the evidence:

- <idea>: <why it is ruled out>

The loop adds every discarded iteration below, and every failed one whose script a job ran, and refuses an exact repeat without compute.

<!-- autoresearch:do-not-retest -->
<!-- /autoresearch:do-not-retest -->

## Findings

<!-- autoresearch:findings -->
<!-- /autoresearch:findings -->

## Pivots

Human redirections from `loop.py pivot "<text>"`, which the loop records here before its next iteration:

<!-- autoresearch:pivots -->
<!-- /autoresearch:pivots -->
