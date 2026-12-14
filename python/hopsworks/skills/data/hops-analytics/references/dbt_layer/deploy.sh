#!/usr/bin/env bash
# Upload the runner, the dbt projects and system.yaml to Resources/<slug>, then deploy the jobs that
# system.yaml lists: a silver layer's outputs.jobs, a gold layer's jobs of every data mart. Name
# cadences, or a gold layer's marts, to deploy only theirs: bash deploy.sh [hourly|daily|weekly|<mart> ...]
# It sets no schedule: that comes after the backfill.
set -euo pipefail
cd "$(dirname "$0")"
SLUG=$(basename "$PWD")
DEST=/hopsfs/Resources/$SLUG
mkdir -p "$DEST"
for code in dbt marts; do
  [ -d "$code" ] || continue
  # Emptied first, so a model deleted here does not go on running there.
  rm -rf "${DEST:?}/$code"
  cp -r "$code" "$DEST/$code"
  find "$DEST/$code" -depth -type d \( -name target -o -name logs -o -name __pycache__ \) -exec rm -rf {} +
done
cp run_layer.py system.yaml "$DEST/"
python3 - "$@" <<'PY' | while IFS=$'\t' read -r job args what; do
import sys, yaml
spec = yaml.safe_load(open("system.yaml"))
wanted = set(sys.argv[1:])
if spec["layer"].get("kind") == "gold":
    for mart in spec.get("marts") or []:
        for job in mart.get("jobs") or []:
            if not wanted or {mart["slug"], job["cadence"]} & wanted:
                what = f"the {job['cadence']} tables of data mart {mart['slug']}"
                print(job["name"], f"--mart {mart['slug']} --cadence {job['cadence']}", what, sep="\t")
else:
    for job in spec["outputs"]["jobs"]:
        if not wanted or job["cadence"] in wanted:
            what = f"the {job['cadence']} silver tables"
            print(job["name"], f"--cadence {job['cadence']}", what, sep="\t")
PY
  hops job deploy "$job" "Resources/$SLUG/run_layer.py" --env dbt-pipeline \
    --args "$args --code-dir $DEST" --description "$SLUG: builds $what" < /dev/null
done
