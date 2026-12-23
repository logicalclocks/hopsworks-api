#!/bin/bash
# Run the user classes of transformations_locustfile.py one after the other, since users
# of one process share its core, and collect their results in one table.
#
# Usage: run_transformations.sh [seconds per class] [user class]...
set -euo pipefail
cd "$(dirname "$0")"

duration=${1:-30}
classes=("${@:2}")
if [ ${#classes[@]} -eq 0 ]; then
    classes=(Untransformed CustomPython CustomPandas CustomArrow
        BuiltinScaling BuiltinEncoding BuiltinBinning BuiltinImputation)
    for length in 1 3 5; do
        classes+=("Chain${length}Python" "Chain${length}Pandas" "Chain${length}Arrow")
    done
fi

mkdir -p results
for class in "${classes[@]}"; do
    echo "Running $class for ${duration}s"
    locust -f transformations_locustfile.py "$class" --headless -u 1 -r 1 \
        -t "$duration" -s 5 --csv "results/$class" --only-summary > "results/$class.log" 2>&1 ||
        { echo "$class failed, see results/$class.log" >&2; exit 1; }
done

python - "${classes[@]}" <<'PY'
import csv
import sys

rows = []
for name in sys.argv[1:]:
    with open(f"results/{name}_stats.csv") as f:
        measured = [row for row in csv.DictReader(f) if row["Name"] != "Aggregated"]
    # A class that never got to its requests, such as one that failed to start, measured nothing.
    if len(measured) < 2 or any(int(row["Request Count"]) == 0 for row in measured):
        sys.exit(f"{name} did not measure both requests, see results/{name}.log")
    rows += measured
columns = {
    "Feature view": "Name",
    "Request": "Type",
    "Requests": "Request Count",
    "Failures": "Failure Count",
    "Average ms": "Average Response Time",
    "Min ms": "Min Response Time",
    "p50 ms": "50%",
    "p99 ms": "99%",
}
with open("results/transformations.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(columns)
    for row in rows:
        values = [row[column] for column in columns.values()]
        writer.writerow(values)
        row["shown"] = [
            f"{float(v):.2f}" if key.endswith("ms") else v
            for key, v in zip(columns, values)
        ]
table = [list(columns)] + [row["shown"] for row in rows]
widths = [max(len(line[i]) for line in table) for i in range(len(columns))]
for line in table:
    print("  ".join(cell.ljust(width) for cell, width in zip(line, widths)))
if any(int(row["Failure Count"]) for row in rows):
    sys.exit("Some requests failed, see the logs in results/")
PY
