"""Validate yearly results across methods and summarize timing repetitions."""
import csv
import json
import math
import statistics
from pathlib import Path

results = Path(__file__).resolve().parent / "results"
methods = ["json_inferred", "json_explicit", "parquet"]
reference = None
summary = []
for method in methods:
    runs = [json.loads((results / f"{method}_{i}.json").read_text()) for i in range(1, 4)]
    for run in runs:
        rows = run["rows"]
        if [r["year"] for r in rows] != list(range(2005, 2023)):
            raise RuntimeError(f"Unexpected years: {method}")
        if reference is None:
            reference = rows
        for a, b in zip(reference, rows):
            if a["year"] != b["year"] or not math.isclose(a["avg_stars"], b["avg_stars"], abs_tol=1e-10, rel_tol=1e-10):
                raise RuntimeError(f"Results differ: {method}")
    total = [r["total_s"] for r in runs]
    action = [r["collect_s"] for r in runs]
    row = {
        "method": method,
        "run_1_s": round(total[0], 3),
        "run_2_s": round(total[1], 3),
        "run_3_s": round(total[2], 3),
        "median_total_s": round(statistics.median(total), 3),
        "min_total_s": round(min(total), 3),
        "max_total_s": round(max(total), 3),
        "median_collect_s": round(statistics.median(action), 3),
    }
    summary.append(row)
    print("TIMING_SUMMARY", json.dumps(row))
with (results / "benchmark_summary.csv").open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=list(summary[0]))
    writer.writeheader()
    writer.writerows(summary)
with (results / "avg_stars_by_year.csv").open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=["year", "avg_stars"])
    writer.writeheader()
    writer.writerows(reference)
print("All nine query results agree.")
print("Final explicit-schema sizes:")
for row in json.loads((results / "yelp_sizes.json").read_text()):
    print(row["dataset"], row["rows"], row["json_mib"], row["parquet_mib"], row["reduction_pct"])
