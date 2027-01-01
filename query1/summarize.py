"""Verify matching results, calculate median/range, archive evidence and event logs."""
import csv
import json
import math
import re
import statistics
import sys
import zipfile
from pathlib import Path

root = Path(__file__).resolve().parent
res = root / "results"
course = Path(sys.argv[1])

def close(x, y):
    if isinstance(x, (int, float)) and isinstance(y, (int, float)):
        return math.isclose(x, y, rel_tol=1e-10, abs_tol=1e-9)
    return x == y

def equal_rows(a, b):
    return len(a) == len(b) and all(
        x.keys() == y.keys() and all(close(x[k], y[k]) for k in x)
        for x, y in zip(a, b))

def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

def summarize():
    summary = []
    reference = None
    for api in ("df", "sql"):
        for cache in ("off", "on"):
            runs = [json.loads((res / f"{api}_{cache}_{i}.json").read_text()) for i in range(1, 4)]
            for r in runs:
                if r.get("status") != "ok":
                    raise RuntimeError(f"Run failed: {r['application_id']}")
                if reference is None:
                    reference = r
                for part in ("a", "b"):
                    if not equal_rows(reference[part], r[part]):
                        raise RuntimeError(f"Different results in {r['application_id']}, part {part}")
            row = {"api": api, "cache": cache}
            for field in ("a_s", "b_s", "total_s"):
                values = [r[field] for r in runs]
                for i, t in enumerate(values, 1):
                    row[f"{field}_run{i}"] = round(t, 3)
                for key, func in [("median", statistics.median), ("min", min), ("max", max)]:
                    row[f"{field}_{key}"] = round(func(values), 3)
            if cache == "on":
                for k in ("memory_bytes", "disk_bytes"):
                    row[k + "_median"] = statistics.median(r["storage"][k] for r in runs)
            else:
                row.update(memory_bytes_median=0, disk_bytes_median=0)
            summary.append(row)
            print("TIMING_SUMMARY", json.dumps(row))
    write_csv(res / "benchmark_summary.csv", summary)
    write_csv(res / "q1a.csv", reference["a"])
    write_csv(res / "q1b.csv", reference["b"])
    assert sum(r["review_count"] for r in reference["a"]) == sum(r["review_count"] for r in reference["b"])
    for y in range(2015, 2022):
        subset = [r for r in reference["b"] if r["year"] == y]
        assert math.isclose(sum(r["percentage"] for r in subset), 100.0, abs_tol=1e-8)
    print("All 12 benchmark results agree; yearly percentages sum to 100.")
    print("FULL_CACHE", (res / "full_on_1.json").read_text() if (res / "full_on_1.json").exists() else "See full_on_1.log (probe failed or timed out).")

def archive():
    ids = set()
    for f in res.glob("*_start.json"):
        ids.add(json.loads(f.read_text())["application_id"])
    # Capture an app ID even if the driver died before the start receipt.
    for f in res.glob("*.log"):
        ids.update(re.findall(r"Connected to Spark cluster with app ID (app-\d+-\d+)", f.read_text(errors="replace")))
    missing = []
    dst = course / "query1_results.zip"
    tmp = dst.with_suffix(".zip.tmp")
    with zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as z:
        for p in root.iterdir():
            if p.is_file() and p.suffix in {".py", ".sh", ".txt"}:
                z.write(p, "code/" + p.name)
        for p in res.rglob("*"):
            if p.is_file():
                z.write(p, "results/" + str(p.relative_to(res)))
        event_root = Path.home() / "spark-events"
        for app in sorted(ids):
            matches = [p for p in event_root.iterdir() if p.name in {app, "eventlog_v2_" + app} or p.name.startswith(app + ".")]
            if not matches:
                missing.append(app)
            for p in matches:
                for f in (p.rglob("*") if p.is_dir() else [p]):
                    if f.is_file():
                        z.write(f, "event_logs/" + str(f.relative_to(event_root)))
        z.writestr("event_log_manifest.json", json.dumps({"apps": sorted(ids), "missing": missing}, indent=2))
    tmp.replace(dst)
    print(f"RESULTS_ARCHIVE: {dst}")
    print(f"Event logs: {len(ids)-len(missing)}/{len(ids)} apps, missing: {missing}")

if __name__ == "__main__":
    try:
        summarize()
    finally:
        archive()
