"""Collect stage 0 run outputs, code and exact application event logs, never datasets."""
import json
import re
import sys
import zipfile
from pathlib import Path

course = Path(sys.argv[1])
home = Path.home()
first = home / "stage0_yelp"
last = Path(__file__).resolve().parent
result = json.loads((last / "results/secondary_validation.json").read_text())
ids = [result["application_id"]]
for f in sorted((first / "results").glob("*.json")):
    d = json.loads(f.read_text())
    if isinstance(d, dict) and "application_id" in d:
        ids.append(d["application_id"])
prep = (first / "results/preparation.log").read_text()
m = re.search(r"Connected to Spark cluster with app ID (app-\d+-\d+)", prep)
if not m or len(set(ids)) != 10:
    raise RuntimeError(f"Expected nine benchmark apps + secondary app, found {ids}")
ids.append(m.group(1))
out = course / "stage0_complete_results.zip"
tmp = out.with_suffix(".zip.part")
missing = []
with zipfile.ZipFile(tmp, "w", compression=zipfile.ZIP_DEFLATED) as z:
    for root, name in [(first, "yelp"), (last, "secondary")]:
        for f in root.iterdir():
            if f.is_file() and f.suffix in {".py", ".sh", ".txt", ".md"}:
                z.write(f, f"code/{name}/{f.name}")
        for f in (root / "results").rglob("*"):
            if f.is_file():
                z.write(f, f"results/{name}/{f.relative_to(root/'results')}")
    for app in sorted(set(ids)):
        exact = [p for p in (home / "spark-events").iterdir()
                 if p.name in {app, f"eventlog_v2_{app}"} or p.name.startswith(app + ".")]
        if not exact:
            missing.append(app)
        for p in exact:
            if p.is_file():
                z.write(p, f"event_logs/{p.name}")
            else:
                for f in p.rglob("*"):
                    if f.is_file():
                        z.write(f, f"event_logs/{f.relative_to(home/'spark-events')}")
    z.writestr("event_log_manifest.json", json.dumps({"expected_apps": sorted(set(ids)), "missing_apps": missing}, indent=2))
tmp.replace(out)
print(f"Results archive: {out}")
if missing:
    print("WARNING: Missing event logs:", ", ".join(missing))
else:
    print("All 11 Stage 0 application event logs collected.")
