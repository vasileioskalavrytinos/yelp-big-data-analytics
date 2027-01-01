"""Compare all outputs, compute timing statistics, package source and event logs."""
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

def close(x,y):
    if isinstance(x,(int,float)) and isinstance(y,(int,float)):
        return math.isclose(x,y,rel_tol=1e-10,abs_tol=1e-9)
    return x==y

def equal_rows(a,b):
    return len(a)==len(b) and all(x.keys()==y.keys() and all(close(x[k],y[k]) for k in x) for x,y in zip(a,b))

def csv_write(name, rows):
    with (res/name).open("w",newline="",encoding="utf-8") as f:
        writer=csv.DictWriter(f,fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

def summarize():
    summary=[]
    reference=None
    for api in ("df","sql"):
        runs=[json.loads((res/f"{api}_{i}.json").read_text()) for i in range(1,4)]
        for r in runs:
            if r.get("status")!="ok":
                raise RuntimeError(f"Run failed: {r['application_id']}")
            if reference is None:
                reference=r["rows"]
            if not equal_rows(reference,r["rows"]):
                raise RuntimeError(f"Result mismatch: {r['application_id']}")
        t=[r["elapsed_s"] for r in runs]
        row={"api":api,"run1_s":round(t[0],3),"run2_s":round(t[1],3),"run3_s":round(t[2],3),
             "median_s":round(statistics.median(t),3),"min_s":round(min(t),3),"max_s":round(max(t),3)}
        summary.append(row)
        print("TIMING_SUMMARY",json.dumps(row))
    csv_write("benchmark_summary.csv",summary)
    csv_write("q2.csv",reference)
    print("All six results agree.")
    print("RESULT_ROWS",len(reference),"STATES",len({r["state"] for r in reference}))

def archive():
    ids=set()
    for f in res.glob("*_start.json"):
        ids.add(json.loads(f.read_text())["application_id"])
    for f in res.glob("*.log"):
        ids.update(re.findall(r"Connected to Spark cluster with app ID (app-\d+-\d+)",f.read_text(errors="replace")))
    missing=[]
    dst=course/"query2_results.zip"
    tmp=dst.with_suffix(".zip.tmp")
    with zipfile.ZipFile(tmp,"w",zipfile.ZIP_DEFLATED) as z:
        for p in root.iterdir():
            if p.is_file() and p.suffix in {".py",".sh",".txt"}:
                z.write(p,"code/"+p.name)
        for p in res.rglob("*"):
            if p.is_file():
                z.write(p,"results/"+str(p.relative_to(res)))
        event_root=Path.home()/"spark-events"
        for app in sorted(ids):
            matches=[p for p in event_root.iterdir() if p.name in {app,"eventlog_v2_"+app} or p.name.startswith(app+".")]
            if not matches:
                missing.append(app)
            for p in matches:
                for f in (p.rglob("*") if p.is_dir() else [p]):
                    if f.is_file():
                        z.write(f,"event_logs/"+str(f.relative_to(event_root)))
        z.writestr("event_log_manifest.json",json.dumps({"apps":sorted(ids),"missing":missing},indent=2))
    tmp.replace(dst)
    print("RESULTS_ARCHIVE:",dst)
    print(f"Event logs: {len(ids)-len(missing)}/{len(ids)} apps, missing: {missing}")

if __name__=="__main__":
    try:
        summarize()
    finally:
        archive()
