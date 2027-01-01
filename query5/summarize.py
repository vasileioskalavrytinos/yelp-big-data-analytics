"""Validate Q5 numerical results and archive all benchmarks and event logs."""
import csv
import json
import math
import re
import statistics
import sys
import zipfile
from pathlib import Path

root=Path(__file__).resolve().parent
res=root/"results"
METRICS=("density_per_1000","avg_price","avg_weekly_hours","avg_review_stars")

def load(tag):
    return json.loads((res/f"{tag}.json").read_text())

def equal(a,b):
    if isinstance(a,list) and isinstance(b,list):
        return len(a)==len(b) and all(equal(x,y) for x,y in zip(a,b))
    if isinstance(a,dict) and isinstance(b,dict):
        return a.keys()==b.keys() and all(equal(a[k],b[k]) for k in a)
    if isinstance(a,(int,float)) and isinstance(b,(int,float)):
        return math.isclose(a,b,abs_tol=1e-8,rel_tol=1e-9)
    return a==b

def verify_correlations(d):
    rows=d["rows"]
    assert sorted(r["high_rank"] for r in rows)==list(range(1,len(rows)+1))
    assert sorted(r["low_rank"] for r in rows)==list(range(1,len(rows)+1))
    for c in d["correlations"]:
        subset=[r for r in rows if c["cohort"]=="all" or
                (c["cohort"]=="high" and r["high_rank"]<=10) or
                (c["cohort"]=="low" and r["low_rank"]<=10)]
        assert len(subset)==c["n_zip"]
        for m in METRICS:
            pairs=[(r["median_household_income"],r[m]) for r in subset if r[m] is not None]
            assert len(pairs)==c[f"n_{m}"]
            x,y=zip(*pairs) if pairs else ([],[])
            expected=statistics.correlation(x,y) if len(x)>1 and min(x)!=max(x) and min(y)!=max(y) else None
            if not equal(c[f"corr_{m}"],expected):
                raise RuntimeError(f"Correlation mismatch {c['cohort']} {m}: expected {expected}, got {c[f'corr_{m}']}")
    for r in rows:
        assert 1<=r["avg_price"]<=4 if r["avg_price"] is not None else True
        assert 0<r["avg_weekly_hours"]<=168 if r["avg_weekly_hours"] is not None else True

def csv_write(path,rows):
    with path.open("w",newline="",encoding="utf-8") as f:
        writer=csv.DictWriter(f,fieldnames=list(rows[0]))
        writer.writeheader(); writer.writerows(rows)

def summarize():
    ref=load("e1_1")
    assert ref["status"]=="ok"
    verify_correlations(ref)
    summaries=[]
    for c in (1,2,4):
        ts=[]; tasks=[]
        metrics={k:[] for k in ("inputBytes","shuffleReadBytes","shuffleWriteBytes",
                    "memoryBytesSpilled","diskBytesSpilled","executorRunTime","executorCpuTime")}
        for i in range(1,4):
            d=load(f"e{c}_{i}")
            if d["status"]!="ok" or any(not equal(d[k],ref[k]) for k in ("rows","correlations","audit")):
                raise RuntimeError(f"Output mismatch or failure: e{c}_{i}")
            ts.append(d["elapsed_s"])
            stages=[s for s in d["stages"] if s["status"]=="COMPLETE"]
            tasks.append(sum(s["numCompleteTasks"] for s in stages))
            for k in metrics:
                vals=[s.get(k) for s in stages]
                if all(v is not None for v in vals): metrics[k].append(sum(vals))
        row=dict(executors=c,cores_per_executor=4//c,memory_gib_per_executor=8//c,
                 run1_s=ts[0],run2_s=ts[1],run3_s=ts[2],median_s=statistics.median(ts),
                 min_s=min(ts),max_s=max(ts),median_tasks=statistics.median(tasks))
        row.update({f"median_{k}":statistics.median(vals) if vals else None for k,vals in metrics.items()})
        summaries.append(row)
    csv_write(res/"benchmark_summary.csv",summaries)
    csv_write(res/"q5_zip.csv",ref["rows"])
    csv_write(res/"q5_correlations.csv",ref["correlations"])
    csv_write(res/"q5_top10.csv",sorted((r for r in ref["rows"] if r["high_rank"]<=10),key=lambda r:r["high_rank"]))
    csv_write(res/"q5_bottom10.csv",sorted((r for r in ref["rows"] if r["low_rank"]<=10),key=lambda r:r["low_rank"]))
    (res/"q5_audit.json").write_text(json.dumps(ref["audit"],indent=2)+"\n")
    lines=["TIMING_SUMMARY "+json.dumps(row) for row in summaries]+[
        "RESULT_ZIPS "+str(len(ref["rows"])),"CORRELATIONS "+json.dumps(ref["correlations"]),
        "ACS_AUDIT "+json.dumps(ref["audit"]["statuses"]),"All nine results agree; independently validated correlations."]
    (res/"summary.txt").write_text("\n".join(lines)+"\n")
    print("\n".join(lines),flush=True)

def archive(course):
    ids=set()
    for f in res.glob("*_start.json"):
        ids.add(json.loads(f.read_text())["application_id"])
    for f in res.glob("*.log"):
        ids.update(re.findall(r"Connected to Spark cluster with app ID (app-\d+-\d+)",f.read_text(errors="replace")))
    missing=[]
    dst=Path(course)/"query5_results.zip"
    tmp=dst.with_suffix(".zip.tmp")
    with zipfile.ZipFile(tmp,"w",zipfile.ZIP_DEFLATED) as z:
        for p in root.iterdir():
            if p.is_file() and p.suffix in {".py",".sh",".txt"}: z.write(p,"code/"+p.name)
        for p in res.rglob("*"):
            if p.is_file(): z.write(p,"results/"+str(p.relative_to(res)))
        event_root=Path.home()/"spark-events"
        for app in sorted(ids):
            matches=[p for p in event_root.iterdir() if p.name in {app,"eventlog_v2_"+app} or p.name.startswith(app+".")]
            if not matches: missing.append(app)
            for p in matches:
                for f in (p.rglob("*") if p.is_dir() else [p]):
                    if f.is_file(): z.write(f,"event_logs/"+str(f.relative_to(event_root)))
        z.writestr("event_log_manifest.json",json.dumps({"apps":sorted(ids),"missing":missing},indent=2))
    tmp.replace(dst)
    print("RESULTS_ARCHIVE:",dst,flush=True)
    print(f"Event logs: {len(ids)-len(missing)}/{len(ids)} apps, missing: {missing}",flush=True)



if __name__=="__main__":
    try:
        if sys.argv[1]=="final": summarize()
    finally:
        archive(sys.argv[2])
