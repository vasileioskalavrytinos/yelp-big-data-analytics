"""Validate Q4 results and select fastest exact implementation; archive all evidence."""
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

def load(tag):
    p=res/f"{tag}.json"
    if p.exists(): return json.loads(p.read_text())
    p=res/f"{tag}.exit"
    return dict(status="error",error=f"spark-submit exit {p.read_text().strip() if p.exists() else 'unknown'}; see log")

def equal_rows(a,b):
    if len(a)!=len(b): return False
    for x,y in zip(a,b):
        if x.keys()!=y.keys(): return False
        for k in x:
            xx,yy=x[k],y[k]
            if isinstance(xx,(int,float)) and isinstance(yy,(int,float)):
                if not math.isclose(xx,yy,rel_tol=1e-8,abs_tol=1e-9): return False
            elif xx!=yy: return False
    return True

def reference():
    for method in ("window","nearest"):
        for i in range(1,4):
            d=load(f"{method}_c2_{i}")
            if d.get("status")=="ok": return d
    raise RuntimeError("No successful baseline.")

def group(method,cores,ref):
    ts=[]; errors=[]; counts=[]
    metrics={k:[] for k in ("inputBytes","shuffleReadBytes","shuffleWriteBytes",
        "memoryBytesSpilled","diskBytesSpilled","shuffleWriteRecords","executorRunTime","executorCpuTime")}
    for i in range(1,4):
        d=load(f"{method}_c{cores}_{i}")
        if d.get("status")!="ok":
            ts.append(None); errors.append(f"{i}: {d.get('error','failed')[:350]}"); continue
        if not equal_rows(ref["rows"],d["rows"]) or ref["audit"]!=d["audit"]:
            ts.append(None); errors.append(f"{i}: output mismatch"); continue
        ts.append(d["elapsed_s"])
        complete=[s for s in d["stages"] if s["status"]=="COMPLETE"]
        counts.append(sum(s["numCompleteTasks"] for s in complete))
        for k in metrics:
            values=[s.get(k) for s in complete]
            if all(v is not None for v in values): metrics[k].append(sum(values))
    times=[x for x in ts if x is not None]
    row=dict(method=method,cores_per_executor=cores,total_cores=2*cores,successful_runs=len(times),
             run1_s=ts[0],run2_s=ts[1],run3_s=ts[2],
             median_s=statistics.median(times) if times else None,
             min_s=min(times) if times else None,max_s=max(times) if times else None,
             median_tasks=statistics.median(counts) if counts else None,
             errors=" | ".join(errors))
    row.update({f"median_{k}":statistics.median(v) if v else None for k,v in metrics.items()})
    return row

def select():
    ref=reference()
    summaries=[group(m,2,ref) for m in ("window","nearest")]
    if not all(x["successful_runs"]==3 for x in summaries):
        raise RuntimeError(f"Both exact methods must have three agreeing runs: {summaries}")
    best=min(summaries,key=lambda d:d["median_s"])
    (res/"best.json").write_text(json.dumps(best,indent=2)+"\n")
    return best["method"]

def csv_write(path,rows):
    with path.open("w",newline="",encoding="utf-8") as f:
        writer=csv.DictWriter(f,fieldnames=list(rows[0]))
        writer.writeheader(); writer.writerows(rows)

def summarize():
    ref=reference()
    best=json.loads((res/"best.json").read_text())["method"]
    summaries=[group(m,2,ref) for m in ("window","nearest")]+[group(best,c,ref) for c in (1,4)]
    csv_write(res/"benchmark_summary.csv",summaries)
    postal=[{k:v for k,v in x.items() if k not in ("is_total","pearson","min_neighbors","max_neighbors")}
            for x in ref["rows"] if x["is_total"]==0]
    csv_write(res/"q4.csv",postal)
    total=next(x for x in ref["rows"] if x["is_total"]==1)
    n=ref["audit"]["restaurants"]
    diag=dict(restaurants=n,postal_groups=len(postal),pearson=total["pearson"],
              total_ordered_pairs=n*n,nonself_ordered_pairs=n*(n-1),
              nearest_candidates=6*n,retained_neighbors=5*n,best_method=best)
    (res/"q4_diagnostics.json").write_text(json.dumps(diag,indent=2)+"\n")
    lines=["TIMING_SUMMARY "+json.dumps(row) for row in summaries]+["Q4_DIAGNOSTICS "+json.dumps(diag)]
    (res/"summary.txt").write_text("\n".join(lines)+"\n")
    print("\n".join(lines),flush=True)
    if not all(row["successful_runs"]==3 for row in summaries):
        raise RuntimeError("Incomplete comparison/scaling. Inspect archive.")

def archive(course):
    ids=set()
    for f in res.glob("*_start.json"):
        ids.add(json.loads(f.read_text())["application_id"])
    for f in res.glob("*.log"):
        ids.update(re.findall(r"Connected to Spark cluster with app ID (app-\d+-\d+)",f.read_text(errors="replace")))
    missing=[]
    dst=Path(course)/"query4_results.zip"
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
    if sys.argv[1]=="select":
        print(select())
    else:
        try:
            if sys.argv[1]=="final": summarize()
        finally:
            archive(sys.argv[2])
