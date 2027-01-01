"""Summarize full-query benchmarks, select a winner, archive all runs and logs."""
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
BASELINE = [("df","auto"),("sql","auto"),("df","broadcast"),("df","merge"),("df","shuffle_hash")]
EXPECTED_JOIN = {"broadcast":"BroadcastHashJoin", "merge":"SortMergeJoin", "shuffle_hash":"ShuffledHashJoin"}
FIELDS = ["api","strategy","aqe","successful_runs","run1_s","run2_s","run3_s","median_s","min_s","max_s",
          "user_join","anti_join","eligible_for_selection","errors"]

def load(tag):
    p=res/f"{tag}.json"
    if p.exists():
        return json.loads(p.read_text())
    p=res/f"{tag}_start.json"
    d=json.loads(p.read_text()) if p.exists() else {}
    p=res/f"{tag}.exit"
    d.update(status="error",error=f"spark-submit exit {p.read_text().strip() if p.exists() else 'unknown'}; see log")
    return d

def equal_rows(a,b):
    if len(a)!=len(b): return False
    for x,y in zip(a,b):
        if x.keys()!=y.keys(): return False
        for k in x:
            xx,yy=x[k],y[k]
            if isinstance(xx,(int,float)) and isinstance(yy,(int,float)):
                if not math.isclose(xx,yy,rel_tol=1e-10,abs_tol=1e-9): return False
            elif xx!=yy: return False
    return True

def join_types(tag):
    path=res/f"{tag}_plan.txt"
    if not path.exists(): return "", ""
    tree=path.read_text().split("== Initial Plan ==")[0]
    user=set()
    anti=set()
    for line in tree.splitlines():
        # user_id equijoin between review and user; ignore business and full cohort join.
        if "user_id#" not in line: continue
        m=re.search(r"(BroadcastHashJoin|SortMergeJoin|ShuffledHashJoin|BroadcastNestedLoopJoin|CartesianProduct)",line)
        if not m: continue
        if "LeftAnti" in line: anti.add(m.group(1))
        elif "Inner" in line: user.add(m.group(1))
    return ",".join(sorted(user)), ",".join(sorted(anti))

def summarize_group(api,strategy,aqe,reference):
    timings=[]
    errors=[]
    users=set()
    antis=set()
    for i in range(1,4):
        tag=f"{api}_{strategy}_{aqe}_{i}"
        d=load(tag)
        if d.get("status")!="ok":
            timings.append(None)
            errors.append(f"{i}: {d.get('error','failed')[:350]}")
            continue
        t1,t2=join_types(tag)
        users.add(t1)
        antis.add(t2)
        if not equal_rows(reference,d["rows"]):
            timings.append(None)
            errors.append(f"{i}: output mismatch")
        else:
            timings.append(d["elapsed_s"])
    ts=[x for x in timings if x is not None]
    eligible=len(ts)==3 and (strategy not in EXPECTED_JOIN or users=={EXPECTED_JOIN[strategy]})
    row=dict(api=api,strategy=strategy,aqe=aqe,successful_runs=len(ts),
             run1_s=timings[0],run2_s=timings[1],run3_s=timings[2],
             median_s=statistics.median(ts) if ts else None,min_s=min(ts) if ts else None,max_s=max(ts) if ts else None,
             user_join=";".join(sorted(users)),anti_join=";".join(sorted(antis)),
             eligible_for_selection=eligible,errors=" | ".join(errors))
    return row

def reference_rows():
    for i in range(1,4):
        d=load(f"df_auto_on_{i}")
        if d.get("status")=="ok": return d["rows"]
    for i in range(1,4):
        d=load(f"sql_auto_on_{i}")
        if d.get("status")=="ok": return d["rows"]
    raise RuntimeError("No successful unhinted baseline.")

def select_best():
    ref=reference_rows()
    summary=[summarize_group(a,s,"on",ref) for a,s in BASELINE]
    # Check that both APIs succeeded and agree before selecting best.
    candidates=[d for d in summary if d["eligible_for_selection"]]
    if not all(any(d["api"]==api and d["strategy"]=="auto" and d["eligible_for_selection"] for d in summary) for api in ("df","sql")):
        raise RuntimeError("Both unhinted APIs must have three correct runs.")
    best=min(candidates,key=lambda d:d["median_s"])
    (res/"best.json").write_text(json.dumps(best,indent=2)+"\n")
    return best

def csv_write(path,rows,fields):
    with path.open("w",newline="",encoding="utf-8") as f:
        writer=csv.DictWriter(f,fieldnames=fields)
        writer.writeheader(); writer.writerows(rows)

def summarize():
    ref=reference_rows()
    best=json.loads((res/"best.json").read_text())
    summary=[summarize_group(a,s,"on",ref) for a,s in BASELINE]
    summary.append(summarize_group(best["api"],best["strategy"],"off",ref))
    csv_write(res/"benchmark_summary.csv",summary,FIELDS)
    csv_write(res/"q3.csv",ref,list(ref[0]))
    info=[]
    for row in summary:
        print("TIMING_SUMMARY",json.dumps(row),flush=True)
        info.append("TIMING_SUMMARY "+json.dumps(row))
    print("BEST AQE ON:",best["api"],best["strategy"],flush=True)
    print("RESULT_ROWS",len(ref),"TOTAL_REVIEWS",sum(x["review_count"] for x in ref),
          "USERS_WITHOUT_REVIEWS",sum(x["users_without_reviews"] for x in ref),flush=True)
    diag=load("diagnostics_auto_on_1")
    if diag.get("status")=="ok":
        print("DIAGNOSTICS",json.dumps(diag["diagnostics"]),flush=True)
        info.append("DIAGNOSTICS "+json.dumps(diag["diagnostics"]))
    (res/"summary.txt").write_text("\n".join(info)+"\n")
    if diag.get("status")!="ok" or not summary[-1]["eligible_for_selection"]:
        raise RuntimeError("Diagnostics or AQE-off runs not fully successful; inspect archive.")

def archive(course):
    ids=set()
    for f in res.glob("*_start.json"):
        ids.add(json.loads(f.read_text())["application_id"])
    for f in res.glob("*.log"):
        ids.update(re.findall(r"Connected to Spark cluster with app ID (app-\d+-\d+)",f.read_text(errors="replace")))
    missing=[]
    dst=Path(course)/"query3_results.zip"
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
        best=select_best()
        print(best["api"],best["strategy"])
    else:
        try:
            if sys.argv[1]=="final": summarize()
        finally:
            archive(sys.argv[2])
