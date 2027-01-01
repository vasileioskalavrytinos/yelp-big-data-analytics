"""Validate Q6 nearest-neighbor results and archive all benchmarks and event logs."""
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
    return json.loads((res/f"{tag}.json").read_text())

def equal(a,b):
    if isinstance(a,list) and isinstance(b,list):
        return len(a)==len(b) and all(equal(x,y) for x,y in zip(a,b))
    if isinstance(a,dict) and isinstance(b,dict):
        return a.keys()==b.keys() and all(equal(a[k],b[k]) for k in a)
    if isinstance(a,(int,float)) and isinstance(b,(int,float)):
        return math.isclose(a,b,abs_tol=1e-6,rel_tol=1e-7)
    return a==b

def csv_write(path,rows):
    with path.open("w",newline="",encoding="utf-8") as f:
        writer=csv.DictWriter(f,fieldnames=list(rows[0]))
        writer.writeheader(); writer.writerows(rows)

WORDS={"pizza","sushi","coffee","vegan","museum"}

def verify_rows(rows, mode, coverage=None):
    expected = {(kind, word): n for kind,n in (("word",10),("category",5))
                for word in WORDS} if mode=="full" else {("word","pizza"):10}
    groups = {}
    for r in rows:
        key = (r["kind"],r["word"])
        assert key in expected, r
        assert math.isfinite(r["similarity"]) and -1.00001<=r["similarity"]<=1.00001, r
        if key[0]=="word":
            assert r["neighbor"]!=r["word"] and r["business_count"] is None, r
        else:
            assert isinstance(r["business_count"],int) and r["business_count"]>0, r
            assert coverage[r["neighbor"]]["known_tokens"]>0
            assert coverage[r["neighbor"]]["business_count"]==r["business_count"]
        groups.setdefault(key,[]).append(r)
    assert groups.keys()==expected.keys()
    for key,rs in groups.items():
        assert len(rs)==expected[key], (key,len(rs))
        assert len({r["neighbor"] for r in rs})==len(rs), key
        assert [r["rank"] for r in rs]==list(range(1,len(rs)+1)),key
        assert [(r["similarity"],r["neighbor"]) for r in rs]==sorted(
            ((r["similarity"],r["neighbor"]) for r in rs),reverse=True),key

def summarize():
    ref=load("full_1")
    assert ref["status"]=="ok"
    coverage={r["category"]:r for r in ref["coverage"]}
    assert len(coverage)==len(ref["coverage"]) and len(coverage)>5
    assert all(r["business_count"]>0 for r in coverage.values())
    covered=[r for r in coverage.values() if r["known_tokens"] is not None]
    missing=[r for r in coverage.values() if r["known_tokens"] is None]
    assert all(r["known_tokens"]>0 and r["dimension"]==100 for r in covered)
    assert all(r["dimension"] is None for r in missing)
    verify_rows(ref["rows"],"full",coverage)
    pizza=[r for r in ref["rows"] if r["kind"]=="word" and r["word"]=="pizza"]
    summaries=[]
    for mode in ("full","nearest","order"):
        ts=[]; tasks=[]
        metrics={k:[] for k in ("inputBytes","shuffleReadBytes","shuffleWriteBytes",
                    "memoryBytesSpilled","diskBytesSpilled","executorRunTime","executorCpuTime")}
        for i in range(1,4):
            tag=f"{mode}_{i}"
            d=load(tag)
            assert d["status"]=="ok",tag
            assert sorted(e["totalCores"] for e in d["executors"])==[1,1,1,1],tag
            verify_rows(d["rows"],mode,coverage)
            if mode=="full":
                assert equal(d["coverage"],ref["coverage"]),tag
                expected=ref["rows"]
            else:
                expected=pizza
            if not equal(d["rows"],expected):
                raise RuntimeError(f"Result mismatch (similarity tolerance 1e-6): {tag}")
            ts.append(d["elapsed_s"])
            stages=[s for s in d["stages"] if s["status"]=="COMPLETE"]
            tasks.append(sum(s["numCompleteTasks"] for s in stages))
            for k in metrics:
                vals=[s.get(k) for s in stages]
                if all(v is not None for v in vals): metrics[k].append(sum(vals))
        row=dict(mode=mode,run1_s=ts[0],run2_s=ts[1],run3_s=ts[2],
                 median_s=statistics.median(ts),min_s=min(ts),max_s=max(ts),
                 median_tasks=statistics.median(tasks))
        row.update({f"median_{k}":statistics.median(vals) if vals else None for k,vals in metrics.items()})
        summaries.append(row)
    csv_write(res/"benchmark_summary.csv",summaries)
    csv_write(res/"q6_words.csv",[r for r in ref["rows"] if r["kind"]=="word"])
    csv_write(res/"q6_categories.csv",[r for r in ref["rows"] if r["kind"]=="category"])
    csv_write(res/"q6_category_coverage.csv",ref["coverage"])
    audit=dict(total_categories=len(coverage),categories_with_vector=len(covered),
               categories_without_vector=len(missing),missing_categories=missing)
    (res/"q6_audit.json").write_text(json.dumps(audit,ensure_ascii=False,indent=2)+"\n")
    lines=["TIMING_SUMMARY "+json.dumps(row) for row in summaries]+[
        "CATEGORY_COVERAGE "+json.dumps(audit,ensure_ascii=False),
        "All nine runs agree; 50 word rows and 25 category rows; pizza comparison matches."]
    (res/"summary.txt").write_text("\n".join(lines)+"\n")
    print("\n".join(lines),flush=True)

def archive(course):
    ids=set()
    for f in res.glob("*_start.json"):
        ids.add(json.loads(f.read_text())["application_id"])
    for f in res.glob("*.log"):
        ids.update(re.findall(r"Connected to Spark cluster with app ID (app-\d+-\d+)",f.read_text(errors="replace")))
    missing=[]
    dst=Path(course)/"query6_results.zip"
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
