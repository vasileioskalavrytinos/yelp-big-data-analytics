"""Compare the same yearly AVG query on each input format, one fresh app per run."""
import argparse
import json
import time
from pathlib import Path

from pyspark.sql import SparkSession
from prepare_yelp import OUT, RESULTS, REVIEW_SCHEMA, source, with_year

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("method", choices=["json_inferred", "json_explicit", "parquet"])
    parser.add_argument("repeat", type=int)
    args = parser.parse_args()
    spark = SparkSession.builder.appName(
        f"Stage0-AvgStars-{args.method}-{args.repeat}"
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    sc.setJobGroup("avg_by_year", "Read input and compute average review stars per year")
    try:
        t0 = time.perf_counter()
        if args.method == "json_inferred":
            df = with_year(spark.read.option("mode", "FAILFAST").json(str(source("review"))))
        elif args.method == "json_explicit":
            df = with_year(spark.read.schema(REVIEW_SCHEMA).option("mode", "FAILFAST").json(str(source("review"))))
        else:
            df = spark.read.parquet(str(OUT / "review"))
        df.createOrReplaceTempView("reviews")
        query = spark.sql("""
            SELECT year, AVG(stars) AS avg_stars
            FROM reviews
            GROUP BY year
            ORDER BY year
        """)
        t1 = time.perf_counter()
        rows = query.collect()
        t2 = time.perf_counter()
        tracker = sc.statusTracker()
        stages = {}
        for job_id in sorted(tracker.getJobIdsForGroup("avg_by_year")):
            job = tracker.getJobInfo(job_id)
            if job is None:
                continue
            for stage_id in job.stageIds:
                stage = tracker.getStageInfo(stage_id)
                if stage is not None:
                    stages[str(stage_id)] = {"name": stage.name, "num_tasks": stage.numTasks}
        result = {
            "method": args.method, "repeat": args.repeat,
            "application_id": sc.applicationId,
            "read_and_plan_s": t1 - t0,
            "collect_s": t2 - t1,
            "total_s": t2 - t0,
            "stage_tasks": stages,
            "rows": [r.asDict() for r in rows],
        }
        RESULTS.mkdir(exist_ok=True)
        (RESULTS / f"{args.method}_{args.repeat}.json").write_text(json.dumps(result, indent=2) + "\n")
        print("BENCHMARK_RESULT", json.dumps(result), flush=True)
        print("\nAVG BY YEAR - PHYSICAL PLAN")
        query.explain(mode="formatted")
        # A separate, untimed plan illustrates partition pruning and filter pushdown.
        print("\nFILTERED EXAMPLE - PHYSICAL PLAN (year=2020, useful>=1)")
        spark.sql("""
            SELECT AVG(stars) AS avg_stars FROM reviews
            WHERE year = 2020 AND useful >= 1
        """).explain(mode="formatted")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
