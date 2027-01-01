"""Query 1: length category statistics, yearly shares and cache experiments."""
import argparse
import json
import time
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit
from pyspark.sql import SparkSession, functions as F, Window

REVIEW = Path.home() / "yelp_data/parquet_explicit/review"
RESULTS = Path(__file__).resolve().parent / "results"
CATEGORIES = ("short", "medium", "long", "very_long")

def read_rest(sc, resource):
    base = sc.uiWebUrl
    if not base:
        raise RuntimeError("Spark UI disabled")
    port = urlsplit(base).port or 80
    # The driver is running locally. Fall back to its published UI address.
    urls = [f"http://127.0.0.1:{port}", base.rstrip("/")]
    error = None
    for url in dict.fromkeys(urls):
        try:
            with urllib.request.urlopen(f"{url}/api/v1/applications/{sc.applicationId}/{resource}", timeout=5) as r:
                return json.load(r)
        except Exception as exc:
            error = exc
    raise RuntimeError(f"Unable to read Spark UI {resource}: {error}")

def wait_for_executors(sc):
    for _ in range(90):
        executors = read_rest(sc, "executors")
        active = [e for e in executors if e["id"] != "driver" and e.get("isActive", True)]
        if len(active) == 4 and all(e.get("totalCores") == 1 for e in active):
            return active
        time.sleep(1)
    raise RuntimeError(f"Expected 4 active one-core executors, found {active}")

def snapshot(sc):
    # This REST endpoint is backed by the same status store as the Storage tab.
    records = read_rest(sc, "storage/rdd")
    return {"rdds": records, "memory_bytes": sum(r["memoryUsed"] for r in records),
            "disk_bytes": sum(r["diskUsed"] for r in records)}

def save_json(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
    tmp.replace(path)

def category_df(df):
    size = F.length("text")
    category = (F.when(size.isNull(), F.lit(None).cast("string"))
                .when(size < 250, "short")
                .when(size < 750, "medium")
                .when(size < 2000, "long")
                .otherwise("very_long"))
    return df.withColumn("length_category", category)

def dataframe_queries(filtered):
    classified = category_df(filtered)
    a = (classified.groupBy("length_category").agg(
            F.count("*").alias("review_count"),
            F.avg("stars").alias("avg_stars"),
            F.avg("useful").alias("avg_useful"))
         .orderBy(F.desc("avg_useful"), "length_category"))
    groups = classified.groupBy("year", "length_category").agg(F.count("*").alias("review_count"))
    b = (groups.withColumn("year_total", F.sum("review_count").over(Window.partitionBy("year")))
         .withColumn("percentage", 100.0 * F.col("review_count") / F.col("year_total"))
         .select("year", "length_category", "review_count", "year_total", "percentage")
         .orderBy("year", "length_category"))
    return a, b

def sql_queries(spark, filtered):
    filtered.createOrReplaceTempView("filtered_reviews")
    cte = """
        WITH classified AS (
            SELECT year, stars, useful,
                CASE WHEN text IS NULL THEN CAST(NULL AS STRING)
                     WHEN length(text) < 250 THEN 'short'
                     WHEN length(text) < 750 THEN 'medium'
                     WHEN length(text) < 2000 THEN 'long'
                     ELSE 'very_long' END AS length_category
            FROM filtered_reviews
        )
    """
    a = spark.sql(cte + """
        SELECT length_category, COUNT(*) AS review_count, AVG(stars) AS avg_stars,
               AVG(useful) AS avg_useful
        FROM classified GROUP BY length_category
        ORDER BY avg_useful DESC, length_category
    """)
    b = spark.sql(cte + """
        , counts AS (
            SELECT year, length_category, COUNT(*) AS review_count
            FROM classified GROUP BY year, length_category
        ), totals AS (
            SELECT *, SUM(review_count) OVER (PARTITION BY year) AS year_total FROM counts
        )
        SELECT year, length_category, review_count, year_total,
               CAST(100.0 AS DOUBLE) * review_count / year_total AS percentage
        FROM totals ORDER BY year, length_category
    """)
    return a, b

def timed_collect(sc, df, group):
    sc.setJobGroup(group, group)
    start = time.perf_counter()
    rows = [r.asDict() for r in df.collect()]
    elapsed = time.perf_counter() - start
    sc.setLocalProperty("spark.jobGroup.id", None)
    return rows, elapsed

def actual_stage_summary(sc):
    stages = read_rest(sc, "stages")
    return [{k: s.get(k) for k in (
        "stageId", "attemptId", "status", "name", "numTasks", "numCompleteTasks",
        "numFailedTasks", "inputBytes", "shuffleReadBytes", "shuffleWriteBytes",
        "memoryBytesSpilled", "diskBytesSpilled")} for s in stages]

def explain(df, label):
    print("\n=== " + label + " ===", flush=True)
    df.explain(mode="formatted")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("api", choices=["df", "sql", "full"])
    parser.add_argument("cache", choices=["off", "on"])
    parser.add_argument("repeat", type=int)
    args = parser.parse_args()
    RESULTS.mkdir(exist_ok=True)
    tag = f"{args.api}_{args.cache}_{args.repeat}"
    spark = SparkSession.builder.appName(f"Q1-{tag}").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    result = {"api": args.api, "cache": args.cache, "repeat": args.repeat,
              "application_id": sc.applicationId}
    save_json(RESULTS / f"{tag}_start.json", result)
    try:
        result["executors"] = wait_for_executors(sc)
        review = spark.read.parquet(str(REVIEW))
        result["all_parquet_bytes"] = sum(p.stat().st_size for p in REVIEW.rglob("*.parquet"))
        result["selected_year_parquet_bytes"] = sum(
            p.stat().st_size for y in range(2015, 2022)
            for p in (REVIEW / f"year={y}").rglob("*.parquet"))
        if args.api == "full":
            # Qualitative probe only: materialize every column (including text).
            review.cache()
            result["storage_level"] = str(review.storageLevel)
            sc.setJobGroup("full_cache_probe", "Materialize all review columns")
            start = time.perf_counter()
            review.write.format("noop").mode("overwrite").save()
            result["materialize_s"] = time.perf_counter() - start
            result["storage"] = snapshot(sc)
            result["stages"] = actual_stage_summary(sc)
            review.unpersist(blocking=True)
        else:
            if args.api == "sql":
                review.createOrReplaceTempView("reviews")
                filtered = spark.sql("SELECT * FROM reviews WHERE year BETWEEN 2015 AND 2021 AND useful >= 1")
            else:
                filtered = review.filter(F.col("year").between(2015, 2021) & (F.col("useful") >= 1))
            if args.cache == "on":
                # All original columns of the filtered subset (including text);
                # lazy materialization is included in query A's measured time.
                filtered.cache()
                result["storage_level"] = str(filtered.storageLevel)
            a, b = sql_queries(spark, filtered) if args.api == "sql" else dataframe_queries(filtered)
            rows_a, time_a = timed_collect(sc, a, "query_1a")
            rows_b, time_b = timed_collect(sc, b, "query_1b")
            if any(r["length_category"] is None for r in rows_a + rows_b):
                raise ValueError("Null text present; classification requires review")
            result.update(a=rows_a, b=rows_b, a_s=time_a, b_s=time_b, total_s=time_a+time_b)
            result["stages"] = actual_stage_summary(sc)
            if args.cache == "on":
                result["storage"] = snapshot(sc)
                if not result["storage"]["rdds"]:
                    raise RuntimeError("Cache expected, Storage UI returned no cached RDD")
            explain(a, "Q1a final physical plan")
            explain(b, "Q1b final physical plan")
            if args.cache == "on":
                filtered.unpersist(blocking=True)
        result["status"] = "ok"
        save_json(RESULTS / f"{tag}.json", result)
        print("Q1_RESULT", json.dumps(result, ensure_ascii=False), flush=True)
    except Exception as exc:
        result.update(status="error", error=repr(exc))
        save_json(RESULTS / f"{tag}.json", result)
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
