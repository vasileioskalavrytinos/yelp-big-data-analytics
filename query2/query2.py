"""Query 2: top three categories by mean review stars in each eligible state."""
import argparse
import json
import time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, Window
from common import wait_for_executors, save_json, actual_stage_summary

BASE = Path.home() / "yelp_data/parquet_explicit"
RESULTS = Path(__file__).resolve().parent / "results"

def dataframe_query(business, review):
    eligible = (business.groupBy("state").count()
                .filter(F.col("count") >= 1000)
                .select("state"))
    business_categories = (
        business.join(eligible, "state", "inner")
        .select("business_id", "state",
                F.explode(F.array_distinct(F.transform(
                    F.split("categories", ", "), lambda s: F.trim(s)
                ))).alias("category"))
        .filter(F.col("category") != "")
    )
    joined = review.select("business_id", "stars").join(business_categories, "business_id")
    grouped = (
        joined.groupBy("state", "category")
        .agg(F.count("*").alias("review_count"),
             F.avg("stars").alias("avg_stars"),
             (100.0 * F.avg(F.when(F.col("stars") == 5, 1.0).otherwise(0.0))).alias("pct_5_stars"))
        .filter(F.col("review_count") >= 500)
    )
    ranking = Window.partitionBy("state").orderBy(
        F.desc("avg_stars"), F.desc("review_count"), F.asc("category"))
    return (grouped.withColumn("rank", F.row_number().over(ranking))
            .filter(F.col("rank") <= 3)
            .select("state", "category", "review_count", "avg_stars", "pct_5_stars", "rank")
            .orderBy("state", "rank"))

def sql_query(spark, business, review):
    business.createOrReplaceTempView("business")
    review.createOrReplaceTempView("reviews")
    return spark.sql("""
        WITH eligible AS (
            SELECT state FROM business
            GROUP BY state HAVING COUNT(*) >= 1000
        ), business_categories AS (
            SELECT b.business_id, b.state,
                   explode(array_distinct(transform(split(b.categories, ', '), s -> trim(s)))) AS category
            FROM business b INNER JOIN eligible e ON b.state = e.state
        ), grouped AS (
            SELECT b.state, b.category, COUNT(*) AS review_count,
                   AVG(r.stars) AS avg_stars,
                   CAST(100.0 AS DOUBLE) * AVG(CASE WHEN r.stars = 5 THEN CAST(1.0 AS DOUBLE)
                                                  ELSE CAST(0.0 AS DOUBLE) END) AS pct_5_stars
            FROM reviews r INNER JOIN business_categories b ON r.business_id = b.business_id
            WHERE b.category <> ''
            GROUP BY b.state, b.category
            HAVING COUNT(*) >= 500
        )
        SELECT state, category, review_count, avg_stars, pct_5_stars, rank
        FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY state ORDER BY avg_stars DESC, review_count DESC, category ASC
            ) AS rank
            FROM grouped
        ) ranked
        WHERE rank <= 3
        ORDER BY state, rank
    """)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("api", choices=["df", "sql"])
    parser.add_argument("repeat", type=int)
    args = parser.parse_args()
    RESULTS.mkdir(exist_ok=True)
    tag = f"{args.api}_{args.repeat}"
    spark = SparkSession.builder.appName(f"Q2-{tag}").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    result = {"api": args.api, "repeat": args.repeat, "application_id": sc.applicationId}
    save_json(RESULTS / f"{tag}_start.json", result)
    try:
        result["executors"] = wait_for_executors(sc)
        business = spark.read.parquet(str(BASE / "business"))
        review = spark.read.parquet(str(BASE / "review"))
        query = dataframe_query(business, review) if args.api == "df" else sql_query(spark, business, review)
        # No cache, no prior explain or action on the query before the measurement.
        sc.setJobGroup("query_2", "Top categories per state")
        t0 = time.perf_counter()
        collected = query.collect()
        elapsed = time.perf_counter() - t0
        sc.setLocalProperty("spark.jobGroup.id", None)
        rows = [r.asDict() for r in collected]
        if not rows or any(r["review_count"] < 500 or not 1 <= r["rank"] <= 3 for r in rows):
            raise RuntimeError("Unexpected empty or invalid result")
        result.update(status="ok", elapsed_s=elapsed, rows=rows,
                      stages=actual_stage_summary(sc))
        print("\n=== Q2 PHYSICAL PLAN ===", flush=True)
        query.explain(mode="formatted")
        print("\n=== Q2 RESULT ===", flush=True)
        query_plan = query._jdf.queryExecution().executedPlan().toString()
        (RESULTS / f"{tag}_plan.txt").write_text(query_plan + "\n")
        save_json(RESULTS / f"{tag}.json", result)
        print(f"Q2 {tag}: {elapsed:.3f}s, {len(rows)} rows", flush=True)
    except Exception as exc:
        result.update(status="error", error=repr(exc))
        save_json(RESULTS / f"{tag}.json", result)
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
