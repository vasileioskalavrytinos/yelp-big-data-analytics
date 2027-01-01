"""Q3: cohorts by signup year, join hints and AQE experiments."""
import argparse
import time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from common import wait_for_executors, save_json, actual_stage_summary

BASE = Path.home() / "yelp_data/parquet_explicit"
RESULTS = Path(__file__).resolve().parent / "results"
HINTS = {"broadcast": "BROADCAST", "merge": "MERGE",
         "shuffle_hash": "SHUFFLE_HASH", "replicate_nl": "SHUFFLE_REPLICATE_NL"}
# The anomalous two adjacent 20 tokens denote 2020, not two separate years.
ELITE_PATTERN = r"(?<![0-9])20\s*,\s*20(?![0-9])"

def inputs(spark):
    u = spark.read.parquet(str(BASE / "user")).select("user_id", "yelping_since", "elite")
    r = spark.read.parquet(str(BASE / "review")).select("user_id", "business_id", "stars", "year")
    b = spark.read.parquet(str(BASE / "business")).select("business_id", "stars")
    return u, r, b

def normalized_users(u):
    return u.select(
        "user_id",
        F.year(F.to_timestamp("yelping_since")).alias("signup_year"),
        F.transform(F.split(F.regexp_replace(F.coalesce("elite", F.lit("")), ELITE_PATTERN, "2020"), ","),
                    lambda x: F.trim(x)).alias("elite_years"))

def dataframe_query(u, r, b, strategy="auto"):
    user = normalized_users(u)
    users_for_reviews = user.hint(HINTS[strategy]) if strategy in HINTS else user
    joined = (r.alias("r").join(users_for_reviews.alias("u"), "user_id", "inner")
              .join(b.select("business_id", F.col("stars").alias("business_stars")), "business_id", "left"))
    stats = joined.groupBy("signup_year").agg(
        F.count("*").alias("review_count"),
        F.avg("stars").alias("avg_review_stars"),
        F.avg(F.col("stars") - F.col("business_stars")).alias("avg_strictness"),
        (100.0 * F.avg(F.when(F.array_contains("elite_years", F.col("year").cast("string")), 1.0)
                       .otherwise(0.0))).alias("pct_elite_reviews"))
    # Anti join against users with a review, not user.review_count metadata.
    no_reviews = (user.select("user_id", "signup_year")
                  .join(r.select("user_id"), "user_id", "left_anti")
                  .groupBy("signup_year").agg(F.count("*").alias("users_without_reviews")))
    return (stats.alias("s").join(no_reviews.alias("n"),
                    F.col("s.signup_year").eqNullSafe(F.col("n.signup_year")), "full")
            .select(F.coalesce(F.col("s.signup_year"), F.col("n.signup_year")).alias("signup_year"),
                    F.coalesce("review_count", F.lit(0)).alias("review_count"),
                    "avg_review_stars", "avg_strictness", "pct_elite_reviews",
                    F.coalesce("users_without_reviews", F.lit(0)).alias("users_without_reviews"))
            .orderBy("signup_year"))

def sql_query(spark, u, r, b, strategy="auto"):
    u.createOrReplaceTempView("users")
    r.createOrReplaceTempView("reviews")
    b.createOrReplaceTempView("business")
    hint = f"/*+ {HINTS[strategy]}(u) */" if strategy in HINTS else ""
    return spark.sql(rf"""
        WITH normalized AS (
            SELECT user_id, year(to_timestamp(yelping_since)) AS signup_year,
                transform(split(regexp_replace(coalesce(elite, ''), r'{ELITE_PATTERN}', '2020'),
                                ','), x -> trim(x)) AS elite_years
            FROM users
        ), stats AS (
            SELECT {hint} u.signup_year, COUNT(*) AS review_count,
                AVG(r.stars) AS avg_review_stars,
                AVG(r.stars - b.stars) AS avg_strictness,
                CAST(100.0 AS DOUBLE) * AVG(CASE WHEN array_contains(u.elite_years, CAST(r.year AS STRING))
                    THEN CAST(1.0 AS DOUBLE) ELSE CAST(0.0 AS DOUBLE) END) AS pct_elite_reviews
            FROM reviews r INNER JOIN normalized u ON r.user_id = u.user_id
            LEFT JOIN business b ON r.business_id = b.business_id
            GROUP BY u.signup_year
        ), no_reviews AS (
            SELECT u.signup_year, COUNT(*) AS users_without_reviews
            FROM normalized u LEFT ANTI JOIN reviews r ON u.user_id = r.user_id
            GROUP BY u.signup_year
        )
        SELECT COALESCE(s.signup_year, n.signup_year) AS signup_year,
               COALESCE(s.review_count, CAST(0 AS BIGINT)) AS review_count,
               s.avg_review_stars, s.avg_strictness, s.pct_elite_reviews,
               COALESCE(n.users_without_reviews, CAST(0 AS BIGINT)) AS users_without_reviews
        FROM stats s FULL OUTER JOIN no_reviews n ON s.signup_year <=> n.signup_year
        ORDER BY signup_year
    """)

def plan_tree(q):
    return q._jdf.queryExecution().executedPlan().toString()

def diagnostics(spark, u, r, b):
    # EXPLAIN ONLY for all hints in the second API and NL in both APIs. Never run NL.
    for api in ("df", "sql"):
        strategies = ("replicate_nl",) if api == "df" else ("broadcast","merge","shuffle_hash","replicate_nl")
        for strategy in strategies:
            q = dataframe_query(u, r, b, strategy) if api == "df" else sql_query(spark, u, r, b, strategy)
            print(f"\n=== EXPLAIN ONLY {api} {strategy} ===", flush=True)
            q.explain(mode="formatted")
            (RESULTS / f"explain_only_{api}_{strategy}.txt").write_text(plan_tree(q)+"\n")
    normalized = normalized_users(u)
    # Only small aggregate/audit outputs are collected; these are not benchmark timings.
    raw_elite_count = u.filter(F.col("elite").rlike(ELITE_PATTERN)).count()
    invalid_tokens = (normalized.select(F.explode("elite_years").alias("token"))
                      .filter((F.col("token") != "") & ~F.col("token").rlike(r"^[0-9]{4}$"))
                      .groupBy("token").count().orderBy(F.desc("count"), "token").limit(100).collect())
    counts = {"review_rows":r.count(), "user_rows":u.count(), "malformed_20_20_users":raw_elite_count,
              "invalid_tokens_after_normalization":[x.asDict() for x in invalid_tokens],
              "null_signup_years":normalized.filter(F.col("signup_year").isNull()).count()}
    counts["nested_loop_pair_comparisons"] = counts["review_rows"] * counts["user_rows"]
    return counts

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("api", choices=["df","sql","diagnostics"])
    parser.add_argument("strategy", choices=["auto","broadcast","merge","shuffle_hash"])
    parser.add_argument("aqe", choices=["on","off"])
    parser.add_argument("repeat", type=int)
    args = parser.parse_args()
    RESULTS.mkdir(exist_ok=True)
    tag = f"{args.api}_{args.strategy}_{args.aqe}_{args.repeat}"
    spark = (SparkSession.builder.appName(f"Q3-{tag}")
             .config("spark.sql.adaptive.enabled",str(args.aqe=="on").lower()).getOrCreate())
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    result = {"api":args.api,"strategy":args.strategy,"aqe":args.aqe,"repeat":args.repeat,
              "application_id":sc.applicationId}
    save_json(RESULTS / f"{tag}_start.json", result)
    try:
        result["executors"] = wait_for_executors(sc)
        u,r,b = inputs(spark)
        if args.api == "diagnostics":
            result.update(status="ok", diagnostics=diagnostics(spark,u,r,b), stages=actual_stage_summary(sc))
        else:
            q = dataframe_query(u,r,b,args.strategy) if args.api=="df" else sql_query(spark,u,r,b,args.strategy)
            # Plan before action, same procedure for all configurations. No pre-action execution or cache.
            (RESULTS / f"{tag}_initial_plan.txt").write_text(plan_tree(q)+"\n")
            print("\n=== Q3 INITIAL FORMATTED PLAN ===", flush=True)
            q.explain(mode="formatted")
            sc.setJobGroup("query_3", "All five cohort statistics")
            t0=time.perf_counter()
            collected=q.collect()
            elapsed=time.perf_counter()-t0
            sc.setLocalProperty("spark.jobGroup.id",None)
            rows=[row.asDict() for row in collected]
            if not rows or any(row["review_count"]<0 or row["users_without_reviews"]<0 for row in rows):
                raise RuntimeError("Invalid cohort output")
            print("\n=== Q3 FINAL FORMATTED PLAN ===", flush=True)
            q.explain(mode="formatted")
            (RESULTS / f"{tag}_plan.txt").write_text(plan_tree(q)+"\n")
            result.update(status="ok",elapsed_s=elapsed,rows=rows,stages=actual_stage_summary(sc))
            print(f"Q3 {tag}: {elapsed:.3f}s, {len(rows)} rows",flush=True)
        save_json(RESULTS / f"{tag}.json", result)
    except Exception as exc:
        result.update(status="error",error=repr(exc))
        save_json(RESULTS / f"{tag}.json", result)
        raise
    finally:
        spark.stop()

if __name__=="__main__":
    main()
