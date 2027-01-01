"""Q5: restaurant ZIP metrics, ACS matching and income correlations."""
import argparse
import time
from pathlib import Path
from pyspark.sql import SparkSession
from common import wait_for_executors, save_json, actual_stage_summary, read_rest

BASE=Path.home()/"yelp_data/parquet_explicit"
RESULTS=Path(__file__).resolve().parent/"results"
METRICS=("density_per_1000","avg_price","avg_weekly_hours","avg_review_stars")

# Pairwise-complete safe Pearson: the income stddev must use precisely the same
# observations as the metric, even when restaurant price/hours/reviews are missing.
def correlation(metric):
    x=f"CASE WHEN {metric} IS NOT NULL THEN median_household_income END"
    return f"try_divide(covar_pop({x}, {metric}), stddev_pop({x}) * stddev_pop({metric}))"

def make_query(spark):
    corr_sql=",\n".join(f"{correlation(m)} AS corr_{m}, count({m}) AS n_{m}" for m in METRICS)
    return spark.sql(f"""
        WITH daily_raw AS (
            SELECT r.business_id, r.postal_code,
                   try_cast(try_variant_get(r.attributes, '$.RestaurantsPriceRange2', 'string') AS INT) AS price_raw,
                   h.key AS day, try_variant_get(h.value, '$', 'string') AS interval_text
            FROM restaurants r, LATERAL variant_explode_outer(r.hours) h
        ), parsed_hours AS (
            SELECT *,
                try_cast(get(split(get(split(interval_text, '-'),0), ':'),0) AS INT) AS open_h,
                try_cast(get(split(get(split(interval_text, '-'),0), ':'),1) AS INT) AS open_m,
                try_cast(get(split(get(split(interval_text, '-'),1), ':'),0) AS INT) AS close_h,
                try_cast(get(split(get(split(interval_text, '-'),1), ':'),1) AS INT) AS close_m
            FROM daily_raw
        ), valid_days AS (
            SELECT *,
                CASE WHEN day IN ('Monday','Tuesday','Wednesday','Thursday','Friday','Saturday','Sunday')
                  AND interval_text RLIKE '^[0-9]{{1,2}}:[0-9]{{1,2}}-[0-9]{{1,2}}:[0-9]{{1,2}}$'
                  AND open_h BETWEEN 0 AND 23 AND close_h BETWEEN 0 AND 23
                  AND open_m BETWEEN 0 AND 59 AND close_m BETWEEN 0 AND 59
                THEN (close_h*60+close_m)-(open_h*60+open_m) END AS raw_minutes
            FROM parsed_hours
        ), per_restaurant AS (
            SELECT business_id, postal_code,
                max(CASE WHEN price_raw BETWEEN 1 AND 4 THEN price_raw END) AS price,
                CASE WHEN count(raw_minutes)>0
                       AND count_if(day IS NOT NULL AND raw_minutes IS NULL)=0
                     THEN sum(CASE WHEN raw_minutes<=0 THEN raw_minutes+1440 ELSE raw_minutes END)/60D
                END AS weekly_hours
            FROM valid_days
            GROUP BY business_id, postal_code
        ), zip_features AS (
            SELECT postal_code, count(*) AS restaurant_count,
                avg(price) AS avg_price, avg(weekly_hours) AS avg_weekly_hours,
                count(price) AS restaurants_with_price,
                count(weekly_hours) AS restaurants_with_hours
            FROM per_restaurant GROUP BY postal_code HAVING count(*)>=20
        ), valid_acs AS (
            SELECT zcta, median_household_income, population FROM acs
            WHERE median_household_income>=0 AND population>0
        ), review_zip AS (
            SELECT r.postal_code, count(*) AS review_count_2017_2019,
                avg(v.stars) AS avg_review_stars
            FROM reviews v INNER JOIN restaurants r ON v.business_id=r.business_id
            WHERE v.year BETWEEN 2017 AND 2019
            GROUP BY r.postal_code
        ), base AS (
            SELECT a.zcta, a.median_household_income, a.population,
                z.restaurant_count, 1000D*z.restaurant_count/a.population AS density_per_1000,
                z.avg_price, z.avg_weekly_hours, rv.avg_review_stars,
                z.restaurants_with_price, z.restaurants_with_hours,
                coalesce(rv.review_count_2017_2019, CAST(0 AS BIGINT)) AS review_count_2017_2019
            FROM zip_features z INNER JOIN valid_acs a ON z.postal_code=a.zcta
            LEFT JOIN review_zip rv ON z.postal_code=rv.postal_code
            WHERE z.postal_code RLIKE '^[0-9]{{5}}$'
        ), ranked AS (
            SELECT *,
                row_number() OVER (ORDER BY median_household_income DESC, zcta ASC) AS high_rank,
                row_number() OVER (ORDER BY median_household_income ASC, zcta ASC) AS low_rank
            FROM base
        ), labelled AS (
            SELECT *, explode(filter(array('zip','all',
                 CASE WHEN high_rank<=10 THEN 'high' END,
                 CASE WHEN low_rank<=10 THEN 'low' END), x -> x IS NOT NULL)) AS cohort
            FROM ranked
        )
        SELECT cohort, CASE WHEN cohort='zip' THEN zcta END AS zip_key,
            count(*) AS n_zip,
            first(median_household_income) AS median_household_income,
            first(population) AS population, first(restaurant_count) AS restaurant_count,
            first(density_per_1000) AS density_per_1000, first(avg_price) AS avg_price,
            first(avg_weekly_hours) AS avg_weekly_hours, first(avg_review_stars) AS avg_review_stars,
            first(restaurants_with_price) AS restaurants_with_price,
            first(restaurants_with_hours) AS restaurants_with_hours,
            first(review_count_2017_2019) AS review_count_2017_2019,
            first(high_rank) AS high_rank, first(low_rank) AS low_rank,
            {corr_sql}
        FROM labelled
        GROUP BY cohort, CASE WHEN cohort='zip' THEN zcta END
        ORDER BY cohort, zip_key
    """)

def audits(spark):
    # Disjoint status categories, report both all open restaurants and >=20-restaurant ZIPs.
    statuses=spark.sql("""
        WITH z AS (SELECT postal_code,count(*) AS n FROM restaurants GROUP BY postal_code),
        classified AS (
            SELECT z.*, a.median_household_income, a.population,
                CASE WHEN z.postal_code IS NULL OR NOT(z.postal_code RLIKE '^[0-9]{5}$')
                       OR a.zcta IS NULL THEN 'unmatched'
                     WHEN a.median_household_income IS NULL OR a.population IS NULL THEN 'null_estimate'
                     WHEN a.median_household_income<0 OR a.population<0 THEN 'negative'
                     WHEN a.population=0 THEN 'zero_population'
                     ELSE 'valid' END AS status
            FROM z LEFT JOIN acs a ON z.postal_code=a.zcta
        )
        SELECT status, count(*) AS zip_groups, sum(n) AS restaurants,
            count_if(n>=20) AS eligible_zip_groups,
            sum(CASE WHEN n>=20 THEN n ELSE 0 END) AS eligible_restaurants,
            count_if(median_household_income=250001) AS topcoded_zip_groups,
            count_if(n>=20 AND median_household_income=250001) AS topcoded_eligible_zip_groups,
            count_if(postal_code IS NULL) AS null_postal_groups
        FROM classified GROUP BY status ORDER BY status
    """).collect()
    schema=spark.sql("""
       SELECT schema_of_variant_agg(attributes) AS attributes_schema,
              schema_of_variant_agg(hours) AS hours_schema
       FROM restaurants
    """).collect()[0].asDict()
    acs=spark.sql("""
       SELECT count(*) AS rows, count(DISTINCT zcta) AS unique_zcta,
            count_if(median_household_income<0 OR population<0) AS negative,
            count_if(population=0) AS zero_population,
            count_if(median_household_income=250001) AS topcoded
       FROM acs
    """).collect()[0].asDict()
    return dict(statuses=[r.asDict() for r in statuses],variant_schema=schema,acs=acs)

def tree(q):return q._jdf.queryExecution().executedPlan().toString()

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("count",type=int,choices=[1,2,4])
    parser.add_argument("repeat",type=int)
    args=parser.parse_args()
    cores=4//args.count
    memory=8//args.count
    tag=f"e{args.count}_{args.repeat}"
    RESULTS.mkdir(exist_ok=True)
    spark=(SparkSession.builder.appName(f"Q5-{tag}")
           .config("spark.sql.adaptive.enabled","true").getOrCreate())
    sc=spark.sparkContext
    sc.setLogLevel("WARN")
    result=dict(executor_count=args.count,cores_per_executor=cores,memory_gib_per_executor=memory,
                repeat=args.repeat,application_id=sc.applicationId)
    save_json(RESULTS/f"{tag}_start.json",result)
    try:
        result["executors"]=wait_for_executors(sc,cores,args.count)
        biz=spark.read.parquet(str(BASE/"business"))
        biz.createOrReplaceTempView("business")
        spark.read.parquet(str(BASE/"review")).createOrReplaceTempView("reviews")
        spark.read.parquet(str(BASE/"acs")).createOrReplaceTempView("acs")
        spark.sql("""
          SELECT business_id,postal_code,attributes,hours
          FROM business WHERE is_open=1
           AND array_contains(transform(split(categories, ','), x -> trim(x)), 'Restaurants')
        """).createOrReplaceTempView("restaurants")
        q=make_query(spark)
        (RESULTS/f"{tag}_initial_plan.txt").write_text(tree(q)+"\n")
        print("=== INITIAL FORMATTED PLAN ===",flush=True)
        q.explain(mode="formatted")
        sc.setJobGroup("query_5","ZIP features and all/high/low income correlations")
        t0=time.perf_counter()
        collected=q.collect()
        elapsed=time.perf_counter()-t0
        sc.setLocalProperty("spark.jobGroup.id",None)
        (RESULTS/f"{tag}_plan.txt").write_text(tree(q)+"\n")
        print("=== FINAL FORMATTED PLAN ===",flush=True)
        q.explain(mode="formatted")
        stages=actual_stage_summary(sc)
        jobs=read_rest(sc,"jobs")
        # 'first' is meaningful only on zip rows. Drop arbitrary values on cohort aggregates.
        rows=[]; correlations=[]
        fields=["zcta","median_household_income","population","restaurant_count",*METRICS,
                "restaurants_with_price","restaurants_with_hours","review_count_2017_2019",
                "high_rank","low_rank"]
        for record in collected:
            d=record.asDict()
            if d["cohort"]=="zip":
                if d["n_zip"]!=1: raise RuntimeError(f"Duplicate ZIP output: {d}")
                rows.append({k:d["zip_key"] if k=="zcta" else d[k] for k in fields})
            else:
                correlations.append({k:d[k] for k in ["cohort","n_zip",*[f"{p}_{m}" for m in METRICS for p in ("corr","n")]]})
        rows.sort(key=lambda r:r["zcta"])
        correlations.sort(key=lambda r:r["cohort"])
        audit=audits(spark)
        counts={d["cohort"]:d["n_zip"] for d in correlations}
        valid=[x for x in audit["statuses"] if x["status"]=="valid"]
        if len(valid)!=1 or counts!={"all":len(rows),"high":10,"low":10} or len(rows)!=valid[0]["eligible_zip_groups"]:
            raise RuntimeError(f"Unexpected ZIP coverage: {counts}, {valid}")
        if audit["acs"]["unique_zcta"]!=audit["acs"]["rows"]:
            raise RuntimeError("ACS ZCTA is not unique")
        if any(not (r["restaurant_count"]>=20 and r["population"]>0 and r["median_household_income"]>=0) for r in rows):
            raise RuntimeError("Invalid output filter")
        result.update(status="ok",elapsed_s=elapsed,rows=rows,correlations=correlations,
                      audit=audit,stages=stages,jobs=jobs)
        save_json(RESULTS/f"{tag}.json",result)
        print(f"Q5 {tag}: {elapsed:.3f}s; {len(rows)} ZIPs",flush=True)
    except Exception as exc:
        result.update(status="error",error=repr(exc))
        save_json(RESULTS/f"{tag}.json",result)
        raise
    finally:
        spark.stop()

if __name__=="__main__":
    main()
