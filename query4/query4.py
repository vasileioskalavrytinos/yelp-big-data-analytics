"""PA open restaurants, exact five nearest neighbours, postal aggregates and Pearson."""
import argparse
import time
from pathlib import Path
from pyspark.sql import SparkSession
from common import wait_for_executors, save_json, actual_stage_summary, read_rest

BASE = Path.home() / "yelp_data/parquet_explicit"
RESULTS = Path(__file__).resolve().parent / "results"
# Same query-side partitioning for both methods and all core allocations. Candidate side
# is unhinted so Catalyst decides the physical join strategy.
PARTITIONS = 32
# Protect asin against roundoff near antipodal points. Coordinates are degrees.
DISTANCE = """(2D * 6371D * asin(sqrt(least(1D, greatest(0D,
    pow(sin((t.lat_rad - q.lat_rad) / 2D), 2D)
    + cos(q.lat_rad) * cos(t.lat_rad) * pow(sin((t.lon_rad - q.lon_rad) / 2D), 2D))))))"""

def make_query(spark, method):
    common = f"""
    WITH q AS (
        SELECT /*+ REPARTITION({PARTITIONS}, business_id) */ *
        FROM restaurants
    ),
    """
    if method == "window":
        neighbors=f"""
        ranked AS (
            SELECT q.business_id AS q_id, q.postal_code, q.stars AS q_stars,
                   t.business_id AS t_id, t.stars AS t_stars, {DISTANCE} AS distance_km,
                   row_number() OVER (PARTITION BY q.business_id
                       ORDER BY {DISTANCE}, t.business_id) AS rn
            FROM q CROSS JOIN restaurants t
            WHERE q.business_id <> t.business_id
        ), neighbors AS (
            SELECT q_id, postal_code, q_stars, t_id, t_stars, distance_km
            FROM ranked WHERE rn <= 5
        ),
        """
    else:
        # Struct ordering is lexicographic: true distance, self priority, then ID.
        # This gives identical deterministic tie-breaking in both methods.
        # Self is guaranteed selected even if more than 6 restaurants share coordinates.
        neighbors=f"""
        candidates AS (
            SELECT q.business_id AS q_id, q.postal_code, q.stars AS q_stars,
                   t.business_id AS t_id, t.stars AS t_stars, {DISTANCE} AS distance_km
            FROM q JOIN restaurants t EXACT NEAREST 6 BY DISTANCE
                named_struct('distance', {DISTANCE},
                             'self_priority', CASE WHEN q.business_id=t.business_id THEN 0 ELSE 1 END,
                             'tie_id', t.business_id)
        ), neighbors AS (
            SELECT q_id, postal_code, q_stars, t_id, t_stars, distance_km
            FROM candidates WHERE q_id <> t_id
        ),
        """
    final="""
        per_restaurant AS (
            SELECT q_id, postal_code, q_stars,
                   AVG(distance_km) AS nn_distance_km,
                   AVG(t_stars) AS nn_stars, COUNT(*) AS neighbor_count
            FROM neighbors
            GROUP BY q_id, postal_code, q_stars
        )
        SELECT grouping(postal_code) AS is_total, postal_code,
               COUNT(*) AS restaurant_count,
               AVG(nn_distance_km) AS avg_nn_distance_km,
               AVG(q_stars) AS avg_stars,
               AVG(nn_stars) AS avg_nn_stars,
               CASE WHEN grouping(postal_code)=1 THEN try_divide(covar_pop(q_stars, nn_stars), stddev_pop(q_stars) * stddev_pop(nn_stars)) END AS pearson,
               MIN(neighbor_count) AS min_neighbors, MAX(neighbor_count) AS max_neighbors
        FROM per_restaurant
        GROUP BY GROUPING SETS ((postal_code), ())
        ORDER BY is_total, restaurant_count DESC, postal_code ASC NULLS FIRST
    """
    return spark.sql(common + neighbors + final)

def tree(q):
    return q._jdf.queryExecution().executedPlan().toString()

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("method", choices=["window","nearest"])
    parser.add_argument("cores", type=int, choices=[1,2,4])
    parser.add_argument("repeat", type=int)
    args=parser.parse_args()
    tag=f"{args.method}_c{args.cores}_{args.repeat}"
    RESULTS.mkdir(exist_ok=True)
    spark=(SparkSession.builder.appName(f"Q4-{tag}")
           .config("spark.sql.adaptive.enabled","true")
           .config("spark.sql.crossJoin.enabled","true")
           .getOrCreate())
    sc=spark.sparkContext
    sc.setLogLevel("WARN")
    result={"method":args.method,"cores_per_executor":args.cores,"repeat":args.repeat,
            "application_id":sc.applicationId}
    save_json(RESULTS/f"{tag}_start.json",result)
    try:
        result["executors"]=wait_for_executors(sc,args.cores)
        spark.read.parquet(str(BASE/"business")).createOrReplaceTempView("business")
        spark.sql("""
            SELECT business_id, postal_code, stars, latitude, longitude,
                   radians(latitude) AS lat_rad, radians(longitude) AS lon_rad
            FROM business
            WHERE state='PA' AND is_open=1
              AND array_contains(transform(split(categories, ','), x -> trim(x)), 'Restaurants')
        """).createOrReplaceTempView("restaurants")
        q=make_query(spark,args.method)
        (RESULTS/f"{tag}_initial_plan.txt").write_text(tree(q)+"\n")
        print("=== INITIAL FORMATTED PLAN ===",flush=True)
        q.explain(mode="formatted")
        sc.setJobGroup("query_4","Full nearest restaurant query and Pearson")
        t0=time.perf_counter()
        rows=[r.asDict() for r in q.collect()]
        elapsed=time.perf_counter()-t0
        sc.setLocalProperty("spark.jobGroup.id",None)
        (RESULTS/f"{tag}_plan.txt").write_text(tree(q)+"\n")
        print("=== FINAL FORMATTED PLAN ===",flush=True)
        q.explain(mode="formatted")
        # Save metrics of the measured action before the correctness checks.
        stages=actual_stage_summary(sc)
        jobs=read_rest(sc,"jobs")
        # Separate audit (not measured) validates full cohort coverage and valid coordinates.
        audit=spark.sql("""
          SELECT count(*) AS restaurants, count(DISTINCT business_id) AS distinct_ids,
                 count_if(latitude IS NULL OR longitude IS NULL OR isnan(latitude) OR isnan(longitude)
                          OR abs(latitude)>90 OR abs(longitude)>180) AS invalid_coordinates,
                 count_if(stars IS NULL OR isnan(stars)) AS invalid_stars
          FROM restaurants
        """).collect()[0].asDict()
        total=[r for r in rows if r["is_total"]==1]
        if len(total)!=1 or audit["restaurants"]<6 or audit["restaurants"]!=audit["distinct_ids"]:
            raise RuntimeError(f"Bad restaurant count or duplicate IDs: {audit}")
        if audit["invalid_coordinates"] or audit["invalid_stars"]:
            raise RuntimeError(f"Invalid coordinate/rating; review treatment first: {audit}")
        if total[0]["restaurant_count"]!=audit["restaurants"] or (
            sum(x["restaurant_count"] for x in rows if x["is_total"]==0)!=audit["restaurants"]
        ) or total[0]["min_neighbors"]!=5 or total[0]["max_neighbors"]!=5:
            raise RuntimeError(f"Missing restaurants or incorrect number of neighbors: {total}, {audit}")
        result.update(status="ok",elapsed_s=elapsed,rows=rows,audit=audit,stages=stages,jobs=jobs,
                      candidate_pairs=audit["restaurants"]**2,
                      nonself_pairs=audit["restaurants"]*(audit["restaurants"]-1))
        save_json(RESULTS/f"{tag}.json",result)
        print(f"Q4 {tag}: {elapsed:.3f}s; {audit['restaurants']} restaurants, Pearson={total[0]['pearson']}",flush=True)
    except Exception as exc:
        result.update(status="error",error=repr(exc))
        save_json(RESULTS/f"{tag}.json",result)
        raise
    finally:
        spark.stop()

if __name__=="__main__":
    main()
