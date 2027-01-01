"""Assignment 0: convert the three Yelp JSON Lines datasets with explicit schemas."""
import json
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, parse_json, to_timestamp, year

BASE = Path.home() / "yelp_data"
OUT = BASE / "parquet_explicit"
RESULTS = Path(__file__).resolve().parent / "results"

BUSINESS_SCHEMA = """
    business_id STRING, name STRING, address STRING, city STRING, state STRING,
    postal_code STRING, latitude DOUBLE, longitude DOUBLE, stars DOUBLE,
    review_count BIGINT, is_open BIGINT, attributes STRING, categories STRING,
    hours STRING
"""
REVIEW_SCHEMA = """
    review_id STRING, user_id STRING, business_id STRING, stars DOUBLE,
    useful BIGINT, funny BIGINT, cool BIGINT, text STRING, date STRING
"""
USER_SCHEMA = """
    user_id STRING, name STRING, review_count BIGINT, yelping_since STRING,
    useful BIGINT, funny BIGINT, cool BIGINT, elite STRING, friends STRING,
    fans BIGINT, average_stars DOUBLE, compliment_hot BIGINT,
    compliment_more BIGINT, compliment_profile BIGINT, compliment_cute BIGINT,
    compliment_list BIGINT, compliment_note BIGINT, compliment_plain BIGINT,
    compliment_cool BIGINT, compliment_funny BIGINT, compliment_writer BIGINT,
    compliment_photos BIGINT
"""

def source(name):
    return BASE / f"yelp_academic_dataset_{name}.json"

def read_explicit(spark, name, schema):
    return spark.read.schema(schema).option("mode", "FAILFAST").json(str(source(name)))

def with_year(df):
    return df.withColumn("year", year(to_timestamp(col("date"))))

def line_count(path):
    # JSON Lines: count newline characters, including the final record if needed.
    count = 0
    last = b""
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):
            count += chunk.count(b"\n")
            last = chunk[-1:]
    return count + int(bool(last) and last != b"\n")

def main():
    RESULTS.mkdir(exist_ok=True)
    OUT.mkdir(exist_ok=True)
    spark = SparkSession.builder.appName("Stage0-Yelp-Explicit").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    stats = []
    try:
        for name, schema, expected in [
            ("business", BUSINESS_SCHEMA, 150346),
            ("review", REVIEW_SCHEMA, 6990280),
            ("user", USER_SCHEMA, None),
        ]:
            path = source(name)
            n_raw = line_count(path)
            if expected is not None and abs(n_raw - expected) > 1:
                raise RuntimeError(f"{name}: found {n_raw} rows, expected {expected}")
            dest = OUT / name
            if (dest / "_SUCCESS").is_file():
                print(f"Reusing completed output: {dest}", flush=True)
            elif dest.exists():
                raise RuntimeError(f"Incomplete output already exists: {dest}. Keep it for inspection before retrying.")
            else:
                df = read_explicit(spark, name, schema)
                if name == "business":
                    df = df.withColumn("attributes", parse_json("attributes")).withColumn("hours", parse_json("hours"))
                if name == "review":
                    with_year(df).write.partitionBy("year").parquet(str(dest))
                else:
                    df.write.parquet(str(dest))
            verified = spark.read.parquet(str(dest))
            if name == "business":
                for field in ("attributes", "hours"):
                    if verified.schema[field].dataType.simpleString() != "variant":
                        raise RuntimeError(f"{field} is not VARIANT")
            if name == "review":
                if verified.schema["year"].dataType.simpleString() != "int":
                    raise RuntimeError("year is not an integer")
            n_parquet = verified.count()
            if n_raw != n_parquet:
                raise RuntimeError(f"{name}: row mismatch {n_raw} != {n_parquet}")
            if name == "review":
                # Partition keys are reconstructed from the directory names.
                years = sorted(p.name for p in dest.glob("year=*") if p.is_dir())
                if years != [f"year={y}" for y in range(2005, 2023)]:
                    raise RuntimeError(f"Unexpected review partitions: {years}")
            json_bytes = path.stat().st_size
            parquet_bytes = sum(p.stat().st_size for p in dest.rglob("*.parquet"))
            row = {
                "dataset": name, "rows": n_raw, "json_bytes": json_bytes,
                "parquet_bytes": parquet_bytes,
                "json_mib": round(json_bytes / 2**20, 2),
                "parquet_mib": round(parquet_bytes / 2**20, 2),
                "reduction_pct": round(100 * (1 - parquet_bytes / json_bytes), 2),
            }
            stats.append(row)
            print("SIZE_RESULT", json.dumps(row), flush=True)
            verified.printSchema()
        (RESULTS / "yelp_sizes.json").write_text(json.dumps(stats, indent=2) + "\n")
        print("Yelp conversion and validation complete.", flush=True)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
