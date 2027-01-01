"""Stage 0: convert GloVe and ACS using the schemas required by the assignment."""
import argparse
import csv
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

BASE = Path.home() / "yelp_data"
OUT = BASE / "parquet_explicit"
RESULTS = Path(__file__).resolve().parent / "results"

def write_checked(df, dest):
    if (dest / "_SUCCESS").is_file():
        print(f"Reusing completed output {dest}", flush=True)
    elif dest.exists():
        raise RuntimeError(f"Incomplete output already exists: {dest}")
    else:
        df.write.parquet(str(dest))
    return df.sparkSession.read.parquet(str(dest))

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("glove", type=Path)
    parser.add_argument("acs", type=Path)
    args = parser.parse_args()
    RESULTS.mkdir(exist_ok=True)
    OUT.mkdir(exist_ok=True)
    columns = {"zcta": "STRING", "median_household_income": "BIGINT", "population": "BIGINT"}
    with args.acs.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f, delimiter=";")
        header = next(reader)
        if set(header) != set(columns) or len(header) != 3:
            raise ValueError(f"Unexpected ACS header: {header}")
        acs_raw = sum(1 for row in reader if row)
    with args.glove.open("rb") as f:
        glove_raw = sum(1 for line in f if line.strip())
    if abs(glove_raw - 400000) > 1:
        raise ValueError(f"GloVe expected 400000 records, found {glove_raw}")
    spark = SparkSession.builder.appName("Stage0-GloVe-ACS").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        # GloVe includes punctuation tokens, hence plain text input, not CSV.
        glove = (spark.read.text(str(args.glove))
                 .select(F.split(F.trim("value"), r"\s+").alias("parts"))
                 .select(F.col("parts")[0].alias("word"),
                         F.expr("transform(slice(parts, 2, size(parts)-1), x -> cast(x as float))").alias("vec")))
        glove = write_checked(glove, OUT / "glove")
        if glove.schema.simpleString() != "struct<word:string,vec:array<float>>":
            raise ValueError(f"Unexpected GloVe schema: {glove.schema.simpleString()}")
        g = glove.agg(
            F.count("*").alias("rows"),
            F.countDistinct("word").alias("distinct_words"),
            F.sum(F.when(F.col("word").isNull() | (F.col("word") == "") |
                         F.col("vec").isNull() | (F.size("vec") != 100) |
                         F.expr("exists(vec, x -> x is null or isnan(x))"), 1).otherwise(0)).alias("invalid_vectors")
        ).first().asDict()
        if g["rows"] != glove_raw or g["distinct_words"] != glove_raw or g["invalid_vectors"] != 0:
            raise ValueError(f"GloVe validation failed: {g}")
        print("GLOVE_VALIDATION", json.dumps(g), flush=True)
        glove.printSchema()

        # Preserve source order and leading zeros; retain negative Census codes for Query 5.
        schema = ", ".join(f"{name} {columns[name]}" for name in header)
        acs = (spark.read.schema(schema).option("header", True).option("sep", ";")
               .option("mode", "FAILFAST").option("enforceSchema", False).csv(str(args.acs)))
        acs = write_checked(acs, OUT / "acs")
        if acs.schema["zcta"].dataType.simpleString() != "string":
            raise ValueError("ACS zcta must be STRING")
        a = acs.agg(
            F.count("*").alias("rows"),
            F.countDistinct("zcta").alias("distinct_zcta"),
            F.sum(F.when(F.col("zcta").isNull() | ~F.col("zcta").rlike(r"^[0-9]{5}$"), 1).otherwise(0)).alias("malformed_zcta"),
            F.sum(F.when((F.col("median_household_income") < 0) | (F.col("population") < 0), 1).otherwise(0)).alias("negative_estimates"),
            F.sum(F.when(F.col("population") == 0, 1).otherwise(0)).alias("population_zero"),
            F.sum(F.when(F.col("median_household_income") == 250001, 1).otherwise(0)).alias("income_250001"),
            F.sum(F.when(F.col("median_household_income").isNull() | F.col("population").isNull(), 1).otherwise(0)).alias("null_estimates")
        ).first().asDict()
        if a["rows"] != acs_raw or a["malformed_zcta"] != 0 or a["distinct_zcta"] != a["rows"]:
            raise ValueError(f"ACS validation failed: {a}; source rows: {acs_raw}")
        print("ACS_VALIDATION", json.dumps(a), flush=True)
        acs.printSchema()
        result = {"application_id": spark.sparkContext.applicationId,
                  "glove": g, "acs": a,
                  "schemas": {"glove": glove.schema.simpleString(), "acs": acs.schema.simpleString()},
                  "glove_raw_rows": glove_raw, "acs_raw_rows": acs_raw}
        (RESULTS / "secondary_validation.json").write_text(json.dumps(result, indent=2) + "\n")
        print("GloVe and ACS conversion COMPLETE.", flush=True)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
