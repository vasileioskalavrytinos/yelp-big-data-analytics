"""Q6: cosine nearest words and Yelp category vectors using GloVe."""
import argparse
import time
from pathlib import Path
from pyspark.sql import SparkSession
from common import wait_for_executors, save_json, actual_stage_summary, read_rest

BASE = Path.home() / "yelp_data/parquet_explicit"
RESULTS = Path(__file__).resolve().parent / "results"
WORDS = ("pizza", "sushi", "coffee", "vegan", "museum")
SIM = "vector_cosine_similarity(q.vec, t.vec)"

# The first struct field excludes self by putting all other candidates first
# regardless of floating-point rounding; similarity then determines order.
# Last field deterministically breaks exact ties (descending candidate word).
def nearest_words(target):
    return f"""
      SELECT 'word' AS kind, q.word AS word, t.word AS neighbor,
             {SIM} AS similarity, CAST(NULL AS BIGINT) AS business_count
      FROM {target} q JOIN glove t EXACT NEAREST 10 BY SIMILARITY
        named_struct('nonself', CASE WHEN q.word <> t.word THEN 1 ELSE 0 END,
                     'similarity', {SIM}, 'tie_word', t.word)
    """

def nearest_categories():
    return f"""
      SELECT 'category' AS kind, q.word AS word, t.category AS neighbor,
             {SIM} AS similarity, t.business_count
      FROM targets q JOIN category_vectors t EXACT NEAREST 5 BY SIMILARITY
        named_struct('similarity', {SIM}, 'tie_category', t.category)
    """

def order_words():
    return f"""
      SELECT 'word' AS kind, q.word AS word, t.word AS neighbor,
             {SIM} AS similarity, CAST(NULL AS BIGINT) AS business_count
      FROM pizza_target q CROSS JOIN glove t
      WHERE q.word <> t.word
      ORDER BY similarity DESC, neighbor DESC LIMIT 10
    """

def make_query(spark, mode):
    if mode == "full":
        query = nearest_words("targets") + "\nUNION ALL\n" + nearest_categories()
    elif mode == "nearest":
        query = nearest_words("pizza_target")
    else:
        query = order_words()
    # Rank and order on the driver after collecting the exact top-k result;
    # neither branch collects candidates or full vectors.
    return spark.sql(query)

def setup(spark, mode):
    glove = spark.read.parquet(str(BASE / "glove"))
    if glove.schema.simpleString() != "struct<word:string,vec:array<float>>":
        raise RuntimeError(f"Unexpected GloVe schema {glove.schema.simpleString()}")
    glove.createOrReplaceTempView("glove")
    word_list = ", ".join("'" + w + "'" for w in WORDS)
    spark.sql(f"SELECT word,vec FROM glove WHERE word IN ({word_list})").createOrReplaceTempView("targets")
    spark.sql("SELECT word,vec FROM glove WHERE word='pizza'").createOrReplaceTempView("pizza_target")
    if mode != "full":
        return
    spark.read.parquet(str(BASE / "business")).createOrReplaceTempView("business")
    # Keep Yelp category labels, including case; split the comma-delimited list
    # and count each business once per category, regardless of is_open.
    spark.sql("""
      WITH exploded AS (
          SELECT business_id, trim(k) AS category
          FROM business LATERAL VIEW explode(split(categories, ',')) s AS k
      )
      SELECT category, count(DISTINCT business_id) AS business_count
      FROM exploded WHERE category IS NOT NULL AND category <> ''
      GROUP BY category
    """).createOrReplaceTempView("category_counts")
    # Unicode nonletters delimit words. Repeated occurrences are retained for mean;
    # OOV tokens are removed by the inner join. Each label is embedded just once,
    # not weighted by the number of businesses having that label.
    spark.sql(r"""
      WITH category_tokens AS (
          SELECT category, business_count, token
          FROM category_counts
          LATERAL VIEW explode(split(lower(category), r'[^\p{L}]+')) s AS token
          WHERE token <> ''
      )
      SELECT c.category, c.business_count, count(*) AS known_tokens,
             vector_avg(g.vec) AS vec
      FROM category_tokens c JOIN glove g ON c.token = g.word
      GROUP BY c.category, c.business_count
    """).createOrReplaceTempView("category_vectors")

def coverage(spark):
    # Outside measured time. Explicit left join identifies labels with no
    # in-vocabulary token, rather than confusing them with missing categories.
    rows = spark.sql("""
        SELECT c.category, c.business_count, v.known_tokens,
               CASE WHEN v.vec IS NOT NULL THEN size(v.vec) END AS dimension
        FROM category_counts c LEFT JOIN category_vectors v
        ON c.category=v.category
        ORDER BY c.category
    """).collect()
    d = [r.asDict() for r in rows]
    if any(r["known_tokens"] is not None and r["dimension"] != 100 for r in d):
        raise RuntimeError("Unexpected category embedding dimension")
    return d

def ordered_rows(rows):
    # rank within each result kind and target, with same tie-break as Spark.
    groups = {}
    for r in rows:
        groups.setdefault((r["kind"], r["word"]), []).append(r)
    result = []
    for key in sorted(groups):
        ranked = sorted(groups[key], key=lambda r:(r["similarity"], r["neighbor"]), reverse=True)
        for rank, row in enumerate(ranked, 1):
            result.append(dict(kind=row["kind"], word=row["word"], rank=rank,
                               neighbor=row["neighbor"], similarity=row["similarity"],
                               business_count=row["business_count"]))
    return result

def tree(q):
    return q._jdf.queryExecution().executedPlan().toString()

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["full","nearest","order"])
    parser.add_argument("repeat", type=int)
    args = parser.parse_args()
    tag = f"{args.mode}_{args.repeat}"
    RESULTS.mkdir(exist_ok=True)
    spark = (SparkSession.builder.appName(f"Q6-{tag}")
             .config("spark.sql.adaptive.enabled", "true")
             .config("spark.sql.crossJoin.enabled", "true").getOrCreate())
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    result = dict(mode=args.mode, repeat=args.repeat, application_id=sc.applicationId,
                  executor_count=4, cores_per_executor=1, memory_gib_per_executor=2)
    save_json(RESULTS / f"{tag}_start.json", result)
    try:
        result["executors"] = wait_for_executors(sc, 1, 4)
        setup(spark, args.mode)
        q = make_query(spark, args.mode)
        (RESULTS / f"{tag}_initial_plan.txt").write_text(tree(q) + "\n")
        print("=== INITIAL FORMATTED PLAN ===", flush=True)
        q.explain(mode="formatted")
        sc.setJobGroup("query_6", f"Q6 {args.mode}: exact cosine top-k")
        t0 = time.perf_counter()
        collected = q.collect()
        elapsed = time.perf_counter() - t0
        sc.setLocalProperty("spark.jobGroup.id", None)
        (RESULTS / f"{tag}_plan.txt").write_text(tree(q) + "\n")
        print("=== FINAL FORMATTED PLAN ===", flush=True)
        q.explain(mode="formatted")
        stages = actual_stage_summary(sc)
        jobs = read_rest(sc, "jobs")
        rows = ordered_rows([r.asDict() for r in collected])
        audit = coverage(spark) if args.mode == "full" else None
        result.update(status="ok", elapsed_s=elapsed, rows=rows, coverage=audit,
                      stages=stages, jobs=jobs)
        save_json(RESULTS / f"{tag}.json", result)
        print(f"Q6 {tag}: {elapsed:.3f}s; {len(rows)} rows", flush=True)
    except Exception as exc:
        result.update(status="error", error=repr(exc))
        save_json(RESULTS / f"{tag}.json", result)
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
