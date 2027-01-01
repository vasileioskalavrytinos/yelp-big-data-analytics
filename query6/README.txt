Advanced DB Query 6 — cosine similarities with GloVe
Run bash run_query6.sh COURSE_FOLDER from Ubuntu. Reuses master/worker/history server.
9 independent Spark apps, 4 executors × 1 core × 2 GiB, driver 2 GiB, 200
shuffle partitions, AQE on, no cache:
  full: 10 nearest other words and 5 nearest Yelp categories, for each target;
  nearest: 10 nearest other words for pizza only, EXACT NEAREST BY;
  order: identical pizza-only nearest words via CROSS JOIN and ORDER BY LIMIT.
Three applications per mode in rotated order. Timing around final collect;
the two pizza-only modes are directly comparable.
Use vector_cosine_similarity and vector_avg with ARRAY<FLOAT> as required.
NEAREST uses an orderable struct with nonself first for word search,
similarity second, then candidate word descending; hence no self-match
and mathematically exact ordering among other words. Category search uses
similarity and candidate label descending. Exact ties deterministic.
Yelp category labels split on comma, trimmed; count distinct businesses,
including closed businesses. Lowercase category label, split on Unicode
nonletters, discard empty and OOV tokens by inner join, average available
word vectors (each token occurrence once, no weighting by business count).
Coverage audit outside timed action: all distinct labels, category counts,
number of known tokens, embedding dimensions, count and list OOV-only labels.
All top-k rows, coverage, timings, stage metrics, initial/final physical plans,
and event logs archived. Validates cardinalities, order, finite similarities,
no self or duplicate matches, and pizza results agree across all modes.
If PARTIAL RESULTS, send archive without rerunning repeatedly.
Spark vector function docs: https://spark.apache.org/docs/4.2.1/api/sql/
NEAREST docs: https://spark.apache.org/docs/4.2.1/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.nearestByJoin.html
