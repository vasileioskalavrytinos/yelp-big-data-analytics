Advanced DB Query 4 — exact nearest 5 other restaurants
Run bash run_query4.sh COURSE_FOLDER from Ubuntu. Reuses master/worker/history server.
2 executors x 3 GiB; 2 cores each initially. Three independent apps per method:
SQL cross-join + row_number, and SQL EXACT NEAREST 6 BY DISTANCE.
Both use haversine in km and same restaurant filter (exact Restaurants category),
query-side partition hint (32; fixed for all configurations), and no cache.
NEAREST BY ranking uses a lexicographic struct (distance, self-priority, candidate ID):
self is always in the six, even when coordinates coincide; ties are broken by ID.
After removing self, both implementations keep exactly five other restaurants.
The query calculates per-restaurant means, per-ZIP means and global Pearson
using GROUPING SETS. The full collect action is timed; audits are outside timing.
Check all restaurant IDs unique, latitude/longitude and stars valid, all restaurants
represented, exactly five neighbors each. Results match within tolerance.
Select fastest method at 2 cores/executor, run 3 more apps each at 1 and 4
cores/executor (memory stays 3 GiB each; driver 2 GiB). Total 12 timed apps.
Store initial/final plans, JSON, task/shuffle/spill metrics, and event logs.
Pair counts: N^2 before filtering self, N(N-1) ordered non-self pairs;
6N rows from NEAREST before self-removal, 5N retained in either method.
If PARTIAL RESULTS, send archive; do not rerun repeatedly.
Spark 4.2.1 docs: https://spark.apache.org/docs/4.2.1/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.nearestByJoin.html
