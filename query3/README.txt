Advanced DB Query 3
Run: bash run_query3.sh COURSE_FOLDER
4 executors x 1 core x 2 GiB; driver 2 GiB. Already configured by Q1.
Benchmarks: complete 5-statistic query, collect final cohort rows, no cache.
3 independent applications per configuration: DataFrame auto, SQL auto,
DataFrame BROADCAST/MERGE/SHUFFLE_HASH with AQE on. Select fastest median
among complete, identical-result runs with the intended actual user join.
Compare selected implementation with AQE off, 3 more applications.
Separate diagnostics application: source row counts and anomalous elite tokens;
formatted EXPLAIN ONLY for all SQL hint variants and DF SHUFFLE_REPLICATE_NL.
No nested-loop execution. Cartesian comparison estimate = review_rows * user_rows.
Business stars are joined left so missing businesses would not drop reviews;
missing business stars contribute null to mean difference. Elite token 20,20
is normalized to 2020; other malformed tokens cannot match a 4-digit year.
All user signup cohorts retained using full outer join of aggregate branches,
with zero review/no-review counts and null undefined averages.
The anti-join is unhinted and checks actual review user IDs, not user.review_count.
Failed forced strategies are documented, not silently discarded; each submitted
application is bounded to 360s plus 20s shutdown grace. End-to-end query time
excludes initial planning, includes full collect, no intermediate count timing.
Send query3_results.zip even if the script says PARTIAL RESULTS.
