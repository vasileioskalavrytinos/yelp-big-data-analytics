Advanced DB Query 5
Run bash run_query5.sh COURSE_FOLDER from Ubuntu. Reuses master/worker/history server.
9 applications: three repetitions each of 1x4 cores/8 GiB, 2x2 cores/4 GiB,
4x1 core/2 GiB. Constant 4 total executor cores and 8 GiB executor heap;
driver 2 GiB, AQE on, 200 shuffle partitions, no cache.
One full SQL collect contains ZIP metrics and 3 correlation groups.
Restaurants: currently open in dataset, exact Restaurants category token.
Use ZIP string and >=20 open restaurants, inner join valid ACS estimates
(nonnegative income and strictly positive population). Keep topcoded 250001.
Restaurant count includes all qualifying restaurants regardless of missing attributes.
Price: valid integer 1..4 only. Weekly hours: VARIANT exploded into named days;
overnight/equal closing time adds 24h. Missing days = closed, but entire unknown
schedule (no valid days) or malformed supplied day = null (excluded from average).
Average stars across individual reviews in 2017–2019, not per-business averages.
Review ZIP with no reviews stays in results, avg null. Pearson uses pairwise-complete
ZIPs, try_divide with population covariance / product of population stddevs;
undefined zero variance remains null. Independently validate Pearson in Python.
Choose top/bottom ten among eligible ZIPs; tie break ascending ZCTA. 
Audits outside timed collect: count ZIPs/businesses excluded for missing ACS match,
negative estimates, zero population, null estimates; all-restaurant and >=20-restaurant
subsets; count top-coded estimates; inspect schemas with schema_of_variant_agg.
Output includes rows, correlations, bottom/top lists, audits, plans, metrics and logs.
Send query5_results.zip even if PARTIAL RESULTS.
