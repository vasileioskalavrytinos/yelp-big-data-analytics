Advanced DB Query 2
Run bash run_query2.sh COURSE_FOLDER in Ubuntu after completing Query 1.
Four executors (one core, 2 GiB heap each) and 2 GiB driver.
Three fresh runs per API; no cache, no forced join hints. Wall-clock time around collect.
DataFrame and SQL use identical filters and ranking rules. Each review counts in all
distinct, nonempty categories of its business. Eligible states are based on ALL
business rows, not just open businesses or businesses with reviews. No year restriction.
At least 500 reviews per state-category; rank by descending avg stars, then count,
then ascending category only to break exact residual ties deterministically.
pct_5_stars is the percentage among reviews of that state-category.
Results, both initial/final physical plans, stage metrics and event logs are captured.
Upload query2_results.zip in the course folder. Raw data is not included.
