Stage 0 — Yelp preparation and benchmarks

Run in Ubuntu (WSL), after exiting the interactive PySpark shell:
  bash run_stage0_yelp.sh

Inputs: ~/yelp_data/yelp_academic_dataset_{business,review,user}.json
Outputs: ~/yelp_data/parquet_explicit/{business,review,user}
The earlier experimental Parquet files in ~/yelp_data/parquet are preserved.

The scripts validate raw line counts and corresponding Parquet row counts, use
explicit schemas, parse business attributes and hours into VARIANT, and
partition reviews by year. The data are not included in this archive.
Nine benchmark applications are submitted (three per input format). Each
uses one executor with two cores and 2 GiB heap, plus a 2 GiB driver.
Timing includes reading/planning and the collect action, but not Spark
application startup or plan printing. The collect-only timings are separately
recorded. Application event logs are saved to ~/spark-events.
The results/ directory contains raw timing results, physical plans, counts,
sizes and a summary CSV. For the later queries use parquet_explicit.

GloVe and ACS preparation will be added separately.
