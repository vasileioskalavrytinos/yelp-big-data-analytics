#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
mkdir -p results "$HOME/spark-events"
# These scripts do not start a second Master/Worker if one is already active.
if ! jps | grep -qE ' Master$'; then
    start-master.sh --host 127.0.0.1 --port 7077 --webui-port 8080
fi
if ! jps | grep -qE ' Worker$'; then
    start-worker.sh --cores 6 --memory 6g spark://127.0.0.1:7077
fi
if ! jps | grep -qE ' HistoryServer$'; then
    start-history-server.sh
fi
config=(
    --master spark://127.0.0.1:7077
    --driver-memory 2g
    --executor-cores 2
    --executor-memory 2g
    --total-executor-cores 2
    --conf "spark.eventLog.enabled=true"
    --conf "spark.eventLog.dir=file://$HOME/spark-events"
    --conf "spark.sql.session.timeZone=UTC"
)

echo "=== Preparing Yelp with explicit schema ==="
spark-submit "${config[@]}" prepare_yelp.py 2>&1 | tee results/preparation.log

# Rotate the order to reduce systematic run-order bias. Each submission is a new application.
orders=("json_inferred json_explicit parquet" "json_explicit parquet json_inferred" "parquet json_inferred json_explicit")
for i in 1 2 3; do
    for method in ${orders[i-1]}; do
        echo "=== $method repetition $i of 3 ==="
        spark-submit "${config[@]}" benchmark_yelp.py "$method" "$i" 2>&1 | tee "results/${method}_${i}.log"
    done
done
python3 summarize.py | tee results/summary.txt
