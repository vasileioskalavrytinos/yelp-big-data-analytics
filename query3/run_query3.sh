#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
course="${1:?Provide course folder}"
mkdir -p results "$HOME/spark-events"
mem_kib=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)
if (( mem_kib < 12*1024*1024 )); then
    echo "WSL RAM is too low. Reapply the Query 1 WSL configuration."
    exit 1
fi
if ! jps | grep -qE ' Master$'; then
    start-master.sh --host 127.0.0.1 --port 7077 --webui-port 8080
fi
if ! jps | grep -qE ' Worker$'; then
    start-worker.sh --cores 8 --memory 10g spark://127.0.0.1:7077
fi
if ! jps | grep -qE ' HistoryServer$'; then
    start-history-server.sh
fi
config=(
    --master spark://127.0.0.1:7077
    --driver-memory 2g
    --executor-cores 1 --executor-memory 2g --total-executor-cores 4
    --conf spark.dynamicAllocation.enabled=false
    --conf spark.scheduler.minRegisteredResourcesRatio=1.0
    --conf spark.scheduler.maxRegisteredResourcesWaitingTime=60s
    --conf spark.eventLog.enabled=true
    --conf "spark.eventLog.dir=file://$HOME/spark-events"
    --conf spark.sql.session.timeZone=UTC
    --conf spark.sql.shuffle.partitions=200
)
run_one() {
    local api="$1" strat="$2" aqe="$3" rep="$4"
    local tag="${api}_${strat}_${aqe}_${rep}"
    local rc=0
    if [[ -f "results/$tag.json" ]] && python3 -c 'import json,sys; sys.exit(json.load(open(sys.argv[1])).get("status")!="ok")' "results/$tag.json"; then
        echo "Reusing $tag"
        return 0
    fi
    echo "=== QUERY 3 $api strategy=$strat AQE=$aqe repetition $rep ==="
    # Bound pathological failures; keep full stdout/stderr and the failure status.
    timeout --kill-after=20s 360s spark-submit "${config[@]}" query3.py "$api" "$strat" "$aqe" "$rep" >"results/$tag.log" 2>&1 || rc=$?
    printf '%s\n' "$rc" >"results/$tag.exit"
    if (( rc != 0 )); then
        echo "$tag FAILED (exit $rc); retaining evidence and continuing."
        tail -10 "results/$tag.log"
        # Allow standalone master to reclaim resources after a timeout.
        sleep 8
    else
        echo "$tag completed"
    fi
}
# Alternate configuration order across the independent repetitions.
orders=("df:auto sql:auto df:broadcast df:merge df:shuffle_hash" "df:shuffle_hash df:merge df:broadcast sql:auto df:auto" "df:merge df:auto df:shuffle_hash sql:auto df:broadcast")
for rep in 1 2 3; do
    for pair in ${orders[rep-1]}; do
        run_one "${pair%%:*}" "${pair##*:}" on "$rep"
    done
done
run_one diagnostics auto on 1
if ! best=$(python3 summarize.py select); then
    python3 summarize.py archive "$course"
    echo "QUERY 3 PARTIAL RESULTS: send the archive for review."
    exit 1
fi
read -r best_api best_strategy <<<"$best"
echo "=== FASTEST VERIFIED CONFIGURATION: $best_api $best_strategy ==="
for rep in 1 2 3; do
    run_one "$best_api" "$best_strategy" off "$rep"
done
if python3 summarize.py final "$course"; then
    echo "=== QUERY 3 COMPLETE ==="
else
    echo "QUERY 3 PARTIAL RESULTS: send the archive for review."
fi
