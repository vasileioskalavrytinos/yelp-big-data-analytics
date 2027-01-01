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
    --executor-memory 3g
    --conf spark.dynamicAllocation.enabled=false
    --conf spark.scheduler.minRegisteredResourcesRatio=1.0
    --conf spark.scheduler.maxRegisteredResourcesWaitingTime=60s
    --conf spark.eventLog.enabled=true
    --conf "spark.eventLog.dir=file://$HOME/spark-events"
    --conf spark.sql.session.timeZone=UTC
    --conf spark.sql.shuffle.partitions=200
)
run_one() {
    local method="$1" cores="$2" rep="$3"
    local tag="${method}_c${cores}_${rep}"
    local rc=0
    if [[ -f "results/$tag.json" ]] && python3 -c 'import json,sys; sys.exit(json.load(open(sys.argv[1])).get("status")!="ok")' "results/$tag.json"; then
        echo "Reusing $tag"
        return 0
    fi
    echo "=== QUERY 4 $method 2 executors x $cores cores repetition $rep ==="
    timeout --kill-after=20s 900s spark-submit "${config[@]}" --executor-cores "$cores" --total-executor-cores "$((2*cores))" query4.py "$method" "$cores" "$rep" >"results/$tag.log" 2>&1 || rc=$?
    printf '%s\n' "$rc" >"results/$tag.exit"
    if (( rc != 0 )); then
        echo "$tag FAILED (exit $rc); collecting partial results."
        tail -20 "results/$tag.log"
        python3 summarize.py archive "$course"
        return 1
    fi
    echo "$tag completed"
}
orders=("window nearest" "nearest window" "window nearest")
for rep in 1 2 3; do
    for method in ${orders[rep-1]}; do
        if ! run_one "$method" 2 "$rep"; then
            echo "QUERY 4 PARTIAL RESULTS: send the archive for review."
            exit 1
        fi
    done
done
if ! best=$(python3 summarize.py select); then
    python3 summarize.py archive "$course"
    echo "QUERY 4 PARTIAL RESULTS: send the archive for review."
    exit 1
fi
echo "=== FASTEST VERIFIED EXACT METHOD: $best ==="
orders=("1 4" "4 1" "1 4")
for rep in 1 2 3; do
    for cores in ${orders[rep-1]}; do
        if ! run_one "$best" "$cores" "$rep"; then
            echo "QUERY 4 PARTIAL RESULTS: send the archive for review."
            exit 1
        fi
    done
done
if python3 summarize.py final "$course"; then
    echo "=== QUERY 4 COMPLETE ==="
else
    echo "QUERY 4 PARTIAL RESULTS: send the archive for review."
fi
