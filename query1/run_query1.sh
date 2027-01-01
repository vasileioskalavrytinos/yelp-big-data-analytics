#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
course="${1:?Provide course folder}"
mkdir -p results "$HOME/spark-events"
mem_kib=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)
if (( mem_kib < 12*1024*1024 )); then
    echo "WSL RAM is too low. Run configure_wsl.py, shut down WSL from PowerShell, reopen Ubuntu."
    exit 1
fi
if (( $(nproc) < 8 )); then
    echo "Expected 8 logical processors. Check WSL config."
    exit 1
fi
# All previous Spark apps are finished. Restart worker with enough scheduler capacity.
if jps | grep -qE ' Worker$'; then
    stop-worker.sh
fi
if ! jps | grep -qE ' Master$'; then
    start-master.sh --host 127.0.0.1 --port 7077 --webui-port 8080
fi
start-worker.sh --cores 8 --memory 10g spark://127.0.0.1:7077
if ! jps | grep -qE ' HistoryServer$'; then
    start-history-server.sh
fi
free -h | tee results/runtime_memory.txt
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
)
# Interleave methods, rotate first run in each repeat.
orders=("df:off sql:on df:on sql:off" "sql:off df:on sql:on df:off" "df:on sql:off df:off sql:on")
for rep in 1 2 3; do
    for mode in ${orders[rep-1]}; do
        api="${mode%:*}"; cache="${mode#*:}"
        tag="${api}_${cache}_${rep}"
        # Reuse completed successful runs if a later run failed.
        if [[ -f "results/$tag.json" ]] && python3 -c 'import json,sys; sys.exit(json.load(open(sys.argv[1])).get("status")!="ok")' "results/$tag.json"; then
            echo "Reusing $tag"
            continue
        fi
        echo "=== QUERY 1 $api cache=$cache repetition $rep ==="
        if ! spark-submit "${config[@]}" query1.py "$api" "$cache" "$rep" >"results/$tag.log" 2>&1; then
            tail -35 "results/$tag.log"
            python3 summarize.py "$course" || true
            exit 1
        fi
        echo "$tag completed"
    done
done
# This is a qualitative cache-capacity probe, not a timed comparison.
echo "=== FULL REVIEW CACHE PROBE (may spill to disk) ==="
if [[ ! -f results/full_on_1.json ]]; then
    if ! timeout --kill-after=30s 600s spark-submit "${config[@]}" query1.py full on 1 >results/full_on_1.log 2>&1; then
        echo "Full-cache probe failed or timed out; logs retained."
        tail -15 results/full_on_1.log
        # Spark should release executors when the driver exits.
    fi
fi
python3 summarize.py "$course" | tee results/summary.txt
echo "=== QUERY 1 COMPLETE ==="
