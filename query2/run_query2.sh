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
)
orders=("df sql" "sql df" "df sql")
for rep in 1 2 3; do
    for api in ${orders[rep-1]}; do
        tag="${api}_${rep}"
        if [[ -f "results/$tag.json" ]] && python3 -c 'import json,sys; sys.exit(json.load(open(sys.argv[1])).get("status")!="ok")' "results/$tag.json"; then
            echo "Reusing $tag"
            continue
        fi
        echo "=== QUERY 2 $api repetition $rep ==="
        if ! spark-submit "${config[@]}" query2.py "$api" "$rep" >"results/$tag.log" 2>&1; then
            tail -35 "results/$tag.log"
            python3 summarize.py "$course" || true
            exit 1
        fi
        echo "$tag completed"
    done
done
python3 summarize.py "$course" | tee results/summary.txt
echo "=== QUERY 2 COMPLETE ==="
