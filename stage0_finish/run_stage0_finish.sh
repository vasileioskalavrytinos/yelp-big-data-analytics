#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
course="${1:?Provide course folder path}"
acs="$course/acs_zcta.csv"
if [[ ! -f "$acs" ]]; then
    echo "Missing file: $acs"
    exit 1
fi
mkdir -p results "$HOME/spark-events" "$HOME/yelp_data"
{
    echo "=== WSL hardware and OS ==="
    lscpu
    free -h
    df -h "$HOME/yelp_data" /mnt/c
    cat /etc/os-release
    uname -r
    echo "=== Java / Python ==="
    java -version
    python3 --version
    echo "=== Physical Windows RAM (bytes), when available ==="
    if command -v powershell.exe >/dev/null 2>&1; then
        powershell.exe -NoProfile -Command '(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory' || true
    fi
} > results/hardware.txt 2>&1
python3 get_glove.py "$course"
cp "$acs" "$HOME/yelp_data/acs_zcta.csv"
if ! jps | grep -qE ' Master$'; then
    start-master.sh --host 127.0.0.1 --port 7077 --webui-port 8080
fi
if ! jps | grep -qE ' Worker$'; then
    start-worker.sh --cores 6 --memory 6g spark://127.0.0.1:7077
fi
if ! jps | grep -qE ' HistoryServer$'; then
    start-history-server.sh
fi
spark-submit --master spark://127.0.0.1:7077 --driver-memory 2g \
    --executor-cores 2 --executor-memory 2g --total-executor-cores 2 \
    --conf spark.eventLog.enabled=true --conf "spark.eventLog.dir=file://$HOME/spark-events" \
    --conf spark.sql.session.timeZone=UTC prepare_secondary.py \
    "$HOME/yelp_data/glove.6B.100d.txt" "$HOME/yelp_data/acs_zcta.csv" 2>&1 | tee results/preparation_secondary.log
python3 archive_results.py "$course"
echo "=== STAGE 0 FINISH COMPLETE ==="
