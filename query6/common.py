import json
import time
import urllib.request
from urllib.parse import urlsplit

def read_rest(sc, resource):
    base = sc.uiWebUrl
    if not base:
        raise RuntimeError("Spark UI disabled")
    port = urlsplit(base).port or 80
    # The driver is running locally. Fall back to its published UI address.
    urls = [f"http://127.0.0.1:{port}", base.rstrip("/")]
    error = None
    for url in dict.fromkeys(urls):
        try:
            with urllib.request.urlopen(f"{url}/api/v1/applications/{sc.applicationId}/{resource}", timeout=5) as r:
                return json.load(r)
        except Exception as exc:
            error = exc
    raise RuntimeError(f"Unable to read Spark UI {resource}: {error}")

def wait_for_executors(sc, cores, count):
    for _ in range(90):
        executors = read_rest(sc, "executors")
        active = [e for e in executors if e["id"] != "driver" and e.get("isActive", True)]
        if len(active) == count and all(e.get("totalCores") == cores for e in active):
            return active
        time.sleep(1)
    raise RuntimeError(f"Expected {count} active executors with {cores} cores each, found {active}")

def save_json(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
    tmp.replace(path)

def actual_stage_summary(sc):
    stages = read_rest(sc, "stages")
    return [{k: s.get(k) for k in (
        "stageId", "attemptId", "status", "name", "numTasks", "numCompleteTasks",
        "numFailedTasks", "inputBytes", "shuffleReadBytes", "shuffleWriteBytes",
        "memoryBytesSpilled", "diskBytesSpilled", "inputRecords", "shuffleReadRecords",
        "shuffleWriteRecords", "executorRunTime", "executorCpuTime")} for s in stages]

