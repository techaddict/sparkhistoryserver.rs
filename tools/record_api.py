"""Saves a Spark history server's answers about one application, one request per line.
Adds to the file. Usage: record_api.py SPARK_URL APP_ID OUT_FILE"""
import json
import sys
import urllib.error
import urllib.request

url, app, out = sys.argv[1:4]
base = f"applications/{app}"


def get(path):
    with urllib.request.urlopen(f"{url.rstrip('/')}/api/v1/{path}", timeout=60) as response:
        return json.loads(response.read())


paths = [base, f"{base}/stages?details=true&withSummaries=true&taskStatus=failed"]
pages = "jobs stages executors allexecutors storage/rdd environment"
paths += [f"{base}/{page}" for page in pages.split()]
paths += [f"{base}/storage/rdd/{rdd['id']}" for rdd in get(f"{base}/storage/rdd")]
for stage in get(f"{base}/stages"):
    if stage["status"] == "SKIPPED":
        continue
    attempt = f"{base}/stages/{stage['stageId']}/{stage['attemptId']}"
    paths += [f"{attempt}?details=false", f"{attempt}/taskSummary"]
    paths += [f"{attempt}/taskList?length=100&sortBy=-runtime"]
count = 0
with open(out, "a") as file:
    for path in paths:
        try:
            answer = get(path)
        except urllib.error.HTTPError:  # a stage without a successful task has no summary
            continue
        file.write(json.dumps({"request": path, "answer": answer}, separators=(",", ":")) + "\n")
        count += 1
print(f"{count} answers")
