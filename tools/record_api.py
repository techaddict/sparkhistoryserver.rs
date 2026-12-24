"""Saves a Spark history server's answers about one application, one request per line.
Adds to the file. Usage: record_api.py SPARK_URL APP_ID OUT_FILE [more]
With "more", it asks for SQL queries, Spark Connect and task tables too, and for less of each stage."""
import json
import sys
import urllib.error
import urllib.parse
import urllib.request

url, app, out = sys.argv[1:4]
more = sys.argv[4:] == ["more"]
base = f"applications/{app}"


def get(path):
    with urllib.request.urlopen(f"{url.rstrip('/')}/api/v1/{path}", timeout=60) as response:
        return json.loads(response.read())


def sql_paths():
    queries = [query["id"] for query in get(f"{base}/sql?details=false")]
    yield f"{base}/sql?planDescription=false&details=false"
    yield f"{base}/sql?planDescription=false&offset=2&length=2"
    yield from (f"{base}/sql/{query}?planDescription=false" for query in queries)
    yield from (f"{base}/sql/{query}?details=false" for query in queries[:2])
    names = "id status description submissionTime duration totalTaskTime".split()
    columns = "&".join(f"columns[{index}][name]={name}" for index, name in enumerate(names))
    for index in range(len(names)):
        yield f"{base}/sql/sqlTable?{columns}&order[0][column]={index}&order[0][dir]=asc&length=4"
    yield f"{base}/sql/sqlTable?groupSubExecution=false&length=5&start=3"
    yield f"{base}/sql/sqlTable?search[value]=count&length=3"
    yield f"{base}/sql/sqlTable?status=failed"


def table_paths(attempt):
    table = f"{attempt}/taskTable?numTasks=500&start=1&length=3"
    for column in ("Index", "Launch Time", "Duration", "Scheduler Delay", "Accumulators", "Errors"):
        yield f"{table}&columnNameToSort={column.replace(' ', '%20')}&order[0][dir]=desc"
    for text in ("ms", "kib", "failed", "utc"):
        yield f"{table}&columnNameToSort=ID&order[0][dir]=asc&search[value]={text}"


def connect_paths():
    sessions, operations = get(f"{base}/connect/sessions"), get(f"{base}/connect/operations")
    yield from (f"{base}/connect/sessions", f"{base}/connect/operations?offset=1&length=3")
    yield from (f"{base}/connect/sessions/{session['sessionId']}?userId=" for session in sessions)
    tags = (urllib.parse.quote(operation["jobTag"]) for operation in operations)
    yield from (f"{base}/connect/operations/detail?jobTag={tag}" for tag in tags)


paths = [base, f"{base}/stages?details=true&withSummaries=true&taskStatus=failed"]
pages = "jobs stages executors allexecutors storage/rdd environment"
paths += [f"{base}/{page}" for page in pages.split()]
paths += [f"{base}/storage/rdd/{rdd['id']}" for rdd in get(f"{base}/storage/rdd")]
if more:
    paths += [*sql_paths(), *connect_paths()]
stages = [stage for stage in get(f"{base}/stages") if stage["status"] != "SKIPPED"]
for stage in stages[::9] if more else stages:
    attempt = f"{base}/stages/{stage['stageId']}/{stage['attemptId']}"
    paths += [f"{attempt}?details=false", f"{attempt}/taskSummary"]
    paths += [f"{attempt}/taskList?length=100&sortBy=-runtime"]
    if more:
        paths += table_paths(attempt)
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
