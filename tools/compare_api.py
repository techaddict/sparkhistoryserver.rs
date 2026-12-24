"""Asks two history servers for everything in Spark's REST API and lists each difference.
Usage: compare_api.py SPARK_URL OUR_URL, such as http://127.0.0.1:18080 http://127.0.0.1:18081"""
import collections
import json
import sys
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

spark, ours = (url.rstrip("/") + "/api/v1/" for url in sys.argv[1:3])
QUANTILES = "quantiles=0.0,0.01,0.33,0.5,0.99,1.0"


def get(url):
    try:
        with urllib.request.urlopen(url, timeout=60) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode(errors="replace")


def differences(at, a, b):
    if type(a) is dict and type(b) is dict:
        for key in sorted(a.keys() | b.keys()):
            if key not in b:
                yield f"{at}.{key}", a[key], "(missing)"
            elif key not in a:
                yield f"{at}.{key}", "(missing)", b[key]
            else:
                yield from differences(f"{at}.{key}", a[key], b[key])
    elif type(a) is list and type(b) is list and len(a) == len(b):
        for index, pair in enumerate(zip(a, b)):
            yield from differences(f"{at}[{index}]", *pair)
    elif type(a) is not type(b) or a != b:
        yield at, a, b


def stage_paths(base, stage):
    one = f"{base}/stages/{stage['stageId']}"
    attempt = f"{one}/{stage['attemptId']}"
    yield from (one, f"{one}?details=false", f"{one}?withSummaries=true&{QUANTILES}", attempt)
    yield from (f"{one}?taskStatus={status}" for status in ("failed", "running", "unknown"))
    yield f"{attempt}?withSummaries=true&details=false"
    yield from (f"{attempt}/taskSummary", f"{attempt}/taskSummary?{QUANTILES}")
    yield f"{attempt}/taskList"
    yield f"{attempt}/taskList?length=100000"
    for sort in ("ID", "runtime", "-runtime", "DECREASING_RUNTIME"):
        for status in ("", "&status=failed", "&status=success&status=killed"):
            yield f"{attempt}/taskList?sortBy={sort}{status}"
            yield f"{attempt}/taskList?sortBy={sort}{status}&offset=3&length=5"


def app_paths(app, attempt):
    base = f"applications/{app['id']}"
    if "attemptId" in attempt:
        base += f"/{attempt['attemptId']}"
        yield base
    pages = "jobs stages executors allexecutors allmiscellaneousprocess storage/rdd environment holdstatus"
    yield from (f"{base}/{page}" for page in pages.split())
    yield from (f"{base}/jobs?status={status}" for status in ("running", "succeeded", "failed", "nonsense"))
    for status in ("active", "complete", "failed", "pending", "skipped", "nonsense"):
        yield f"{base}/stages?status={status}"
    yield f"{base}/stages?details=true"
    yield f"{base}/stages?details=true&taskStatus=failed&withSummaries=true"
    yield from (f"{base}/jobs/999999", f"{base}/stages/999999", f"{base}/storage/rdd/999999")
    yield from (f"{base}/jobs/x", f"{base}/storage/rdd/x", f"{base}/stages/x", f"{base}/stages/0/0/x", f"{base}/jobs/0/x", f"{base}/nonsense", f"{base}/executors/1/threads", f"{base}/executors/x/threads")
    yield from (f"{base}/jobs/{job['jobId']}" for job in get(f"{spark}{base}/jobs")[1])
    for stage in get(f"{spark}{base}/stages")[1]:
        yield from stage_paths(base, stage)
    for rdd in range(60):
        yield f"{base}/storage/rdd/{rdd}"


def all_paths():
    yield from ("applications", "applications?status=running", "applications?limit=2", "applications/nonsense")
    yield from (f"applications?{name}=2018-01-09" for name in ("minDate", "maxDate", "minEndDate", "maxEndDate"))
    yield "applications?minDate=yesterday"
    for app in get(f"{spark}applications")[1]:
        yield f"applications/{app['id']}"
        yield from (f"applications/{app['id']}/{page}" for page in ("jobs", "77"))
        for attempt in app["attempts"]:
            yield from app_paths(app, attempt)


def compare(path):
    (a, a_body), (b, b_body) = get(spark + path), get(ours + path)
    if a != b:
        return path, [("status", a, b)]
    if a == 404 and a_body.startswith("<html"):
        return path, []  # the web framework's own page
    return path, list(differences("", a_body, b_body))


paths = list(dict.fromkeys(all_paths()))
with ThreadPoolExecutor(4) as pool:
    results = list(pool.map(compare, paths))
bad = [(path, found) for path, found in results if found]
for path, found in bad:
    print(f"{path}: {len(found)} differences")
    for at, a, b in found[:4]:
        print(f"  {at or 'whole answer'}\n    Spark: {str(a)[:160]}\n    ours:  {str(b)[:160]}")
fields = collections.Counter(at.rsplit(".", 1)[-1] for _, found in bad for at, _, _ in found)
print(f"{len(paths)} requests, {len(bad)} with differences", dict(fields.most_common(20)))
sys.exit(bool(bad))
