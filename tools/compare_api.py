"""Asks two history servers for everything in Spark's REST API and lists each difference.
Usage: compare_api.py SPARK_URL OUR_URL [only this application, or - for what belongs to none] [--json FILE]
such as compare_api.py http://127.0.0.1:18080 http://127.0.0.1:18081
With --json it also writes all differences into the file, for `match.py`.
A few are no mistake of ours, such as how long a job has lasted that still runs. `match.py` has a list of those."""
import base64
import collections
import datetime
import io
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor

args = sys.argv[1:]
into = args.pop(args.index("--json") + 1) if "--json" in args else None
args = [arg for arg in args if arg != "--json"]
spark, ours = (url.rstrip("/") + "/api/v1/" for url in args[:2])
only = args[2] if len(args) > 2 else None
# How much of a value the file for `match.py` has.
LONGEST = 4000
QUANTILES = "quantiles=0.0,0.01,0.33,0.5,0.99,1.0"


def get(url):
    try:
        with urllib.request.urlopen(url, timeout=600) as response:
            if response.headers["Content-Type"] == "application/octet-stream":
                files = zipfile.ZipFile(io.BytesIO(response.read())).infolist()
                files = {file.filename: [file.file_size, file.CRC] for file in files}
                return response.status, {"name": response.headers["Content-Disposition"], "files": files}
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode(errors="replace")


# The pages show what is in these maps in the order of the API.
ORDERED = ("executorLogs", "attributes", "resources", "processLogs")


# How long something has lasted until now, with the field that has its start and the one that has its end.
LASTED = [("duration", "submissionTime", None), ("duration", "startTimestamp", "closeTimestamp"),
          ("executionTime", "startTimestamp", "finishTimestamp"), ("totalTime", "startTimestamp", "finishTimestamp")]
# How far the clocks of the servers can be from ours, in ms.
CLOCKS = 2000


class Attempt:
    """What is needed of an attempt of an application, to know whether a time that still runs is right."""

    def __init__(self, base, start):
        self.base, self.start = base, start
        self.updated = [self.last_look(server) for server in (spark, ours)]

    def last_look(self, server):
        """When this server last looked at the log, if that still grows."""
        info = get(server + self.base)[1]
        return (info["attempts"][0] if "attempts" in info else info)["lastUpdatedEpoch"]


def millis(value):
    """A time of the API, which has some as a number and some as text."""
    if type(value) is str:
        value = datetime.datetime.strptime(value.replace("GMT", "+0000"), "%Y-%m-%dT%H:%M:%S.%f%z").timestamp() * 1000
    return value


def start_of(one, key, attempt):
    """When something began that has not ended, if this field says how long it has lasted until now."""
    if key == "totalDuration" and one.get("id") == "driver" and attempt:
        return attempt.start  # the driver has the time of its application
    for name, start, end in LASTED:
        if key == name and start in one and (one[end] == 0 if end else one.get("status") == "RUNNING"):
            return millis(one[start])
    return None


def note(key, a, b, asked, attempt):
    """What the reviewed list needs to know about two numbers that differ. They still count as a difference.
    `asked` has when each server was asked, and when it had answered."""
    starts = [start_of(one, key, attempt) for one in (a, b)]
    if None not in starts and starts[0] == starts[1]:
        # Each server answers with its own time, so each number has to fit when that server was asked.
        if all(begin - CLOCKS <= start + one[key] <= end + CLOCKS for start, one, (begin, end) in zip(starts, (a, b), asked)):
            return ", until now"
    if key == "duration" and attempt and a.get("status") == b.get("status") == "RUNNING" and "launchTime" in a and a["launchTime"] == b.get("launchTime"):
        # A task lasts until the server last looked at the log. That is one moment, unless the log has grown meanwhile.
        ends = [millis(one["launchTime"]) + one["duration"] for one in (a, b)]
        if all(first <= round(end) <= attempt.last_look(server) for first, end, server in zip(attempt.updated, ends, (spark, ours))):
            return ", until the last look at the log"
    if key == "averageDuration" and a.get("runningQueries") and all(a[name] == b[name] for name in ("runningQueries", "totalQueries")):
        # Only those that still run make the average larger, by the time between the two answers.
        share = a["runningQueries"] / a["totalQueries"]
        least, most = asked[1][0] - asked[0][1] - CLOCKS, asked[1][1] - asked[0][0] + CLOCKS
        if least * share - 1 <= b[key] - a[key] <= most * share + 1:
            return ", until now"
    # Spark's server saves how many operations a session of Spark Connect has only every 100 ms by its own clock, and
    # when it ends. So for one that never ended, the number depends on how fast it reads the log. It is never too large.
    if key == "totalExecution" and a.get("finishTimestamp") == b.get("finishTimestamp") == 0 and a[key] <= b[key]:
        return ", of a session that never ended"
    return ""


def differences(at, a, b, asked, attempt):
    if type(a) is dict and type(b) is dict:
        # Spark's server reads a log that is still growing at other times than ours.
        growing = a.get("completed") is False
        for key in sorted(a.keys() | b.keys()):
            if growing and key.startswith("lastUpdated"):
                continue
            if key not in b:
                yield f"{at}.{key}", a[key], "(missing)"
            elif key not in a:
                yield f"{at}.{key}", "(missing)", b[key]
            elif type(a[key]) is type(b[key]) is int and a[key] != b[key]:
                yield f"{at}.{key}{note(key, a, b, asked, attempt)}", a[key], b[key]
            else:
                yield from differences(f"{at}.{key}", a[key], b[key], asked, attempt)
        if at.rsplit(".")[-1] in ORDERED and list(a) != list(b):
            yield f"{at} (order)", list(a), list(b)
    elif type(a) is list and type(b) is list and len(a) == len(b):
        for index, pair in enumerate(zip(a, b)):
            yield from differences(f"{at}[{index}]", *pair, asked, attempt)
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
    yield from table_paths(attempt)
    for sort in ("ID", "runtime", "-runtime", "DECREASING_RUNTIME"):
        for status in ("", "&status=failed", "&status=success&status=killed"):
            yield f"{attempt}/taskList?sortBy={sort}{status}"
            yield f"{attempt}/taskList?sortBy={sort}{status}&offset=3&length=5"


COLUMNS = """ID;Index;Attempt;Status;Locality Level;Executor ID;Host;Launch Time;Duration;Scheduler Delay
Task Deserialization Time;GC Time;Result Serialization Time;Getting Result Time;Peak Execution Memory
Accumulators;Input Size / Records;Output Size / Records;Shuffle Read Fetch Wait Time
Shuffle Read Size / Records;Shuffle Remote Reads;Shuffle Write Time;Shuffle Write Size / Records
Spill (Memory);Spill (Disk);Errors;Logs;Nonsense""".replace("\n", ";").split(";")


def table_paths(attempt):
    def path(**values):
        names = {"column": "columnNameToSort", "order": "order[0][dir]", "search": "search[value]"}
        values = {"numTasks": 1000, "column": "Index", "order": "asc", "start": 0, "length": 20} | values
        values = {names.get(name, name): value for name, value in values.items() if value is not None}
        return f"{attempt}/taskTable?{urllib.parse.urlencode(values)}"

    yield from (path(column=column, order=order) for column in COLUMNS for order in ("asc", "desc"))
    for text in "1 d 0.1 ms success any false 201 kib gmt utc mon exception nothing".split():
        yield path(search=text, start=1, length=3)
    yield from (path(**{name: value}) for name in ("numTasks", "column", "order", "start", "length") for value in (None, "x"))
    yield from (path(length=0), path(length=-1), path(start=3), path(search="s", length=-1), path(search="s", start=9999))


def sql_paths(base):
    yield from (f"{base}/sql", f"{base}/sql?details=false&planDescription=false")
    yield from (f"{base}/sql?offset=1&length=3", f"{base}/sql?offset=-1&length=2", f"{base}/sql/x")
    yield from (f"{base}/sql/{query}" for query in (*range(30), 999999, 99999999999999999999))
    table = f"{base}/sql/sqlTable"
    yield from (table, f"{table}?draw=3&start=1&length=2", f"{table}?length=-1&start=1", f"{table}?draw=x")
    yield from (f"{table}?{name}=x" for name in ("start", "length", "groupSubExecution"))
    for text in ("count", "COMPLETED", "fail", "1", "nothing"):
        yield f"{table}?search%5Bvalue%5D={text}"
        yield f"{table}?search[value]={text}&groupSubExecution=false&status=completed"
    columns = "id status description submissionTime duration totalTaskTime other".split()
    names = "&".join(f"columns[{index}][name]={name}" for index, name in enumerate(columns))
    for index in range(len(columns)):
        for more in ("", "&order[0][dir]=asc", "&order[0][dir]=desc&groupSubExecution=false&length=50"):
            yield f"{table}?{names}&order[0][column]={index}{more}"


def connect_paths(base):
    connect = f"{base}/connect"
    for kind in ("sessions", "operations"):
        yield from (f"{connect}/{kind}", f"{connect}/{kind}?offset=1&length=2", f"{connect}/{kind}?length=x")
    yield from (f"{connect}/sessions/x", f"{connect}/sessions/x?userId=", f"{connect}/sessions/x?userId=*")
    yield from (f"{connect}/operations/detail", f"{connect}/operations/detail?jobTag=x", connect)
    for session in get(f"{spark}{connect}/sessions")[1]:
        user = base64.urlsafe_b64encode(session["userId"].encode()).decode()
        yield from (f"{connect}/sessions/{session['sessionId']}?userId={text}" for text in (user, user.rstrip("=")))
    for operation in get(f"{spark}{connect}/operations")[1]:
        yield f"{connect}/operations/detail?jobTag={urllib.parse.quote(operation['jobTag'])}"


def app_paths(app, attempt):
    base = f"applications/{app['id']}"
    if "attemptId" in attempt:
        base += f"/{attempt['attemptId']}"
        yield base
    attempts[base] = Attempt(base, attempt["startTimeEpoch"])
    pages = "jobs stages executors allexecutors allmiscellaneousprocess storage/rdd environment holdstatus logs"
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
    yield from sql_paths(base)
    yield from connect_paths(base)
    for rdd in range(60):
        yield f"{base}/storage/rdd/{rdd}"


# Each attempt of an application, by its address.
attempts = {}


def all_paths():
    if only in (None, "-"):
        yield from server_paths()
    for app in get(f"{spark}applications?minDate=1960-01-01&minEndDate=1960-01-01")[1]:
        if only not in (None, app["id"]):
            continue
        yield f"applications/{app['id']}"
        yield from (f"applications/{app['id']}/{page}" for page in ("jobs", "77", "logs", "77/logs"))
        for attempt in app["attempts"]:
            yield from app_paths(app, attempt)


def server_paths():
    yield from ("applications", "applications?status=running", "applications?limit=2", "applications/nonsense", "applications/nonsense/logs")
    yield from (f"applications?{name}=2018-01-09" for name in ("minDate", "maxDate", "minEndDate", "maxEndDate"))
    yield "applications?minDate=yesterday"


def short(a, b):
    """Both values from shortly before their first difference, and whether something was left out."""
    if max(len(a), len(b)) <= LONGEST:
        return a, b, False
    first = next((at for at, pair in enumerate(zip(a, b)) if pair[0] != pair[1]), min(len(a), len(b)))
    begin = max(first - 200, 0)
    return a[begin:begin + LONGEST], b[begin:begin + LONGEST], True


def compare(path):
    asked, answers = [], []
    for server in (spark, ours):
        begin = time.time() * 1000
        answers.append(get(server + path))
        asked.append((begin, time.time() * 1000))
    (a, a_body), (b, b_body) = answers
    if a != b:
        return path, [("status", a, b)]
    if a >= 400 and a_body.startswith("<html"):
        return path, []  # the web framework's own page
    parts = path.split("?")[0].split("/")
    attempt = next((attempts[base] for base in ("/".join(parts[:3]), "/".join(parts[:2])) if base in attempts), None)
    return path, list(differences("", a_body, b_body, asked, attempt))


paths = list(dict.fromkeys(all_paths()))
with ThreadPoolExecutor(4) as pool:
    results = list(pool.map(compare, paths))
bad = [(path, found) for path, found in results if found]
for path, found in bad:
    print(f"{path}: {len(found)} differences")
    for at, a, b in found[:4]:
        print(f"  {at or 'whole answer'}\n    Spark: {str(a)[:160]}\n    ours:  {str(b)[:160]}")
if into:
    # As JSON, because 1 and "1" are not the same.
    every = [(path, at, *short(*(json.dumps(value, ensure_ascii=False) for value in (a, b)))) for path, found in bad for at, a, b in found]
    found = [{"path": f"/api/v1/{path}", "what": at or "whole answer", "spark": a, "ours": b, "cut": cut} for path, at, a, b, cut in every]
    with open(into, "w") as file:
        json.dump({"checked": len(paths), "found": found}, file)
fields = collections.Counter(at.rsplit(".", 1)[-1] for _, found in bad for at, _, _ in found)
print(f"{len(paths)} requests, {len(bad)} with differences", dict(fields.most_common(20)))
sys.exit(bool(bad))
