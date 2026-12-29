"""Changes the event logs of two running history servers, and compares what they show after each step.
Usage: compare_live.py SPARK_URL OUR_URL FOLDER
The only differences must be those of a deleted log: Spark forgets the application until it has a new log, and we
keep its history file.
FOLDER is the empty folder of event logs of both. Both need spark.history.fs.update.interval 1s."""
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

spark, ours = (url.rstrip("/") for url in sys.argv[1:3])
folder = sys.argv[3]
assert not os.listdir(folder), f"{folder} is not empty"
APP = "app-live"
PAGES = ["/", "/?showIncomplete=true", f"/history/{APP}/jobs/", f"/history/{APP}/environment/"]
API = ["", f"/{APP}", f"/{APP}/jobs", f"/{APP}/stages", f"/{APP}/executors", f"/{APP}/environment"]


def event(name, **fields):
    more = {key.replace("_", " "): value for key, value in fields.items()}
    # Without spaces, as Spark finds some events by how the line starts.
    return json.dumps({"Event": f"SparkListener{name}", **more}, separators=(",", ":")) + "\n"


def start(app=APP):
    begin = event("ApplicationStart", App_Name="live", App_ID=app, Timestamp=1_798_000_000_000, User="u")
    environment = {"JVM Information": {"Java Home": "/java"}, "Spark Properties": {"spark.a": "b"}, "Hadoop Properties": {},
                   "System Properties": {}, "Metrics Properties": {}, "Classpath Entries": {}}
    return event("LogStart", Spark_Version="4.0.0") + event("EnvironmentUpdate", **environment) + begin


def jobs(numbers):
    text = ""
    for number in numbers:
        time = 1_798_000_001_000 + number
        text += event("JobStart", Job_ID=number, Submission_Time=time, Stage_Infos=[], Stage_IDs=[], Properties={})
        text += event("JobEnd", Job_ID=number, Completion_Time=time + 5, Job_Result={"Result": "JobSucceeded"})
    return text


END = event("ApplicationEnd", Timestamp=1_798_000_009_000)


def write(name, text, how="w"):
    os.makedirs(os.path.dirname(f"{folder}/{name}"), exist_ok=True)
    with open(f"{folder}/{name}", how) as file:
        file.write(text)


def get(url):
    try:
        with urllib.request.urlopen(url, timeout=60) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def without_now(value):
    """Hides times that are now, as the two servers look at different times."""
    if isinstance(value, dict):
        return {key: without_now(one) for key, one in value.items()}
    if isinstance(value, list):
        return [without_now(one) for one in value]
    if isinstance(value, int) and abs(value / 1000 - time.time()) < 3600:
        return "now"
    return "now" if isinstance(value, str) and value.startswith(time.strftime("%Y-%m-%dT%H", time.gmtime())) else value


def shown(server):
    """What both must show alike."""
    result = {}
    for path in PAGES + [f"/api/v1/applications{path}" for path in API]:
        status, text = get(server + path)
        if status != 200:
            found = ""
        elif "/api/" in path:
            found = without_now(json.loads(text))
        else:
            # Only what the steps change. compare_pages.py compares all of a page.
            words = r"No (?:in)?completed? applications|history-summary|currently being processed|Completed Jobs|spark\.a|last-updated"
            found = sorted(set(re.findall(words, text)))
        result[path] = status, found
    return result


def rename(old, new):
    os.rename(f"{folder}/{old}", f"{folder}/{new}")


rolling = f"eventlog_v2_{APP}"
STEPS = [
    ("nothing", lambda: None),
    ("an empty log", lambda: write(f"{APP}.inprogress", "")),
    ("the start of a log", lambda: write(f"{APP}.inprogress", start())),
    ("a job", lambda: write(f"{APP}.inprogress", jobs([0]), "a")),
    ("half a line", lambda: write(f"{APP}.inprogress", jobs([1])[:50], "a")),
    ("the rest of it", lambda: write(f"{APP}.inprogress", jobs([1])[50:], "a")),
    ("the end", lambda: write(f"{APP}.inprogress", END, "a")),
    ("the last name", lambda: rename(f"{APP}.inprogress", APP)),
    ("a longer log with the same name", lambda: write(APP, start() + jobs([0, 1, 2]) + END)),
    ("another application", lambda: write("other", start("app-other") + END)),
    ("a log that is none", lambda: write("bad", "{\n")),
    ("a hidden file", lambda: write(".hidden", start("app-hidden") + END)),
    ("the log is deleted", lambda: os.remove(f"{folder}/{APP}")),
    ("a folder with only a status", lambda: write(f"{rolling}/appstatus_{APP}.inprogress", "")),
    ("its first file", lambda: write(f"{rolling}/events_1_{APP}", start() + jobs([0]))),
    ("its second file", lambda: write(f"{rolling}/events_2_{APP}", jobs([1]))),
    ("a compacted file", lambda: write(f"{rolling}/events_1_{APP}.compact", start() + jobs([0]))),
    ("its end", lambda: write(f"{rolling}/events_2_{APP}", END, "a")),
    ("its last status", lambda: rename(f"{rolling}/appstatus_{APP}.inprogress", f"{rolling}/appstatus_{APP}")),
]
bad = 0
for name, step in STEPS:
    step()
    # Both have looked again after this, and converted what they found.
    time.sleep(3.5)
    first, second = shown(spark), shown(ours)
    different = [path for path in first if first[path] != second[path]]
    bad += bool(different)
    print(f"{name}: {'the same' if not different else ''}", flush=True)
    for path in different:
        texts = str(first[path]), str(second[path])
        at = next((at for at, pair in enumerate(zip(*texts)) if pair[0] != pair[1]), 0)
        print(f"  {path}\n    Spark {texts[0][max(at - 40, 0):at + 100]}\n    ours  {texts[1][max(at - 40, 0):at + 100]}")
sys.exit(bool(bad))
