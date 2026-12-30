"""Repeats the queries and jobs of a real event log, as if the application had run them again and again.
Usage: repeat_log.py LOG COPIES OUT_FOLDER
LOG is a file (plain or .zstd) or the folder of a rolling log, from Spark 2 or later. Each copy gets new IDs for its jobs,
stages, tasks, queries and accumulators, later times, and other metric values. What happened to executors is only in the
first copy. The result is a rolling log."""
import io
import json
import os
import pathlib
import random
import re
import sys
from multiprocessing import Pool

import zstandard

# About how much JSON goes into one file of the rolling log.
FILE_SIZE = 500_000_000
TIMES = ["Launch Time", "Finish Time", "Submission Time", "Completion Time", "time", "Getting Result Time"]
IDS = {
    "Job ID": "job", "Stage ID": "stage", "Task ID": "task", "executionId": "query", "rootExecutionId": "query",
    "accumulatorId": "accumulator", "ID": "accumulator",
}
METRICS = [
    "Executor Run Time", "Executor CPU Time", "JVM GC Time", "Result Size", "Shuffle Bytes Written", "Shuffle Write Time",
    "Peak Execution Memory", "Memory Bytes Spilled", "Disk Bytes Spilled", "Fetch Wait Time", "Bytes Read",
]
NUMBER = re.compile(r'"(%s)":(\d+)(?=[,}])' % "|".join([*IDS, *TIMES, *METRICS]))
# A stage's own parents are followed by "Details" or its accumulators. Other "Parent IDs" belong to RDDs.
STAGES = re.compile(r'("Stage IDs":\[|"Parent IDs":\[(?=[\d,]*\],"(?:Details|Accumulables|Submission Time)"))([\d,]+)\]')
QUERY = re.compile(r'"spark\.sql\.execution(\.root)?\.id":"(\d+)"')
UPDATES = re.compile(r"\[(\d+),(-?\d+)\]")
TIME = re.compile(r'"(?:Finish Time|Submission Time|Completion Time|time)":(\d+)')
STARTS = ("SparkListenerSQLExecutionStart", "SparkListenerJobStart")
ONCE = ("SparkListenerExecutor", "SparkListenerBlockManager", "SparkListenerEnvironment", "SparkListenerApplication",
        "SparkListenerNode", "SparkListenerResourceProfile", "SparkListenerLogStart", "SparkListenerUnpersist")


def name(line):
    start = line.find('"Event":')
    return line[start + 8 : start + 130].split('"')[1].rsplit(".", 1)[-1] if start >= 0 else ""


def read(log):
    files = [log]
    if log.is_dir():
        files = sorted(log.glob("events_*"), key=lambda file: int(file.name.split("_")[1]))
    for file in files:
        with open(file, "rb") as raw:
            if file.suffix == ".zstd":
                raw = zstandard.ZstdDecompressor().stream_reader(raw, read_across_frames=True)
            yield from (line.rstrip("\n") for line in io.TextIOWrapper(raw, encoding="utf8"))


def load(log):
    """Splits the log, and measures how far the IDs and times of the next copy have to move."""
    global head, body, tail, steps, span
    head, body, tail = [], [], []
    most = dict.fromkeys(IDS.values(), 0)
    first = last = None
    for line in read(pathlib.Path(log)):
        event = name(line)
        if event == "SparkListenerApplicationEnd":
            tail.append(line)
        elif not body and event not in STARTS:
            head.append(line)
        else:
            body.append((event, line))
            for key, value in NUMBER.findall(line):
                if key in IDS:
                    most[IDS[key]] = max(most[IDS[key]], int(value))
            if event == "SparkListenerDriverAccumUpdates":
                most["accumulator"] = max([most["accumulator"], *(int(one) for one, _ in UPDATES.findall(line))])
            times = [int(time) for time in TIME.findall(line) if int(time) > 1_000_000_000_000]
            if times:
                first, last = min([*times, first or times[0]]), max([*times, last or 0])
    steps = {kind: value + 1 for kind, value in most.items()}
    span = last - first + 1000


def repeat(event, line, copy, rng):
    def number(match):
        key, value = match[1], int(match[2])
        if key in IDS:
            value += copy * steps[IDS[key]]
        elif key in METRICS:
            value = int(value * rng.uniform(0.6, 1.6))
        elif value:
            value += copy * span
        return f'"{key}":{value}'

    line = NUMBER.sub(number, line)
    if event == "SparkListenerDriverAccumUpdates":
        return UPDATES.sub(lambda match: f"[{int(match[1]) + copy * steps['accumulator']},{match[2]}]", line)
    if event in ("SparkListenerJobStart", "SparkListenerStageSubmitted", "SparkListenerStageCompleted"):
        line = STAGES.sub(lambda m: m[1] + ",".join(str(int(i) + copy * steps["stage"]) for i in m[2].split(",")) + "]", line)
        line = QUERY.sub(lambda m: f'"spark.sql.execution{m[1] or ""}.id":"{int(m[2]) + copy * steps["query"]}"', line)
    return line


def write_file(job):
    number, copies, is_last, out, app, old = job
    size = tasks = 0
    with open(out / f"events_{number}_{app}.zstd", "wb") as file, zstandard.ZstdCompressor().stream_writer(file) as packed:

        def write(line):
            nonlocal size
            data = (line + "\n").encode()
            size += len(data)
            packed.write(data)

        # Spark begins each file with its version.
        for line in head if number == 1 else [line for line in head if name(line) == "SparkListenerLogStart"]:
            is_start = name(line) == "SparkListenerApplicationStart"
            write(line.replace(json.dumps(old), json.dumps(app)) if is_start and old else line)
        for copy in copies:
            rng = random.Random(copy)
            for event, line in body:
                if copy == 0:
                    write(line)
                elif not event.startswith(ONCE):
                    write(repeat(event, line, copy, rng))
                tasks += event == "SparkListenerTaskEnd"
        if is_last:
            for line in tail:
                write(re.sub(r'"Timestamp":(\d+)', lambda match: f'"Timestamp":{int(match[1]) + copies[-1] * span}', line))
    return size, tasks


def main(log, copies, target):
    load(log)
    start = next(json.loads(line) for line in head if name(line) == "SparkListenerApplicationStart")
    old, copies = start.get("App ID"), int(copies)
    app = f"{old or 'app'}-x{copies}"
    out = pathlib.Path(target) / f"eventlog_v2_{app}"
    out.mkdir(parents=True)
    (out / f"appstatus_{app}").touch()
    each = max(1, FILE_SIZE // sum(len(line) for _, line in body))
    groups = [range(first, min(first + each, copies)) for first in range(0, copies, each)]
    jobs = [(i + 1, group, i == len(groups) - 1, out, app, old) for i, group in enumerate(groups)]
    # The workers get what was read, as they are copies of this process.
    with Pool() as pool:
        done = pool.map(write_file, jobs, chunksize=1)
    queries = sum(event == "SparkListenerSQLExecutionStart" for event, _ in body) * copies
    count = sum(event == "SparkListenerJobStart" for event, _ in body) * copies
    print(f"{out}: {sum(size for size, _ in done) / 1e9:.1f} GB of JSON, {queries} queries, {count} jobs, "
          f"{sum(tasks for _, tasks in done)} tasks")


if __name__ == "__main__":
    main(*sys.argv[1:])
