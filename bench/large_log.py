"""Repeats a small event log into a large rolling one, with new IDs, times and metric values.
Usage: large_log.py SEED_LOG_FOLDER COPIES OUT_FOLDER   (180 copies give about 34 GB of JSON)"""
import glob
import io
import os
import random
import re
import sys
from multiprocessing import Pool

import zstandard

APP = "app-bigbench-0001"
COPIES_PER_FILE = 4
MIN_COPY_SPAN_MS = 70_000
TIMES = {"Launch Time", "Finish Time", "Submission Time", "Completion Time", "time", "Getting Result Time"}
METRICS = [
    "Executor Run Time", "Executor CPU Time", "Executor Deserialize Time", "Executor Deserialize CPU Time",
    "JVM GC Time", "Result Size", "Shuffle Bytes Written", "Shuffle Write Time", "Peak Execution Memory",
]
IDS = ["Job ID", "Stage ID", "Task ID", "executionId", "rootExecutionId"]
NUMBER = re.compile(r'"(%s)":(\d+)' % "|".join(IDS + sorted(TIMES) + METRICS))
# A stage's own parents are followed by "Details". Other "Parent IDs" belong to RDDs.
STAGE_IDS = re.compile(r'("Stage IDs":\[|"Parent IDs":\[(?=[\d,]*\],"Details"))([\d,]*)\]')
FINISHED = re.compile(r'"(?:Finish Time|Submission Time|Completion Time|time)":(\d+)')
SQL_ID = re.compile(r'"spark\.sql\.execution(\.root)?\.id":"(\d+)"')


def read_seed(folder):
    files = glob.glob(f"{folder}/events_*.zstd")
    files.sort(key=lambda path: int(re.search(r"events_(\d+)", path)[1]))
    lines = []
    for path in files:
        with open(path, "rb") as raw:
            reader = zstandard.ZstdDecompressor().stream_reader(raw, read_across_frames=True)
            lines += io.TextIOWrapper(reader, encoding="utf8").read().splitlines()
    first = next(i for i, line in enumerate(lines) if "SQLExecutionStart" in line[:120])
    last = next(i for i, line in enumerate(lines) if "SparkListenerApplicationEnd" in line[:60])
    return lines[:first], lines[first:last], lines[last:]


def id_steps(body):
    def count(key):
        return max(int(value) for line in body for value in re.findall(rf'"{key}":(\d+)', line)) + 1

    steps = {key: count(key) for key in IDS[:4]}
    steps["rootExecutionId"] = steps["executionId"]
    return steps


def copy_span(body):
    times = [int(value) for line in body for value in FINISHED.findall(line) if value != "0"]
    return max(MIN_COPY_SPAN_MS, max(times) - min(times) + 1000)


def shift(line, copy, span, steps, rng):
    def number(match):
        key, value = match[1], int(match[2])
        if key in steps:
            value += copy * steps[key]
        elif key in TIMES:
            value += copy * span if value else 0
        else:
            value = int(value * rng.uniform(0.6, 1.6)) + rng.randrange(4)
        return f'"{key}":{value}'

    line = NUMBER.sub(number, line)
    if "SparkListenerTask" in line[:40]:
        return line
    move = lambda ids: ",".join(str(int(i) + copy * steps["Stage ID"]) for i in ids.split(",") if i)
    line = STAGE_IDS.sub(lambda m: m[1] + move(m[2]) + "]", line)
    query = lambda m: f'"spark.sql.execution{m[1] or ""}.id":"{int(m[2]) + copy * steps["executionId"]}"'
    return SQL_ID.sub(query, line)


def write_file(job):
    seed, number, copies, is_last, out = job
    head, body, tail = read_seed(seed)
    span, steps, rng = copy_span(body), id_steps(body), random.Random(number)
    raw = tasks = 0
    with open(f"{out}/events_{number}_{APP}.zstd", "wb") as file:
        with zstandard.ZstdCompressor().stream_writer(file) as stream:

            def write(line):
                nonlocal raw
                data = (line + "\n").encode()
                raw += len(data)
                stream.write(data)

            for line in head if number == 1 else head[:1]:
                write(re.sub(r'"App ID":"[^"]+"', f'"App ID":"{APP}"', line))
            for copy in copies:
                for line in body:
                    write(shift(line, copy, span, steps, rng))
                    tasks += line.startswith('{"Event":"SparkListenerTaskEnd"')
            if is_last:
                end = lambda m: f'"Timestamp":{int(m[1]) + copies[-1] * span}'
                for line in tail:
                    write(re.sub(r'"Timestamp":(\d+)', end, line))
    return raw, tasks


def main(seed, copies, target):
    copies = int(copies)
    out = f"{target}/eventlog_v2_{APP}"
    os.makedirs(out)
    open(f"{out}/appstatus_{APP}", "w").close()
    groups = [range(i, min(i + COPIES_PER_FILE, copies)) for i in range(0, copies, COPIES_PER_FILE)]
    jobs = [(seed, i + 1, group, i == len(groups) - 1, out) for i, group in enumerate(groups)]
    with Pool() as pool:
        results = pool.map(write_file, jobs, chunksize=1)
    print(f"{sum(r[0] for r in results) / 1e9:.1f} GB of JSON, {sum(r[1] for r in results)} tasks")


if __name__ == "__main__":
    main(*sys.argv[1:])
