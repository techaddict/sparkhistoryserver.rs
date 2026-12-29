"""Makes a log with one stage of 100,000 tasks from a generated log.
Usage: wide_log.py EVENTS_FILE.zstd OUT.zstd"""
import io
import json
import re
import sys
from collections import Counter

import zstandard

TASKS = 100_000
TASK_IDS = re.compile(r'"Task ID":\d+,"Index":\d+')
STAGE_ID = re.compile(r'"Stage ID":(\d+)')


def main(source, target):
    with open(source, "rb") as raw:
        reader = zstandard.ZstdDecompressor().stream_reader(raw, read_across_frames=True)
        lines = io.TextIOWrapper(reader, encoding="utf8").read().splitlines()

    def events(name):
        return [line for line in lines if line.startswith(f'{{"Event":"SparkListener{name}"')]

    # Tasks come from every stage, so their values repeat as little as possible.
    ends = events("TaskEnd")
    stage = Counter(STAGE_ID.search(line)[1] for line in ends).most_common(1)[0][0]
    start = next(line for line in events("TaskStart") if STAGE_ID.search(line)[1] == stage)
    submitted = next(
        line for line in events("StageSubmitted") if STAGE_ID.search(line)[1] == stage
    )
    done = next(line for line in events("StageCompleted") if STAGE_ID.search(line)[1] == stage)
    # Without its job the stage would not be shown.
    job = next(line for line in events("JobStart") if stage in map(str, json.loads(line)["Stage IDs"]))
    job_id = json.loads(job)["Job ID"]
    job_end = next(line for line in events("JobEnd") if json.loads(line)["Job ID"] == job_id)

    with open(target, "wb") as raw, zstandard.ZstdCompressor().stream_writer(raw) as out:

        def write(line):
            out.write((line + "\n").encode())

        for line in events("LogStart") + events("ApplicationStart"):
            write(line)
        write(job)
        write(submitted)
        for task in range(TASKS):
            ids = f'"Task ID":{task},"Index":{task}'
            write(TASK_IDS.sub(ids, start, count=1))
            end = STAGE_ID.sub(f'"Stage ID":{stage}', ends[task % len(ends)], count=1)
            write(TASK_IDS.sub(ids, end, count=1))
        for line in [done, job_end] + events("ApplicationEnd"):
            write(line)


if __name__ == "__main__":
    main(*sys.argv[1:])
