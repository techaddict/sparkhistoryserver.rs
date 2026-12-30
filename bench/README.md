# Speed and size test

This test converts a large event log, opens the result, and sorts a stage of 100,000 tasks.

## How to run it

You need Rust, Java 17 or later, Python 3 and about 2 GB of disk. Making the logs takes several minutes.

Make the logs:

```bash
python3 -m venv /tmp/shs-venv && /tmp/shs-venv/bin/pip install pyspark==4.3.0 zstandard
/tmp/shs-venv/bin/python bench/seed_log.py /tmp/shs-seed
/tmp/shs-venv/bin/python bench/large_log.py /tmp/shs-seed/eventlog_v2_* 180 /tmp/shs-large
/tmp/shs-venv/bin/python bench/wide_log.py /tmp/shs-large/eventlog_v2_app-bigbench-0001/events_1_app-bigbench-0001.zstd /tmp/shs-wide.zstd
```

- `seed_log.py` runs three small Spark queries of 10,000 tasks each.
- `large_log.py` repeats that log 180 times, with new IDs, times and metric values.
- `wide_log.py` makes a log with one stage of 100,000 tasks.

Convert and time them:

```bash
cargo build --release
./target/release/shs convert /tmp/shs-large/eventlog_v2_app-bigbench-0001 /tmp/shs-out-large
./target/release/shs bench /tmp/shs-out-large
./target/release/shs convert /tmp/shs-wide.zstd /tmp/shs-out-wide
./target/release/shs bench /tmp/shs-out-wide
```

Time a request over HTTP:

```bash
mkdir /tmp/shs-wide-logs && cp /tmp/shs-wide.zstd /tmp/shs-wide-logs/
./target/release/shs serve /tmp/shs-wide-logs /tmp/shs-store 127.0.0.1:18081
```

The wide log keeps the number of the stage that it was made from. In another terminal, list its two stages. Take the `stageId` of the one whose `status` is `COMPLETE`, which has the 100,000 tasks, and use it in place of `<id>`. The other one was skipped.

```bash
api=http://127.0.0.1:18081/api/v1/applications/app-bigbench-0001
curl -s $api/stages
curl -s -o /dev/null -w '%{time_total}\n' "$api/stages/<id>/0/taskList?sortBy=-runtime&length=20"
```

## With your own logs

```bash
python3 bench/targets.py --shs target/release/shs [--spark <folder of Spark>] <event log>...
```

It never changes or deletes a log. It converts each log, opens it with a new server for each try, sorts its largest table, and says which targets are met. With `--spark` it also times Spark's history server, which can take 20 minutes for a log of 34 GB. With `--store s3a://<bucket>/<folder> --properties-file <file>` it opens the job from there. Nothing else should run on the machine meanwhile.

The history file of a small log can be larger than the log: up to 2.5 times for logs of a few KB, and about the same from 150 KB. So the size is a target only for logs above 1 MB.

## Large logs from a real one

`repeat_log.py` makes a large log out of a real one, as if the application had run its queries and jobs again and again. Unlike `large_log.py`, it takes any log of Spark 2 or later, also with adaptive plans, and gives accumulators new IDs too. It needs the `zstandard` package.

```bash
/tmp/shs-venv/bin/python bench/repeat_log.py <event log> 150 /tmp/shs-real
```

Public logs of whole TPC-DS runs on real clusters are in the tests of [NVIDIA's Spark tools](https://github.com/NVIDIA/cudf-spark-tools), in `user_tools/tests/spark_rapids_tools_e2e/resources/event_logs/onprem/nds/power/eventlogs`.

## Results

The finished program, on 2026-12-29 with `bench/targets.py`:

| Measure | Target | Result |
| --- | --- | --- |
| Convert 33.91 GB of JSON, 5,408,640 tasks | under 423 s | 42.8 s, 106 MB of memory |
| Start a server and open that job from the disk | under 500 ms | 15 ms |
| Sort and page a table of 100,000 tasks over HTTP | under 200 ms | 48 ms |
| Stored size | no larger than the zstd log, 775 MB | 123 MB |

The numbers below are from earlier, before the plugin, S3 and HDFS were there. Measured on a 4-core virtual machine (Intel Xeon, 2.30 GHz) with 16 GB of memory and nothing else running. Every target was met.

| Measure | Target | Result |
| --- | --- | --- |
| Convert 33.91 GB of JSON, 5,408,640 tasks | under 423 s, a third of Spark's 1,270 s to disk | 35.0 to 35.6 s |
| Stored size | no larger than the zstd log, 779.0 MB | 123.8 MB |
| Open the large job (index and summary) | under 500 ms | 2.4 to 3.4 ms, cached or cold |
| Sorted page of 100,000 tasks, all columns decoded | under 200 ms | 23.0 to 23.7 ms cached, 24.0 to 25.0 ms cold |
| The same stage as an HTTP request for one sorted page of 20 tasks | under 200 ms | 26.0 to 31.8 ms |

What each command printed:

| Command | Output |
| --- | --- |
| Convert the large log | 5,408,640 tasks, 10,823,271 events, 33.91 GB of JSON; 35.0 and 35.6 s; `app.shs` is 123.8 MB |
| Bench the large job | open: 2.4 to 3.4 ms (1,080 stages); sorted page of 10,000 tasks: 2.0 to 3.4 ms, cached or cold |
| Convert the wide log | 100,000 tasks, 200,004 events, 0.63 GB of JSON; 0.8 s; `app.shs` is 2.3 MB |
| Bench the wide job | open: 0.2 ms cached, 0.4 to 0.7 ms cold (1 stage); sorted page of 100,000 tasks: 23.0 to 23.7 ms cached, 24.0 to 25.0 ms cold |

| Conversion | Peak memory | Processor time |
| --- | --- | --- |
| Large log, 2 runs | 106 MB | 102 to 104 s |
| Wide log, 1 run | 139 MB | 2 s |

| Page of the large log | Time | Size |
| --- | --- | --- |
| List of applications | 0.5 ms | 3 KB |
| Jobs | 5 ms | 354 KB |
| One job | 4 ms | 13 KB |
| Stages | 3 ms | 189 KB |
| A stage with 10,000 tasks | 6 ms | 146 KB |
| Storage, environment, executors | less than 1 ms | up to 87 KB |

How these were measured:

- Each `bench` command ran five times cached and five times cold. The large log was converted twice and the wide log once, with the logs cached.
- Cold means the file was dropped from the system's cache first, with `os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)` after a sync. We checked that none of it was left in the cache. The machine under the virtual machine may still have had it cached.
- The HTTP request ran five times, with `curl` on the same machine and the file cached. The time is curl's `time_total`.
- The pages were read twice with `curl` on the same machine, and the second time counts. The browser then asks the REST API for some of the tables.
- Peak memory is `ru_maxrss` from Python's `resource.getrusage(resource.RUSAGE_CHILDREN)`, with `convert` run as a child process. Processor time is `ru_utime` from the same call, so it leaves out system time.

## Spark baseline

These numbers came from an earlier generated log of the same size and shape, not from this exact file.

| Spark 4.3.0 history server, 33.9 GB of JSON, 4 cores | First open | Peak memory |
| --- | --- | --- |
| Saving to disk (RocksDB, Protobuf), 4 GB heap | 1,270 s | 1.5 GB |
| Reopening that saved copy after a restart | 1.5 s | 0.8 GB |
| In memory, 10 GB heap | 370 s | 4.7 GB |
| In memory, default 1 GB heap | fails after 267 s, out of memory | 1.3 GB |

Spark's saved copy takes 1,660 MB. Once the job is open, its pages take up to 0.3 s, apart from the first stage page in memory at 2.8 s.

## How to read the numbers

- "Events" counts only the kinds that the converter uses, so it is lower than the number of lines in the log.
- The converter now handles everything that Spark's history server does: SQL queries and their metrics, streaming, stage graphs, executors, storage and the environment.
- Several cores read the log in parallel, but the events are applied one after another, in log order. That now takes part of the time.
- The conversion used about 103 s of processor time across several cores, so part of the gain over Spark is parallel work.
- The `bench` times leave out HTTP and building the answer. The HTTP request includes both.
- The logs repeat one small job. Real logs may compress less well, which also makes reading slower.
