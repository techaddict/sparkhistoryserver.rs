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

## Results

Measured on a 4-core virtual machine (Intel Xeon, 2.30 GHz) with 15 GB of memory and nothing else running. Every target was met.

| Measure | Target | Result |
| --- | --- | --- |
| Convert 33.91 GB of JSON, 5,408,640 tasks | under 423 s, a third of Spark's 1,270 s to disk | 28.0 to 31.0 s |
| Stored size | no larger than the zstd log, 779.0 MB | 123.1 MB |
| Open the large job (index and summary) | under 500 ms | 0.4 to 0.6 ms cached, 0.7 to 1.2 ms cold |
| Sorted page of 100,000 tasks, all columns decoded | under 200 ms | 23.0 to 23.4 ms cached, 23.3 to 24.5 ms cold |

What each command printed:

| Command | Output |
| --- | --- |
| Convert the large log | 5,408,640 tasks, 10,820,567 events, 33.91 GB of JSON; 29.1, 28.0 and 31.0 s with the log cached, 28.3 s cold; `app.shs` is 123.1 MB |
| Bench the large job | open: 0.4 to 0.6 ms cached, 0.7 to 1.2 ms cold (1,080 stages); sorted page of 10,000 tasks: 2.6 to 2.8 ms cached, 2.9 to 3.4 ms cold |
| Convert the wide log | 100,000 tasks, 200,003 events, 0.63 GB of JSON; 0.6 s; `app.shs` is 2.3 MB |
| Bench the wide job | open: 0.1 ms cached, 0.3 to 0.5 ms cold (1 stage); sorted page of 100,000 tasks: 23.0 to 23.4 ms cached, 23.3 to 24.5 ms cold |

| Conversion | Peak memory | Processor time |
| --- | --- | --- |
| Large log, 4 runs | 80 to 83 MB | 69 to 79 s |
| Wide log, 1 run | 118 MB | 1.4 s |

How these were measured:

- Each `bench` command ran five times cached and five times cold. The large log was converted four times, the wide log once. Later runs on this machine took 27 to 33 s.
- Cold means the file was dropped from the system's cache first, with `os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)` after a sync. We checked that none of it was left in the cache. The machine under the virtual machine may still have had it cached.
- Peak memory is `ru_maxrss` from Python's `resource.getrusage(resource.RUSAGE_CHILDREN)`, with `convert` run as a child process. Processor time is user plus system time from the same call.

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

- "Events" counts only the kinds this step uses, so it is lower than the number of lines in the log.
- The converter does less than Spark here. SQL plans, per-operator metrics, executors and the environment come in plan 2, and will add time and size.
- It used 69 to 79 s of processor time across several cores, so part of the gain over Spark is parallel work.
- The read times leave out HTTP and page building.
- The logs repeat one small job. Real logs may compress less well, which also makes reading slower.
