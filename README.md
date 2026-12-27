# sparkhistoryserver.rs

The goal is a fast history server for Apache Spark, written in Rust. It will convert each event log once into a small indexed file, then serve Spark's UI from that file without replaying the log.

There is no UI yet. These parts work, for event logs on local disk in every compression that Spark has:

- converting an event log, also one that was cut off when its job died
- serving Spark's REST API at `/api/v1`, with the same answers as Spark's history server

```bash
cargo build --release
./target/release/shs convert <event log> <output folder>
./target/release/shs bench <output folder>
./target/release/shs serve <folder of event logs> <folder for history files> [address]
```

`bench` times opening the converted job and sorting its largest stage. See the [speed and size results](bench/README.md). `serve` converts the logs in a folder and listens on `127.0.0.1:18080`, unless you give another address.

Spark shows only the newest jobs, stages, tasks and queries. We keep every row in the file and leave the same ones out. If your history server has its own limits, such as `spark.ui.retainedJobs`, put `--properties-file <file>` before the command, with the same file that you give to Spark.

- [Design](docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md)
- [Plan 1: file format and speed test](docs/superpowers/plans/2026-12-24-history-file-format-and-speed-test.md)
- [Plan 2: replay rules and REST API](docs/superpowers/plans/2026-12-24-replay-rules-and-rest-api.md)
- [Plan 3: SQL, streaming and limits](docs/superpowers/plans/2026-12-24-sql-streaming-and-limits.md)
- [Plan 4: web pages for jobs, stages, storage, environment and executors](docs/superpowers/plans/2026-12-27-web-pages.md)
