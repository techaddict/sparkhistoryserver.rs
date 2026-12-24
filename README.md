# sparkhistoryserver.rs

The goal is a fast history server for Apache Spark, written in Rust. It will convert each event log once into a small indexed file, then serve Spark's UI from that file without replaying the log.

There is no server or UI yet. The first step works: it converts the jobs, stages and tasks of a finished job, from plain or zstd event logs on local disk.

```bash
cargo build --release
./target/release/shs convert <event log> <output folder>
./target/release/shs bench <output folder>
```

`bench` times opening the converted job and sorting its largest stage. See the [speed and size results](bench/README.md).

- [Design](docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md)
- [Plan 1: file format and speed test](docs/superpowers/plans/2026-12-24-history-file-format-and-speed-test.md)
- [Plan 2: replay rules and REST API](docs/superpowers/plans/2026-12-24-replay-rules-and-rest-api.md), not built yet
