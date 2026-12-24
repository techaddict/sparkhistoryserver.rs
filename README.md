# sparkhistoryserver.rs

A fast history server for Apache Spark, written in Rust. It converts each event log once into a small indexed file, then serves Spark's UI from that file without replaying the log.

There is no code here yet, only the design and the first plan:

- [Design](docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md)
- [Plan 1: file format and speed test](docs/superpowers/plans/2026-12-24-history-file-format-and-speed-test.md)
