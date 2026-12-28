# sparkhistoryserver.rs

The goal is a fast history server for Apache Spark, written in Rust. It will convert each event log once into a small indexed file, then serve Spark's UI from that file without replaying the log.

The whole UI works: the list of applications, and the pages for jobs, stages, storage, the environment, executors, SQL queries, Structured Streaming, Spark Connect and JDBC/ODBC. These parts work, for event logs on local disk in every compression that Spark has:

- converting an event log, also one that was cut off when its job died
- serving these pages, with the same content as in Spark's history server
- serving Spark's REST API at `/api/v1`, with the same answers as Spark's history server

```bash
cargo build --release
./target/release/shs convert <event log> <output folder>
./target/release/shs bench <output folder>
./target/release/shs serve <folder of event logs> <folder for history files> [address]
```

`bench` times opening the converted job and sorting its largest stage. See the [speed and size results](bench/README.md). `serve` converts the logs in a folder and shows them on `127.0.0.1:18080`, unless you give another address.

Spark shows only the newest jobs, stages, tasks and queries. We keep every row in the file and leave the same ones out. If your history server has its own limits, such as `spark.ui.retainedJobs`, put `--properties-file <file>` before the command, with the same file that you give to Spark. The title of the server, `spark.history.ui.maxApplications` and the `spark.ui.timeline` settings come from there too, and so do:

- `spark.redaction.regex`, which hides secret settings
- `spark.history.custom.executor.log.url`, which leads to the logs of executors
- `spark.ui.proxyBase`, the path under which a proxy shows this server
- `spark.ui.groupSQLSubExecutionEnabled`, which shows SQL queries below the one that started them
- `spark.sql.streaming.ui.retainedProgressUpdates` and `spark.sql.streaming.ui.enabledCustomMetricList`, for the charts of streaming queries

The limits count when a log is converted. To use new ones for old jobs, delete the folder for history files and start again.

Spark's scripts, styles and images in `crates/web/assets` are unchanged copies from Spark `branch-4.4`. Their licenses are next to them.

Three tools compare this server with a running Spark history server that reads the same logs:

- `tools/compare_api.py` compares the REST API
- `tools/compare_pages.py` follows every link and compares the HTML
- `tools/compare_browser.js` opens pages in Chromium, sorts and searches the tables, opens the graphs, plans and timelines, and compares what is on the screen

- [Design](docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md)
- [Plan 1: file format and speed test](docs/superpowers/plans/2026-12-24-history-file-format-and-speed-test.md)
- [Plan 2: replay rules and REST API](docs/superpowers/plans/2026-12-24-replay-rules-and-rest-api.md)
- [Plan 3: SQL, streaming and limits](docs/superpowers/plans/2026-12-24-sql-streaming-and-limits.md)
- [Plan 4: web pages for jobs, stages, storage, environment and executors](docs/superpowers/plans/2026-12-27-web-pages.md)
- [Plan 5: web pages for SQL, Structured Streaming, Spark Connect and JDBC/ODBC](docs/superpowers/plans/2026-12-28-sql-and-streaming-pages.md)
- [Plan 6: the Spark plugin](docs/superpowers/plans/2026-12-28-spark-plugin.md)
