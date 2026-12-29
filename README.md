# sparkhistoryserver.rs

The goal is a fast history server for Apache Spark, written in Rust. It converts each event log once into a small indexed file, then serves Spark's UI from that file without replaying the log. New jobs can write that file themselves, with a plugin for Spark 4.0 to 4.4.

The whole UI works: the list of applications, and the pages for jobs, stages, storage, the environment, executors, SQL queries, Structured Streaming, Spark Connect and JDBC/ODBC. These parts work, for event logs on a disk, S3 or HDFS, in every compression that Spark has:

- converting an event log, also one that was cut off when its job died
- serving these pages, with the same content as in Spark's history server
- serving Spark's REST API at `/api/v1`, with the same answers as Spark's history server
- a Spark plugin that writes the indexed file while a job runs, so that the job needs no event log

```bash
cargo build --release
./target/release/shs convert <event log> <output folder>
./target/release/shs bench <output folder>
./target/release/shs [--properties-file <file>] serve <folder of event logs> <folder for history files> [address]
```

`bench` times opening the converted job and sorting its largest stage. See the [speed and size results](bench/README.md). `serve` shows the logs in a folder on `127.0.0.1:18080`, unless you give another address.

`serve` answers at once and converts the logs meanwhile, two at a time, or four with S3 or HDFS. Each job is listed as soon as the start of its log is read. When you open a job that isn't converted yet, it is converted next to the others, up to 8 at once, and a page shows how far it is. A REST request waits for its job. When too many wait, the others get an error 503 and can ask again later. So does a request for a job that isn't listed, until the server has looked at all logs once. The server looks for new and changed logs every 10 seconds, or as often as `spark.history.fs.update.interval` says. The log of a job that still runs is converted again when someone opens the job.

A job stays when its event log is deleted, as long as its history file is there. To convert a log again, delete its folder in the folder for history files, and open the job. Several servers can use the same folder for history files.

The "Show server log" link shows the files in `SPARK_LOG_DIR`, as Spark does. When that isn't set, it shows the last messages of the server. Everyone who can open the pages can read them.

Spark shows only the newest jobs, stages, tasks and queries. We keep every row in the file and leave the same ones out. If your history server has its own limits, such as `spark.ui.retainedJobs`, put `--properties-file <file>` before the command, with the same file that you give to Spark. The title of the server, `spark.history.ui.maxApplications` and the `spark.ui.timeline` settings come from there too, and so do:

- `spark.redaction.regex`, which hides secret settings
- `spark.history.custom.executor.log.url`, which leads to the logs of executors
- `spark.ui.proxyBase`, the path under which a proxy shows this server
- `spark.ui.groupSQLSubExecutionEnabled`, which shows SQL queries below the one that started them
- `spark.history.fs.eventLog.maxLineLength`, above which a line of a log is left out
- `spark.sql.streaming.ui.retainedProgressUpdates` and `spark.sql.streaming.ui.enabledCustomMetricList`, for the charts of streaming queries

The limits count when a log is converted. To use new ones for old jobs, stop the server, delete the folders of those jobs in the folder for history files, and start again. Their event logs must still be there.

## S3 and HDFS

The folders for event logs, for history files, and of the plugin can each be on a disk, on S3 or on HDFS:

```
./target/release/shs --properties-file shs.conf serve s3a://bucket/spark-logs s3a://bucket/converted-logs
```

The server uses Hadoop's settings, from `core-site.xml` and `hdfs-site.xml` in `HADOOP_CONF_DIR`, and from `spark.hadoop.*` in the properties file, as Spark's history server does.

- S3: `fs.s3a.endpoint`, `fs.s3a.endpoint.region`, `fs.s3a.path.style.access`, `fs.s3a.connection.ssl.enabled`, `fs.s3a.access.key`, `fs.s3a.secret.key` and `fs.s3a.session.token`, also for a single bucket (`fs.s3a.bucket.<name>.`). Without a key it uses the one in the environment, or the role of the machine or pod. It doesn't read `~/.aws`. Of the classes in `fs.s3a.aws.credentials.provider` it knows only the one for access without a key.
- HDFS: the address of the name node, or the name of a high-availability service. `HADOOP_USER_NAME` sets the user. Kerberos is not supported.

The server keeps up to 256 MB of what it has read from there in memory. When the storage doesn't answer, a page fails after about 30 s, and the server tries again to read what it missed. When it lacks the rights to read or write something, it tries that again too. A log whose conversion failed after more than a second rests for five times as long first. When the disk stays full, it tries less and less often, but at least every 10 minutes. An event log on HDFS that is still written can only be read up to its last full block, and a small one is left out.

History files can be read by their owner and group only (mode 0660), as Spark's own event logs. This is for files on a disk and on HDFS. On S3 the bucket decides.

## Spark plugin

The plugin works with Spark 4.0 to 4.4, on Linux on Intel and ARM. `plugin/build.sh` makes one jar for all of them, `plugin/target/spark-fast-history-0.1.0.jar`. The script needs `rustup`, Maven, Java 17, and `pip install cargo-zigbuild ziglang`. Give the jar to the driver and the executors with `--jars` or `spark.jars`, and set:

```
spark.plugins             org.apache.spark.fasthistory.FastHistoryPlugin
spark.fasthistory.dir     /shared/spark-history
spark.eventLog.enabled    false
```

The plugin does nothing in the executors, but Spark loads its class there too. With the jar in the driver only, no executor starts. In our test, just adding the jars for S3 with `--jars` made a job of very short tasks about 3% slower. If you build your own image, put the jar in Spark's folder `jars` instead.

The folder can be on S3 (`s3a://bucket/folder`), on HDFS (`hdfs://...`), or on a disk that the driver and the server share. On a disk and on HDFS you have to create it, and every user who runs jobs must be able to write in it. On S3 there is nothing to create but the bucket. When the folder is missing, the job runs without a history file and the driver's log says so. On S3 and HDFS the driver uploads the file with the access that the job has, so for S3 the job needs `hadoop-aws`, as for any other file there.

Put the same `spark.fasthistory.dir` in the properties file of the server, and start it:

```bash
./target/release/shs --properties-file shs.conf serve <folder of event logs> <folder for history files>
```

If you have no event logs, give it an empty folder. `spark.fasthistory.dir` can't be the folder for the history files that the server makes from event logs. The server starts also when the folder isn't there yet, and says so. It looks there as often as for event logs, so it also shows jobs that still run. It must run as a user who can read the files, for example one in the group that owns them. When a job also has an event log, the server shows the plugin's file, unless that lacks something and the log is complete.

The plugin starts a small program next to the driver and passes it the events that Spark would write to an event log, with the same secrets hidden. The program applies the same rules as the converter. If it fails, the driver's log says why, and the job goes on. More settings:

- `spark.fasthistory.saveSeconds` (default 5): how often a running job is saved, in seconds, such as `5` or `5s`. About this much is lost when the driver and the program are killed together. Large jobs, and those with slow storage, are saved less often, so that saving takes about a twentieth of the time.
- `spark.fasthistory.stopTimeout` (default 15s): the longest that the driver waits at its end for the rest to be written and uploaded. When the driver ends without `spark.stop()`, it also waits no longer than half of Hadoop's `hadoop.service.shutdown.timeout`, which is 15 s too by default. When this is too short, the driver's log says whether something is missing.
- `spark.fasthistory.memory` (default 128m, at least 32m): how much memory the program may take. When a job needs more, the program first leaves out the oldest of what Spark's own UI drops, such as jobs above `spark.ui.retainedJobs`. No page shows those. If that isn't enough, the file ends early, and the driver's and the server's log say so. The memory is outside of the driver's heap, so in a container it is part of `spark.driver.memoryOverhead`.
- `spark.fasthistory.writer`: the path of the program, for other systems. `cargo build --release -p shs-writer` makes it. It also helps when the driver can't run programs from its temporary folder.
- `spark.scheduler.listenerbus.eventqueue.fasthistory.capacity` (default 10000): how many events can wait. Spark drops more than that, and the server's log then says how many are missing.

What else to know:

- For S3 and HDFS, the driver's temporary folder needs room for the whole history file: 0.1 GB for 5 million tasks.
- Limits such as `spark.ui.retainedJobs` come from the settings of the job, and not from the server.
- There is no event log to download for these jobs.
- The file is the only record of the job if you turn event logs off. The server never changes or deletes it.

`tools/compare_plugin.sh` runs a job with the plugin and an event log, and compares what the server shows for both. `plugin/test.sh` checks that a job ends well when something is wrong with its history file. To test the server's access to real storage, see `crates/storage/tests/remote.rs`.

## Development

Spark's scripts, styles and images in `crates/web/assets` are unchanged copies from Spark `branch-4.4`. Their licenses are next to them.

Four tools compare this server with a running Spark history server that reads the same logs:

- `tools/compare_api.py` compares the REST API
- `tools/compare_pages.py` follows every link and compares the HTML
- `tools/compare_browser.js` opens pages in Chromium, sorts and searches the tables, opens the graphs, plans and timelines, and compares what is on the screen
- `tools/compare_live.py` writes, renames and deletes event logs while both servers run

- [Design](docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md)
- [Plan 1: file format and speed test](docs/superpowers/plans/2026-12-24-history-file-format-and-speed-test.md)
- [Plan 2: replay rules and REST API](docs/superpowers/plans/2026-12-24-replay-rules-and-rest-api.md)
- [Plan 3: SQL, streaming and limits](docs/superpowers/plans/2026-12-24-sql-streaming-and-limits.md)
- [Plan 4: web pages for jobs, stages, storage, environment and executors](docs/superpowers/plans/2026-12-27-web-pages.md)
- [Plan 5: web pages for SQL, Structured Streaming, Spark Connect and JDBC/ODBC](docs/superpowers/plans/2026-12-28-sql-and-streaming-pages.md)
- [Plan 6: the Spark plugin](docs/superpowers/plans/2026-12-28-spark-plugin.md)
- [Plan 7: answer while converting](docs/superpowers/plans/2026-12-29-answer-while-converting.md)
- [Plan 8: match test, targets and deleting event logs](docs/superpowers/plans/2026-12-29-match-test-and-deleting-logs.md)
