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
./target/release/shs --properties-file <file> serve [address]
```

`bench` times opening the converted job and sorting its largest stage. See the [speed and size results](bench/README.md). `serve` shows the logs in a folder on `127.0.0.1:18080`, unless you give another address.

`serve` answers at once and converts the logs meanwhile, two at a time, or four with S3 or HDFS. Each job is listed as soon as the start of its log is read. When you open a job that isn't converted yet, it is converted next to the others, up to 8 at once, and a page shows how far it is. A REST request waits for its job. When too many wait, the others get an error 503 and can ask again later. So does a request for a job that isn't listed, until the server has looked at all logs once. The server looks for new and changed logs every 10 seconds, or as often as `spark.history.fs.update.interval` says. The log of a job that still runs is converted again when someone opens the job.

A job stays when its event log is deleted, as long as its history file is there. To convert a log again, delete its folder in the folder for history files, and open the job. Several servers can use the same folder for history files. A history file is not replaced by one of an older log, or of a copy that lacks the end of the job or some of its jobs, stages or tasks. When a new run uses the ID of an old one again, Spark writes over the old log, and we show the new run too.

### In place of Spark's server

The last form of `serve` takes the properties file that you give to Spark's history server. Add one line to it, for the folder where our history files go:

```
spark.fasthistory.store   /shared/converted-logs
```

- `spark.history.fs.logDirectory` is the folder of event logs, or several with commas, and `file:/tmp/spark-events` without it. They can be on different storage. When one of them doesn't answer, its jobs stay in the list and the others go on. `spark.history.fs.logDirectory.names` gives them names.
- As in Spark, a path without `file:`, `hdfs:` or `s3a:` in that setting is on the storage in `fs.defaultFS`. In `spark.fasthistory.store`, `spark.fasthistory.dir` and on the command line it is on the disk of this machine.
- `spark.history.ui.port` is the port, 18080 without it. The server listens on the address in `SPARK_LOCAL_IP`. Without that only this machine can reach it, while Spark's server is open to others. Set it to `0.0.0.0` for the same, or put an address such as `0.0.0.0:18080` after `serve`.
- Values can have `${spark.name}` and `${env:NAME}` in them, as in Spark.

What you may have set up for Spark's server and is not used here:

- `conf/spark-defaults.conf`, unless you give it with `--properties-file`.
- `SPARK_HISTORY_OPTS`. Put what it sets with `-D` into the properties file.
- `conf/spark-env.sh`. Set `SPARK_LOCAL_IP`, `SPARK_LOG_DIR` and `HADOOP_CONF_DIR` where you start the server.
- `spark.history.fs.cleaner.enabled`. Old jobs stay until you delete their folders in the folder for history files, and their logs.
- View permissions (`spark.history.ui.acls.enable`, which the server says at its start), `spark.ui.filters`, HTTPS (`spark.ssl`) and Kerberos. Everyone who reaches the server can see all jobs. Put a proxy in front for logins or HTTPS.

### Deleting event logs

The server never deletes an event log, unless you add this:

```
spark.fasthistory.deleteEventLogsAfter   7d
```

Then a log goes this long after its last change, once it is converted. The time needs a unit, such as `7d` or `12h`, and `0s` means at once. Before it deletes a log, the server reads the history file again from the storage and checks all of it. Then it reads the log once more, and compares how many applications, jobs, stages and tasks both have. A copy of the checked file goes next to `app.shs` under a name of its own, `kept-<numbers>.shs`, and is read again. Only then the log goes, and `app.shs` too. Each server makes its own copy, and when it may not delete the log, it removes that copy again. No server ever replaces a kept file, so another one that is slow or was paused can't put an older state in its place, whatever the storage is. On HDFS the log goes a minute after the copy is made.

A log stays when

- the job still runs, or was killed before it could end its log. Such a log stays for good.
- the counts differ, the history file is damaged or of another state of the log, or a part of the log could not be read or was left out, such as a line above `spark.history.fs.eventLog.maxLineLength`.
- an earlier version of this server made the history file. To convert the log again, delete its folder there and open the job.
- one of the folders of event logs is missing or can't be listed, or another one has a log of the same name.
- the history file has jobs, stages or tasks that the log lacks. Spark can compact a log after its end.
- there is a kept file of another log with that name, such as of another cluster, or of an earlier run with the same `spark.app.id`. The first job stays, and the new one is not shown. Don't turn this on if you set `spark.app.id` yourself and use it again.
- the disk has no room for the copy. So a full disk for the history files doesn't get logs deleted, until you make room.

A kept file can also be there while its log still is: when the server was killed between the two, when the log changed just then, or when the storage gave no clear answer whether the log was deleted. If that log changes after that, it is not converted again. The server says so, and names the file that you can move away.

When a deletion stops in the middle, the server deletes the rest of that log later. It leaves alone what it isn't sure about, and says so. The empty folder of a rolling log can stay, or one with only a `.crc` file. Spark makes such a folder before it writes a log, so the server can't tell whether it is in use. You can delete it when no application with that ID runs.

**Disk use.** While a log is deleted, the folder for history files needs room for one more copy of its history file. After that a job mostly has one file. But two servers that delete at the same time can each leave a kept file, and so can one that was killed. `app.shs` can stay next to them too, when a server was killed or another one wrote it late. The server doesn't remove these, because another server could count on just that file. To get the room back, stop all servers. Then, for a job whose log is gone, move all files but the kept one whose name sorts last to another place, start a server, and delete them only when all pages of the job work.

When a history file is damaged and there is another whole one of the job, the server shows that one, and says so.

When a log stays although its time has come, the server's log mostly says why, once. It doesn't for jobs that still run or were killed.

**This can't be undone.** The history file is then the only record of the job. The pages and the REST API show the same as before, only that with several folders of logs the job is listed under the first one. But Spark's own server can't show the job any more, there is no log to download, and new limits such as `spark.ui.retainedJobs` don't count for it. The check compares numbers, not every value. So before you turn this on:

- Compare your logs with the [match test](#the-match-test).
- Back up the folder for history files like you did the logs.
- Use this version or a later one for all servers that use this folder. Earlier ones don't know kept files.
- Give all servers that read these logs the same `spark.fasthistory.store`. A server with another one can only show the jobs that it converted before the logs were gone.
- Make sure that this folder is mounted before the server starts. One that isn't looks like an empty one. The server would convert all logs into it, delete them, and those jobs are hidden once the right one is mounted. The server only refuses a folder that is in memory, as `/tmp` often is.

### Other settings

The "Show server log" link shows the files in `SPARK_LOG_DIR`, as Spark does. When that isn't set, it shows the last messages of the server. Everyone who can open the pages can read them.

Spark shows only the newest jobs, stages, tasks and queries. We keep every row in the file and leave the same ones out. If your history server has its own limits, such as `spark.ui.retainedJobs`, put `--properties-file <file>` before any command, with the same file that you give to Spark. The title of the server, `spark.history.ui.maxApplications` and the `spark.ui.timeline` settings come from there too, and so do:

- `spark.redaction.regex`, which hides secret settings
- `spark.history.custom.executor.log.url`, which leads to the logs of executors
- `spark.ui.proxyBase`, the path under which a proxy shows this server
- `spark.ui.groupSQLSubExecutionEnabled`, which shows SQL queries below the one that started them
- `spark.history.fs.eventLog.maxLineLength` (default 256m, at most 512m): longer lines of a log are left out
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

### The match test

`tools/match.py` starts Spark's history server and ours on your event logs, compares what they show, and writes a report. It never changes or deletes a log, whatever the properties file says.

```bash
pip install selectolax
npm install playwright && npx playwright install chromium
cargo build --release
python3 tools/match.py --spark <folder of Spark> --shs target/release/shs <folder of event logs>
```

The report, `match.html`, shows each kind of difference once, with both values, links to both pages, and the event log it came from. `tools/reviewed.json` lists the differences that are fine, each with a reason. The command fails when it finds any other, and also for an event log that neither server lists, as nothing was compared for it. Add a list of your own with `--reviewed <file>`. `tools/reviewed_samples.json` is one, for a log that we made by hand.

- Use a Spark that is built from `branch-4.4` at commit `972cdf7a`, with `build/sbt package`. With another version you see what changed between the two.
- A small application takes about half a minute and one with many kinds of pages several minutes, because every table is sorted in every way. Use `--newest 20` for the last 20, or `--only <application>`. `--most` says how many pages of one kind to compare, and `--views` how many to use in the browser. The report says what was left out.
- `--parts api,pages` leaves out the browser, and then Playwright isn't needed.
- `--properties-file` gives both servers the same settings, such as for S3 or for limits. `--memory` is the heap of Spark's server. Large logs need much of it.
- `--keep` leaves both servers running, so that the links in the report work.
- `--urls <Spark's> <ours>` compares two servers that already run. Those have your settings, so make sure yourself that neither deletes logs. `tools/servers.py` lists what `match.py` turns off.

`bench/targets.py` measures the [speed and size targets](bench/README.md#with-your-own-logs) with your own logs.

### Its parts

Four tools compare this server with a running Spark history server that reads the same logs. The match test runs the first three:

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
