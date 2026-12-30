# Fast Spark History Server design

Dec 23, 2026 · Ruchika Sharma · approved Dec 24, 2026

A standalone Rust server opens finished Spark jobs quickly, whatever their size, because it never replays an event log to show a page. Each job’s UI state is stored once, in a file built for the UI.

## Goal and scope

Spark’s history server replays the whole event log when a job is opened. On Spark 4.3.0, a synthetic 1.5 GB log (uncompressed, 240,000 tasks, 4 cores) took 17.9 s to open in memory and 46.5 s when saving to disk. Reopening the saved copy took 0.46 s, so replay is the cost to remove.

**The first release is done when**

| Measure | Target |
| --- | --- |
| Match with Spark’s history server | 100%, apart from a short reviewed list |
| Open a converted job, files on local disk | under 0.5 s |
| Open a converted job, files on S3 or HDFS | under 1 s |
| Sort or page a 100,000-task table | under 0.2 s |
| Convert an old log | at least 3 times faster than Spark’s replay to disk |
| Stored size | no larger than the zstd-compressed event log |

These are targets, not measurements. Build step 1 tests them on a large log before the rest is built.

**Included**

- One UI, copied from Spark’s `branch-4.4`, for logs from any earlier Spark version
- Old event logs, converted once
- A Spark plugin that writes our files directly, for Spark 4.0 to 4.4
- S3, HDFS and local or shared disk
- Every tab the history server shows, and its REST API

**Not included**

- The live UI of a running job, which the Spark driver still serves
- Comparisons across jobs
- User logins and per-job view permissions, which Spark also leaves off by default

## Architecture

The history files are the only contract between the parts, so each part can be built and tested alone.

```mermaid
flowchart LR
    logs["Old event logs<br/>any Spark version"] --> converter["Converter (Rust)<br/>replays each log once"]
    job["Spark job with our plugin<br/>no event log needed"] --> files
    converter --> files["History files<br/>one folder per job, indexed"]
    files --> server["Server (Rust)<br/>reads only the blocks a page needs"]
    server --> users["Browser and API users"]
```

| Part | Language | What it does | Depends on |
| --- | --- | --- | --- |
| `format` | Rust | Reads and writes the history files | nothing else here |
| `storage` | Rust | Lists, reads and writes on S3 and HDFS, and keeps what it has read in memory | `format`, which also has the code for a disk |
| `replay` | Rust | Turns event log lines into UI state, by Spark’s rules | `format` |
| `server` | Rust | Finds jobs, runs conversions, serves pages and the API. In the code these are `api`, `web` and `cli`. | `format`, `storage`, `replay` |
| `writer` | Rust | Turns the events of a running job into a history file, in a process next to the Spark driver | `format`, `replay` |
| `plugin` | Scala | Runs in the Spark driver, starts `writer`, passes it the events, and uploads its files to S3 or HDFS | `writer` |
| `tools` | Python, plus a browser | Runs the match test against Spark’s server | a running copy of each server |

The converter runs inside the server program. It can also run as a separate command, to convert a large backlog on another machine.

## File format

Each job attempt is one folder of blocks plus an index that says where every block is. A page looks up its blocks in the index and reads only those.

| Block | Holds | Read when |
| --- | --- | --- |
| Summary | App details, environment, executors, all jobs and stages, SQL and streaming query lists | the job is opened |
| Tasks, one or more per stage attempt | One row per task, stored by column. Large stages are written in parts of about 8,000 rows. | a stage page is opened |
| Stage detail | Per-executor totals, speculation totals, operation graph | a stage or job page is opened |
| SQL execution | Plan graph and metric values | a SQL query is opened |
| Storage | Blocks and partitions of each cached dataset | a storage page is opened |
| Index | Kind, key, file, position, length and checksum of every block | first |

**Layout on storage**

- A converted job has one file, `app.shs`, with the index at its end.
- Before a server deletes an event log, it copies `app.shs` to `kept-<time>-<size>-<random>.shs` in the same folder, and checks the copy. The name has when the log last changed, in milliseconds, and its size in bytes, both with 16 digits, and a random number. Once the log is gone, `app.shs` is removed too. When both are there, the kept file counts, and of several the one whose name comes last, which is of the latest state. No server ever replaces a kept file or uses its name again. So one that still writes `app.shs`, however slow it is, can’t put an older state in place of the only record of a job.
- While a job with the plugin runs, its blocks are in `app.shs.tmp`, and a separate `index.shs` has the newest state and says where the blocks are. The server reads this layout too. At the end of the job both become one `app.shs`. On S3 and HDFS, `app.shs.tmp` is in several `part-<start>.shs` files.
- The jobs, stages and queries that Spark’s UI would drop are in a second block of their kind, with the key 1. No page reads it. The check before a log is deleted does. Older files have all rows in one block, and still work.
- Files on a disk and on HDFS have the mode 0660, as Spark’s event logs.
- `index.shs` is replaced as a whole with each save, so it always fits the blocks written before it. After a crash, the last save counts.

**Encoding**

- Task columns use small integer and dictionary encodings, then zstd. Sorting by a numeric column reads that column only, about 800 KB for 100,000 tasks before compression.
- A task block under 8 MB is read whole and cached. A larger one is read by column, then in groups of 4,096 rows.
- All other records use a Protobuf schema of our own, because Rust and Scala can both generate code from it. It doesn’t use Spark’s internal records, so Spark can change those freely.
- Rows with equal sort values are ordered by task ID, as Spark’s stores do.

**Limits:** Spark’s UI drops older data past set limits: 1,000 jobs, 1,000 stages, 100,000 tasks per stage by default. We keep every row and mark the ones Spark would drop. Only the plugin’s program forgets the oldest of those, when its memory runs out. Pages leave out the marked rows, so they match Spark. The marked jobs, stages and queries have blocks of their own, so that a job with 150,000 of them opens as fast as one with 1,000. The limits used are saved in the file, and changing them affects only jobs converted afterwards.

**Versions:** the file starts with a format version. New fields can be added without breaking older servers. A new kind of block needs a higher version, but only in the files that have it. If a server can’t read a file’s version, it converts the event log again when there is one, and otherwise shows a clear error.

## Converter for event logs

The converter replays each log once, by the same rules as Spark’s `branch-4.4`, and writes the history files.

1. **Find:** scan the configured folders for single-file and rolling logs, including compacted ones.
2. **Queue:** convert finished logs newest first, two at a time, or four with S3 or HDFS. A job that someone opens doesn’t wait for them, until 8 logs are converted at once.
3. **Read:** decompress zstd, lz4, lzf or snappy as a stream, and split it into lines.
4. **Parse:** read the JSON on several threads, and fill in fields that older Spark versions didn’t write.
5. **Apply:** update the UI state on one thread, in log order, because Spark’s rules depend on order.
6. **Write:** save the ended tasks of a stage in parts of about 8,000, and the rest once the stage and all its tasks have finished. So memory holds only running work and the summaries.
7. **Commit:** write the index last, under a temporary name, then publish the file.

**Rules to copy:** Spark’s core status listener, plus the listeners for SQL, Structured Streaming, Spark Connect and the JDBC/ODBC server. Events that Spark’s history server ignores are ignored too.

**Unfinished and crashed jobs:** their logs are converted as far as they can be read, and the job is listed as incomplete, as Spark does. If the log has grown when the job is next opened, it is converted again.

**Deleting event logs** is off by default. When it is on, a log is deleted only after the new file is reopened, every checksum passes, and its job, stage and task counts equal those in the log. `spark.fasthistory.deleteEventLogsAfter` says how long after its last change that happens, with a unit, such as `7d`. A log stays when

- its application never ended
- a part of it could not be read, or a line was too long
- its history file is damaged, is of another state of the log, or was made by a version that didn’t say whether it read all of it
- a folder of event logs is missing or can’t be listed, or has another log of that name

## Spark plugin

The plugin writes history files while a job runs, so new jobs need neither an event log nor a conversion. Jobs need no code change, only these cluster defaults, and our jar in the driver and the executors:

```
spark.plugins                  org.apache.spark.fasthistory.FastHistoryPlugin
spark.fasthistory.dir          s3a://bucket/spark-history
spark.eventLog.enabled         false
```

Spark 4.0 to 4.4 has no setting for a custom event log writer, so a plugin is the way in without changing Spark.

**How it works**

- It adds its own event queue, separate from other listeners.
- It starts our Rust program next to the driver, in the same container, and passes it the events that Spark would write to an event log.
- The program applies the same rules as the converter. So a job looks the same whether it came from an event log or from the plugin, and whichever Spark version ran it.
- This replaces the first idea, to run Spark’s own history listeners in the driver. Those would bring the rules of the job’s Spark version, and use memory of the driver.
- Passwords and other secrets are hidden by the same settings Spark uses for event logs.
- The program may use 128 MB of memory, which `spark.fasthistory.memory` changes. Near the limit it leaves out what Spark’s own UI drops. If that is not enough, the file ends early, and says why.
- On a disk and on HDFS, the folder must exist, so that a wrong name doesn’t make a new one. S3 has no folders. The server starts without the folder and keeps looking for it.

**Saving during the job**

- The program saves every 5 seconds, and the interval can be set. For large jobs it saves less often, so that saving takes at most a twentieth of the time.
- On disk, it adds to `app.shs.tmp` and replaces `index.shs`.
- On S3 and HDFS, the program writes to a temporary folder, and the plugin uploads from there with the job’s own access. Files on S3 can’t be added to, so each upload is a new file, `part-<start>.shs`. Ten of them are merged into one, and later ten of those, so a 12-hour job stays under 50 files.

**It never fails a job.** A save that fails is tried again. When the history file itself can’t be written, the program stops, the driver logs the problem, and the job goes on. If Spark’s queue overflows and drops events, the number dropped is saved in the file and the server logs a warning.

**It hardly delays the end of a job.** The driver waits for the rest of the file at most 15 seconds (`spark.fasthistory.stopTimeout`), and in a shutdown hook at most half of the time that Hadoop gives it. Only threads of the plugin’s own touch the program and the storage, so none of them can hold up Spark. For S3 and HDFS, it first uploads what the parts lack and then the whole file, so that the history is complete early.

The plugin uses parts of Spark that aren’t public, so it is tested on each of 4.0, 4.1, 4.2, 4.3 and 4.4. One jar works for all of them.

## Server and pages

The server is one Rust program that can take the place of Spark’s history server at the same address. It reads the `spark.history.*` settings that still apply, such as the log folders and port, from the properties file only, and not from `SPARK_HISTORY_OPTS` or `spark-env.sh`. A path without a scheme in the log folders is on the storage in `fs.defaultFS`, as in Spark. One setting is ours: `spark.fasthistory.store`, the folder for history files.

**Pages**

- **Job list:** complete and incomplete applications
- **Core tabs:** Jobs, Stages, Storage, Environment, Executors
- **Added when a job has the data:** SQL, Structured Streaming, Connect, JDBC/ODBC Server
- **REST API:** everything under `/api/v1`, with the same addresses and JSON

Spark’s JavaScript, CSS and images are used unchanged, with their Apache 2.0 notices. Only the HTML that Spark builds in Scala is rebuilt, as Rust templates.

**Memory:** an open job holds its index and summary. What was read from S3 and HDFS shares one cache of 256 MB, in pieces of 1 MB. For files on a disk, the system has its own cache. A message that would unpack to far more than any real application needs is refused. Dropping a job from memory costs little, because reopening it reads only the index and summary again.

**Where it differs from Spark on purpose**

| Case | Spark | Ours |
| --- | --- | --- |
| Opening a job that isn’t converted yet | the browser waits | a progress page, then the job |
| A log that isn’t converted yet | the job isn’t listed | the job is listed as soon as the start of its log is read, and until the conversion its end is the time of the log |
| Deleting an event log | the job is gone | the job stays while its history file is there |
| A log that got smaller, because a compacted file replaced others | the old state until the log grows again | the new state |
| The server’s log when `SPARK_LOG_DIR` isn’t set | the files in `logs`, or an error | the last messages of the server |
| More than 1 MB of the server’s log on one page | all that was asked for | the last 1 MB, and “Load More” gets the rest |
| Downloading a job’s event log | a zip file | the same, or “not found” once the log is deleted |

## Match test

Both servers run side by side on the same logs, and any difference that isn’t on the reviewed list fails the test. The reference is Spark’s history server built from `branch-4.4` at commit `972cdf7a`, with the same limits. It moves to 4.4.0 when that ships.

1. **API:** call every endpoint for every job, stage, task page and SQL query, and compare the JSON.
2. **HTML:** start at the job list, follow every link on both servers, and compare each page’s structure and text.
3. **Tables:** sort every column both ways, go through every page, and try searches. Very large logs use a fixed sample of pages.
4. **Browser:** load each page type and compare what appears after the JavaScript has run, including graphs and timelines.

**Spark’s own expected results come first.** Spark’s `HistoryServerSuite` has 61 API requests with saved correct answers, run against the event logs in its repository. We run the same requests on our server, with the same settings, and compare with those files. This needs no running Spark server, so it is the quick check on every change.

Those files cover the REST API only. Spark saves no expected HTML, so for pages we load the same event logs into both servers and compare them live. Spark’s other history server tests, such as redirects, bad addresses and incomplete jobs, are copied as test cases too.

**Logs used:** the samples in Spark’s repository, written by versions from 1.4 to 4.2, generated logs that fill every tab, and your real logs.

**Plugin check:** run the same job on each of 4.0 to 4.4 with the event log and the plugin both on. The converted log and the plugin’s files must hold the same data.

**One command:** `tools/match.py` starts both servers and runs all of this. It also fails for an event log that neither server lists.

**Report:** each difference shows both values, links to both pages, and the log it came from. The reviewed list starts with the current time, one-time security codes in the HTML, and the cases in the section above.

## When something goes wrong

| Problem | What happens |
| --- | --- |
| Driver crashes | The program completes the file on a disk. On S3 and HDFS, or when the program is killed too, the server reads the last save, and the last few seconds may be missing. The job is listed as incomplete. |
| Damaged history file | The checksum fails. The server names the file, and for one made from an event log it says how to convert that again. |
| Cut-off last line in a log | It is skipped, as Spark does for unfinished logs. |
| An older log, or one without its end, with the name of a history file | The history file stays, as it can be all that is left of the job. The server’s log says so. |
| The server stops while it deletes a rolling log | Its `appstatus` file goes first, so nobody takes the rest for a whole log. The job stays. |
| Unreadable log | The server’s log says why it is left out, and other jobs carry on. |
| Server stops during a conversion | The conversion restarts. The temporary file is removed when it is 10 minutes old, as another server with the same folder may still write it. After `kill -9` with history files on S3 or HDFS, temporary files stay there and in the folder `shs-*` of the system’s temporary folder. |
| Storage is unavailable | A page that needs it fails after about 30 seconds. What is in memory is still shown, and scanning retries. Conversions wait until the storage answers. With several log folders, the others go on, and the jobs of the one that is away stay as they were. When only some history files give no answer, or the storage takes over a second for them, those jobs are still listed. |
| A conversion fails, but may work later | It is tried again when the server looks for new logs, as after an upload that failed, on a full disk, or without the rights. If it took over a second, it first rests for five times as long. After four times without room or rights, a log rests for 10 seconds, and then longer each time, up to 10 minutes, or until another log could be converted. |
| Request for an unknown job while the server starts | It gets an error 503 until the server has looked at all logs once, as the job may still come. A page loads itself again. |
| Many requests wait for conversions | At most 1,000 REST requests wait, or a quarter of the files that the server may have open. Others get an error 503. |
| Odd file in the plugin’s folder | It is named and left out. Only regular files are opened, as everyone who runs jobs can write there. |

## Build order

Each step ends with something that can be checked.

1. **Speed and size test:** build the file format and check the targets on a large log.
2. **Replay rules:** convert Spark’s sample logs, pass its 61 saved API results, then match its REST API live.
3. **Server and pages:** match the HTML, tables and browser view, tab by tab.
4. **Plugin:** match it against converted logs on Spark 4.0 to 4.4.
5. **Full run:** the whole match test and the targets, on your real logs.

## Risks

- **Replay rules are detailed.** Spark’s core listener alone is about 1,500 lines, and its limits depend on event order. That is why step 2 comes before any page.
- **`branch-4.4` still changes.** The fixed commit keeps the target still, and moving to 4.4.0 is its own task.
- **The plugin adds work to the driver.** With 40,000 very short tasks, a job took 2 to 3% longer than with an event log and the same jars, and 5 to 8% longer than with an event log and no extra jars. The program used 17 to 26 MB. The results are at the end of plan 6.
- **S3 costs grow with small files.** The save interval and merging limit this.

## Answers that set the scope

- HDFS doesn’t use Kerberos, so the first release has no Kerberos sign-in.
- Nobody needs to be blocked from viewing jobs, so the first release has no view permissions.
- Speed tests use a generated event log: 33.9 GB of JSON, 5.4 million tasks, 1,080 stages.

## Sources

- [Spark `branch-4.4` source](https://github.com/apache/spark/tree/branch-4.4)
- [Spark’s proposed history snapshots, pull request 59696](https://github.com/apache/spark/pull/59696)
- [ByteDance UIMeta slides](https://microsites.databricks.com/sites/default/files/2022-07/UIMeta-A-10X-Faster-Cloud-Native-Spark-History-Server.pdf)
- [OpenAI’s Spark observability, as described by Greptime](https://itnext.io/from-event-logs-to-greptimedb-how-openais-spark-observability-evolved-at-hyperscale-0276d52b8d69)
