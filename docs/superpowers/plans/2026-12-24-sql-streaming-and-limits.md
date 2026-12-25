# SQL, Streaming, Limits and Cut-Off Logs Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Finish the replay, so that every event log Spark can read gives the same REST API answers as Spark's history server, and the file holds all that the pages of plan 4 need.

**Architecture:** `shs-replay` gets one module for each kind of data that Spark keeps in a listener of its own: SQL queries, streaming queries, and the clients of Spark Connect and the Thrift server. `State` passes each event to the modules that need it. Rows that Spark's limits would drop stay in the file with a mark, and `shs-api` leaves them out. Logs are opened through one type, `EventLog`, which knows the files, the compression and whether the log is complete.

**Tech Stack:** Rust (edition 2024) as before, plus lz4_flex and snap for compressed logs, serde_stacker for deep query plans, base64 for Connect's user names, and zip with tokio-stream for the log download. To record Spark's answers: Java 17, Python, and Spark built from source.

**Spec:** [`docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md`](../specs/2026-12-23-fast-spark-history-server-design.md). This plan is the rest of step 2 of its build order.

## Global Constraints

- The behavior to match is Spark `branch-4.4` at commit `972cdf7a`.
- Event logs from all earlier Spark versions are read.
- Limits: "We keep every row and mark the ones Spark would drop. Pages leave out the marked rows, so they match Spark. The limits used are saved in the file, and changing them affects only jobs converted afterwards."
- Convert an old log: at least 3 times faster than Spark's replay to disk (1,270 s for the 33.9 GB log).
- Stored size: no larger than the zstd-compressed event log.
- The file starts with a format version. Protobuf field numbers and task column numbers are never reused.
- Event logs are never changed or deleted.
- License: Apache-2.0. No `protoc` is needed to build.
- Before each commit: `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass.

## How to read the code blocks

A path marked "(new)" is followed by the whole file. Every other path is followed by a diff against the state after the task before. Save the diff to a file and run `git apply <file>`, or make the edits by hand. `Cargo.lock` is not shown: cargo updates it on the next build, and it is part of each commit.

The code was tried out as a whole and compared with a Spark server before this plan was split into tasks. After each task, all tests pass.

**This plan is built, and the code has moved on.** Each task was reviewed, mostly by comparing thousands of generated logs with Spark's own listeners, and the fixes are in commits of their own. The code blocks below show the plan before those fixes, so read the code itself for how things work now. "What the reviews changed" lists what later plans need to know.

## What this plan leaves out

| Plan | Delivers | Done when |
| --- | --- | --- |
| 1 and 2 (done) | File format, speed test, the core replay rules, the REST API, `shs serve` | targets met, and saved results match |
| 3 (this one) | The rest of the replay and of the REST API | live comparison finds no difference that is not listed here |
| 4 | The pages, S3 and HDFS, background conversion | the HTML, table and browser comparisons match |
| 5 | The Spark plugin for 4.0 to 4.4 | its files hold the same data as converted logs |
| 6 | Full match run and the targets, on S3 and HDFS too | 100% match, apart from the reviewed list |

Stage graphs, scheduler pools, streaming queries, stream blocks and the Thrift server's sessions have no REST API in Spark's history server. This plan stores them and checks them against what Spark itself stores. Plan 4 shows them.

The server still looks for new logs only when it starts, and converts them before it listens. Plan 4 changes that.

Small differences from Spark that we accept, besides those in plan 2:

- A Connect session that was never closed has the true number of operations and its latest state. Spark saves an open session only now and then, so its number can be lower and depends on timing.
- Spark gives a streaming query the time of the replay as its end. We store no end time.
- Something that has not ended lasts "until now", so two servers never show quite the same duration.
- When a log was cut off inside a character, we still read all lines before it. Spark can lose the last of them.
- The checksums in lz4 blocks are not verified.
- The setting `spark.ui.dagGraph.retainedRootRDDs` is not supported. By default it has no limit.
- Searching the SQL table and the task table takes the text as it is. Spark decodes it once more if it still has percent codes in it.
- Searching the task table for a date works in UTC. Spark uses its server's time zone.
- A metric that a data source defines in a class of its own shows "N/A". Spark does the same when it can't load the class.

Where Spark itself fails, we do too: when its history server compacts an uncompressed log while `spark.eventLog.compress` is on, the new file is compressed without saying so in its name, and neither server can read it.

Found by the reviews, and accepted too:

- A log that goes on after a cut lz4 file of a rolled folder is read on. Spark stops there. A cut lzf or snappy log is read up to the cut, where Spark gives up on it.
- An empty line in a log is skipped. Spark stops there.
- Above 1,000 levels of JSON, Spark rejects the log. We keep what came before that line.
- When a replay stops at a bad event, a later broken line can make Spark drop the application from its list. We keep it.
- With low limits, a query can be left without its plan. Spark then answers 404 for the whole `/sql` list. We list the query without nodes.
- IDs that are used twice, such as a Thrift operation's or a streaming run's, can give other rows than Spark. Real ones are random UUIDs.
- An operation of Spark Connect that was never closed has its latest state, as a session does.
- The log download answers 404 for a log that is gone, where Spark answers 500, and dates its entries in UTC.

## What the reviews changed

What the pages of plan 4 need to know about the file, version 3:

- `SqlDetail`, `RddGraph`, `StreamingProgress` and `ClientTexts` share blocks of about 1 MiB. Read them with `Reader::shared`, not `Reader::message`.
- `RddGraph` has a flat list of `clusters`, each with the position of its `parent`.
- `Stages.dropped_graphs` lists the stages whose graph Spark would have deleted. Pages leave those graphs out.
- `StreamingProgress` has one key, `progress_id(query number, block)`.
- The statement, error and plan of an operation are in `ClientTexts`, found by `ClientOperation.texts`. When `only_statement` is set, ignore the error and the plan.
- A log ending in `.inprogress` is listed as running even if it holds the application's end. That end is in `App.unlisted_end_time`.

What matters for later work on the replay:

- What an event does to Spark's limits depends on the order of Scala's and Java's hash maps. `scala_order.rs` has a small copy of `ConcurrentHashMap` for it.
- No size, loop or allocation may depend on a number in the log, such as "Number of Tasks". One small log with a huge number could stop the whole server.
- Texts that can be long are written when their owner ends, so that memory stays flat.
- A download holds a thread only while it makes a part, so stalled clients can't block the server.

## Rules that are easy to get wrong

- Spark reads a log that was cut off only if its name ends in `.inprogress`, or for a folder, its `appstatus` file's name does. In any other log, a broken line is an error.
- An event that is valid JSON but lacks a field stops the replay in Spark. What came before stays. So do we, and we report where.
- Spark checks its limits when it saves a row, not when it reads an event, and then drops a tenth of the limit at once. Which rows are left depends on when each one is saved. `stage_saved` and `job_saved` must be called exactly where Spark calls `update` or `liveUpdate`.
- Dropping a stage drops its tasks too, also when the stage starts over later.
- `Set[Int]` in Scala lists up to four values in the order they were added, and more than four by hash. `small_set_order` follows both. The job and stage lists of a query depend on it.
- Spark adds up a query's metrics once, when the query and all its jobs have ended. A task that ends later counts for nothing.
- A query plan can have hundreds of levels, more than serde_json allows by default and more than fit on a thread's stack.
- Text such as "1.0 KiB" comes from three different functions in Spark, with other limits and rounding: `Utils.bytesToString`, `Utils.msDurationToString` and `UIUtils.formatDuration`. Java's `%.1f` rounds half up from the shortest decimal form.
- In the task table, a bad parameter is a 500, because Spark throws. In the SQL and Connect lists it is a 404, and for a missing `userId` a 400.

## File Structure

| File | Responsibility |
| --- | --- |
| `crates/replay/src/log.rs`, `codecs.rs` | The files of a log, and their compression |
| `crates/replay/src/convert.rs` | Reading a log in parallel, and where to stop in a broken one |
| `crates/replay/src/limits.rs` | Spark's settings for how much to keep |
| `crates/replay/src/state/kept.rs` | What Spark would still have of one kind of row |
| `crates/replay/src/state/rdd_graph.rs` | The graph of a stage's RDDs |
| `crates/replay/src/state/plan.rs` | The graph of a query plan |
| `crates/replay/src/state/sql.rs` | Queries, their jobs, and their metrics |
| `crates/replay/src/state/streaming.rs` | Streaming queries and their reports |
| `crates/replay/src/state/clients.rs` | Sessions and operations of Spark Connect and the Thrift server |
| `crates/format/src/text.rs` | Numbers and dates as text, as Java and Spark write them |
| `crates/api/src/{sql,connect}.rs` | Their REST API |
| `crates/api/src/tasks/table.rs` | The task table of a stage page |
| `crates/api/src/download.rs` | The event logs as a zip file |
| `crates/replay/tests/stored.rs` | Compares what has no REST API with what Spark stores |
| `crates/api/tests/live/` | Seven logs, and what a Spark 4.4 server makes of them. Already in the repository, with the tools that made them. Its README explains each file |

---

### Task 1: Every compression, compacted logs, and logs that were cut off

**Files:**
- Create: `crates/replay/src/codecs.rs`
- Modify: `Cargo.toml`, `crates/replay/Cargo.toml`, `crates/replay/src/lib.rs`, `crates/replay/src/log.rs`, `crates/replay/src/convert.rs`, `crates/api/src/library.rs`, `crates/cli/src/main.rs`
- Test: `crates/replay/tests/log.rs`, `crates/replay/tests/convert.rs`, `crates/replay/tests/common/mod.rs`, `crates/api/tests/spark_results.rs`

**Interfaces:**
- Consumes: `State::new(writer, log_modified)`, `State::{apply, finish}`, `events::parse` from plan 2.
- Produces: `EventLog { files: Vec<PathBuf>, all_files: Vec<PathBuf>, completed: bool, modified: i64 }`; `EventLog::find(path: &Path) -> Result<EventLog>`; `log::open(path: &Path, cut_off_is_end: bool) -> Result<Box<dyn Read + Send>>`; `codecs::Blocks::new(codec: &str, input: R) -> Option<Blocks<R>>`, a `Read`; `convert(log: &EventLog, out_dir: &Path) -> Result<Stats>`; `Stats::stopped: Option<String>`, which says why the rest of the log was not read.

- [ ] **Step 1: Write the failing tests**

`answers_match_a_spark_4_4_server` skips the requests that later tasks bring.

`crates/replay/tests/log.rs`:

```diff
--- a/crates/replay/tests/log.rs
+++ b/crates/replay/tests/log.rs
@@ -1,31 +1,139 @@
-use shs_replay::log;
+use lz4_flex::block::compress;
+use shs_replay::log::{self, EventLog};
 use std::fs;
 use std::io::Read;
+use std::path::{Path, PathBuf};
+
+fn folder(names: &[&str]) -> tempfile::TempDir {
+    let dir = tempfile::tempdir().unwrap();
+    for name in names {
+        fs::write(dir.path().join(name), "").unwrap();
+    }
+    dir
+}
+
+fn names(files: &[PathBuf]) -> Vec<&str> {
+    files.iter().map(|path| path.file_name().unwrap().to_str().unwrap()).collect()
+}
 
 #[test]
 fn rolling_files_come_in_number_order() {
+    let dir = folder(&["events_10_app", "events_9_app", "appstatus_app", "events_8_app.zstd"]);
+    let log = EventLog::find(dir.path()).unwrap();
+    assert_eq!(names(&log.files), ["events_8_app.zstd", "events_9_app", "events_10_app"]);
+    assert_eq!(log.all_files.len(), 4);
+    assert!(log.completed);
+}
+
+#[test]
+fn a_compacted_file_replaces_the_ones_before_it() {
+    let dir = folder(&[
+        "appstatus_app.inprogress",
+        "events_1_app.lz4.compact",
+        "events_2_app.lz4",
+        "events_3_app.lz4",
+        "events_3_app.lz4.compact",
+        "events_4_app.lz4",
+    ]);
+    let log = EventLog::find(dir.path()).unwrap();
+    assert_eq!(names(&log.files), ["events_3_app.lz4.compact", "events_4_app.lz4"]);
+    assert!(!log.completed);
+}
+
+#[test]
+fn a_single_file_tells_by_its_name_whether_it_is_complete() {
+    let dir = folder(&["app.zstd", "app.zstd.inprogress"]);
+    assert!(EventLog::find(&dir.path().join("app.zstd")).unwrap().completed);
+    assert!(!EventLog::find(&dir.path().join("app.zstd.inprogress")).unwrap().completed);
+}
+
+#[test]
+fn rejects_folders_with_missing_files() {
+    for (names, message) in [
+        (&["events_1_app", "events_3_app", "appstatus_app"][..], "events_3 follows events_1"),
+        (&["events_1_app", "events_1_app.zstd", "appstatus_app"], "events_1 follows events_1"),
+        (&["events_1_app"], "no appstatus file"),
+        (&["appstatus_app"], "no event files"),
+    ] {
+        let error = EventLog::find(folder(names).path()).unwrap_err().to_string();
+        assert!(error.contains(message), "{error}");
+    }
+}
+
+fn read(path: &Path, cut_off_is_end: bool) -> std::io::Result<Vec<u8>> {
+    let mut text = Vec::new();
+    log::open(path, cut_off_is_end).unwrap().read_to_end(&mut text)?;
+    Ok(text)
+}
+
+fn lz4_block(method: u8, packed: &[u8], len: usize) -> Vec<u8> {
+    let sizes = [packed.len() as u32, len as u32, 0].map(u32::to_le_bytes).concat();
+    [b"LZ4Block", &[method][..], &sizes, packed].concat()
+}
+
+/// "hello hello hello " twice, in two streams, as each codec writes it.
+fn packed(codec: &str) -> Vec<u8> {
+    let text = b"hello hello hello ";
+    let one = match codec {
+        "zstd" => zstd::encode_all(&text[..], 1).unwrap(),
+        "lz4" => [
+            lz4_block(0x26, &compress(&text[..12]), 12),
+            lz4_block(0x16, &text[12..], 6),
+            lz4_block(0x16, b"", 0),
+        ]
+        .concat(),
+        "snappy" => {
+            let block = snap::raw::Encoder::new().compress_vec(text).unwrap();
+            let len = (block.len() as u32).to_be_bytes();
+            [b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01", &len[..], &block].concat()
+        }
+        // "hello " as new bytes, then a copy of 10 bytes from 6 back, then the last two.
+        "lzf" => b"ZV\x01\0\x0d\0\x12\x05hello \xe0\x01\x05\x01o ".to_vec(),
+        _ => unreachable!(),
+    };
+    [one.clone(), one].concat()
+}
+
+#[test]
+fn unpacks_every_codec_of_spark() {
     let dir = tempfile::tempdir().unwrap();
-    for name in ["events_10_app", "events_9_app", "appstatus_app", "events_8_app.zstd"] {
-        fs::write(dir.path().join(name), "").unwrap();
+    let text = b"hello hello hello ".repeat(2);
+    for codec in ["zstd", "lz4", "snappy", "lzf"] {
+        let packed = packed(codec);
+        for name in [format!("app.{codec}"), format!("app.{codec}.inprogress.compact")] {
+            let path = dir.path().join(name);
+            fs::write(&path, &packed).unwrap();
+            assert_eq!(read(&path, false).unwrap(), text, "{codec}");
+        }
+        // Without its end, the file is an error or gives what comes before the cut.
+        let path = dir.path().join(format!("app.{codec}"));
+        fs::write(&path, &packed[..packed.len() - 1]).unwrap();
+        assert!(read(&path, false).is_err(), "{codec}");
+        let start = read(&path, true).unwrap();
+        assert!(start.len() >= 18 && text.starts_with(&start), "{codec}: {start:?}");
     }
-    let names: Vec<_> =
-        log::files(dir.path()).unwrap().iter().map(|p| p.file_name().unwrap().to_owned()).collect();
-    assert_eq!(names, ["events_8_app.zstd", "events_9_app", "events_10_app"]);
+    fs::write(dir.path().join("app.br"), "").unwrap();
+    let error = log::open(&dir.path().join("app.br"), false).err().unwrap().to_string();
+    assert!(error.contains("unknown event log codec br"), "{error}");
 }
 
 #[test]
-fn opens_plain_and_zstd_and_names_other_codecs() {
+fn damaged_blocks_are_errors() {
     let dir = tempfile::tempdir().unwrap();
-    let packed = [&b"hel"[..], b"lo"].map(|part| zstd::encode_all(part, 1).unwrap()).concat();
-    for (name, bytes) in [("app", &b"hello"[..]), ("app.zstd.inprogress", &packed)] {
-        fs::write(dir.path().join(name), bytes).unwrap();
-        let mut text = String::new();
-        log::open(&dir.path().join(name)).unwrap().read_to_string(&mut text).unwrap();
-        assert_eq!(text, "hello", "{name}");
+    for codec in ["lz4", "snappy", "lzf"] {
+        let good = packed(codec);
+        let path = dir.path().join(format!("app.{codec}"));
+        for position in 0..good.len() {
+            for value in [0, 0x7f, 0xff] {
+                let mut bad = good.clone();
+                bad[position] = value;
+                fs::write(&path, bad).unwrap();
+                let _ = read(&path, false); // must not panic
+            }
+        }
+        fs::write(&path, "no such block, but long enough").unwrap();
+        assert!(read(&path, false).is_err(), "{codec}");
     }
-    fs::write(dir.path().join("app.lz4"), "").unwrap();
-    let error = log::open(&dir.path().join("app.lz4")).err().unwrap().to_string();
-    assert!(error.contains("lz4"), "{error}");
 }
 
 #[test]
@@ -39,19 +147,3 @@ fn chunks_never_split_a_line() {
     assert_eq!(chunks.concat().as_bytes(), text);
     assert!(chunks[..chunks.len() - 1].iter().all(|c| c.ends_with('\n')), "{chunks:?}");
 }
-
-#[test]
-fn rejects_missing_and_compacted_files() {
-    for (names, message) in [
-        (["events_1_app", "events_3_app"], "events_3 follows events_1"),
-        (["events_1_app", "events_1_app.zstd"], "events_1 follows events_1"),
-        (["events_1_app.compact", "events_2_app"], "compacted"),
-    ] {
-        let dir = tempfile::tempdir().unwrap();
-        for name in names {
-            fs::write(dir.path().join(name), "").unwrap();
-        }
-        let error = log::files(dir.path()).unwrap_err().to_string();
-        assert!(error.contains(message), "{error}");
-    }
-}
```

`crates/replay/tests/convert.rs`:

```diff
--- a/crates/replay/tests/convert.rs
+++ b/crates/replay/tests/convert.rs
@@ -3,7 +3,8 @@ use common::*;
 use shs_format::columns::{ERROR, METRICS, STATUS, TASK_ID, metric};
 use shs_format::container::{BlockKind, Reader};
 use shs_format::proto::{App, Jobs, Stages};
-use shs_replay::convert::convert;
+use shs_replay::convert::{Stats, convert};
+use shs_replay::log::EventLog;
 use std::fs;
 
 const GC_TIME: u32 = METRICS + metric::GC_TIME as u32;
@@ -52,7 +53,7 @@ fn converts_a_single_plain_file() {
     let dir = tempfile::tempdir().unwrap();
     let log = dir.path().join("app-1");
     fs::write(&log, lines().join("\n")).unwrap(); // no newline at the end
-    let stats = convert(&log, &dir.path().join("out")).unwrap();
+    let stats = convert(&EventLog::find(&log).unwrap(), &dir.path().join("out")).unwrap();
     assert_eq!((stats.events, stats.tasks), (13, 3));
     check(&history(&lines()));
 }
@@ -69,7 +70,7 @@ fn converts_a_rolling_zstd_log_in_number_order() {
         let packed = zstd::encode_all(text.as_bytes(), 1).unwrap();
         fs::write(log.join(format!("events_{number}_app-1.zstd")), packed).unwrap();
     }
-    convert(&log, &dir.path().join("out")).unwrap();
+    convert(&EventLog::find(&log).unwrap(), &dir.path().join("out")).unwrap();
     let reader = Reader::open(&dir.path().join("out")).unwrap();
     check(&History::new(dir, reader));
 }
@@ -82,7 +83,10 @@ fn bad_input_is_an_error_and_leaves_no_file() {
         let log = dir.path().join("app-1");
         let text = [app_start().as_bytes(), bad, app_end().as_bytes()].join(&b'\n');
         fs::write(&log, text).unwrap();
-        let error = format!("{:#}", convert(&log, &dir.path().join("out")).unwrap_err());
+        let error = format!(
+            "{:#}",
+            convert(&EventLog::find(&log).unwrap(), &dir.path().join("out")).unwrap_err()
+        );
         assert!(error.contains("app-1, line 2:"), "{error}");
         assert!(Reader::open(&dir.path().join("out")).is_err());
     }
@@ -95,19 +99,62 @@ fn events_with_other_spacing_are_read() {
     check(&history(&spaced));
 }
 
-#[test]
-fn a_bad_line_is_named_by_file_and_number() {
+fn rolling(status: &str, files: &[&str]) -> tempfile::TempDir {
     let dir = tempfile::tempdir().unwrap();
     let log = dir.path().join("eventlog_v2_app");
     fs::create_dir(&log).unwrap();
-    let good = app_end();
-    fs::write(log.join("events_1_app"), format!("{good}\n")).unwrap();
+    fs::write(log.join(status), "").unwrap();
+    for (position, text) in files.iter().enumerate() {
+        fs::write(log.join(format!("events_{}_app", position + 1)), text).unwrap();
+    }
+    dir
+}
+
+fn convert_rolling(dir: &tempfile::TempDir) -> anyhow::Result<Stats> {
+    let log = EventLog::find(&dir.path().join("eventlog_v2_app")).unwrap();
+    convert(&log, &dir.path().join("out"))
+}
+
+#[test]
+fn a_bad_line_is_named_by_file_and_number() {
     // The bad lines are over 4 MB into the file, so the count must carry over between chunks.
+    let good = app_end() + "\n";
+    let text = format!("{}no event\n{good}", good.repeat(100_000));
+    let error = convert_rolling(&rolling("appstatus_app", &[&good, &text])).unwrap_err();
+    assert!(format!("{error:#}").contains("events_2_app, line 100001:"), "{error:#}");
+}
+
+#[test]
+fn stops_at_an_event_that_lacks_a_field() {
+    let start = app_start() + "\n";
     let bad = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":"x"}"#;
-    let text = format!("{}\n{bad}\n{bad}\n", format!("{good}\n").repeat(100_000));
-    fs::write(log.join("events_2_app"), text).unwrap();
-    let error = format!("{:#}", convert(&log, &dir.path().join("out")).unwrap_err());
-    assert!(error.contains("events_2_app, line 100002:"), "{error}");
+    let files = [&start, &format!("{start}{bad}\n{}", app_end()), &app_end()];
+    let dir = rolling("appstatus_app", &files.map(|text| text.as_str()));
+    let stats = convert_rolling(&dir).unwrap();
+    let stopped = stats.stopped.unwrap();
+    assert!(stopped.contains("events_2_app, line 2:"), "{stopped}");
+    assert_eq!(stats.events, 2);
+    let reader = Reader::open(&dir.path().join("out")).unwrap();
+    assert!(!reader.message::<App>(BlockKind::App, 0, 0).unwrap().unwrap().completed);
+}
+
+#[test]
+fn half_a_line_may_end_a_file_of_an_application_that_did_not_end() {
+    let (start, end) = (app_start() + "\n", app_end());
+    // Both the first and the last file are cut off, the last one inside a character.
+    let files = [format!("{start}{{\"Event\":"), format!("{end}\n{{\"Event\":\"é")];
+    let files = [files[0].as_bytes(), &files[1].as_bytes()[..files[1].len() - 1]];
+    for (status, fits) in [("appstatus_app.inprogress", true), ("appstatus_app", false)] {
+        let dir = rolling(status, &["", ""]);
+        for (position, text) in files.iter().enumerate() {
+            let name = format!("eventlog_v2_app/events_{}_app", position + 1);
+            fs::write(dir.path().join(name), text).unwrap();
+        }
+        assert_eq!(convert_rolling(&dir).ok().map(|stats| stats.events), fits.then_some(2));
+    }
+    // The same line is an error when more follows.
+    let text = format!("{start}{{\"Event\":\n{end}");
+    assert!(convert_rolling(&rolling("appstatus_app.inprogress", &[&text])).is_err());
 }
 
 #[test]
@@ -115,6 +162,7 @@ fn a_log_without_an_application_is_an_error() {
     let dir = tempfile::tempdir().unwrap();
     let log = dir.path().join("app-1");
     fs::write(&log, app_end()).unwrap();
-    let error = convert(&log, &dir.path().join("out")).unwrap_err().to_string();
+    let error =
+        convert(&EventLog::find(&log).unwrap(), &dir.path().join("out")).unwrap_err().to_string();
     assert!(error.contains("no application start"), "{error}");
 }
```

`crates/replay/tests/common/mod.rs`:

```diff
--- a/crates/replay/tests/common/mod.rs
+++ b/crates/replay/tests/common/mod.rs
@@ -3,6 +3,7 @@
 use shs_format::container::{BlockKind, Reader};
 use shs_format::tasks::{Column, TaskBlock};
 use shs_replay::convert::convert;
+use shs_replay::log::EventLog;
 
 /// The converted log. Its folder goes away with it.
 pub struct History {
@@ -14,7 +15,7 @@ pub fn history(lines: &[String]) -> History {
     let dir = tempfile::tempdir().unwrap();
     let log = dir.path().join("app-1");
     std::fs::write(&log, lines.join("\n")).unwrap();
-    convert(&log, &dir.path().join("out")).unwrap();
+    convert(&EventLog::find(&log).unwrap(), &dir.path().join("out")).unwrap();
     let reader = Reader::open(&dir.path().join("out")).unwrap();
     History::new(dir, reader)
 }
```

`crates/api/tests/spark_results.rs`:

```diff
--- a/crates/api/tests/spark_results.rs
+++ b/crates/api/tests/spark_results.rs
@@ -104,12 +104,28 @@ fn answers_match_what_spark_saved() {
 #[test]
 fn answers_match_a_spark_server_for_more_rules() {
     let (_store, library) = open("rules/logs");
-    let answers = std::fs::read_to_string(tests("rules/answers.jsonl")).unwrap();
-    let results = answers.lines().map(|line| {
+    check_saved(&library, "rules/answers.jsonl", 59);
+}
+
+fn check_saved(library: &Library, answers: &str, count: usize) {
+    let answers = std::fs::read_to_string(tests(answers)).unwrap();
+    let later = |line: &&str| {
+        !line.contains("/taskTable") && !line.contains("/connect/") && !line.contains("/sql")
+    };
+    let known = answers.lines().filter(later);
+    let results = known.map(|line| {
         let saved: Value = serde_json::from_str(line).unwrap();
-        check(&library, saved["request"].as_str().unwrap(), saved["answer"].clone())
+        check(library, saved["request"].as_str().unwrap(), saved["answer"].clone())
     });
-    assert_all_match(results.collect(), 59);
+    assert_all_match(results.collect(), count);
+}
+
+/// Logs in every compression. The answers are those of a Spark history server built from
+/// branch-4.4 at 972cdf7a.
+#[test]
+fn answers_match_a_spark_4_4_server() {
+    let (_store, library) = open("live/logs");
+    check_saved(&library, "live/answers.jsonl", 84);
 }
 
 #[test]
```

- [ ] **Step 2: Run the tests to make sure they fail**

Run: `cargo test --workspace`
Expected: FAIL to compile, because `EventLog` does not exist

- [ ] **Step 3: Read the block formats**

Spark writes lz4 and lzf in blocks of its own libraries' formats, and snappy with the header of `snappy-java`. A file can hold several streams, one after another.

`Cargo.toml`:

```diff
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -12,6 +12,7 @@ anyhow = "1"
 axum = { version = "0.8", default-features = false, features = ["http1", "tokio"] }
 crc32c = "0.6"
 form_urlencoded = "1"
+lz4_flex = { version = "0.11", default-features = false, features = ["safe-decode", "std"] }
 percent-encoding = "2"
 prost = "0.14"
 prost-build = "0.14"
@@ -21,6 +22,7 @@ rayon = "1"
 regex = "1"
 serde = { version = "1", features = ["derive"] }
 serde_json = { version = "1", features = ["raw_value"] }
+snap = "1"
 tempfile = "3"
 tokio = { version = "1", features = ["net", "rt-multi-thread"] }
 zstd = "0.13"
```

`crates/replay/Cargo.toml`:

```diff
--- a/crates/replay/Cargo.toml
+++ b/crates/replay/Cargo.toml
@@ -6,11 +6,13 @@ license.workspace = true
 
 [dependencies]
 anyhow.workspace = true
+lz4_flex.workspace = true
 prost.workspace = true
 rayon.workspace = true
 serde.workspace = true
 serde_json.workspace = true
 shs-format = { path = "../format" }
+snap.workspace = true
 zstd.workspace = true
 
 [dev-dependencies]
```

`crates/replay/src/lib.rs`:

```diff
--- a/crates/replay/src/lib.rs
+++ b/crates/replay/src/lib.rs
@@ -1,5 +1,6 @@
 //! Turns Spark event logs into history files.
 mod accumulables;
+mod codecs;
 mod columns;
 pub mod convert;
 pub mod events;
```

`crates/replay/src/codecs.rs` (new):

```rust
//! The compressed streams Spark can write event logs in, apart from zstd. Each is a series of
//! blocks in the format of the Java library that Spark uses.
use std::io::{Error, ErrorKind, Read, Result};

/// Reads the next block and unpacks it into the empty `out`. Returns false at the end.
type NextBlock = fn(input: &mut dyn Read, packed: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<bool>;

pub struct Blocks<R> {
    input: R,
    next: NextBlock,
    packed: Vec<u8>,
    block: Vec<u8>,
    position: usize,
}

impl<R: Read> Blocks<R> {
    /// The reader for a codec by Spark's name for it.
    pub fn new(codec: &str, input: R) -> Option<Self> {
        let next = match codec {
            "lz4" => lz4,
            "lzf" => lzf,
            "snappy" => snappy,
            _ => return None,
        };
        Some(Self { input, next, packed: Vec::new(), block: Vec::new(), position: 0 })
    }
}

impl<R: Read> Read for Blocks<R> {
    fn read(&mut self, buffer: &mut [u8]) -> Result<usize> {
        while self.position == self.block.len() {
            self.block.clear();
            self.position = 0;
            if !(self.next)(&mut self.input, &mut self.packed, &mut self.block)? {
                return Ok(0);
            }
        }
        let read = (&self.block[self.position..]).read(buffer)?;
        self.position += read;
        Ok(read)
    }
}

/// Fills `buffer`, or returns false when the input is at its end.
fn fill(input: &mut dyn Read, buffer: &mut [u8]) -> Result<bool> {
    let first = loop {
        match input.read(buffer) {
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            read => break read?,
        }
    };
    if first == 0 {
        return Ok(false);
    }
    input.read_exact(&mut buffer[first..])?;
    Ok(true)
}

/// Reads `len` bytes. The length can be wrong, so it does not reserve memory for more than a
/// block should have.
fn take(input: &mut dyn Read, len: usize, into: &mut Vec<u8>) -> Result<()> {
    into.clear();
    match input.take(len as u64).read_to_end(into)? == len {
        true => Ok(()),
        false => Err(ErrorKind::UnexpectedEof.into()),
    }
}

fn damaged(what: &str) -> Error {
    Error::new(ErrorKind::InvalidData, format!("damaged {what} block"))
}

/// `LZ4BlockOutputStream` of lz4-java. An empty block ends a stream, and another may follow.
fn lz4(input: &mut dyn Read, packed: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<bool> {
    let mut header = [0; 21]; // magic, method, packed size, size, checksum
    if !fill(input, &mut header)? {
        return Ok(false);
    }
    let size = |at: usize| u32::from_le_bytes([0, 1, 2, 3].map(|i| header[at + i])) as usize;
    let (packed_len, len) = (size(9), size(13));
    if &header[..8] != b"LZ4Block" || len > 1 << 25 {
        return Err(damaged("lz4"));
    }
    match header[8] & 0xf0 {
        0x10 => take(input, packed_len, out)?,
        0x20 => {
            take(input, packed_len, packed)?;
            out.resize(len, 0);
            let written = lz4_flex::block::decompress_into(packed, out);
            written.ok().filter(|written| *written == len).ok_or_else(|| damaged("lz4"))?;
        }
        _ => return Err(damaged("lz4")),
    }
    Ok(true)
}

/// `SnappyOutputStream` of snappy-java. A new stream starts with a header of 16 bytes.
fn snappy(input: &mut dyn Read, packed: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<bool> {
    let mut word = [0; 4];
    if !fill(input, &mut word)? {
        return Ok(false);
    }
    if word == [0x82, b'S', b'N', b'A'] {
        input.read_exact(&mut [0; 12])?;
        return Ok(true);
    }
    take(input, u32::from_be_bytes(word) as usize, packed)?;
    *out = snap::raw::Decoder::new().decompress_vec(packed).map_err(|_| damaged("snappy"))?;
    Ok(true)
}

/// `LZFOutputStream` of compress-lzf.
fn lzf(input: &mut dyn Read, packed: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<bool> {
    let mut header = [0; 5]; // "ZV", type, size
    if !fill(input, &mut header)? {
        return Ok(false);
    }
    let len = usize::from(u16::from_be_bytes([header[3], header[4]]));
    match &header[..3] {
        b"ZV\0" => take(input, len, out)?,
        b"ZV\x01" => {
            let mut size = [0; 2];
            input.read_exact(&mut size)?;
            take(input, len, packed)?;
            unpack_lzf(packed, out).ok_or_else(|| damaged("lzf"))?;
            if out.len() != usize::from(u16::from_be_bytes(size)) {
                return Err(damaged("lzf"));
            }
        }
        _ => return Err(damaged("lzf")),
    }
    Ok(true)
}

/// A control byte starts each piece: below 32 come new bytes, otherwise a copy of earlier ones.
fn unpack_lzf(packed: &[u8], out: &mut Vec<u8>) -> Option<()> {
    let mut input = packed.iter().map(|&byte| usize::from(byte));
    while let Some(control) = input.next() {
        if control < 32 {
            for _ in 0..=control {
                out.push(input.next()? as u8);
            }
            continue;
        }
        let mut len = (control >> 5) + 2;
        if len == 9 {
            len += input.next()?;
        }
        let back = ((control & 31) << 8) + input.next()? + 1;
        let start = out.len().checked_sub(back)?;
        for at in start..start + len {
            out.push(out[at]); // the copy can overlap what it adds
        }
    }
    Some(())
}
```

- [ ] **Step 4: Find a log's files**

`crates/replay/src/log.rs`:

```diff
--- a/crates/replay/src/log.rs
+++ b/crates/replay/src/log.rs
@@ -1,50 +1,105 @@
-//! Opens single-file and rolling event logs as one stream of lines.
+//! Finds an event log's files and opens each as a stream of lines.
+use crate::codecs::Blocks;
 use anyhow::{Context, Result, bail, ensure};
 use std::fs::File;
-use std::io::{BufReader, Read};
+use std::io::{BufReader, ErrorKind, Read};
 use std::path::{Path, PathBuf};
 use std::time::UNIX_EPOCH;
 
-/// The log's files in write order. A rolling log is a folder of `events_<n>_<app>` files.
-pub fn files(path: &Path) -> Result<Vec<PathBuf>> {
-    if path.is_file() {
-        return Ok(vec![path.to_owned()]);
-    }
-    let mut parts = Vec::new();
-    for entry in std::fs::read_dir(path).with_context(|| format!("open {}", path.display()))? {
-        let path = entry?.path();
-        let name = path.file_name().unwrap_or_default().to_string_lossy();
-        if let Some(rest) = name.strip_prefix("events_") {
-            let number = rest.split('_').next().unwrap_or_default();
-            let number: u64 =
-                number.parse().with_context(|| format!("bad log file name {name}"))?;
-            ensure!(!name.ends_with(".compact"), "compacted logs are not supported yet: {name}");
-            parts.push((number, path));
+const COMPACTED: &str = ".compact";
+const IN_PROGRESS: &str = ".inprogress";
+
+/// A single file, or a folder of `events_<n>_<app>` files.
+#[derive(Debug, Clone, PartialEq)]
+pub struct EventLog {
+    /// The files to read, in write order.
+    pub files: Vec<PathBuf>,
+    /// All files, for a download.
+    pub all_files: Vec<PathBuf>,
+    /// False while the application writes the log, and for good if it was killed. Then the end of
+    /// a file can be missing.
+    pub completed: bool,
+    /// When the log last changed, in milliseconds since 1970.
+    pub modified: i64,
+}
+
+impl EventLog {
+    pub fn find(path: &Path) -> Result<Self> {
+        if !path.is_dir() {
+            let files = vec![path.to_owned()];
+            let completed = !name(path).trim_end_matches(COMPACTED).ends_with(IN_PROGRESS);
+            let modified = modified(path)?;
+            return Ok(Self { all_files: files.clone(), files, completed, modified });
         }
+        let entries =
+            std::fs::read_dir(path).with_context(|| format!("open {}", path.display()))?;
+        let mut all_files =
+            entries.map(|entry| Ok(entry?.path())).collect::<Result<Vec<PathBuf>>>()?;
+        all_files.sort();
+        let status = all_files.iter().find(|path| name(path).starts_with("appstatus_"));
+        let status = status.with_context(|| format!("{} has no appstatus file", path.display()))?;
+        let completed = !name(status).ends_with(IN_PROGRESS);
+
+        let mut parts = Vec::new();
+        for path in &all_files {
+            let name = name(path);
+            if let Some(rest) = name.strip_prefix("events_") {
+                let number = rest.split('_').next().unwrap_or_default();
+                let number: u64 =
+                    number.parse().with_context(|| format!("bad log file name {name}"))?;
+                parts.push((number, name.ends_with(COMPACTED), path.clone()));
+            }
+        }
+        parts.sort();
+        // A compacted file holds what still matters of all files up to its number.
+        if let Some(last) = parts.iter().rposition(|(_, compacted, _)| *compacted) {
+            parts.drain(..last);
+        }
+        for pair in parts.windows(2) {
+            let (last, next) = (pair[0].0, pair[1].0);
+            ensure!(next == last + 1, "{}: events_{next} follows events_{last}", path.display());
+        }
+        let files: Vec<_> = parts.into_iter().map(|(_, _, path)| path).collect();
+        let last =
+            files.last().with_context(|| format!("{} has no event files", path.display()))?;
+        let modified = modified(last)?;
+        Ok(Self { files, all_files, completed, modified })
     }
-    ensure!(!parts.is_empty(), "{} has no event files", path.display());
-    parts.sort();
-    for pair in parts.windows(2) {
-        let (last, next) = (pair[0].0, pair[1].0);
-        ensure!(next == last + 1, "{}: events_{next} follows events_{last}", path.display());
-    }
-    Ok(parts.into_iter().map(|(_, path)| path).collect())
 }
 
-/// When the log last changed, in milliseconds since 1970.
-pub fn modified(files: &[PathBuf]) -> Result<i64> {
-    let last = files.last().context("the log has no files")?;
-    let time = std::fs::metadata(last)?.modified()?;
-    Ok(time.duration_since(UNIX_EPOCH)?.as_millis() as i64)
+fn name(path: &Path) -> std::borrow::Cow<'_, str> {
+    path.file_name().unwrap_or_default().to_string_lossy()
+}
+
+fn modified(path: &Path) -> Result<i64> {
+    let meta = std::fs::metadata(path).with_context(|| format!("open {}", path.display()))?;
+    Ok(meta.modified()?.duration_since(UNIX_EPOCH)?.as_millis() as i64)
 }
 
-pub fn open(path: &Path) -> Result<Box<dyn Read + Send>> {
+/// With `cut_off_is_end`, a compressed file without its end is read as far as it goes.
+pub fn open(path: &Path, cut_off_is_end: bool) -> Result<Box<dyn Read + Send>> {
     let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
-    let name = path.file_name().unwrap_or_default().to_string_lossy();
-    match name.trim_end_matches(".inprogress").rsplit_once('.').map(|(_, codec)| codec) {
-        None => Ok(Box::new(BufReader::new(file))),
-        Some("zstd") => Ok(Box::new(zstd::Decoder::new(file)?)),
-        Some(codec) => bail!("unsupported event log codec {codec}"),
+    let name = name(path);
+    let name = name.trim_end_matches(COMPACTED).trim_end_matches(IN_PROGRESS);
+    let input: Box<dyn Read + Send> = match name.rsplit_once('.') {
+        None => return Ok(Box::new(file)),
+        Some((_, "zstd")) => Box::new(zstd::Decoder::new(file)?),
+        Some((_, codec)) => match Blocks::new(codec, BufReader::new(file)) {
+            Some(blocks) => Box::new(blocks),
+            None => bail!("unknown event log codec {codec}"),
+        },
+    };
+    Ok(if cut_off_is_end { Box::new(UntilCut(input)) } else { input })
+}
+
+struct UntilCut(Box<dyn Read + Send>);
+
+impl Read for UntilCut {
+    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
+        match self.0.read(buffer) {
+            Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(0),
+            read => read,
+        }
     }
 }
 
```

- [ ] **Step 5: Tell a cut-off line from a broken one**

`crates/replay/src/convert.rs`:

```diff
--- a/crates/replay/src/convert.rs
+++ b/crates/replay/src/convert.rs
@@ -1,21 +1,26 @@
 //! Reads a log once: chunks are parsed in parallel, then applied in log order.
 use crate::events::{Event, parse};
-use crate::log;
+use crate::log::{self, EventLog};
 use crate::state::State;
 use anyhow::{Context, Result};
 use rayon::prelude::*;
+use serde_json::error::Category;
 use shs_format::container::Writer;
 use std::path::{Path, PathBuf};
 use std::sync::Arc;
 use std::sync::mpsc::{SyncSender, sync_channel};
 
 const CHUNK_BYTES: usize = 4 << 20;
+/// Spark skips longer lines.
+const MAX_LINE_BYTES: usize = 256 << 20;
 
-#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
+#[derive(Debug, Default, Clone, PartialEq, Eq)]
 pub struct Stats {
     pub bytes: u64,
     pub events: u64,
     pub tasks: u64,
+    /// Why the rest of the log was not read. Like Spark, we stop at an event that lacks a field.
+    pub stopped: Option<String>,
 }
 
 /// Whole lines from one log file.
@@ -25,9 +30,8 @@ struct Chunk {
 }
 
 /// A reader, the parsers and this thread each work ahead of the next, a few chunks at most.
-pub fn convert(log_path: &Path, out_dir: &Path) -> Result<Stats> {
-    let files = log::files(log_path)?;
-    let mut state = State::new(Writer::create(out_dir)?, log::modified(&files)?);
+pub fn convert(log: &EventLog, out_dir: &Path) -> Result<Stats> {
+    let mut state = State::new(Writer::create(out_dir)?, log.modified);
     let mut stats = Stats::default();
     let threads = rayon::current_num_threads();
     let (send_chunk, chunks) = sync_channel::<Result<Chunk>>(threads);
@@ -35,8 +39,8 @@ pub fn convert(log_path: &Path, out_dir: &Path) -> Result<Stats> {
 
     std::thread::scope(|scope| -> Result<()> {
         scope.spawn(move || {
-            for file in files {
-                if let Err(error) = read_file(file, &send_chunk) {
+            for file in &log.files {
+                if let Err(error) = read_file(file, !log.completed, &send_chunk) {
                     // The receiver only goes away after its own error, which is reported instead.
                     let _ = send_chunk.send(Err(error));
                     return;
@@ -66,23 +70,36 @@ pub fn convert(log_path: &Path, out_dir: &Path) -> Result<Stats> {
                 }
             }
         });
-        let parsed = parsed; // dropped on error, which stops the other two
+        let parsed = parsed; // dropped on return, which stops the other two
         let (mut file, mut lines_before) = (Arc::new(PathBuf::new()), 0);
+        let mut broken_end: Option<anyhow::Error> = None;
         for batch in &parsed {
             for chunk in batch? {
                 if file != chunk.path {
                     (file, lines_before) = (chunk.path, 0);
+                } else if let Some(error) = broken_end {
+                    return Err(error); // it was not the end of the file
                 }
-                let events = chunk.events.map_err(|error| {
-                    let line = lines_before + chunk.lines + 1;
-                    error.context(format!("{}, line {line}", file.display()))
-                })?;
-                lines_before += chunk.lines;
+                broken_end = None;
                 stats.bytes += chunk.bytes;
-                stats.events += events.len() as u64;
-                for event in events {
+                stats.events += chunk.events.len() as u64;
+                for event in chunk.events {
                     state.apply(event)?;
                 }
+                if let Some(problem) = chunk.problem {
+                    let line = lines_before + chunk.lines + 1;
+                    let error = problem.error.context(format!("{}, line {line}", file.display()));
+                    match problem.kind {
+                        Kind::Unexpected => {
+                            stats.stopped = Some(format!("{error:#}"));
+                            return Ok(());
+                        }
+                        // An application that was killed can leave half a line.
+                        Kind::BrokenEnd if !log.completed => broken_end = Some(error),
+                        _ => return Err(error),
+                    }
+                }
+                lines_before += chunk.lines;
             }
         }
         Ok(())
@@ -91,9 +108,9 @@ pub fn convert(log_path: &Path, out_dir: &Path) -> Result<Stats> {
     Ok(stats)
 }
 
-fn read_file(path: PathBuf, send: &SyncSender<Result<Chunk>>) -> Result<()> {
-    let path = Arc::new(path);
-    let mut input = log::open(&path)?;
+fn read_file(path: &Path, cut_off_is_end: bool, send: &SyncSender<Result<Chunk>>) -> Result<()> {
+    let path = Arc::new(path.to_owned());
+    let mut input = log::open(&path, cut_off_is_end)?;
     let mut carry = Vec::new();
     loop {
         let mut text = Vec::with_capacity(CHUNK_BYTES + (64 << 10));
@@ -108,28 +125,64 @@ fn read_file(path: PathBuf, send: &SyncSender<Result<Chunk>>) -> Result<()> {
 struct Parsed {
     path: Arc<PathBuf>,
     bytes: u64,
-    events: Result<Vec<Event>>,
-    /// All lines, or how many come before the error.
+    events: Vec<Event>,
+    /// All lines, or how many come before the problem.
     lines: usize,
+    problem: Option<Problem>,
 }
 
-fn parse_chunk(chunk: Chunk) -> Parsed {
-    let mut lines = 0;
-    let events = parse_lines(&chunk.text, &mut lines);
-    Parsed { path: chunk.path, bytes: chunk.text.len() as u64, events, lines }
+struct Problem {
+    error: anyhow::Error,
+    kind: Kind,
 }
 
-fn parse_lines(text: &[u8], lines: &mut usize) -> Result<Vec<Event>> {
+enum Kind {
+    /// Not JSON.
+    Broken,
+    /// Not JSON, but nothing follows it in this chunk.
+    BrokenEnd,
+    /// Not what the event should look like.
+    Unexpected,
+}
+
+fn parse_chunk(chunk: Chunk) -> Parsed {
+    let bytes = chunk.text.len() as u64;
+    let mut parsed =
+        Parsed { path: chunk.path, bytes, events: Vec::new(), lines: 0, problem: None };
     // Checked once here, so that the JSON parser needn't check each string.
-    let text = std::str::from_utf8(text).inspect_err(|error| {
-        *lines = text[..error.valid_up_to()].iter().filter(|&&byte| byte == b'\n').count();
-    })?;
-    let mut events = Vec::new();
-    for line in text.lines() {
-        if !line.is_empty() {
-            events.extend(parse(line)?);
+    let (text, invalid) = match std::str::from_utf8(&chunk.text) {
+        Ok(text) => (text, None),
+        Err(error) => {
+            let valid = &chunk.text[..error.valid_up_to()];
+            let start = valid.iter().rposition(|&byte| byte == b'\n').map_or(0, |end| end + 1);
+            let last = !chunk.text[start..].contains(&b'\n');
+            (std::str::from_utf8(&valid[..start]).unwrap_or_default(), Some((error, last)))
+        }
+    };
+    let mut lines = text.lines();
+    while let Some(line) = lines.next() {
+        if !line.is_empty() && line.len() <= MAX_LINE_BYTES {
+            match parse(line) {
+                Ok(event) => parsed.events.extend(event),
+                Err(error) => {
+                    let json = error.downcast_ref::<serde_json::Error>().map(|e| e.classify());
+                    let kind = match json {
+                        Some(Category::Syntax | Category::Eof) if lines.next().is_some() => {
+                            Kind::Broken
+                        }
+                        Some(Category::Syntax | Category::Eof) => Kind::BrokenEnd,
+                        _ => Kind::Unexpected,
+                    };
+                    parsed.problem = Some(Problem { error, kind });
+                    return parsed;
+                }
+            }
         }
-        *lines += 1;
+        parsed.lines += 1;
     }
-    Ok(events)
+    parsed.problem = invalid.map(|(error, last)| Problem {
+        error: error.into(),
+        kind: if last { Kind::BrokenEnd } else { Kind::Broken },
+    });
+    parsed
 }
```

`crates/api/src/library.rs`:

```diff
--- a/crates/api/src/library.rs
+++ b/crates/api/src/library.rs
@@ -7,7 +7,8 @@ use anyhow::{Context, Result};
 use serde::Serialize;
 use shs_format::json::date;
 use shs_format::proto::App;
-use shs_replay::{convert::convert, log};
+use shs_replay::convert::convert;
+use shs_replay::log::EventLog;
 use std::cmp::Reverse;
 use std::collections::BTreeMap;
 use std::path::Path;
@@ -38,17 +39,24 @@ impl Library {
             if name.to_string_lossy().starts_with(['.', '_']) {
                 continue; // Spark skips hidden files too
             }
-            match log::files(&logs.join(&name)).and_then(|files| log::modified(&files)) {
-                Ok(modified) => found.push((Reverse(modified), name)),
+            let path = logs.join(&name);
+            if path.is_dir() && !name.to_string_lossy().starts_with("eventlog_v2_") {
+                continue;
+            }
+            match EventLog::find(&path) {
+                Ok(log) => found.push((Reverse(log.modified), name, log)),
                 Err(error) => report(&format!("skipped {}: {error:#}", name.to_string_lossy())),
             }
         }
         // Spark starts with the newest log. When two have the same attempt, the last one stays, and
         // the last one also gives the application its name.
-        found.sort();
-        for (Reverse(modified), name) in found {
-            match open_one(&logs.join(&name), &store.join(&name), modified) {
-                Ok(app) => {
+        found.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
+        for (_, name, log) in found {
+            match open_one(&log, &store.join(&name)) {
+                Ok((app, stopped)) => {
+                    if let Some(stopped) = stopped {
+                        report(&format!("the rest was not read: {stopped}"));
+                    }
                     let entry = apps.entry(app.info.id.clone()).or_default();
                     entry.name = app.info.name.clone();
                     entry.attempts.retain(|other| other.info.attempt_id != app.info.attempt_id);
@@ -139,14 +147,15 @@ impl Library {
     }
 }
 
-fn open_one(log_path: &Path, dir: &Path, modified: i64) -> Result<OpenApp> {
+/// Also returns why the conversion stopped early, if it did.
+fn open_one(log: &EventLog, dir: &Path) -> Result<(OpenApp, Option<String>)> {
     if let Ok(app) = OpenApp::open(dir)
-        && app.info.log_modified == modified
+        && app.info.log_modified == log.modified
     {
-        return Ok(app);
+        return Ok((app, None));
     }
-    convert(log_path, dir)?;
-    OpenApp::open(dir)
+    let stats = convert(log, dir)?;
+    Ok((OpenApp::open(dir)?, stats.stopped))
 }
 
 fn day(query: &Query, name: &str, default: &str) -> Result<i64, Failure> {
```

`crates/cli/src/main.rs`:

```diff
--- a/crates/cli/src/main.rs
+++ b/crates/cli/src/main.rs
@@ -5,6 +5,7 @@ use shs_format::container::{BlockKind, Reader};
 use shs_format::proto::{App, Stages};
 use shs_format::tasks::TaskBlock;
 use shs_replay::convert::convert;
+use shs_replay::log::EventLog;
 use std::path::Path;
 use std::time::Instant;
 
@@ -18,15 +19,18 @@ fn main() -> Result<()> {
     match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
         ["convert", log, out] => run_convert(Path::new(log), Path::new(out)),
         ["bench", dir] => run_bench(Path::new(dir)),
-        ["serve", logs, store] => run_serve(Path::new(logs), Path::new(store), "127.0.0.1:18080"),
-        ["serve", logs, store, address] => run_serve(Path::new(logs), Path::new(store), address),
+        ["serve", logs, store] => run_serve(logs, store, "127.0.0.1:18080"),
+        ["serve", logs, store, address] => run_serve(logs, store, address),
         _ => bail!("{USAGE}"),
     }
 }
 
 fn run_convert(log: &Path, out: &Path) -> Result<()> {
     let start = Instant::now();
-    let stats = convert(log, out)?;
+    let stats = convert(&EventLog::find(log)?, out)?;
+    if let Some(stopped) = &stats.stopped {
+        eprintln!("the rest was not read: {stopped}");
+    }
     let seconds = start.elapsed().as_secs_f64();
     let size = std::fs::metadata(out.join("app.shs"))?.len() as f64;
     println!(
@@ -64,9 +68,10 @@ fn run_bench(dir: &Path) -> Result<()> {
     Ok(())
 }
 
-fn run_serve(logs: &Path, store: &Path, address: &str) -> Result<()> {
+fn run_serve(logs: &str, store: &str, address: &str) -> Result<()> {
     let start = Instant::now();
-    let library = Library::open(logs, store, |problem| eprintln!("{problem}"))?;
+    let library =
+        Library::open(Path::new(logs), Path::new(store), |problem| eprintln!("{problem}"))?;
     let seconds = start.elapsed().as_secs_f64();
     println!("{} applications ready in {seconds:.1} s", library.len());
     tokio::runtime::Runtime::new()?.block_on(async {
```

- [ ] **Step 6: Run the tests**

Run: `cargo test --workspace`
Expected: PASS, 54 tests

- [ ] **Step 7: Commit**

```bash
git add -A && git commit -m "feat(replay): read every compression, compacted logs, and logs that were cut off"
```

### Task 2: Mark what Spark's limits would drop

**Files:**
- Create: `crates/replay/src/limits.rs`, `crates/replay/src/state/kept.rs`
- Modify: `crates/format/proto/history.proto`, `crates/format/build.rs`, `crates/format/src/columns.rs`, `crates/format/src/container.rs`, `crates/format/src/tasks.rs`, `crates/replay/src/lib.rs`, `crates/replay/src/columns.rs`, `crates/replay/src/convert.rs`, `crates/replay/src/state/{mod,stages,tasks}.rs`, `crates/api/src/{app,library,tasks}.rs`, `crates/cli/src/main.rs`
- Test: `crates/replay/tests/limits.rs`, `crates/replay/tests/common/mod.rs`, `crates/replay/tests/convert.rs`, `crates/format/tests/tasks.rs`, `crates/api/tests/spark_results.rs`

**Interfaces:**
- Consumes: `EventLog` and `convert` from task 1.
- Produces: `Limits`, with `Default`, `Limits::from_properties(text: &str) -> Result<Limits>` and `Limits::by_name(&self) -> BTreeMap<String, u64>`; `limits::number_to_remove(count: usize, limit: usize) -> usize`; `Kept<K>::{save(&mut self, key: &K, age: Option<i64>) -> bool, drop_oldest(&mut self, count: usize) -> Vec<K>, contains, len}`; `convert(log: &EventLog, out_dir: &Path, limits: &Limits)`; `State::new(writer, log_modified, limits)`; `Library::open(logs, store, limits, report)`; `tasks::merge(old, new, sort, mark: Option<(u32, i64)>)`; the task column `DROPPED = 17`; `dropped` in `JobData`, `StageData` and `ExecutorSummary`; `Stages::dropped_tasks`; `App::limits`; format version 3; `shs --properties-file <file> <command>`.

- [ ] **Step 1: Write the failing tests**

`crates/replay/tests/limits.rs` (new):

```rust
mod common;
use common::*;
use shs_format::columns::{DROPPED, TASK_ID};
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::{App, Executors, Jobs, Stages};
use shs_replay::convert::convert;
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;

fn limited(lines: &[String], limits: Limits) -> History {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    std::fs::write(&log, lines.join("\n")).unwrap();
    convert(&EventLog::find(&log).unwrap(), &dir.path().join("out"), &limits).unwrap();
    let reader = Reader::open(&dir.path().join("out")).unwrap();
    History::new(dir, reader)
}

#[test]
fn reads_the_limits_from_sparks_settings() {
    let text = "# spark.ui.retainedJobs 1\n spark.ui.retainedJobs = 7\nspark.ui.retainedTasks\t8\n\n\
                spark.sql.ui.retainedExecutions:9\nspark.master yarn\n";
    let expected = Limits { jobs: 7, tasks_per_stage: 8, sql_executions: 9, ..Limits::default() };
    assert_eq!(Limits::from_properties(text).unwrap(), expected);
    assert_eq!(expected.by_name()["spark.ui.retainedJobs"], 7);
    let error = Limits::from_properties("spark.ui.retainedJobs many").unwrap_err().to_string();
    assert!(error.contains("spark.ui.retainedJobs"), "{error}");
}

#[test]
fn drops_the_oldest_jobs_and_stages_and_all_their_tasks() {
    let mut lines = vec![app_start()];
    for id in 0..5 {
        // Stage 10 of the first job is skipped. Without a completion time, it goes first.
        let stages = if id == 0 { vec![0, 10] } else { vec![id] };
        lines.extend([job_start(id, &stages), stage_start(id, ""), task_start(id, id)]);
        lines.extend([task_end(id, id), stage_end(id), job_end(id)]);
    }
    let history = limited(&lines, Limits { jobs: 3, stages: 3, ..Limits::default() });
    let jobs: Jobs = history.message(BlockKind::Jobs);
    let dropped: Vec<_> = jobs.jobs.iter().map(|job| job.dropped).collect();
    assert_eq!(dropped, [true, true, false, false, false]);
    let stages: Stages = history.message(BlockKind::Stages);
    let kept = stages.stages.iter().filter(|stage| !stage.dropped).map(|stage| stage.stage_id);
    assert_eq!(kept.collect::<Vec<_>>(), [2, 3, 4]);
    let tasks: Vec<_> = stages.dropped_tasks.iter().map(|stage| stage.stage_id).collect();
    assert_eq!(tasks, [0, 1]);
    let app: App = history.message(BlockKind::App);
    assert_eq!(app.limits["spark.ui.retainedJobs"], 3);
}

#[test]
fn drops_the_tasks_that_ended_first() {
    let mut lines = vec![app_start(), stage_start(0, "")];
    for id in 0..25 {
        lines.extend([task_start(0, id), task_end(0, id)]);
    }
    let history = limited(&lines, Limits { tasks_per_stage: 20, ..Limits::default() });
    let block = history.tasks(0, 0);
    let dropped = block.ints(DROPPED).unwrap().into_iter().zip(block.ints(TASK_ID).unwrap());
    let dropped: Vec<_> = dropped.filter(|(mark, _)| *mark == 1).map(|(_, id)| id).collect();
    // Two at a time, a tenth of the limit: when tasks 20, 22 and 24 start.
    assert_eq!(dropped, [0, 1, 2, 3, 4, 5]);
}

#[test]
fn drops_removed_executors_by_id() {
    let mut lines = vec![app_start()];
    for id in ["1", "2", "10"] {
        lines.push(executor_added(id));
    }
    for id in ["2", "10", "1"] {
        lines.push(format!(
            r#"{{"Event":"SparkListenerExecutorRemoved","Timestamp":9,"Executor ID":"{id}","Removed Reason":"idle"}}"#
        ));
    }
    let history = limited(&lines, Limits { dead_executors: 1, ..Limits::default() });
    let executors: Executors = history.message(BlockKind::Executors);
    let kept = executors.executors.iter().filter(|executor| !executor.dropped);
    // Two are too many: "1" and "10" come first as text.
    assert_eq!(kept.map(|executor| executor.id.as_str()).collect::<Vec<_>>(), ["2"]);
}
```

`crates/replay/tests/common/mod.rs`:

```diff
--- a/crates/replay/tests/common/mod.rs
+++ b/crates/replay/tests/common/mod.rs
@@ -3,6 +3,7 @@
 use shs_format::container::{BlockKind, Reader};
 use shs_format::tasks::{Column, TaskBlock};
 use shs_replay::convert::convert;
+use shs_replay::limits::Limits;
 use shs_replay::log::EventLog;
 
 /// The converted log. Its folder goes away with it.
@@ -15,7 +16,7 @@ pub fn history(lines: &[String]) -> History {
     let dir = tempfile::tempdir().unwrap();
     let log = dir.path().join("app-1");
     std::fs::write(&log, lines.join("\n")).unwrap();
-    convert(&EventLog::find(&log).unwrap(), &dir.path().join("out")).unwrap();
+    convert(&EventLog::find(&log).unwrap(), &dir.path().join("out"), &Limits::default()).unwrap();
     let reader = Reader::open(&dir.path().join("out")).unwrap();
     History::new(dir, reader)
 }
```

`crates/replay/tests/convert.rs`:

```diff
--- a/crates/replay/tests/convert.rs
+++ b/crates/replay/tests/convert.rs
@@ -4,6 +4,7 @@ use shs_format::columns::{ERROR, METRICS, STATUS, TASK_ID, metric};
 use shs_format::container::{BlockKind, Reader};
 use shs_format::proto::{App, Jobs, Stages};
 use shs_replay::convert::{Stats, convert};
+use shs_replay::limits::Limits;
 use shs_replay::log::EventLog;
 use std::fs;
 
@@ -53,7 +54,9 @@ fn converts_a_single_plain_file() {
     let dir = tempfile::tempdir().unwrap();
     let log = dir.path().join("app-1");
     fs::write(&log, lines().join("\n")).unwrap(); // no newline at the end
-    let stats = convert(&EventLog::find(&log).unwrap(), &dir.path().join("out")).unwrap();
+    let stats =
+        convert(&EventLog::find(&log).unwrap(), &dir.path().join("out"), &Limits::default())
+            .unwrap();
     assert_eq!((stats.events, stats.tasks), (13, 3));
     check(&history(&lines()));
 }
@@ -70,7 +73,7 @@ fn converts_a_rolling_zstd_log_in_number_order() {
         let packed = zstd::encode_all(text.as_bytes(), 1).unwrap();
         fs::write(log.join(format!("events_{number}_app-1.zstd")), packed).unwrap();
     }
-    convert(&EventLog::find(&log).unwrap(), &dir.path().join("out")).unwrap();
+    convert(&EventLog::find(&log).unwrap(), &dir.path().join("out"), &Limits::default()).unwrap();
     let reader = Reader::open(&dir.path().join("out")).unwrap();
     check(&History::new(dir, reader));
 }
@@ -85,7 +88,8 @@ fn bad_input_is_an_error_and_leaves_no_file() {
         fs::write(&log, text).unwrap();
         let error = format!(
             "{:#}",
-            convert(&EventLog::find(&log).unwrap(), &dir.path().join("out")).unwrap_err()
+            convert(&EventLog::find(&log).unwrap(), &dir.path().join("out"), &Limits::default())
+                .unwrap_err()
         );
         assert!(error.contains("app-1, line 2:"), "{error}");
         assert!(Reader::open(&dir.path().join("out")).is_err());
@@ -112,7 +116,7 @@ fn rolling(status: &str, files: &[&str]) -> tempfile::TempDir {
 
 fn convert_rolling(dir: &tempfile::TempDir) -> anyhow::Result<Stats> {
     let log = EventLog::find(&dir.path().join("eventlog_v2_app")).unwrap();
-    convert(&log, &dir.path().join("out"))
+    convert(&log, &dir.path().join("out"), &Limits::default())
 }
 
 #[test]
@@ -163,6 +167,8 @@ fn a_log_without_an_application_is_an_error() {
     let log = dir.path().join("app-1");
     fs::write(&log, app_end()).unwrap();
     let error =
-        convert(&EventLog::find(&log).unwrap(), &dir.path().join("out")).unwrap_err().to_string();
+        convert(&EventLog::find(&log).unwrap(), &dir.path().join("out"), &Limits::default())
+            .unwrap_err()
+            .to_string();
     assert!(error.contains("no application start"), "{error}");
 }
```

`crates/format/tests/tasks.rs`:

```diff
--- a/crates/format/tests/tasks.rs
+++ b/crates/format/tests/tasks.rs
@@ -61,7 +61,7 @@ fn merged_rows_are_sorted_together() {
     let old = vec![(1, Column::Int(vec![1, 4])), (2, text(&["a", "b"]))];
     let old = TaskBlock::parse(encode(2, &old).unwrap()).unwrap();
     let new = vec![(1, Column::Int(vec![3, 2])), (2, text(&["b", "c"]))];
-    let block = TaskBlock::parse(merge(&old, new, 1).unwrap()).unwrap();
+    let block = TaskBlock::parse(merge(&old, new, 1, None).unwrap()).unwrap();
     assert_eq!(block.ints(1).unwrap(), [1, 2, 3, 4]);
     let Column::Str { dict, codes } = block.column(2).unwrap() else { panic!("not text") };
     let values: Vec<_> = codes.iter().map(|&code| dict[code as usize].as_str()).collect();
@@ -73,7 +73,7 @@ fn merging_uneven_or_missing_columns_is_an_error() {
     let ints = |id, values: &[i64]| (id, Column::Int(values.to_vec()));
     let old = encode(2, &[ints(1, &[1, 4]), ints(2, &[10, 40])]).unwrap();
     let old = TaskBlock::parse(old).unwrap();
-    assert!(merge(&old, vec![ints(1, &[3, 2]), ints(2, &[5])], 1).is_err());
-    assert!(merge(&old, vec![ints(1, &[3, 2]), ints(2, &[5, 6, 7])], 1).is_err());
-    assert!(merge(&old, vec![ints(1, &[3, 2])], 1).is_err());
+    assert!(merge(&old, vec![ints(1, &[3, 2]), ints(2, &[5])], 1, None).is_err());
+    assert!(merge(&old, vec![ints(1, &[3, 2]), ints(2, &[5, 6, 7])], 1, None).is_err());
+    assert!(merge(&old, vec![ints(1, &[3, 2])], 1, None).is_err());
 }
```

`crates/api/tests/spark_results.rs`:

```diff
--- a/crates/api/tests/spark_results.rs
+++ b/crates/api/tests/spark_results.rs
@@ -2,6 +2,7 @@
 //! saved from a running Spark history server.
 use serde_json::Value;
 use shs_api::library::Library;
+use shs_replay::limits::Limits;
 use std::path::{Path, PathBuf};
 
 fn tests(name: &str) -> PathBuf {
@@ -9,10 +10,15 @@ fn tests(name: &str) -> PathBuf {
 }
 
 fn open(logs: &str) -> (tempfile::TempDir, Library) {
+    open_limited(logs, &Limits::default())
+}
+
+fn open_limited(logs: &str, limits: &Limits) -> (tempfile::TempDir, Library) {
     let store = tempfile::tempdir().unwrap();
     let mut problems = Vec::new();
     let library =
-        Library::open(&tests(logs), store.path(), |text| problems.push(text.to_owned())).unwrap();
+        Library::open(&tests(logs), store.path(), limits, |text| problems.push(text.to_owned()))
+            .unwrap();
     assert!(problems.is_empty(), "{problems:#?}");
     (store, library)
 }
@@ -128,6 +134,14 @@ fn answers_match_a_spark_4_4_server() {
     check_saved(&library, "live/answers.jsonl", 84);
 }
 
+/// The same with limits so low that Spark drops rows of every kind.
+#[test]
+fn answers_match_a_spark_4_4_server_with_low_limits() {
+    let limits = std::fs::read_to_string(tests("live/limits.conf")).unwrap();
+    let (_store, library) = open_limited("live/logs", &Limits::from_properties(&limits).unwrap());
+    check_saved(&library, "live/answers-limited.jsonl", 61);
+}
+
 #[test]
 fn bad_requests_get_sparks_answers() {
     let (_store, library) = open("spark/logs");
@@ -211,7 +225,10 @@ fn the_older_of_two_logs_of_one_attempt_is_shown() {
         let log = std::fs::File::options().write(true).open(logs.join(file)).unwrap();
         log.set_modified(now - std::time::Duration::from_secs(age)).unwrap();
     }
-    let library = Library::open(&logs, &dir.path().join("store"), |text| panic!("{text}")).unwrap();
+    let library = Library::open(&logs, &dir.path().join("store"), &Limits::default(), |text| {
+        panic!("{text}")
+    })
+    .unwrap();
     let response = shs_api::get(&library, "/api/v1/applications/x%20y", "");
     let app: Value = serde_json::from_slice(&response.body).unwrap();
     assert_eq!(app["name"], "b");
```

- [ ] **Step 2: Run the tests to make sure they fail**

Run: `cargo test --workspace`
Expected: FAIL to compile, because `limits` and the column `DROPPED` do not exist

- [ ] **Step 3: Make room for the marks in the file**

`crates/format/proto/history.proto`:

```diff
--- a/crates/format/proto/history.proto
+++ b/crates/format/proto/history.proto
@@ -63,6 +63,8 @@ message App {
   optional int32 exit_code = 11;
   // When the event log last changed.
   int64 log_modified = 12;
+  // The limits by which entries are marked as dropped, by the name of Spark's setting.
+  map<string, uint64> limits = 13;
 }
 
 message Jobs {
@@ -94,10 +96,19 @@ message JobData {
   // Not in the REST API: the pages need them.
   repeated int32 skipped_stages = 22;
   optional int64 sql_execution_id = 23;
+  // Spark would have dropped it, because newer ones exceed its limit. The pages leave it out.
+  bool dropped = 24;
 }
 
 message Stages {
   repeated StageData stages = 1;
+  // Stages of which every task is dropped, whatever its own mark says.
+  repeated StageId dropped_tasks = 2;
+}
+
+message StageId {
+  int32 stage_id = 1;
+  int32 attempt_id = 2;
 }
 
 message StageData {
@@ -163,6 +174,7 @@ message StageData {
   // Not in the REST API: the stage page needs them.
   repeated int32 job_ids = 60;
   map<string, int64> locality = 61;
+  bool dropped = 62;
 }
 
 message AccumulableInfo {
@@ -245,6 +257,7 @@ message ExecutorSummary {
   int32 resource_profile_id = 27;
   bool is_excluded = 28;
   repeated int32 excluded_in_stages = 29;
+  bool dropped = 30;
 }
 
 message MemoryMetrics {
```

`crates/format/build.rs`:

```diff
--- a/crates/format/build.rs
+++ b/crates/format/build.rs
@@ -17,11 +17,14 @@ const OPTIONAL_DATES: [&str; 6] = [
     "ExecutorSummary.remove_time",
 ];
 /// Fields the pages need but the REST API does not have.
-const NOT_IN_API: [&str; 4] = [
+const NOT_IN_API: [&str; 7] = [
     "JobData.skipped_stages",
     "JobData.sql_execution_id",
     "StageData.job_ids",
     "StageData.locality",
+    "JobData.dropped",
+    "StageData.dropped",
+    "ExecutorSummary.dropped",
 ];
 
 /// Generates the messages, with the serde attributes that turn them into Spark's REST API JSON.
```

`crates/format/src/columns.rs`:

```diff
--- a/crates/format/src/columns.rs
+++ b/crates/format/src/columns.rs
@@ -21,6 +21,8 @@ pub const ERROR: u32 = 14;
 pub const ACCUMULATORS: u32 = 15;
 /// Tells an empty error message from none.
 pub const HAS_ERROR: u32 = 16;
+/// 1 for tasks that Spark's limits would have dropped. The pages leave them out.
+pub const DROPPED: u32 = 17;
 
 /// The metric at position `m` is in column `METRICS + m`.
 pub const METRICS: u32 = 20;
```

`crates/format/src/container.rs`:

```diff
--- a/crates/format/src/container.rs
+++ b/crates/format/src/container.rs
@@ -9,7 +9,7 @@ use std::os::unix::fs::FileExt;
 use std::path::{Path, PathBuf};
 
 const MAGIC: &[u8; 4] = b"SHSF";
-pub const VERSION: u16 = 2;
+pub const VERSION: u16 = 3;
 const HEADER_LEN: u64 = 6;
 const TRAILER_LEN: u64 = 12;
 const FILE_NAME: &str = "app.shs";
```

`crates/format/src/tasks.rs`:

```diff
--- a/crates/format/src/tasks.rs
+++ b/crates/format/src/tasks.rs
@@ -77,14 +77,23 @@ pub fn encode(rows: usize, columns: &[(u32, Column)]) -> Result<Vec<u8>> {
     Ok(out)
 }
 
-/// Adds rows to a block and sorts them all by the numeric column `sort`.
-pub fn merge(old: &TaskBlock, new: Vec<(u32, Column)>, sort: u32) -> Result<Vec<u8>> {
+/// Adds rows to a block and sorts them all by the numeric column `sort`. `mark` is a column and
+/// the value it gets in all old rows.
+pub fn merge(
+    old: &TaskBlock,
+    new: Vec<(u32, Column)>,
+    sort: u32,
+    mark: Option<(u32, i64)>,
+) -> Result<Vec<u8>> {
     let missing = old.column_ids().find(|id| new.iter().all(|(new, _)| new != id));
     ensure!(missing.is_none(), "task column {missing:?} is missing");
     let mut columns = Vec::with_capacity(new.len());
     for (id, new) in new {
         let column = match (old.column(id)?, new) {
             (Column::Int(mut values), Column::Int(more)) => {
+                if let Some((_, value)) = mark.filter(|(column, _)| *column == id) {
+                    values.fill(value);
+                }
                 values.extend(more);
                 Column::Int(values)
             }
```

- [ ] **Step 4: Read the limits, and follow what Spark would keep**

`crates/replay/src/lib.rs`:

```diff
--- a/crates/replay/src/lib.rs
+++ b/crates/replay/src/lib.rs
@@ -4,6 +4,7 @@ mod codecs;
 mod columns;
 pub mod convert;
 pub mod events;
+pub mod limits;
 pub mod log;
 pub mod metrics;
 pub mod reason;
```

`crates/replay/src/limits.rs` (new):

```rust
//! How much Spark's history server keeps of an application. We keep all of it, and mark what
//! Spark would have dropped.
use anyhow::{Context, Result};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub struct Limits {
    pub jobs: usize,
    pub stages: usize,
    pub tasks_per_stage: usize,
    pub dead_executors: usize,
    pub sql_executions: usize,
    pub streaming_queries: usize,
    pub streaming_progress: usize,
    pub connect_sessions: usize,
    pub connect_operations: usize,
    pub thrift_sessions: usize,
    pub thrift_operations: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            jobs: 1000,
            stages: 1000,
            tasks_per_stage: 100_000,
            dead_executors: 100,
            sql_executions: 1000,
            streaming_queries: 100,
            streaming_progress: 100,
            connect_sessions: 200,
            connect_operations: 200,
            thrift_sessions: 200,
            thrift_operations: 200,
        }
    }
}

impl Limits {
    /// Each limit by the name of Spark's setting for it.
    fn settings(&mut self) -> [(&'static str, &mut usize); 11] {
        [
            ("spark.ui.retainedJobs", &mut self.jobs),
            ("spark.ui.retainedStages", &mut self.stages),
            ("spark.ui.retainedTasks", &mut self.tasks_per_stage),
            ("spark.ui.retainedDeadExecutors", &mut self.dead_executors),
            ("spark.sql.ui.retainedExecutions", &mut self.sql_executions),
            ("spark.sql.streaming.ui.retainedQueries", &mut self.streaming_queries),
            ("spark.sql.streaming.ui.retainedProgressUpdates", &mut self.streaming_progress),
            ("spark.sql.connect.ui.retainedSessions", &mut self.connect_sessions),
            ("spark.sql.connect.ui.retainedStatements", &mut self.connect_operations),
            ("spark.sql.thriftserver.ui.retainedSessions", &mut self.thrift_sessions),
            ("spark.sql.thriftserver.ui.retainedStatements", &mut self.thrift_operations),
        ]
    }

    pub fn by_name(&self) -> BTreeMap<String, u64> {
        let mut limits = self.clone();
        let settings = limits.settings().into_iter();
        settings.map(|(name, limit)| (name.to_owned(), *limit as u64)).collect()
    }

    /// Reads the limits from the text of a properties file, such as `spark-defaults.conf`. Other
    /// settings are ignored.
    pub fn from_properties(text: &str) -> Result<Self> {
        let mut limits = Self::default();
        let between = |c: char| c.is_whitespace() || c == '=' || c == ':';
        for line in text.lines().map(str::trim) {
            let (key, value) = line.split_at(line.find(between).unwrap_or(line.len()));
            for (name, limit) in limits.settings() {
                if name == key {
                    let value = value.trim_start_matches(between);
                    *limit = value.parse().with_context(|| format!("{key} is {value:?}"))?;
                }
            }
        }
        Ok(limits)
    }
}

/// How many of `count` entries go. At least a tenth of the limit, so that this is not needed for
/// each new entry.
pub fn number_to_remove(count: usize, limit: usize) -> usize {
    if count > limit { (limit / 10).max(count - limit) } else { 0 }
}
```

`crates/replay/src/state/kept.rs` (new):

```rust
//! Which entries of one kind Spark would still have. It drops the oldest when there are too many.
use std::collections::{BTreeSet, HashMap};
use std::hash::Hash;

pub struct Kept<K> {
    /// The age by which an entry is dropped, or `None` while it may not be.
    entries: HashMap<K, Option<i64>>,
    droppable: BTreeSet<(i64, K)>,
}

impl<K> Default for Kept<K> {
    fn default() -> Self {
        Self { entries: HashMap::new(), droppable: BTreeSet::new() }
    }
}

impl<K: Clone + Eq + Hash + Ord> Kept<K> {
    /// Adds or updates an entry. Returns whether it is new.
    pub fn save(&mut self, key: &K, age: Option<i64>) -> bool {
        let old = self.entries.insert(key.clone(), age);
        if let Some(Some(old)) = old {
            self.droppable.remove(&(old, key.clone()));
        }
        if let Some(age) = age {
            self.droppable.insert((age, key.clone()));
        }
        old.is_none()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn contains(&self, key: &K) -> bool {
        self.entries.contains_key(key)
    }

    /// Drops up to `count` entries, the lowest age first, then the lowest key.
    pub fn drop_oldest(&mut self, count: usize) -> Vec<K> {
        let oldest = std::iter::from_fn(|| self.droppable.pop_first()).take(count);
        let dropped: Vec<K> = oldest.map(|(_, key)| key).collect();
        for key in &dropped {
            self.entries.remove(key);
        }
        dropped
    }
}
```

`crates/replay/src/state/mod.rs`:

```diff
--- a/crates/replay/src/state/mod.rs
+++ b/crates/replay/src/state/mod.rs
@@ -1,22 +1,25 @@
 //! What the log's events add up to, after Spark's `AppStatusListener`. When Spark replays a log,
 //! it saves most things only when they end, and those still open once more at the end of the log.
 mod executors;
+mod kept;
 mod stages;
 mod storage;
 mod tasks;
 
 use crate::events::*;
+use crate::limits::{Limits, number_to_remove};
 use crate::metrics::ExecutorMetrics;
 use anyhow::{Context, Result, ensure};
 use executors::{DRIVER, Executor, is_usable, parse_cpus, task_slots};
+use kept::Kept;
 use shs_format::container::{BlockKind, Writer, pack, unpack};
 use shs_format::proto::{
-    App, Environment, ExecutorResourceRequest, ExecutorSummary, Executors, Jobs, ProcessSummary,
-    Rdds, ResourceProfileInfo, ResourceProfiles, RuntimeInfo, StageData, StageDetail, Stages,
-    TaskResourceRequest,
+    App, Environment, ExecutorResourceRequest, ExecutorSummary, Executors, JobData, Jobs,
+    ProcessSummary, Rdds, ResourceProfileInfo, ResourceProfiles, RuntimeInfo, StageData,
+    StageDetail, StageId, Stages, TaskResourceRequest,
 };
-use stages::{Job, PENDING, SKIPPED, Stage};
-use std::collections::{BTreeMap, BTreeSet};
+use stages::{ACTIVE, Job, PENDING, RUNNING, SKIPPED, Stage};
+use std::collections::{BTreeMap, BTreeSet, HashSet};
 use std::time::{SystemTime, UNIX_EPOCH};
 use storage::Rdd;
 pub use tasks::TaskRow;
@@ -46,11 +49,18 @@ pub struct State {
     processes: BTreeMap<String, ProcessSummary>,
     rdds: BTreeMap<i32, Rdd>,
     tasks: Tasks,
+    limits: Limits,
+    /// What Spark would still have of the jobs, stages and executors it saved.
+    kept_jobs: Kept<i32>,
+    kept_stages: Kept<StageKey>,
+    kept_executors: Kept<String>,
+    /// Stages dropped after their detail block was written.
+    dropped_details: HashSet<StageKey>,
 }
 
 impl State {
     /// `log_modified` is when the event log last changed.
-    pub fn new(writer: Writer, log_modified: i64) -> Self {
+    pub fn new(writer: Writer, log_modified: i64, limits: Limits) -> Self {
         Self {
             writer,
             app: None,
@@ -69,6 +79,11 @@ impl State {
             processes: BTreeMap::new(),
             rdds: BTreeMap::new(),
             tasks: Tasks::default(),
+            limits,
+            kept_jobs: Kept::default(),
+            kept_stages: Kept::default(),
+            kept_executors: Kept::default(),
+            dropped_details: HashSet::new(),
         }
     }
 
@@ -206,12 +221,27 @@ impl State {
         executor.info.remove_time = Some(e.time);
         executor.info.remove_reason = e.reason;
         self.removed_executors.insert(e.id.clone(), executor.summary());
+        self.executor_saved(&e.id, false);
+        self.limit_executors();
         self.drop_from_rdds(&e.id, false);
         if self.has_stage_before(e.time) {
             self.dead_executors.insert(e.id, executor);
         }
     }
 
+    /// Call when Spark saves the executor.
+    fn executor_saved(&mut self, id: &str, active: bool) {
+        // Of the removed ones, those with the lowest ID go first.
+        if self.kept_executors.save(&id.to_owned(), (!active).then_some(0)) {
+            self.limit_executors();
+        }
+    }
+
+    fn limit_executors(&mut self) {
+        let removed = self.kept_executors.len().saturating_sub(self.executors.len());
+        self.kept_executors.drop_oldest(number_to_remove(removed, self.limits.dead_executors));
+    }
+
     fn has_stage_before(&self, time: i64) -> bool {
         self.stages.values().any(|stage| stage.info.submitted.unwrap_or(0) < time)
     }
@@ -320,14 +350,19 @@ impl State {
         for_stage: bool,
     ) {
         if let Some(executor) = self.executors.get_mut(id) {
-            executor.peaks.raise(reading);
+            if executor.peaks.raise(reading) {
+                self.executor_saved(id, true);
+            }
         } else if let Some(executor) = self.dead_executors.get_mut(id).filter(|_| for_stage)
             && executor.peaks.raise(reading)
         {
             self.removed_executors.insert(id.to_owned(), executor.summary());
+            self.executor_saved(id, false);
         }
-        if let Some(stage) = self.stages.get_mut(&stage) {
-            stage.raise_peaks(id, reading);
+        if let Some(state) = self.stages.get_mut(&stage)
+            && state.raise_peaks(id, reading)
+        {
+            self.stage_saved(stage, false);
         }
     }
 
@@ -363,6 +398,34 @@ impl State {
         }
     }
 
+    /// Call when Spark saves the job.
+    fn job_saved(&mut self, id: i32, ended: bool) {
+        let job = self.jobs.get(&id).and_then(|job| job.saved.as_ref());
+        let age = job.filter(|job| job.status != RUNNING).and_then(|job| job.completion_time);
+        if self.kept_jobs.save(&id, age) || ended {
+            let count = number_to_remove(self.kept_jobs.len(), self.limits.jobs);
+            self.kept_jobs.drop_oldest(count);
+        }
+    }
+
+    /// Call when Spark saves the stage. `last` says whether it does so for the last time.
+    fn stage_saved(&mut self, key: StageKey, last: bool) {
+        let Some(stage) = self.stages.get(&key) else { return };
+        // Skipped stages have no completion time, so they go first.
+        let age =
+            (!matches!(stage.status, ACTIVE | PENDING)).then(|| stage.info.completed.unwrap_or(-1));
+        if self.kept_stages.save(&key, age) || last {
+            let count = number_to_remove(self.kept_stages.len(), self.limits.stages);
+            for dropped in self.kept_stages.drop_oldest(count) {
+                self.tasks.drop_all(dropped);
+                match self.stages.get_mut(&dropped) {
+                    Some(stage) => stage.drop_executors(),
+                    None => drop(self.dropped_details.insert(dropped)),
+                }
+            }
+        }
+    }
+
     fn job_end(&mut self, e: &JobEnd) -> Result<()> {
         let Some(job) = self.jobs.get_mut(&e.id).filter(|job| job.running) else { return Ok(()) };
         self.running_jobs.remove(&e.id);
@@ -375,7 +438,12 @@ impl State {
             }
         }
         job.ended(e.result.result == "JobSucceeded", e.time);
-        skipped.into_iter().try_for_each(|key| self.end_stage(key))
+        for key in skipped {
+            self.stage_saved(key, true);
+            self.end_stage(key)?;
+        }
+        self.job_saved(e.id, true);
+        Ok(())
     }
 
     fn stage_submitted(&mut self, e: StageSubmitted) {
@@ -410,7 +478,9 @@ impl State {
                     executor.excluded_in.remove(&key.0);
                 }
             }
-            if stage.has_no_active_tasks() {
+            let over = stage.has_no_active_tasks();
+            self.stage_saved(key, over);
+            if over {
                 self.end_stage(key)?;
             }
         }
@@ -423,7 +493,8 @@ impl State {
     }
 
     fn task_start(&mut self, e: TaskStart) {
-        if let Some(stage) = self.stages.get_mut(&(e.stage, e.attempt)) {
+        let key = (e.stage, e.attempt);
+        if let Some(stage) = self.stages.get_mut(&key) {
             stage.task_started(&e.info);
             for id in &stage.jobs {
                 if let Some(job) = self.jobs.get_mut(id) {
@@ -435,6 +506,7 @@ impl State {
             executor.task_started();
         }
         self.tasks.start(e);
+        self.limit_tasks(key);
     }
 
     fn task_end(&mut self, e: TaskEnd) -> Result<()> {
@@ -443,6 +515,7 @@ impl State {
         let killed_as = e.reason.killed_as();
         let had_start = self.tasks.is_running(key, e.info.id);
         let mut over = false;
+        let mut saved_jobs = Vec::new();
         if let Some(stage) = self.stages.get_mut(&key) {
             stage.task_ended(&e, had_start, counts, killed_as.as_deref());
             over = stage.is_over();
@@ -451,22 +524,42 @@ impl State {
                     job.task_ended(&e, counts, killed_as.as_deref());
                     if over {
                         job.save();
+                        saved_jobs.push(*id);
                     }
                 }
             }
         }
+        let mut idle = None;
         if let Some(executor) = self.executors.get_mut(&e.info.executor) {
             executor.task_ended(&e);
+            idle = (executor.info.active_tasks == 0).then(|| e.info.executor.clone());
         }
         if had_start {
             self.tasks.end(e);
         }
+        if over {
+            self.stage_saved(key, true);
+            saved_jobs.into_iter().for_each(|id| self.job_saved(id, false));
+        }
+        self.limit_tasks(key);
+        if let Some(id) = idle {
+            self.executor_saved(&id, true);
+        }
         match over {
             true => self.end_stage(key),
             false => Ok(()),
         }
     }
 
+    fn limit_tasks(&mut self, key: StageKey) {
+        let Some(stage) = self.stages.get_mut(&key) else { return };
+        let count = number_to_remove(stage.saved_tasks, self.limits.tasks_per_stage);
+        if count > 0 {
+            stage.saved_tasks -= count;
+            self.tasks.drop_oldest(key, count);
+        }
+    }
+
     /// Moves a stage to the ended ones and writes the parts that only its own page needs.
     fn end_stage(&mut self, key: StageKey) -> Result<()> {
         let Some(stage) = self.stages.remove(&key) else { return Ok(()) };
@@ -475,7 +568,8 @@ impl State {
         let (a, b) = block_key(key);
         // When two jobs share a stage, Spark can start the stage over after it ended. It then
         // shows the new stage, with the executors of both.
-        if let Some(old) = self.writer.read(BlockKind::StageDetail, a, b)? {
+        let dropped = self.dropped_details.remove(&key);
+        if let Some(old) = self.writer.read(BlockKind::StageDetail, a, b)?.filter(|_| !dropped) {
             let mut old: StageDetail = unpack(&old)?;
             old.executors.append(&mut detail.executors);
             old.speculation = detail.speculation.or(old.speculation);
@@ -491,6 +585,7 @@ impl State {
             if let Some(stage) = self.stages.get_mut(&key) {
                 stage.save_executors();
             }
+            self.kept_stages.save(&key, None);
             self.end_stage(key)?;
         }
         let tasks = self.tasks.finish(&mut self.writer)?;
@@ -499,6 +594,7 @@ impl State {
         ensure!(!app.id.is_empty(), "the application has no ID");
         app.app_spark_version = self.spark_version;
         app.log_modified = self.log_modified;
+        app.limits = self.limits.by_name();
         app.last_updated = match app.completed {
             true => self.log_modified,
             false => SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64,
@@ -508,19 +604,34 @@ impl State {
         for mut job in self.jobs.into_values() {
             if job.running {
                 job.save();
+                self.kept_jobs.save(&job.id(), None);
             }
-            jobs.extend(job.saved);
+            jobs.extend(job.saved.map(|saved| JobData {
+                dropped: !self.kept_jobs.contains(&saved.job_id),
+                ..saved
+            }));
         }
         for rdd in self.rdds.values_mut() {
             rdd.save(&self.executors);
         }
         let mut executors = self.removed_executors;
+        for (id, executor) in &mut executors {
+            executor.dropped = !self.kept_executors.contains(id);
+        }
         executors.extend(self.executors.into_iter().map(|(id, e)| (id, e.summary())));
         let executors = Executors {
             executors: executors.into_values().collect(),
             processes: self.processes.into_values().collect(),
         };
-        let stages = Stages { stages: self.ended_stages.into_values().collect() };
+        let mut stages = Stages {
+            stages: self.ended_stages.into_values().collect(),
+            dropped_tasks: (self.tasks.dropped_stages().iter())
+                .map(|&(stage_id, attempt_id)| StageId { stage_id, attempt_id })
+                .collect(),
+        };
+        for stage in &mut stages.stages {
+            stage.dropped = !self.kept_stages.contains(&(stage.stage_id, stage.attempt_id));
+        }
         let rdds = Rdds { rdds: self.rdds.into_iter().map(|(id, rdd)| rdd.info(id)).collect() };
         let profiles = ResourceProfiles { profiles: self.profiles.into_values().collect() };
 
```

`crates/replay/src/state/stages.rs`:

```diff
--- a/crates/replay/src/state/stages.rs
+++ b/crates/replay/src/state/stages.rs
@@ -9,6 +9,7 @@ use shs_format::proto::{
 };
 use std::collections::{BTreeMap, BTreeSet, HashMap};
 
+pub const RUNNING: &str = "RUNNING";
 pub const PENDING: &str = "PENDING";
 pub const ACTIVE: &str = "ACTIVE";
 pub const COMPLETE: &str = "COMPLETE";
@@ -63,7 +64,7 @@ impl Job {
             stage_ids: stages.iter().map(|stage| stage.id).collect(),
             job_group: properties.and_then(|p| p.group.clone()),
             job_tags: tags.into_iter().map(str::to_owned).collect(),
-            status: "RUNNING".into(),
+            status: RUNNING.into(),
             num_tasks: stages.iter().filter(|s| s.completed.is_none()).map(|s| s.tasks).sum(),
             sql_execution_id: sql.and_then(|id| id.parse().ok()),
             ..Default::default()
@@ -78,6 +79,10 @@ impl Job {
         }
     }
 
+    pub fn id(&self) -> i32 {
+        self.data.job_id
+    }
+
     pub fn has_stage(&self, stage: i32) -> bool {
         self.data.stage_ids.contains(&stage)
     }
@@ -176,6 +181,8 @@ pub struct Stage {
     pub jobs: Vec<i32>,
     pub status: &'static str,
     pub excluded_executors: BTreeSet<String>,
+    /// How many tasks Spark thinks it has saved.
+    pub saved_tasks: usize,
     job_ids: BTreeSet<i32>,
     description: Option<String>,
     pool: String,
@@ -201,6 +208,7 @@ impl Stage {
             jobs: Vec::new(),
             status: PENDING,
             excluded_executors: BTreeSet::new(),
+            saved_tasks: 0,
             job_ids: BTreeSet::new(),
             description: None,
             pool: "default".into(),
@@ -264,12 +272,18 @@ impl Stage {
         self.executors.get_mut(id).expect("just added")
     }
 
-    pub fn raise_peaks(&mut self, executor: &str, reading: &crate::metrics::ExecutorMetrics) {
-        self.peaks.raise(reading);
+    /// Returns whether the stage itself has a new peak.
+    pub fn raise_peaks(
+        &mut self,
+        executor: &str,
+        reading: &crate::metrics::ExecutorMetrics,
+    ) -> bool {
+        let raised = self.peaks.raise(reading);
         let executor = self.executor(executor);
         if executor.peaks.raise(reading) {
             executor.save();
         }
+        raised
     }
 
     pub fn task_started(&mut self, task: &TaskInfo) {
@@ -279,6 +293,7 @@ impl Stage {
             speculation.num_tasks += 1;
         }
         self.active += 1;
+        self.saved_tasks += 1;
         self.first_launch = Some(self.first_launch.map_or(task.launch, |t| t.min(task.launch)));
         *entry(&mut self.locality, &task.locality) += 1;
         match self.active_by_executor.get_mut(&task.executor) {
@@ -335,6 +350,11 @@ impl Stage {
         }
     }
 
+    /// Forgets what was saved for each executor.
+    pub fn drop_executors(&mut self) {
+        self.executors.values_mut().for_each(|executor| executor.saved = None);
+    }
+
     /// For stages still open at the end of the log.
     pub fn save_executors(&mut self) {
         self.executors.values_mut().for_each(StageExecutor::save);
@@ -408,6 +428,7 @@ impl Stage {
             shuffle_mergers_count: info.push_mergers.unwrap_or(0),
             job_ids: self.job_ids.into_iter().collect(),
             locality: self.locality,
+            dropped: false,
         };
         let executors = self.executors.into_iter();
         let executors = executors.filter_map(|(id, e)| Some((id, e.saved?))).collect();
```

`crates/replay/src/state/tasks.rs`:

```diff
--- a/crates/replay/src/state/tasks.rs
+++ b/crates/replay/src/state/tasks.rs
@@ -4,22 +4,26 @@ use crate::columns;
 use crate::events::{TaskEnd, TaskInfo, TaskStart};
 use crate::metrics::Metrics;
 use anyhow::Result;
-use shs_format::columns::TASK_ID;
+use shs_format::columns::{DROPPED, TASK_ID};
 use shs_format::container::{BlockKind, Writer};
 use shs_format::tasks::{TaskBlock, encode, merge};
-use std::collections::{HashMap, HashSet};
+use std::collections::{BTreeSet, HashMap, HashSet};
 
 pub struct TaskRow {
     pub info: TaskInfo,
     pub error: Option<String>,
     /// `None` while the task is running.
     pub metrics: Option<Metrics>,
+    /// Spark would not have it any more.
+    pub dropped: bool,
 }
 
 #[derive(Default)]
 pub struct Tasks {
     stages: HashMap<StageKey, StageTasks>,
     written: HashSet<StageKey>,
+    /// Stages whose tasks were dropped after they were written.
+    dropped: BTreeSet<StageKey>,
     count: u64,
 }
 
@@ -27,6 +31,8 @@ pub struct Tasks {
 struct StageTasks {
     running: HashMap<i64, TaskInfo>,
     ended: Vec<TaskRow>,
+    /// Finish time, ID and position in `ended` of the tasks that are not dropped.
+    kept: Vec<(i64, i64, usize)>,
 }
 
 impl Tasks {
@@ -43,7 +49,33 @@ impl Tasks {
         let stage = self.stages.entry((event.stage, event.attempt)).or_default();
         stage.running.remove(&event.info.id);
         let error = event.reason.error();
-        stage.ended.push(TaskRow { info: event.info, error, metrics: Some(event.metrics) });
+        stage.kept.push((event.info.finish, event.info.id, stage.ended.len()));
+        let metrics = Some(event.metrics);
+        stage.ended.push(TaskRow { info: event.info, error, metrics, dropped: false });
+    }
+
+    /// Drops the `count` tasks of a stage that ended first.
+    pub fn drop_oldest(&mut self, key: StageKey, count: usize) {
+        let Some(stage) = self.stages.get_mut(&key) else { return };
+        if count < stage.kept.len() {
+            stage.kept.select_nth_unstable(count);
+        }
+        for (_, _, position) in stage.kept.drain(..count.min(stage.kept.len())) {
+            stage.ended[position].dropped = true;
+        }
+    }
+
+    /// Drops all tasks of a stage that ended until now.
+    pub fn drop_all(&mut self, key: StageKey) {
+        self.drop_oldest(key, usize::MAX);
+        if self.written.contains(&key) {
+            self.dropped.insert(key);
+        }
+    }
+
+    /// Stages of which every task in the file is dropped, whatever its own mark says.
+    pub fn dropped_stages(&self) -> &BTreeSet<StageKey> {
+        &self.dropped
     }
 
     /// Writes the tasks of a stage that ended. Tasks can still start after that when the scheduler
@@ -58,12 +90,17 @@ impl Tasks {
     }
 
     /// Writes the tasks that are left, with those still running. Returns the number of all tasks.
-    pub fn finish(mut self, writer: &mut Writer) -> Result<u64> {
+    pub fn finish(&mut self, writer: &mut Writer) -> Result<u64> {
         let mut stages: Vec<_> = std::mem::take(&mut self.stages).into_iter().collect();
         stages.sort_unstable_by_key(|(key, _)| *key);
         for (key, mut stage) in stages {
             let running = stage.running.into_values();
-            stage.ended.extend(running.map(|info| TaskRow { info, error: None, metrics: None }));
+            stage.ended.extend(running.map(|info| TaskRow {
+                info,
+                error: None,
+                metrics: None,
+                dropped: false,
+            }));
             self.add(key, stage.ended, writer)?;
         }
         Ok(self.count)
@@ -75,7 +112,11 @@ impl Tasks {
         let columns = columns::build(&rows);
         let (a, b) = block_key(key);
         let block = match writer.read(BlockKind::Tasks, a, b)? {
-            Some(old) => merge(&TaskBlock::parse(old)?, columns, TASK_ID)?,
+            Some(old) => {
+                let old = TaskBlock::parse(old)?;
+                let mark = self.dropped.remove(&key).then_some((DROPPED, 1));
+                merge(&old, columns, TASK_ID, mark)?
+            }
             None => encode(rows.len(), &columns)?,
         };
         writer.replace(BlockKind::Tasks, a, b, &block)
```

`crates/replay/src/columns.rs`:

```diff
--- a/crates/replay/src/columns.rs
+++ b/crates/replay/src/columns.rs
@@ -5,7 +5,7 @@ use shs_format::tasks::{Column, StrBuilder};
 
 type Number = (u32, fn(&TaskRow) -> i64);
 
-const NUMBERS: [Number; 10] = [
+const NUMBERS: [Number; 11] = [
     (TASK_ID, |t| t.info.id),
     (INDEX, |t| t.info.index.into()),
     (ATTEMPT, |t| t.info.attempt),
@@ -16,6 +16,7 @@ const NUMBERS: [Number; 10] = [
     (SPECULATIVE, |t| t.info.speculative.into()),
     (HAS_METRICS, |t| t.metrics.is_some().into()),
     (HAS_ERROR, |t| t.error.is_some().into()),
+    (DROPPED, |t| t.dropped.into()),
 ];
 
 type Text = (u32, fn(&TaskRow) -> &str);
```

`crates/replay/src/convert.rs`:

```diff
--- a/crates/replay/src/convert.rs
+++ b/crates/replay/src/convert.rs
@@ -1,5 +1,6 @@
 //! Reads a log once: chunks are parsed in parallel, then applied in log order.
 use crate::events::{Event, parse};
+use crate::limits::Limits;
 use crate::log::{self, EventLog};
 use crate::state::State;
 use anyhow::{Context, Result};
@@ -30,8 +31,8 @@ struct Chunk {
 }
 
 /// A reader, the parsers and this thread each work ahead of the next, a few chunks at most.
-pub fn convert(log: &EventLog, out_dir: &Path) -> Result<Stats> {
-    let mut state = State::new(Writer::create(out_dir)?, log.modified);
+pub fn convert(log: &EventLog, out_dir: &Path, limits: &Limits) -> Result<Stats> {
+    let mut state = State::new(Writer::create(out_dir)?, log.modified, limits.clone());
     let mut stats = Stats::default();
     let threads = rayon::current_num_threads();
     let (send_chunk, chunks) = sync_channel::<Result<Chunk>>(threads);
```

- [ ] **Step 5: Leave the marked rows out of the answers**

`crates/api/src/app.rs`:

```diff
--- a/crates/api/src/app.rs
+++ b/crates/api/src/app.rs
@@ -10,7 +10,7 @@ use shs_format::container::{BlockKind, Reader};
 use shs_format::peaks;
 use shs_format::proto::{
     App, Environment, ExecutorSummary, Executors, Jobs, Rdds, ResourceProfileInfo,
-    ResourceProfiles, RuntimeInfo, StageData, StageDetail, Stages,
+    ResourceProfiles, RuntimeInfo, StageData, StageDetail, StageId, Stages,
 };
 use shs_format::tasks::TaskBlock;
 use std::collections::BTreeMap;
@@ -34,8 +34,13 @@ impl OpenApp {
     }
 
     pub fn stages(&self) -> Result<Vec<StageData>> {
-        let stages: Option<Stages> = self.reader.message(BlockKind::Stages, 0, 0)?;
-        Ok(stages.unwrap_or_default().stages)
+        let mut stages = self.all_stages()?.stages;
+        stages.retain(|stage| !stage.dropped);
+        Ok(stages)
+    }
+
+    fn all_stages(&self) -> Result<Stages> {
+        Ok(self.reader.message(BlockKind::Stages, 0, 0)?.unwrap_or_default())
     }
 
     pub fn stage_detail(&self, stage: i32, attempt: i32) -> Result<StageDetail> {
@@ -44,12 +49,20 @@ impl OpenApp {
     }
 
     pub fn task_block(&self, stage: i32, attempt: i32) -> Result<Option<TaskBlock>> {
+        // Spark can drop a stage's tasks and still save the stage once more.
+        let dropped = self.all_stages()?.dropped_tasks;
+        if dropped.contains(&StageId { stage_id: stage, attempt_id: attempt }) {
+            return Ok(None);
+        }
         let bytes = self.reader.read(BlockKind::Tasks, stage as u64, attempt as u64)?;
         bytes.map(TaskBlock::parse).transpose()
     }
 
     fn executors(&self) -> Result<Executors> {
-        Ok(self.reader.message(BlockKind::Executors, 0, 0)?.unwrap_or_default())
+        let mut all: Executors =
+            self.reader.message(BlockKind::Executors, 0, 0)?.unwrap_or_default();
+        all.executors.retain(|executor| !executor.dropped);
+        Ok(all)
     }
 
     pub fn executor_logs(&self) -> Result<Logs> {
@@ -102,7 +115,9 @@ fn threads(executor: &str) -> Reply {
 }
 
 fn read_jobs(app: &OpenApp) -> Result<Jobs> {
-    Ok(app.reader.message(BlockKind::Jobs, 0, 0)?.unwrap_or_default())
+    let mut all: Jobs = app.reader.message(BlockKind::Jobs, 0, 0)?.unwrap_or_default();
+    all.jobs.retain(|job| !job.dropped);
+    Ok(all)
 }
 
 /// Newest first.
```

`crates/api/src/tasks.rs`:

```diff
--- a/crates/api/src/tasks.rs
+++ b/crates/api/src/tasks.rs
@@ -243,6 +243,11 @@ impl Times {
     }
 }
 
+fn kept_rows(block: &TaskBlock) -> Result<Vec<usize>> {
+    let dropped = block.ints(c::DROPPED)?;
+    Ok((0..block.rows()).filter(|row| dropped[*row] == 0).collect())
+}
+
 impl<'a> Tasks<'a> {
     pub fn new(block: Option<&'a TaskBlock>, log_modified: i64) -> Self {
         Self { block, log_modified }
@@ -257,7 +262,7 @@ impl<'a> Tasks<'a> {
         length: usize,
     ) -> Result<Vec<usize>> {
         let Some(block) = self.block else { return Ok(Vec::new()) };
-        let mut rows: Vec<usize> = (0..block.rows()).collect();
+        let mut rows = kept_rows(block)?;
         if sort != Sort::Id {
             let keys = self.sort_keys(block)?;
             rows.sort_by_key(|row| keys[*row]);
@@ -333,7 +338,8 @@ impl<'a> Tasks<'a> {
         }
         let times = Times::read(block, self.log_modified)?;
         // Times cover every task, but the metrics only those that succeeded.
-        let measured: Vec<_> = (0..block.rows()).filter(|row| has_metrics[*row] == 1).collect();
+        let all = kept_rows(block)?;
+        let measured: Vec<_> = all.iter().copied().filter(|row| has_metrics[*row] == 1).collect();
         let good: Vec<_> =
             measured.iter().copied().filter(|row| status.get(*row) == "SUCCESS").collect();
         let count = good.iter().filter(|row| metrics[m::RUN_TIME][**row] >= 0).count();
@@ -345,7 +351,6 @@ impl<'a> Tasks<'a> {
             let values = rows.iter().map(|row| value(*row)).filter(|value| *value >= 0);
             pick(values.collect(), &positions)
         };
-        let all: Vec<_> = (0..block.rows()).collect();
         let metric = |metric: usize| choose(&good, &|row| metrics[metric][row]);
         let sum = |a: usize, b: usize| choose(&good, &|row| metrics[a][row] + metrics[b][row]);
         Ok(Some(TaskSummary {
```

`crates/api/src/library.rs`:

```diff
--- a/crates/api/src/library.rs
+++ b/crates/api/src/library.rs
@@ -8,6 +8,7 @@ use serde::Serialize;
 use shs_format::json::date;
 use shs_format::proto::App;
 use shs_replay::convert::convert;
+use shs_replay::limits::Limits;
 use shs_replay::log::EventLog;
 use std::cmp::Reverse;
 use std::collections::BTreeMap;
@@ -29,7 +30,12 @@ pub struct Library {
 impl Library {
     /// Converts the logs that are new or changed since the last time, then opens all of them.
     /// A log that can't be read is skipped, and `report` is told why.
-    pub fn open(logs: &Path, store: &Path, mut report: impl FnMut(&str)) -> Result<Self> {
+    pub fn open(
+        logs: &Path,
+        store: &Path,
+        limits: &Limits,
+        mut report: impl FnMut(&str),
+    ) -> Result<Self> {
         let mut apps: BTreeMap<String, Application> = BTreeMap::new();
         let entries =
             std::fs::read_dir(logs).with_context(|| format!("open {}", logs.display()))?;
@@ -52,7 +58,7 @@ impl Library {
         // the last one also gives the application its name.
         found.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
         for (_, name, log) in found {
-            match open_one(&log, &store.join(&name)) {
+            match open_one(&log, &store.join(&name), limits) {
                 Ok((app, stopped)) => {
                     if let Some(stopped) = stopped {
                         report(&format!("the rest was not read: {stopped}"));
@@ -148,13 +154,13 @@ impl Library {
 }
 
 /// Also returns why the conversion stopped early, if it did.
-fn open_one(log: &EventLog, dir: &Path) -> Result<(OpenApp, Option<String>)> {
+fn open_one(log: &EventLog, dir: &Path, limits: &Limits) -> Result<(OpenApp, Option<String>)> {
     if let Ok(app) = OpenApp::open(dir)
         && app.info.log_modified == log.modified
     {
         return Ok((app, None));
     }
-    let stats = convert(log, dir)?;
+    let stats = convert(log, dir, limits)?;
     Ok((OpenApp::open(dir)?, stats.stopped))
 }
 
```

`crates/cli/src/main.rs`:

```diff
--- a/crates/cli/src/main.rs
+++ b/crates/cli/src/main.rs
@@ -5,6 +5,7 @@ use shs_format::container::{BlockKind, Reader};
 use shs_format::proto::{App, Stages};
 use shs_format::tasks::TaskBlock;
 use shs_replay::convert::convert;
+use shs_replay::limits::Limits;
 use shs_replay::log::EventLog;
 use std::path::Path;
 use std::time::Instant;
@@ -12,22 +13,31 @@ use std::time::Instant;
 const USAGE: &str = "usage:
   shs convert <event log> <output folder>
   shs bench <output folder>
-  shs serve <folder of event logs> <folder for history files> [address, 127.0.0.1:18080]";
+  shs serve <folder of event logs> <folder for history files> [address, 127.0.0.1:18080]
+Put --properties-file <file> first to use the limits in Spark's settings, such as
+spark.ui.retainedJobs.";
 
 fn main() -> Result<()> {
     let args: Vec<String> = std::env::args().skip(1).collect();
-    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
-        ["convert", log, out] => run_convert(Path::new(log), Path::new(out)),
+    let mut args: Vec<_> = args.iter().map(String::as_str).collect();
+    let mut limits = Limits::default();
+    if let ["--properties-file", file, ..] = args[..] {
+        let text = std::fs::read_to_string(file).with_context(|| format!("read {file}"))?;
+        limits = Limits::from_properties(&text)?;
+        args.drain(..2);
+    }
+    match args[..] {
+        ["convert", log, out] => run_convert(Path::new(log), Path::new(out), &limits),
         ["bench", dir] => run_bench(Path::new(dir)),
-        ["serve", logs, store] => run_serve(logs, store, "127.0.0.1:18080"),
-        ["serve", logs, store, address] => run_serve(logs, store, address),
+        ["serve", logs, store] => run_serve(logs, store, "127.0.0.1:18080", &limits),
+        ["serve", logs, store, address] => run_serve(logs, store, address, &limits),
         _ => bail!("{USAGE}"),
     }
 }
 
-fn run_convert(log: &Path, out: &Path) -> Result<()> {
+fn run_convert(log: &Path, out: &Path, limits: &Limits) -> Result<()> {
     let start = Instant::now();
-    let stats = convert(&EventLog::find(log)?, out)?;
+    let stats = convert(&EventLog::find(log)?, out, limits)?;
     if let Some(stopped) = &stats.stopped {
         eprintln!("the rest was not read: {stopped}");
     }
@@ -68,10 +78,10 @@ fn run_bench(dir: &Path) -> Result<()> {
     Ok(())
 }
 
-fn run_serve(logs: &str, store: &str, address: &str) -> Result<()> {
+fn run_serve(logs: &str, store: &str, address: &str, limits: &Limits) -> Result<()> {
     let start = Instant::now();
     let library =
-        Library::open(Path::new(logs), Path::new(store), |problem| eprintln!("{problem}"))?;
+        Library::open(Path::new(logs), Path::new(store), limits, |problem| eprintln!("{problem}"))?;
     let seconds = start.elapsed().as_secs_f64();
     println!("{} applications ready in {seconds:.1} s", library.len());
     tokio::runtime::Runtime::new()?.block_on(async {
```

- [ ] **Step 6: Run the tests**

Run: `cargo test --workspace`
Expected: PASS, 59 tests

- [ ] **Step 7: Commit**

```bash
git add -A && git commit -m "feat(replay): mark the rows that Spark's limits would drop"
```

### Task 3: Stage graphs, scheduler pools and stream blocks

**Files:**
- Create: `crates/replay/src/state/rdd_graph.rs`
- Modify: `crates/format/proto/history.proto`, `crates/format/src/container.rs`, `crates/replay/Cargo.toml`, `crates/replay/src/events.rs`, `crates/replay/src/state/{mod,stages}.rs`
- Test: `crates/replay/tests/stored.rs`

**Interfaces:**
- Consumes: `Limits`, and the `dropped` marks from task 2.
- Produces: `BlockKind::RddGraph = 12`, by stage ID, with an `RddGraph { edges, incoming_edges, root }`; `rdd_graph::build(stage: &StageInfo) -> RddGraph`; `GraphEdge { from_id, to_id }`; `Stages::pools`; `Rdds::stream_blocks`; `App::{succeeded_jobs, completed_stages}`, which also count the dropped ones; `StorageLevel::NONE`; `RddInfo::{scope, callsite, parents, barrier, output_level}`.

Spark builds the graph when a job starts, from what it then knows of the stage. Outgoing edges are always empty in its history server, so there is no field for them.

- [ ] **Step 1: Write the failing test**

`crates/replay/tests/stored.rs` (new):

```rust
//! Compares what the REST API does not show with what Spark 4.4 stores for the same logs. See
//! `crates/api/tests/live/README.md`.
use serde::Serialize;
use serde_json::{Map, Value, json, to_value};
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::{App, RddGraph, Rdds, Stages};
use shs_replay::convert::convert;
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;
use std::path::Path;

/// `rows` without the ones Spark dropped, and without our own fields.
fn rows(rows: Vec<impl Serialize>, ours: &[&str]) -> Vec<Value> {
    let rows = rows.into_iter().map(|row| to_value(row).unwrap());
    let mut rows: Vec<_> = rows.filter(|row| row["dropped"] != true).collect();
    for row in &mut rows {
        let fields = row.as_object_mut().unwrap();
        fields.retain(|name, _| name != "dropped" && !ours.contains(&name.as_str()));
    }
    rows
}

/// The same shape as in the saved files.
fn stored(reader: &Reader) -> Value {
    fn read<T: prost::Message + Default>(reader: &Reader, kind: BlockKind, key: u64) -> T {
        reader.message(kind, key, 0).unwrap().unwrap_or_default()
    }
    let app: App = read(reader, BlockKind::App, 0);
    let stages: Stages = read(reader, BlockKind::Stages, 0);
    let mut graphs = Map::new();
    for stage in stages.stages.iter().filter(|stage| !stage.dropped) {
        let graph = reader.message::<RddGraph>(BlockKind::RddGraph, stage.stage_id as u64, 0);
        if let Some(graph) = graph.unwrap() {
            graphs.insert(stage.stage_id.to_string(), to_value(graph).unwrap());
        }
    }
    let pools = stages.pools.into_iter().map(|pool| (pool.name, json!(pool.stage_ids)));
    let rdds: Rdds = read(reader, BlockKind::Rdds, 0);
    json!({
        "succeededJobs": app.succeeded_jobs,
        "completedStages": app.completed_stages,
        "graphs": graphs,
        "pools": pools.collect::<Map<_, _>>(),
        "streamBlocks": rows(rdds.stream_blocks, &[]),
    })
}

fn compare(suffix: &str, limits: &Limits) {
    let tests = Path::new(env!("CARGO_MANIFEST_DIR")).join("../api/tests/live");
    let mut count = 0;
    for entry in std::fs::read_dir(tests.join("logs")).unwrap() {
        let log = entry.unwrap().path();
        let name = log.file_stem().unwrap().to_string_lossy();
        let saved = std::fs::read(tests.join(format!("stored/{name}{suffix}.json"))).unwrap();
        let saved: Value = serde_json::from_slice(&saved).unwrap();
        let out = tempfile::tempdir().unwrap();
        convert(&EventLog::find(&log).unwrap(), out.path(), limits).unwrap();
        let found = stored(&Reader::open(out.path()).unwrap());
        for (part, found) in found.as_object().unwrap() {
            assert_eq!(found, &saved[part], "{part} of {name}{suffix}");
        }
        count += 1;
    }
    assert_eq!(count, 7);
}

#[test]
fn what_is_stored_matches_spark() {
    compare("", &Limits::default());
}

#[test]
fn what_is_stored_matches_spark_with_low_limits() {
    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join("../api/tests/live/limits.conf");
    let limits = Limits::from_properties(&std::fs::read_to_string(file).unwrap()).unwrap();
    compare("-limited", &limits);
}
```

- [ ] **Step 2: Run the test to make sure it fails**

Run: `cargo test -p shs-replay --test stored`
Expected: FAIL to compile, because `RddGraph` does not exist

- [ ] **Step 3: Store them**

`crates/format/proto/history.proto`:

```diff
--- a/crates/format/proto/history.proto
+++ b/crates/format/proto/history.proto
@@ -65,6 +65,9 @@ message App {
   int64 log_modified = 12;
   // The limits by which entries are marked as dropped, by the name of Spark's setting.
   map<string, uint64> limits = 13;
+  // With the dropped ones.
+  int32 succeeded_jobs = 14;
+  int32 completed_stages = 15;
 }
 
 message Jobs {
@@ -102,10 +105,17 @@ message JobData {
 
 message Stages {
   repeated StageData stages = 1;
+  repeated Pool pools = 3;
   // Stages of which every task is dropped, whatever its own mark says.
   repeated StageId dropped_tasks = 2;
 }
 
+// A scheduler pool, with the stages that were in it at the end.
+message Pool {
+  string name = 1;
+  repeated int32 stage_ids = 2;
+}
+
 message StageId {
   int32 stage_id = 1;
   int32 attempt_id = 2;
@@ -283,6 +293,7 @@ message ProcessSummary {
 
 message Rdds {
   repeated RddStorageInfo rdds = 1;
+  repeated StreamBlock stream_blocks = 2;
 }
 
 message RddStorageInfo {
@@ -297,6 +308,20 @@ message RddStorageInfo {
   repeated RddPartitionInfo partitions = 9;
 }
 
+// A block that a DStreams receiver stored. Logs have these only when the application was told to
+// log block updates.
+message StreamBlock {
+  string name = 1;
+  string executor_id = 2;
+  string host_port = 3;
+  string storage_level = 4;
+  bool use_memory = 5;
+  bool use_disk = 6;
+  bool deserialized = 7;
+  int64 memory_size = 8;
+  int64 disk_size = 9;
+}
+
 message RddDataDistribution {
   optional string address = 1;
   int64 memory_used = 2;
@@ -353,3 +378,34 @@ message TaskResourceRequest {
   string resource_name = 1;
   double amount = 2;
 }
+
+// ---- The graph of a stage's RDDs ----
+
+message GraphEdge {
+  int64 from_id = 1;
+  int64 to_id = 2;
+}
+
+message RddGraph {
+  repeated GraphEdge edges = 1;
+  // From RDDs of other stages.
+  repeated GraphEdge incoming_edges = 2;
+  RddCluster root = 3;
+}
+
+message RddCluster {
+  string id = 1;
+  string name = 2;
+  repeated RddNode nodes = 3;
+  repeated RddCluster clusters = 4;
+}
+
+message RddNode {
+  int32 id = 1;
+  string name = 2;
+  bool cached = 3;
+  bool barrier = 4;
+  string callsite = 5;
+  // Whether it gives the same rows each time: DETERMINATE, UNORDERED or INDETERMINATE.
+  string output_level = 6;
+}
```

`crates/format/src/container.rs`:

```diff
--- a/crates/format/src/container.rs
+++ b/crates/format/src/container.rs
@@ -29,6 +29,8 @@ pub enum BlockKind {
     Environment = 7,
     ResourceProfiles = 8,
     Rdds = 9,
+    /// Key: stage ID.
+    RddGraph = 12,
 }
 
 /// Writes one `app.shs`. The file only appears under its real name after `finish`.
```

`crates/replay/Cargo.toml`:

```diff
--- a/crates/replay/Cargo.toml
+++ b/crates/replay/Cargo.toml
@@ -6,6 +6,7 @@ license.workspace = true
 
 [dependencies]
 anyhow.workspace = true
+crc32c.workspace = true
 lz4_flex.workspace = true
 prost.workspace = true
 rayon.workspace = true
```

`crates/replay/src/events.rs`:

```diff
--- a/crates/replay/src/events.rs
+++ b/crates/replay/src/events.rs
@@ -220,7 +220,7 @@ pub struct BlockInfo {
     pub disk: i64,
 }
 
-#[derive(Debug, Default, Clone, Copy, Deserialize)]
+#[derive(Debug, Default, Clone, Copy, PartialEq, Deserialize)]
 pub struct StorageLevel {
     #[serde(rename = "Use Disk")]
     pub disk: bool,
@@ -235,6 +235,9 @@ pub struct StorageLevel {
 }
 
 impl StorageLevel {
+    pub const NONE: Self =
+        Self { disk: false, memory: false, off_heap: false, deserialized: false, replication: 1 };
+
     pub fn is_valid(&self) -> bool {
         (self.memory || self.disk) && self.replication > 0
     }
@@ -405,6 +408,32 @@ pub struct RddInfo {
     pub partitions: i32,
     #[serde(rename = "Storage Level")]
     pub level: StorageLevel,
+    #[serde(rename = "Scope", default, deserialize_with = "scope")]
+    pub scope: Option<Scope>,
+    #[serde(rename = "Callsite", default, deserialize_with = "or_default")]
+    pub callsite: String,
+    #[serde(rename = "Parent IDs", default, deserialize_with = "or_default")]
+    pub parents: Vec<i32>,
+    #[serde(rename = "Barrier", default, deserialize_with = "or_default")]
+    pub barrier: bool,
+    #[serde(rename = "DeterministicLevel")]
+    pub output_level: Option<String>,
+}
+
+/// The operation that made an RDD, and the one around it.
+#[derive(Debug, Deserialize)]
+pub struct Scope {
+    #[serde(default, deserialize_with = "or_default")]
+    pub id: String,
+    #[serde(default, deserialize_with = "or_default")]
+    pub name: String,
+    pub parent: Option<Box<Scope>>,
+}
+
+/// The log has a scope as text with JSON in it.
+fn scope<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Scope>, D::Error> {
+    let text: Option<Cow<str>> = Option::deserialize(deserializer)?;
+    text.map(|text| serde_json::from_str(&text)).transpose().map_err(serde::de::Error::custom)
 }
 
 #[derive(Debug, Deserialize)]
```

`crates/replay/src/state/rdd_graph.rs` (new):

```rust
//! The graph of a stage's RDDs, after `RDDOperationGraph` in Spark.
use crate::events::{RddInfo, Scope, StageInfo, StorageLevel};
use shs_format::proto::{GraphEdge, RddCluster, RddGraph, RddNode};
use std::collections::{HashMap, HashSet};

/// Clusters while the graph is built. The first one is the stage.
#[derive(Default)]
struct Clusters {
    all: Vec<RddCluster>,
    /// Positions of the clusters inside each one.
    children: Vec<Vec<usize>>,
    /// Those that are in another cluster. Each is in one only, even if the log says otherwise, or
    /// the clusters would not form a tree.
    placed: HashSet<usize>,
    by_id: HashMap<String, usize>,
}

impl Clusters {
    fn add(&mut self, id: String, name: String) -> usize {
        self.all.push(RddCluster { id, name, ..Default::default() });
        self.children.push(Vec::new());
        self.all.len() - 1
    }

    fn of_scope(&mut self, scope: &Scope) -> usize {
        if let Some(cluster) = self.by_id.get(&scope.id) {
            return *cluster;
        }
        let cluster = self.add(scope.id.clone(), scope.name.replace('\n', "\\n"));
        self.by_id.insert(scope.id.clone(), cluster);
        cluster
    }

    fn place(&mut self, cluster: usize, parent: usize) {
        if self.placed.insert(cluster) {
            self.children[parent].push(cluster);
        }
    }

    /// Finds the innermost cluster of an RDD, and puts it and those around it in place.
    fn place_scopes(&mut self, scope: &Scope) -> usize {
        let mut scopes = vec![scope];
        while let Some(parent) = scopes.last().and_then(|scope| scope.parent.as_deref()) {
            scopes.push(parent);
        }
        let mut parent = 0;
        for scope in scopes.into_iter().rev() {
            let cluster = self.of_scope(scope);
            self.place(cluster, parent);
            parent = cluster;
        }
        parent
    }

    fn take(&mut self, cluster: usize) -> RddCluster {
        let children = std::mem::take(&mut self.children[cluster]);
        let clusters = children.into_iter().map(|child| self.take(child)).collect();
        RddCluster { clusters, ..std::mem::take(&mut self.all[cluster]) }
    }
}

pub fn build(stage: &StageInfo) -> RddGraph {
    let mut rdds: Vec<&RddInfo> = stage.rdds.iter().collect();
    rdds.sort_by_key(|rdd| rdd.id);
    let ids: HashSet<i32> = rdds.iter().map(|rdd| rdd.id).collect();
    let attempt = match stage.attempt {
        0 => String::new(),
        attempt => format!(" (attempt {attempt})"),
    };
    let mut clusters = Clusters::default();
    clusters.add(format!("stage_{}", stage.id), format!("Stage {}{attempt}", stage.id));
    let mut graph = RddGraph::default();
    for rdd in rdds {
        for parent in &rdd.parents {
            let edge = GraphEdge { from_id: (*parent).into(), to_id: rdd.id.into() };
            match ids.contains(parent) {
                true => graph.edges.push(edge),
                false => graph.incoming_edges.push(edge),
            }
        }
        let cluster = rdd.scope.as_ref().map_or(0, |scope| clusters.place_scopes(scope));
        clusters.all[cluster].nodes.push(RddNode {
            id: rdd.id,
            name: rdd.name.clone(),
            cached: rdd.level != StorageLevel::NONE,
            barrier: rdd.barrier,
            callsite: rdd.callsite.clone(),
            output_level: rdd.output_level.clone().unwrap_or_else(|| "DETERMINATE".into()),
        });
    }
    graph.root = Some(clusters.take(0));
    graph
}
```

`crates/replay/src/state/stages.rs`:

```diff
--- a/crates/replay/src/state/stages.rs
+++ b/crates/replay/src/state/stages.rs
@@ -185,7 +185,7 @@ pub struct Stage {
     pub saved_tasks: usize,
     job_ids: BTreeSet<i32>,
     description: Option<String>,
-    pool: String,
+    pub pool: String,
     active: i32,
     completed: i32,
     failed: i32,
```

`crates/replay/src/state/mod.rs`:

```diff
--- a/crates/replay/src/state/mod.rs
+++ b/crates/replay/src/state/mod.rs
@@ -2,6 +2,7 @@
 //! it saves most things only when they end, and those still open once more at the end of the log.
 mod executors;
 mod kept;
+mod rdd_graph;
 mod stages;
 mod storage;
 mod tasks;
@@ -14,12 +15,12 @@ use executors::{DRIVER, Executor, is_usable, parse_cpus, task_slots};
 use kept::Kept;
 use shs_format::container::{BlockKind, Writer, pack, unpack};
 use shs_format::proto::{
-    App, Environment, ExecutorResourceRequest, ExecutorSummary, Executors, JobData, Jobs,
+    App, Environment, ExecutorResourceRequest, ExecutorSummary, Executors, JobData, Jobs, Pool,
     ProcessSummary, Rdds, ResourceProfileInfo, ResourceProfiles, RuntimeInfo, StageData,
-    StageDetail, StageId, Stages, TaskResourceRequest,
+    StageDetail, StageId, Stages, StreamBlock, TaskResourceRequest,
 };
-use stages::{ACTIVE, Job, PENDING, RUNNING, SKIPPED, Stage};
-use std::collections::{BTreeMap, BTreeSet, HashSet};
+use stages::{ACTIVE, COMPLETE, Job, PENDING, RUNNING, SKIPPED, Stage};
+use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
 use std::time::{SystemTime, UNIX_EPOCH};
 use storage::Rdd;
 pub use tasks::TaskRow;
@@ -49,6 +50,14 @@ pub struct State {
     processes: BTreeMap<String, ProcessSummary>,
     rdds: BTreeMap<i32, Rdd>,
     tasks: Tasks,
+    /// The stages in each scheduler pool.
+    pools: BTreeMap<String, BTreeSet<i32>>,
+    /// By block and executor.
+    stream_blocks: BTreeMap<(String, String), StreamBlock>,
+    /// The checksum of each stage's graph that is in the file.
+    graphs: HashMap<i32, u32>,
+    succeeded_jobs: i32,
+    completed_stages: i32,
     limits: Limits,
     /// What Spark would still have of the jobs, stages and executors it saved.
     kept_jobs: Kept<i32>,
@@ -79,6 +88,11 @@ impl State {
             processes: BTreeMap::new(),
             rdds: BTreeMap::new(),
             tasks: Tasks::default(),
+            pools: BTreeMap::new(),
+            stream_blocks: BTreeMap::new(),
+            graphs: HashMap::new(),
+            succeeded_jobs: 0,
+            completed_stages: 0,
             limits,
             kept_jobs: Kept::default(),
             kept_stages: Kept::default(),
@@ -117,7 +131,7 @@ impl State {
             Event::StageMetrics(e) => {
                 self.executor_metrics((e.stage, e.attempt), &e.executor, &e.metrics, true);
             }
-            Event::JobStart(e) => self.job_start(e),
+            Event::JobStart(e) => self.job_start(e)?,
             Event::JobEnd(e) => self.job_end(&e)?,
             Event::StageSubmitted(e) => self.stage_submitted(e),
             Event::StageCompleted(e) => self.stage_completed(e)?,
@@ -310,6 +324,9 @@ impl State {
         let id = &info.manager.executor;
         let rdd = info.block.strip_prefix("rdd_").and_then(|rest| rest.split('_').next());
         let rdd: Option<i32> = rdd.and_then(|id| id.parse().ok());
+        if is_stream_block(&info.block) {
+            self.stream_block(info);
+        }
         if rdd.is_none() && !info.block.starts_with("broadcast_") {
             return;
         }
@@ -342,6 +359,26 @@ impl State {
         }
     }
 
+    fn stream_block(&mut self, info: &BlockInfo) {
+        let key = (info.block.clone(), info.manager.executor.clone());
+        if !info.level.is_valid() {
+            self.stream_blocks.remove(&key);
+            return;
+        }
+        let block = StreamBlock {
+            name: info.block.clone(),
+            executor_id: info.manager.executor.clone(),
+            host_port: format!("{}:{}", info.manager.host, info.manager.port),
+            storage_level: info.level.description(),
+            use_memory: info.level.memory,
+            use_disk: info.level.disk,
+            deserialized: info.level.deserialized,
+            memory_size: info.memory,
+            disk_size: info.disk,
+        };
+        self.stream_blocks.insert(key, block);
+    }
+
     fn executor_metrics(
         &mut self,
         stage: StageKey,
@@ -368,7 +405,7 @@ impl State {
 
     // ---- Jobs, stages and tasks ----
 
-    fn job_start(&mut self, mut e: JobStart) {
+    fn job_start(&mut self, mut e: JobStart) -> Result<()> {
         let stages = e.stages.take().unwrap_or_else(|| {
             let unknown = |id: &i32| StageInfo {
                 id: *id,
@@ -381,8 +418,15 @@ impl State {
         self.jobs.insert(e.id, Job::new(&e, &stages));
         self.running_jobs.insert(e.id);
         for info in stages {
+            let graph = pack(&rdd_graph::build(&info))?;
+            // Many jobs can share a stage, so write its graph only if it is new.
+            let checksum = crc32c::crc32c(&graph);
+            if self.graphs.insert(info.id, checksum) != Some(checksum) {
+                self.writer.replace(BlockKind::RddGraph, info.id as u64, 0, &graph)?;
+            }
             self.stage(info).add_job(e.id);
         }
+        Ok(())
     }
 
     /// Finds or starts the stage, and gives it the newer description.
@@ -434,6 +478,9 @@ impl State {
             if stage.status == PENDING && job.has_stage(key.0) {
                 stage.status = SKIPPED;
                 job.stage_skipped(&stage.info);
+                if let Some(pool) = self.pools.get_mut(&stage.pool) {
+                    pool.remove(&key.0);
+                }
                 skipped.push(*key);
             }
         }
@@ -442,6 +489,9 @@ impl State {
             self.stage_saved(key, true);
             self.end_stage(key)?;
         }
+        if e.result.result == "JobSucceeded" {
+            self.succeeded_jobs += 1;
+        }
         self.job_saved(e.id, true);
         Ok(())
     }
@@ -461,7 +511,10 @@ impl State {
             }
         }
         let properties = e.properties.unwrap_or_default();
-        self.stage(e.info).submitted(jobs, properties.description, properties.pool);
+        let stage = self.stage(e.info);
+        stage.submitted(jobs, properties.description, properties.pool);
+        let pool = stage.pool.clone();
+        self.pools.entry(pool).or_default().insert(id);
     }
 
     fn stage_completed(&mut self, e: StageCompleted) -> Result<()> {
@@ -478,6 +531,12 @@ impl State {
                     executor.excluded_in.remove(&key.0);
                 }
             }
+            if let Some(pool) = self.pools.get_mut(&stage.pool) {
+                pool.remove(&key.0);
+            }
+            if stage.status == COMPLETE {
+                self.completed_stages += 1;
+            }
             let over = stage.has_no_active_tasks();
             self.stage_saved(key, over);
             if over {
@@ -595,6 +654,8 @@ impl State {
         app.app_spark_version = self.spark_version;
         app.log_modified = self.log_modified;
         app.limits = self.limits.by_name();
+        app.succeeded_jobs = self.succeeded_jobs;
+        app.completed_stages = self.completed_stages;
         app.last_updated = match app.completed {
             true => self.log_modified,
             false => SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64,
@@ -628,11 +689,17 @@ impl State {
             dropped_tasks: (self.tasks.dropped_stages().iter())
                 .map(|&(stage_id, attempt_id)| StageId { stage_id, attempt_id })
                 .collect(),
+            pools: (self.pools.into_iter())
+                .map(|(name, stages)| Pool { name, stage_ids: stages.into_iter().collect() })
+                .collect(),
         };
         for stage in &mut stages.stages {
             stage.dropped = !self.kept_stages.contains(&(stage.stage_id, stage.attempt_id));
         }
-        let rdds = Rdds { rdds: self.rdds.into_iter().map(|(id, rdd)| rdd.info(id)).collect() };
+        let rdds = Rdds {
+            rdds: self.rdds.into_iter().map(|(id, rdd)| rdd.info(id)).collect(),
+            stream_blocks: self.stream_blocks.into_values().collect(),
+        };
         let profiles = ResourceProfiles { profiles: self.profiles.into_values().collect() };
 
         let mut writer = self.writer;
@@ -650,6 +717,13 @@ impl State {
     }
 }
 
+/// A block that a DStreams receiver stored, such as `input-0-1430917381535`.
+fn is_stream_block(name: &str) -> bool {
+    let is_number = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
+    let ids = name.strip_prefix("input-").and_then(|ids| ids.split_once('-'));
+    ids.is_some_and(|(stream, id)| is_number(stream) && is_number(id))
+}
+
 fn block_key(stage: StageKey) -> (u64, u64) {
     (stage.0 as u64, stage.1 as u64)
 }
```

- [ ] **Step 4: Run the tests**

Run: `cargo test --workspace`
Expected: PASS, 61 tests

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(replay): store stage graphs, scheduler pools and stream blocks"
```

### Task 4: SQL queries

**Files:**
- Create: `crates/format/src/text.rs`, `crates/replay/src/state/plan.rs`, `crates/replay/src/state/sql.rs`, `crates/api/src/sql.rs`
- Modify: `Cargo.toml`, `crates/format/proto/history.proto`, `crates/format/src/{container,json,lib}.rs`, `crates/replay/Cargo.toml`, `crates/replay/src/{accumulables,events,scala_order}.rs`, `crates/replay/src/state/mod.rs`, `crates/api/src/{app,dates,lib}.rs`
- Test: `crates/replay/tests/scala_order.rs`, `crates/api/tests/spark_results.rs`, and the tests in `text.rs`

**Interfaces:**
- Consumes: `Limits::sql_executions`, `Kept`, `GraphEdge`.
- Produces: `BlockKind::SqlExecutions = 10`, and `SqlDetail = 11` by query ID; `Sql::new(limit: usize)`, called by `State` for each event about queries, jobs, stages and tasks, and `Sql::finish(self, writer: &mut Writer) -> Result<()>`; `events::{SqlStart, SqlPlanUpdate, SqlMetrics, SqlEnd, DriverUpdates, PlanInfo, MetricInfo, TaskUpdate}`; `Accumulables::updates: Vec<(i64, Option<i64>)>`; `scala_order::small_set_order(values: &[i32]) -> Vec<i32>`; `text::{fixed, grouped, bytes, duration}`; `json::days(year: i64, month: i64) -> Option<i64>`; `/sql`, `/sql/<id>` and `/sql/sqlTable`.

The metric values of a query are stored as the text that Spark shows, so a page needs no task data. `sql.rs` adds them up while the query runs, and forgets the parts when it has ended.

- [ ] **Step 1: Write the failing tests**

`crates/replay/tests/scala_order.rs`:

```diff
--- a/crates/replay/tests/scala_order.rs
+++ b/crates/replay/tests/scala_order.rs
@@ -1,4 +1,4 @@
-use shs_replay::scala_order::{Table, hash_long, hash_str};
+use shs_replay::scala_order::{Table, hash_long, hash_str, small_set_order};
 
 #[test]
 fn hashes_follow_java_and_scala() {
@@ -23,3 +23,15 @@ fn entries_are_listed_by_bucket() {
     let sorted: Vec<i64> = (0..9).chain([40]).chain(9..12).collect();
     assert_eq!(order(&many), sorted); // 32 buckets, and 40 goes to the ninth
 }
+
+#[test]
+fn small_sets_are_listed_as_a_tree() {
+    // What Scala 2.13 prints for these sets.
+    assert_eq!(small_set_order(&[9, 7, 9, 8, 1]), [9, 7, 8, 1]);
+    let order = [110, 106, 109, 113, 108, 112, 107, 111];
+    assert_eq!(small_set_order(&[106, 107, 108, 109, 110, 112, 113, 111]), order);
+    let order = [5, 1, 2047, 33, 65, 64, 3, 1_000_000, 31, 2, 70_000, 1025, -1];
+    let mut values = order;
+    values.sort_unstable();
+    assert_eq!(small_set_order(&values), order);
+}
```

`crates/api/tests/spark_results.rs`:

```diff
--- a/crates/api/tests/spark_results.rs
+++ b/crates/api/tests/spark_results.rs
@@ -115,9 +115,7 @@ fn answers_match_a_spark_server_for_more_rules() {
 
 fn check_saved(library: &Library, answers: &str, count: usize) {
     let answers = std::fs::read_to_string(tests(answers)).unwrap();
-    let later = |line: &&str| {
-        !line.contains("/taskTable") && !line.contains("/connect/") && !line.contains("/sql")
-    };
+    let later = |line: &&str| !line.contains("/taskTable") && !line.contains("/connect/");
     let known = answers.lines().filter(later);
     let results = known.map(|line| {
         let saved: Value = serde_json::from_str(line).unwrap();
@@ -126,12 +124,12 @@ fn check_saved(library: &Library, answers: &str, count: usize) {
     assert_all_match(results.collect(), count);
 }
 
-/// Logs in every compression. The answers are those of a Spark history server built from
-/// branch-4.4 at 972cdf7a.
+/// SQL queries, and logs in every compression. The answers are those of a Spark history server
+/// built from branch-4.4 at 972cdf7a.
 #[test]
 fn answers_match_a_spark_4_4_server() {
     let (_store, library) = open("live/logs");
-    check_saved(&library, "live/answers.jsonl", 84);
+    check_saved(&library, "live/answers.jsonl", 254);
 }
 
 /// The same with limits so low that Spark drops rows of every kind.
@@ -139,7 +137,7 @@ fn answers_match_a_spark_4_4_server() {
 fn answers_match_a_spark_4_4_server_with_low_limits() {
     let limits = std::fs::read_to_string(tests("live/limits.conf")).unwrap();
     let (_store, library) = open_limited("live/logs", &Limits::from_properties(&limits).unwrap());
-    check_saved(&library, "live/answers-limited.jsonl", 61);
+    check_saved(&library, "live/answers-limited.jsonl", 174);
 }
 
 #[test]
@@ -210,6 +208,22 @@ fn unusual_requests_get_sparks_answers() {
     assert_eq!(ask(&format!("{app}/stages/0/0/taskSummary?quantiles=nan")).0, 400);
 }
 
+/// Checked on a Spark server built from branch-4.4 at 972cdf7a.
+#[test]
+fn bad_requests_to_the_tables_get_sparks_status() {
+    let (_store, library) = open("live/logs");
+    let app = "/api/v1/applications/local-1798141814918";
+    for (path, query, status) in [
+        ("sql/x", String::new(), 404),
+        ("sql/999999", String::new(), 404),
+        ("sql", "length=x".into(), 404),
+        ("sql/sqlTable", "length=x".into(), 500),
+    ] {
+        let response = shs_api::get(&library, &format!("{app}/{path}"), &query);
+        assert_eq!(response.status, status, "{path}?{query}");
+    }
+}
+
 /// Spark starts with the newest log, so the older of two copies is what it shows in the end.
 #[test]
 fn the_older_of_two_logs_of_one_attempt_is_shown() {
```

- [ ] **Step 2: Run the tests to make sure they fail**

Run: `cargo test -p shs-api --test spark_results`
Expected: FAIL, "170 of 254 differ" and "108 of 174 differ", each with status 404

- [ ] **Step 3: Write numbers the way Java does**

`crates/format/src/lib.rs`:

```diff
--- a/crates/format/src/lib.rs
+++ b/crates/format/src/lib.rs
@@ -4,6 +4,7 @@ pub mod container;
 pub mod json;
 pub mod peaks;
 pub mod tasks;
+pub mod text;
 
 #[allow(clippy::large_enum_variant)]
 pub mod proto {
```

`crates/format/src/json.rs`:

```diff
--- a/crates/format/src/json.rs
+++ b/crates/format/src/json.rs
@@ -29,3 +29,14 @@ fn civil(days: i64) -> (i64, i64, i64) {
     let day = day_of_year - (153 * shifted + 2) / 5 + 1;
     (year + era * 400 + i64::from(month <= 2), month, day)
 }
+
+/// Days from 1970 to the start of a month, after Howard Hinnant's `days_from_civil`.
+pub fn days(year: i64, month: i64) -> Option<i64> {
+    let months = year.checked_mul(12)? + month - 3; // counted from March
+    let (year, shifted) = (months.div_euclid(12), months.rem_euclid(12));
+    let era = year.div_euclid(400);
+    let year_of_era = year.rem_euclid(400);
+    let day_of_year = (153 * shifted + 2) / 5;
+    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
+    Some(era * 146_097 + day_of_era - 719_468)
+}
```

`crates/format/src/text.rs` (new):

```rust
//! Numbers as text, the way Java and Spark's UI write them.

/// Java's `%.<decimals>f`. It rounds the shortest decimal form of the number, half up.
pub fn fixed(value: f64, decimals: usize) -> String {
    let text = format!("{:?}", value.abs());
    let text = if text.contains('e') { format!("{}", value.abs()) } else { text };
    let (whole, part) = text.split_once('.').unwrap_or((&text, ""));
    let mut digits: Vec<u8> = whole.bytes().chain(part.bytes()).collect();
    let keep = whole.len() + decimals;
    let round_up = digits.get(keep).is_some_and(|digit| *digit >= b'5');
    digits.resize(keep, b'0');
    if round_up {
        let nines = digits.iter().rev().take_while(|digit| **digit == b'9').count();
        let end = keep - nines;
        digits[end..].fill(b'0');
        match end {
            0 => digits.insert(0, b'1'),
            _ => digits[end - 1] += 1,
        }
    }
    let part = digits.split_off(digits.len() - decimals);
    let sign = if value < 0.0 { "-" } else { "" };
    let text = |digits: Vec<u8>| String::from_utf8(digits).unwrap_or_default();
    match decimals {
        0 => format!("{sign}{}", text(digits)),
        _ => format!("{sign}{}.{}", text(digits), text(part)),
    }
}

/// With a comma after each three digits.
pub fn grouped(value: i64) -> String {
    let digits = value.unsigned_abs().to_string();
    let mut text = String::from(if value < 0 { "-" } else { "" });
    for (position, digit) in digits.char_indices() {
        if position > 0 && (digits.len() - position).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

/// `Utils.bytesToString` in Spark.
pub fn bytes(size: i64) -> String {
    let units = ["EiB", "PiB", "TiB", "GiB", "MiB", "KiB", "B"];
    let mut unit = 0;
    while unit < 6 && i128::from(size) < 2 << (60 - 10 * unit) {
        unit += 1;
    }
    let scale = (1_i64 << (60 - 10 * unit)) as f64;
    format!("{} {}", fixed(size as f64 / scale, 1), units[unit])
}

/// `Utils.msDurationToString` in Spark, for metrics. It computes with 32-bit numbers.
pub fn duration(ms: i64) -> String {
    let part = |of: f32, decimals| fixed(f64::from(ms as f32 / of), decimals);
    match ms {
        ..1_000 => format!("{ms} ms"),
        1_000..60_000 => format!("{} s", part(1e3, 1)),
        60_000..3_600_000 => format!("{} m", part(6e4, 1)),
        _ => format!("{} h", part(3.6e6, 2)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_look_as_in_java() {
        for (value, decimals, text) in [
            (0.25, 1, "0.3"),
            (1.45, 1, "1.5"),
            (99.96, 1, "100.0"),
            (-9.95, 1, "-10.0"),
            (0.0, 1, "0.0"),
            (7.0, 0, "7"),
            (1e22, 1, "10000000000000000000000.0"),
            (1e-7, 2, "0.00"),
        ] {
            assert_eq!(fixed(value, decimals), text);
        }
        assert_eq!([0, 999, 1000, -1234567].map(grouped), ["0", "999", "1,000", "-1,234,567"]);
    }

    #[test]
    fn sizes_and_durations_look_as_in_spark() {
        assert_eq!(
            [0, 2047, 2048, 3 << 20, 5 << 60, -1].map(bytes),
            ["0.0 B", "2047.0 B", "2.0 KiB", "3.0 MiB", "5.0 EiB", "-1.0 B"]
        );
        assert_eq!(
            [-5, 999, 1000, 1250, 60_000, 3_600_000, 3_618_000].map(duration),
            ["-5 ms", "999 ms", "1.0 s", "1.3 s", "1.0 m", "1.00 h", "1.00 h"]
        );
    }
}
```

`crates/api/src/dates.rs`:

```diff
--- a/crates/api/src/dates.rs
+++ b/crates/api/src/dates.rs
@@ -1,6 +1,8 @@
 //! Reads the dates in a query, after Spark's `SimpleDateParam`. Java is lenient here: numbers can
 //! have any length, too large ones roll over, and what follows a complete date is ignored.
 
+use shs_format::json::days;
+
 const DAY: i64 = 86_400_000;
 
 /// Accepts `2015-02-03T16:42:40.000GMT` and `2015-02-03`. Milliseconds since 1970.
@@ -14,17 +16,6 @@ pub fn parse(text: &str) -> Option<i64> {
     Some(day.wrapping_add(time(rest).unwrap_or(0)))
 }
 
-/// Days from 1970 to the start of a month, after Howard Hinnant's `days_from_civil`.
-fn days(year: i64, month: i64) -> Option<i64> {
-    let months = year.checked_mul(12)? + month - 3; // counted from March
-    let (year, shifted) = (months.div_euclid(12), months.rem_euclid(12));
-    let era = year.div_euclid(400);
-    let year_of_era = year.rem_euclid(400);
-    let day_of_year = (153 * shifted + 2) / 5;
-    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
-    Some(era * 146_097 + day_of_era - 719_468)
-}
-
 /// `T16:42:40.000GMT`, in milliseconds since the start of the day in GMT.
 fn time(mut rest: &str) -> Option<i64> {
     let hours = after(&mut rest, 'T')?;
```

- [ ] **Step 4: Make room for queries in the file**

`crates/format/proto/history.proto`:

```diff
--- a/crates/format/proto/history.proto
+++ b/crates/format/proto/history.proto
@@ -379,13 +379,70 @@ message TaskResourceRequest {
   double amount = 2;
 }
 
-// ---- The graph of a stage's RDDs ----
+// ---- SQL ----
+
+message SqlExecutions {
+  repeated SqlExecution executions = 1;
+}
+
+message SqlExecution {
+  int64 id = 1;
+  // Its own ID, or that of the query that started it.
+  int64 root_execution_id = 2;
+  optional string query_id = 3;
+  optional string description = 4;
+  int64 submission_time = 5;
+  optional int64 completion_time = 6;
+  // Empty for a query that went well. Logs before Spark 3.4 have none.
+  optional string error_message = 7;
+  // In Spark's order.
+  repeated SqlJob jobs = 8;
+  repeated int32 stages = 9;
+  bool dropped = 10;
+}
+
+message SqlJob {
+  int32 id = 1;
+  string status = 2;
+}
+
+// The parts of a query that only its own page needs.
+message SqlDetail {
+  optional string details = 1;
+  optional string physical_plan_description = 2;
+  map<string, string> modified_configs = 3;
+  repeated PlanNode nodes = 4;
+  repeated GraphEdge edges = 5;
+  // Text by accumulator ID.
+  map<int64, string> metric_values = 6;
+  // Whether the metrics were added up, even if there are none.
+  bool has_metrics = 7;
+  bool has_graph = 8;
+}
+
+message PlanNode {
+  int64 id = 1;
+  string name = 2;
+  optional string desc = 3;
+  repeated PlanMetric metrics = 4;
+  bool is_cluster = 5;
+  // Of a cluster.
+  repeated PlanNode children = 6;
+}
+
+message PlanMetric {
+  string name = 1;
+  int64 accumulator_id = 2;
+  string metric_type = 3;
+}
 
 message GraphEdge {
   int64 from_id = 1;
   int64 to_id = 2;
 }
 
+// ---- The graph of a stage's RDDs ----
+
 message RddGraph {
   repeated GraphEdge edges = 1;
   // From RDDs of other stages.
```

`crates/format/src/container.rs`:

```diff
--- a/crates/format/src/container.rs
+++ b/crates/format/src/container.rs
@@ -29,6 +29,9 @@ pub enum BlockKind {
     Environment = 7,
     ResourceProfiles = 8,
     Rdds = 9,
+    SqlExecutions = 10,
+    /// Key: execution ID.
+    SqlDetail = 11,
     /// Key: stage ID.
     RddGraph = 12,
 }
```

- [ ] **Step 5: Read the events**

`Cargo.toml`:

```diff
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -21,7 +21,8 @@ protox = "0.9"
 rayon = "1"
 regex = "1"
 serde = { version = "1", features = ["derive"] }
-serde_json = { version = "1", features = ["raw_value"] }
+serde_json = { version = "1", features = ["raw_value", "unbounded_depth"] }
+serde_stacker = "0.1"
 snap = "1"
 tempfile = "3"
 tokio = { version = "1", features = ["net", "rt-multi-thread"] }
```

`crates/replay/Cargo.toml`:

```diff
--- a/crates/replay/Cargo.toml
+++ b/crates/replay/Cargo.toml
@@ -12,6 +12,7 @@ prost.workspace = true
 rayon.workspace = true
 serde.workspace = true
 serde_json.workspace = true
+serde_stacker.workspace = true
 shs-format = { path = "../format" }
 snap.workspace = true
 zstd.workspace = true
```

`crates/replay/src/accumulables.rs`:

```diff
--- a/crates/replay/src/accumulables.rs
+++ b/crates/replay/src/accumulables.rs
@@ -8,6 +8,8 @@ use std::borrow::Cow;
 #[derive(Debug, Default)]
 pub struct Accumulables {
     pub user: Vec<AccumulableInfo>,
+    /// The new value of each, for the metrics of SQL queries. `None` when it is not a number.
+    pub updates: Vec<(i64, Option<i64>)>,
     /// How many the log has, with Spark's own.
     pub total: usize,
 }
@@ -50,12 +52,18 @@ impl<'de> Deserialize<'de> for Accumulables {
                 let mut list = Accumulables::default();
                 while let Some(raw) = seq.next_element::<Raw>()? {
                     list.total += 1;
+                    let internal = |name: &Text| name.0.starts_with("internal.metrics.");
+                    if let Some(update) =
+                        raw.update.filter(|_| !raw.name.as_ref().is_some_and(internal))
+                    {
+                        list.updates.push((raw.id, text(update).parse().ok()));
+                    }
                     if raw.internal != Some(true) && raw.metadata.is_none_or(|m| m.0 != "sql") {
                         list.user.push(AccumulableInfo {
                             id: raw.id,
                             name: raw.name.map(|name| name.0.into_owned()),
-                            update: raw.update.map(text),
-                            value: raw.value.map(text),
+                            update: raw.update.map(|update| text(update).into_owned()),
+                            value: raw.value.map(|value| text(value).into_owned()),
                         });
                     }
                 }
@@ -67,10 +75,12 @@ impl<'de> Deserialize<'de> for Accumulables {
 }
 
 /// The value as Jackson's `asText` gives it. Spark writes user values as strings.
-fn text(value: &RawValue) -> String {
+fn text(value: &RawValue) -> Cow<'_, str> {
     match value.get().as_bytes().first() {
-        Some(b'"') => serde_json::from_str(value.get()).unwrap_or_default(),
-        Some(b'[' | b'{') => String::new(),
-        _ => value.get().to_owned(),
+        Some(b'"') => {
+            serde_json::from_str(value.get()).map_or(Cow::Borrowed(""), |text: Text| text.0)
+        }
+        Some(b'[' | b'{') => Cow::Borrowed(""),
+        _ => Cow::Borrowed(value.get()),
     }
 }
```

`crates/replay/src/events.rs`:

```diff
--- a/crates/replay/src/events.rs
+++ b/crates/replay/src/events.rs
@@ -40,6 +40,11 @@ pub enum Event {
     StageCompleted(StageCompleted),
     TaskStart(Box<TaskStart>),
     TaskEnd(Box<TaskEnd>),
+    SqlStart(Box<SqlStart>),
+    SqlPlanUpdate(Box<SqlPlanUpdate>),
+    SqlMetrics(SqlMetrics),
+    SqlEnd(SqlEnd),
+    DriverUpdates(DriverUpdates),
 }
 
 #[derive(Debug, Deserialize)]
@@ -277,16 +282,30 @@ pub struct ProcessInfo {
     pub log_url_info: Text,
 }
 
-/// The task updates are not read. They are empty in logs, except those of a driver that runs tasks
-/// itself, where they could only add zeros to tasks still running at the end of the log.
 #[derive(Debug, Deserialize)]
 pub struct MetricsUpdate {
     #[serde(rename = "Executor ID")]
     pub executor: String,
+    /// Empty in logs, except for a driver that runs tasks itself. Only SQL queries use it: for the
+    /// tasks themselves it could only add zeros to those still running at the end of the log.
+    #[serde(rename = "Metrics Updated", default, deserialize_with = "or_default")]
+    pub tasks: Vec<TaskUpdate>,
     #[serde(rename = "Executor Metrics Updated")]
     pub updates: Option<Vec<StagePeaks>>,
 }
 
+#[derive(Debug, Deserialize)]
+pub struct TaskUpdate {
+    #[serde(rename = "Task ID")]
+    pub task: i64,
+    #[serde(rename = "Stage ID")]
+    pub stage: i32,
+    #[serde(rename = "Stage Attempt ID")]
+    pub attempt: i32,
+    #[serde(rename = "Accumulator Updates", default)]
+    pub accumulables: Accumulables,
+}
+
 #[derive(Debug, Deserialize)]
 pub struct StagePeaks {
     #[serde(rename = "Stage ID")]
@@ -514,6 +533,112 @@ impl TaskInfo {
     }
 }
 
+#[derive(Debug, Default, Deserialize)]
+#[serde(default)]
+pub struct SqlStart {
+    #[serde(rename = "executionId", deserialize_with = "or_default")]
+    pub id: i64,
+    #[serde(rename = "rootExecutionId")]
+    pub root: Option<i64>,
+    #[serde(rename = "queryId")]
+    pub query: Option<String>,
+    pub description: Option<String>,
+    pub details: Option<String>,
+    #[serde(rename = "physicalPlanDescription")]
+    pub plan_description: Option<String>,
+    #[serde(rename = "sparkPlanInfo", deserialize_with = "or_default")]
+    pub plan: PlanInfo,
+    #[serde(deserialize_with = "or_default")]
+    pub time: i64,
+    #[serde(rename = "modifiedConfigs", deserialize_with = "or_default")]
+    pub configs: Text,
+}
+
+#[derive(Debug, Default, Deserialize)]
+#[serde(default, rename_all = "camelCase")]
+pub struct PlanInfo {
+    #[serde(rename = "nodeName")]
+    pub name: Option<String>,
+    #[serde(rename = "simpleString")]
+    pub text: Option<String>,
+    #[serde(deserialize_with = "or_default")]
+    pub children: Vec<PlanInfo>,
+    #[serde(deserialize_with = "or_default")]
+    pub metrics: Vec<MetricInfo>,
+}
+
+#[derive(Debug, Default, Deserialize)]
+#[serde(default)]
+pub struct MetricInfo {
+    #[serde(deserialize_with = "or_default")]
+    pub name: String,
+    #[serde(rename = "accumulatorId", deserialize_with = "or_default")]
+    pub id: i64,
+    #[serde(rename = "metricType", deserialize_with = "or_default")]
+    pub kind: String,
+}
+
+#[derive(Debug, Default, Deserialize)]
+#[serde(default)]
+pub struct SqlPlanUpdate {
+    #[serde(rename = "executionId", deserialize_with = "or_default")]
+    pub id: i64,
+    #[serde(rename = "physicalPlanDescription")]
+    pub plan_description: Option<String>,
+    #[serde(rename = "sparkPlanInfo", deserialize_with = "or_default")]
+    pub plan: PlanInfo,
+}
+
+#[derive(Debug, Default, Deserialize)]
+#[serde(default)]
+pub struct SqlMetrics {
+    #[serde(rename = "executionId", deserialize_with = "or_default")]
+    pub id: i64,
+    #[serde(rename = "sqlPlanMetrics", deserialize_with = "or_default")]
+    pub metrics: Vec<MetricInfo>,
+}
+
+#[derive(Debug, Default, Deserialize)]
+#[serde(default)]
+pub struct SqlEnd {
+    #[serde(rename = "executionId", deserialize_with = "or_default")]
+    pub id: i64,
+    #[serde(deserialize_with = "or_default")]
+    pub time: i64,
+    #[serde(rename = "errorMessage")]
+    pub error: Option<String>,
+}
+
+#[derive(Debug, Default, Deserialize)]
+#[serde(default)]
+pub struct DriverUpdates {
+    #[serde(rename = "executionId", deserialize_with = "or_default")]
+    pub id: i64,
+    /// Accumulator ID and value.
+    #[serde(rename = "accumUpdates", deserialize_with = "or_default")]
+    pub updates: Vec<(i64, i64)>,
+}
+
+/// Reads an event that has a plan. A plan can have more levels than the parser allows by default.
+fn deep<'a, T: Deserialize<'a>>(line: &'a str) -> Result<T> {
+    let mut json = serde_json::Deserializer::from_str(line);
+    json.disable_recursion_limit();
+    let event = T::deserialize(serde_stacker::Deserializer::new(&mut json))?;
+    json.end()?;
+    Ok(event)
+}
+
+fn parse_sql(name: &str, line: &str) -> Result<Option<Event>> {
+    Ok(Some(match name {
+        "SQLExecutionStart" => Event::SqlStart(deep(line)?),
+        "SQLAdaptiveExecutionUpdate" => Event::SqlPlanUpdate(deep(line)?),
+        "SQLAdaptiveSQLMetricUpdates" => Event::SqlMetrics(serde_json::from_str(line)?),
+        "SQLExecutionEnd" => Event::SqlEnd(serde_json::from_str(line)?),
+        "DriverAccumUpdates" => Event::DriverUpdates(serde_json::from_str(line)?),
+        _ => return Ok(None),
+    }))
+}
+
 #[derive(Deserialize)]
 struct Name {
     #[serde(rename = "Event")]
@@ -527,6 +652,13 @@ pub fn parse(line: &str) -> Result<Option<Event>> {
         Some(rest) => Cow::Borrowed(rest.split('"').next().unwrap_or_default()),
         None => Cow::Owned(serde_json::from_str::<Name>(line)?.event),
     };
+    if let Some(name) = name.strip_prefix("org.apache.spark.sql.") {
+        return if let Some(name) = name.strip_prefix("execution.ui.SparkListener") {
+            parse_sql(name, line)
+        } else {
+            Ok(None)
+        };
+    }
     // Newer events have the full class name.
     let name = name.strip_prefix("org.apache.spark.scheduler.").unwrap_or(&name);
     let Some(name) = name.strip_prefix("SparkListener") else { return Ok(None) };
```

`crates/replay/src/scala_order.rs`:

```diff
--- a/crates/replay/src/scala_order.rs
+++ b/crates/replay/src/scala_order.rs
@@ -1,6 +1,8 @@
 //! The order in which Scala's `mutable.HashMap` lists its entries. Spark's API returns some lists
 //! in this order, so ours must too. Follows Scala 2.13, where a map never shrinks.
 
+use std::collections::HashSet;
+
 /// Tracks how large the table of one map has grown.
 #[derive(Debug, Clone, Copy)]
 pub struct Table {
@@ -47,3 +49,37 @@ pub fn hash_long(value: i64) -> i32 {
 pub fn hash_str(value: &str) -> i32 {
     value.encode_utf16().fold(0, |hash, unit| hash.wrapping_mul(31).wrapping_add(unit as i32))
 }
+
+/// The order of an immutable `Set[Int]`, or of the keys of a `Map[Int, _]`, to which `values` were
+/// added in turn: up to four stay as added, and more become a tree with 32 branches per level.
+pub fn small_set_order(values: &[i32]) -> Vec<i32> {
+    let mut seen = HashSet::new();
+    let mut values: Vec<i32> = values.iter().copied().filter(|value| seen.insert(*value)).collect();
+    if values.len() > 4 {
+        // Any order will do, as long as values with the same branch are next to each other.
+        values.sort_unstable_by_key(|value| hash_int(*value).reverse_bits());
+        let mut ordered = Vec::with_capacity(values.len());
+        add_branch(&values, 0, &mut ordered);
+        return ordered;
+    }
+    values
+}
+
+/// `Hashing.improve` in Scala.
+fn hash_int(value: i32) -> u32 {
+    let hash = (value as u32).wrapping_add(!((value as u32) << 9));
+    let hash = hash ^ (hash >> 14);
+    let hash = hash.wrapping_add(hash << 4);
+    hash ^ (hash >> 10)
+}
+
+/// The values that have a branch of their own come before those that share one.
+fn add_branch(values: &[i32], level: u32, ordered: &mut Vec<i32>) {
+    let branch = |value: &i32| (hash_int(*value) >> (5 * level)) & 31;
+    let mut branches: Vec<_> = values.chunk_by(|a, b| branch(a) == branch(b)).collect();
+    branches.sort_by_key(|values| branch(&values[0]));
+    ordered.extend(branches.iter().filter(|values| values.len() == 1).map(|values| values[0]));
+    for shared in branches.iter().filter(|values| values.len() > 1) {
+        add_branch(shared, level + 1, ordered);
+    }
+}
```

- [ ] **Step 6: Build the plan's graph, and follow the queries**

`crates/replay/src/state/plan.rs` (new):

```rust
//! The graph of a SQL plan, after `SparkPlanGraph` in Spark.
use crate::events::PlanInfo;
use shs_format::proto::{GraphEdge, PlanMetric, PlanNode, SqlDetail};
use std::collections::HashMap;

#[derive(Default)]
pub struct Graph {
    /// Children of a cluster are in the cluster.
    pub nodes: Vec<PlanNode>,
    pub edges: Vec<GraphEdge>,
}

impl Graph {
    /// `None` for a plan that Spark can't draw, because a node lacks the child it must have.
    pub fn new(plan: &PlanInfo) -> Option<Self> {
        let mut builder = Builder::default();
        builder.add(plan, None, None)?;
        Some(builder.graph)
    }

    /// The one saved with a query.
    pub fn of(detail: &SqlDetail) -> Option<Self> {
        let (nodes, edges) = (detail.nodes.clone(), detail.edges.clone());
        detail.has_graph.then_some(Self { nodes, edges })
    }

    /// Every node, with a cluster after its children.
    pub fn all_nodes(&self) -> impl Iterator<Item = &PlanNode> {
        self.nodes.iter().flat_map(|node| node.children.iter().chain([node]))
    }
}

#[derive(Default)]
struct Builder<'a> {
    graph: Graph,
    next_id: i64,
    /// The nodes that a later part of the plan can use again, by their plan. Plans that look the
    /// same are the same.
    reusable: HashMap<Same<'a>, i64>,
}

/// Compares plans as Spark does: by name, text and children.
struct Same<'a>(&'a PlanInfo);

impl PartialEq for Same<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.0.name == other.0.name
            && self.0.text == other.0.text
            && self.0.children.len() == other.0.children.len()
            && self.0.children.iter().zip(&other.0.children).all(|(a, b)| Same(a) == Same(b))
    }
}

impl Eq for Same<'_> {}

impl std::hash::Hash for Same<'_> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.text.hash(state);
    }
}

impl<'a> Builder<'a> {
    /// `parent` is a node ID, and `cluster` a position in the graph's nodes.
    fn add(
        &mut self,
        plan: &'a PlanInfo,
        parent: Option<i64>,
        cluster: Option<usize>,
    ) -> Option<()> {
        let name = plan.name.as_deref()?;
        let child = plan.children.first();
        let known = |plan| self.reusable.get(&Same(plan)).copied();
        match name {
            _ if name.starts_with("WholeStageCodegen") => {
                let node = self.node(plan);
                self.graph.nodes.push(PlanNode { is_cluster: true, ..node });
                self.add(child?, parent, Some(self.graph.nodes.len() - 1))
            }
            "InputAdapter" | "TableCacheQueryStage" | "ResultQueryStage" => {
                self.add(child?, parent, None)
            }
            "BroadcastQueryStage" | "ShuffleQueryStage" => match known(child?) {
                Some(node) => self.edge(node, parent?),
                None => self.add(child?, parent, None),
            },
            "Subquery" if cluster.is_some() => self.add(plan, parent, None),
            "Subquery" if known(plan).is_some() => {
                let edge = GraphEdge { from_id: known(plan)?, to_id: parent? };
                if !self.graph.edges.contains(&edge) {
                    self.graph.edges.push(edge);
                }
                Some(())
            }
            "ReusedSubquery" => self.add(child?, parent, cluster),
            "ReusedExchange" if known(child?).is_some() => self.edge(known(child?)?, parent?),
            _ => {
                let node = self.node(plan);
                let id = node.id;
                match cluster {
                    Some(cluster) => self.graph.nodes[cluster].children.push(node),
                    None => self.graph.nodes.push(node),
                }
                if name.contains("Exchange") || name == "Subquery" {
                    self.reusable.insert(Same(plan), id);
                }
                if let Some(parent) = parent {
                    self.edge(id, parent);
                }
                plan.children.iter().try_for_each(|child| self.add(child, Some(id), cluster))
            }
        }
    }

    fn edge(&mut self, from_id: i64, to_id: i64) -> Option<()> {
        self.graph.edges.push(GraphEdge { from_id, to_id });
        Some(())
    }

    fn node(&mut self, plan: &PlanInfo) -> PlanNode {
        let id = self.next_id;
        self.next_id += 1;
        let metrics = plan.metrics.iter().map(|metric| PlanMetric {
            name: metric.name.clone(),
            accumulator_id: metric.id,
            metric_type: metric.kind.clone(),
        });
        PlanNode {
            id,
            name: plan.name.clone().unwrap_or_default(),
            desc: plan.text.clone(),
            metrics: metrics.collect(),
            is_cluster: false,
            children: Vec::new(),
        }
    }
}
```

`crates/replay/src/state/sql.rs` (new):

```rust
//! SQL queries, after `SQLAppStatusListener` in Spark. A query's metrics come from accumulators,
//! which are matched with the query's plan by their ID.
use super::kept::Kept;
use super::plan::Graph;
use crate::events::*;
use crate::scala_order::small_set_order;
use anyhow::Result;
use shs_format::container::{BlockKind, Writer, pack, unpack};
use shs_format::proto::{SqlDetail, SqlExecution, SqlExecutions, SqlJob};
use shs_format::text;
use std::collections::{BTreeMap, HashMap, HashSet};

const RUNNING: &str = "RUNNING";
const SUCCEEDED: &str = "SUCCEEDED";
const FAILED: &str = "FAILED";

#[derive(Default)]
pub struct Sql {
    /// Queries that have not ended, or still have jobs running.
    live: BTreeMap<i64, Execution>,
    /// By stage ID, for stages of live queries whose plan has metrics.
    stages: HashMap<i32, StageMetrics>,
    ended: BTreeMap<i64, SqlExecution>,
    kept: Kept<i64>,
    limit: usize,
}

#[derive(Default)]
struct Execution {
    data: SqlExecution,
    detail: SqlDetail,
    /// The plan as it is now. Before the query's first event, there is none.
    graph: Option<Graph>,
    /// The type of each metric in the plan, by accumulator ID.
    types: BTreeMap<i64, String>,
    driver_updates: Vec<(i64, i64)>,
    has_metrics: bool,
    saved: bool,
    /// Ended jobs, plus one when the query itself ended.
    ends: usize,
}

impl Execution {
    fn new(id: i64) -> Self {
        // Spark's values for a query whose start it did not see.
        let data = SqlExecution { id, submission_time: -1, ..Default::default() };
        Self { data, ..Default::default() }
    }

    fn set_plan(&mut self, plan: &PlanInfo) -> bool {
        let Some(graph) = Graph::new(plan) else { return false };
        for metric in graph.all_nodes().flat_map(|node| &node.metrics) {
            self.types.insert(metric.accumulator_id, metric.metric_type.clone());
        }
        self.graph = Some(graph);
        true
    }

    fn is_over(&self) -> bool {
        self.ends > self.data.jobs.len()
    }
}

/// What the tasks of one stage attempt reported.
struct StageMetrics {
    attempt: i32,
    tasks: usize,
    execution: i64,
    /// Task index by task ID.
    indexes: HashMap<i64, usize>,
    done: HashSet<usize>,
    /// One value per task for each accumulator. Tasks without a value count as 0.
    values: HashMap<i64, Vec<i64>>,
    /// The highest value of each accumulator, and the task that had it.
    highest: HashMap<i64, (i64, i64)>,
}

impl StageMetrics {
    fn new(attempt: i32, tasks: usize, execution: i64) -> Self {
        Self {
            attempt,
            tasks,
            execution,
            indexes: HashMap::new(),
            done: HashSet::new(),
            values: HashMap::new(),
            highest: HashMap::new(),
        }
    }

    /// Stops at the first value that is not a number, as Spark does.
    fn update(
        &mut self,
        task: i64,
        index: usize,
        ended_well: bool,
        updates: &[(i64, Option<i64>)],
        types: &BTreeMap<i64, String>,
    ) -> Option<()> {
        if self.done.contains(&index) {
            return Some(());
        }
        for (id, value) in updates {
            let Some(kind) = types.get(id) else { continue };
            let value = (*value)?;
            let values = self.values.entry(*id).or_insert_with(|| vec![0; self.tasks]);
            *values.get_mut(index)? = value;
            if kind != "sum" {
                let highest = self.highest.entry(*id).or_insert((value, task));
                if value > highest.0 {
                    *highest = (value, task);
                }
            }
        }
        if ended_well {
            self.done.insert(index);
        }
        Some(())
    }
}

impl Sql {
    pub fn new(limit: usize) -> Self {
        Self { limit, ..Default::default() }
    }

    /// Finds or starts a query. An event that comes after the query ended starts it over, and then
    /// only its plan is still there.
    fn execution(&mut self, id: i64, writer: &mut Writer) -> Result<&mut Execution> {
        if !self.live.contains_key(&id) {
            let mut execution = Execution::new(id);
            if self.kept.contains(&id) {
                execution.graph = Graph::of(&read_detail(id, writer)?);
            }
            self.live.insert(id, execution);
        }
        Ok(self.live.entry(id).or_default())
    }

    pub fn started(&mut self, e: SqlStart, writer: &mut Writer) -> Result<()> {
        let mut plan = Execution::new(e.id);
        if !plan.set_plan(&e.plan) {
            return Ok(()); // Spark's listener fails here, before it notes anything
        }
        let execution = self.execution(e.id, writer)?;
        execution.graph = plan.graph;
        execution.types.append(&mut plan.types);
        execution.data.root_execution_id = e.root.unwrap_or(e.id);
        execution.data.query_id = e.query;
        execution.data.description = e.description;
        execution.data.submission_time = e.time;
        execution.detail.details = e.details;
        execution.detail.physical_plan_description = e.plan_description;
        execution.detail.modified_configs = e.configs;
        Ok(())
    }

    pub fn plan_changed(&mut self, e: SqlPlanUpdate, writer: &mut Writer) -> Result<()> {
        let mut plan = Execution::new(e.id);
        if plan.set_plan(&e.plan) {
            let execution = self.execution(e.id, writer)?;
            execution.graph = plan.graph;
            execution.types.append(&mut plan.types);
            execution.detail.physical_plan_description = e.plan_description;
        }
        Ok(())
    }

    pub fn metrics_added(&mut self, e: SqlMetrics, writer: &mut Writer) -> Result<()> {
        let execution = self.execution(e.id, writer)?;
        execution.types.extend(e.metrics.into_iter().map(|metric| (metric.id, metric.kind)));
        Ok(())
    }

    pub fn driver_updates(&mut self, e: DriverUpdates) {
        if let Some(execution) = self.live.get_mut(&e.id) {
            execution.driver_updates.extend(e.updates);
        }
    }

    pub fn ended(&mut self, e: SqlEnd, writer: &mut Writer) -> Result<()> {
        let Some(execution) = self.live.get_mut(&e.id) else { return Ok(()) };
        execution.data.completion_time = Some(e.time);
        execution.data.error_message = e.error;
        self.remove_if_over(e.id, writer)?;
        self.set_metrics(e.id);
        self.forget_stages(Some(e.id));
        if let Some(execution) = self.live.get_mut(&e.id) {
            execution.ends += 1;
        }
        self.save(e.id);
        self.remove_if_over(e.id, writer)
    }

    pub fn job_started(&mut self, e: &JobStart, writer: &mut Writer) -> Result<()> {
        let id = e.properties.as_ref().and_then(|properties| properties.sql_execution.as_ref());
        let Some(id) = id.and_then(|id| id.parse().ok()) else { return Ok(()) };
        if !self.live.contains_key(&id) && self.kept.contains(&id) {
            self.reopen(id, writer)?;
        }
        let execution = self.execution(id, writer)?;
        if !execution.types.is_empty() {
            for stage in e.stages.iter().flatten() {
                let metrics = StageMetrics::new(0, stage.tasks.max(0) as usize, id);
                self.stages.insert(stage.id, metrics);
            }
        }
        let execution = self.execution(id, writer)?;
        set_job(&mut execution.data.jobs, e.id, RUNNING);
        let mut new = small_set_order(&e.stage_ids);
        new.retain(|stage| !execution.data.stages.contains(stage));
        execution.data.stages.append(&mut new);
        execution.data.stages = small_set_order(&execution.data.stages);
        self.save(id);
        self.remove_if_over(id, writer)
    }

    /// A job can start after its query ended. Spark then reads back what it saved, but not all.
    fn reopen(&mut self, id: i64, writer: &mut Writer) -> Result<()> {
        let Some(data) = self.ended.get(&id).cloned() else { return Ok(()) };
        let detail = read_detail(id, writer)?;
        // Its metrics were added up already, so their types are not needed again.
        let execution = Execution {
            graph: Graph::of(&detail),
            has_metrics: detail.has_metrics,
            ends: data.jobs.len() + 1,
            data: SqlExecution { error_message: None, ..data },
            detail,
            ..Default::default()
        };
        self.live.insert(id, execution);
        Ok(())
    }

    pub fn job_ended(&mut self, e: &JobEnd, writer: &mut Writer) -> Result<()> {
        let status = if e.result.result == "JobSucceeded" { SUCCEEDED } else { FAILED };
        let mut changed = Vec::new();
        for (id, execution) in &mut self.live {
            if execution.data.jobs.iter().any(|job| job.id == e.id) {
                set_job(&mut execution.data.jobs, e.id, status);
                execution.ends += 1;
                changed.push(*id);
            }
        }
        changed.into_iter().try_for_each(|id| self.remove_if_over(id, writer))
    }

    pub fn stage_submitted(&mut self, stage: &StageInfo) {
        if let Some(metrics) = self.stages.get_mut(&stage.id)
            && metrics.attempt != stage.attempt
        {
            *metrics = StageMetrics::new(stage.attempt, metrics.tasks, metrics.execution);
        }
    }

    pub fn task_started(&mut self, e: &TaskStart) {
        if let Some(stage) = self.stages.get_mut(&e.stage).filter(|s| s.attempt == e.attempt) {
            stage.indexes.insert(e.info.id, e.info.index as usize);
        }
    }

    pub fn task_ended(&mut self, e: &TaskEnd) {
        let (info, updates) = (&e.info, &e.info.accumulables.updates);
        let ended_well = info.status() == "SUCCESS";
        self.update(e.stage, e.attempt, info.id, Some(info.index as usize), ended_well, updates);
    }

    /// Values of a task that is still running. Only a driver that runs tasks itself logs them.
    pub fn task_updated(&mut self, e: &TaskUpdate) {
        self.update(e.stage, e.attempt, e.task, None, false, &e.accumulables.updates);
    }

    fn update(
        &mut self,
        stage: i32,
        attempt: i32,
        task: i64,
        index: Option<usize>,
        ended_well: bool,
        updates: &[(i64, Option<i64>)],
    ) {
        let Some(stage) = self.stages.get_mut(&stage).filter(|s| s.attempt == attempt) else {
            return;
        };
        if let Some(index) = index {
            stage.indexes.insert(task, index);
        }
        if let (Some(index), Some(execution)) =
            (stage.indexes.get(&task).copied(), self.live.get(&stage.execution))
        {
            stage.update(task, index, ended_well, updates, &execution.types);
        }
    }

    /// Adds up the metrics of a query, unless that was done before.
    fn set_metrics(&mut self, id: i64) {
        let Some(execution) = self.live.get_mut(&id).filter(|e| !e.has_metrics) else { return };
        let mut values: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
        // The highest value of each metric, then its stage, attempt and task.
        let mut highest: HashMap<i64, [i64; 4]> = HashMap::new();
        for stage_id in &execution.data.stages {
            let Some(stage) = self.stages.get(stage_id) else { continue };
            for (metric, tasks) in &stage.values {
                values.entry(*metric).or_default().extend(tasks);
            }
            for (metric, (value, task)) in &stage.highest {
                let new = [*value, i64::from(*stage_id), i64::from(stage.attempt), *task];
                let old = highest.entry(*metric).or_insert(new);
                if *value > old[0] {
                    *old = new;
                }
            }
        }
        for (metric, value) in &execution.driver_updates {
            if !execution.types.contains_key(metric) {
                continue;
            }
            if let Some(values) = values.get_mut(metric) {
                // The text then names the driver, not a task.
                if highest.get(metric).is_some_and(|highest| *value > highest[0]) {
                    highest.remove(metric);
                }
                values.push(*value);
            } else {
                values.insert(*metric, vec![*value]);
            }
        }
        let values = values.into_iter().filter_map(|(metric, values)| {
            let kind = execution.types.get(&metric)?;
            Some((metric, metric_text(kind, values, highest.get(&metric))))
        });
        execution.detail.metric_values = values.collect();
        execution.has_metrics = true;
    }

    /// Spark saves the query with its current state.
    fn save(&mut self, id: i64) {
        let Some(execution) = self.live.get_mut(&id) else { return };
        let first = !std::mem::replace(&mut execution.saved, true);
        self.kept.save(&id, execution.data.completion_time.filter(|time| *time >= 0));
        if first {
            let count = self.kept.len().saturating_sub(self.limit);
            for dropped in self.kept.drop_oldest(count) {
                // Spark drops the plan too, and only a new event brings it back.
                if let Some(execution) = self.live.get_mut(&dropped) {
                    execution.graph = None;
                }
            }
        }
    }

    fn remove_if_over(&mut self, id: i64, writer: &mut Writer) -> Result<()> {
        if self.live.get(&id).is_none_or(|execution| !execution.is_over()) {
            return Ok(());
        }
        self.save(id);
        self.forget_stages(Some(id));
        self.write(id, writer)
    }

    /// Drops the metrics of stages that no live query has, apart from the query `except`.
    fn forget_stages(&mut self, except: Option<i64>) {
        if self.stages.is_empty() {
            return;
        }
        let live = self.live.iter().filter(|(id, _)| Some(**id) != except);
        let active: HashSet<_> = live.flat_map(|(_, execution)| &execution.data.stages).collect();
        self.stages.retain(|id, _| active.contains(id));
    }

    fn write(&mut self, id: i64, writer: &mut Writer) -> Result<()> {
        let Some(execution) = self.live.remove(&id) else { return Ok(()) };
        let mut detail = SqlDetail {
            has_metrics: execution.has_metrics,
            has_graph: execution.graph.is_some(),
            ..execution.detail
        };
        let Graph { nodes, edges } = execution.graph.unwrap_or_default();
        (detail.nodes, detail.edges) = (nodes, edges);
        writer.replace(BlockKind::SqlDetail, id as u64, 0, &pack(&detail)?)?;
        self.ended.insert(id, execution.data);
        Ok(())
    }

    pub fn finish(mut self, writer: &mut Writer) -> Result<()> {
        for id in self.live.keys().copied().collect::<Vec<_>>() {
            self.set_metrics(id);
            let completed = self.live[&id].data.completion_time;
            self.kept.save(&id, completed);
            self.write(id, writer)?;
        }
        let kept = &self.kept;
        let executions = self.ended.into_values();
        let executions = executions.map(|e| SqlExecution { dropped: !kept.contains(&e.id), ..e });
        let executions = SqlExecutions { executions: executions.collect() };
        writer.add(BlockKind::SqlExecutions, 0, 0, &pack(&executions)?)
    }
}

fn read_detail(id: i64, writer: &mut Writer) -> Result<SqlDetail> {
    let detail = writer.read(BlockKind::SqlDetail, id as u64, 0)?;
    Ok(detail.map(|bytes| unpack(&bytes)).transpose()?.unwrap_or_default())
}

/// Changes a job's status or adds the job, and keeps the jobs in the order of Scala's map.
fn set_job(jobs: &mut Vec<SqlJob>, id: i32, status: &str) {
    if let Some(job) = jobs.iter_mut().find(|job| job.id == id) {
        job.status = status.into();
        return;
    }
    jobs.push(SqlJob { id, status: status.into() });
    let order = small_set_order(&jobs.iter().map(|job| job.id).collect::<Vec<_>>());
    let place: HashMap<i32, usize> = order.into_iter().zip(0..).collect();
    jobs.sort_by_key(|job| place[&job.id]);
}

/// `MetricUtils.stringValue` in Spark. `highest` is a value, its stage, attempt and task.
fn metric_text(kind: &str, mut values: Vec<i64>, highest: Option<&[i64; 4]>) -> String {
    const NAMES: &str = "(min, med, max (stageId: taskId))";
    let task = match highest {
        Some([_, stage, attempt, task]) => format!("(stage {stage}.{attempt}: task {task})"),
        None => "(driver)".into(),
    };
    let sum = |values: &[i64]| values.iter().fold(0_i64, |sum, value| sum.wrapping_add(*value));
    if kind.starts_with("v2Custom_") {
        return match kind {
            // The classes that Spark itself has.
            "v2Custom_org.apache.spark.sql.execution.datasources.v2.python.PythonCustomMetric" => {
                metric_text("size", values, highest)
            }
            _ => "N/A".into(),
        };
    }
    let average = kind == "average";
    let show: fn(i64) -> String = match kind {
        "sum" => return text::grouped(sum(&values)),
        "average" => tenths,
        "size" => text::bytes,
        "timing" => text::duration,
        "nsTiming" => |ns| text::duration(ns / 1_000_000),
        _ => |value| format!("[unknown] {}", text::grouped(value)),
    };
    values.retain(|value| *value > 0 || (*value == 0 && !average));
    if values.len() <= 1 {
        return show(values.first().copied().unwrap_or(0));
    }
    values.sort_unstable();
    let [min, med, max] = [0, values.len() / 2, values.len() - 1].map(|at| show(values[at]));
    match average {
        true => format!("{NAMES}:\n({min}, {med}, {max} {task})"),
        false => format!("total {NAMES}\n{} ({min}, {med}, {max} {task})", show(sum(&values))),
    }
}

/// A tenth of the value, without a `.0`. Spark keeps averages as ten times their value.
fn tenths(value: i64) -> String {
    let whole = text::grouped(value / 10);
    if value % 10 == 0 { whole } else { format!("{whole}.{}", value % 10) }
}
```

`crates/replay/src/state/mod.rs`:

```diff
--- a/crates/replay/src/state/mod.rs
+++ b/crates/replay/src/state/mod.rs
@@ -2,7 +2,9 @@
 //! it saves most things only when they end, and those still open once more at the end of the log.
 mod executors;
 mod kept;
+mod plan;
 mod rdd_graph;
+mod sql;
 mod stages;
 mod storage;
 mod tasks;
@@ -19,6 +21,7 @@ use shs_format::proto::{
     ProcessSummary, Rdds, ResourceProfileInfo, ResourceProfiles, RuntimeInfo, StageData,
     StageDetail, StageId, Stages, StreamBlock, TaskResourceRequest,
 };
+use sql::Sql;
 use stages::{ACTIVE, COMPLETE, Job, PENDING, RUNNING, SKIPPED, Stage};
 use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
 use std::time::{SystemTime, UNIX_EPOCH};
@@ -50,6 +53,7 @@ pub struct State {
     processes: BTreeMap<String, ProcessSummary>,
     rdds: BTreeMap<i32, Rdd>,
     tasks: Tasks,
+    sql: Sql,
     /// The stages in each scheduler pool.
     pools: BTreeMap<String, BTreeSet<i32>>,
     /// By block and executor.
@@ -88,6 +92,7 @@ impl State {
             processes: BTreeMap::new(),
             rdds: BTreeMap::new(),
             tasks: Tasks::default(),
+            sql: Sql::new(limits.sql_executions),
             pools: BTreeMap::new(),
             stream_blocks: BTreeMap::new(),
             graphs: HashMap::new(),
@@ -103,8 +108,14 @@ impl State {
 
     pub fn apply(&mut self, event: Event) -> Result<()> {
         match event {
-            Event::TaskStart(e) => self.task_start(*e),
-            Event::TaskEnd(e) => self.task_end(*e)?,
+            Event::TaskStart(e) => {
+                self.sql.task_started(&e);
+                self.task_start(*e);
+            }
+            Event::TaskEnd(e) => {
+                self.sql.task_ended(&e);
+                self.task_end(*e)?;
+            }
             Event::LogStart(e) => self.spark_version = e.version,
             Event::AppStart(e) => self.app_start(e)?,
             Event::AppEnd(e) => self.app_end(e),
@@ -123,6 +134,7 @@ impl State {
             }
             Event::ProcessAdded(e) => self.process_added(e),
             Event::MetricsUpdate(e) => {
+                e.tasks.iter().for_each(|task| self.sql.task_updated(task));
                 for update in e.updates.unwrap_or_default() {
                     let stage = (update.stage, update.attempt);
                     self.executor_metrics(stage, &e.executor, &update.metrics, false);
@@ -131,10 +143,26 @@ impl State {
             Event::StageMetrics(e) => {
                 self.executor_metrics((e.stage, e.attempt), &e.executor, &e.metrics, true);
             }
-            Event::JobStart(e) => self.job_start(e)?,
-            Event::JobEnd(e) => self.job_end(&e)?,
-            Event::StageSubmitted(e) => self.stage_submitted(e),
+            Event::JobStart(e) => {
+                self.sql.job_started(&e, &mut self.writer)?;
+                self.job_start(e)?;
+            }
+            Event::JobEnd(e) => {
+                self.sql.job_ended(&e, &mut self.writer)?;
+                self.job_end(&e)?;
+            }
+            Event::StageSubmitted(e) => {
+                self.sql.stage_submitted(&e.info);
+                self.stage_submitted(e);
+            }
             Event::StageCompleted(e) => self.stage_completed(e)?,
+            Event::SqlStart(e) => {
+                self.sql.started(*e, &mut self.writer)?;
+            }
+            Event::SqlPlanUpdate(e) => self.sql.plan_changed(*e, &mut self.writer)?,
+            Event::SqlMetrics(e) => self.sql.metrics_added(e, &mut self.writer)?,
+            Event::SqlEnd(e) => self.sql.ended(e, &mut self.writer)?,
+            Event::DriverUpdates(e) => self.sql.driver_updates(e),
         }
         Ok(())
     }
@@ -703,6 +731,7 @@ impl State {
         let profiles = ResourceProfiles { profiles: self.profiles.into_values().collect() };
 
         let mut writer = self.writer;
+        self.sql.finish(&mut writer)?;
         writer.add(BlockKind::App, 0, 0, &pack(&app)?)?;
         writer.add(BlockKind::Jobs, 0, 0, &pack(&Jobs { jobs })?)?;
         writer.add(BlockKind::Stages, 0, 0, &pack(&stages)?)?;
```

- [ ] **Step 7: Answer the requests**

`crates/api/src/sql.rs` (new):

```rust
//! SQL queries.
use crate::app::{OpenApp, no_such_app};
use crate::query::Query;
use crate::response::{Failure, Reply, json, not_found};
use anyhow::Result;
use serde::Serialize;
use shs_format::container::BlockKind;
use shs_format::json::date;
use shs_format::proto::{GraphEdge, PlanNode, SqlDetail, SqlExecution, SqlExecutions};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};

const RUNNING: &str = "RUNNING";
const COMPLETED: &str = "COMPLETED";
const FAILED: &str = "FAILED";

/// By stage ID.
type TaskTimes = HashMap<i32, i64>;

pub fn list(app: &OpenApp, query: &Query) -> Reply {
    let offset = query.number::<i32>("offset")?.unwrap_or(0).max(0) as usize;
    let length = query.number::<i32>("length")?.unwrap_or(-1);
    let executions = executions(app)?.into_iter();
    let executions: Vec<_> = match length > 0 {
        true => executions.skip(offset).take(length as usize).collect(),
        false => executions.collect(),
    };
    let times = task_times(app)?;
    let views = executions.into_iter().map(|e| View::new(app, e, &times, query));
    json(&views.collect::<Result<Vec<_>, _>>()?)
}

pub fn one(app: &OpenApp, id: &str, query: &Query) -> Reply {
    let id: i64 = id.parse().map_err(|_| not_found(""))?;
    let execution = executions(app)?.into_iter().find(|execution| execution.id == id);
    let unknown = || not_found(format!("unknown query execution id: {id}"));
    json(&View::new(app, execution.ok_or_else(unknown)?, &task_times(app)?, query)?)
}

/// By ID.
fn executions(app: &OpenApp) -> Result<Vec<SqlExecution>> {
    let all: Option<SqlExecutions> = app.reader.message(BlockKind::SqlExecutions, 0, 0)?;
    let mut executions = all.unwrap_or_default().executions;
    executions.retain(|execution| !execution.dropped);
    Ok(executions)
}

/// Of all attempts together.
fn task_times(app: &OpenApp) -> Result<TaskTimes> {
    let mut times = TaskTimes::new();
    for stage in app.stages()? {
        *times.entry(stage.stage_id).or_default() += stage.executor_run_time;
    }
    Ok(times)
}

fn task_time(execution: &SqlExecution, times: &TaskTimes) -> i64 {
    match execution.stages.is_empty() {
        true => -1,
        false => execution.stages.iter().filter_map(|stage| times.get(stage)).sum(),
    }
}

fn status(execution: &SqlExecution) -> &'static str {
    match &execution.error_message {
        Some(error) if error.is_empty() => COMPLETED,
        Some(_) => FAILED,
        None if execution.completion_time.is_none() => RUNNING,
        // Before Spark 3.4, the log did not say how the query ended.
        None if execution.jobs.iter().any(|job| job.status == FAILED) => FAILED,
        None => COMPLETED,
    }
}

fn duration(execution: &SqlExecution) -> i64 {
    execution.completion_time.unwrap_or_else(crate::now) - execution.submission_time
}

fn jobs(execution: &SqlExecution, status: &str) -> Vec<i32> {
    let jobs = execution.jobs.iter().filter(|job| job.status == status);
    jobs.map(|job| job.id).collect()
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct View {
    id: i64,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    plan_description: Option<String>,
    #[serde(serialize_with = "date")]
    submission_time: i64,
    duration: i64,
    running_job_ids: Vec<i32>,
    success_job_ids: Vec<i32>,
    failed_job_ids: Vec<i32>,
    nodes: Vec<Node>,
    edges: Vec<GraphEdge>,
    #[serde(skip_serializing_if = "Option::is_none")]
    query_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_message: Option<String>,
    root_execution_id: i64,
    modified_configs: BTreeMap<String, String>,
    total_task_time: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Node {
    node_id: i64,
    node_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    whole_stage_codegen_id: Option<i64>,
    metrics: Vec<Metric>,
    #[serde(skip_serializing_if = "Option::is_none")]
    desc: Option<String>,
}

#[derive(Serialize)]
struct Metric {
    name: String,
    value: String,
}

impl View {
    fn new(
        app: &OpenApp,
        execution: SqlExecution,
        times: &TaskTimes,
        query: &Query,
    ) -> Result<Self, Failure> {
        let detail = app.reader.message(BlockKind::SqlDetail, execution.id as u64, 0)?;
        let detail: SqlDetail = detail.unwrap_or_default();
        if !detail.has_graph {
            // Spark takes any missing entry for a missing application.
            return Err(no_such_app(&app.info.id, app.attempt()));
        }
        let (mut nodes, mut edges) = (Vec::new(), Vec::new());
        if query.flag("details", true) {
            nodes = plan_nodes(detail.nodes, &detail.metric_values);
            edges = detail.edges;
        }
        Ok(Self {
            id: execution.id,
            status: status(&execution),
            plan_description: match query.flag("planDescription", true) {
                true => detail.physical_plan_description,
                false => Some(String::new()),
            },
            submission_time: execution.submission_time,
            duration: duration(&execution),
            running_job_ids: jobs(&execution, RUNNING),
            success_job_ids: jobs(&execution, "SUCCEEDED"),
            failed_job_ids: jobs(&execution, FAILED),
            nodes,
            edges,
            root_execution_id: execution.root_execution_id,
            modified_configs: detail.modified_configs,
            total_task_time: task_time(&execution, times),
            description: execution.description,
            query_id: execution.query_id,
            error_message: execution.error_message,
        })
    }
}

/// The last node first.
fn plan_nodes(nodes: Vec<PlanNode>, values: &BTreeMap<i64, String>) -> Vec<Node> {
    let mut all = Vec::new();
    for mut node in nodes {
        let codegen = node.name.trim().strip_prefix("WholeStageCodegen (");
        let codegen = codegen.and_then(|rest| rest.strip_suffix(')')?.parse().ok());
        let children = std::mem::take(&mut node.children).into_iter();
        all.extend(children.map(|child| plan_node(child, codegen, values)));
        all.push(plan_node(node, None, values));
    }
    all.sort_by_key(|node| -node.node_id);
    all
}

fn plan_node(node: PlanNode, codegen: Option<i64>, values: &BTreeMap<i64, String>) -> Node {
    let metrics = node.metrics.iter().filter_map(|metric| {
        let value = values.get(&metric.accumulator_id)?;
        let value = value.strip_prefix('\n').unwrap_or(value).to_owned();
        Some(Metric { name: metric.name.trim().to_owned(), value })
    });
    Node {
        node_id: node.id,
        node_name: node.name.trim().to_owned(),
        whole_stage_codegen_id: codegen,
        metrics: metrics.collect(),
        desc: node.desc,
    }
}

// ---- The table on the SQL page ----

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Table<'a> {
    draw: i32,
    #[serde(rename = "aaData")]
    rows: Vec<Row<'a>>,
    records_total: usize,
    records_filtered: usize,
    summary: Summary,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Summary {
    total_queries: usize,
    average_duration: i64,
    running_queries: usize,
    failed_queries: usize,
    failure_rate: f64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Row<'a> {
    id: i64,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<&'a str>,
    #[serde(serialize_with = "date")]
    submission_time: i64,
    duration: i64,
    total_task_time: i64,
    job_ids: Vec<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    query_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_message: Option<&'a str>,
    root_execution_id: i64,
    /// Only when the table groups them.
    #[serde(skip_serializing_if = "Option::is_none")]
    sub_executions: Option<Vec<Row<'a>>>,
}

/// One page of the queries. By default, a query that another one started is listed with that one.
pub fn table(app: &OpenApp, query: &Query) -> Reply {
    let grouped =
        !query.first("groupSubExecution").is_some_and(|text| text.eq_ignore_ascii_case("false"));
    let all = executions(app)?;
    let times = task_times(app)?;
    let shown: Vec<_> = all.iter().filter(|execution| matches(execution, query)).collect();
    let count = shown.len();
    let (mut roots, others) = match grouped {
        true => split(shown),
        false => (shown, Vec::new()),
    };
    let records_total = if grouped { split(all.iter().collect()).0.len() } else { all.len() };
    let summary = summary(&roots);

    let column = query.first("order[0][column]");
    let column = column.and_then(|column| query.first(&format!("columns[{column}][name]")));
    let order: fn(&SqlExecution, &SqlExecution, &TaskTimes) -> Ordering = match column {
        Some("status") => |a, b, _| status(a).cmp(status(b)),
        Some("description") => |a, b, _| a.description.cmp(&b.description),
        Some("submissionTime") => |a, b, _| a.submission_time.cmp(&b.submission_time),
        Some("duration") => |a, b, _| duration(a).cmp(&duration(b)),
        Some("totalTaskTime") => |a, b, times| task_time(a, times).cmp(&task_time(b, times)),
        _ => |a, b, _| a.id.cmp(&b.id),
    };
    roots.sort_by(|a, b| order(a, b, &times));
    if query.first("order[0][dir]").is_none_or(|direction| direction != "asc") {
        roots.reverse();
    }
    let start = number(query, "start", 0)?.max(0) as usize;
    let length = number(query, "length", 20)?;
    let length = if length > 0 { length as usize } else { usize::MAX };
    let start = if length == usize::MAX { 0 } else { start };
    let rows = roots.iter().skip(start).take(length).map(|root| {
        let mut row = row(root, &times);
        let subs = others.iter().filter(|other| other.root_execution_id == root.id);
        row.sub_executions = grouped.then(|| subs.map(|sub| self::row(sub, &times)).collect());
        row
    });
    json(&Table {
        draw: number(query, "draw", 0)?,
        rows: rows.collect(),
        records_total,
        records_filtered: if grouped { roots.len() } else { count },
        summary,
    })
}

/// A setting of the table. Spark fails when it is not a number.
fn number(query: &Query, name: &str, default: i32) -> Result<i32, Failure> {
    let value = query.first(name).map(str::parse).transpose();
    Ok(value.map_err(|error| Failure(500, format!("{name}: {error}")))?.unwrap_or(default))
}

fn matches(execution: &SqlExecution, query: &Query) -> bool {
    let status = status(execution);
    query.given("status").is_none_or(|wanted| status.eq_ignore_ascii_case(wanted))
        && query.given("search[value]").is_none_or(|text| {
            let text = text.to_lowercase();
            let description = execution.description.as_deref().unwrap_or_default();
            description.to_lowercase().contains(&text)
                || status.to_lowercase().contains(&text)
                || execution.id.to_string().contains(&text)
        })
}

/// The queries that nothing else in the list started, and the others.
fn split(executions: Vec<&SqlExecution>) -> (Vec<&SqlExecution>, Vec<&SqlExecution>) {
    let ids: HashSet<i64> = executions.iter().map(|execution| execution.id).collect();
    let is_root =
        |e: &&SqlExecution| e.root_execution_id == e.id || !ids.contains(&e.root_execution_id);
    executions.into_iter().partition(is_root)
}

fn summary(executions: &[&SqlExecution]) -> Summary {
    let count = |wanted| executions.iter().filter(|e| status(e) == wanted).count();
    let (total, failed) = (executions.len(), count(FAILED));
    let time: i64 = executions.iter().map(|execution| duration(execution)).sum();
    Summary {
        total_queries: total,
        average_duration: if total > 0 { time / total as i64 } else { 0 },
        running_queries: count(RUNNING),
        failed_queries: failed,
        failure_rate: if total > 0 { failed as f64 / total as f64 } else { 0.0 },
    }
}

fn row<'a>(execution: &'a SqlExecution, times: &TaskTimes) -> Row<'a> {
    let mut job_ids = jobs(execution, "SUCCEEDED");
    job_ids.sort_unstable();
    Row {
        id: execution.id,
        status: status(execution),
        description: execution.description.as_deref(),
        submission_time: execution.submission_time,
        duration: duration(execution),
        total_task_time: task_time(execution, times),
        job_ids,
        query_id: execution.query_id.as_deref(),
        error_message: execution.error_message.as_deref(),
        root_execution_id: execution.root_execution_id,
        sub_executions: None,
    }
}
```

`crates/api/src/app.rs`:

```diff
--- a/crates/api/src/app.rs
+++ b/crates/api/src/app.rs
@@ -1,8 +1,8 @@
 //! One application's pages: everything under `/applications/<id>`, or `<id>/<attempt>`.
 use crate::query::Query;
 use crate::response::{Failure, Reply, bad_request, json, not_found, unavailable};
-use crate::stages;
 use crate::tasks::Logs;
+use crate::{sql, stages};
 use anyhow::{Context, Result};
 use regex::Regex;
 use serde::Serialize;
@@ -23,7 +23,7 @@ const DRIVER: &str = "driver";
 /// An open history file.
 pub struct OpenApp {
     pub info: App,
-    reader: Reader,
+    pub reader: Reader,
 }
 
 impl OpenApp {
@@ -93,6 +93,9 @@ pub fn handle(app: &OpenApp, page: &[&str], path: &str, query: &Query) -> Reply
         ["storage", "rdd"] => rdds(app),
         ["storage", "rdd", id] => rdd(app, number(id).map_err(|_| unknown())?),
         ["environment"] => environment(app),
+        ["sql"] => sql::list(app, query),
+        ["sql", "sqlTable"] => sql::table(app, query),
+        ["sql", id] => sql::one(app, id, query),
         ["holdstatus"] => Err(unavailable("Hold status not available through the history server.")),
         ["executors", id, "threads"] => threads(id),
         ["threads"] => threads(query.first("executorId").unwrap_or_default()),
```

`crates/api/src/lib.rs`:

```diff
--- a/crates/api/src/lib.rs
+++ b/crates/api/src/lib.rs
@@ -7,6 +7,7 @@ mod quantiles;
 mod query;
 mod response;
 pub mod server;
+mod sql;
 mod stages;
 mod tasks;
 
@@ -58,7 +59,7 @@ fn route(library: &Library, path: &str, query: &Query) -> Reply {
     }
 }
 
-const PAGES: [&str; 9] = [
+const PAGES: [&str; 10] = [
     "jobs",
     "stages",
     "executors",
@@ -68,6 +69,7 @@ const PAGES: [&str; 9] = [
     "environment",
     "holdstatus",
     "threads",
+    "sql",
 ];
 
 /// Milliseconds since 1970.
```

- [ ] **Step 8: Run the tests**

Run: `cargo test --workspace`
Expected: PASS, 65 tests

- [ ] **Step 9: Commit**

```bash
git add -A && git commit -m "feat: SQL queries, with their plans and metrics"
```

### Task 5: Structured Streaming

**Files:**
- Create: `crates/replay/src/state/streaming.rs`
- Modify: `crates/format/proto/history.proto`, `crates/format/src/container.rs`, `crates/replay/src/events.rs`, `crates/replay/src/state/mod.rs`
- Test: `crates/replay/tests/stored.rs`, `crates/api/tests/spark_results.rs`

**Interfaces:**
- Consumes: `Limits::streaming_queries`, `Kept`.
- Produces: `BlockKind::StreamingQueries = 13`, and `StreamingProgress = 14` by a query's `number` and a block number below its `report_blocks`; `Streaming::new(limit: usize)` with `started`, `progress`, `terminated` and `finish`; `events::{QueryStarted, QueryProgress, QueryTerminated}`.

A query can run for months, so its reports are written in blocks while the log is read. All of them are kept. A page shows only the last ones, as many as `App::limits` has for `spark.sql.streaming.ui.retainedProgressUpdates`.

- [ ] **Step 1: Write the failing test**

`crates/replay/tests/stored.rs`:

```diff
--- a/crates/replay/tests/stored.rs
+++ b/crates/replay/tests/stored.rs
@@ -3,7 +3,9 @@
 use serde::Serialize;
 use serde_json::{Map, Value, json, to_value};
 use shs_format::container::{BlockKind, Reader};
-use shs_format::proto::{App, RddGraph, Rdds, Stages};
+use shs_format::proto::{
+    App, RddGraph, Rdds, Stages, StreamingProgress, StreamingQueries, StreamingQuery,
+};
 use shs_replay::convert::convert;
 use shs_replay::limits::Limits;
 use shs_replay::log::EventLog;
@@ -20,6 +22,21 @@ fn rows(rows: Vec<impl Serialize>, ours: &[&str]) -> Vec<Value> {
     rows
 }
 
+/// The time and batch of each report of a query that Spark still has.
+fn reports(reader: &Reader, query: &StreamingQuery, limit: u64) -> Vec<Value> {
+    let mut reports = Vec::new();
+    for block in 0..query.report_blocks {
+        let (kind, number) = (BlockKind::StreamingProgress, u64::from(query.number));
+        let block: StreamingProgress = reader.message(kind, number, block.into()).unwrap().unwrap();
+        for report in block.reports {
+            let report: Value = serde_json::from_str(&report).unwrap();
+            reports.push(json!([report["timestamp"], report["batchId"]]));
+        }
+    }
+    assert_eq!(reports.len(), query.reports as usize);
+    reports.split_off(reports.len().saturating_sub(limit as usize))
+}
+
 /// The same shape as in the saved files.
 fn stored(reader: &Reader) -> Value {
     fn read<T: prost::Message + Default>(reader: &Reader, kind: BlockKind, key: u64) -> T {
@@ -35,12 +52,19 @@ fn stored(reader: &Reader) -> Value {
         }
     }
     let pools = stages.pools.into_iter().map(|pool| (pool.name, json!(pool.stage_ids)));
+    let queries: StreamingQueries = read(reader, BlockKind::StreamingQueries, 0);
+    let limit = app.limits["spark.sql.streaming.ui.retainedProgressUpdates"];
+    let kept = queries.queries.iter().filter(|query| !query.dropped && query.reports > 0);
+    let kept = kept.map(|query| (query.run_id.clone(), json!(reports(reader, query, limit))));
+    let kept: Map<_, _> = kept.collect();
     let rdds: Rdds = read(reader, BlockKind::Rdds, 0);
     json!({
         "succeededJobs": app.succeeded_jobs,
         "completedStages": app.completed_stages,
         "graphs": graphs,
         "pools": pools.collect::<Map<_, _>>(),
+        "streamingQueries": rows(queries.queries, &["number", "reportBlocks", "reports"]),
+        "streamingReports": kept,
         "streamBlocks": rows(rdds.stream_blocks, &[]),
     })
 }
```

`crates/api/tests/spark_results.rs`:

```diff
--- a/crates/api/tests/spark_results.rs
+++ b/crates/api/tests/spark_results.rs
@@ -124,8 +124,8 @@ fn check_saved(library: &Library, answers: &str, count: usize) {
     assert_all_match(results.collect(), count);
 }
 
-/// SQL queries, and logs in every compression. The answers are those of a Spark history server
-/// built from branch-4.4 at 972cdf7a.
+/// SQL queries, streaming, and logs in every compression. The answers are those of a Spark history
+/// server built from branch-4.4 at 972cdf7a.
 #[test]
 fn answers_match_a_spark_4_4_server() {
     let (_store, library) = open("live/logs");
```

- [ ] **Step 2: Run the test to make sure it fails**

Run: `cargo test -p shs-replay --test stored`
Expected: FAIL to compile, because `StreamingQueries` does not exist

- [ ] **Step 3: Store the queries and their reports**

`crates/format/proto/history.proto`:

```diff
--- a/crates/format/proto/history.proto
+++ b/crates/format/proto/history.proto
@@ -466,3 +466,29 @@ message RddNode {
   // Whether it gives the same rows each time: DETERMINATE, UNORDERED or INDETERMINATE.
   string output_level = 6;
 }
+
+// ---- Structured Streaming ----
+
+message StreamingQueries {
+  // By run ID.
+  repeated StreamingQuery queries = 1;
+}
+
+message StreamingQuery {
+  string run_id = 1;
+  string id = 2;
+  optional string name = 3;
+  int64 start_time = 4;
+  bool active = 5;
+  optional string exception = 6;
+  // The first key of the blocks with its reports, how many blocks there are, and how many reports.
+  uint32 number = 7;
+  uint32 report_blocks = 8;
+  uint32 reports = 9;
+  bool dropped = 10;
+}
+
+message StreamingProgress {
+  // JSON, as the log has it.
+  repeated string reports = 1;
+}
```

`crates/format/src/container.rs`:

```diff
--- a/crates/format/src/container.rs
+++ b/crates/format/src/container.rs
@@ -34,6 +34,9 @@ pub enum BlockKind {
     SqlDetail = 11,
     /// Key: stage ID.
     RddGraph = 12,
+    StreamingQueries = 13,
+    /// Keys: query number and block number.
+    StreamingProgress = 14,
 }
 
 /// Writes one `app.shs`. The file only appears under its real name after `finish`.
```

`crates/replay/src/events.rs`:

```diff
--- a/crates/replay/src/events.rs
+++ b/crates/replay/src/events.rs
@@ -4,6 +4,7 @@ use crate::metrics::{ExecutorMetrics, Metrics};
 use crate::reason::Reason;
 use anyhow::Result;
 use serde::{Deserialize, Deserializer};
+use serde_json::value::RawValue;
 use std::borrow::Cow;
 use std::collections::BTreeMap;
 
@@ -45,6 +46,9 @@ pub enum Event {
     SqlMetrics(SqlMetrics),
     SqlEnd(SqlEnd),
     DriverUpdates(DriverUpdates),
+    QueryStarted(QueryStarted),
+    QueryProgress(QueryProgress),
+    QueryTerminated(QueryTerminated),
 }
 
 #[derive(Debug, Deserialize)]
@@ -619,6 +623,53 @@ pub struct DriverUpdates {
     pub updates: Vec<(i64, i64)>,
 }
 
+#[derive(Debug, Deserialize)]
+#[serde(rename_all = "camelCase")]
+pub struct QueryStarted {
+    pub id: String,
+    pub run_id: String,
+    pub name: Option<String>,
+    pub timestamp: String,
+}
+
+/// A report about one batch of a streaming query.
+#[derive(Debug)]
+pub struct QueryProgress {
+    pub run_id: String,
+    /// JSON, as it is in the log.
+    pub report: String,
+}
+
+#[derive(Debug, Deserialize)]
+#[serde(rename_all = "camelCase")]
+pub struct QueryTerminated {
+    pub run_id: String,
+    pub exception: Option<String>,
+}
+
+fn parse_streaming(name: &str, line: &str) -> Result<Option<Event>> {
+    #[derive(Deserialize)]
+    struct Progress<'a> {
+        #[serde(borrow)]
+        progress: &'a RawValue,
+    }
+    #[derive(Deserialize)]
+    #[serde(rename_all = "camelCase")]
+    struct Run {
+        run_id: String,
+    }
+    Ok(Some(match name {
+        "QueryStartedEvent" => Event::QueryStarted(serde_json::from_str(line)?),
+        "QueryProgressEvent" => {
+            let report = serde_json::from_str::<Progress>(line)?.progress.get();
+            let Run { run_id } = serde_json::from_str(report)?;
+            Event::QueryProgress(QueryProgress { run_id, report: report.to_owned() })
+        }
+        "QueryTerminatedEvent" => Event::QueryTerminated(serde_json::from_str(line)?),
+        _ => return Ok(None),
+    }))
+}
+
 /// Reads an event that has a plan. A plan can have more levels than the parser allows by default.
 fn deep<'a, T: Deserialize<'a>>(line: &'a str) -> Result<T> {
     let mut json = serde_json::Deserializer::from_str(line);
@@ -655,6 +706,8 @@ pub fn parse(line: &str) -> Result<Option<Event>> {
     if let Some(name) = name.strip_prefix("org.apache.spark.sql.") {
         return if let Some(name) = name.strip_prefix("execution.ui.SparkListener") {
             parse_sql(name, line)
+        } else if let Some(name) = name.strip_prefix("streaming.StreamingQueryListener$") {
+            parse_streaming(name, line)
         } else {
             Ok(None)
         };
```

`crates/replay/src/state/streaming.rs` (new):

```rust
//! Structured Streaming, after `StreamingQueryStatusListener` in Spark.
use super::kept::Kept;
use crate::events::{QueryProgress, QueryStarted, QueryTerminated};
use anyhow::Result;
use shs_format::container::{BlockKind, Writer, pack};
use shs_format::json::days;
use shs_format::proto::{StreamingProgress, StreamingQueries, StreamingQuery};
use std::collections::BTreeMap;

/// Reports per block. The page shows the newest ones, so it needs few blocks.
const BLOCK: usize = 200;

#[derive(Default)]
pub struct Streaming {
    /// By run ID. Each has the reports that are not written yet.
    queries: BTreeMap<String, (StreamingQuery, Vec<String>)>,
    kept: Kept<String>,
    ended: i64,
    limit: usize,
}

impl Streaming {
    pub fn new(limit: usize) -> Self {
        Self { limit, ..Default::default() }
    }

    pub fn started(&mut self, e: QueryStarted) {
        let Some(start_time) = time(&e.timestamp) else { return };
        let query = StreamingQuery {
            run_id: e.run_id.clone(),
            id: e.id,
            name: e.name,
            start_time,
            active: true,
            number: self.queries.len() as u32,
            ..Default::default()
        };
        self.kept.save(&e.run_id, None);
        self.queries.entry(e.run_id).or_insert((query, Vec::new()));
    }

    pub fn progress(&mut self, e: QueryProgress, writer: &mut Writer) -> Result<()> {
        let Some((query, reports)) = self.queries.get_mut(&e.run_id) else { return Ok(()) };
        query.reports += 1;
        reports.push(e.report);
        if reports.len() == BLOCK { write(query, reports, writer) } else { Ok(()) }
    }

    pub fn terminated(&mut self, e: QueryTerminated) {
        let Some((query, _)) = self.queries.get_mut(&e.run_id) else { return };
        if !self.kept.contains(&e.run_id) {
            return;
        }
        query.active = false;
        query.exception = e.exception;
        self.ended += 1;
        // Spark takes the time of the replay as the end, so those that ended first go first.
        self.kept.save(&e.run_id, Some(self.ended));
        let ended = self.queries.values().filter(|(query, _)| !query.active && !query.dropped);
        for dropped in self.kept.drop_oldest(ended.count().saturating_sub(self.limit)) {
            if let Some((query, _)) = self.queries.get_mut(&dropped) {
                query.dropped = true;
            }
        }
    }

    pub fn finish(mut self, writer: &mut Writer) -> Result<()> {
        for (query, reports) in self.queries.values_mut() {
            write(query, reports, writer)?;
        }
        let queries = self.queries.into_values().map(|(query, _)| query).collect::<Vec<_>>();
        match queries.is_empty() {
            true => Ok(()),
            false => {
                writer.add(BlockKind::StreamingQueries, 0, 0, &pack(&StreamingQueries { queries })?)
            }
        }
    }
}

fn write(query: &mut StreamingQuery, reports: &mut Vec<String>, writer: &mut Writer) -> Result<()> {
    if reports.is_empty() {
        return Ok(());
    }
    let progress = StreamingProgress { reports: std::mem::take(reports) };
    let (number, block) = (query.number.into(), query.report_blocks.into());
    query.report_blocks += 1;
    writer.add(BlockKind::StreamingProgress, number, block, &pack(&progress)?)
}

/// Reads `2026-12-24T19:56:34.683Z`, the only form that Spark reads here.
fn time(text: &str) -> Option<i64> {
    let number = |from: usize, len: usize| text.get(from..from + len)?.parse::<i64>().ok();
    let day = days(number(0, 4)?, number(5, 2)?)? + number(8, 2)? - 1;
    let seconds = ((day * 24 + number(11, 2)?) * 60 + number(14, 2)?) * 60 + number(17, 2)?;
    Some(seconds * 1000 + number(20, 3)?)
}
```

`crates/replay/src/state/mod.rs`:

```diff
--- a/crates/replay/src/state/mod.rs
+++ b/crates/replay/src/state/mod.rs
@@ -7,6 +7,7 @@ mod rdd_graph;
 mod sql;
 mod stages;
 mod storage;
+mod streaming;
 mod tasks;
 
 use crate::events::*;
@@ -26,6 +27,7 @@ use stages::{ACTIVE, COMPLETE, Job, PENDING, RUNNING, SKIPPED, Stage};
 use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
 use std::time::{SystemTime, UNIX_EPOCH};
 use storage::Rdd;
+use streaming::Streaming;
 pub use tasks::TaskRow;
 use tasks::Tasks;
 
@@ -54,6 +56,7 @@ pub struct State {
     rdds: BTreeMap<i32, Rdd>,
     tasks: Tasks,
     sql: Sql,
+    streaming: Streaming,
     /// The stages in each scheduler pool.
     pools: BTreeMap<String, BTreeSet<i32>>,
     /// By block and executor.
@@ -93,6 +96,7 @@ impl State {
             rdds: BTreeMap::new(),
             tasks: Tasks::default(),
             sql: Sql::new(limits.sql_executions),
+            streaming: Streaming::new(limits.streaming_queries),
             pools: BTreeMap::new(),
             stream_blocks: BTreeMap::new(),
             graphs: HashMap::new(),
@@ -163,6 +167,9 @@ impl State {
             Event::SqlMetrics(e) => self.sql.metrics_added(e, &mut self.writer)?,
             Event::SqlEnd(e) => self.sql.ended(e, &mut self.writer)?,
             Event::DriverUpdates(e) => self.sql.driver_updates(e),
+            Event::QueryStarted(e) => self.streaming.started(e),
+            Event::QueryProgress(e) => self.streaming.progress(e, &mut self.writer)?,
+            Event::QueryTerminated(e) => self.streaming.terminated(e),
         }
         Ok(())
     }
@@ -732,6 +739,7 @@ impl State {
 
         let mut writer = self.writer;
         self.sql.finish(&mut writer)?;
+        self.streaming.finish(&mut writer)?;
         writer.add(BlockKind::App, 0, 0, &pack(&app)?)?;
         writer.add(BlockKind::Jobs, 0, 0, &pack(&Jobs { jobs })?)?;
         writer.add(BlockKind::Stages, 0, 0, &pack(&stages)?)?;
```

- [ ] **Step 4: Run the tests**

Run: `cargo test --workspace`
Expected: PASS, 65 tests

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(replay): store streaming queries and their reports"
```

### Task 6: Spark Connect and the Thrift server

**Files:**
- Create: `crates/replay/src/state/clients.rs`, `crates/api/src/connect.rs`
- Modify: `Cargo.toml`, `crates/api/Cargo.toml`, `crates/format/proto/history.proto`, `crates/format/src/container.rs`, `crates/replay/src/events.rs`, `crates/replay/src/state/mod.rs`, `crates/api/src/{app,lib}.rs`
- Test: `crates/replay/tests/stored.rs`, `crates/api/tests/spark_results.rs`

**Interfaces:**
- Consumes: `Limits::{connect_sessions, connect_operations, thrift_sessions, thrift_operations}`, `Kept`, `SqlStart`.
- Produces: `BlockKind::Clients = 15`, with key 0 for Connect and 1 for Thrift, each with `Clients { sessions, operations }`; `ServerState::new(server: Server, sessions: usize, operations: usize)` with `apply(step: ClientStep, event: ClientEvent)`, `job_started`, `query_started` and `finish`; `SqlStart::tags`; `/connect/sessions`, `/connect/sessions/<id>?userId=`, `/connect/operations` and `/connect/operations/detail?jobTag=`.

The two servers do the same things under other names, so they share their code. `ServerState` holds the few rules that differ.

- [ ] **Step 1: Write the failing tests**

`crates/replay/tests/stored.rs`:

```diff
--- a/crates/replay/tests/stored.rs
+++ b/crates/replay/tests/stored.rs
@@ -4,7 +4,7 @@ use serde::Serialize;
 use serde_json::{Map, Value, json, to_value};
 use shs_format::container::{BlockKind, Reader};
 use shs_format::proto::{
-    App, RddGraph, Rdds, Stages, StreamingProgress, StreamingQueries, StreamingQuery,
+    App, Clients, RddGraph, Rdds, Stages, StreamingProgress, StreamingQueries, StreamingQuery,
 };
 use shs_replay::convert::convert;
 use shs_replay::limits::Limits;
@@ -57,6 +57,7 @@ fn stored(reader: &Reader) -> Value {
     let kept = queries.queries.iter().filter(|query| !query.dropped && query.reports > 0);
     let kept = kept.map(|query| (query.run_id.clone(), json!(reports(reader, query, limit))));
     let kept: Map<_, _> = kept.collect();
+    let thrift: Clients = read(reader, BlockKind::Clients, 1);
     let rdds: Rdds = read(reader, BlockKind::Rdds, 0);
     json!({
         "succeededJobs": app.succeeded_jobs,
@@ -66,6 +67,8 @@ fn stored(reader: &Reader) -> Value {
         "streamingQueries": rows(queries.queries, &["number", "reportBlocks", "reports"]),
         "streamingReports": kept,
         "streamBlocks": rows(rdds.stream_blocks, &[]),
+        "thriftSessions": rows(thrift.sessions, &[]),
+        "thriftOperations": rows(thrift.operations, &["id", "queries", "tags"]),
     })
 }
 
```

`crates/api/tests/spark_results.rs`:

```diff
--- a/crates/api/tests/spark_results.rs
+++ b/crates/api/tests/spark_results.rs
@@ -115,8 +115,7 @@ fn answers_match_a_spark_server_for_more_rules() {
 
 fn check_saved(library: &Library, answers: &str, count: usize) {
     let answers = std::fs::read_to_string(tests(answers)).unwrap();
-    let later = |line: &&str| !line.contains("/taskTable") && !line.contains("/connect/");
-    let known = answers.lines().filter(later);
+    let known = answers.lines().filter(|line| !line.contains("/taskTable"));
     let results = known.map(|line| {
         let saved: Value = serde_json::from_str(line).unwrap();
         check(library, saved["request"].as_str().unwrap(), saved["answer"].clone())
@@ -124,12 +123,12 @@ fn check_saved(library: &Library, answers: &str, count: usize) {
     assert_all_match(results.collect(), count);
 }
 
-/// SQL queries, streaming, and logs in every compression. The answers are those of a Spark history
-/// server built from branch-4.4 at 972cdf7a.
+/// SQL queries, streaming, Spark Connect, and logs in every compression. The answers are those of
+/// a Spark history server built from branch-4.4 at 972cdf7a.
 #[test]
 fn answers_match_a_spark_4_4_server() {
     let (_store, library) = open("live/logs");
-    check_saved(&library, "live/answers.jsonl", 254);
+    check_saved(&library, "live/answers.jsonl", 277);
 }
 
 /// The same with limits so low that Spark drops rows of every kind.
@@ -137,7 +136,7 @@ fn answers_match_a_spark_4_4_server() {
 fn answers_match_a_spark_4_4_server_with_low_limits() {
     let limits = std::fs::read_to_string(tests("live/limits.conf")).unwrap();
     let (_store, library) = open_limited("live/logs", &Limits::from_properties(&limits).unwrap());
-    check_saved(&library, "live/answers-limited.jsonl", 174);
+    check_saved(&library, "live/answers-limited.jsonl", 190);
 }
 
 #[test]
@@ -218,6 +217,9 @@ fn bad_requests_to_the_tables_get_sparks_status() {
         ("sql/999999", String::new(), 404),
         ("sql", "length=x".into(), 404),
         ("sql/sqlTable", "length=x".into(), 500),
+        ("connect", String::new(), 404),
+        ("connect/sessions/x", String::new(), 400),
+        ("connect/operations/detail", "jobTag=x".into(), 404),
     ] {
         let response = shs_api::get(&library, &format!("{app}/{path}"), &query);
         assert_eq!(response.status, status, "{path}?{query}");
```

- [ ] **Step 2: Run the tests to make sure they fail**

Run: `cargo test --workspace`
Expected: FAIL to compile, because `Clients` does not exist

- [ ] **Step 3: Store sessions and operations**

`crates/format/proto/history.proto`:

```diff
--- a/crates/format/proto/history.proto
+++ b/crates/format/proto/history.proto
@@ -492,3 +492,45 @@ message StreamingProgress {
   // JSON, as the log has it.
   repeated string reports = 1;
 }
+
+// ---- Spark Connect and the Thrift server ----
+
+message Clients {
+  repeated ClientSession sessions = 1;
+  repeated ClientOperation operations = 2;
+}
+
+// A time of 0 means "not yet" here.
+message ClientSession {
+  string id = 1;
+  string user = 2;
+  // Only for Thrift.
+  string ip = 3;
+  int64 start_time = 4;
+  int64 finish_time = 5;
+  int32 operations = 6;
+  bool dropped = 7;
+}
+
+message ClientOperation {
+  // For Connect, the tag of its jobs. For Thrift, its ID.
+  string key = 1;
+  // Only for Connect.
+  string id = 2;
+  string session_id = 3;
+  string user = 4;
+  string statement = 5;
+  string state = 6;
+  int64 start_time = 7;
+  int64 finish_time = 8;
+  int64 close_time = 9;
+  string error = 10;
+  repeated int32 jobs = 11;
+  // SQL queries and session tags, only for Connect.
+  repeated int64 queries = 12;
+  repeated string tags = 13;
+  // The plan and the group of its jobs, only for Thrift.
+  string plan = 14;
+  string group = 15;
+  bool dropped = 16;
+}
```

`crates/format/src/container.rs`:

```diff
--- a/crates/format/src/container.rs
+++ b/crates/format/src/container.rs
@@ -37,6 +37,8 @@ pub enum BlockKind {
     StreamingQueries = 13,
     /// Keys: query number and block number.
     StreamingProgress = 14,
+    /// Key: 0 for Spark Connect, 1 for the Thrift server.
+    Clients = 15,
 }
 
 /// Writes one `app.shs`. The file only appears under its real name after `finish`.
```

`crates/replay/src/events.rs`:

```diff
--- a/crates/replay/src/events.rs
+++ b/crates/replay/src/events.rs
@@ -6,7 +6,7 @@ use anyhow::Result;
 use serde::{Deserialize, Deserializer};
 use serde_json::value::RawValue;
 use std::borrow::Cow;
-use std::collections::BTreeMap;
+use std::collections::{BTreeMap, BTreeSet};
 
 /// Spark reads a `null` like a missing field.
 fn or_default<'de, D: Deserializer<'de>, T: Deserialize<'de> + Default>(
@@ -49,6 +49,7 @@ pub enum Event {
     QueryStarted(QueryStarted),
     QueryProgress(QueryProgress),
     QueryTerminated(QueryTerminated),
+    Client(Server, ClientStep, Box<ClientEvent>),
 }
 
 #[derive(Debug, Deserialize)]
@@ -556,6 +557,8 @@ pub struct SqlStart {
     pub time: i64,
     #[serde(rename = "modifiedConfigs", deserialize_with = "or_default")]
     pub configs: Text,
+    #[serde(rename = "jobTags", deserialize_with = "or_default")]
+    pub tags: Vec<String>,
 }
 
 #[derive(Debug, Default, Deserialize)]
@@ -670,6 +673,74 @@ fn parse_streaming(name: &str, line: &str) -> Result<Option<Event>> {
     }))
 }
 
+/// A server through which clients run queries.
+#[derive(Debug, Clone, Copy, PartialEq, Eq)]
+pub enum Server {
+    Connect = 0,
+    Thrift = 1,
+}
+
+#[derive(Debug, Clone, Copy, PartialEq, Eq)]
+pub enum ClientStep {
+    SessionStarted,
+    SessionClosed,
+    Started,
+    /// To this state.
+    Changed(&'static str),
+    Closed,
+}
+
+/// What a client did. The two servers have events of their own with nearly the same fields.
+#[derive(Debug, Default, Deserialize)]
+#[serde(default, rename_all = "camelCase")]
+pub struct ClientEvent {
+    #[serde(alias = "jobTag", alias = "id", deserialize_with = "or_default")]
+    pub key: String,
+    #[serde(deserialize_with = "or_default")]
+    pub operation_id: String,
+    #[serde(deserialize_with = "or_default")]
+    pub session_id: String,
+    #[serde(alias = "eventTime", alias = "startTime", alias = "finishTime", alias = "closeTime")]
+    pub time: i64,
+    pub user_id: Option<String>,
+    pub user_name: Option<String>,
+    #[serde(deserialize_with = "or_default")]
+    pub ip: String,
+    #[serde(alias = "statementText", deserialize_with = "or_default")]
+    pub statement: String,
+    #[serde(rename = "sparkSessionTags", deserialize_with = "or_default")]
+    pub tags: BTreeSet<String>,
+    #[serde(rename = "groupId", deserialize_with = "or_default")]
+    pub group: String,
+    #[serde(alias = "errorMessage", alias = "errorMsg", deserialize_with = "or_default")]
+    pub error: String,
+    #[serde(rename = "executionPlan", deserialize_with = "or_default")]
+    pub plan: String,
+}
+
+impl ClientEvent {
+    pub fn user(&self) -> &str {
+        self.user_id.as_ref().or(self.user_name.as_ref()).map_or("", |user| user)
+    }
+}
+
+fn parse_client(server: Server, name: &str, line: &str) -> Result<Option<Event>> {
+    let step = match name {
+        "SessionStarted" | "SessionCreated" => ClientStep::SessionStarted,
+        "SessionClosed" => ClientStep::SessionClosed,
+        "OperationStarted" | "OperationStart" => ClientStep::Started,
+        "OperationAnalyzed" | "OperationParsed" => ClientStep::Changed("COMPILED"),
+        "OperationReadyForExecution" => ClientStep::Changed("READY"),
+        "OperationCanceled" => ClientStep::Changed("CANCELED"),
+        "OperationTimeout" => ClientStep::Changed("TIMEDOUT"),
+        "OperationFailed" | "OperationError" => ClientStep::Changed("FAILED"),
+        "OperationFinished" | "OperationFinish" => ClientStep::Changed("FINISHED"),
+        "OperationClosed" => ClientStep::Closed,
+        _ => return Ok(None),
+    };
+    Ok(Some(Event::Client(server, step, serde_json::from_str(line)?)))
+}
+
 /// Reads an event that has a plan. A plan can have more levels than the parser allows by default.
 fn deep<'a, T: Deserialize<'a>>(line: &'a str) -> Result<T> {
     let mut json = serde_json::Deserializer::from_str(line);
@@ -704,10 +775,16 @@ pub fn parse(line: &str) -> Result<Option<Event>> {
         None => Cow::Owned(serde_json::from_str::<Name>(line)?.event),
     };
     if let Some(name) = name.strip_prefix("org.apache.spark.sql.") {
+        const CONNECT: &str = "connect.service.SparkListenerConnect";
+        const THRIFT: &str = "hive.thriftserver.ui.SparkListenerThriftServer";
         return if let Some(name) = name.strip_prefix("execution.ui.SparkListener") {
             parse_sql(name, line)
         } else if let Some(name) = name.strip_prefix("streaming.StreamingQueryListener$") {
             parse_streaming(name, line)
+        } else if let Some(name) = name.strip_prefix(CONNECT) {
+            parse_client(Server::Connect, name, line)
+        } else if let Some(name) = name.strip_prefix(THRIFT) {
+            parse_client(Server::Thrift, name, line)
         } else {
             Ok(None)
         };
```

`crates/replay/src/state/clients.rs` (new):

```rust
//! What the clients of a Spark Connect server or a Thrift server did, after
//! `SparkConnectServerListener` and `HiveThriftServer2Listener` in Spark. The two do nearly the
//! same.
use super::kept::Kept;
use crate::events::{ClientEvent, ClientStep, Server};
use crate::limits::number_to_remove;
use anyhow::Result;
use shs_format::container::{BlockKind, Writer, pack};
use shs_format::proto::{ClientOperation, ClientSession, Clients};
use std::collections::BTreeMap;

const STARTED: &str = "STARTED";

pub struct ServerState {
    server: Server,
    /// Open and closed ones. Those of Connect have the user and the ID as their key.
    sessions: BTreeMap<String, Session>,
    /// By the tag of their jobs for Connect, and by ID for Thrift.
    operations: BTreeMap<String, Operation>,
    kept_sessions: Kept<String>,
    kept_operations: Kept<String>,
    session_limit: usize,
    operation_limit: usize,
}

struct Session {
    data: ClientSession,
    open: bool,
}

struct Operation {
    data: ClientOperation,
    open: bool,
}

impl ServerState {
    pub fn new(server: Server, session_limit: usize, operation_limit: usize) -> Self {
        Self {
            server,
            sessions: BTreeMap::new(),
            operations: BTreeMap::new(),
            kept_sessions: Kept::default(),
            kept_operations: Kept::default(),
            session_limit,
            operation_limit,
        }
    }

    pub fn apply(&mut self, step: ClientStep, e: ClientEvent) {
        match step {
            ClientStep::SessionStarted => self.session_started(e),
            ClientStep::SessionClosed => self.session_closed(&e),
            ClientStep::Started => self.started(e),
            ClientStep::Changed(state) => self.changed(state, e),
            ClientStep::Closed => self.closed(&e),
        }
    }

    fn session_key(&self, e: &ClientEvent) -> String {
        match self.server {
            Server::Connect => format!("{}/{}", e.user(), e.session_id),
            Server::Thrift => e.session_id.clone(),
        }
    }

    fn session_started(&mut self, e: ClientEvent) {
        let key = self.session_key(&e);
        if self.sessions.get(&key).is_some_and(|session| session.open) {
            return;
        }
        let data = ClientSession {
            user: e.user().to_owned(),
            id: e.session_id,
            ip: e.ip,
            start_time: e.time,
            ..Default::default()
        };
        self.sessions.insert(key.clone(), Session { data, open: true });
        self.session_saved(&key, None, false);
    }

    fn session_closed(&mut self, e: &ClientEvent) {
        let key = self.session_key(e);
        if let Some(session) = self.sessions.get_mut(&key).filter(|session| session.open) {
            session.open = false;
            session.data.finish_time = e.time;
            self.session_saved(&key, (e.time > 0).then_some(e.time), true);
        }
    }

    /// Spark saves an entry when it ends. For Connect, it also does so when the entry starts.
    fn session_saved(&mut self, key: &String, age: Option<i64>, ended: bool) {
        if ended || self.server == Server::Connect {
            self.kept_sessions.save(key, age);
            let count = number_to_remove(self.kept_sessions.len(), self.session_limit);
            self.kept_sessions.drop_oldest(count);
        }
    }

    fn operation_saved(&mut self, key: &String, age: Option<i64>, ended: bool) {
        if ended || self.server == Server::Connect {
            self.kept_operations.save(key, age);
            let count = number_to_remove(self.kept_operations.len(), self.operation_limit);
            self.kept_operations.drop_oldest(count);
        }
    }

    fn started(&mut self, e: ClientEvent) {
        let session = self.session_key(&e);
        let key = e.key.clone();
        match self.operations.get_mut(&key).filter(|operation| operation.open) {
            Some(operation) => {
                operation.data.state = STARTED.into();
                operation.data.group = e.group;
            }
            None => {
                let data = ClientOperation {
                    user: e.user().to_owned(),
                    key: e.key,
                    id: e.operation_id,
                    session_id: e.session_id,
                    statement: e.statement,
                    start_time: e.time,
                    state: STARTED.into(),
                    tags: e.tags.into_iter().collect(),
                    group: e.group,
                    ..Default::default()
                };
                self.operations.insert(key.clone(), Operation { data, open: true });
                self.operation_saved(&key, None, false);
            }
        }
        if let Some(session) = self.sessions.get_mut(&session).filter(|session| session.open) {
            session.data.operations += 1;
        }
    }

    fn changed(&mut self, state: &str, e: ClientEvent) {
        let operation = self.operations.get_mut(&e.key).filter(|operation| operation.open);
        let Some(Operation { data, .. }) = operation else { return };
        data.state = state.into();
        match state {
            "COMPILED" => data.plan = e.plan,
            "READY" => {}
            _ => data.finish_time = e.time,
        }
        if state == "FAILED" {
            data.error = e.error;
        }
    }

    fn closed(&mut self, e: &ClientEvent) {
        let operation = self.operations.get_mut(&e.key).filter(|operation| operation.open);
        let Some(Operation { data, open }) = operation else { return };
        *open = false;
        data.state = "CLOSED".into();
        data.close_time = e.time;
        let finish = data.finish_time;
        self.operation_saved(&e.key, (finish > 0).then_some(finish), true);
    }

    /// A job that belongs to an operation. `tags` is what the job has, separated by commas.
    pub fn job_started(&mut self, job: i32, tags: Option<&str>, group: Option<&str>) {
        if self.operations.is_empty() {
            return;
        }
        let keys = match self.server {
            Server::Connect => {
                let mut tags: Vec<_> = tags.unwrap_or_default().split(',').collect();
                tags.sort_unstable();
                operation_tag(tags.into_iter()).into_iter().collect()
            }
            Server::Thrift => {
                let Some(group) = group else { return };
                let in_group = |open: bool| {
                    let all = self.operations.iter();
                    let found = all.filter(|(key, operation)| {
                        operation.open == open
                            && operation.data.group == group
                            && (open || self.kept_operations.contains(key))
                    });
                    found.map(|(key, _)| key.clone()).collect::<Vec<_>>()
                };
                let open = in_group(true);
                if open.is_empty() { in_group(false) } else { open }
            }
        };
        for key in keys {
            self.add(&key, |data| data.jobs.push(job), |data| data.jobs.clear());
        }
    }

    /// A SQL query that belongs to an operation. Only Connect has these.
    pub fn query_started(&mut self, query: i64, tags: &[String]) {
        if let Some(key) = operation_tag(tags.iter().map(String::as_str)) {
            let add = |data: &mut ClientOperation| {
                if !data.queries.contains(&query) {
                    data.queries.push(query);
                }
            };
            self.add(&key, add, |data| data.queries.clear());
        }
    }

    /// When something still comes for a closed operation, Spark starts the operation over with
    /// little of what it had. `clear` empties what Spark does not copy.
    fn add(
        &mut self,
        key: &String,
        add: impl FnOnce(&mut ClientOperation),
        clear: impl FnOnce(&mut ClientOperation),
    ) {
        let Some(operation) = self.operations.get_mut(key) else { return };
        if operation.open {
            return add(&mut operation.data);
        }
        if !self.kept_operations.contains(key) {
            return;
        }
        let data = &mut operation.data;
        data.state = STARTED.into();
        (data.finish_time, data.close_time) = (0, 0);
        for text in [&mut data.error, &mut data.plan, &mut data.group] {
            text.clear();
        }
        clear(data);
        add(data);
        self.operation_saved(key, None, true);
    }

    pub fn finish(mut self, writer: &mut Writer) -> Result<()> {
        if self.sessions.is_empty() && self.operations.is_empty() {
            return Ok(());
        }
        let mut clients = Clients::default();
        for (key, Session { mut data, open }) in self.sessions {
            if open {
                self.kept_sessions.save(&key, None);
            }
            data.dropped = !self.kept_sessions.contains(&key);
            clients.sessions.push(data);
        }
        for (key, Operation { mut data, open }) in self.operations {
            if open {
                self.kept_operations.save(&key, None);
            }
            data.dropped = !self.kept_operations.contains(&key);
            clients.operations.push(data);
        }
        writer.add(BlockKind::Clients, self.server as u64, 0, &pack(&clients)?)
    }
}

fn operation_tag<'a>(mut tags: impl Iterator<Item = &'a str>) -> Option<String> {
    tags.find(|tag| tag.starts_with("SparkConnect_OperationTag")).map(str::to_owned)
}
```

`crates/replay/src/state/mod.rs`:

```diff
--- a/crates/replay/src/state/mod.rs
+++ b/crates/replay/src/state/mod.rs
@@ -1,5 +1,6 @@
 //! What the log's events add up to, after Spark's `AppStatusListener`. When Spark replays a log,
 //! it saves most things only when they end, and those still open once more at the end of the log.
+mod clients;
 mod executors;
 mod kept;
 mod plan;
@@ -14,6 +15,7 @@ use crate::events::*;
 use crate::limits::{Limits, number_to_remove};
 use crate::metrics::ExecutorMetrics;
 use anyhow::{Context, Result, ensure};
+use clients::ServerState;
 use executors::{DRIVER, Executor, is_usable, parse_cpus, task_slots};
 use kept::Kept;
 use shs_format::container::{BlockKind, Writer, pack, unpack};
@@ -57,6 +59,8 @@ pub struct State {
     tasks: Tasks,
     sql: Sql,
     streaming: Streaming,
+    connect: ServerState,
+    thrift: ServerState,
     /// The stages in each scheduler pool.
     pools: BTreeMap<String, BTreeSet<i32>>,
     /// By block and executor.
@@ -97,6 +101,16 @@ impl State {
             tasks: Tasks::default(),
             sql: Sql::new(limits.sql_executions),
             streaming: Streaming::new(limits.streaming_queries),
+            connect: ServerState::new(
+                Server::Connect,
+                limits.connect_sessions,
+                limits.connect_operations,
+            ),
+            thrift: ServerState::new(
+                Server::Thrift,
+                limits.thrift_sessions,
+                limits.thrift_operations,
+            ),
             pools: BTreeMap::new(),
             stream_blocks: BTreeMap::new(),
             graphs: HashMap::new(),
@@ -149,6 +163,11 @@ impl State {
             }
             Event::JobStart(e) => {
                 self.sql.job_started(&e, &mut self.writer)?;
+                if let Some(properties) = &e.properties {
+                    let (tags, group) = (properties.tags.as_deref(), properties.group.as_deref());
+                    self.connect.job_started(e.id, tags, group);
+                    self.thrift.job_started(e.id, tags, group);
+                }
                 self.job_start(e)?;
             }
             Event::JobEnd(e) => {
@@ -161,6 +180,7 @@ impl State {
             }
             Event::StageCompleted(e) => self.stage_completed(e)?,
             Event::SqlStart(e) => {
+                self.connect.query_started(e.id, &e.tags);
                 self.sql.started(*e, &mut self.writer)?;
             }
             Event::SqlPlanUpdate(e) => self.sql.plan_changed(*e, &mut self.writer)?,
@@ -170,6 +190,8 @@ impl State {
             Event::QueryStarted(e) => self.streaming.started(e),
             Event::QueryProgress(e) => self.streaming.progress(e, &mut self.writer)?,
             Event::QueryTerminated(e) => self.streaming.terminated(e),
+            Event::Client(Server::Connect, step, e) => self.connect.apply(step, *e),
+            Event::Client(Server::Thrift, step, e) => self.thrift.apply(step, *e),
         }
         Ok(())
     }
@@ -740,6 +762,8 @@ impl State {
         let mut writer = self.writer;
         self.sql.finish(&mut writer)?;
         self.streaming.finish(&mut writer)?;
+        self.connect.finish(&mut writer)?;
+        self.thrift.finish(&mut writer)?;
         writer.add(BlockKind::App, 0, 0, &pack(&app)?)?;
         writer.add(BlockKind::Jobs, 0, 0, &pack(&Jobs { jobs })?)?;
         writer.add(BlockKind::Stages, 0, 0, &pack(&stages)?)?;
```

- [ ] **Step 4: Answer the requests**

`Cargo.toml`:

```diff
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -10,6 +10,7 @@ license = "Apache-2.0"
 [workspace.dependencies]
 anyhow = "1"
 axum = { version = "0.8", default-features = false, features = ["http1", "tokio"] }
+base64 = "0.22"
 crc32c = "0.6"
 form_urlencoded = "1"
 lz4_flex = { version = "0.11", default-features = false, features = ["safe-decode", "std"] }
```

`crates/api/Cargo.toml`:

```diff
--- a/crates/api/Cargo.toml
+++ b/crates/api/Cargo.toml
@@ -7,6 +7,7 @@ license.workspace = true
 [dependencies]
 anyhow.workspace = true
 axum.workspace = true
+base64.workspace = true
 form_urlencoded.workspace = true
 percent-encoding.workspace = true
 regex.workspace = true
```

`crates/api/src/connect.rs` (new):

```rust
//! The sessions and operations of a Spark Connect server.
use crate::app::OpenApp;
use crate::query::Query;
use crate::response::{Failure, Reply, bad_request, json, not_found};
use anyhow::Result;
use base64::Engine;
use base64::alphabet::URL_SAFE;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use serde::Serialize;
use shs_format::container::BlockKind;
use shs_format::proto::{ClientOperation, ClientSession, Clients};

/// As lenient as Java's.
const BASE64: GeneralPurpose = GeneralPurpose::new(
    &URL_SAFE,
    GeneralPurposeConfig::new()
        .with_decode_padding_mode(DecodePaddingMode::Indifferent)
        .with_decode_allow_trailing_bits(true),
);

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SessionView {
    session_id: String,
    user_id: String,
    start_timestamp: i64,
    finish_timestamp: i64,
    total_execution: i32,
    total_time: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OperationView {
    job_tag: String,
    operation_id: String,
    session_id: String,
    user_id: String,
    statement: String,
    state: String,
    start_timestamp: i64,
    finish_timestamp: i64,
    close_timestamp: i64,
    duration: i64,
    execution_time: i64,
    spark_session_tags: Vec<String>,
    job_ids: Vec<String>,
    sql_exec_ids: Vec<String>,
    detail: String,
}

fn clients(app: &OpenApp) -> Result<Clients> {
    let clients: Option<Clients> = app.reader.message(BlockKind::Clients, 0, 0)?;
    let mut clients = clients.unwrap_or_default();
    clients.sessions.retain(|session| !session.dropped);
    clients.operations.retain(|operation| !operation.dropped);
    Ok(clients)
}

pub fn sessions(app: &OpenApp, query: &Query) -> Reply {
    json(&page(clients(app)?.sessions, query, session_view)?)
}

/// Two users can have a session with the same ID, so the request must name the user.
pub fn session(app: &OpenApp, id: &str, query: &Query) -> Reply {
    let user = query.first("userId").ok_or_else(|| bad_request("userId is required."))?;
    let user = BASE64.decode(user);
    let user = user.map_err(|_| bad_request("userId must be a base64url-encoded string."))?;
    let user = String::from_utf8_lossy(&user);
    let mut sessions = clients(app)?.sessions.into_iter();
    let session = sessions.find(|session| session.id == id && session.user == user);
    json(&session_view(session.ok_or_else(|| not_found(format!("unknown session id: {id}")))?))
}

pub fn operations(app: &OpenApp, query: &Query) -> Reply {
    json(&page(clients(app)?.operations, query, operation_view)?)
}

pub fn operation(app: &OpenApp, query: &Query) -> Reply {
    let tag = query.given("jobTag").ok_or_else(|| bad_request("jobTag is required."))?;
    let operation = clients(app)?.operations.into_iter().find(|operation| operation.key == tag);
    let operation = operation.ok_or_else(|| not_found(format!("unknown jobTag: {tag}")))?;
    json(&operation_view(operation))
}

fn page<T, V>(all: Vec<T>, query: &Query, view: fn(T) -> V) -> Result<Vec<V>, Failure> {
    let offset = query.number::<i32>("offset")?.unwrap_or(0).max(0) as usize;
    Ok(match query.number::<i32>("length")?.unwrap_or(-1) {
        ..=0 => all.into_iter().map(view).collect(),
        length => all.into_iter().skip(offset).take(length as usize).map(view).collect(),
    })
}

/// Until now for something that has not ended.
fn time_between(start: i64, end: i64) -> i64 {
    (if end == 0 { crate::now() } else { end }) - start
}

fn session_view(session: ClientSession) -> SessionView {
    SessionView {
        session_id: session.id,
        user_id: session.user,
        start_timestamp: session.start_time,
        finish_timestamp: session.finish_time,
        total_execution: session.operations,
        total_time: time_between(session.start_time, session.finish_time),
    }
}

fn operation_view(mut operation: ClientOperation) -> OperationView {
    operation.jobs.sort_unstable();
    operation.queries.sort_unstable();
    OperationView {
        job_tag: operation.key,
        operation_id: operation.id,
        session_id: operation.session_id,
        user_id: operation.user,
        statement: operation.statement,
        state: operation.state,
        start_timestamp: operation.start_time,
        finish_timestamp: operation.finish_time,
        close_timestamp: operation.close_time,
        duration: time_between(operation.start_time, operation.close_time),
        execution_time: time_between(operation.start_time, operation.finish_time),
        spark_session_tags: operation.tags,
        job_ids: operation.jobs.iter().map(i32::to_string).collect(),
        sql_exec_ids: operation.queries.iter().map(i64::to_string).collect(),
        detail: operation.error,
    }
}
```

`crates/api/src/app.rs`:

```diff
--- a/crates/api/src/app.rs
+++ b/crates/api/src/app.rs
@@ -2,7 +2,7 @@
 use crate::query::Query;
 use crate::response::{Failure, Reply, bad_request, json, not_found, unavailable};
 use crate::tasks::Logs;
-use crate::{sql, stages};
+use crate::{connect, sql, stages};
 use anyhow::{Context, Result};
 use regex::Regex;
 use serde::Serialize;
@@ -96,6 +96,10 @@ pub fn handle(app: &OpenApp, page: &[&str], path: &str, query: &Query) -> Reply
         ["sql"] => sql::list(app, query),
         ["sql", "sqlTable"] => sql::table(app, query),
         ["sql", id] => sql::one(app, id, query),
+        ["connect", "sessions"] => connect::sessions(app, query),
+        ["connect", "sessions", id] => connect::session(app, id, query),
+        ["connect", "operations"] => connect::operations(app, query),
+        ["connect", "operations", "detail"] => connect::operation(app, query),
         ["holdstatus"] => Err(unavailable("Hold status not available through the history server.")),
         ["executors", id, "threads"] => threads(id),
         ["threads"] => threads(query.first("executorId").unwrap_or_default()),
```

`crates/api/src/lib.rs`:

```diff
--- a/crates/api/src/lib.rs
+++ b/crates/api/src/lib.rs
@@ -1,6 +1,7 @@
 //! Spark's REST API over history files. `get` answers a request without any network, so tests can
 //! call it directly.
 mod app;
+mod connect;
 mod dates;
 pub mod library;
 mod quantiles;
@@ -59,7 +60,7 @@ fn route(library: &Library, path: &str, query: &Query) -> Reply {
     }
 }
 
-const PAGES: [&str; 10] = [
+const PAGES: [&str; 11] = [
     "jobs",
     "stages",
     "executors",
@@ -70,6 +71,7 @@ const PAGES: [&str; 10] = [
     "holdstatus",
     "threads",
     "sql",
+    "connect",
 ];
 
 /// Milliseconds since 1970.
```

- [ ] **Step 5: Run the tests**

Run: `cargo test --workspace`
Expected: PASS, 65 tests

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "feat: sessions and operations of Spark Connect and the Thrift server"
```

### Task 7: The task table

**Files:**
- Create: `crates/api/src/tasks/table.rs`
- Modify: `crates/format/src/{json,text}.rs`, `crates/api/src/{app,stages,tasks}.rs`
- Test: `crates/api/tests/spark_results.rs`, and the tests in `text.rs`

**Interfaces:**
- Consumes: `text::bytes` from task 4.
- Produces: `/stages/<id>/<attempt>/taskTable`; `tasks::{Order { sort: Sort, descending: bool }, Sort}`, with one `Sort` for each kind of column; `Tasks::page(order: Order, statuses, offset, length)`; `table::answer(tasks: &Tasks, logs: &Logs, query: &Query) -> Reply`; `text::{short_duration, clock_time, java_date}`; `json::civil(days: i64) -> (i64, i64, i64)`.

Spark's stage page fills its table with this request. A search covers the text as the page shows it, so a search for "ms" finds every task with a time under 0.1 s.

- [ ] **Step 1: Write the failing test**

`crates/api/tests/spark_results.rs`:

```diff
--- a/crates/api/tests/spark_results.rs
+++ b/crates/api/tests/spark_results.rs
@@ -115,20 +115,19 @@ fn answers_match_a_spark_server_for_more_rules() {
 
 fn check_saved(library: &Library, answers: &str, count: usize) {
     let answers = std::fs::read_to_string(tests(answers)).unwrap();
-    let known = answers.lines().filter(|line| !line.contains("/taskTable"));
-    let results = known.map(|line| {
+    let results = answers.lines().map(|line| {
         let saved: Value = serde_json::from_str(line).unwrap();
         check(library, saved["request"].as_str().unwrap(), saved["answer"].clone())
     });
     assert_all_match(results.collect(), count);
 }
 
-/// SQL queries, streaming, Spark Connect, and logs in every compression. The answers are those of
-/// a Spark history server built from branch-4.4 at 972cdf7a.
+/// SQL queries, streaming, Spark Connect, task tables, and logs in every compression. The answers
+/// are those of a Spark history server built from branch-4.4 at 972cdf7a.
 #[test]
 fn answers_match_a_spark_4_4_server() {
     let (_store, library) = open("live/logs");
-    check_saved(&library, "live/answers.jsonl", 277);
+    check_saved(&library, "live/answers.jsonl", 417);
 }
 
 /// The same with limits so low that Spark drops rows of every kind.
@@ -136,7 +135,7 @@ fn answers_match_a_spark_4_4_server() {
 fn answers_match_a_spark_4_4_server_with_low_limits() {
     let limits = std::fs::read_to_string(tests("live/limits.conf")).unwrap();
     let (_store, library) = open_limited("live/logs", &Limits::from_properties(&limits).unwrap());
-    check_saved(&library, "live/answers-limited.jsonl", 190);
+    check_saved(&library, "live/answers-limited.jsonl", 250);
 }
 
 #[test]
@@ -212,7 +211,14 @@ fn unusual_requests_get_sparks_answers() {
 fn bad_requests_to_the_tables_get_sparks_status() {
     let (_store, library) = open("live/logs");
     let app = "/api/v1/applications/local-1798141814918";
+    let table = "columnNameToSort=Index&order[0][dir]=asc";
     for (path, query, status) in [
+        ("stages/0/0/taskTable", format!("{table}&numTasks=9&start=0&length=5"), 200),
+        ("stages/999/0/taskTable", format!("{table}&numTasks=9&start=0&length=5"), 200),
+        ("stages/0/0/taskTable", "numTasks=9&start=0&length=5".into(), 500),
+        ("stages/0/0/taskTable", format!("{table}&start=0&length=5"), 500),
+        ("stages/0/0/taskTable", format!("{table}&numTasks=9&start=0&length=0"), 500),
+        ("stages/0/0/taskTable", format!("{table}&numTasks=9&start=0"), 500),
         ("sql/x", String::new(), 404),
         ("sql/999999", String::new(), 404),
         ("sql", "length=x".into(), 404),
```

- [ ] **Step 2: Run the test to make sure it fails**

Run: `cargo test -p shs-api --test spark_results`
Expected: FAIL, "140 of 417 differ" and "60 of 250 differ", each with status 404

- [ ] **Step 3: Write short times and dates**

`crates/format/src/json.rs`:

```diff
--- a/crates/format/src/json.rs
+++ b/crates/format/src/json.rs
@@ -18,7 +18,7 @@ pub fn optional_date<S: Serializer>(ms: &Option<i64>, serializer: S) -> Result<S
 }
 
 /// Days since 1970 to a date, after Howard Hinnant's `civil_from_days`.
-fn civil(days: i64) -> (i64, i64, i64) {
+pub fn civil(days: i64) -> (i64, i64, i64) {
     let z = days + 719_468;
     let era = z.div_euclid(146_097);
     let day_of_era = z.rem_euclid(146_097);
```

`crates/format/src/text.rs`:

```diff
--- a/crates/format/src/text.rs
+++ b/crates/format/src/text.rs
@@ -1,4 +1,5 @@
 //! Numbers as text, the way Java and Spark's UI write them.
+use crate::json::{civil, format_date};
 
 /// Java's `%.<decimals>f`. It rounds the shortest decimal form of the number, half up.
 pub fn fixed(value: f64, decimals: usize) -> String {
@@ -62,6 +63,38 @@ pub fn duration(ms: i64) -> String {
     }
 }
 
+/// `UIUtils.formatDuration` in Spark, for most of its pages.
+pub fn short_duration(ms: i64) -> String {
+    let seconds = ms as f64 / 1e3;
+    match ms {
+        ..100 => format!("{ms} ms"),
+        100..1_000 => format!("{} s", fixed(seconds, 1)),
+        1_000..60_000 => format!("{} s", fixed(seconds, 0)),
+        60_000..600_000 => format!("{} min", fixed(seconds / 60.0, 1)),
+        600_000..3_600_000 => format!("{} min", fixed(seconds / 60.0, 0)),
+        _ => format!("{} h", fixed(seconds / 60.0 / 60.0, 1)),
+    }
+}
+
+/// `UIUtils.formatDate` in Spark: `2015/02/03 16:43:07`, in GMT.
+pub fn clock_time(ms: i64) -> String {
+    let text = format_date(ms).replace('-', "/").replace('T', " ");
+    text.split('.').next().unwrap_or_default().to_owned()
+}
+
+/// Java's `Date.toString`: `Tue Feb 03 16:43:07 UTC 2015`.
+pub fn java_date(ms: i64) -> String {
+    let days = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
+    let months =
+        ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
+    let days_since_1970 = ms.div_euclid(86_400_000);
+    let day = days[days_since_1970.rem_euclid(7) as usize];
+    let (year, month, date) = civil(days_since_1970);
+    let text = clock_time(ms);
+    let time = text.split(' ').nth(1).unwrap_or_default();
+    format!("{day} {} {date:02} {time} UTC {year}", months[month as usize - 1])
+}
+
 #[cfg(test)]
 mod tests {
     use super::*;
@@ -93,5 +126,16 @@ mod tests {
             [-5, 999, 1000, 1250, 60_000, 3_600_000, 3_618_000].map(duration),
             ["-5 ms", "999 ms", "1.0 s", "1.3 s", "1.0 m", "1.00 h", "1.00 h"]
         );
+        assert_eq!(
+            [99, 100, 1_500, 59_999, 90_000, 630_000, 5_400_000].map(short_duration),
+            ["99 ms", "0.1 s", "2 s", "60 s", "1.5 min", "11 min", "1.5 h"]
+        );
+    }
+
+    #[test]
+    fn dates_look_as_in_java() {
+        assert_eq!(clock_time(1_422_981_787_191), "2015/02/03 16:43:07");
+        assert_eq!(java_date(1_422_981_787_191), "Tue Feb 03 16:43:07 UTC 2015");
+        assert_eq!(java_date(-1), "Wed Dec 31 23:59:59 UTC 1969");
     }
 }
```

- [ ] **Step 4: Sort by any column, and search**

`crates/api/src/tasks.rs`:

```diff
--- a/crates/api/src/tasks.rs
+++ b/crates/api/src/tasks.rs
@@ -1,9 +1,11 @@
 //! Task lists and summaries, read from a stage's task block.
+pub mod table;
+
 use crate::quantiles::{Doubles, doubles, pick, positions};
 use crate::response::Failure;
 use anyhow::{Context, Result};
-use serde::Serialize;
 use serde::ser::{SerializeMap, Serializer};
+use serde::{Deserialize, Serialize};
 use serde_json::value::RawValue;
 use shs_format::columns::{self as c, METRIC_COUNT, metric as m};
 use shs_format::json;
@@ -12,19 +14,36 @@ use std::collections::BTreeMap;
 
 pub const STATUSES: [&str; 5] = ["RUNNING", "KILLED", "FAILED", "SUCCESS", "UNKNOWN"];
 
+/// What to sort tasks by.
 #[derive(Debug, Clone, Copy, PartialEq)]
 pub enum Sort {
     Id,
-    RunTime,
-    RunTimeDescending,
+    /// A column of numbers.
+    Number(u32),
+    Text(u32),
+    Metric(usize),
+    ShuffleRead,
+    SchedulerDelay,
+    GettingResult,
+    /// The first one's name and value.
+    Accumulators,
+}
+
+#[derive(Debug, Clone, Copy, PartialEq)]
+pub struct Order {
+    pub sort: Sort,
+    pub descending: bool,
 }
 
-impl Sort {
+impl Order {
+    pub const ID: Self = Self { sort: Sort::Id, descending: false };
+
     pub fn parse(text: &str) -> Option<Self> {
+        let by_run_time = |descending| Self { sort: Sort::Metric(m::RUN_TIME), descending };
         match text.to_ascii_lowercase().as_str() {
-            "id" => Some(Self::Id),
-            "runtime" | "increasing_runtime" => Some(Self::RunTime),
-            "-runtime" | "decreasing_runtime" => Some(Self::RunTimeDescending),
+            "id" => Some(Self::ID),
+            "runtime" | "increasing_runtime" => Some(by_run_time(false)),
+            "-runtime" | "decreasing_runtime" => Some(by_run_time(true)),
             _ => None,
         }
     }
@@ -209,6 +228,16 @@ impl Texts {
     fn get(&self, row: usize) -> &str {
         &self.dict[self.codes[row] as usize]
     }
+
+    /// The place of each row's text in alphabetical order. Equal texts have the same place.
+    fn ranks(&self) -> Vec<i64> {
+        let mut sorted: Vec<&str> = self.dict.iter().map(String::as_str).collect();
+        sorted.sort_unstable();
+        sorted.dedup();
+        let place = |text: &String| sorted.binary_search(&text.as_str()).unwrap_or_default() as i64;
+        let places: Vec<_> = self.dict.iter().map(place).collect();
+        self.codes.iter().map(|code| places[*code as usize]).collect()
+    }
 }
 
 /// The times of a stage's tasks.
@@ -238,8 +267,11 @@ impl Times {
     /// The part of the task's time that no other number explains.
     fn scheduler_delay(&self, row: usize, metric: &impl Fn(usize) -> i64) -> i64 {
         let known = metric(m::RUN_TIME) + metric(m::DESERIALIZE_TIME);
-        let known = known + metric(m::SERIALIZATION_TIME) + self.getting_result(row);
-        (self.duration[row] - known).max(0)
+        self.delay(row, known + metric(m::SERIALIZATION_TIME))
+    }
+
+    fn delay(&self, row: usize, known: i64) -> i64 {
+        (self.duration[row] - known - self.getting_result(row)).max(0)
     }
 }
 
@@ -248,6 +280,34 @@ fn kept_rows(block: &TaskBlock) -> Result<Vec<usize>> {
     Ok((0..block.rows()).filter(|row| dropped[*row] == 0).collect())
 }
 
+/// A task without metrics counts as -1.
+fn without_metrics_first(block: &TaskBlock, mut values: Vec<i64>) -> Result<Vec<i64>> {
+    for (value, has_metrics) in values.iter_mut().zip(block.ints(c::HAS_METRICS)?) {
+        if has_metrics == 0 {
+            *value = -1;
+        }
+    }
+    Ok(values)
+}
+
+/// The text by which Spark sorts a task's accumulators.
+fn first_accumulator(list: &str) -> Result<String> {
+    #[derive(Deserialize)]
+    struct Accumulator {
+        name: Option<String>,
+        value: Option<String>,
+    }
+    if list.is_empty() {
+        return Ok(String::new());
+    }
+    let list: Vec<Accumulator> = serde_json::from_str(list).context("bad accumulators")?;
+    let null = || "null".to_owned();
+    let text = |first: Accumulator| {
+        format!("{}:{}", first.name.unwrap_or_else(null), first.value.unwrap_or_else(null))
+    };
+    Ok(list.into_iter().next().map(text).unwrap_or_default())
+}
+
 impl<'a> Tasks<'a> {
     pub fn new(block: Option<&'a TaskBlock>, log_modified: i64) -> Self {
         Self { block, log_modified }
@@ -256,18 +316,18 @@ impl<'a> Tasks<'a> {
     /// The rows of one page, in order.
     pub fn page(
         &self,
-        sort: Sort,
+        order: Order,
         statuses: &[&str],
         offset: usize,
         length: usize,
     ) -> Result<Vec<usize>> {
         let Some(block) = self.block else { return Ok(Vec::new()) };
         let mut rows = kept_rows(block)?;
-        if sort != Sort::Id {
-            let keys = self.sort_keys(block)?;
+        if order.sort != Sort::Id {
+            let keys = self.sort_keys(block, order.sort)?;
             rows.sort_by_key(|row| keys[*row]);
         }
-        if sort == Sort::RunTimeDescending {
+        if order.descending {
             rows.reverse();
         }
         if !statuses.is_empty() {
@@ -277,19 +337,52 @@ impl<'a> Tasks<'a> {
         Ok(rows.into_iter().skip(offset).take(length).collect())
     }
 
-    /// Spark sorts tasks that failed by `-time - 1`, so they come before all that succeeded.
-    fn sort_keys(&self, block: &TaskBlock) -> Result<Vec<i64>> {
-        let status = Texts::read(block, c::STATUS)?;
-        let has_metrics = block.ints(c::HAS_METRICS)?;
-        let mut times = block.ints(m::RUN_TIME as u32 + c::METRICS)?;
-        for (row, time) in times.iter_mut().enumerate() {
-            if has_metrics[row] == 0 {
-                *time = -1;
-            } else if status.get(row) != "SUCCESS" {
-                *time = -*time - 1;
+    fn sort_keys(&self, block: &TaskBlock, sort: Sort) -> Result<Vec<i64>> {
+        let metric = |metric: usize| block.ints(c::METRICS + metric as u32);
+        match sort {
+            Sort::Id => block.ints(c::TASK_ID),
+            Sort::Number(column) => block.ints(column),
+            Sort::Text(column) => Ok(Texts::read(block, column)?.ranks()),
+            Sort::Metric(number) => {
+                // Spark puts a task that failed at `-value - 1`, before all that succeeded.
+                let mut values = metric(number)?;
+                let status = Texts::read(block, c::STATUS)?;
+                for (row, value) in values.iter_mut().enumerate() {
+                    if status.get(row) != "SUCCESS" {
+                        *value = -*value - 1;
+                    }
+                }
+                without_metrics_first(block, values)
+            }
+            Sort::ShuffleRead => {
+                let (local, remote) = (metric(m::LOCAL_BYTES)?, metric(m::REMOTE_BYTES)?);
+                let status = Texts::read(block, c::STATUS)?;
+                let sum = |row| match status.get(row) {
+                    "SUCCESS" => local[row] + remote[row],
+                    _ => -local[row] - remote[row] - 2,
+                };
+                without_metrics_first(block, (0..block.rows()).map(sum).collect())
+            }
+            Sort::SchedulerDelay => {
+                let times = Times::read(block, self.log_modified)?;
+                let known = [m::RUN_TIME, m::DESERIALIZE_TIME, m::SERIALIZATION_TIME];
+                let known = [metric(known[0])?, metric(known[1])?, metric(known[2])?];
+                let delay = |row| times.delay(row, known.iter().map(|values| values[row]).sum());
+                without_metrics_first(block, (0..block.rows()).map(delay).collect())
+            }
+            Sort::GettingResult => {
+                let times = Times::read(block, self.log_modified)?;
+                let values = (0..block.rows()).map(|row| times.getting_result(row)).collect();
+                without_metrics_first(block, values)
+            }
+            Sort::Accumulators => {
+                let mut lists = Texts::read(block, c::ACCUMULATORS)?;
+                for text in &mut lists.dict {
+                    *text = first_accumulator(text)?;
+                }
+                Ok(lists.ranks())
             }
         }
-        Ok(times)
     }
 
     /// Writes the rows as a JSON list, or as an object by task ID.
```

`crates/api/src/tasks/table.rs` (new):

```rust
//! The task table of a stage page, after Spark's `taskTable`. The page asks for one part at a time.
use super::{Logs, Order, Sort, Table, TaskData, TaskRows, Tasks};
use crate::query::Query;
use crate::response::{Failure, Reply, json};
use serde::Serialize;
use shs_format::columns::{self as c, metric as m};
use shs_format::text::{bytes, clock_time, java_date, short_duration};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Answer<'a> {
    aa_data: TaskRows<'a>,
    records_total: &'a str,
    records_filtered: String,
}

/// A missing or bad parameter is an error of the server in Spark.
fn text<'a>(query: &'a Query, name: &str) -> Result<&'a str, Failure> {
    query.first(name).ok_or_else(|| Failure(500, format!("no {name}")))
}

fn number(query: &Query, name: &str) -> Result<i32, Failure> {
    let text = text(query, name)?;
    text.parse().map_err(|_| Failure(500, format!("{name} is not a number: {text}")))
}

pub fn answer(tasks: &Tasks, logs: &Logs, query: &Query) -> Reply {
    let total = text(query, "numTasks")?;
    let count = number(query, "numTasks")?;
    let column = text(query, "columnNameToSort")?;
    let sort = column_sort(column)
        .ok_or_else(|| Failure(500, format!("Invalid sort column: {column}")))?;
    let ascending =
        query.first("order[0][dir]").is_some_and(|order| order.eq_ignore_ascii_case("asc"));
    let order = Order { sort, descending: !ascending };
    let search = query.given("search[value]").map(str::to_lowercase);
    let (start, length) = match search {
        Some(_) => (0, count), // the search covers all tasks
        None => (number(query, "start")?, number(query, "length")?),
    };
    if length <= 0 {
        return Err(Failure(500, "max must be positive.".into()));
    }
    let rows = tasks.page(order, &[], start.max(0) as usize, length as usize)?;
    let mut aa_data = tasks.view(rows, logs)?;
    let mut records_filtered = total.to_owned();
    if let Some(search) = search
        && !aa_data.rows.is_empty()
    {
        aa_data.keep_matches(&search);
        records_filtered = aa_data.rows.len().to_string();
        if !aa_data.rows.is_empty() {
            let (start, length) = (number(query, "start")?, number(query, "length")?);
            let end = start.saturating_add(length).max(0) as usize;
            aa_data.rows.truncate(end);
            aa_data.rows.drain(..aa_data.rows.len().min(start.max(0) as usize));
        }
    }
    json(&Answer { aa_data, records_total: total, records_filtered })
}

/// By the name in the table's header.
fn column_sort(name: &str) -> Option<Sort> {
    Some(match name {
        "ID" => Sort::Id,
        "Index" => Sort::Number(c::PARTITION),
        "Attempt" => Sort::Number(c::ATTEMPT),
        "Status" => Sort::Text(c::STATUS),
        "Locality Level" => Sort::Text(c::LOCALITY),
        "Executor ID" => Sort::Text(c::EXECUTOR),
        "Host" => Sort::Text(c::HOST),
        "Launch Time" => Sort::Number(c::LAUNCH),
        "Duration" => Sort::Metric(m::RUN_TIME),
        "Scheduler Delay" => Sort::SchedulerDelay,
        "Task Deserialization Time" => Sort::Metric(m::DESERIALIZE_TIME),
        "GC Time" => Sort::Metric(m::GC_TIME),
        "Result Serialization Time" => Sort::Metric(m::SERIALIZATION_TIME),
        "Getting Result Time" => Sort::GettingResult,
        "Peak Execution Memory" => Sort::Metric(m::PEAK_MEMORY),
        "Accumulators" => Sort::Accumulators,
        "Input Size / Records" => Sort::Metric(m::INPUT_BYTES),
        "Output Size / Records" => Sort::Metric(m::OUTPUT_BYTES),
        "Shuffle Read Fetch Wait Time" => Sort::Metric(m::FETCH_WAIT),
        "Shuffle Read Size / Records" => Sort::ShuffleRead,
        "Shuffle Remote Reads" => Sort::Metric(m::REMOTE_BYTES),
        "Shuffle Write Time" => Sort::Metric(m::WRITE_TIME),
        "Shuffle Write Size / Records" => Sort::Metric(m::WRITE_BYTES),
        "Spill (Memory)" => Sort::Metric(m::MEMORY_SPILLED),
        "Spill (Disk)" => Sort::Metric(m::DISK_SPILLED),
        "Errors" => Sort::Text(c::ERROR),
        // There is nothing to sort logs by.
        name if name.eq_ignore_ascii_case("Logs") => Sort::Number(c::PARTITION),
        _ => return None,
    })
}

impl TaskRows<'_> {
    /// Keeps the rows that show `search`, which is in lower case.
    fn keep_matches(&mut self, search: &str) {
        let Some(table) = &self.table else { return };
        self.rows.retain(|row| table.matches(*row, search));
    }
}

impl Table<'_> {
    fn matches(&self, row: usize, search: &str) -> bool {
        let task: TaskData = self.task(row);
        let has = |text: &str| text.to_lowercase().contains(search);
        let time = |value| has(&short_duration(value));
        let fetch_start = self.times.fetch_start[row];
        [task.task_id, task.index, task.attempt].iter().any(|number| has(&number.to_string()))
            || has(&clock_time(self.times.launch[row]))
            // Spark puts "d" where a task has no such value.
            || has(&if fetch_start > 0 { java_date(fetch_start) } else { "d".into() })
            || [task.executor_id, task.host, task.status, task.task_locality].into_iter().any(has)
            || has(if task.speculative { "true" } else { "false" })
            || has(task.error_message.unwrap_or("d"))
            || (task.task_metrics.is_some() && self.metrics_match(row, &has))
            || time(task.scheduler_delay)
            || time(task.getting_result_time)
    }

    fn metrics_match(&self, row: usize, has: &impl Fn(&str) -> bool) -> bool {
        let get = |metric: usize| self.metrics[metric][row];
        let times = [
            get(m::DESERIALIZE_TIME),
            get(m::RUN_TIME),
            get(m::GC_TIME),
            get(m::SERIALIZATION_TIME),
            get(m::FETCH_WAIT),
            get(m::WRITE_TIME) / 1_000_000,
        ];
        let sizes = [
            get(m::MEMORY_SPILLED),
            get(m::DISK_SPILLED),
            get(m::PEAK_MEMORY),
            get(m::INPUT_BYTES),
            get(m::OUTPUT_BYTES),
            get(m::REMOTE_BYTES),
            get(m::LOCAL_BYTES) + get(m::REMOTE_BYTES),
            get(m::WRITE_BYTES),
        ];
        let counts =
            [m::INPUT_RECORDS, m::OUTPUT_RECORDS, m::READ_RECORDS, m::WRITE_RECORDS].map(get);
        times.into_iter().any(|time| has(&short_duration(time)))
            || sizes.into_iter().any(|size| has(&bytes(size)))
            || counts.iter().any(|count| has(&count.to_string()))
    }
}
```

`crates/api/src/stages.rs`:

```diff
--- a/crates/api/src/stages.rs
+++ b/crates/api/src/stages.rs
@@ -3,7 +3,7 @@ use crate::app::OpenApp;
 use crate::quantiles::{self, Double, Doubles, doubles, pick};
 use crate::query::Query;
 use crate::response::{Failure, Reply, json, json_text, not_found};
-use crate::tasks::{Logs, STATUSES, Sort, TaskSummary, Tasks, TasksById};
+use crate::tasks::{Logs, Order, STATUSES, TaskSummary, Tasks, TasksById, table};
 use serde::Serialize;
 use shs_format::peaks;
 use shs_format::proto::{ExecutorStageSummary, SpeculationStageSummary, StageData, StageDetail};
@@ -155,7 +155,7 @@ fn write_stage(
             ExecutorDistributions::new(&detail, &options.quantiles);
     }
     if options.details {
-        let rows = tasks.page(Sort::Id, &options.task_statuses, 0, usize::MAX)?;
+        let rows = tasks.page(Order::ID, &options.task_statuses, 0, usize::MAX)?;
         view.tasks = Some(TasksById(tasks.view(rows, logs)?));
         let executors = detail.executors.into_iter().map(|(id, summary)| {
             let is_blacklisted_for_stage = summary.is_excluded_for_stage;
@@ -181,18 +181,24 @@ pub fn task_summary(app: &OpenApp, id: i32, attempt: i32, query: &Query) -> Repl
 pub fn task_list(app: &OpenApp, id: i32, attempt: i32, query: &Query) -> Reply {
     let offset: i32 = query.number("offset")?.unwrap_or(0);
     let length: i32 = query.number("length")?.unwrap_or(20);
-    let sort = match query.given("sortBy") {
-        Some(name) => Sort::parse(name).ok_or_else(|| not_found(""))?,
-        None => Sort::Id,
+    let order = match query.given("sortBy") {
+        Some(name) => Order::parse(name).ok_or_else(|| not_found(""))?,
+        None => Order::ID,
     };
     let statuses = query.choices("status", &STATUSES)?;
     let block = app.task_block(id, attempt)?;
     let logs = app.executor_logs()?;
     let tasks = Tasks::new(block.as_ref(), app.info.last_updated);
-    let rows = tasks.page(sort, &statuses, offset.max(0) as usize, length.max(0) as usize)?;
+    let rows = tasks.page(order, &statuses, offset.max(0) as usize, length.max(0) as usize)?;
     json(&tasks.view(rows, &logs)?)
 }
 
+pub fn task_table(app: &OpenApp, id: i32, attempt: i32, query: &Query) -> Reply {
+    let block = app.task_block(id, attempt)?;
+    let tasks = Tasks::new(block.as_ref(), app.info.last_updated);
+    table::answer(&tasks, &app.executor_logs()?, query)
+}
+
 /// Spark's `ExecutorMetricsDistributions`: each number's quantiles over the stage's executors.
 #[derive(Serialize)]
 #[serde(rename_all = "camelCase")]
```

`crates/api/src/app.rs`:

```diff
--- a/crates/api/src/app.rs
+++ b/crates/api/src/app.rs
@@ -87,6 +87,9 @@ pub fn handle(app: &OpenApp, page: &[&str], path: &str, query: &Query) -> Reply
         ["stages", id, attempt, "taskList"] => {
             stages::task_list(app, number(id)?, number(attempt)?, query)
         }
+        ["stages", id, attempt, "taskTable"] => {
+            stages::task_table(app, number(id)?, number(attempt)?, query)
+        }
         ["executors"] => executors(app, true),
         ["allexecutors"] => executors(app, false),
         ["allmiscellaneousprocess"] => json(&app.executors()?.processes),
```

- [ ] **Step 5: Run the tests**

Run: `cargo test --workspace`
Expected: PASS, 66 tests

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "feat(api): the task table of a stage page"
```

### Task 8: Download an application's event logs

**Files:**
- Create: `crates/api/src/download.rs`
- Modify: `Cargo.toml`, `crates/api/Cargo.toml`, `crates/api/src/{lib,library,response,server}.rs`, `crates/replay/src/log.rs`
- Test: `crates/api/tests/download.rs`

**Interfaces:**
- Consumes: `EventLog::all_files` from task 1.
- Produces: `/applications/<id>/logs` and `/applications/<id>/<attempt>/logs`; `Download { file_name: String, logs: Vec<EventLog> }` with `check`, `write(&self, output: impl Write) -> Result<()>` and `body(self) -> axum::body::Body`; `Response::download: Option<Download>`; `EventLog::folder: Option<String>`.

The zip file is made while it is sent, because a log can be larger than the memory. When the client goes away, the work stops.

- [ ] **Step 1: Write the failing tests**

`crates/api/tests/download.rs` (new):

```rust
//! The zip file with an application's event logs.
use shs_api::library::Library;
use shs_api::{Response, get};
use shs_replay::limits::Limits;
use std::collections::BTreeMap;
use std::fs;
use std::io::{Cursor, Read};
use std::path::Path;

fn write_log(path: &Path, id: &str, attempt: Option<&str>) {
    let attempt = attempt.map(|attempt| format!(r#","App Attempt ID":"{attempt}""#));
    let attempt = attempt.unwrap_or_default();
    let line = format!(
        r#"{{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"{id}","Timestamp":1,"User":"u"{attempt}}}"#
    );
    fs::write(path, line).unwrap();
}

fn library(dir: &Path) -> Library {
    let logs = dir.join("logs");
    Library::open(&logs, &dir.join("store"), &Limits::default(), |text| panic!("{text}")).unwrap()
}

fn ask(library: &Library, page: &str) -> Response {
    get(library, &format!("/api/v1/applications/{page}/logs"), "")
}

/// The zip file's name, and the size of each entry.
fn unpack(response: Response) -> (String, BTreeMap<String, usize>) {
    assert_eq!((response.status, response.content_type), (200, "application/octet-stream"));
    let download = response.download.unwrap();
    let mut packed = Vec::new();
    download.write(&mut packed).unwrap();
    let mut zip = zip::ZipArchive::new(Cursor::new(packed)).unwrap();
    let mut entries = BTreeMap::new();
    for index in 0..zip.len() {
        let mut entry = zip.by_index(index).unwrap();
        let mut text = Vec::new();
        entry.read_to_end(&mut text).unwrap();
        entries.insert(entry.name().to_owned(), text.len());
    }
    (download.file_name, entries)
}

fn names(entries: &BTreeMap<String, usize>) -> Vec<&str> {
    entries.keys().map(String::as_str).collect()
}

#[test]
fn a_folder_comes_with_all_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("logs/eventlog_v2_app");
    fs::create_dir_all(&log).unwrap();
    write_log(&log.join("events_2_app"), "app", None);
    for name in ["events_1_app", "appstatus_app", ".appstatus_app.crc"] {
        fs::write(log.join(name), "").unwrap();
    }
    let (name, entries) = unpack(ask(&library(dir.path()), "app"));
    assert_eq!(name, "eventLogs-app.zip");
    let expected = ["", "appstatus_app", "events_1_app", "events_2_app"];
    assert_eq!(names(&entries), expected.map(|name| format!("eventlog_v2_app/{name}")));
    let size = fs::metadata(log.join("events_2_app")).unwrap().len();
    assert_eq!(entries["eventlog_v2_app/events_2_app"] as u64, size);
}

#[test]
fn without_an_attempt_all_attempts_come_if_there_is_a_first_one() {
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    fs::create_dir(&logs).unwrap();
    for (file, id, attempt) in [("x_1", "x", "1"), ("x_2", "x", "2"), ("y_2", "y", "2")] {
        write_log(&logs.join(file), id, Some(attempt));
    }
    let library = library(dir.path());
    let (name, entries) = unpack(ask(&library, "x"));
    assert_eq!((name.as_str(), names(&entries)), ("eventLogs-x.zip", vec!["x_1", "x_2"]));
    let (name, entries) = unpack(ask(&library, "x/2"));
    assert_eq!((name.as_str(), names(&entries)), ("eventLogs-x-2.zip", vec!["x_2"]));
    for unknown in ["y", "x/3", "z"] {
        assert_eq!(ask(&library, unknown).status, 404, "{unknown}");
    }
    fs::remove_file(logs.join("x_1")).unwrap();
    assert_eq!(ask(&library, "x/1").status, 404);
    assert_eq!(ask(&library, "x/2").status, 200);
}
```

- [ ] **Step 2: Run the tests to make sure they fail**

Run: `cargo test -p shs-api --test download`
Expected: FAIL to compile, because `Response` has no `download`

- [ ] **Step 3: Remember each log's folder**

`crates/replay/src/log.rs`:

```diff
--- a/crates/replay/src/log.rs
+++ b/crates/replay/src/log.rs
@@ -12,6 +12,8 @@ const IN_PROGRESS: &str = ".inprogress";
 /// A single file, or a folder of `events_<n>_<app>` files.
 #[derive(Debug, Clone, PartialEq)]
 pub struct EventLog {
+    /// The folder's name. `None` for a single file.
+    pub folder: Option<String>,
     /// The files to read, in write order.
     pub files: Vec<PathBuf>,
     /// All files, for a download.
@@ -29,12 +31,14 @@ impl EventLog {
             let files = vec![path.to_owned()];
             let completed = !name(path).trim_end_matches(COMPACTED).ends_with(IN_PROGRESS);
             let modified = modified(path)?;
-            return Ok(Self { all_files: files.clone(), files, completed, modified });
+            return Ok(Self { folder: None, all_files: files.clone(), files, completed, modified });
         }
         let entries =
             std::fs::read_dir(path).with_context(|| format!("open {}", path.display()))?;
         let mut all_files =
             entries.map(|entry| Ok(entry?.path())).collect::<Result<Vec<PathBuf>>>()?;
+        // Hadoop's checksums of local files, which Spark doesn't see.
+        all_files.retain(|path| !(name(path).starts_with('.') && name(path).ends_with(".crc")));
         all_files.sort();
         let status = all_files.iter().find(|path| name(path).starts_with("appstatus_"));
         let status = status.with_context(|| format!("{} has no appstatus file", path.display()))?;
@@ -63,7 +67,8 @@ impl EventLog {
         let last =
             files.last().with_context(|| format!("{} has no event files", path.display()))?;
         let modified = modified(last)?;
-        Ok(Self { files, all_files, completed, modified })
+        let folder = Some(name(path).into_owned());
+        Ok(Self { folder, files, all_files, completed, modified })
     }
 }
 
```

- [ ] **Step 4: Make the zip file, and send it**

`Cargo.toml`:

```diff
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -26,6 +26,8 @@ serde_json = { version = "1", features = ["raw_value", "unbounded_depth"] }
 serde_stacker = "0.1"
 snap = "1"
 tempfile = "3"
+tokio-stream = "0.1"
+zip = { version = "8", default-features = false, features = ["deflate-flate2-zlib-rs"] }
 tokio = { version = "1", features = ["net", "rt-multi-thread"] }
 zstd = "0.13"
 
```

`crates/api/Cargo.toml`:

```diff
--- a/crates/api/Cargo.toml
+++ b/crates/api/Cargo.toml
@@ -16,6 +16,8 @@ serde_json.workspace = true
 shs-format = { path = "../format" }
 shs-replay = { path = "../replay" }
 tokio.workspace = true
+tokio-stream.workspace = true
+zip.workspace = true
 
 [dev-dependencies]
 tempfile.workspace = true
```

`crates/api/src/download.rs` (new):

```rust
//! An application's event logs as a zip file, made while it is sent.
use anyhow::Result;
use axum::body::{Body, Bytes};
use shs_replay::log::EventLog;
use std::fs::File;
use std::io::{BufReader, BufWriter, Write};
use tokio::sync::mpsc::{Sender, channel};
use tokio_stream::wrappers::ReceiverStream;
use zip::ZipWriter;
use zip::write::SimpleFileOptions;

#[derive(Debug, PartialEq)]
pub struct Download {
    pub file_name: String,
    pub logs: Vec<EventLog>,
}

impl Download {
    /// `Err` when a log is gone.
    pub fn check(&self) -> Result<()> {
        for file in self.logs.iter().flat_map(|log| &log.all_files) {
            std::fs::metadata(file)?;
        }
        Ok(())
    }

    /// A folder becomes a folder in the zip file.
    pub fn write(&self, output: impl Write) -> Result<()> {
        let mut zip = ZipWriter::new_stream(output);
        let options = SimpleFileOptions::default().compression_level(Some(1)).large_file(true);
        for log in &self.logs {
            let folder = log.folder.as_ref().map(|name| format!("{name}/"));
            if let Some(folder) = &folder {
                zip.add_directory(folder, SimpleFileOptions::default())?;
            }
            for path in &log.all_files {
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                zip.start_file(
                    format!("{}{name}", folder.as_deref().unwrap_or_default()),
                    options,
                )?;
                std::io::copy(&mut BufReader::with_capacity(1 << 20, File::open(path)?), &mut zip)?;
            }
        }
        zip.finish()?;
        Ok(())
    }

    /// Cut off when a file can't be read, because the status is sent already.
    pub fn body(self) -> Body {
        let (sender, receiver) = channel(4);
        tokio::task::spawn_blocking(move || {
            let mut output = BufWriter::with_capacity(1 << 16, Chunks(sender.clone()));
            if let Err(error) = self.write(&mut output) {
                let _ = sender.blocking_send(Err(std::io::Error::other(error)));
            }
        });
        Body::from_stream(ReceiverStream::new(receiver))
    }
}

/// Fails once the reader has gone, which ends the work.
struct Chunks(Sender<std::io::Result<Bytes>>);

impl Write for Chunks {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let sent = self.0.blocking_send(Ok(Bytes::copy_from_slice(data)));
        sent.map_err(|_| std::io::ErrorKind::BrokenPipe)?;
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
```

`crates/api/src/response.rs`:

```diff
--- a/crates/api/src/response.rs
+++ b/crates/api/src/response.rs
@@ -1,4 +1,5 @@
 //! What a request gives back.
+use crate::download::Download;
 use serde::Serialize;
 
 #[derive(Debug, PartialEq)]
@@ -6,6 +7,8 @@ pub struct Response {
     pub status: u16,
     pub content_type: &'static str,
     pub body: Vec<u8>,
+    /// Sent in place of `body`.
+    pub download: Option<Download>,
 }
 
 /// A request that can't be answered: its status and message.
@@ -21,7 +24,7 @@ pub fn json(value: &impl Serialize) -> Reply {
 
 /// An answer that is JSON already.
 pub fn json_text(body: Vec<u8>) -> Response {
-    Response { status: 200, content_type: "application/json", body }
+    Response { status: 200, content_type: "application/json", body, download: None }
 }
 
 pub fn not_found(message: impl Into<String>) -> Failure {
@@ -38,7 +41,7 @@ pub fn unavailable(message: impl Into<String>) -> Failure {
 
 impl From<Failure> for Response {
     fn from(Failure(status, message): Failure) -> Self {
-        Self { status, content_type: "text/plain", body: message.into_bytes() }
+        Self { status, content_type: "text/plain", body: message.into_bytes(), download: None }
     }
 }
 
```

`crates/api/src/library.rs`:

```diff
--- a/crates/api/src/library.rs
+++ b/crates/api/src/library.rs
@@ -1,8 +1,9 @@
 //! The applications in a folder of event logs, and the history files made from them.
-use crate::app::OpenApp;
+use crate::app::{OpenApp, no_such_app};
 use crate::dates;
+use crate::download::Download;
 use crate::query::Query;
-use crate::response::{Failure, Reply, bad_request, json, not_found};
+use crate::response::{Failure, Reply, Response, bad_request, json, not_found};
 use anyhow::{Context, Result};
 use serde::Serialize;
 use shs_format::json::date;
@@ -18,7 +19,12 @@ use std::path::Path;
 struct Application {
     name: String,
     /// The newest is first.
-    attempts: Vec<OpenApp>,
+    attempts: Vec<Attempt>,
+}
+
+struct Attempt {
+    app: OpenApp,
+    log: EventLog,
 }
 
 pub struct Library {
@@ -65,9 +71,9 @@ impl Library {
                     }
                     let entry = apps.entry(app.info.id.clone()).or_default();
                     entry.name = app.info.name.clone();
-                    entry.attempts.retain(|other| other.info.attempt_id != app.info.attempt_id);
-                    entry.attempts.push(app);
-                    entry.attempts.sort_by_key(|app| Reverse(app.info.start_time));
+                    entry.attempts.retain(|other| other.app.info.attempt_id != app.info.attempt_id);
+                    entry.attempts.push(Attempt { app, log });
+                    entry.attempts.sort_by_key(|attempt| Reverse(attempt.app.info.start_time));
                 }
                 Err(error) => report(&format!("skipped {}: {error:#}", name.to_string_lossy())),
             }
@@ -78,7 +84,8 @@ impl Library {
 
     /// Spark finds an attempt only by its exact ID, and one without an ID only without one.
     pub fn attempt(&self, id: &str, attempt: Option<&str>) -> Option<&OpenApp> {
-        self.apps.get(id)?.attempts.iter().find(|app| app.attempt() == attempt)
+        let mut attempts = self.apps.get(id)?.attempts.iter().map(|attempt| &attempt.app);
+        attempts.find(|app| app.attempt() == attempt)
     }
 
     pub fn len(&self) -> usize {
@@ -96,13 +103,13 @@ impl Library {
             (day(query, "minEndDate", "2010-01-01")?, day(query, "maxEndDate", "3000-01-01")?);
         let limit: Option<i32> = query.number("limit")?;
         let mut apps: Vec<_> = self.apps.iter().collect();
-        apps.sort_by_key(|(id, app)| Reverse((app.attempts[0].info.end_time, *id)));
+        apps.sort_by_key(|(id, app)| Reverse((app.attempts[0].app.info.end_time, *id)));
         let shown = apps.into_iter().filter(|(_, app)| {
             let attempts = &app.attempts;
-            let running = !attempts[0].info.completed;
+            let running = !attempts[0].app.info.completed;
             let status = if running { "RUNNING" } else { "COMPLETED" };
             (statuses.is_empty() || statuses.contains(&status))
-                && attempts.iter().any(|app| {
+                && attempts.iter().any(|Attempt { app, .. }| {
                     let end_fits = match running {
                         true => ended.1 > crate::now(),
                         false => (ended.0..=ended.1).contains(&app.info.end_time),
@@ -125,11 +132,40 @@ impl Library {
         json(&self.attempt_view(&app.info))
     }
 
+    /// The event logs of one attempt, or of all when none is given.
+    pub fn logs(&self, id: &str, attempt: Option<&str>) -> Reply {
+        // Spark takes an application without a plain attempt when it has one with the ID 1.
+        let known = self.attempt(id, attempt).is_some()
+            || (attempt.is_none() && self.attempt(id, Some("1")).is_some());
+        let app = self.apps.get(id).filter(|_| known);
+        let app = app.ok_or_else(|| no_such_app(id, attempt.or(Some("1"))))?;
+        let wanted =
+            app.attempts.iter().filter(|one| attempt.is_none() || one.app.attempt() == attempt);
+        let suffix = attempt.map(|attempt| format!("-{attempt}")).unwrap_or_default();
+        let download = Download {
+            file_name: format!("eventLogs-{id}{suffix}.zip"),
+            logs: wanted.map(|attempt| attempt.log.clone()).collect(),
+        };
+        if download.check().is_err() {
+            return Err(not_found(format!("Event logs are not available for app: {id}.")));
+        }
+        Ok(Response {
+            status: 200,
+            content_type: "application/octet-stream",
+            body: Vec::new(),
+            download: Some(download),
+        })
+    }
+
     fn view<'a>(&'a self, app: &'a Application) -> AppView<'a> {
         AppView {
-            id: &app.attempts[0].info.id,
+            id: &app.attempts[0].app.info.id,
             name: &app.name,
-            attempts: app.attempts.iter().map(|app| self.attempt_view(&app.info)).collect(),
+            attempts: app
+                .attempts
+                .iter()
+                .map(|attempt| self.attempt_view(&attempt.app.info))
+                .collect(),
         }
     }
 
```

`crates/api/src/lib.rs`:

```diff
--- a/crates/api/src/lib.rs
+++ b/crates/api/src/lib.rs
@@ -3,6 +3,7 @@
 mod app;
 mod connect;
 mod dates;
+pub mod download;
 pub mod library;
 mod quantiles;
 mod query;
@@ -53,6 +54,9 @@ fn route(library: &Library, path: &str, query: &Query) -> Reply {
             if let (Some(attempt), []) = (attempt, page) {
                 return library.one_attempt(id, attempt);
             }
+            if page == ["logs"] {
+                return library.logs(id, attempt);
+            }
             let app = library.attempt(id, attempt).ok_or_else(|| app::no_such_app(id, attempt))?;
             app::handle(app, page, path, query)
         }
@@ -60,7 +64,7 @@ fn route(library: &Library, path: &str, query: &Query) -> Reply {
     }
 }
 
-const PAGES: [&str; 11] = [
+const PAGES: [&str; 12] = [
     "jobs",
     "stages",
     "executors",
@@ -72,6 +76,7 @@ const PAGES: [&str; 11] = [
     "threads",
     "sql",
     "connect",
+    "logs",
 ];
 
 /// Milliseconds since 1970.
```

`crates/api/src/server.rs`:

```diff
--- a/crates/api/src/server.rs
+++ b/crates/api/src/server.rs
@@ -4,7 +4,7 @@ use anyhow::{Context, Result};
 use axum::Router;
 use axum::extract::State;
 use axum::http::{StatusCode, Uri, header};
-use axum::response::IntoResponse;
+use axum::response::{IntoResponse, Response as HttpResponse};
 use std::sync::Arc;
 use tokio::net::TcpListener;
 
@@ -14,16 +14,21 @@ pub async fn serve(listener: TcpListener, library: Library) -> Result<()> {
     axum::serve(listener, router).await.context("serve")
 }
 
-async fn answer(State(library): State<Arc<Library>>, uri: Uri) -> impl IntoResponse {
+async fn answer(State(library): State<Arc<Library>>, uri: Uri) -> HttpResponse {
     let work = move || crate::get(&library, uri.path(), uri.query().unwrap_or_default());
     // Reading a large stage takes a while, so it must not hold up other requests.
     match tokio::task::spawn_blocking(work).await {
         Ok(response) => {
             let status = StatusCode::from_u16(response.status).expect("a valid status");
-            (status, [(header::CONTENT_TYPE, response.content_type)], response.body)
-        }
-        Err(_) => {
-            (StatusCode::INTERNAL_SERVER_ERROR, [(header::CONTENT_TYPE, "text/plain")], vec![])
+            let content_type = [(header::CONTENT_TYPE, response.content_type)];
+            let Some(download) = response.download else {
+                return (status, content_type, response.body).into_response();
+            };
+            let disposition = format!("attachment; filename={}", download.file_name);
+            let disposition = [(header::CONTENT_DISPOSITION, disposition)];
+            (status, content_type, disposition, download.body()).into_response()
         }
+        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, [(header::CONTENT_TYPE, "text/plain")], "")
+            .into_response(),
     }
 }
```

- [ ] **Step 5: Run the tests**

Run: `cargo test --workspace`
Expected: PASS, 68 tests

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "feat(api): download an application's event logs"
```

### Task 9: Compare everything with a running Spark 4.4 server

**Files:**
- Modify: `tools/compare_api.py`, `README.md`

**Interfaces:**
- Consumes: `shs --properties-file <file> serve <logs> <store> <address>`, and the logs in `crates/api/tests`.
- Produces: `tools/compare_api.py SPARK_URL OUR_URL`, which now also asks for SQL queries, Spark Connect, the task table and the log download.

The saved answers cover a part of the requests. This asks both servers for everything.

- [ ] **Step 1: Ask for the new paths**

`tools/compare_api.py`:

```diff
--- a/tools/compare_api.py
+++ b/tools/compare_api.py
@@ -1,10 +1,14 @@
 """Asks two history servers for everything in Spark's REST API and lists each difference.
 Usage: compare_api.py SPARK_URL OUR_URL, such as http://127.0.0.1:18080 http://127.0.0.1:18081"""
+import base64
 import collections
+import io
 import json
 import sys
 import urllib.error
+import urllib.parse
 import urllib.request
+import zipfile
 from concurrent.futures import ThreadPoolExecutor
 
 spark, ours = (url.rstrip("/") + "/api/v1/" for url in sys.argv[1:3])
@@ -14,6 +18,10 @@ QUANTILES = "quantiles=0.0,0.01,0.33,0.5,0.99,1.0"
 def get(url):
     try:
         with urllib.request.urlopen(url, timeout=60) as response:
+            if response.headers["Content-Type"] == "application/octet-stream":
+                files = zipfile.ZipFile(io.BytesIO(response.read())).infolist()
+                files = {file.filename: [file.file_size, file.CRC] for file in files}
+                return response.status, {"name": response.headers["Content-Disposition"], "files": files}
             return response.status, json.loads(response.read())
     except urllib.error.HTTPError as error:
         return error.code, error.read().decode(errors="replace")
@@ -21,7 +29,17 @@ def get(url):
 
 def differences(at, a, b):
     if type(a) is dict and type(b) is dict:
+        # Something that has not ended lasts until now, which is not the same for both servers.
+        running = a.get("status") == "RUNNING" or a.get("runningQueries") or 0 in (a.get("finishTimestamp"), a.get("closeTimestamp"))
+        # Spark's server reads a log that is still growing at other times than ours.
+        growing = a.get("completed") is False
         for key in sorted(a.keys() | b.keys()):
+            if growing and key.startswith("lastUpdated") or a.get("activeTasks") and key == "totalDuration":
+                continue
+            if running and key in ("duration", "averageDuration", "executionTime", "totalTime") and abs(a[key] - b[key]) < 60_000:
+                continue
+            if a.get("id") == "driver" and key == "totalDuration" and abs(a[key] - b[key]) < 1000:
+                continue  # the same for the driver of a running application
             if key not in b:
                 yield f"{at}.{key}", a[key], "(missing)"
             elif key not in a:
@@ -44,18 +62,70 @@ def stage_paths(base, stage):
     yield from (f"{attempt}/taskSummary", f"{attempt}/taskSummary?{QUANTILES}")
     yield f"{attempt}/taskList"
     yield f"{attempt}/taskList?length=100000"
+    yield from table_paths(attempt)
     for sort in ("ID", "runtime", "-runtime", "DECREASING_RUNTIME"):
         for status in ("", "&status=failed", "&status=success&status=killed"):
             yield f"{attempt}/taskList?sortBy={sort}{status}"
             yield f"{attempt}/taskList?sortBy={sort}{status}&offset=3&length=5"
 
 
+COLUMNS = """ID;Index;Attempt;Status;Locality Level;Executor ID;Host;Launch Time;Duration;Scheduler Delay
+Task Deserialization Time;GC Time;Result Serialization Time;Getting Result Time;Peak Execution Memory
+Accumulators;Input Size / Records;Output Size / Records;Shuffle Read Fetch Wait Time
+Shuffle Read Size / Records;Shuffle Remote Reads;Shuffle Write Time;Shuffle Write Size / Records
+Spill (Memory);Spill (Disk);Errors;Logs;Nonsense""".replace("\n", ";").split(";")
+
+
+def table_paths(attempt):
+    def path(**values):
+        names = {"column": "columnNameToSort", "order": "order[0][dir]", "search": "search[value]"}
+        values = {"numTasks": 1000, "column": "Index", "order": "asc", "start": 0, "length": 20} | values
+        values = {names.get(name, name): value for name, value in values.items() if value is not None}
+        return f"{attempt}/taskTable?{urllib.parse.urlencode(values)}"
+
+    yield from (path(column=column, order=order) for column in COLUMNS for order in ("asc", "desc"))
+    for text in "1 d 0.1 ms success any false 201 kib gmt utc mon exception nothing".split():
+        yield path(search=text, start=1, length=3)
+    yield from (path(**{name: value}) for name in ("numTasks", "column", "order", "start", "length") for value in (None, "x"))
+    yield from (path(length=0), path(length=-1), path(start=3), path(search="s", length=-1), path(search="s", start=9999))
+
+
+def sql_paths(base):
+    yield from (f"{base}/sql", f"{base}/sql?details=false&planDescription=false")
+    yield from (f"{base}/sql?offset=1&length=3", f"{base}/sql?offset=-1&length=2", f"{base}/sql/x")
+    yield from (f"{base}/sql/{query}" for query in (*range(30), 999999, 99999999999999999999))
+    table = f"{base}/sql/sqlTable"
+    yield from (table, f"{table}?draw=3&start=1&length=2", f"{table}?length=-1&start=1", f"{table}?draw=x")
+    yield from (f"{table}?{name}=x" for name in ("start", "length", "groupSubExecution"))
+    for text in ("count", "COMPLETED", "fail", "1", "nothing"):
+        yield f"{table}?search%5Bvalue%5D={text}"
+        yield f"{table}?search[value]={text}&groupSubExecution=false&status=completed"
+    columns = "id status description submissionTime duration totalTaskTime other".split()
+    names = "&".join(f"columns[{index}][name]={name}" for index, name in enumerate(columns))
+    for index in range(len(columns)):
+        for more in ("", "&order[0][dir]=asc", "&order[0][dir]=desc&groupSubExecution=false&length=50"):
+            yield f"{table}?{names}&order[0][column]={index}{more}"
+
+
+def connect_paths(base):
+    connect = f"{base}/connect"
+    for kind in ("sessions", "operations"):
+        yield from (f"{connect}/{kind}", f"{connect}/{kind}?offset=1&length=2", f"{connect}/{kind}?length=x")
+    yield from (f"{connect}/sessions/x", f"{connect}/sessions/x?userId=", f"{connect}/sessions/x?userId=*")
+    yield from (f"{connect}/operations/detail", f"{connect}/operations/detail?jobTag=x", connect)
+    for session in get(f"{spark}{connect}/sessions")[1]:
+        user = base64.urlsafe_b64encode(session["userId"].encode()).decode()
+        yield from (f"{connect}/sessions/{session['sessionId']}?userId={text}" for text in (user, user.rstrip("=")))
+    for operation in get(f"{spark}{connect}/operations")[1]:
+        yield f"{connect}/operations/detail?jobTag={urllib.parse.quote(operation['jobTag'])}"
+
+
 def app_paths(app, attempt):
     base = f"applications/{app['id']}"
     if "attemptId" in attempt:
         base += f"/{attempt['attemptId']}"
         yield base
-    pages = "jobs stages executors allexecutors allmiscellaneousprocess storage/rdd environment holdstatus"
+    pages = "jobs stages executors allexecutors allmiscellaneousprocess storage/rdd environment holdstatus logs"
     yield from (f"{base}/{page}" for page in pages.split())
     yield from (f"{base}/jobs?status={status}" for status in ("running", "succeeded", "failed", "nonsense"))
     for status in ("active", "complete", "failed", "pending", "skipped", "nonsense"):
@@ -67,17 +137,19 @@ def app_paths(app, attempt):
     yield from (f"{base}/jobs/{job['jobId']}" for job in get(f"{spark}{base}/jobs")[1])
     for stage in get(f"{spark}{base}/stages")[1]:
         yield from stage_paths(base, stage)
+    yield from sql_paths(base)
+    yield from connect_paths(base)
     for rdd in range(60):
         yield f"{base}/storage/rdd/{rdd}"
 
 
 def all_paths():
-    yield from ("applications", "applications?status=running", "applications?limit=2", "applications/nonsense")
+    yield from ("applications", "applications?status=running", "applications?limit=2", "applications/nonsense", "applications/nonsense/logs")
     yield from (f"applications?{name}=2018-01-09" for name in ("minDate", "maxDate", "minEndDate", "maxEndDate"))
     yield "applications?minDate=yesterday"
     for app in get(f"{spark}applications")[1]:
         yield f"applications/{app['id']}"
-        yield from (f"applications/{app['id']}/{page}" for page in ("jobs", "77"))
+        yield from (f"applications/{app['id']}/{page}" for page in ("jobs", "77", "logs", "77/logs"))
         for attempt in app["attempts"]:
             yield from app_paths(app, attempt)
 
@@ -86,7 +158,7 @@ def compare(path):
     (a, a_body), (b, b_body) = get(spark + path), get(ours + path)
     if a != b:
         return path, [("status", a, b)]
-    if a == 404 and a_body.startswith("<html"):
+    if a >= 400 and a_body.startswith("<html"):
         return path, []  # the web framework's own page
     return path, list(differences("", a_body, b_body))
 
```

- [ ] **Step 2: Describe what works now**

`README.md`:

````diff
--- a/README.md
+++ b/README.md
@@ -2,10 +2,10 @@
 
 The goal is a fast history server for Apache Spark, written in Rust. It will convert each event log once into a small indexed file, then serve Spark's UI from that file without replaying the log.
 
-There is no UI yet. These parts work, for plain and zstd event logs on local disk:
+There is no UI yet. These parts work, for event logs on local disk in every compression that Spark has:
 
-- converting a finished job's event log
-- serving Spark's REST API at `/api/v1`, with the same answers as Spark's history server, apart from SQL, streaming and the raw log download
+- converting an event log, also one that was cut off when its job died
+- serving Spark's REST API at `/api/v1`, with the same answers as Spark's history server
 
 ```bash
 cargo build --release
@@ -16,6 +16,9 @@ cargo build --release
 
 `bench` times opening the converted job and sorting its largest stage. See the [speed and size results](bench/README.md). `serve` converts the logs in a folder and listens on `127.0.0.1:18080`, unless you give another address.
 
+Spark shows only the newest jobs, stages, tasks and queries. We keep every row in the file and leave the same ones out. If your history server has its own limits, such as `spark.ui.retainedJobs`, put `--properties-file <file>` before the command, with the same file that you give to Spark.
+
 - [Design](docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md)
 - [Plan 1: file format and speed test](docs/superpowers/plans/2026-12-24-history-file-format-and-speed-test.md)
 - [Plan 2: replay rules and REST API](docs/superpowers/plans/2026-12-24-replay-rules-and-rest-api.md)
+- [Plan 3: SQL, streaming and limits](docs/superpowers/plans/2026-12-24-sql-streaming-and-limits.md)
````

- [ ] **Step 3: Build Spark from the pinned commit**

This needs Java 17, about 10 GB of disk, and about an hour. Don't use `-Dmaven.test.skip`, because some modules need the test classes of others. The trial used a server from the same commit, but built it in smaller steps.

```bash
git clone https://github.com/apache/spark /tmp/shs-spark44 && cd /tmp/shs-spark44
git checkout 972cdf7a && ./build/mvn -DskipTests -Phive -Phive-thriftserver package
```

- [ ] **Step 4: Compare the logs with SQL, streaming and Connect**

Start both servers with the same settings, wait until each lists its applications, and compare. Do it once with an empty `limits.conf`, and once with the one from the tests.

```bash
cd <the repository> && cargo build --release
logs=$PWD/crates/api/tests/live/logs
cp crates/api/tests/live/limits.conf /tmp/limits.conf # or: : > /tmp/limits.conf
(cat /tmp/limits.conf; echo "spark.history.fs.logDirectory $logs"; echo "spark.history.ui.port 18090") > /tmp/spark-history.conf
SPARK_HOME=/tmp/shs-spark44 /tmp/shs-spark44/bin/spark-class org.apache.spark.deploy.history.HistoryServer --properties-file /tmp/spark-history.conf &
rm -rf /tmp/shs-store && ./target/release/shs --properties-file /tmp/limits.conf serve $logs /tmp/shs-store 127.0.0.1:18091 &
python3 tools/compare_api.py http://127.0.0.1:18090 http://127.0.0.1:18091
```

Expected: "19363 requests, 0 with differences {}" without limits, and "6218 requests, 0 with differences {}" with them

- [ ] **Step 5: Compare Spark's sample logs**

Put the logs of both other test folders in one, and compare them in the same way, with an empty `limits.conf`:

```bash
mkdir -p /tmp/shs-logs && cp -r crates/api/tests/spark/logs/. crates/api/tests/rules/logs/. /tmp/shs-logs/
```

Expected: "11685 requests, 0 with differences {}"

- [ ] **Step 6: Check the speed**

Make the 33.9 GB log with the commands in `bench/README.md`, and convert it:

```bash
./target/release/shs convert /tmp/shs-large/eventlog_v2_app-bigbench-0001 /tmp/shs-out-large
```

Expected: well under 423 s, and `app.shs` under 779 MB. In the trial it took 50.1 s on 4 cores while other programs ran, wrote 125.0 MB, and used 97 MB of memory. Update the numbers in `bench/README.md` with a run on a quiet machine.

- [ ] **Step 7: Run all checks and commit**

Run: `cargo test --workspace`
Expected: PASS, 68 tests

Run: `cargo clippy --workspace --all-targets -- -D warnings`
Expected: no warnings

```bash
git add -A && git commit -m "test: compare SQL, Connect, task tables and log downloads with Spark 4.4"
```
