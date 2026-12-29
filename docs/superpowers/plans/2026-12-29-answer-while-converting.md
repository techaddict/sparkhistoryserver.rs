# Answer While Converting Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `shs serve` answers right after it starts and converts event logs meanwhile. It picks up new, changed, renamed and deleted logs without a restart, shows how far a conversion is, and has Spark's server log page.

**Architecture:** A `Keeper` looks at the folder of event logs every 10 seconds and puts new logs in a `Queue`. A few threads convert them. After each step the keeper gives out a new `Library`, a picture of all applications that never changes, so a request is never held up by the work. A page for a job that isn't converted yet moves its log to the front of the queue and shows a progress page.

```mermaid
flowchart LR
    logs["Folder of event logs"] -- "looks every 10 s,<br/>reads the start of each new log" --> keeper["Keeper"]
    plugin["Folder of the Spark plugin"] -- "looks every 10 s" --> keeper
    keeper -- "new and changed logs" --> queue["Queue"]
    queue -- "newest first" --> convert["2 threads,<br/>4 with S3 or HDFS"]
    queue -- "what someone opened" --> asked["1 more thread"]
    convert --> files["History files"]
    asked --> files
    files --> library["Library: a picture of all jobs"]
    keeper --> library
    library --> pages["Pages and REST API"]
    pages -. "job isn't converted yet" .-> queue
```

**Tech Stack:** Rust (edition 2024), as before. `flate2` is now also used by `shs-web`, for server logs that end in `.gz`. No other new crate.

**Spec:** [`docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md`](../specs/2026-12-23-fast-spark-history-server-design.md). This plan changes four rows of its tables, about what differs from Spark and what happens without storage.

## How it behaves

- **First start.** The server listens before it looks at any log. The first look reads the start of each log, at most 256 KB, and lists the job with its name, user and version. Then the logs of jobs that have ended are converted, the newest first. A huge log keeps one of the threads busy, and the others go on.
- **Opening a job that isn't ready.** Its log comes next, on a thread that is kept for this. The page waits up to a second, which is enough for most logs. After that it shows how many logs come first, or how much of the log was read, and loads itself again. A REST request waits until the job is ready, as with Spark. When the job can't be converted, the page says why.
- **Running jobs.** Their logs grow all the time, so they are converted again only when someone opens the job. The page waits up to a second for that. For a log over 32 MB it doesn't wait: it shows the older state at once and the new one later. Such a log also gets a pause of five times its last conversion before the next one.
- **Deleted logs.** The job stays, because its history file is still there. Spark forgets the job. Deleting the job's folder in the folder for history files removes it, or converts the log again when that still exists.
- **Storage that doesn't answer.** The server says so once, keeps showing what it has, and goes on when the storage is back. One bad log holds up no other.
- **Stopping.** SIGTERM and Ctrl-C end the server at once. A conversion that was cut off starts again the next time.

## Global Constraints

- The behavior to match is Spark `branch-4.4` at commit `972cdf7a`.
- "For any existing eventlogs we should be able to load them once, and right away serve the ui and going fwd we use our intermediate implementation for that app."
- No request may wait for the conversion of a job that it doesn't ask for.
- The server never changes or deletes an event log, or what the plugin wrote.
- "We keep every row and mark the ones Spark would drop."
- "Spark's JavaScript, CSS and images are used unchanged, with their Apache 2.0 notices."
- License: Apache-2.0. The server still builds without `protoc`, Node, Java or Maven.
- Before each commit: `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass.

## How to read the code blocks

A path marked "(new)" is followed by the whole file. Every other path is followed by a diff against the state after the task before. Save the diff to a file and run `git apply <file>`, or make the edits by hand. `Cargo.lock` is not shown: cargo updates it on the next build, and it is part of the commits of tasks 3 and 5.

The code was tried out as a whole before this plan was split into tasks. We ran all tests and clippy after each task, and they pass.

## What this plan leaves out

| Plan | Delivers | Done when |
| --- | --- | --- |
| 1 to 6 (done) | File format, the whole replay, REST API, all pages of an application, the Spark plugin, S3 and HDFS | the comparisons find no difference that is not listed |
| 7 (this one) | Conversion in the background, the progress page, new event logs while running, the server log page | the server answers while it converts |
| 8 | Full match run, the targets, and deleting event logs that were converted | 100% match, apart from the reviewed list |

Deleting event logs automatically is in the spec, off by default, but was in no plan until now. It deletes the only original, so it should come after the full match run, in plan 8.

What we measured with the trial code, on one machine with 4 cores. The numbers of the finished program are in the section "Results" at the end:

| Test | Result |
| --- | --- |
| 5,000 logs (665 MB), first start | answers after 0.3 s, all ready after 5.9 s, 81 MB of memory. Before, nothing answered for 10.6 s. |
| The home page and the list of jobs meanwhile | about 1 ms, and 11 to 16 ms |
| The same 5,000 jobs, started again | ready after 0.8 s with 97 MB of memory, which was 266 MB before |
| A log of 34 GB while the server runs | ready after 30 s, and after 46 s in one run with other work on the machine. 129 to 132 MB of memory |
| Pages of another job meanwhile | 0.4 to 8 ms |
| A REST request for the 34 GB job meanwhile | waits, then gets its answer |
| 19 changes to the logs with both servers running: new, growing, renamed, rolled, compacted, broken and deleted logs | the same as Spark 4.4 after each one, except for the deleted log. One more case, a compacted file that makes the log smaller, differs as listed below. |
| Server log page, 88 pages | the same |
| 2,350 pages of 4 applications | 44 differences, all of the two kinds from the plans before |
| 19,363 REST requests | the same |
| 1,000 logs on S3 | ready after 3.8 s. New, renamed and deleted logs are picked up. |
| S3 away for about 30 s | reported once, then it goes on. A waiting REST request got an error 503 after 26 s. |
| HDFS, 18 logs | new, growing and renamed logs are picked up |
| Random changes to the logs while 4 clients read, with `kill -9` in between, 4 runs | 264,000 requests without a server error. At the end each server showed the same as a new one. |
| Progress page and server log page in Chromium | the job appears by itself, "Load More" and "Load New" work, and the console has no errors |

S3 was MinIO, and HDFS had one name node and one data node. Amazon's S3 and a high-availability HDFS are not tried yet.

What differs from Spark:

- A job is listed before its log is converted. Until then its end is the time of the log, and "Last Updated" too.
- A job stays when its log is deleted.
- When a compacted file makes a log smaller, Spark keeps showing the old state until the log is larger again. We show the new state.
- When the part of a server log that is shown starts or ends inside a letter of several bytes, Spark shows an error. We show the rest.
- One answer of the server log page has at most 16 MB.
- Without `SPARK_LOG_DIR` and a `logs` folder, Spark's server log page has an error. Ours shows the last messages of the server.

Limits that we accept:

- `serve` takes one folder of event logs. Spark 4.4 takes a list, separated by commas.
- Spark can delete old logs by itself (`spark.history.fs.cleaner.enabled`). Our server doesn't. Its own history files stay too, until someone deletes them.
- A log that grew is read again from its start. For a job of 34 GB that takes 30 s each time, and the older state is shown meanwhile. The Spark plugin has no such delay.

## File Structure

| File | Purpose |
| --- | --- |
| `crates/replay/src/convert.rs`, `crates/replay/src/log.rs`, `crates/format/src/place.rs` | Changed: the start of a log can be read without the rest, and a conversion counts what it has read |
| `crates/replay/src/properties.rs` | Changed: settings with a time, such as `10s` |
| `crates/api/src/queue.rs` | Which log comes next, and how far each one is |
| `crates/api/src/keeper.rs` | Looks for logs, converts them, and gives out the newest `Library` |
| `crates/api/src/library.rs` | Changed: only the picture of all jobs and the answers from it |
| `crates/api/src/written.rs` | Moved out of `library.rs`: the files of the Spark plugin |
| `crates/api/src/many.rs` | Moved out of `library.rs`: many requests to the storage at once |
| `crates/api/src/messages.rs` | The last messages of the server, for the server log page |
| `crates/web/src/server.rs` | Changed: waits for a job that isn't ready, for a short time or until it is |
| `crates/web/src/pages/waiting.rs` | The progress page |
| `crates/web/src/log_page.rs` | The server log page, `/logPage` and `/log` |
| `crates/web/src/pages/home.rs` | Changed: how many logs are still in work, and which can't be converted |
| `crates/cli/src/main.rs` | Changed: listens first, starts the threads, and ends on a signal |
| `tools/compare_live.py` | Changes logs while Spark's server and ours run, and compares them after each step |

---

### Task 1: Read the start of a log, and count what was read

**Files:**
- Modify: `crates/format/src/place.rs`
- Modify: `crates/replay/src/convert.rs`
- Modify: `crates/replay/src/log.rs`
- Modify: `crates/replay/src/properties.rs`
- Modify: `crates/replay/tests/properties.rs`
- Create: `crates/replay/tests/start.rs`

**Interfaces:**
- Consumes: `Place`, `Entry`, `EventLog::find` and `convert` as they are
- Produces: `Place::start(&self, most: u64)`, the first bytes of a file; `EventLog::file(path, &Entry)` and `EventLog::folder(path, files) -> Result<EventLog>`, which make a log from a listing without asking the storage again; `read_start(&EventLog) -> Result<Option<App>>`; `convert_counted(&EventLog, out_dir, &Limits, &Arc<AtomicU64>) -> Result<Stats>`; `Properties::time(name, default: Duration) -> Result<Duration>`

- [ ] **Step 1: Write the tests**

`crates/replay/tests/properties.rs`:

````diff
--- a/crates/replay/tests/properties.rs
+++ b/crates/replay/tests/properties.rs
@@ -1,4 +1,5 @@
 use shs_replay::properties::Properties;
+use std::time::Duration;
 
 /// Java 21 reads the same from these files.
 #[test]
@@ -29,3 +30,13 @@ fn reads_values_like_spark() {
     assert_eq!(error, "c is \"maybe\"");
     assert!(settings.number("c", 1).is_err());
 }
+
+#[test]
+fn a_time_can_have_a_unit() {
+    let settings = "a 10s\nb 3\nc 250MS\nd 2min\ne 1h\nf 5 s\ng -1\nh 1w\ni 1d\n";
+    let settings = Properties::parse(settings).unwrap();
+    let time = |name| settings.time(name, Duration::from_secs(7)).ok().map(|time| time.as_millis());
+    let times = ["a", "b", "c", "d", "e", "i", "none"].map(time);
+    assert_eq!(times, [10_000, 3000, 250, 120_000, 3_600_000, 86_400_000, 7000].map(Some));
+    assert_eq!(["f", "g", "h"].map(time), [None; 3]);
+}
````

`crates/replay/tests/start.rs` (new):

````rust
//! What is known of a log before it is converted, and how far a conversion is.
#[path = "../../format/tests/common/mod.rs"]
mod common;

use common::Fake;
use shs_format::place::Place;
use shs_replay::convert::{convert_counted, read_start};
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const VERSION: &str = r#"{"Event":"SparkListenerLogStart","Spark Version":"3.5.1"}
"#;
const START: &str = r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"app","Timestamp":7,"User":"u","App Attempt ID":"2"}
"#;

fn environment(size: usize) -> String {
    let value = "x".repeat(size);
    let event = r#"{"Event":"SparkListenerEnvironmentUpdate","Spark Properties":{"a":"VALUE"}}"#;
    event.replace("VALUE", &value) + "\n"
}

#[test]
fn the_start_of_a_log_names_its_application() {
    let dir = tempfile::tempdir().unwrap();
    let start = |name: &str, text: &[u8]| {
        fs::write(dir.path().join(name), text).unwrap();
        let app = read_start(&EventLog::find(&dir.path().join(name)).unwrap()).unwrap();
        app.map(|app| (app.id, app.attempt_id, app.start_time, app.app_spark_version))
    };
    let app = Some(("app".to_owned(), Some("2".to_owned()), 7, "3.5.1".to_owned()));
    let text = [VERSION, &environment(100_000), START, &environment(9)].concat();
    assert_eq!(start("whole", text.as_bytes()), app);
    // It is a small part of a compressed log, which can also be cut off anywhere.
    let long = [&*text, &environment(300_000)].concat();
    let packed = zstd::encode_all(long.as_bytes(), 1).unwrap();
    assert_eq!(start("packed.zstd", &packed), app);
    let half = VERSION.len() + 100_000 + 150;
    for text in ["", "{", VERSION, &text[..half], "not a log\n"] {
        assert_eq!(start("none", text.as_bytes()), None);
    }
    let long = [VERSION, &environment(300_000), START].concat();
    assert_eq!(start("too far", long.as_bytes()), None);
}

#[test]
fn the_start_is_one_small_read_on_other_storage() {
    let (fake, base) = Fake::new();
    fs::write(fake.dir.path().join("app"), [VERSION, START, &environment(900_000)].concat())
        .unwrap();
    let log = EventLog::find(base.join("app")).unwrap();
    fake.asked.lock().unwrap().clear();
    assert_eq!(read_start(&log).unwrap().unwrap().id, "app");
    assert_eq!(*fake.asked.lock().unwrap(), ["entry /app", "read /app"]);
    fs::write(fake.dir.path().join("empty"), "").unwrap();
    assert!(read_start(&EventLog::find(base.join("empty")).unwrap()).unwrap().is_none());
}

/// Of the files as they are stored, as only their size is known before.
#[test]
fn a_conversion_counts_what_it_reads() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("eventlog_v2_app");
    fs::create_dir(&folder).unwrap();
    fs::write(folder.join("appstatus_app"), "").unwrap();
    fs::write(folder.join("events_1_app"), [VERSION, START].concat()).unwrap();
    let packed = zstd::encode_all(environment(9_000_000).as_bytes(), 1).unwrap();
    fs::write(folder.join("events_2_app.zstd"), packed).unwrap();
    let log = EventLog::find(Place::from(&folder)).unwrap();
    let read = Arc::new(AtomicU64::new(0));
    convert_counted(&log, &dir.path().join("out"), &Limits::default(), &read).unwrap();
    assert_eq!(read.load(Ordering::Relaxed), log.size);
}
````

- [ ] **Step 2: See them fail**

Run: `cargo test -p shs-replay --test start`
Expected: it doesn't compile, because there is no `read_start`

- [ ] **Step 3: Write the code**

`crates/format/src/place.rs`:

````diff
--- a/crates/format/src/place.rs
+++ b/crates/format/src/place.rs
@@ -157,6 +157,23 @@ impl Place {
         opened.with_context(|| format!("open {self}"))
     }
 
+    /// Reads no more than the first `most` bytes of a file.
+    pub fn start(&self, most: u64) -> Result<Vec<u8>> {
+        if let Some(remote) = &self.remote {
+            let entry = self.entry()?.with_context(|| format!("{self} is gone"))?;
+            let len = entry.size.min(most) as usize;
+            return match len {
+                0 => Ok(Vec::new()),
+                len => remote.read(&self.text(), &entry, 0, len),
+            }
+            .with_context(|| format!("read {self}"));
+        }
+        let mut bytes = Vec::new();
+        let read = self.open()?.take(most).read_to_end(&mut bytes);
+        read.with_context(|| format!("read {self}"))?;
+        Ok(bytes)
+    }
+
     /// Copies a file from the disk to other storage. Others see it when it is complete, or not at
     /// all.
     pub fn put(&self, from: &Path) -> Result<()> {
````

`crates/replay/src/convert.rs`:

````diff
--- a/crates/replay/src/convert.rs
+++ b/crates/replay/src/convert.rs
@@ -8,9 +8,11 @@ use rayon::prelude::*;
 use serde_json::error::Category;
 use shs_format::container::Writer;
 use shs_format::place::Place;
+use shs_format::proto::App;
 use std::io::Read;
 use std::path::Path;
 use std::sync::Arc;
+use std::sync::atomic::AtomicU64;
 use std::sync::mpsc::{SyncSender, sync_channel};
 
 const CHUNK_BYTES: usize = 4 << 20;
@@ -19,6 +21,10 @@ const MAX_LINE_BYTES: usize = 256 << 20;
 /// `spark.history.fs.endEventReparseChunkSize`. Spark takes it off the size of the file on disk,
 /// also when that is compressed.
 const LIST_TAIL_BYTES: u64 = 1 << 20;
+/// How much of a log is read to find the start of its application, and how much text that may give.
+/// Only the environment comes before it.
+const START_BYTES: u64 = 1 << 18;
+const START_TEXT: u64 = 1 << 23;
 /// The events that Spark reads for its list of applications.
 const LISTED: [&[u8]; 4] =
     [b"ApplicationStart\"", b"ApplicationEnd\"", b"LogStart\"", b"EnvironmentUpdate\","];
@@ -38,8 +44,18 @@ pub(crate) struct Chunk {
     pub text: Vec<u8>,
 }
 
-/// A reader, the parsers and this thread each work ahead of the next, a few chunks at most.
 pub fn convert(log: &EventLog, out_dir: &Path, limits: &Limits) -> Result<Stats> {
+    convert_counted(log, out_dir, limits, &Arc::default())
+}
+
+/// Also counts how many bytes of the log's files were read. A reader, the parsers and this thread
+/// each work ahead of the next, a few chunks at most.
+pub fn convert_counted(
+    log: &EventLog,
+    out_dir: &Path,
+    limits: &Limits,
+    read: &Arc<AtomicU64>,
+) -> Result<Stats> {
     let mut writer = Writer::create(out_dir)?;
     let mut state = State::new(log, limits.clone());
     let mut stats = Stats::default();
@@ -50,7 +66,7 @@ pub fn convert(log: &EventLog, out_dir: &Path, limits: &Limits) -> Result<Stats>
     std::thread::scope(|scope| -> Result<()> {
         scope.spawn(move || {
             for file in &log.files {
-                if let Err(error) = read_file(file, !log.completed, &send_chunk) {
+                if let Err(error) = read_file(file, !log.completed, read, &send_chunk) {
                     // The receiver only goes away after its own error, which is reported instead.
                     let _ = send_chunk.send(Err(error));
                     return;
@@ -128,6 +144,38 @@ pub fn convert(log: &EventLog, out_dir: &Path, limits: &Limits) -> Result<Stats>
     Ok(stats)
 }
 
+/// What the start of a log says about its application. `None` when that is not there.
+pub fn read_start(log: &EventLog) -> Result<Option<App>> {
+    let Some(first) = log.files.first() else { return Ok(None) };
+    let input = log::open_start(first, START_BYTES)?;
+    let mut text = Vec::new();
+    // The last line can be cut off.
+    input.take(START_TEXT).read_to_end(&mut text)?;
+    let whole = text.iter().rposition(|&byte| byte == b'\n').map_or(0, |end| end + 1);
+    text.truncate(whole);
+    let mut version = String::new();
+    for line in String::from_utf8_lossy(&text).lines() {
+        match parse(line) {
+            Ok(Some(Event::LogStart(start))) => version = start.version,
+            Ok(Some(Event::AppStart(start))) => {
+                let Some(id) = start.id.filter(|id| !id.is_empty()) else { break };
+                return Ok(Some(App {
+                    id,
+                    name: start.name,
+                    attempt_id: start.attempt,
+                    start_time: start.time,
+                    spark_user: start.user,
+                    app_spark_version: version,
+                    ..Default::default()
+                }));
+            }
+            Ok(_) => {}
+            Err(_) => break,
+        }
+    }
+    Ok(None)
+}
+
 /// Finds the application's end as Spark does for its list of applications: near the end of the last
 /// file, or else by reading the whole log.
 fn find_end(log: &EventLog) -> Result<Option<AppEnd>> {
@@ -171,9 +219,14 @@ fn last_end(path: &Place, skip: u64, end: &mut Option<AppEnd>) -> Result<bool> {
     Ok(true)
 }
 
-fn read_file(path: &Place, cut_off_is_end: bool, send: &SyncSender<Result<Chunk>>) -> Result<()> {
+fn read_file(
+    path: &Place,
+    cut_off_is_end: bool,
+    read: &Arc<AtomicU64>,
+    send: &SyncSender<Result<Chunk>>,
+) -> Result<()> {
     let path = Arc::new(path.clone());
-    let mut input = log::open(&path, cut_off_is_end)?;
+    let mut input = log::open_counted(&path, cut_off_is_end, read)?;
     let mut carry = Vec::new();
     loop {
         let mut text = Vec::with_capacity(CHUNK_BYTES + (64 << 10));
````

`crates/replay/src/log.rs`:

````diff
--- a/crates/replay/src/log.rs
+++ b/crates/replay/src/log.rs
@@ -2,7 +2,9 @@
 use crate::codecs::Blocks;
 use anyhow::{Context, Result, bail, ensure};
 use shs_format::place::{Entry, Place};
-use std::io::{BufReader, ErrorKind, Read};
+use std::io::{BufReader, Cursor, ErrorKind, Read};
+use std::sync::Arc;
+use std::sync::atomic::{AtomicU64, Ordering};
 
 const COMPACTED: &str = ".compact";
 /// The end of the name of a log that the application still writes.
@@ -30,12 +32,22 @@ impl EventLog {
     pub fn find(path: impl Into<Place>) -> Result<Self> {
         let path = path.into();
         let entry = path.entry()?.with_context(|| format!("{path} is not there"))?;
-        if !entry.folder {
-            let completed = !path.name().trim_end_matches(COMPACTED).ends_with(IN_PROGRESS);
-            let (files, modified, size) = (vec![path.clone()], entry.modified, entry.size);
-            return Ok(Self { path, folder: None, files, completed, modified, size });
+        match entry.folder {
+            true => Self::folder(path.clone(), path.list()?),
+            false => Ok(Self::file(path, &entry)),
         }
-        let all_files = list(&path)?;
+    }
+
+    /// A log in a single file.
+    pub fn file(path: Place, entry: &Entry) -> Self {
+        let completed = !path.name().trim_end_matches(COMPACTED).ends_with(IN_PROGRESS);
+        let (files, modified, size) = (vec![path.clone()], entry.modified, entry.size);
+        Self { path, folder: None, files, completed, modified, size }
+    }
+
+    /// A log in a folder with these files.
+    pub fn folder(path: Place, files: Vec<Entry>) -> Result<Self> {
+        let all_files = visible(files);
         let status = all_files.iter().map(name).find(|name| name.starts_with("appstatus_"));
         let status = status.with_context(|| format!("{path} has no appstatus file"))?;
         let completed = !status.ends_with(IN_PROGRESS);
@@ -74,7 +86,7 @@ impl EventLog {
             let entry = self.path.entry()?.with_context(|| format!("{} is gone", self.path))?;
             return Ok(vec![(self.path.clone(), entry.size)]);
         }
-        let files = list(&self.path)?;
+        let files = visible(self.path.list()?);
         for start in ["appstatus_", "events_"] {
             let found = files.iter().any(|entry| name(entry).starts_with(start));
             ensure!(found, "{} has no {start} file", self.path);
@@ -83,12 +95,11 @@ impl EventLog {
     }
 }
 
-fn list(folder: &Place) -> Result<Vec<Entry>> {
-    let mut files = folder.list()?;
+fn visible(mut files: Vec<Entry>) -> Vec<Entry> {
     // Hadoop's checksums of local files, which Spark doesn't see.
     files.retain(|entry| !(name(entry).starts_with('.') && name(entry).ends_with(".crc")));
     files.sort_by(|a, b| a.name.cmp(&b.name));
-    Ok(files)
+    files
 }
 
 fn name(entry: &Entry) -> std::borrow::Cow<'_, str> {
@@ -97,7 +108,28 @@ fn name(entry: &Entry) -> std::borrow::Cow<'_, str> {
 
 /// With `cut_off_is_end`, a compressed file without its end is read as far as it goes.
 pub fn open(path: &Place, cut_off_is_end: bool) -> Result<Box<dyn Read + Send>> {
-    let file = path.open()?;
+    unpack(path, path.open()?, cut_off_is_end)
+}
+
+/// Opens no more than the first `most` bytes of the file.
+pub fn open_start(path: &Place, most: u64) -> Result<Box<dyn Read + Send>> {
+    unpack(path, Box::new(Cursor::new(path.start(most)?)), true)
+}
+
+/// Also counts how many bytes of the file were read.
+pub fn open_counted(
+    path: &Place,
+    cut_off_is_end: bool,
+    count: &Arc<AtomicU64>,
+) -> Result<Box<dyn Read + Send>> {
+    unpack(path, Box::new(Counted(path.open()?, count.clone())), cut_off_is_end)
+}
+
+fn unpack(
+    path: &Place,
+    file: Box<dyn Read + Send>,
+    cut_off_is_end: bool,
+) -> Result<Box<dyn Read + Send>> {
     let name = path.name();
     let name = name.trim_end_matches(COMPACTED).trim_end_matches(IN_PROGRESS);
     let input: Box<dyn Read + Send> = match name.rsplit_once('.') {
@@ -111,6 +143,16 @@ pub fn open(path: &Place, cut_off_is_end: bool) -> Result<Box<dyn Read + Send>>
     Ok(if cut_off_is_end { Box::new(UntilCut(input)) } else { input })
 }
 
+struct Counted(Box<dyn Read + Send>, Arc<AtomicU64>);
+
+impl Read for Counted {
+    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
+        let read = self.0.read(buffer)?;
+        self.1.fetch_add(read as u64, Ordering::Relaxed);
+        Ok(read)
+    }
+}
+
 struct UntilCut(Box<dyn Read + Send>);
 
 impl Read for UntilCut {
````

`crates/replay/src/properties.rs`:

````diff
--- a/crates/replay/src/properties.rs
+++ b/crates/replay/src/properties.rs
@@ -1,6 +1,7 @@
 //! The settings in a properties file, such as `spark-defaults.conf`, as Spark reads them.
-use anyhow::{Context, Result};
+use anyhow::{Context, Result, bail};
 use std::collections::{BTreeMap, HashMap};
+use std::time::Duration;
 
 pub struct Properties(BTreeMap<String, String>);
 
@@ -31,6 +32,23 @@ impl Properties {
         let lower = value.trim().to_ascii_lowercase();
         lower.parse().with_context(|| format!("{name} is {value:?}"))
     }
+
+    /// A time such as `10s`, or in seconds when it has no unit.
+    pub fn time(&self, name: &str, default: Duration) -> Result<Duration> {
+        let Some(value) = self.text(name) else { return Ok(default) };
+        let lower = value.trim().to_ascii_lowercase();
+        let (number, unit) = lower.split_at(lower.trim_end_matches(char::is_alphabetic).len());
+        let millis = match unit {
+            "ms" => 1,
+            "" | "s" => 1000,
+            "m" | "min" => 60_000,
+            "h" => 3_600_000,
+            "d" => 86_400_000,
+            _ => bail!("{name} is {value:?}"),
+        };
+        let number: u64 = number.parse().with_context(|| format!("{name} is {value:?}"))?;
+        Ok(Duration::from_millis(number.saturating_mul(millis)))
+    }
 }
 
 /// After Java's `Properties.load`.
````

- [ ] **Step 4: Run `cargo test --workspace`**

Expected: PASS, 268 tests, and one is ignored. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(replay): read the start of a log, and count what a conversion reads"
```


### Task 2: A queue of logs to convert

**Files:**
- Modify: `crates/api/src/lib.rs`
- Create: `crates/api/src/queue.rs`
- Create: `crates/api/tests/queue.rs`

**Interfaces:**
- Consumes: `EventLog`
- Produces: `Queue` with `add`, `ask`, `keep`, `next(asked) -> Task`, `try_next`, `finish(name) -> bool`, `pause`, `found`, `len` and `position(name) -> Option<Position>`; `Task { name, log, read, .. }`; `Position::{Waits(usize), Runs(u64, u64)}`

- [ ] **Step 1: Write the tests**

`crates/api/tests/queue.rs` (new):

````rust
//! Which event log is converted next.
use shs_api::queue::{Position, Queue};
use shs_format::place::{Entry, Place};
use shs_replay::log::EventLog;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

fn log(name: &str, modified: i64) -> Arc<EventLog> {
    let entry = Entry { name: name.into(), folder: false, size: 100, modified };
    Arc::new(EventLog::file(Place::from(Path::new("/logs")).join(name), &entry))
}

fn add(queue: &Queue, name: &str, modified: i64, tried: bool) {
    queue.add(vec![(name.into(), log(name, modified), tried)]);
}

fn next(queue: &Queue) -> String {
    let name = queue.try_next(false).unwrap().name.into_string().unwrap();
    queue.finish(name.as_ref());
    name
}

#[test]
fn logs_that_someone_waits_for_come_first() {
    let queue = Queue::default();
    add(&queue, "old", 1, false);
    add(&queue, "new", 3, false);
    add(&queue, "failed", 9, true);
    add(&queue, "runs.inprogress", 8, false);
    add(&queue, "asked", 2, false);
    queue.ask("asked".as_ref(), &log("asked", 2));
    queue.ask("later".as_ref(), &log("later", 0));
    assert_eq!(queue.position("later".as_ref()), Some(Position::Waits(1)));
    let order: Vec<_> = (0..6).map(|_| next(&queue)).collect();
    assert_eq!(order, ["asked", "later", "new", "old", "runs.inprogress", "failed"]);
    assert!(queue.try_next(false).is_none() && queue.is_empty());
}

#[test]
fn a_log_that_changes_while_it_is_converted_is_converted_once_more() {
    let queue = Queue::default();
    add(&queue, "log", 1, false);
    let task = queue.try_next(false).unwrap();
    task.read.store(40, Ordering::Relaxed);
    assert_eq!(queue.position("log".as_ref()), Some(Position::Runs(40, 100)));
    add(&queue, "log", 1, false);
    assert_eq!(queue.len(), 1);
    add(&queue, "log", 2, false);
    add(&queue, "log", 3, false);
    // Two at once would write the same history file.
    assert_eq!(queue.len(), 2);
    assert!(queue.try_next(false).is_none());
    queue.ask("log".as_ref(), &log("log", 3));
    assert!(queue.finish("log".as_ref()));
    assert_eq!(queue.try_next(false).unwrap().log.modified, 3);
}

#[test]
fn nothing_is_converted_while_the_storage_is_away() {
    let queue = Queue::default();
    add(&queue, "log", 1, false);
    queue.pause(true);
    assert!(queue.try_next(false).is_none());
    queue.pause(false);
    assert!(queue.try_next(false).is_some());
    add(&queue, "gone", 1, false);
    queue.keep(|name| name != "gone");
    assert_eq!(queue.position("gone".as_ref()), None);
}
````

- [ ] **Step 2: See them fail**

Run: `cargo test -p shs-api --test queue`
Expected: it doesn't compile, because there is no `shs_api::queue`

- [ ] **Step 3: Write the code**

`crates/api/src/lib.rs`:

````diff
--- a/crates/api/src/lib.rs
+++ b/crates/api/src/lib.rs
@@ -8,6 +8,7 @@ mod java_pattern;
 pub mod library;
 mod quantiles;
 mod query;
+pub mod queue;
 pub mod response;
 pub mod settings;
 pub mod sql;
````

`crates/api/src/queue.rs` (new):

````rust
//! The event logs that wait for their conversion, and those that are converted now.
use shs_replay::log::EventLog;
use std::cmp::Reverse;
use std::ffi::{OsStr, OsString};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

/// A log to convert.
#[derive(Clone)]
pub struct Task {
    pub name: OsString,
    pub log: Arc<EventLog>,
    /// When someone asked for it, counted from 1.
    asked: Option<u64>,
    /// Whether the storage gave no answer the last time.
    tried: bool,
    /// How many bytes of the log's files were read.
    pub read: Arc<AtomicU64>,
}

/// How far a log is.
#[derive(Debug, PartialEq)]
pub enum Position {
    /// So many others come first.
    Waits(usize),
    /// So many bytes of all were read.
    Runs(u64, u64),
}

#[derive(Default)]
pub struct Queue {
    tasks: Mutex<Tasks>,
    changed: Condvar,
}

#[derive(Default)]
struct Tasks {
    waiting: Vec<Task>,
    running: Vec<Task>,
    asked: u64,
    /// While the storage is away.
    paused: bool,
    /// How many logs a look has found that are not in `waiting` yet.
    found: usize,
}

impl Tasks {
    /// Those that someone asked for are first, then the logs of applications that have ended, and of
    /// them the newest. What failed before must not keep us from the others.
    fn sort(&mut self) {
        self.waiting.sort_by_cached_key(|task| {
            let asked = task.asked.unwrap_or(u64::MAX);
            let log = &task.log;
            (asked, task.tried, !log.completed, Reverse(log.modified), task.name.clone())
        });
    }

    fn next(&mut self, asked: bool) -> Option<Task> {
        // One that changed while it is converted waits until that is done.
        let free = |task: &Task| {
            !self.running.iter().any(|running| running.name == task.name)
                && (!asked || task.asked.is_some())
        };
        let at = self.waiting.iter().position(free).filter(|_| !self.paused)?;
        let task = self.waiting.remove(at);
        self.running.push(task.clone());
        Some(task)
    }
}

impl Queue {
    fn lock(&self) -> MutexGuard<'_, Tasks> {
        self.tasks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds these logs, or puts the new state of a log in place of the one that waits. The flag says
    /// whether the storage gave no answer for it the last time.
    pub fn add(&self, logs: Vec<(OsString, Arc<EventLog>, bool)>) {
        let mut tasks = self.lock();
        for (name, log, tried) in logs {
            let same = |task: &Task| task.name == name && task.log == log;
            if tasks.running.iter().any(same) {
                continue;
            }
            match tasks.waiting.iter_mut().find(|task| task.name == name) {
                Some(task) => (task.log, task.tried) = (log, tried),
                None => {
                    let read = Arc::default();
                    tasks.waiting.push(Task { name, log, asked: None, tried, read });
                }
            }
        }
        tasks.sort();
        self.changed.notify_all();
    }

    /// Puts a log before all that nobody asked for.
    pub fn ask(&self, name: &OsStr, log: &Arc<EventLog>) {
        if self.position(name).is_none() {
            self.add(vec![(name.to_owned(), log.clone(), false)]);
        }
        let mut tasks = self.lock();
        let tasks = &mut *tasks;
        let all = tasks.running.iter_mut().chain(&mut tasks.waiting);
        for task in all.filter(|task| task.name == name && task.asked.is_none()) {
            tasks.asked += 1;
            task.asked = Some(tasks.asked);
        }
        tasks.sort();
        self.changed.notify_all();
    }

    /// Takes out what is waiting and not in `there`, as those logs are gone.
    pub fn keep(&self, there: impl Fn(&OsStr) -> bool) {
        self.lock().waiting.retain(|task| there(&task.name));
    }

    /// Waits for a log to convert, with `asked` for one that someone asked for. `finish` must follow.
    pub fn next(&self, asked: bool) -> Task {
        let mut tasks = self.lock();
        loop {
            if let Some(task) = tasks.next(asked) {
                return task;
            }
            tasks = self.changed.wait(tasks).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// The same, without waiting.
    pub fn try_next(&self, asked: bool) -> Option<Task> {
        self.lock().next(asked)
    }

    /// Returns whether someone asked for the log.
    pub fn finish(&self, name: &OsStr) -> bool {
        let mut tasks = self.lock();
        let at = tasks.running.iter().position(|task| task.name == name);
        let asked = at.is_some_and(|at| tasks.running.swap_remove(at).asked.is_some());
        self.changed.notify_all();
        asked
    }

    pub fn pause(&self, paused: bool) {
        self.lock().paused = paused;
        self.changed.notify_all();
    }

    /// Tells how many logs a look has found and not added yet.
    pub fn found(&self, count: usize) {
        self.lock().found = count;
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// With those that a look has found and not added yet.
    pub fn len(&self) -> usize {
        let tasks = self.lock();
        tasks.found + tasks.waiting.len() + tasks.running.len()
    }

    /// `None` when the log neither waits nor is converted.
    pub fn position(&self, name: &OsStr) -> Option<Position> {
        let tasks = self.lock();
        if let Some(task) = tasks.running.iter().find(|task| task.name == name) {
            let read = task.read.load(Ordering::Relaxed);
            return Some(Position::Runs(read.min(task.log.size), task.log.size));
        }
        tasks.waiting.iter().position(|task| task.name == name).map(Position::Waits)
    }
}
````

- [ ] **Step 4: Run `cargo test --workspace`**

Expected: PASS, 271 tests, and one is ignored. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(api): add a queue of logs to convert"
```


### Task 3: Convert in the background, and look for new logs

**Files:**
- Modify: `Cargo.toml`
- Create: `crates/api/src/keeper.rs`
- Modify: `crates/api/src/lib.rs`
- Modify: `crates/api/src/library.rs`
- Create: `crates/api/src/many.rs`
- Create: `crates/api/src/written.rs`
- Modify: `crates/api/tests/download.rs`
- Modify: `crates/api/tests/library.rs`
- Modify: `crates/api/tests/page_data.rs`
- Modify: `crates/api/tests/settings.rs`
- Modify: `crates/api/tests/spark_results.rs`
- Modify: `crates/cli/src/main.rs`
- Create: `crates/cli/tests/serve.rs`
- Modify: `crates/web/src/pages/home.rs`
- Modify: `crates/web/src/request.rs`
- Modify: `crates/web/src/server.rs`
- Modify: `crates/web/tests/common/mod.rs`
- Modify: `crates/web/tests/proxy.rs`
- Modify: `crates/web/tests/server.rs`

**Interfaces:**
- Consumes: tasks 1 and 2
- Produces: `Keeper::new(logs, store, written, &Limits, Settings, report)`, `library() -> Arc<Library>`, `look()`, `convert_forever(asked)`, `convert_all()`, `ready(id, attempt, patience).await -> Arc<Library>`, `renew(used, id, attempt) -> bool`, `stop()`; `Library` as a picture that never changes, with `find`, `position`, `in_work`, `problems` and `away`; `shs_api::needs(path)`, the job that an address asks for; `shs_web::server::Server { keeper, settings, clock }` in place of `Current`; `spark.history.fs.update.interval`

- [ ] **Step 1: Write the tests**

`crates/api/tests/download.rs`:

````diff
--- a/crates/api/tests/download.rs
+++ b/crates/api/tests/download.rs
@@ -7,6 +7,7 @@ use std::collections::BTreeMap;
 use std::fs;
 use std::io::{Cursor, Read};
 use std::path::Path;
+use std::sync::Arc;
 
 fn write_log(path: &Path, id: &str, attempt: Option<&str>) {
     let attempt = attempt.map(|attempt| format!(r#","App Attempt ID":"{attempt}""#));
@@ -17,7 +18,7 @@ fn write_log(path: &Path, id: &str, attempt: Option<&str>) {
     fs::write(path, line).unwrap();
 }
 
-fn library(dir: &Path) -> Library {
+fn library(dir: &Path) -> Arc<Library> {
     let logs = dir.join("logs");
     Library::open(&logs, &dir.join("store"), &Limits::default(), |text| panic!("{text}")).unwrap()
 }
````

`crates/api/tests/library.rs`:

````diff
--- a/crates/api/tests/library.rs
+++ b/crates/api/tests/library.rs
@@ -5,7 +5,9 @@ mod common;
 use common::Fake;
 use serde_json::Value;
 use shs_api::get;
+use shs_api::keeper::Keeper;
 use shs_api::library::{Library, keep_apart};
+use shs_api::settings::Settings;
 use shs_format::container::{BlockKind, PART_NAME, Writer};
 use shs_format::place::Place;
 use shs_replay::events::parse;
@@ -13,6 +15,8 @@ use shs_replay::limits::Limits;
 use shs_replay::state::State;
 use std::fs;
 use std::path::Path;
+use std::sync::{Arc, Mutex};
+use std::time::{Duration, UNIX_EPOCH};
 
 const START: &str = r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"app","Timestamp":1,"User":"u"}
 "#;
@@ -21,6 +25,56 @@ const ENVIRONMENT: &str = r#"{"Event":"SparkListenerEnvironmentUpdate"}
 const END: &str = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":9}
 "#;
 
+/// A server whose looks and conversions happen when the test says so.
+struct Server {
+    keeper: Keeper,
+    problems: Arc<Mutex<Vec<String>>>,
+}
+
+impl Server {
+    fn new(logs: impl Into<Place>, store: impl Into<Place>, plugin: Option<Place>) -> Self {
+        let problems: Arc<Mutex<Vec<String>>> = Arc::default();
+        let told = problems.clone();
+        let report = move |text: &str| told.lock().unwrap().push(text.to_owned());
+        let (limits, settings) = (Limits::default(), Settings::default());
+        let keeper =
+            Keeper::new(logs.into(), store.into(), plugin, &limits, settings, report).unwrap();
+        Self { keeper, problems }
+    }
+
+    /// Looks for changes, converts what is new, and returns what there is then.
+    fn refresh(&self) -> Arc<Library> {
+        self.keeper.look().unwrap();
+        self.keeper.convert_all();
+        self.keeper.library()
+    }
+
+    /// Opens an application while another thread converts.
+    fn ready(&self, id: &str, attempt: Option<&str>) -> Arc<Library> {
+        let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build();
+        let ready = async {
+            let wanted = self.keeper.ready(id, attempt, Duration::from_secs(20));
+            let convert = async {
+                tokio::time::sleep(Duration::from_millis(50)).await;
+                self.keeper.convert_all();
+            };
+            tokio::join!(wanted, convert).0
+        };
+        runtime.unwrap().block_on(ready)
+    }
+
+    fn problems(&self) -> Vec<String> {
+        std::mem::take(&mut *self.problems.lock().unwrap())
+    }
+
+    /// The same, when nothing may go wrong.
+    fn refresh_well(&self) -> Arc<Library> {
+        let library = self.refresh();
+        assert_eq!(self.problems(), Vec::<String>::new());
+        library
+    }
+}
+
 /// Starts the server and returns whether its only application is shown as completed.
 fn completed(dir: &Path) -> bool {
     let (logs, store) = (dir.join("logs"), dir.join("store"));
@@ -63,6 +117,12 @@ fn the_history_file_of_a_log_goes_when_the_log_is_renamed() {
     assert!(store.join("app/app.shs").exists());
     assert!(!store.join("app.inprogress").exists());
     assert!(store.join("other.inprogress/app.shs").exists());
+
+    // Also when the server ended before it could remove it.
+    fs::create_dir(store.join("app.inprogress")).unwrap();
+    fs::copy(store.join("app/app.shs"), store.join("app.inprogress/app.shs")).unwrap();
+    assert!(completed(dir.path()));
+    assert!(!store.join("app.inprogress").exists());
 }
 
 /// Spark can leave both, and then each has its history file.
@@ -121,35 +181,34 @@ fn files_of_the_plugin_are_shown_as_they_change() {
     fs::create_dir_all(plugin.join("starting")).unwrap();
     fs::write(plugin.join("a file"), "").unwrap();
     let store = dir.path().join("store");
-    let library = Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}"));
-    let mut library = library.unwrap().with_written(&plugin);
-    let mut problems = Vec::new();
-    let mut states = |library: &mut Library| {
-        library.refresh(|text| problems.push(text.to_owned())).unwrap();
+    let server = Server::new(&logs, &store, Some(Place::from(&plugin)));
+    let states = |server: &Server| {
+        let library = server.refresh();
         let apps: Value = serde_json::from_slice(
-            &get(library, "/api/v1/applications", "minDate=1960-01-01&minEndDate=1960-01-01").body,
+            &get(&library, "/api/v1/applications", "minDate=1960-01-01&minEndDate=1960-01-01").body,
         )
         .unwrap();
         let apps = apps.as_array().unwrap().iter();
         let state = |app: &Value| app["attempts"][0]["completed"].as_bool().unwrap();
-        (apps.map(state).collect::<Vec<_>>(), std::mem::take(&mut problems))
+        (apps.map(state).collect::<Vec<_>>(), server.problems())
     };
-    assert_eq!(states(&mut library), (vec![], vec![]));
+    assert_eq!(states(&server), (vec![], vec![]));
     written(&plugin, "app", &[START, ENVIRONMENT], false);
-    assert_eq!(states(&mut library), (vec![false], vec![]));
+    assert_eq!(states(&server), (vec![false], vec![]));
+    let library = server.keeper.library();
     assert_eq!(get(&library, "/api/v1/applications/app/jobs", "").status, 200);
     assert_eq!(get(&library, "/api/v1/applications/app/logs", "").status, 404);
 
     // It stays as it was when the new file is bad, and the problem is told once.
     fs::write(plugin.join("app/app.shs"), "text").unwrap();
-    let (apps, problems) = states(&mut library);
+    let (apps, problems) = states(&server);
     assert_eq!((apps, problems.len()), (vec![false], 1));
-    assert_eq!(states(&mut library), (vec![false], vec![]));
+    assert_eq!(states(&server), (vec![false], vec![]));
 
     let dropped = "{\"Event\":\"SparkFastHistoryEnd\",\"Dropped Events\":3}\n";
     written(&plugin, "app", &[START, ENVIRONMENT, END, dropped], true);
     let lacks = "app lacks 3 events that Spark dropped".to_owned();
-    assert_eq!(states(&mut library), (vec![true], vec![lacks]));
+    assert_eq!(states(&server), (vec![true], vec![lacks]));
 
     let mut writer = Writer::create(&plugin.join("app")).unwrap();
     let mut state = State::live(Limits::default());
@@ -157,9 +216,9 @@ fn files_of_the_plugin_are_shown_as_they_change() {
     state.stopped = "no memory".into();
     state.finish(writer).unwrap();
     let lacks = "app lacks its last events: no memory".to_owned();
-    assert_eq!(states(&mut library), (vec![false], vec![lacks]));
+    assert_eq!(states(&server), (vec![false], vec![lacks]));
     fs::remove_dir_all(plugin.join("app")).unwrap();
-    assert_eq!(states(&mut library), (vec![], vec![]));
+    assert_eq!(states(&server), (vec![], vec![]));
 }
 
 #[test]
@@ -171,9 +230,8 @@ fn an_application_with_both_files_is_shown_once() {
     let store = dir.path().join("store");
     for ended in [false, true] {
         written(&plugin, "app", if ended { &[START, END] } else { &[START] }, ended);
-        let library = Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}"));
-        let mut library = library.unwrap().with_written(&plugin);
-        library.refresh(|text| panic!("{text}")).unwrap();
+        let server = Server::new(&logs, &store, Some(Place::from(&plugin)));
+        let library = server.refresh_well();
         assert_eq!(library.len(), 1);
         assert!(library.has_any(true) && !library.has_any(false));
         assert_eq!(get(&library, "/api/v1/applications/app/logs", "").status, 200);
@@ -189,16 +247,15 @@ fn a_file_of_the_plugin_is_tried_again_after_an_error() {
     written(&plugin, "app", &[START], false);
     let (part, away) = (plugin.join("app").join(PART_NAME), dir.path().join("away"));
     fs::rename(&part, &away).unwrap();
-    let library = Library::open(&logs, &dir.path().join("store"), &Limits::default(), |_| {});
-    let mut library = library.unwrap().with_written(&plugin);
-    let mut problems = Vec::new();
+    let server = Server::new(&logs, &dir.path().join("store"), Some(Place::from(&plugin)));
     for _ in 0..2 {
-        library.refresh(|text| problems.push(text.to_owned())).unwrap();
+        let library = server.refresh();
         assert!(library.is_empty());
     }
+    let problems = server.problems();
     assert_eq!(problems.len(), 1, "{problems:?}");
     fs::rename(&away, &part).unwrap();
-    library.refresh(|text| panic!("{text}")).unwrap();
+    let library = server.refresh_well();
     assert_eq!(library.len(), 1);
 }
 
@@ -210,10 +267,9 @@ fn a_folder_of_the_plugin_that_cannot_be_opened_is_told() {
     fs::create_dir_all(&logs).unwrap();
     fs::create_dir_all(&plugin).unwrap();
     std::os::unix::fs::symlink("app", plugin.join("app")).unwrap();
-    let library = Library::open(&logs, &dir.path().join("store"), &Limits::default(), |_| {});
-    let mut library = library.unwrap().with_written(&plugin);
-    let mut problems = Vec::new();
-    library.refresh(|text| problems.push(text.to_owned())).unwrap();
+    let server = Server::new(&logs, &dir.path().join("store"), Some(Place::from(&plugin)));
+    server.refresh();
+    let problems = server.problems();
     assert!(problems.len() == 1 && problems[0].starts_with("skipped app: open "), "{problems:?}");
 }
 
@@ -229,13 +285,12 @@ fn an_odd_folder_of_the_plugin_does_not_stop_the_others() {
     assert!(std::process::Command::new("mkfifo").arg(fifo).status().unwrap().success());
     std::os::unix::fs::symlink("/dev/zero", plugin.join("zeros/index.shs")).unwrap();
     written(&plugin, "zz", &[START], false);
-    let library = Library::open(&logs, &dir.path().join("store"), &Limits::default(), |_| {});
-    let mut library = library.unwrap().with_written(&plugin);
-    let mut problems = Vec::new();
+    let server = Server::new(&logs, &dir.path().join("store"), Some(Place::from(&plugin)));
     for _ in 0..2 {
-        library.refresh(|text| problems.push(text.to_owned())).unwrap();
+        let library = server.refresh();
         assert_eq!(library.len(), 1);
     }
+    let problems = server.problems();
     assert_eq!(problems.len(), 3, "{problems:?}");
     assert!(problems.iter().all(|problem| problem.ends_with("not a file")), "{problems:?}");
 }
@@ -251,9 +306,8 @@ fn only_a_damaged_file_of_a_log_may_be_deleted() {
     written(&plugin, "other", &[&START.replace("\"app\"", "\"other\""), ENVIRONMENT, END], true);
     // The second time it is not converted.
     for _ in 0..2 {
-        let library = Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}"));
-        let mut library = library.unwrap().with_written(&plugin);
-        library.refresh(|text| panic!("{text}")).unwrap();
+        let server = Server::new(&logs, &store, Some(Place::from(&plugin)));
+        let library = server.refresh_well();
         for (id, file) in [("app", store.join("app")), ("other", plugin.join("other"))] {
             let file = file.join("app.shs");
             let good = fs::read(&file).unwrap();
@@ -283,9 +337,8 @@ fn a_complete_log_stays_when_the_file_of_the_plugin_lacks_events() {
     ] {
         fs::write(logs.join(name), log).unwrap();
         let store = dir.path().join("store");
-        let library = Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}"));
-        let mut library = library.unwrap().with_written(&plugin);
-        library.refresh(|_| {}).unwrap();
+        let server = Server::new(&logs, &store, Some(Place::from(&plugin)));
+        let library = server.refresh();
         assert!(library.len() == 1 && library.has_any(true));
         let answer = get(&library, "/api/v1/applications/app/environment", "");
         assert_eq!(answer.status, status, "{name}");
@@ -348,14 +401,14 @@ fn logs_and_history_files_can_be_on_other_storage() {
     fake.asked.lock().unwrap().clear();
     written(dir.path(), "other", &[&START.replace("\"app\"", "\"other\""), END], true);
     plugin.join("other/app.shs").put(&dir.path().join("other/app.shs")).unwrap();
-    let mut library = open().with_written(&plugin);
-    library.refresh(|text| panic!("{text}")).unwrap();
+    let server = Server::new(&logs, &store, Some(plugin.clone()));
+    let library = server.refresh_well();
     assert_eq!(library.len(), 2);
     let asked = std::mem::take(&mut *fake.asked.lock().unwrap());
     assert!(!asked.iter().any(|asked| asked.starts_with("open ")), "{asked:?}");
-    library.refresh(|text| panic!("{text}")).unwrap();
+    let library = server.refresh_well();
     assert_eq!(library.len(), 2);
-    assert_eq!(*fake.asked.lock().unwrap(), ["folders /plugin"]);
+    assert_eq!(*fake.asked.lock().unwrap(), ["list /logs", "folders /plugin"]);
 }
 
 /// Writes what our Spark plugin does on other storage, for an application with this ID.
@@ -383,10 +436,10 @@ fn put(plugin: &Place, id: &str, ended: bool) {
     }
 }
 
-fn library_of(plugin: &Place) -> Library {
+/// Without event logs. Their folder must live as long as the server.
+fn server_of(plugin: &Place) -> (Server, tempfile::TempDir) {
     let dir = tempfile::tempdir().unwrap();
-    let library = Library::open(dir.path(), &dir.path().join("store"), &Limits::default(), |_| {});
-    library.unwrap().with_written(plugin)
+    (Server::new(dir.path(), &dir.path().join("store"), Some(plugin.clone())), dir)
 }
 
 #[test]
@@ -397,16 +450,16 @@ fn a_bad_folder_on_other_storage_is_tried_again_and_stops_no_other() {
     let part = fake.dir.path().join("bad/part-0000000000000000.shs");
     let away = tempfile::tempdir().unwrap();
     fs::rename(&part, away.path().join("part")).unwrap();
-    let mut library = library_of(&plugin);
-    let mut problems = Vec::new();
+    let (server, _logs) = server_of(&plugin);
     for _ in 0..3 {
-        library.refresh(|text| problems.push(text.to_owned())).unwrap();
+        let library = server.refresh();
         assert_eq!(library.len(), 1);
     }
+    let problems = server.problems();
     assert!(problems.len() == 1 && problems[0].starts_with("skipped bad: "), "{problems:?}");
     // The time of the folder can stay the same, and then its files are not listed.
     fs::rename(away.path().join("part"), &part).unwrap();
-    library.refresh(|text| panic!("{text}")).unwrap();
+    let library = server.refresh_well();
     assert_eq!(library.len(), 2);
 }
 
@@ -415,8 +468,8 @@ fn a_bad_folder_on_other_storage_is_tried_again_and_stops_no_other() {
 fn an_application_that_ends_during_a_look_stays() {
     let (fake, plugin) = Fake::new();
     put(&plugin, "app", false);
-    let mut library = library_of(&plugin);
-    library.refresh(|text| panic!("{text}")).unwrap();
+    let (server, _logs) = server_of(&plugin);
+    let library = server.refresh_well();
     assert!(library.has_any(false));
     let real = fake.dir.path().to_owned();
     let other = tempfile::tempdir().unwrap();
@@ -429,7 +482,7 @@ fn an_application_that_ends_during_a_look_stays() {
         }
         missed
     });
-    library.refresh(|text| panic!("{text}")).unwrap();
+    let library = server.refresh_well();
     assert_eq!(library.len(), 1);
 
     // It ends between the listing and the opening.
@@ -450,28 +503,42 @@ fn an_application_that_ends_during_a_look_stays() {
         }
         now
     });
-    library.refresh(|text| panic!("{text}")).unwrap();
+    let library = server.refresh_well();
     assert!(library.has_any(true) && library.len() == 1);
     fs::remove_dir_all(real.join("app")).unwrap();
-    library.refresh(|text| panic!("{text}")).unwrap();
+    let library = server.refresh_well();
     assert!(library.is_empty());
 }
 
 /// HDFS keeps the time of a log until it is closed.
 #[test]
-fn a_log_that_grew_is_converted_again_when_its_time_is_the_same() {
+fn a_log_that_grew_is_converted_again_when_someone_asks() {
     let dir = tempfile::tempdir().unwrap();
     let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
     fs::create_dir_all(&logs).unwrap();
     let write = |text: String| {
         fs::write(logs.join("app.inprogress"), text).unwrap();
         let file = fs::OpenOptions::new().append(true).open(logs.join("app.inprogress")).unwrap();
-        file.set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(9)).unwrap();
-        let library = Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}"));
-        get(&library.unwrap(), "/api/v1/applications/app/environment", "").status
+        file.set_modified(UNIX_EPOCH + Duration::from_secs(9)).unwrap();
     };
-    assert_eq!(write(START.into()), 404);
-    assert_eq!(write([START, ENVIRONMENT].concat()), 200);
+    let environment =
+        |library: &Library| get(library, "/api/v1/applications/app/environment", "").status;
+    write(START.into());
+    let server = Server::new(&logs, &store, None);
+    assert_eq!(environment(&server.refresh_well()), 404);
+    write([START, ENVIRONMENT].concat());
+    // Also when the server starts again.
+    for server in [server, Server::new(&logs, &store, None)] {
+        let library = server.refresh_well();
+        assert!(library.find("app", None).unwrap().stale);
+        assert_eq!(environment(&library), 404);
+        assert_eq!(library.in_work(), 0);
+    }
+    let server = Server::new(&logs, &store, None);
+    server.refresh_well();
+    let library = server.ready("app", None);
+    assert_eq!(environment(&library), 200);
+    assert!(!library.find("app", None).unwrap().stale);
 }
 
 fn no_answer(what: &str) -> std::io::Error {
@@ -495,33 +562,45 @@ fn logs_and_files_are_tried_again_when_the_storage_answers() {
     put(&plugin, "d", true);
     put(&plugin, "e", true);
 
-    // Each fails in another way: when it is found, read, or its history file is written.
-    let away = ["entry /logs/a", "open /logs/b", "put /store/c/app.shs", "list /plugin/d"];
+    // Each fails in another way: when its start or all is read, or its history file is written.
+    let away =
+        ["read /logs/a", "open /logs/a", "open /logs/b", "put /store/c/app.shs", "list /plugin/d"];
     fake.fail(move |asked| away.contains(&asked).then(|| no_answer(asked)));
-    let mut problems = Vec::new();
-    let mut report = |text: &str| problems.push(text.to_owned());
-    let library = Library::open(&logs, &store, &Limits::default(), &mut report).unwrap();
-    let mut library = library.with_written(&plugin);
-    assert!(library.is_empty());
-    for _ in 0..3 {
-        library.refresh(&mut report).unwrap();
-        assert_eq!(library.len(), 1);
+    let server = Server::new(&logs, &store, Some(plugin.clone()));
+    for _ in 0..4 {
+        let library = server.refresh();
+        // The start of three logs could be read, but nothing more.
+        let ready = |id| library.attempt(id, None).is_some();
+        assert_eq!(["a", "b", "c", "d", "e"].map(ready), [false, false, false, false, true]);
+        assert!(library.find("b", None).is_some() && library.find("a", None).is_none());
+    }
+    let mut problems = server.problems();
+    problems.sort();
+    let expected = [
+        "a can't be read, ",
+        "b can't be read, ",
+        "c can't be read, ",
+        "open ",
+        "skipped damaged: ",
+    ];
+    assert_eq!(problems.len(), expected.len(), "{problems:?}");
+    for (problem, start) in problems.iter().zip(expected) {
+        assert!(problem.starts_with(start), "{problems:?}");
     }
-    assert_eq!(problems.len(), 2, "{problems:?}");
-    assert!(problems[0].starts_with("skipped damaged: "), "{problems:?}");
     let again = "This is tried again until the storage answers";
-    assert!(problems[1].contains("no answer to ") && problems[1].ends_with(again), "{problems:?}");
+    assert!(problems[3].contains("no answer to ") && problems[3].ends_with(again), "{problems:?}");
 
     fake.fail(|asked| (asked == "folders /plugin").then(|| no_answer(asked)));
-    library.refresh(|text| panic!("{text}")).unwrap();
-    assert_eq!(library.len(), 4);
+    server.refresh();
+    assert_eq!(server.keeper.library().len(), 4);
     fake.fail(|_| None);
-    library.refresh(|text| panic!("{text}")).unwrap();
+    server.problems();
+    let library = server.refresh_well();
     assert_eq!(library.len(), 5);
     fake.fail(|asked| Some(no_answer(asked)));
-    let mut problems = 0;
-    library.refresh(|_| problems += 1).unwrap();
-    assert_eq!((library.len(), problems), (5, 1));
+    let library = server.refresh();
+    assert_eq!((library.len(), server.problems().len()), (5, 1));
+    assert!(library.away.is_some());
 }
 
 /// Thirty logs, of which the newest three can't be read, as when HDFS lost their blocks.
@@ -545,13 +624,15 @@ fn logs_that_can_not_be_read_hide_no_others() {
     let (fake, base) = Fake::new();
     let (logs, store) = logs_with_unreadable_ones(&fake, &base);
     fake.fail(|asked| UNREADABLE.contains(&asked).then(|| no_answer(asked)));
-    let mut problems = Vec::new();
-    let mut report = |text: &str| problems.push(text.to_owned());
-    let mut library = Library::open(&logs, &store, &Limits::default(), &mut report).unwrap();
-    assert_eq!(library.len(), 27);
-    for _ in 0..3 {
-        library.refresh(&mut report).unwrap();
+    let server = Server::new(&logs, &store, None);
+    for _ in 0..4 {
+        let library = server.refresh();
+        assert_eq!(
+            (10..40).filter(|id| library.attempt(&id.to_string(), None).is_some()).count(),
+            27
+        );
     }
+    let mut problems = server.problems();
     // Each is named once.
     problems.sort();
     assert_eq!(problems.len(), 3, "{problems:?}");
@@ -560,8 +641,8 @@ fn logs_that_can_not_be_read_hide_no_others() {
         assert!(problem.contains(&format!("no answer to open /logs/{name}")), "{problems:?}");
     }
     fake.fail(|_| None);
-    library.refresh(|text| panic!("{text}")).unwrap();
-    assert_eq!((library.len(), library.can_change()), (30, false));
+    let library = server.refresh_well();
+    assert!((10..40).all(|id| library.attempt(&id.to_string(), None).is_some()));
 }
 
 /// Each look gives up after one that fails, as the storage seems to be away.
@@ -572,17 +653,19 @@ fn logs_that_were_not_tried_come_before_those_that_failed() {
     fake.fail(|asked| {
         (asked == "entry /logs" || UNREADABLE.contains(&asked)).then(|| no_answer(asked))
     });
-    let mut problems = 0;
-    let mut library = Library::open(&logs, &store, &Limits::default(), |_| problems += 1).unwrap();
+    let server = Server::new(&logs, &store, None);
     let opened = |fake: &Fake| {
         let mut asked = fake.asked.lock().unwrap();
         asked.drain(..).filter(|asked| asked.starts_with("open /logs/")).count()
     };
-    assert_eq!((library.len(), problems, opened(&fake)), (0, 1, 1));
-    for _ in 0..8 {
-        library.refresh(|_| {}).unwrap();
-    }
-    assert_eq!(library.len(), 27);
+    let ready = |library: &Library| {
+        (10..40).filter(|id| library.attempt(&id.to_string(), None).is_some()).count()
+    };
+    assert_eq!((ready(&server.refresh()), server.problems().len(), opened(&fake)), (0, 1, 1));
+    // Nothing is converted until the storage answers.
+    assert_eq!((ready(&server.refresh()), server.problems().len(), opened(&fake)), (0, 0, 0));
+    fake.fail(|asked| UNREADABLE.contains(&asked).then(|| no_answer(asked)));
+    assert_eq!(ready(&server.refresh()), 27);
 }
 
 /// Each would hold a thread for half a minute.
@@ -594,10 +677,9 @@ fn not_all_files_are_tried_while_the_storage_is_away() {
         fs::write(fake.dir.path().join(format!("{id}/app.shs")), "").unwrap();
     }
     fake.fail(|asked| asked.starts_with("list ").then(|| no_answer(asked)));
-    let mut library = library_of(&plugin);
-    let mut problems = 0;
-    library.refresh(|_| problems += 1).unwrap();
-    assert_eq!(problems, 1);
+    let (server, _logs) = server_of(&plugin);
+    server.refresh();
+    assert_eq!(server.problems().len(), 1);
     let asked = fake.asked.lock().unwrap().len();
     assert!(asked < 70, "{asked}");
 }
@@ -617,14 +699,134 @@ fn the_folder_of_the_plugin_can_come_later() {
             "is not there yet. The first job with the plugin makes it",
         ),
     ] {
-        let mut library = library_of(&plugin);
-        let mut problems = Vec::new();
+        let (server, _logs) = server_of(&plugin);
         for _ in 0..2 {
-            library.refresh(|text| problems.push(text.to_owned())).unwrap();
+            server.refresh();
         }
+        let problems = server.problems();
         assert_eq!(problems, [format!("{plugin} {expected}")]);
         written(&real, "app", &[START, END], true);
-        library.refresh(|text| panic!("{text}")).unwrap();
+        let library = server.refresh_well();
         assert_eq!(library.len(), 1);
     }
 }
+
+/// What the server lists before it converts anything.
+#[test]
+fn new_logs_are_listed_at_once() {
+    let dir = tempfile::tempdir().unwrap();
+    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
+    fs::create_dir_all(&logs).unwrap();
+    fs::write(logs.join("app"), [START, ENVIRONMENT, END].concat()).unwrap();
+    fs::write(
+        logs.join("b.inprogress"),
+        [&START.replace("\"app\"", "\"b\""), ENVIRONMENT].concat(),
+    )
+    .unwrap();
+    fs::write(logs.join("c.inprogress"), "").unwrap();
+    let server = Server::new(&logs, &store, None);
+    assert!(server.keeper.library().scanned.is_none());
+    server.keeper.look().unwrap();
+    let library = server.keeper.library();
+    assert!(library.scanned.is_some());
+    assert_eq!((library.len(), library.in_work()), (2, 3));
+    let app = library.find("app", None).unwrap();
+    assert!(app.app.is_none() && app.info.completed && app.info.end_time > 1);
+    let answer = get(&library, "/api/v1/applications/app/jobs", "");
+    assert_eq!(answer.status, 503);
+    assert_eq!(get(&library, "/api/v1/applications/app/logs", "").status, 200);
+
+    server.keeper.convert_all();
+    let library = server.keeper.library();
+    assert_eq!((library.len(), library.in_work()), (2, 0));
+    assert_eq!(library.find("app", None).unwrap().info.end_time, 9);
+    assert!(!library.find("b", None).unwrap().info.completed);
+    assert_eq!(server.problems(), Vec::<String>::new());
+
+    // A running application is not converted each time that its log grows.
+    let grow = |name: &str| {
+        let mut log = fs::OpenOptions::new().append(true).open(logs.join(name)).unwrap();
+        std::io::Write::write_all(&mut log, ENVIRONMENT.as_bytes()).unwrap();
+    };
+    grow("b.inprogress");
+    fs::write(logs.join("c.inprogress"), START.replace("\"app\"", "\"c\"")).unwrap();
+    server.keeper.look().unwrap();
+    let library = server.keeper.library();
+    assert_eq!((library.len(), library.in_work()), (2, 1));
+    assert!(library.find("b", None).unwrap().stale);
+    assert_eq!(server.refresh_well().len(), 3);
+}
+
+/// Then the history file is all there is. Spark's server forgets the application.
+#[test]
+fn an_application_stays_when_its_log_is_deleted() {
+    let dir = tempfile::tempdir().unwrap();
+    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
+    fs::create_dir_all(&logs).unwrap();
+    fs::write(logs.join("app"), [START, ENVIRONMENT, END].concat()).unwrap();
+    fs::write(logs.join("new"), START.replace("\"app\"", "\"new\"")).unwrap();
+    let server = Server::new(&logs, &store, None);
+    server.refresh_well();
+    fs::write(logs.join("gone"), START.replace("\"app\"", "\"gone\"")).unwrap();
+    server.keeper.look().unwrap();
+    assert_eq!(server.keeper.library().len(), 3);
+    for name in ["app", "new", "gone"] {
+        fs::remove_file(logs.join(name)).unwrap();
+    }
+    fs::create_dir(store.join("not ours")).unwrap();
+    for server in [server, Server::new(&logs, &store, None)] {
+        let library = server.refresh_well();
+        assert_eq!(library.len(), 2);
+        assert_eq!(get(&library, "/api/v1/applications/app/environment", "").status, 200);
+        assert_eq!(get(&library, "/api/v1/applications/app/logs", "").status, 404);
+    }
+}
+
+/// By another server, or after someone deleted it.
+#[test]
+fn a_history_file_that_was_replaced_is_opened_again() {
+    let dir = tempfile::tempdir().unwrap();
+    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
+    fs::create_dir_all(&logs).unwrap();
+    let write = |name: &str| {
+        let start = START.replace("\"App Name\":\"a\"", &format!("\"App Name\":\"{name}\""));
+        fs::write(logs.join("app"), [&start, ENVIRONMENT, END].concat()).unwrap();
+    };
+    write("a");
+    let server = Server::new(&logs, &store, None);
+    let used = server.refresh_well();
+    assert!(!server.keeper.renew(&used, "app", None));
+    write("other name");
+    Server::new(&logs, &store, None).refresh_well();
+    assert!(server.keeper.renew(&used, "app", None));
+    let library = server.keeper.library();
+    assert_eq!(library.newest("app").unwrap().1, "other name");
+    // Whoever still has the old one only needs to ask again.
+    assert!(server.keeper.renew(&used, "app", None));
+    assert_eq!(server.refresh_well().in_work(), 0);
+}
+
+#[test]
+fn threads_convert_all_logs_and_show_them() {
+    let dir = tempfile::tempdir().unwrap();
+    let logs = dir.path().join("logs");
+    fs::create_dir_all(&logs).unwrap();
+    for id in 10..40 {
+        let start = START.replace("\"app\"", &format!("\"{id}\""));
+        fs::write(logs.join(id.to_string()), start + ENVIRONMENT + END).unwrap();
+    }
+    let server = Server::new(&logs, &dir.path().join("store"), None);
+    let keeper = Arc::new(server.keeper);
+    for asked in [false, false, true] {
+        let keeper = keeper.clone();
+        std::thread::spawn(move || keeper.convert_forever(asked));
+    }
+    keeper.look().unwrap();
+    let start = std::time::Instant::now();
+    let done =
+        |library: &Library| (10..40).all(|id| library.attempt(&id.to_string(), None).is_some());
+    while !done(&keeper.library()) {
+        assert!(start.elapsed() < Duration::from_secs(20));
+        std::thread::sleep(Duration::from_millis(5));
+    }
+}
````

`crates/api/tests/page_data.rs`:

````diff
--- a/crates/api/tests/page_data.rs
+++ b/crates/api/tests/page_data.rs
@@ -7,8 +7,9 @@ use shs_format::columns as c;
 use shs_format::tasks::{Column, TaskBlock, encode};
 use shs_replay::limits::Limits;
 use std::path::Path;
+use std::sync::Arc;
 
-fn open(logs: &str) -> (tempfile::TempDir, Library) {
+fn open(logs: &str) -> (tempfile::TempDir, Arc<Library>) {
     let store = tempfile::tempdir().unwrap();
     let logs = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests").join(logs);
     let report = |text: &str| panic!("{text}");
````

`crates/api/tests/settings.rs`:

````diff
--- a/crates/api/tests/settings.rs
+++ b/crates/api/tests/settings.rs
@@ -1,13 +1,15 @@
 //! The settings of Spark's history server that change what the REST API shows. Checked on a Spark
 //! server built from branch-4.4 at 972cdf7a.
 use serde_json::{Value, json};
+use shs_api::keeper::Keeper;
 use shs_api::library::Library;
 use shs_api::settings::Settings;
 use shs_replay::limits::Limits;
+use std::sync::Arc;
 use tempfile::TempDir;
 
 /// The server for one application, with these attributes for its only executor.
-fn open(attributes: Value, more: &str, properties: &str) -> (Library, TempDir) {
+fn open(attributes: Value, more: &str, properties: &str) -> (Arc<Library>, TempDir) {
     let lines = [
         json!({"Event": "SparkListenerApplicationStart", "App Name": "a", "App ID": "app",
             "Timestamp": 1, "User": "u"}),
@@ -21,8 +23,12 @@ fn open(attributes: Value, more: &str, properties: &str) -> (Library, TempDir) {
     let text: String = lines.iter().map(|line| format!("{line}\n")).collect();
     std::fs::write(dir.path().join("app"), text + more).unwrap();
     let report = |text: &str| panic!("{text}");
-    let library = Library::open(dir.path(), &dir.path().join(".store"), &Limits::default(), report);
-    (library.unwrap().with_settings(Settings::from_properties(properties).unwrap()), dir)
+    let (logs, store) = (dir.path().into(), (&dir.path().join(".store")).into());
+    let settings = Settings::from_properties(properties).unwrap();
+    let keeper = Keeper::new(logs, store, None, &Limits::default(), settings, report).unwrap();
+    keeper.look().unwrap();
+    keeper.convert_all();
+    (keeper.library(), dir)
 }
 
 fn ask(library: &Library, page: &str) -> Value {
````

`crates/api/tests/spark_results.rs`:

````diff
--- a/crates/api/tests/spark_results.rs
+++ b/crates/api/tests/spark_results.rs
@@ -4,16 +4,17 @@ use serde_json::{Value, json};
 use shs_api::library::Library;
 use shs_replay::limits::Limits;
 use std::path::{Path, PathBuf};
+use std::sync::Arc;
 
 fn tests(name: &str) -> PathBuf {
     Path::new(env!("CARGO_MANIFEST_DIR")).join("tests").join(name)
 }
 
-fn open(logs: &str) -> (tempfile::TempDir, Library) {
+fn open(logs: &str) -> (tempfile::TempDir, Arc<Library>) {
     open_limited(logs, &Limits::default())
 }
 
-fn open_limited(logs: &str, limits: &Limits) -> (tempfile::TempDir, Library) {
+fn open_limited(logs: &str, limits: &Limits) -> (tempfile::TempDir, Arc<Library>) {
     let store = tempfile::tempdir().unwrap();
     let mut problems = Vec::new();
     let library =
````

`crates/cli/tests/serve.rs` (new):

````rust
//! The program itself: how it starts and ends.
use std::io::{BufRead, BufReader, Read};
use std::process::{Child, Command, Stdio};

fn serve(logs: &str, store: &str) -> Child {
    let mut command = Command::new(env!("CARGO_BIN_EXE_shs"));
    command.args(["serve", logs, store, "127.0.0.1:0"]);
    command.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap()
}

#[test]
fn it_listens_first_and_ends_when_told() {
    let store = tempfile::tempdir().unwrap();
    let logs = concat!(env!("CARGO_MANIFEST_DIR"), "/../api/tests/rules/logs");
    let mut server = serve(logs, store.path().to_str().unwrap());
    let mut lines = BufReader::new(server.stdout.take().unwrap()).lines();
    let mut line = || lines.next().unwrap().unwrap();
    assert!(line().starts_with("listening on http://127.0.0.1:"));
    let ready = line();
    assert!(ready.contains(" applications ready in ") && !ready.starts_with("0 "), "{ready}");
    let stop = Command::new("kill").arg(server.id().to_string()).status().unwrap();
    assert!(stop.success() && server.wait().unwrap().success());
}

#[test]
fn it_ends_without_a_folder_of_logs() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();
    let mut server = serve(&path("logs"), &path("store"));
    assert!(!server.wait().unwrap().success());
    let mut text = String::new();
    server.stderr.take().unwrap().read_to_string(&mut text).unwrap();
    assert!(text.contains("No such file") && text.contains("logs"), "{text}");
}
````

`crates/web/tests/common/mod.rs`:

````diff
--- a/crates/web/tests/common/mod.rs
+++ b/crates/web/tests/common/mod.rs
@@ -1,13 +1,18 @@
 //! Not every test file uses all of this.
 #![allow(dead_code)]
 
+use shs_api::keeper::Keeper;
 use shs_api::library::Library;
 use shs_replay::limits::Limits;
+use shs_web::server::Server;
 use shs_web::settings::Settings;
 use shs_web::text::Clock;
 use shs_web::{Answer, Site, Visit};
 use std::fs;
+use std::io::{Read, Write};
+use std::net::{SocketAddr, TcpStream};
 use std::path::Path;
+use std::sync::Arc;
 use tempfile::TempDir;
 
 /// The server for a folder of logs in this repository. The folder must live as long as the server.
@@ -17,7 +22,46 @@ pub fn site(logs: &str, properties: &str) -> (Site, TempDir) {
     let limits = Limits::from_properties(properties).unwrap();
     let library = Library::open(&logs, store.path(), &limits, |text| panic!("{text}")).unwrap();
     let settings = Settings::from_properties(properties).unwrap();
-    (Site { library, settings, clock: Clock::utc() }, store)
+    (Site { library, settings: settings.into(), clock: Clock::utc() }, store)
+}
+
+/// A server on the network, for a folder of logs in this repository or elsewhere. It has looked for
+/// logs once, and has not converted them.
+pub fn serve(logs: &str, properties: &str) -> (SocketAddr, Arc<Keeper>, TempDir) {
+    let store = tempfile::tempdir().unwrap();
+    let logs = Path::new(env!("CARGO_MANIFEST_DIR")).join("..").join(logs);
+    let limits = Limits::from_properties(properties).unwrap();
+    let report = |text: &str| eprintln!("{text}");
+    let keeper = Keeper::new(
+        (&logs).into(),
+        (&store.path()).into(),
+        None,
+        &limits,
+        Default::default(),
+        report,
+    );
+    let keeper = Arc::new(keeper.unwrap());
+    keeper.look().unwrap();
+    let settings = Settings::from_properties(properties).unwrap().into();
+    let server = Server { keeper: keeper.clone(), settings, clock: Clock::utc() };
+    let (send, receive) = std::sync::mpsc::channel();
+    std::thread::spawn(move || {
+        tokio::runtime::Runtime::new().unwrap().block_on(async {
+            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
+            send.send(listener.local_addr().unwrap()).unwrap();
+            shs_web::server::serve(listener, server).await
+        })
+    });
+    (receive.recv().unwrap(), keeper, store)
+}
+
+pub fn send(address: SocketAddr, method: &str, path: &str, headers: &str) -> Vec<u8> {
+    let mut stream = TcpStream::connect(address).unwrap();
+    write!(stream, "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{headers}\r\n")
+        .unwrap();
+    let mut answer = Vec::new();
+    stream.read_to_end(&mut answer).unwrap();
+    answer
 }
 
 /// The answer in one line, or the whole page.
````

`crates/web/tests/proxy.rs`:

````diff
--- a/crates/web/tests/proxy.rs
+++ b/crates/web/tests/proxy.rs
@@ -1,26 +1,11 @@
 //! A proxy can show this server under another path.
 mod common;
 
-use std::io::{Read, Write};
-
 /// The links of the first page to a style, for a request through Knox.
 fn style(properties: &str) -> String {
-    let (site, _store) = common::site("api/tests/rules/logs", properties);
-    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
-    listener.set_nonblocking(true).unwrap();
-    let address = listener.local_addr().unwrap();
-    std::thread::spawn(move || {
-        tokio::runtime::Runtime::new().unwrap().block_on(async {
-            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
-            shs_web::server::serve(listener, shs_web::server::Current::new(site)).await
-        })
-    });
-    let mut stream = std::net::TcpStream::connect(address).unwrap();
-    let request =
-        "GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\nX-Forwarded-Context: /knox\r\n";
-    write!(stream, "{request}\r\n").unwrap();
-    let mut page = String::new();
-    stream.read_to_string(&mut page).unwrap();
+    let (address, _, _store) = common::serve("api/tests/rules/logs", properties);
+    let page = common::send(address, "GET", "/", "X-Forwarded-Context: /knox\r\n");
+    let page = String::from_utf8(page).unwrap();
     page.split("webui.css").next().unwrap().rsplit("href=\"").next().unwrap().to_owned()
 }
 
````

`crates/web/tests/server.rs`:

````diff
--- a/crates/web/tests/server.rs
+++ b/crates/web/tests/server.rs
@@ -1,41 +1,20 @@
 //! What only a real connection shows.
 mod common;
 
-use shs_web::Site;
-use std::io::{Read, Write};
-use std::net::{SocketAddr, TcpStream};
+use common::send;
+use std::net::SocketAddr;
 use tempfile::TempDir;
 
 fn start() -> (SocketAddr, TempDir) {
-    let (site, store) = common::site("api/tests/rules/logs", "");
-    (serve(site), store)
-}
-
-fn serve(site: Site) -> SocketAddr {
-    let (send, receive) = std::sync::mpsc::channel();
-    std::thread::spawn(move || {
-        tokio::runtime::Runtime::new().unwrap().block_on(async {
-            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
-            send.send(listener.local_addr().unwrap()).unwrap();
-            shs_web::server::serve(listener, shs_web::server::Current::new(site)).await
-        })
-    });
-    receive.recv().unwrap()
+    let (address, keeper, store) = common::serve("api/tests/rules/logs", "");
+    keeper.convert_all();
+    (address, store)
 }
 
 fn ask(address: SocketAddr, path: &str, headers: &str) -> Vec<u8> {
     send(address, "GET", path, headers)
 }
 
-fn send(address: SocketAddr, method: &str, path: &str, headers: &str) -> Vec<u8> {
-    let mut stream = TcpStream::connect(address).unwrap();
-    write!(stream, "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{headers}\r\n")
-        .unwrap();
-    let mut answer = Vec::new();
-    stream.read_to_end(&mut answer).unwrap();
-    answer
-}
-
 /// The status line, the headers in lower case, and the body.
 fn get(address: SocketAddr, path: &str, headers: &str) -> (String, String, Vec<u8>) {
     let answer = ask(address, path, headers);
@@ -116,8 +95,9 @@ fn an_id_can_have_any_letters() {
     let start = r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"ï日😀\n","Timestamp":1,"User":"u"}"#;
     std::fs::create_dir(dir.path().join("logs")).unwrap();
     std::fs::write(dir.path().join("logs/x"), start).unwrap();
-    let (site, _store) = common::site(dir.path().join("logs").to_str().unwrap(), "");
-    let answer = ask(serve(site), "/api/v1/applications/%C3%AF%E6%97%A5%F0%9F%98%80%0A/logs", "");
+    let (address, keeper, _store) = common::serve(dir.path().join("logs").to_str().unwrap(), "");
+    keeper.convert_all();
+    let answer = ask(address, "/api/v1/applications/%C3%AF%E6%97%A5%F0%9F%98%80%0A/logs", "");
     assert!(answer.starts_with(b"HTTP/1.1 200 "), "{}", answer.escape_ascii());
     let name = b"filename=eventLogs-\xef    .zip\r\n";
     let found = answer.windows(name.len()).any(|bytes| bytes == name);
````

- [ ] **Step 2: See them fail**

Run: `cargo test -p shs-api --test library`
Expected: it doesn't compile, because there is no `shs_api::keeper`

- [ ] **Step 3: Write the code**

`Cargo.toml`:

````diff
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -48,7 +48,7 @@ tower-http = { version = "0.6", features = ["compression-gzip"] }
 uuid = { version = "1", features = ["v4"] }
 whoami = "1"
 zip = { version = "8", default-features = false, features = ["deflate-flate2-zlib-rs"] }
-tokio = { version = "1", features = ["net", "rt-multi-thread", "sync", "time"] }
+tokio = { version = "1", features = ["net", "rt-multi-thread", "signal", "sync", "time"] }
 zstd = "0.13"
 
 [profile.release]
````

`crates/api/src/keeper.rs` (new):

````rust
//! Keeps the server up to date: looks for new and changed event logs, converts them, and gives out a
//! `Library` with what there is.
use crate::app::OpenApp;
use crate::caught;
use crate::library::{Attempt, Library};
use crate::many::{Misses, at_once};
use crate::queue::{Queue, Task};
use crate::settings::Settings;
use crate::written::Written;
use anyhow::{Context, Error, Result};
use shs_format::container::FILE_NAME;
use shs_format::place::{Entry, Place, is_away, is_not_found};
use shs_format::proto::App;
use shs_replay::convert::{convert_counted, read_start};
use shs_replay::limits::Limits;
use shs_replay::log::{EventLog, IN_PROGRESS};
use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::sync::watch;

/// For the files of logs only. What our Spark plugin wrote is the only copy.
const ADVICE: &str = ". Delete this file to convert the event log again";
/// How many logs a look handles before it shows them.
const PART: usize = 256;
/// While many logs are converted, their applications are shown this often, as each time takes a
/// while when there are thousands.
const PAUSE: Duration = Duration::from_millis(250);
/// Who opens an application whose log grew waits for the conversion of a log up to this size. For a
/// larger one they get what there was before.
const SMALL: u64 = 32 << 20;
/// Who waits for a log that grew gets what there was before after this time.
const PATIENCE: Duration = Duration::from_secs(5);
/// A log that keeps growing is not converted again before this many times the last conversion's time
/// went by.
const REST: u32 = 5;

type Report = Box<dyn Fn(&str) + Send + Sync>;

pub struct Keeper {
    logs: Place,
    store: Place,
    limits: Limits,
    settings: Arc<Settings>,
    report: Report,
    log_dir: String,
    queue: Arc<Queue>,
    /// For history files on their way to other storage.
    temp: Mutex<Option<TempDir>>,
    /// For one look at a time.
    looks: Mutex<Looks>,
    known: Mutex<Known>,
    shown: watch::Sender<Arc<Library>>,
}

struct Looks {
    written: Option<Written>,
    /// Logs that are none, with the reason.
    odd: HashMap<OsString, String>,
}

#[derive(Default)]
struct Known {
    /// By the name in the folder.
    logs: BTreeMap<OsString, Log>,
    /// From our Spark plugin.
    written: Vec<Arc<OpenApp>>,
    scanned: Option<i64>,
    /// What keeps us from the files, also from those of our Spark plugin.
    problem: Option<Problem>,
    /// Why nothing can be converted.
    away: Option<String>,
    shown: Option<Instant>,
    /// Whether something changed since then.
    later: bool,
}

/// An event log, or the history file that is left of one.
#[derive(Default)]
struct Log {
    /// As the last look found it. `None` when it is gone.
    log: Option<Arc<EventLog>>,
    /// When its folder changed. 0 for a single file.
    folder: i64,
    /// What its start says, until it is converted.
    start: Option<Arc<App>>,
    converted: Option<Converted>,
    /// Why this state of the log can't be converted.
    problem: Option<String>,
    /// How often the storage gave no answer for it.
    missed: usize,
    /// Whether that was reported.
    told: bool,
}

struct Converted {
    app: Arc<OpenApp>,
    /// That of `app`. When the log grew, with a new time of the last update.
    info: Arc<App>,
    /// The state of the log it was made from.
    of: Option<Arc<EventLog>>,
    took: Duration,
    at: Instant,
}

impl Converted {
    fn new(mut app: OpenApp, of: Option<Arc<EventLog>>, settings: &Arc<Settings>) -> Self {
        app.settings = settings.clone();
        let info = Arc::new(app.info.clone());
        Self { app: Arc::new(app), info, of, took: Duration::ZERO, at: Instant::now() }
    }
}

/// What keeps us from the files, and whether the storage didn't answer.
#[derive(Clone, PartialEq)]
struct Problem {
    text: String,
    away: bool,
}

impl Log {
    fn stale(&self) -> bool {
        self.log.is_some() && self.converted.as_ref().is_some_and(|made| made.of != self.log)
    }

    /// Whether to convert it without being asked. A log in progress would never be done.
    fn is_due(&self) -> bool {
        let Some(log) = &self.log else { return false };
        self.problem.is_none() && (self.converted.is_none() || (self.stale() && log.completed))
    }
}

/// What a look finds out about a log.
struct Found {
    name: OsString,
    folder: i64,
    log: Arc<EventLog>,
}

/// What there is of a new log.
enum Before {
    Stored(Box<OpenApp>),
    Start(Option<Box<App>>),
}

impl Keeper {
    /// `written` is the folder of our Spark plugin.
    pub fn new(
        logs: Place,
        store: Place,
        written: Option<Place>,
        limits: &Limits,
        settings: Settings,
        report: impl Fn(&str) + Send + Sync + 'static,
    ) -> Result<Self> {
        let log_dir = match logs.local() {
            Some(path) => std::fs::canonicalize(path)
                .with_context(|| format!("open {}", path.display()))?
                .display()
                .to_string(),
            None => logs.to_string(),
        };
        let queue = Arc::<Queue>::default();
        let library =
            Library { log_dir: log_dir.clone(), queue: queue.clone(), ..Library::default() };
        Ok(Self {
            logs,
            store,
            limits: limits.clone(),
            settings: Arc::new(settings),
            report: Box::new(report),
            log_dir,
            queue,
            temp: Mutex::default(),
            looks: Mutex::new(Looks { written: written.map(Written::new), odd: HashMap::new() }),
            known: Mutex::default(),
            shown: watch::Sender::new(Arc::new(library)),
        })
    }

    pub fn library(&self) -> Arc<Library> {
        self.shown.borrow().clone()
    }

    fn known(&self) -> MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Looks for logs and files of our Spark plugin that are new, changed or gone. What can't be read
    /// stays as it was. The error is only for a folder of event logs that is not there.
    pub fn look(&self) -> Result<()> {
        let mut looks = self.looks.lock().unwrap_or_else(PoisonError::into_inner);
        let looks = &mut *looks;
        let scanned = crate::now();
        let logs = self.look_at_logs(&mut looks.odd, scanned);
        let gone = matches!(&logs, Err(error) if is_not_found(error));
        let listed = logs.is_ok();
        let mut problem = logs.err();
        if gone && self.known().scanned.is_none() {
            return Err(problem.expect("the folder is gone"));
        }
        if problem.is_none() && self.known().away.is_some() {
            // Perhaps only the folder of the history files, which a look doesn't need.
            problem = self.check().err();
        }
        let away =
            problem.as_ref().filter(|error| is_away(error)).map(|error| format!("{error:#}"));
        if let Some(written) = &mut looks.written {
            let done = written.look(&self.settings, &self.report);
            problem = problem.or(done.err());
            self.known().written = written.apps().cloned().collect();
        }
        let mut known = self.known();
        self.pause(&mut known, away);
        if listed {
            known.scanned = Some(scanned);
        }
        self.queue.found(0);
        self.tell(&mut known, problem);
        self.show(&mut known);
        Ok(())
    }

    /// Fails when the storage is away, and not only some of the files.
    fn check(&self) -> Result<()> {
        self.logs.entry()?;
        self.store.entry()?;
        Ok(())
    }

    /// Reports a problem, but not again when it is still there. While the storage is away, each try
    /// can fail in another way.
    fn tell(&self, known: &mut Known, error: Option<Error>) {
        let problem = error.map(|error| {
            let away = is_away(&error);
            let again = if away { ". This is tried again until the storage answers" } else { "" };
            Problem { text: format!("{error:#}{again}"), away }
        });
        if let Some(new) = &problem
            && !known.problem.as_ref().is_some_and(|old| old == new || (old.away && new.away))
        {
            (self.report)(&new.text);
        }
        known.problem = problem;
    }

    /// Nothing is converted while the storage of the logs or of their history files is away.
    fn pause(&self, known: &mut Known, away: Option<String>) {
        self.queue.pause(away.is_some());
        known.away = away;
    }

    fn look_at_logs(&self, odd: &mut HashMap<OsString, String>, scanned: i64) -> Result<()> {
        // Spark skips hidden files too.
        let hidden = |name: &OsStr| name.to_string_lossy().starts_with(['.', '_']);
        let rolling = |name: &OsStr| name.to_string_lossy().starts_with("eventlog_v2_");
        let entries: Vec<Entry> = self.logs.list()?;
        let first = self.known().scanned.is_none();
        let old: HashMap<OsString, (i64, Arc<EventLog>)> = {
            let known = self.known();
            let there = known.logs.iter();
            there
                .filter_map(|(name, one)| Some((name.clone(), (one.folder, one.log.clone()?))))
                .collect()
        };
        let mut there = HashSet::new();
        let mut found = Vec::new();
        let mut away = None;
        let mut add = |name: OsString, folder, log: Result<EventLog>| {
            there.insert(name.clone());
            match log {
                Ok(log) => {
                    odd.remove(&name);
                    if old.get(&name).is_none_or(|(_, old)| **old != log) {
                        found.push(Found { name, folder, log: Arc::new(log) });
                    }
                }
                Err(error) if is_away(&error) => {
                    away.get_or_insert(error);
                }
                Err(error) => {
                    // Spark may just be making it, so only the second look says so.
                    let text = format!("skipped {}: {error:#}", name.to_string_lossy());
                    let told = odd.insert(name, text.clone());
                    if first || told.is_some_and(|told| told != text) {
                        (self.report)(&text);
                    }
                }
            }
        };
        let mut folders = false;
        for entry in entries {
            if entry.folder {
                folders |= rolling(&entry.name);
            } else if !hidden(&entry.name) {
                let log = EventLog::file(self.logs.join(&entry.name), &entry);
                add(entry.name, 0, Ok(log));
            }
        }
        if folders {
            let is_known = |folder: &Entry| {
                old.get(&folder.name)
                    .is_some_and(|(time, log)| log.completed && *time == folder.modified)
                    || !rolling(&folder.name)
            };
            for (folder, files) in self.logs.folders(&is_known)? {
                if !rolling(&folder.name) {
                    continue;
                }
                let log = match files {
                    Ok(None) => match old.get(&folder.name) {
                        Some((_, log)) => Ok((**log).clone()),
                        None => continue,
                    },
                    Ok(Some(files)) => EventLog::folder(self.logs.join(&folder.name), files),
                    Err(error) => Err(error),
                };
                add(folder.name, folder.modified, log);
            }
        }
        odd.retain(|name, _| there.contains(name));
        // Spark starts with the newest log too.
        found.sort_by_cached_key(|found| (Reverse(found.log.modified), found.name.clone()));
        let mut stored = HashSet::new();
        if first {
            stored = self.stored()?;
            self.queue.found(found.len());
        }
        {
            let mut known = self.known();
            for (name, log) in known.logs.iter_mut().filter(|(name, _)| !there.contains(*name)) {
                log.log = None;
                odd.remove(name);
            }
            known.logs.retain(|_, log| log.log.is_some() || log.converted.is_some());
            self.queue.keep(|name| there.contains(name));
        }
        // Logs that were deleted when their history files were there. Those are all that is left.
        let without: Vec<_> =
            stored.iter().filter(|name| !there.contains(*name)).cloned().collect();
        let mut left = Vec::new();
        for (name, app) in at_once(without, |name| open_converted(&self.store.join(name))) {
            match app {
                Ok(app) => {
                    let converted = Some(Converted::new(app, None, &self.settings));
                    let log = Log { converted, ..Log::default() };
                    self.known().logs.insert(name.clone(), log);
                    left.push(name);
                }
                Err(error) if is_away(&error) => {
                    away.get_or_insert(error);
                }
                // Not ours, or damaged, and nothing can be done.
                Err(_) => {}
            }
        }
        let misses = Misses::default();
        let mut found = found.into_iter().peekable();
        while found.peek().is_some() {
            let part: Vec<_> = found.by_ref().take(PART).collect();
            let part = at_once(part, |found| match old.contains_key(&found.name) {
                true => Ok(None),
                false => {
                    let stored = !first || stored.contains(&found.name);
                    misses.count(|| self.before(found, stored)).map(Some)
                }
            });
            let mut known = self.known();
            for (found, before) in part {
                self.apply(&mut known, found, before, scanned, &mut away);
            }
            if first {
                self.queue.found(found.len());
            }
            self.add_due(&known);
            self.show(&mut known);
        }
        // The server can have ended before it removed them.
        for name in left {
            let old = take_old(&mut self.known(), &name);
            if let Some((old, new)) = old {
                remove_old(&self.store.join(old), &new);
            }
        }
        // Also those that failed before, and those of which a conversion missed the change.
        self.add_due(&self.known());
        // Else only these could not be read, and that is found out again when they are converted.
        if away.is_some() { self.check() } else { Ok(()) }
    }

    /// The names of the folders with history files.
    fn stored(&self) -> Result<HashSet<OsString>> {
        let there = self.store.entry()?.map(|_| self.store.list()).transpose()?;
        let there = there.unwrap_or_default().into_iter();
        Ok(there.map(|entry| entry.name).collect())
    }

    /// What there is of a log without converting it.
    fn before(&self, found: &Found, stored: bool) -> Result<Before> {
        if stored {
            match open_converted(&self.store.join(&found.name)) {
                Ok(app) => return Ok(Before::Stored(Box::new(app))),
                Err(error) if is_away(&error) => return Err(error),
                // It is not there, or has to be made again.
                Err(_) => {}
            }
        }
        match read_start(&found.log) {
            Err(error) if is_away(&error) => Err(error),
            start => Ok(Before::Start(start.unwrap_or_default().map(Box::new))),
        }
    }

    fn apply(
        &self,
        known: &mut Known,
        found: Found,
        before: Result<Option<Before>>,
        scanned: i64,
        away: &mut Option<Error>,
    ) {
        let Found { name, folder, log } = found;
        let entry = known.logs.entry(name).or_default();
        entry.log = Some(log.clone());
        entry.folder = folder;
        (entry.problem, entry.missed) = (None, 0);
        match before {
            Ok(None) => {}
            Ok(Some(Before::Stored(app))) => {
                let of = fits(&app.info, &log).then(|| log.clone());
                entry.converted = Some(Converted::new(*app, of, &self.settings));
            }
            Ok(Some(Before::Start(start))) => {
                entry.start = start.map(|mut start| {
                    // The rest is only known after the conversion.
                    start.completed = log.completed;
                    start.last_updated = if log.completed { log.modified } else { scanned };
                    start.end_time = if log.completed { log.modified } else { -1 };
                    start.duration = (start.end_time - start.start_time).max(0);
                    Arc::new(*start)
                });
            }
            Err(error) => {
                entry.missed += 1;
                away.get_or_insert(error);
            }
        }
        if !log.completed
            && entry.stale()
            && let Some(converted) = &mut entry.converted
        {
            Arc::make_mut(&mut converted.info).last_updated = scanned;
        }
    }

    fn add_due(&self, known: &Known) {
        let due = known.logs.iter().filter(|(_, log)| log.is_due());
        let due =
            due.filter_map(|(name, one)| Some((name.clone(), one.log.clone()?, one.missed > 0)));
        self.queue.add(due.collect());
    }

    /// Puts all together and shows it.
    fn show(&self, known: &mut Known) {
        let mut library = Library {
            log_dir: self.log_dir.clone(),
            scanned: known.scanned,
            queue: self.queue.clone(),
            away: known.away.clone(),
            ..Library::default()
        };
        let mut logs: Vec<_> = known.logs.iter().collect();
        // When two have the same attempt, the last one stays. Files whose log is gone come first, as
        // Spark renames a log at its end.
        logs.sort_by_key(|(name, one)| {
            (one.log.is_some(), one.log.as_ref().map(|log| Reverse(log.modified)), *name)
        });
        for (name, one) in logs {
            let (info, app) = match (&one.converted, &one.start) {
                (Some(converted), _) => (converted.info.clone(), Some(converted.app.clone())),
                (None, Some(start)) => match &one.problem {
                    Some(problem) => {
                        library.problems.insert(start.id.clone(), problem.clone());
                        continue;
                    }
                    None => (start.clone(), None),
                },
                (None, None) => continue,
            };
            let (name, log, stale) = (Some(name.clone()), one.log.clone(), one.stale());
            library.add(Attempt { info, app, log, name, stale });
        }
        for app in &known.written {
            let info = &app.info;
            let mut log = None;
            if let Some(other) = library.find(&info.id, info.attempt_id.as_deref()) {
                let lacks = !info.completed || info.dropped_events > 0 || !info.stopped.is_empty();
                if other.info.completed && lacks {
                    continue;
                }
                log = other.log.clone();
            }
            let info = Arc::new(info.clone());
            library.add(Attempt { info, app: Some(app.clone()), log, name: None, stale: false });
        }
        (known.shown, known.later) = (Some(Instant::now()), false);
        self.shown.send_replace(Arc::new(library));
    }

    /// Converts logs until the process ends. With `asked`, only those that someone waits for.
    pub fn convert_forever(&self, asked: bool) {
        loop {
            let task = self.queue.try_next(asked).unwrap_or_else(|| {
                self.show_now();
                self.queue.next(asked)
            });
            // The next result can take a while.
            if task.log.size > SMALL {
                self.show_now();
            }
            self.convert(&task);
        }
    }

    /// Shows what `convert` left for later.
    fn show_now(&self) {
        let mut known = self.known();
        if known.later {
            self.show(&mut known);
        }
    }

    /// Returns when nothing is left to do now.
    pub fn convert_all(&self) {
        while let Some(task) = self.queue.try_next(false) {
            self.convert(&task);
        }
        self.show(&mut self.known());
    }

    fn convert(&self, task: &Task) {
        let Task { name, log, read, .. } = task;
        let start = Instant::now();
        let done = caught(|| self.convert_one(name, log, read));
        let took = start.elapsed();
        // When the storage is away, the other logs would fail too.
        let away = match &done {
            Err(error) if is_away(error) => self.check().err(),
            _ => None,
        };
        let mut guard = self.known();
        let known = &mut *guard;
        match done {
            Ok((app, stopped)) => {
                if let Some(stopped) = stopped {
                    let name = name.to_string_lossy();
                    (self.report)(&format!("the rest of {name} was not read: {stopped}"));
                }
                let of = Some(log.clone());
                let converted = Converted { took, ..Converted::new(app, of, &self.settings) };
                let entry = known.logs.entry(name.clone()).or_default();
                *entry = Log {
                    log: entry.log.take(),
                    folder: entry.folder,
                    converted: Some(converted),
                    ..Log::default()
                };
            }
            Err(error) => {
                if let Some(entry) = known.logs.get_mut(name)
                    && entry.log.as_ref() == Some(log)
                {
                    self.failed(entry, name, log, &error, away.is_some());
                }
            }
        }
        if let Some(error) = away {
            self.pause(known, Some(format!("{error:#}")));
            self.tell(known, Some(error));
        }
        let asked = self.queue.finish(name);
        let recent = known.shown.is_some_and(|shown| shown.elapsed() < PAUSE);
        if asked || !recent || self.queue.is_empty() {
            self.show(known);
        } else {
            known.later = true;
        }
        let old = take_old(known, name);
        drop(guard);
        if let Some((old, new)) = old {
            remove_old(&self.store.join(old), &new);
        }
    }

    fn failed(&self, entry: &mut Log, name: &OsStr, log: &EventLog, error: &Error, away: bool) {
        let shown = name.to_string_lossy();
        // Once can be because the storage was away for a moment, or because Spark renamed the log. Then
        // the next look finds out.
        if is_away(error) || is_not_found(error) {
            entry.missed += 1;
            if !away && entry.missed > 1 && !entry.told {
                entry.told = true;
                (self.report)(&format!("{shown} can't be read, and is tried again: {error:#}"));
            }
            return;
        }
        entry.problem = Some(format!("{error:#}"));
        // The application may only have started to write it.
        if log.completed || entry.start.is_some() {
            (self.report)(&format!("skipped {shown}: {error:#}"));
        }
    }

    /// Also returns why the conversion stopped early, if it did.
    fn convert_one(
        &self,
        name: &OsStr,
        log: &EventLog,
        read: &Arc<AtomicU64>,
    ) -> Result<(OpenApp, Option<String>)> {
        read.store(0, Ordering::Relaxed);
        let dir = self.store.join(name);
        let stats = match dir.local() {
            Some(dir) => convert_counted(log, dir, &self.limits, read)?,
            None => {
                let temp = self.temp()?;
                let stats = convert_counted(log, temp.path(), &self.limits, read)?;
                dir.join(FILE_NAME).put(&temp.path().join(FILE_NAME))?;
                stats
            }
        };
        Ok((open_converted(&dir)?, stats.stopped))
    }

    /// All of these are in one folder, so that `stop` can remove them.
    fn temp(&self) -> Result<TempDir> {
        let mut all = self.temp.lock().unwrap_or_else(PoisonError::into_inner);
        let all = match &mut *all {
            Some(all) => all,
            none => none.insert(tempfile::Builder::new().prefix("shs-").tempdir()?),
        };
        Ok(tempfile::tempdir_in(all.path())?)
    }

    /// Removes the temporary files. The process should end after that.
    pub fn stop(&self) {
        self.temp.lock().unwrap_or_else(PoisonError::into_inner).take();
    }

    /// Waits until this attempt has a history file, and converts its log before the others. When the
    /// log only grew, this converts it again, and doesn't wait long. Gives up after `patience`, when
    /// the log can't be converted, and when the storage is away.
    pub async fn ready(&self, id: &str, attempt: Option<&str>, patience: Duration) -> Arc<Library> {
        let start = Instant::now();
        let mut shown = self.shown.subscribe();
        loop {
            let library = shown.borrow_and_update().clone();
            let Some(found) = library.find(id, attempt) else { return library };
            let (Some(name), Some(log)) = (&found.name, &found.log) else { return library };
            let patience = match &found.app {
                Some(_) if !found.stale || log.size > SMALL => Duration::ZERO,
                Some(_) => patience.min(PATIENCE),
                None => patience,
            };
            if library.away.is_some() || (found.app.is_some() && !found.stale) {
                return library;
            }
            if found.app.is_none() || self.has_rested(name) {
                self.queue.ask(name, log);
            }
            let left = patience.saturating_sub(start.elapsed());
            if left.is_zero() || tokio::time::timeout(left, shown.changed()).await.is_err() {
                return self.library();
            }
        }
    }

    /// Whether a log that grew may be converted again.
    fn has_rested(&self, name: &OsStr) -> bool {
        let known = self.known();
        let converted = known.logs.get(name).and_then(|one| one.converted.as_ref());
        converted.is_none_or(|made| {
            made.of.as_ref().is_none_or(|log| log.size <= SMALL)
                || made.at.elapsed() >= made.took * REST
        })
    }

    /// After an error with `used`, returns whether there is something else by now. The file can have
    /// been replaced, by us or by another server, or was deleted.
    pub fn renew(&self, used: &Library, id: &str, attempt: Option<&str>) -> bool {
        let find = |library: &Library| library.find(id, attempt).cloned();
        let Some(Attempt { app: Some(used), name, .. }) = find(used) else { return false };
        let now = find(&self.library());
        if !now.and_then(|now| now.app).is_some_and(|now| Arc::ptr_eq(&now, &used)) {
            return true;
        }
        let Some(name) = name else { return false };
        let opened = open_converted(&self.store.join(&name));
        let mut known = self.known();
        let Some(one) = known.logs.get_mut(&name) else { return true };
        match opened {
            Ok(app) if app.info == used.info => return false,
            Ok(app) => {
                let of = one.log.clone().filter(|log| fits(&app.info, log));
                one.converted = Some(Converted::new(app, of, &self.settings));
            }
            Err(error) if is_away(&error) => return false,
            Err(_) => {
                let start = one.converted.take().map(|converted| converted.info);
                one.start = start;
                if one.log.is_none() {
                    known.logs.remove(&name);
                }
            }
        }
        self.add_due(&known);
        self.show(&mut known);
        true
    }
}

/// Whether the history file was made from this state of the log.
fn fits(info: &App, log: &EventLog) -> bool {
    (info.log_modified, info.log_completed) == (log.modified, log.completed)
        // Older files don't have the size.
        && [0, log.size as i64].contains(&info.log_size)
}

fn open_converted(dir: &Place) -> Result<OpenApp> {
    let mut app = caught(|| OpenApp::open(dir))?;
    app.reader.advice = ADVICE;
    Ok(app)
}

/// Spark takes the end off a log's name when the application ends. Forgets the history file of the
/// log with its old name when there is one for the new name, and returns both.
fn take_old(known: &mut Known, name: &OsStr) -> Option<(OsString, Arc<OpenApp>)> {
    let name = name.to_string_lossy();
    let new = OsString::from(name.strip_suffix(IN_PROGRESS).unwrap_or(&name));
    let mut old = new.clone();
    old.push(IN_PROGRESS);
    let new = known.logs.get(&new)?.converted.as_ref()?.app.clone();
    // Spark can leave both, and then each has its history file.
    if known.logs.get(&old)?.log.is_some() {
        return None;
    }
    known.logs.remove(&old);
    Some((old, new))
}

/// Removes the history file that was made before the application ended. A file that is not of the same
/// application attempt is not ours, so it stays, and so does a folder with other files.
fn remove_old(dir: &Place, app: &OpenApp) {
    if let Ok(old) = OpenApp::open(dir)
        && (&old.info.id, old.attempt()) == (&app.info.id, app.attempt())
        && dir.join(FILE_NAME).remove().is_ok()
    {
        let _ = dir.remove();
    }
}
````

`crates/api/src/lib.rs`:

````diff
--- a/crates/api/src/lib.rs
+++ b/crates/api/src/lib.rs
@@ -5,7 +5,9 @@ pub mod connect;
 mod dates;
 pub mod download;
 mod java_pattern;
+pub mod keeper;
 pub mod library;
+mod many;
 mod quantiles;
 mod query;
 pub mod queue;
@@ -14,13 +16,14 @@ pub mod settings;
 pub mod sql;
 mod stages;
 pub mod tasks;
+mod written;
 
 use anyhow::{Result, anyhow};
 use library::Library;
 use percent_encoding::percent_decode_str;
 use query::Query;
 pub use response::Response;
-use response::{Reply, json, not_found};
+use response::{Reply, json, not_found, unavailable};
 use serde::Serialize;
 use std::io::Write;
 use std::panic::{AssertUnwindSafe, catch_unwind};
@@ -62,13 +65,33 @@ fn route(library: &Library, path: &str, query: &Query) -> Reply {
             if page == ["logs"] {
                 return library.logs(id, attempt);
             }
-            let app = library.attempt(id, attempt).ok_or_else(|| app::no_such_app(id, attempt))?;
+            let found = library.find(id, attempt).ok_or_else(|| app::no_such_app(id, attempt))?;
+            let app = found.app.as_ref().ok_or_else(|| {
+                let reason = library.away.as_deref();
+                unavailable(
+                    reason.unwrap_or("The event log of this application is being converted."),
+                )
+            })?;
             app::handle(app, page, path, query)
         }
         _ => Err(not_found("")),
     }
 }
 
+/// The application attempt whose history file a request needs, by its ID.
+pub fn needs(path: &str) -> Option<(String, Option<String>)> {
+    let raw: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
+    let text = |part: &str| percent_decode_str(part).decode_utf8_lossy().into_owned();
+    let ["api", "v1", "applications", id, rest @ ..] = &raw[..] else { return None };
+    match rest {
+        ["logs", ..] => None,
+        [page, ..] if PAGES.contains(page) => Some((text(id), None)),
+        // These only need what the list has.
+        [] | [_] | [_, "logs"] => None,
+        [attempt, ..] => Some((text(id), Some(text(attempt)))),
+    }
+}
+
 const PAGES: [&str; 12] = [
     "jobs",
     "stages",
````

`crates/api/src/library.rs`:

````diff
--- a/crates/api/src/library.rs
+++ b/crates/api/src/library.rs
@@ -1,451 +1,125 @@
-//! The applications in a folder of event logs, and the history files made from them.
+//! What the server knows at one time: the applications of the event logs and of our Spark plugin.
+//! `Keeper` makes a new one when something changes.
 use crate::app::{OpenApp, no_such_app};
-use crate::caught;
 use crate::dates;
 use crate::download::Download;
+use crate::keeper::Keeper;
 use crate::query::Query;
+use crate::queue::{Position, Queue};
 use crate::response::{Failure, Reply, Response, bad_request, json, not_found};
 use crate::settings::Settings;
-use anyhow::{Error, Result, bail, ensure};
+use anyhow::{Result, ensure};
 use serde::Serialize;
-use shs_format::container::{FILE_NAME, INDEX_NAME};
 use shs_format::json::date;
-use shs_format::place::{Entry, Place, is_away, is_not_found};
+use shs_format::place::Place;
 use shs_format::proto::App;
-use shs_replay::convert::convert;
 use shs_replay::limits::Limits;
-use shs_replay::log::{EventLog, IN_PROGRESS};
+use shs_replay::log::EventLog;
 use std::cmp::Reverse;
-use std::collections::{BTreeMap, HashSet};
+use std::collections::BTreeMap;
 use std::ffi::OsString;
-use std::fmt;
-use std::io::ErrorKind;
 use std::path::{Component, Path, PathBuf};
-use std::sync::atomic::{AtomicUsize, Ordering};
 use std::sync::{Arc, Mutex, PoisonError};
-use std::time::{Duration, Instant};
 
-/// How many files are opened at once. On S3 and HDFS this is mostly waiting.
-const AT_ONCE: usize = 32;
-/// How many logs are converted for a refresh, when the storage was away before. The files of our
-/// Spark plugin wait meanwhile.
-const LOGS_AGAIN: usize = 8;
-/// When conversions have waited this long for storage that gave no answer, the others wait for the
-/// next look. Some of its servers can hang while others answer.
-const MOST_WAITED: Duration = Duration::from_secs(60);
-/// For the files of logs only. What our Spark plugin wrote is the only copy.
-const ADVICE: &str = ". Delete this file and restart the server to convert the event log again";
-
-#[derive(Default, Clone)]
-struct Application {
+#[derive(Default)]
+pub(crate) struct Application {
     name: String,
     /// The newest is first.
     attempts: Vec<Attempt>,
 }
 
 #[derive(Clone)]
-struct Attempt {
-    app: Arc<OpenApp>,
-    /// `None` when our Spark plugin wrote the history file.
-    log: Option<EventLog>,
-}
-
-/// The folder in which our Spark plugin writes, with a folder for each application attempt.
-#[derive(Clone)]
-struct Written {
-    dir: Place,
-    /// By the name of the folder.
-    found: BTreeMap<OsString, Found>,
-}
-
-#[derive(Clone, Default)]
-struct Found {
-    /// When the folder last changed.
-    modified: i64,
-    /// The one that `app` was opened from.
-    file: Option<Entry>,
-    /// The last one that could be read.
-    app: Option<Arc<OpenApp>>,
-    /// Why it could not be read the last time.
-    problem: Option<String>,
+pub struct Attempt {
+    /// For the list of applications.
+    pub info: Arc<App>,
+    /// `None` until the event log is converted.
+    pub app: Option<Arc<OpenApp>>,
+    /// `None` when our Spark plugin wrote the history file and Spark no log, or the log is gone.
+    pub log: Option<Arc<EventLog>>,
+    /// The name of the event log that the history file is made from. `None` for one of our plugin.
+    pub name: Option<OsString>,
+    /// Whether the log changed since then.
+    pub stale: bool,
 }
 
-/// The event logs, and where their history files go.
-struct Source {
-    logs: Place,
-    store: Place,
-    limits: Limits,
-    /// The names of the logs when the server started.
-    there: HashSet<OsString>,
-}
-
-impl Source {
-    /// Fails when the storage is away, and not only some of the files.
-    fn check(&self) -> Result<()> {
-        self.logs.entry()?;
-        self.store.entry()?;
-        Ok(())
-    }
-}
-
-/// A log for which the storage didn't answer.
-#[derive(Clone)]
-struct Later {
-    name: OsString,
-    /// Whether the last look tried it. If so, it may be one that can never be read.
-    tried: bool,
-    /// Whether it was named to the user.
-    told: bool,
-}
-
-/// What keeps us from the files, and whether the storage didn't answer.
-#[derive(Clone, PartialEq)]
-struct Problem {
-    text: String,
-    away: bool,
-}
-
-#[derive(Clone)]
+#[derive(Default)]
 pub struct Library {
     /// By application ID.
-    apps: BTreeMap<String, Application>,
-    /// The part of `apps` that comes from event logs.
-    converted: BTreeMap<String, Application>,
-    written: Option<Written>,
-    source: Arc<Source>,
-    /// Those that were not tried are first.
-    later: Vec<Later>,
-    /// The one of the last look.
-    problem: Option<Problem>,
-    settings: Arc<Settings>,
+    pub(crate) apps: BTreeMap<String, Application>,
+    /// Why event logs can't be converted, by the ID of their application.
+    pub problems: BTreeMap<String, String>,
+    /// Why the storage doesn't answer, while it is away.
+    pub away: Option<String>,
     /// The folder of the event logs.
     pub log_dir: String,
-    /// When the folder was last looked through.
-    pub scanned: i64,
+    /// When the folder was last looked through. `None` before the first time.
+    pub scanned: Option<i64>,
+    pub(crate) queue: Arc<Queue>,
 }
 
 impl Library {
-    /// Converts the logs that are new or changed since the last time, then opens all of them.
-    /// A log that can't be read is skipped, and `report` is told why. When that is only because the
-    /// storage doesn't answer, `refresh` tries it again.
+    /// Converts all logs that are new or changed since the last time, and `report` is told which can't
+    /// be read. For tests, as `Keeper` can also do this while the server answers.
     pub fn open(
         logs: impl Into<Place>,
         store: impl Into<Place>,
         limits: &Limits,
         mut report: impl FnMut(&str),
-    ) -> Result<Self> {
-        let (logs, store) = (logs.into(), store.into());
-        let scanned = crate::now();
-        let mut there: HashSet<OsString> = HashSet::new();
-        for entry in logs.list()? {
-            let name = entry.name.to_string_lossy();
-            // Spark skips hidden files too.
-            if !name.starts_with(['.', '_']) && (!entry.folder || name.starts_with("eventlog_v2_"))
-            {
-                there.insert(entry.name);
-            }
+    ) -> Result<Arc<Self>> {
+        let told: Arc<Mutex<Vec<String>>> = Arc::default();
+        let tell = told.clone();
+        let settings = Settings::default();
+        let keeper = Keeper::new(logs.into(), store.into(), None, limits, settings, move |text| {
+            tell.lock().unwrap_or_else(PoisonError::into_inner).push(text.to_owned());
+        })?;
+        keeper.look()?;
+        keeper.convert_all();
+        for text in std::mem::take(&mut *told.lock().unwrap_or_else(PoisonError::into_inner)) {
+            report(&text);
         }
-        let log_dir = match logs.local() {
-            Some(path) => std::fs::canonicalize(path)?.display().to_string(),
-            None => logs.to_string(),
-        };
-        let new = |name: &OsString| Later { name: name.clone(), tried: false, told: false };
-        let names = there.iter().map(new).collect();
-        let mut library = Self {
-            apps: BTreeMap::new(),
-            converted: BTreeMap::new(),
-            written: None,
-            source: Arc::new(Source { logs, store, limits: limits.clone(), there }),
-            later: Vec::new(),
-            problem: None,
-            settings: Arc::default(),
-            log_dir,
-            scanned,
-        };
-        let problem = library.load(names, &mut report)?.err();
-        library.tell(problem, &mut report);
-        library.apps = library.converted.clone();
-        Ok(library)
+        Ok(keeper.library())
     }
 
-    /// Adds these logs to `converted`. The inner error is why the storage seems to be away, and the
-    /// outer one why nothing was done.
-    fn load(&mut self, names: Vec<Later>, report: &mut impl FnMut(&str)) -> Result<Result<()>> {
-        let source = self.source.clone();
-        let Source { logs, store, limits, there } = &*source;
-        let stored = store.entry()?.map(|_| store.list()).transpose()?.unwrap_or_default();
-        let stored: HashSet<_> = stored.into_iter().map(|entry| entry.name).collect();
-        let mut failed = Vec::new();
-        let mut skip = |log: Later, error: Error, report: &mut dyn FnMut(&str)| {
-            if is_away(&error) {
-                failed.push((log, error));
-            } else {
-                report(&format!("skipped {}: {error:#}", log.name.to_string_lossy()));
-            }
-        };
-        let mut found = Vec::new();
-        let misses = Misses::new(AT_ONCE);
-        let logs = at_once(names, |old| misses.count(|| EventLog::find(logs.join(&old.name))));
-        for (old, log) in logs {
-            match log {
-                Ok(log) => found.push((old, log)),
-                Err(error) => skip(old, error, report),
-            }
-        }
-        // Spark starts with the newest log. When two have the same attempt, the last one stays, and
-        // the last one also gives the application its name. Those that failed before must not keep us
-        // from the others.
-        found.sort_by(|(a, a_log), (b, b_log)| {
-            let modified = b_log.modified.cmp(&a_log.modified);
-            a.tried.cmp(&b.tried).then(modified).then_with(|| a.name.cmp(&b.name))
-        });
-        let misses = Misses::new(AT_ONCE);
-        let found = at_once(found, |(old, log)| match stored.contains(&old.name) {
-            true => misses.count(|| open_stored(log, &store.join(&old.name))),
-            false => Ok(None),
-        });
-        let (mut away, mut waited) = (None, Duration::ZERO);
-        for ((old, log), app) in found {
-            let opened = app.and_then(|app| match app {
-                Some(app) => Ok((app, None)),
-                None if away.is_some() || waited > MOST_WAITED => Err(not_tried()),
-                None => {
-                    let start = Instant::now();
-                    let converted = convert_one(&log, &store.join(&old.name), limits);
-                    if converted.as_ref().is_err_and(is_away) {
-                        waited += start.elapsed();
-                        away = source.check().err();
-                    }
-                    converted
-                }
-            });
-            match opened {
-                Ok((mut app, stopped)) => {
-                    app.settings = self.settings.clone();
-                    let mut old = old.name;
-                    old.push(IN_PROGRESS);
-                    if stored.contains(&old) && !there.contains(&old) {
-                        remove_old(&store.join(&old), &app);
-                    }
-                    if let Some(stopped) = stopped {
-                        report(&format!("the rest was not read: {stopped}"));
-                    }
-                    add(&mut self.converted, Attempt { app: Arc::new(app), log: Some(log) });
-                }
-                Err(error) => skip(old, error, report),
-            }
-        }
-        if away.is_none() && !failed.is_empty() {
-            away = source.check().err();
-        }
-        let others_work = away.is_none() && !self.converted.is_empty();
-        for (mut log, error) in failed {
-            log.tried = !error.is::<NotTried>();
-            if !log.tried || !others_work {
-                away.get_or_insert(error);
-            } else if !log.told {
-                let name = log.name.to_string_lossy();
-                report(&format!("{name} can't be read, and is tried again: {error:#}"));
-                log.told = true;
-            }
-            self.later.push(log);
-        }
-        self.later.sort_by_key(|log| log.tried);
-        Ok(away.map_or(Ok(()), Err))
-    }
-
-    /// Reports a problem, but not again when it is still there. While the storage is away, each try
-    /// can fail in another way.
-    fn tell(&mut self, error: Option<Error>, report: &mut impl FnMut(&str)) {
-        let problem = error.map(|error| {
-            let away = is_away(&error);
-            let again = if away { ". This is tried again until the storage answers" } else { "" };
-            Problem { text: format!("{error:#}{again}"), away }
-        });
-        if let Some(new) = &problem
-            && !self.problem.as_ref().is_some_and(|old| old == new || (old.away && new.away))
-        {
-            report(&new.text);
-        }
-        self.problem = problem;
-    }
-
-    /// Without this, the settings are Spark's defaults.
-    pub fn with_settings(mut self, settings: Settings) -> Self {
-        self.settings = Arc::new(settings);
-        self.apps.clear(); // so that `converted` has the only references
-        for attempt in self.converted.values_mut().flat_map(|app| &mut app.attempts) {
-            if let Some(app) = Arc::get_mut(&mut attempt.app) {
-                app.settings = self.settings.clone();
-            }
-        }
-        self.apps = self.converted.clone();
-        self
-    }
-
-    /// Also shows what our Spark plugin writes in `dir`, from the next `refresh` on.
-    pub fn with_written(mut self, dir: impl Into<Place>) -> Self {
-        self.written = Some(Written { dir: dir.into(), found: BTreeMap::new() });
-        self
+    /// Adds an attempt, or puts it in place of the one with the same ID.
+    pub(crate) fn add(&mut self, attempt: Attempt) {
+        let info = &attempt.info;
+        let entry = self.apps.entry(info.id.clone()).or_default();
+        entry.name = info.name.clone();
+        entry.attempts.retain(|other| other.info.attempt_id != info.attempt_id);
+        entry.attempts.push(attempt);
+        entry.attempts.sort_by_key(|attempt| Reverse(attempt.info.start_time));
     }
 
-    /// Whether `refresh` can find something new.
-    pub fn can_change(&self) -> bool {
-        self.written.is_some() || !self.later.is_empty()
+    /// How many event logs wait for their conversion or are converted now.
+    pub fn in_work(&self) -> usize {
+        self.queue.len()
     }
 
-    /// Looks for new and changed files of our Spark plugin, and for logs that the storage didn't give
-    /// before. What can't be read stays as it was, and `report` is told why, but not again when the
-    /// next try fails in the same way.
-    pub fn refresh(&mut self, mut report: impl FnMut(&str)) -> Result<()> {
-        let mut problem = None;
-        if !self.later.is_empty() {
-            let logs: Vec<_> = self.later.drain(..self.later.len().min(LOGS_AGAIN)).collect();
-            let loaded = self.load(logs.clone(), &mut report);
-            if loaded.is_err() {
-                self.later.splice(..0, logs);
-            }
-            problem = loaded.and_then(|loaded| loaded).err();
-        }
-        let written = self.look_at_written(&mut report);
-        self.show();
-        self.tell(problem.or(written.err()), &mut report);
-        Ok(())
-    }
-
-    /// The error is why some files or all could not be read, and what could be is there.
-    fn look_at_written(&mut self, report: &mut impl FnMut(&str)) -> Result<()> {
-        let Some(written) = &mut self.written else { return Ok(()) };
-        let scanned = crate::now();
-        let folders = written.dir.folders(&|folder| {
-            let old = written.found.get(&folder.name);
-            old.is_some_and(|old| old.file.is_some() && old.modified == folder.modified)
-        });
-        // S3 has no folders, so there it looks like an empty one.
-        let not_there = match &folders {
-            Ok(folders) if folders.is_empty() && written.found.is_empty() => {
-                written.dir.entry()?.is_none()
-            }
-            Ok(_) => false,
-            Err(error) => is_not_found(error),
-        };
-        if not_there {
-            let dir = &written.dir;
-            // The plugin doesn't make the folder where it could be on the wrong disk.
-            ensure!(dir.to_string().starts_with("s3a://"), "{dir} is not there. Create it");
-            bail!("{dir} is not there yet. The first job with the plugin makes it");
-        }
-        let folders = folders?;
-        self.scanned = scanned;
-        let mut left = std::mem::take(&mut written.found);
-        let mut looks = Vec::new();
-        for (folder, files) in folders {
-            let old = left.remove(&folder.name).unwrap_or_default();
-            let file = files.map(|files| match files {
-                Some(files) => history_file(files),
-                None => old.file.clone(),
-            });
-            looks.push((folder.name, folder.modified, file, old));
-        }
-        // They are gone, or were missed as below.
-        looks.extend(left.into_iter().map(|(name, old)| (name, 0, Ok(None), old)));
-
-        let (mut found, mut changed) = (BTreeMap::new(), Vec::new());
-        for (name, modified, file, old) in looks {
-            match &file {
-                // Another folder, or an application that has not started yet.
-                Ok(None) if old.app.is_none() => {}
-                // After an error it is tried again, as the storage can have been away.
-                Ok(Some(_)) if old.problem.is_none() && file.as_ref().ok() == Some(&old.file) => {
-                    found.insert(name, Found { modified, ..old });
-                }
-                _ => changed.push((name, modified, file, old)),
-            }
-        }
-        let (mut away, misses) = (None, Misses::new(AT_ONCE));
-        let opened = at_once(changed, |(name, _, file, _)| {
-            let open = || {
-                let dir = written.dir.join(name);
-                let file = match file {
-                    Ok(Some(file)) => Some(file.clone()),
-                    Ok(None) => look_again(&dir)?,
-                    Err(error) => bail!("{error:#}"),
-                };
-                let app = file.is_some().then(|| OpenApp::open(&dir)).transpose()?;
-                Ok(file.zip(app))
-            };
-            misses.count(|| caught(open))
-        });
-        for ((name, modified, _, old), opened) in opened {
-            let new = match opened {
-                Ok(None) => continue,
-                Ok(Some((file, mut app))) => {
-                    app.settings = self.settings.clone();
-                    if app.info.completed && app.info.dropped_events > 0 {
-                        let (id, dropped) = (&app.info.id, app.info.dropped_events);
-                        report(&format!("{id} lacks {dropped} events that Spark dropped"));
-                    }
-                    if !app.info.stopped.is_empty() {
-                        let (id, reason) = (&app.info.id, &app.info.stopped);
-                        report(&format!("{id} lacks its last events: {reason}"));
-                    }
-                    let app = Some(Arc::new(app));
-                    Found { modified, file: Some(file), app, problem: None }
-                }
-                Err(error) if is_away(&error) => {
-                    away.get_or_insert(error);
-                    // So that it is tried again.
-                    Found { problem: Some("no answer".into()), ..old }
-                }
-                Err(error) => {
-                    let problem = Some(format!("skipped {}: {error:#}", name.to_string_lossy()));
-                    if let Some(problem) = problem.as_ref().filter(|_| problem != old.problem) {
-                        report(problem);
-                    }
-                    Found { problem, ..old }
-                }
-            };
-            found.insert(name, new);
-        }
-        written.found = found;
-        away.map_or(Ok(()), Err)
-    }
-
-    /// Puts the applications of the logs and of our Spark plugin together.
-    fn show(&mut self) {
-        self.apps = self.converted.clone();
-        let written = self.written.iter().flat_map(|written| written.found.values());
-        for app in written.filter_map(|found| found.app.as_ref()) {
-            let mut log = None;
-            if let Some(other) = self.apps.get(&app.info.id).and_then(|known| {
-                known.attempts.iter().find(|other| other.app.info.attempt_id == app.info.attempt_id)
-            }) {
-                let info = &app.info;
-                let lacks = !info.completed || info.dropped_events > 0 || !info.stopped.is_empty();
-                if other.app.info.completed && lacks {
-                    continue;
-                }
-                log = other.log.clone();
-            }
-            add(&mut self.apps, Attempt { app: app.clone(), log });
-        }
+    /// How far the conversion of an attempt's log is. `None` when it is done.
+    pub fn position(&self, attempt: &Attempt) -> Option<Position> {
+        self.queue.position(attempt.name.as_ref()?)
     }
 
     /// Spark finds an attempt only by its exact ID, and one without an ID only without one.
     pub fn attempt(&self, id: &str, attempt: Option<&str>) -> Option<&OpenApp> {
-        let mut attempts = self.apps.get(id)?.attempts.iter().map(|attempt| &*attempt.app);
-        attempts.find(|app| app.attempt() == attempt)
+        self.find(id, attempt)?.app.as_deref()
+    }
+
+    /// The same, also when it has no history file yet.
+    pub fn find(&self, id: &str, attempt: Option<&str>) -> Option<&Attempt> {
+        let mut attempts = self.apps.get(id)?.attempts.iter();
+        attempts.find(|one| one.info.attempt_id.as_deref() == attempt)
     }
 
     /// The ID of the newest attempt, and the name of the application.
     pub fn newest(&self, id: &str) -> Option<(Option<&str>, &str)> {
         let app = self.apps.get(id)?;
-        Some((app.attempts[0].app.attempt(), &app.name))
+        Some((app.attempts[0].info.attempt_id.as_deref(), &app.name))
     }
 
     /// Whether there is an application that has ended, or one that has not.
     pub fn has_any(&self, completed: bool) -> bool {
-        self.apps.values().any(|app| app.attempts[0].app.info.completed == completed)
+        self.apps.values().any(|app| app.attempts[0].info.completed == completed)
     }
 
     pub fn len(&self) -> usize {
@@ -463,18 +137,18 @@ impl Library {
             (day(query, "minEndDate", "2010-01-01")?, day(query, "maxEndDate", "3000-01-01")?);
         let limit: Option<i32> = query.number("limit")?;
         let mut apps: Vec<_> = self.apps.iter().collect();
-        apps.sort_by_key(|(id, app)| Reverse((app.attempts[0].app.info.end_time, *id)));
+        apps.sort_by_key(|(id, app)| Reverse((app.attempts[0].info.end_time, *id)));
         let shown = apps.into_iter().filter(|(_, app)| {
             let attempts = &app.attempts;
-            let running = !attempts[0].app.info.completed;
+            let running = !attempts[0].info.completed;
             let status = if running { "RUNNING" } else { "COMPLETED" };
             (statuses.is_empty() || statuses.contains(&status))
-                && attempts.iter().any(|Attempt { app, .. }| {
+                && attempts.iter().any(|Attempt { info, .. }| {
                     let end_fits = match running {
                         true => ended.1 > crate::now(),
-                        false => (ended.0..=ended.1).contains(&app.info.end_time),
+                        false => (ended.0..=ended.1).contains(&info.end_time),
                     };
-                    (started.0..=started.1).contains(&app.info.start_time) && end_fits
+                    (started.0..=started.1).contains(&info.start_time) && end_fits
                 })
         });
         let limit = limit.map_or(usize::MAX, |limit| limit.max(0) as usize);
@@ -487,24 +161,27 @@ impl Library {
     }
 
     pub fn one_attempt(&self, id: &str, attempt: &str) -> Reply {
-        let app = self.attempt(id, Some(attempt));
-        let app = app.ok_or_else(|| not_found(format!("unknown app {id}, attempt {attempt}")))?;
-        json(&self.attempt_view(&app.info))
+        let found = self.find(id, Some(attempt));
+        let found =
+            found.ok_or_else(|| not_found(format!("unknown app {id}, attempt {attempt}")))?;
+        json(&self.attempt_view(&found.info))
     }
 
     /// The event logs of one attempt, or of all when none is given.
     pub fn logs(&self, id: &str, attempt: Option<&str>) -> Reply {
         // Spark takes an application without a plain attempt when it has one with the ID 1.
-        let known = self.attempt(id, attempt).is_some()
-            || (attempt.is_none() && self.attempt(id, Some("1")).is_some());
+        let known = self.find(id, attempt).is_some()
+            || (attempt.is_none() && self.find(id, Some("1")).is_some());
         let app = self.apps.get(id).filter(|_| known);
         let app = app.ok_or_else(|| no_such_app(id, attempt.or(Some("1"))))?;
-        let wanted =
-            app.attempts.iter().filter(|one| attempt.is_none() || one.app.attempt() == attempt);
+        let wanted = app
+            .attempts
+            .iter()
+            .filter(|one| attempt.is_none() || one.info.attempt_id.as_deref() == attempt);
         let suffix = attempt.map(|attempt| format!("-{attempt}")).unwrap_or_default();
         let download = Download {
             file_name: format!("eventLogs-{id}{suffix}.zip"),
-            logs: wanted.filter_map(|attempt| attempt.log.clone()).collect(),
+            logs: wanted.filter_map(|attempt| attempt.log.as_deref().cloned()).collect(),
         };
         if download.logs.is_empty() || download.check().is_err() {
             return Err(not_found(format!("Event logs are not available for app: {id}.")));
@@ -519,13 +196,9 @@ impl Library {
 
     fn view<'a>(&'a self, app: &'a Application) -> AppView<'a> {
         AppView {
-            id: &app.attempts[0].app.info.id,
+            id: &app.attempts[0].info.id,
             name: &app.name,
-            attempts: app
-                .attempts
-                .iter()
-                .map(|attempt| self.attempt_view(&attempt.app.info))
-                .collect(),
+            attempts: app.attempts.iter().map(|attempt| self.attempt_view(&attempt.info)).collect(),
         }
     }
 
@@ -579,140 +252,6 @@ fn real(path: &Path) -> Result<PathBuf> {
     Ok(real)
 }
 
-/// Adds an attempt, or puts it in place of the one with the same ID.
-fn add(apps: &mut BTreeMap<String, Application>, attempt: Attempt) {
-    let info = &attempt.app.info;
-    let entry = apps.entry(info.id.clone()).or_default();
-    entry.name = info.name.clone();
-    entry.attempts.retain(|other| other.app.info.attempt_id != info.attempt_id);
-    entry.attempts.push(attempt);
-    entry.attempts.sort_by_key(|attempt| Reverse(attempt.app.info.start_time));
-}
-
-/// The file that tells when the history of an application changed.
-fn history_file(files: Vec<Entry>) -> Option<Entry> {
-    let find = |name| files.iter().find(|file: &&Entry| file.name == name);
-    find(FILE_NAME).or_else(|| find(INDEX_NAME)).cloned()
-}
-
-/// For an application that was there the last time. One that ended during the look can have been
-/// missed: what it had before was gone, and `app.shs` was not there yet.
-fn look_again(dir: &Place) -> Result<Option<Entry>> {
-    for name in [FILE_NAME, INDEX_NAME, FILE_NAME] {
-        if let Some(file) = dir.join(name).entry()? {
-            return Ok(Some(file));
-        }
-    }
-    Ok(None)
-}
-
-/// Does the same with each item, for many of them at once, and gives them back in their order.
-fn at_once<T: Send, R: Send>(items: Vec<T>, work: impl Fn(&T) -> R + Sync) -> Vec<(T, R)> {
-    let workers = items.len().min(AT_ONCE);
-    let (left, done) = (Mutex::new(items.into_iter().enumerate()), Mutex::new(Vec::new()));
-    std::thread::scope(|scope| {
-        for _ in 0..workers {
-            scope.spawn(|| {
-                loop {
-                    let next = left.lock().unwrap_or_else(PoisonError::into_inner).next();
-                    let Some((at, item)) = next else { return };
-                    let result = work(&item);
-                    let mut done = done.lock().unwrap_or_else(PoisonError::into_inner);
-                    done.push((at, (item, result)));
-                }
-            });
-        }
-    });
-    let mut done = done.into_inner().unwrap_or_else(PoisonError::into_inner);
-    done.sort_unstable_by_key(|(at, _)| *at);
-    done.into_iter().map(|(_, both)| both).collect()
-}
-
-/// What is in the error for a file that was left out, as the storage gave no answer for others.
-#[derive(Debug)]
-struct NotTried;
-
-impl fmt::Display for NotTried {
-    fn fmt(&self, out: &mut fmt::Formatter) -> fmt::Result {
-        write!(out, "the storage gave no answer for several files, so others wait")
-    }
-}
-
-fn not_tried() -> Error {
-    Error::from(std::io::Error::from(ErrorKind::TimedOut)).context(NotTried)
-}
-
-/// Counts tries in a row to which the storage gave no answer. Each can take half a minute, so after
-/// `most` of them the others fail at once.
-struct Misses {
-    most: usize,
-    missed: AtomicUsize,
-}
-
-impl Misses {
-    fn new(most: usize) -> Self {
-        Self { most, missed: AtomicUsize::new(0) }
-    }
-
-    fn count<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
-        if self.missed.load(Ordering::Relaxed) >= self.most {
-            return Err(not_tried());
-        }
-        let result = work();
-        if result.as_ref().is_err_and(is_away) {
-            self.missed.fetch_add(1, Ordering::Relaxed);
-        } else {
-            self.missed.store(0, Ordering::Relaxed);
-        }
-        result
-    }
-}
-
-/// `None` when the log has to be converted again.
-fn open_stored(log: &EventLog, dir: &Place) -> Result<Option<OpenApp>> {
-    let app = match open_converted(dir) {
-        Err(error) if is_away(&error) => return Err(error),
-        Err(_) => return Ok(None),
-        Ok(app) => app,
-    };
-    let same = (app.info.log_modified, app.info.log_completed) == (log.modified, log.completed);
-    // Older files don't have the size.
-    let same = same && [0, log.size as i64].contains(&app.info.log_size);
-    Ok(same.then_some(app))
-}
-
-fn open_converted(dir: &Place) -> Result<OpenApp> {
-    let mut app = caught(|| OpenApp::open(dir))?;
-    app.reader.advice = ADVICE;
-    Ok(app)
-}
-
-/// Also returns why the conversion stopped early, if it did.
-fn convert_one(log: &EventLog, dir: &Place, limits: &Limits) -> Result<(OpenApp, Option<String>)> {
-    let stats = match dir.local() {
-        Some(dir) => convert(log, dir, limits)?,
-        None => {
-            let temp = tempfile::tempdir()?;
-            let stats = convert(log, temp.path(), limits)?;
-            dir.join(FILE_NAME).put(&temp.path().join(FILE_NAME))?;
-            stats
-        }
-    };
-    Ok((open_converted(dir)?, stats.stopped))
-}
-
-/// Spark takes the end off a log's name when the application ends. Removes the history file that
-/// was made before that, if there is one. A file that is not of the same application attempt is not
-/// ours, so it stays, and so does a folder with other files.
-fn remove_old(dir: &Place, app: &OpenApp) {
-    if let Ok(old) = OpenApp::open(dir)
-        && (&old.info.id, old.attempt()) == (&app.info.id, app.attempt())
-        && dir.join(FILE_NAME).remove().is_ok()
-    {
-        let _ = dir.remove();
-    }
-}
-
 fn day(query: &Query, name: &str, default: &str) -> Result<i64, Failure> {
     let text = query.given(name).unwrap_or(default);
     dates::parse(text).ok_or_else(|| bad_request(format!("Couldn't parse date: {text}")))
````

`crates/api/src/many.rs` (new):

````rust
//! The same work for many files at once. On S3 and HDFS it is mostly waiting.
use anyhow::{Error, Result};
use shs_format::place::is_away;
use std::io::ErrorKind;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};

const AT_ONCE: usize = 32;

/// Does the same with each item, for many of them at once, and gives them back in their order.
pub fn at_once<T: Send, R: Send>(items: Vec<T>, work: impl Fn(&T) -> R + Sync) -> Vec<(T, R)> {
    let workers = items.len().min(AT_ONCE);
    let (left, done) = (Mutex::new(items.into_iter().enumerate()), Mutex::new(Vec::new()));
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let next = left.lock().unwrap_or_else(PoisonError::into_inner).next();
                    let Some((at, item)) = next else { return };
                    let result = work(&item);
                    let mut done = done.lock().unwrap_or_else(PoisonError::into_inner);
                    done.push((at, (item, result)));
                }
            });
        }
    });
    let mut done = done.into_inner().unwrap_or_else(PoisonError::into_inner);
    done.sort_unstable_by_key(|(at, _)| *at);
    done.into_iter().map(|(_, both)| both).collect()
}

/// Counts tries in a row to which the storage gave no answer. Each can take half a minute, so after
/// some of them the others fail at once.
#[derive(Default)]
pub struct Misses(AtomicUsize);

impl Misses {
    pub fn count<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        if self.0.load(Ordering::Relaxed) >= AT_ONCE {
            let error = Error::from(std::io::Error::from(ErrorKind::TimedOut));
            let why = "the storage gave no answer for several files, so others wait";
            return Err(error.context(why));
        }
        let result = work();
        if result.as_ref().is_err_and(is_away) {
            self.0.fetch_add(1, Ordering::Relaxed);
        } else {
            self.0.store(0, Ordering::Relaxed);
        }
        result
    }
}
````

`crates/api/src/written.rs` (new):

````rust
//! The folder in which our Spark plugin writes.
use crate::app::OpenApp;
use crate::caught;
use crate::many::{Misses, at_once};
use crate::settings::Settings;
use anyhow::{Result, bail, ensure};
use shs_format::container::{FILE_NAME, INDEX_NAME};
use shs_format::place::{Entry, Place, is_away, is_not_found};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::sync::Arc;

/// It has a folder for each application attempt.
pub struct Written {
    dir: Place,
    /// By the name of the folder.
    found: BTreeMap<OsString, Found>,
}

#[derive(Default)]
struct Found {
    /// When the folder last changed.
    modified: i64,
    /// The one that `app` was opened from.
    file: Option<Entry>,
    /// The last one that could be read.
    app: Option<Arc<OpenApp>>,
    /// Why it could not be read the last time.
    problem: Option<String>,
}

impl Written {
    pub fn new(dir: Place) -> Self {
        Self { dir, found: BTreeMap::new() }
    }

    pub fn apps(&self) -> impl Iterator<Item = &Arc<OpenApp>> {
        self.found.values().filter_map(|found| found.app.as_ref())
    }

    /// Looks for new and changed files. What can't be read stays as it was, and `report` is told why,
    /// but not again when the next try fails in the same way.
    /// The error is why some files or all could not be read, and what could be is there.
    pub fn look(&mut self, settings: &Arc<Settings>, report: &dyn Fn(&str)) -> Result<()> {
        let written = self;
        let folders = written.dir.folders(&|folder| {
            let old = written.found.get(&folder.name);
            old.is_some_and(|old| old.file.is_some() && old.modified == folder.modified)
        });
        // S3 has no folders, so there it looks like an empty one.
        let not_there = match &folders {
            Ok(folders) if folders.is_empty() && written.found.is_empty() => {
                written.dir.entry()?.is_none()
            }
            Ok(_) => false,
            Err(error) => is_not_found(error),
        };
        if not_there {
            let dir = &written.dir;
            // The plugin doesn't make the folder where it could be on the wrong disk.
            ensure!(dir.to_string().starts_with("s3a://"), "{dir} is not there. Create it");
            bail!("{dir} is not there yet. The first job with the plugin makes it");
        }
        let folders = folders?;
        let mut left = std::mem::take(&mut written.found);
        let mut looks = Vec::new();
        for (folder, files) in folders {
            let old = left.remove(&folder.name).unwrap_or_default();
            let file = files.map(|files| match files {
                Some(files) => history_file(files),
                None => old.file.clone(),
            });
            looks.push((folder.name, folder.modified, file, old));
        }
        // They are gone, or were missed as below.
        looks.extend(left.into_iter().map(|(name, old)| (name, 0, Ok(None), old)));

        let (mut found, mut changed) = (BTreeMap::new(), Vec::new());
        for (name, modified, file, old) in looks {
            match &file {
                // Another folder, or an application that has not started yet.
                Ok(None) if old.app.is_none() => {}
                // After an error it is tried again, as the storage can have been away.
                Ok(Some(_)) if old.problem.is_none() && file.as_ref().ok() == Some(&old.file) => {
                    found.insert(name, Found { modified, ..old });
                }
                _ => changed.push((name, modified, file, old)),
            }
        }
        let (mut away, misses) = (None, Misses::default());
        let opened = at_once(changed, |(name, _, file, _)| {
            let open = || {
                let dir = written.dir.join(name);
                let file = match file {
                    Ok(Some(file)) => Some(file.clone()),
                    Ok(None) => look_again(&dir)?,
                    Err(error) => bail!("{error:#}"),
                };
                let app = file.is_some().then(|| OpenApp::open(&dir)).transpose()?;
                Ok(file.zip(app))
            };
            misses.count(|| caught(open))
        });
        for ((name, modified, _, old), opened) in opened {
            let new = match opened {
                Ok(None) => continue,
                Ok(Some((file, mut app))) => {
                    app.settings = settings.clone();
                    if app.info.completed && app.info.dropped_events > 0 {
                        let (id, dropped) = (&app.info.id, app.info.dropped_events);
                        report(&format!("{id} lacks {dropped} events that Spark dropped"));
                    }
                    if !app.info.stopped.is_empty() {
                        let (id, reason) = (&app.info.id, &app.info.stopped);
                        report(&format!("{id} lacks its last events: {reason}"));
                    }
                    let app = Some(Arc::new(app));
                    Found { modified, file: Some(file), app, problem: None }
                }
                Err(error) if is_away(&error) => {
                    away.get_or_insert(error);
                    // So that it is tried again.
                    Found { problem: Some("no answer".into()), ..old }
                }
                Err(error) => {
                    let problem = Some(format!("skipped {}: {error:#}", name.to_string_lossy()));
                    if let Some(problem) = problem.as_ref().filter(|_| problem != old.problem) {
                        report(problem);
                    }
                    Found { problem, ..old }
                }
            };
            found.insert(name, new);
        }
        written.found = found;
        away.map_or(Ok(()), Err)
    }
}

/// The file that tells when the history of an application changed.
fn history_file(files: Vec<Entry>) -> Option<Entry> {
    let find = |name| files.iter().find(|file: &&Entry| file.name == name);
    find(FILE_NAME).or_else(|| find(INDEX_NAME)).cloned()
}

/// For an application that was there the last time. One that ended during the look can have been
/// missed: what it had before was gone, and `app.shs` was not there yet.
fn look_again(dir: &Place) -> Result<Option<Entry>> {
    for name in [FILE_NAME, INDEX_NAME, FILE_NAME] {
        if let Some(file) = dir.join(name).entry()? {
            return Ok(Some(file));
        }
    }
    Ok(None)
}
````

`crates/cli/src/main.rs`:

````diff
--- a/crates/cli/src/main.rs
+++ b/crates/cli/src/main.rs
@@ -1,10 +1,11 @@
-use anyhow::{Context, Result, bail, ensure};
-use shs_api::library::{Library, keep_apart};
+use anyhow::{Context, Error, Result, bail, ensure};
+use shs_api::keeper::Keeper;
+use shs_api::library::keep_apart;
 use shs_api::settings::Settings as ApiSettings;
 use shs_api::{caught, report};
 use shs_format::columns::{METRICS, TASK_ID, metric};
 use shs_format::container::{BlockKind, FILE_NAME, Reader};
-use shs_format::place::Place;
+use shs_format::place::{Place, is_not_found};
 use shs_format::proto::{App, Stages};
 use shs_format::tasks::TaskBlock;
 use shs_replay::convert::convert;
@@ -12,17 +13,21 @@ use shs_replay::limits::Limits;
 use shs_replay::log::EventLog;
 use shs_replay::properties::Properties;
 use shs_storage::Storage;
-use shs_web::Site;
-use shs_web::server::{Current, serve};
+use shs_web::server::{Server, serve};
 use shs_web::settings::Settings as WebSettings;
 use shs_web::text::Clock;
 use std::collections::HashMap;
 use std::io::Write;
 use std::path::Path;
+use std::sync::Arc;
 use std::time::{Duration, Instant};
+use tokio::signal::unix::{SignalKind, signal};
+use tokio::sync::oneshot::Sender;
 
-/// How often Spark's history server looks for new logs too.
-const REFRESH: Duration = Duration::from_secs(10);
+/// How often the server looks for new logs, as Spark's.
+const INTERVAL: Duration = Duration::from_secs(10);
+/// How often the server checks whether it has converted all logs, to say so.
+const READY: Duration = Duration::from_millis(100);
 
 const USAGE: &str = "usage:
   shs convert <event log> <output folder>
@@ -36,7 +41,7 @@ HADOOP_CONF_DIR.";
 fn main() -> Result<()> {
     let args: Vec<String> = std::env::args().skip(1).collect();
     let mut args: Vec<_> = args.iter().map(String::as_str).collect();
-    let (mut written, mut hadoop) = (None, HashMap::new());
+    let (mut written, mut hadoop, mut interval) = (None, HashMap::new(), INTERVAL);
     let (mut limits, mut settings) =
         (Limits::default(), (ApiSettings::default(), WebSettings::default()));
     if let ["--properties-file", file, ..] = args[..] {
@@ -46,6 +51,7 @@ fn main() -> Result<()> {
         settings = (ApiSettings::from_properties(&text)?, WebSettings::from_properties(&text)?);
         let all = Properties::parse(&text)?;
         written = all.text("spark.fasthistory.dir").map(str::to_owned);
+        interval = all.time("spark.history.fs.update.interval", INTERVAL)?;
         hadoop = all.under("spark.hadoop.");
         args.drain(..2);
     }
@@ -57,7 +63,7 @@ fn main() -> Result<()> {
         ["serve", logs, store, ref address @ ..] if address.len() < 2 => {
             let address = address.first().unwrap_or(&"127.0.0.1:18080");
             let (logs, store) = (storage.place(logs)?, storage.place(store)?);
-            run_serve(&logs, &store, address, &limits, settings, written)
+            run_serve(&logs, &store, address, &limits, settings, written, interval)
         }
         _ => bail!("{USAGE}"),
     }
@@ -113,30 +119,44 @@ fn run_serve(
     limits: &Limits,
     (api, mut web): (ApiSettings, WebSettings),
     written: Option<Place>,
+    interval: Duration,
 ) -> Result<()> {
     // Spark also takes this from the environment, where YARN puts it.
     web.proxy_base = web.proxy_base.or_else(|| std::env::var("APPLICATION_WEB_PROXY_BASE").ok());
     if let Some(dir) = &written {
         keep_apart(store, dir)?;
     }
-    let start = Instant::now();
-    let mut library = Library::open(logs, store, limits, report)?.with_settings(api);
-    if let Some(dir) = written {
-        library = library.with_written(&dir);
-        library.refresh(report)?;
-    }
-    let watched = library.can_change();
-    let seconds = start.elapsed().as_secs_f64();
-    say(&format!("{} applications ready in {seconds:.1} s", library.len()));
-    let site = Current::new(Site { library, settings: web, clock: Clock::system() });
-    if watched {
-        let site = site.clone();
-        std::thread::spawn(move || refresh(&site));
-    }
+    let keeper = Keeper::new(logs.clone(), store.clone(), written, limits, api, report)?;
+    let keeper = Arc::new(keeper);
+    let server = Server { keeper: keeper.clone(), settings: Arc::new(web), clock: Clock::system() };
     tokio::runtime::Runtime::new()?.block_on(async {
         let listener = tokio::net::TcpListener::bind(address).await?;
         say(&format!("listening on http://{}", listener.local_addr()?));
-        serve(listener, site).await
+        let (failed, failure) = tokio::sync::oneshot::channel();
+        // One is only for logs that someone waits for. On S3 and HDFS the others mostly wait.
+        let remote = logs.local().is_none() || store.local().is_none();
+        for asked in [true].into_iter().chain(vec![false; if remote { 4 } else { 2 }]) {
+            let keeper = keeper.clone();
+            std::thread::spawn(move || keeper.convert_forever(asked));
+        }
+        let looking = keeper.clone();
+        std::thread::spawn(move || look(&looking, interval, failed));
+        let mut stop = signal(SignalKind::terminate())?;
+        let done = tokio::select! {
+            done = serve(listener, server) => done,
+            Ok(error) = failure => Err(error),
+            _ = tokio::signal::ctrl_c() => Ok(()),
+            _ = stop.recv() => Ok(()),
+        };
+        keeper.stop();
+        // Without waiting for what is converted now. The next start does it again.
+        match done {
+            Ok(()) => std::process::exit(0),
+            Err(error) => {
+                report(&format!("Error: {error:#}"));
+                std::process::exit(1)
+            }
+        }
     })
 }
 
@@ -145,54 +165,40 @@ fn say(text: &str) {
     let _ = writeln!(std::io::stdout(), "{text}");
 }
 
-/// Shows what our Spark plugin writes, also while the applications run.
-fn refresh(site: &Current) {
+/// Looks for new logs and files of our Spark plugin until the process ends. Only when the first look
+/// finds no folder of event logs, this ends the server.
+fn look(keeper: &Keeper, interval: Duration, failed: Sender<Error>) {
+    let start = Instant::now();
+    let mut failed = Some(failed);
     let mut last = None;
+    let mut ready = false;
+    let mut next = start;
     loop {
-        std::thread::sleep(REFRESH);
-        let problem = look(site, |library| library.refresh(report)).err();
-        // A bug would show up each time, so this says it once.
-        if let Some(problem) = problem.as_ref().filter(|_| problem != last) {
-            report(problem);
+        if next <= Instant::now() {
+            let problem = caught(|| keeper.look()).err();
+            // A bug would show up each time, so this says it once.
+            let text = problem.as_ref().map(|problem| format!("{problem:#}"));
+            if let Some(problem) = problem {
+                if is_not_found(&problem)
+                    && let Some(failed) = failed.take()
+                {
+                    let _ = failed.send(problem);
+                    return;
+                }
+                if text != last {
+                    report(text.as_deref().unwrap_or_default());
+                }
+            }
+            last = text;
+            failed = None;
+            next = Instant::now() + interval.max(READY);
         }
-        last = problem;
-    }
-}
-
-/// When this fails, everyone still gets what there was before, and the next look can go well.
-fn look(site: &Current, refresh: impl FnOnce(&mut Library) -> Result<()>) -> Result<(), String> {
-    let work = || {
-        let mut next = Site::clone(&site.get());
-        refresh(&mut next.library)?;
-        site.set(next);
-        Ok(())
-    };
-    caught(work).map_err(|error| format!("{error:#}"))
-}
-
-#[cfg(test)]
-mod tests {
-    use super::*;
-
-    #[test]
-    fn a_look_that_panics_changes_nothing() {
-        let dir = tempfile::tempdir().unwrap();
-        let store = dir.path().join("store");
-        let library = Library::open(dir.path(), &store, &Limits::default(), report).unwrap();
-        let settings = WebSettings::default();
-        let site = Current::new(Site { library, settings, clock: Clock::system() });
-        let set = |library: &mut Library, to| {
-            library.scanned = to;
-            Ok(())
-        };
-        look(&site, |library| set(library, 1)).unwrap();
-        let error = look(&site, |library| {
-            set(library, 2)?;
-            panic!("odd {}", "file")
-        });
-        assert!(error.unwrap_err().ends_with("odd file"));
-        assert_eq!(site.get().library.scanned, 1);
-        look(&site, |library| set(library, 3)).unwrap();
-        assert_eq!(site.get().library.scanned, 3);
+        let library = keeper.library();
+        if !ready && library.scanned.is_some() && library.in_work() == 0 {
+            ready = true;
+            let seconds = start.elapsed().as_secs_f64();
+            say(&format!("{} applications ready in {seconds:.1} s", library.len()));
+        }
+        std::thread::sleep(if ready { interval.max(READY) } else { READY });
     }
 }
````

`crates/web/src/pages/home.rs`:

````diff
--- a/crates/web/src/pages/home.rs
+++ b/crates/web/src/pages/home.rs
@@ -19,7 +19,17 @@ pub fn show(request: &Request) -> Result<Markup> {
             ul.list-unstyled {
                 li { strong { "Event log directory:" } " " (text(&library.log_dir)) }
             }
-            p { "Last updated: " span #last-updated { (library.scanned) } }
+            @let count = library.in_work();
+            @if count > 0 {
+                p {
+                    "There are " (count) " event log(s) currently being processed which may \
+                     result in additional applications getting listed on this page. Refresh the \
+                     page to view updates. "
+                }
+            }
+            @if let Some(scanned) = library.scanned {
+                p { "Last updated: " span #last-updated { (scanned) } }
+            }
             p { "Client local time zone: " span #time-zone {} }
         }
         .container-fluid {
@@ -55,6 +65,12 @@ pub fn show(request: &Request) -> Result<Markup> {
 
 /// For an application that isn't there.
 pub fn not_found(request: &Request, id: &str) -> Markup {
-    let content = html! { .row { "Application " (text(id)) " not found." } };
+    let problem = request.site.library.problems.get(id);
+    let content = html! {
+        .row { "Application " (text(id)) " not found." }
+        @if let Some(problem) = problem {
+            .row { "Its event log can't be converted: " (text(problem)) }
+        }
+    };
     server_page(request, "Not Found", Needs::default(), content)
 }
````

`crates/web/src/request.rs`:

````diff
--- a/crates/web/src/request.rs
+++ b/crates/web/src/request.rs
@@ -4,6 +4,7 @@ use crate::text::{Clock, escape};
 use percent_encoding::percent_decode;
 use shs_api::library::Library;
 use shs_replay::scala_order::{mutable_map_order, string_map_order};
+use std::sync::Arc;
 
 /// Why a page can't be shown.
 #[derive(Debug)]
@@ -30,8 +31,8 @@ pub fn bad(message: impl Into<String>) -> Problem {
 /// The parts of the server that every page can use.
 #[derive(Clone)]
 pub struct Site {
-    pub library: Library,
-    pub settings: Settings,
+    pub library: Arc<Library>,
+    pub settings: Arc<Settings>,
     pub clock: Clock,
 }
 
````

`crates/web/src/server.rs`:

````diff
--- a/crates/web/src/server.rs
+++ b/crates/web/src/server.rs
@@ -1,5 +1,7 @@
 //! The HTTP side of the server.
 use crate::request::plain_path;
+use crate::settings::Settings;
+use crate::text::Clock;
 use crate::{Answer, Site, Visit, error_page};
 use anyhow::Result;
 use axum::Router;
@@ -11,10 +13,12 @@ use hyper::server::conn::http1;
 use hyper_util::rt::{TokioIo, TokioTimer};
 use hyper_util::service::TowerToHyperService;
 use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
+use shs_api::keeper::Keeper;
+use shs_api::library::Library;
 use shs_api::response::Response;
 use std::io::{ErrorKind, IoSlice};
 use std::pin::Pin;
-use std::sync::{Arc, PoisonError, RwLock};
+use std::sync::Arc;
 use std::task::{Context, Poll};
 use std::time::Duration;
 use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
@@ -44,30 +48,26 @@ const PATIENCE: Patience =
 /// The longest address. In Spark's web server it is the limit for all of a request's head.
 const MAX_ADDRESS: usize = 8192;
 
-/// The site that new requests get. Those that have started keep theirs.
+/// What a server needs to make a `Site` for each request.
 #[derive(Clone)]
-pub struct Current(Arc<RwLock<Arc<Site>>>);
-
-impl Current {
-    pub fn new(site: Site) -> Self {
-        Self(Arc::new(RwLock::new(Arc::new(site))))
-    }
-
-    pub fn get(&self) -> Arc<Site> {
-        self.0.read().unwrap_or_else(PoisonError::into_inner).clone()
-    }
+pub struct Server {
+    pub keeper: Arc<Keeper>,
+    pub settings: Arc<Settings>,
+    pub clock: Clock,
+}
 
-    pub fn set(&self, site: Site) {
-        *self.0.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(site);
+impl Server {
+    fn site(&self, library: Arc<Library>) -> Site {
+        Site { library, settings: self.settings.clone(), clock: self.clock.clone() }
     }
 }
 
 /// Serves until the process ends.
-pub async fn serve(listener: TcpListener, site: Current) -> Result<()> {
+pub async fn serve(listener: TcpListener, server: Server) -> Result<()> {
     let router = Router::new()
         .fallback(axum::routing::get(answer).fallback(other_method))
         .layer(CompressionLayer::new())
-        .with_state(site);
+        .with_state(server);
     serve_router(listener, router, PATIENCE).await
 }
 
@@ -149,8 +149,8 @@ impl AsyncWrite for Client {
     }
 }
 
-async fn answer(State(site): State<Current>, uri: Uri, headers: HeaderMap) -> HttpResponse {
-    let site = site.get();
+async fn answer(State(server): State<Server>, uri: Uri, headers: HeaderMap) -> HttpResponse {
+    let site = server.site(server.keeper.library());
     // Knox, a proxy for Hadoop clusters, sends its own path along.
     let root = headers.get("X-Forwarded-Context").and_then(|root| root.to_str().ok());
     let mut visit = Visit::new(root.unwrap_or_default());
````

- [ ] **Step 4: Run `cargo test --workspace`**

Expected: PASS, 276 tests, and one is ignored. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: convert event logs in the background, and find new ones while running"
```


### Task 4: Wait for a job, and show the progress

**Files:**
- Modify: `crates/web/src/lib.rs`
- Modify: `crates/web/src/pages.rs`
- Create: `crates/web/src/pages/waiting.rs`
- Modify: `crates/web/src/server.rs`
- Create: `crates/web/tests/live.rs`

**Interfaces:**
- Consumes: `Keeper::ready`, `Keeper::renew`, `Library::find` and `Library::position` of task 3
- Produces: `Site::needs(path)`; `pages::waiting::show(&Request, &Attempt)`, which has status 200 and loads itself again; the server waits for the job of an address, a page for up to a second and a REST request until the job is ready

- [ ] **Step 1: Write the tests**

`crates/web/tests/live.rs` (new):

````rust
//! What the server shows while event logs are converted.
mod common;

use common::{send, serve};
use std::fs;
use std::net::SocketAddr;
use std::thread;
use std::time::Duration;

const LOG: &str = r#"{"Event":"SparkListenerApplicationStart","App Name":"a <b>","App ID":"app","Timestamp":1,"User":"u"}
{"Event":"SparkListenerEnvironmentUpdate"}
{"Event":"SparkListenerApplicationEnd","Timestamp":9}
"#;

fn get(address: SocketAddr, path: &str) -> String {
    String::from_utf8(send(address, "GET", path, "")).unwrap()
}

#[test]
fn an_application_can_be_opened_before_its_log_is_converted() {
    let logs = tempfile::tempdir().unwrap();
    fs::write(logs.path().join("app"), LOG).unwrap();
    fs::write(logs.path().join("other"), LOG.replace("\"app\"", "\"other\"")).unwrap();
    let (address, keeper, _store) = serve(logs.path().to_str().unwrap(), "");

    // The list has both, and only the pages of an application need its history file.
    let home = get(address, "/");
    assert!(home.contains("There are 2 event log(s) currently being processed"), "{home}");
    let list = get(address, "/api/v1/applications?minDate=1960-01-01");
    assert!(list.contains("\"app\"") && list.contains("\"other\""), "{list}");
    assert!(get(address, "/history/other").contains("301 Moved"));
    let page = get(address, "/history/other/jobs/");
    assert!(page.contains("200 OK") && page.contains("The event log of other is converted once"));
    assert!(page.contains("setTimeout(() => location.reload(), 1000);"));
    assert!(page.contains("before this one: 0") && page.contains("a &lt;b&gt;"), "{page}");

    // A program gets the answer when it is there.
    let program = thread::spawn(move || get(address, "/api/v1/applications/app/environment"));
    thread::sleep(Duration::from_millis(300));
    assert!(!program.is_finished());
    keeper.convert_all();
    assert!(program.join().unwrap().contains("200 OK"));
    assert!(!get(address, "/history/other/jobs/").contains("converted once"));
    assert!(!get(address, "/").contains("currently being processed"));
}

#[test]
fn a_log_that_can_not_be_converted_says_why() {
    let logs = tempfile::tempdir().unwrap();
    let start = LOG.lines().next().unwrap();
    fs::write(logs.path().join("app"), format!("{start}\n{{\n")).unwrap();
    let (address, keeper, _store) = serve(logs.path().to_str().unwrap(), "");
    keeper.convert_all();
    let page = get(address, "/history/app/jobs/");
    assert!(page.contains("404 Not Found") && page.contains("Application app not found."));
    assert!(page.contains("can't be converted: ") && page.contains("line 2: EOF"), "{page}");
    assert!(get(address, "/api/v1/applications?minDate=1960-01-01").ends_with("\r\n\r\n[]"));
    // An application that nobody has heard of has no reason.
    assert!(!get(address, "/history/other/jobs/").contains("can't be converted"));
}

#[test]
fn a_history_file_can_be_deleted_while_the_server_runs() {
    let logs = tempfile::tempdir().unwrap();
    fs::write(logs.path().join("app"), LOG).unwrap();
    let (address, keeper, store) = serve(logs.path().to_str().unwrap(), "");
    keeper.convert_all();
    let environment = "/api/v1/applications/app/environment";
    assert!(get(address, environment).contains("200 OK"));

    // The log is converted again.
    let file = store.path().join("app/app.shs");
    fs::remove_file(&file).unwrap();
    let program = thread::spawn(move || get(address, environment));
    thread::sleep(Duration::from_millis(300));
    keeper.convert_all();
    assert!(program.join().unwrap().contains("200 OK"));

    // Without the log, the history file is all there is.
    fs::remove_file(logs.path().join("app")).unwrap();
    keeper.look().unwrap();
    assert!(get(address, environment).contains("200 OK"));
    fs::remove_file(&file).unwrap();
    assert!(get(address, environment).contains("404"));
    assert!(get(address, "/api/v1/applications?minDate=1960-01-01").ends_with("\r\n\r\n[]"));
}
````

- [ ] **Step 2: See them fail**

Run: `cargo test -p shs-web --test live`
Expected: FAIL, because a page of a job that isn't converted yet isn't the progress page

- [ ] **Step 3: Write the code**

`crates/web/src/lib.rs`:

````diff
--- a/crates/web/src/lib.rs
+++ b/crates/web/src/lib.rs
@@ -21,7 +21,7 @@ use include_dir::{Dir, include_dir};
 use maud::Markup;
 use pages::{
     clients, environment, executors, home, job, jobs, query, sql, stage, stages, statistics,
-    storage, streaming,
+    storage, streaming, waiting,
 };
 use percent_encoding::percent_decode_str;
 use request::{Problem, Request, Result};
@@ -77,6 +77,22 @@ impl Site {
         }
     }
 
+    /// The application attempt whose history file a request needs, by its ID.
+    pub fn needs(&self, path: &str) -> Option<(String, Option<String>)> {
+        if path.starts_with("/api/") {
+            return shs_api::needs(path);
+        }
+        let mut parts = path.split('/').skip(1);
+        let mut next = || Some(percent_decode_str(parts.next()?).decode_utf8_lossy().into_owned());
+        if next()? != "history" {
+            return None;
+        }
+        let (id, attempt) = (next()?, next());
+        let attempt = attempt.filter(|_| self.library.find(&id, None).is_none());
+        self.library.find(&id, attempt.as_deref())?;
+        Some((id, attempt))
+    }
+
     fn application(
         &self,
         request: &Request,
@@ -88,8 +104,8 @@ impl Site {
         let not_found = || page(404, Ok(home::not_found(request, id)));
         let Some((newest, name)) = self.library.newest(id) else { return not_found() };
         // An application without attempts comes first, and then the first part is an attempt.
-        let (app, rest) = match (self.library.attempt(id, None), rest) {
-            (Some(app), rest) => (app, rest),
+        let (attempt, rest) = match (self.library.find(id, None), rest) {
+            (Some(attempt), rest) => (attempt, rest),
             (None, [] | [""]) => {
                 let newest = app_path("", newest).split_off("/history/".len());
                 let path = format!("{}{newest}", path.trim_end_matches('/'));
@@ -98,8 +114,8 @@ impl Site {
                     permanent: false,
                 };
             }
-            (None, [attempt, rest @ ..]) => match self.library.attempt(id, Some(attempt)) {
-                Some(app) => (app, rest),
+            (None, [attempt, rest @ ..]) => match self.library.find(id, Some(attempt)) {
+                Some(attempt) => (attempt, rest),
                 None => return not_found(),
             },
         };
@@ -108,6 +124,7 @@ impl Site {
             [] => return with_slash(),
             [tab, page_name @ ..] => (*tab, page_name),
         };
+        let Some(app) = &attempt.app else { return page(200, Ok(waiting::show(request, attempt))) };
         let sections = match app.sections() {
             Ok(sections) => sections,
             Err(error) => return failed(error.into()),
````

`crates/web/src/pages.rs`:

````diff
--- a/crates/web/src/pages.rs
+++ b/crates/web/src/pages.rs
@@ -13,3 +13,4 @@ pub mod stages;
 pub mod statistics;
 pub mod storage;
 pub mod streaming;
+pub mod waiting;
````

`crates/web/src/pages/waiting.rs` (new):

````rust
//! What there is instead of an application's pages while its event log is converted. Spark's browser
//! just waits then.
use crate::layout::{Needs, server_page};
use crate::request::Request;
use crate::text::text;
use maud::{Markup, PreEscaped, html};
use shs_api::library::Attempt;
use shs_api::queue::Position;

/// The page asks again after this many milliseconds.
const AGAIN: u32 = 1000;

pub fn show(request: &Request, attempt: &Attempt) -> Markup {
    let library = &request.site.library;
    let percent = |read: u64, all: u64| (read * 100).checked_div(all).unwrap_or(100);
    let load = format!("setTimeout(() => location.reload(), {AGAIN});");
    let content = html! {
        p { a href={ (request.root) "/" } { "Back to Main page" } }
        p {
            "The event log of " (text(&attempt.info.id)) " is converted once, and after that its pages \
             open at once. This page loads again by itself."
        }
        @if let Some(problem) = &library.away {
            p { "This waits for the storage: " (text(problem)) }
        } @else {
            @match library.position(attempt) {
                Some(Position::Runs(read, all)) => {
                    @let percent = percent(read, all);
                    .progress role="progressbar" aria-valuenow=(percent) aria-valuemin="0"
                        aria-valuemax="100" {
                        .progress-bar style={ "width: " (percent) "%" } { (percent) "%" }
                    }
                    p { "Read " (megabytes(read)) " of " (megabytes(all)) "." }
                }
                Some(Position::Waits(before)) => {
                    p { "Event logs that come before this one: " (before) }
                }
                None => {}
            }
        }
        script nonce=(request.nonce) { (PreEscaped(load)) }
    };
    server_page(request, &attempt.info.name, Needs::default(), content)
}

fn megabytes(bytes: u64) -> String {
    format!("{:.1} MB", bytes as f64 / 1e6)
}
````

`crates/web/src/server.rs`:

````diff
--- a/crates/web/src/server.rs
+++ b/crates/web/src/server.rs
@@ -45,6 +45,11 @@ struct Patience {
 const PATIENCE: Patience =
     Patience { request: Duration::from_secs(30), answer: Duration::from_secs(600) };
 
+/// How long a page waits for a conversion before it tells how far that is.
+const SOON: Duration = Duration::from_secs(1);
+/// The client gives up before.
+const FOREVER: Duration = Duration::from_secs(86_400);
+
 /// The longest address. In Spark's web server it is the limit for all of a request's head.
 const MAX_ADDRESS: usize = 8192;
 
@@ -150,38 +155,75 @@ impl AsyncWrite for Client {
 }
 
 async fn answer(State(server): State<Server>, uri: Uri, headers: HeaderMap) -> HttpResponse {
-    let site = server.site(server.keeper.library());
     // Knox, a proxy for Hadoop clusters, sends its own path along.
     let root = headers.get("X-Forwarded-Context").and_then(|root| root.to_str().ok());
     let mut visit = Visit::new(root.unwrap_or_default());
-    if let Some(base) = &site.settings.proxy_base {
+    if let Some(base) = &server.settings.proxy_base {
         visit.root = utf8_percent_encode(base, NOT_IN_PAGES).to_string();
     }
     let policy = policy(&visit.nonce);
-    let work = move || {
-        let query = uri.query().unwrap_or_default();
-        let error = |status, message: &str| {
-            let answer = Answer::Error { status, message: message.into() };
+    let mut response = match plain_path(uri.path()) {
+        _ if uri.path().len() + uri.query().unwrap_or_default().len() > MAX_ADDRESS => {
+            let answer = Answer::Error { status: 414, message: "URI Too Long".into() };
             page_response(answer, uri.path(), &headers)
-        };
-        if uri.path().len() + query.len() > MAX_ADDRESS {
-            return error(414, "URI Too Long");
         }
-        let Some(path) = plain_path(uri.path()) else { return error(400, "Bad Request") };
-        if path.starts_with("/api/") {
-            return api_response(shs_api::get(&site.library, &path, query));
+        None => {
+            let answer = Answer::Error { status: 400, message: "Bad Request".into() };
+            page_response(answer, uri.path(), &headers)
         }
-        page_response(site.get(&visit, &path, query), &path, &headers)
+        Some(path) => answer_path(server, visit, path, uri, headers).await,
     };
-    // Reading a large stage takes a while, so it must not hold up other requests.
-    let mut response = tokio::task::spawn_blocking(work).await.unwrap_or_else(|_| {
-        (StatusCode::INTERNAL_SERVER_ERROR, [(header::CONTENT_TYPE, "text/plain")], "")
-            .into_response()
-    });
     protect(response.headers_mut(), &policy);
     response
 }
 
+/// Waits for the application's history file first. A page tells how far that is, but a program that
+/// uses the REST API only wants the answer.
+async fn answer_path(
+    server: Server,
+    visit: Visit,
+    path: String,
+    uri: Uri,
+    headers: HeaderMap,
+) -> HttpResponse {
+    let needs = server.site(server.keeper.library()).needs(&path);
+    let is_api = path.starts_with("/api/");
+    let patience = if is_api { FOREVER } else { SOON };
+    let request = Arc::new((visit, path, uri, headers));
+    let mut again = true;
+    loop {
+        let library = match &needs {
+            Some((id, attempt)) => server.keeper.ready(id, attempt.as_deref(), patience).await,
+            None => server.keeper.library(),
+        };
+        let (site, request) = (server.site(library), request.clone());
+        let (needs, keeper) = (needs.clone().filter(|_| again), server.keeper.clone());
+        let work = move || {
+            let (visit, path, uri, headers) = &*request;
+            let query = uri.query().unwrap_or_default();
+            let response = match is_api {
+                true => api_response(shs_api::get(&site.library, path, query)),
+                false => page_response(site.get(visit, path, query), path, headers),
+            };
+            // The history file can have been replaced since we opened it.
+            let failed = response.status() == StatusCode::INTERNAL_SERVER_ERROR;
+            let renewed = needs
+                .filter(|_| failed)
+                .is_some_and(|(id, attempt)| keeper.renew(&site.library, &id, attempt.as_deref()));
+            (!renewed).then_some(response)
+        };
+        // Reading a large stage takes a while, so it must not hold up other requests.
+        match tokio::task::spawn_blocking(work).await {
+            Ok(Some(response)) => return response,
+            Ok(None) => again = false,
+            Err(_) => {
+                let plain = [(header::CONTENT_TYPE, "text/plain")];
+                return (StatusCode::INTERNAL_SERVER_ERROR, plain, "").into_response();
+            }
+        }
+    }
+}
+
 /// Nothing here can be changed.
 async fn other_method(method: Method, uri: Uri, headers: HeaderMap) -> HttpResponse {
     let mut response = match method {
````

- [ ] **Step 4: Run `cargo test --workspace`**

Expected: PASS, 279 tests, and one is ignored. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(web): show the progress of a conversion, and wait for short ones"
```


### Task 5: The server log page

**Files:**
- Modify: `Cargo.toml`
- Modify: `crates/api/src/lib.rs`
- Create: `crates/api/src/messages.rs`
- Modify: `crates/cli/src/main.rs`
- Modify: `crates/web/Cargo.toml`
- Modify: `crates/web/src/lib.rs`
- Create: `crates/web/src/log_page.rs`
- Modify: `crates/web/src/request.rs`
- Modify: `crates/web/src/server.rs`
- Modify: `crates/web/src/settings.rs`
- Modify: `crates/web/tests/common/mod.rs`
- Create: `crates/web/tests/log_page.rs`

**Interfaces:**
- Consumes: `report` of task 3
- Produces: `/logPage` and `/log`; `shs_api::messages::{keep, all}`; `Answer::Text(String)`; `shs_web::Settings.log_dir`

- [ ] **Step 1: Write the tests**

`crates/web/tests/common/mod.rs`:

````diff
--- a/crates/web/tests/common/mod.rs
+++ b/crates/web/tests/common/mod.rs
@@ -76,6 +76,7 @@ pub fn get_below(site: &Site, root: &str, address: &str) -> String {
         Answer::Page { status: 200, html } => html.replace(&visit.nonce, "NONCE"),
         Answer::Page { status, .. } => format!("{status} page"),
         Answer::Json => "json".into(),
+        Answer::Text(text) => text,
         Answer::File { content_type, .. } => content_type.into(),
         Answer::Redirect { to, permanent } => {
             format!("{} {to}", if permanent { 301 } else { 302 })
````

`crates/web/tests/log_page.rs` (new):

````rust
//! The server's own log. `tools/compare_pages.py` compared these answers with those of Spark's history
//! server for the same folder.
mod common;

use common::{get, site};
use flate2::Compression;
use flate2::write::GzEncoder;
use shs_web::Site;
use std::fs;
use std::io::Write;
use std::path::Path;
use tempfile::TempDir;

fn server(dir: &Path) -> (Site, TempDir) {
    let (mut site, store) = site("api/tests/rules/logs", "");
    let mut settings = (*site.settings).clone();
    settings.log_dir = Some(dir.to_str().unwrap().into());
    site.settings = settings.into();
    (site, store)
}

#[test]
fn a_part_of_the_log_can_span_files() {
    let dir = tempfile::tempdir().unwrap();
    let mut packed = GzEncoder::new(Vec::new(), Compression::fast());
    packed.write_all(b"0123").unwrap();
    fs::write(dir.path().join("stdout--1.gz"), packed.finish().unwrap()).unwrap();
    fs::write(dir.path().join("stdout--2"), "4567").unwrap();
    fs::write(dir.path().join("stdout"), "89<b>").unwrap();
    fs::write(dir.path().join("history.out"), "a\nb\n").unwrap();
    let (site, _store) = server(dir.path());
    let ask = |more: &str| {
        let text = get(&site, &format!("/log/?self&logType={more}"));
        text.replace(dir.path().to_str().unwrap(), "DIR")
    };
    let part =
        |range: &str, text: &str| format!("==== Bytes {range} of 13 of DIRstdout ====\n{text}");
    assert_eq!(ask("stdout"), part("0-13", "0123456789<b>"));
    assert_eq!(ask("stdout&byteLength=6"), part("7-13", "789<b>"));
    assert_eq!(ask("stdout&offset=2&byteLength=4"), part("2-6", "2345"));
    assert_eq!(ask("stdout&offset=6&byteLength=99"), part("6-13", "6789<b>"));
    assert_eq!(ask("stdout&offset=99"), part("13-13", ""));
    assert_eq!(ask("stdout&offset=-9&byteLength=1"), part("0-1", "0"));
    assert_eq!(ask("stdout&byteLength=x"), "400 For input string: \"x\"");
    let error = "Error getting logs due to exception: -1";
    assert!(ask("stdout&byteLength=-1").ends_with(error));
    assert_eq!(ask("out"), "==== Bytes 0-4 of 4 of DIRout ====\na\nb\n");
    assert!(ask("stderr").contains("Bytes 0-0 of 0"));
    let kinds = "Error: Log type must be one of stderr, stdout, out";
    assert!(ask("nope").ends_with(kinds) && get(&site, "/log/").ends_with(kinds));

    let page = get(&site, "/logPage/?self&logType=stdout&byteLength=6");
    for text in [
        "<title>stdout log page for history server</title>",
        "Showing 6 Bytes: 7 - 13 of 13",
        "<pre>789&lt;b&gt;</pre>",
        "initLogPage('?self&logType=stdout', 6, 7, 13, 13, 6);",
    ] {
        assert!(page.contains(text), "{text}: {page}");
    }
}

/// Nobody has to keep the output of the server in a file.
#[test]
fn without_a_folder_the_last_messages_are_shown() {
    let (site, _store) = site("api/tests/rules/logs", "");
    shs_api::report("a problem with <a log>");
    let text = get(&site, "/log/?self&logType=out");
    assert!(
        text.contains(" of logs/out ====\n") && text.contains("Z a problem with <a log>\n"),
        "{text}"
    );
    assert!(get(&site, "/logPage/?self&logType=out").contains("a problem with &lt;a log&gt;"));
    assert!(get(&site, "/log/?self&logType=out&byteLength=3").ends_with("====\ng>\n"));
}
````

- [ ] **Step 2: See them fail**

Run: `cargo test -p shs-web --test log_page`
Expected: it doesn't compile, because there is no `Answer::Text`, and `shs-web` doesn't use `flate2` yet

- [ ] **Step 3: Write the code**

`Cargo.toml`:

````diff
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -15,6 +15,7 @@ base64 = "0.22"
 bytes = "1"
 crc32c = "0.6"
 fancy-regex = "0.22"
+flate2 = { version = "1.1", default-features = false, features = ["zlib-rs"] }
 form_urlencoded = "1"
 futures-util = "0.3"
 hdfs-native = "0.16"
````

`crates/api/src/lib.rs`:

````diff
--- a/crates/api/src/lib.rs
+++ b/crates/api/src/lib.rs
@@ -8,6 +8,7 @@ mod java_pattern;
 pub mod keeper;
 pub mod library;
 mod many;
+pub mod messages;
 mod quantiles;
 mod query;
 pub mod queue;
@@ -109,6 +110,7 @@ const PAGES: [&str; 12] = [
 
 /// Tells whoever runs the server. Unlike `eprintln`, this goes on when nobody reads it any more.
 pub fn report(problem: &str) {
+    messages::keep(problem);
     let _ = writeln!(std::io::stderr(), "{problem}");
 }
 
````

`crates/api/src/messages.rs` (new):

````rust
//! The last messages of the server, for its log page when nobody keeps its output in a file.
use shs_format::json::civil;
use std::sync::{Mutex, PoisonError};

/// How many bytes are kept.
const MOST: usize = 1 << 20;

#[derive(Default)]
struct Messages {
    text: String,
    /// How many bytes came before `text`.
    dropped: u64,
}

static MESSAGES: Mutex<Messages> = Mutex::new(Messages { text: String::new(), dropped: 0 });

impl Messages {
    fn keep(&mut self, message: &str) {
        self.text += message;
        self.text.push('\n');
        if self.text.len() > MOST {
            // Half, so that this doesn't happen each time.
            let half = self.text.ceil_char_boundary(self.text.len() - MOST / 2);
            let line = self.text[half..].find('\n').map_or(half, |end| half + end + 1);
            self.text.drain(..line);
            self.dropped += line as u64;
        }
    }
}

/// Keeps a message with the time.
pub fn keep(message: &str) {
    let now = crate::now() / 1000;
    let (year, month, day) = civil(now / 86_400);
    let (hour, minute, second) = (now / 3600 % 24, now / 60 % 60, now % 60);
    let time = format!("{year}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z");
    let mut messages = MESSAGES.lock().unwrap_or_else(PoisonError::into_inner);
    messages.keep(&format!("{time} {message}"));
}

/// What is kept, and how many bytes came before that.
pub fn all() -> (String, u64) {
    let messages = MESSAGES.lock().unwrap_or_else(PoisonError::into_inner);
    (messages.text.clone(), messages.dropped)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_last_messages_are_kept() {
        let mut messages = Messages::default();
        let mut all = 0;
        for number in 0..30_000 {
            let message = format!("{number:>99}");
            all += message.len() as u64 + 1;
            messages.keep(&message);
            assert!(messages.text.len() <= MOST);
        }
        assert_eq!(messages.dropped + messages.text.len() as u64, all);
        assert!(messages.text.ends_with("29999\n") && messages.text.len() % 100 == 0);
    }
}
````

`crates/cli/src/main.rs`:

````diff
--- a/crates/cli/src/main.rs
+++ b/crates/cli/src/main.rs
@@ -126,6 +126,8 @@ fn run_serve(
     if let Some(dir) = &written {
         keep_apart(store, dir)?;
     }
+    // Spark's scripts set it.
+    web.log_dir = std::env::var("SPARK_LOG_DIR").ok().filter(|dir| !dir.is_empty());
     let keeper = Keeper::new(logs.clone(), store.clone(), written, limits, api, report)?;
     let keeper = Arc::new(keeper);
     let server = Server { keeper: keeper.clone(), settings: Arc::new(web), clock: Clock::system() };
@@ -162,6 +164,7 @@ fn run_serve(
 
 /// Like `println`, but the server also starts when nobody reads this.
 fn say(text: &str) {
+    shs_api::messages::keep(text);
     let _ = writeln!(std::io::stdout(), "{text}");
 }
 
````

`crates/web/Cargo.toml`:

````diff
--- a/crates/web/Cargo.toml
+++ b/crates/web/Cargo.toml
@@ -8,6 +8,7 @@ license.workspace = true
 anyhow.workspace = true
 axum.workspace = true
 crc32c.workspace = true
+flate2.workspace = true
 form_urlencoded.workspace = true
 hyper.workspace = true
 hyper-util.workspace = true
````

`crates/web/src/lib.rs`:

````diff
--- a/crates/web/src/lib.rs
+++ b/crates/web/src/lib.rs
@@ -5,6 +5,7 @@ mod charts;
 mod description;
 mod graph;
 mod layout;
+mod log_page;
 mod pages;
 mod plan_graph;
 mod reports;
@@ -38,6 +39,7 @@ pub enum Answer {
     },
     /// An empty page, as Spark gives for `/json` after the address of a page.
     Json,
+    Text(String),
     File {
         content_type: &'static str,
         body: &'static [u8],
@@ -64,7 +66,7 @@ impl Site {
             .collect();
         let parts: Vec<&str> = decoded.iter().map(String::as_str).collect();
         match parts[..] {
-            ["static" | "history" | "json" | "logPage" | "api"] => {
+            ["static" | "history" | "json" | "logPage" | "log" | "api"] => {
                 with_slash(&request, path, query)
             }
             ["static", ref file @ ..] => static_file(&file.join("/")),
@@ -73,6 +75,12 @@ impl Site {
                 Answer::Redirect { to: format!("{}/", request.root), permanent: false }
             }
             ["history", id, ref rest @ ..] => self.application(&request, id, rest, path, query),
+            ["logPage", "json", ..] => Answer::Json,
+            ["logPage", ..] => page(200, log_page::show(&request)),
+            ["log", ..] => match log_page::plain(&request) {
+                Ok(text) => Answer::Text(text),
+                Err(problem) => failed(problem),
+            },
             _ => page(200, home::show(&request)),
         }
     }
````

`crates/web/src/log_page.rs` (new):

````rust
//! The server's own log, after Spark's `LogPage` and `deploy.Utils`.
use crate::layout::{Needs, module, server_page};
use crate::request::{Request, Result, number};
use crate::text::{encode_url, text};
use anyhow::{Context, anyhow};
use flate2::read::GzDecoder;
use maud::{Markup, PreEscaped, html};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

/// Where Spark looks when `SPARK_LOG_DIR` is not set.
const DEFAULT_DIR: &str = "logs/";
const DEFAULT_BYTES: i32 = 100 * 1024;
/// The most that one answer has, as it is made in memory.
const MOST: u64 = 16 << 20;
/// A part of the log.
struct Part {
    text: String,
    start: u64,
    end: u64,
    /// The size of the whole log.
    all: u64,
}

pub fn show(request: &Request) -> Result<Markup> {
    let length = length(request)?;
    let Part { text: log, start, end, all } = read(request, length)?;
    let size = end - start;
    let kind = request.param("logType").unwrap_or("null");
    let encoded = encode_url(kind);
    let load = format!(
        "window.onload = initLogPage('?self&logType={encoded}', {size}, {start}, {end}, {all}, {length});"
    );
    let button = |class, label| {
        html! { button type="button" class={ (class) " btn btn-secondary" } { (label) } }
    };
    let content = html! {
        (module(request.root, "utils.js"))
        div {
            p { a href={ (request.root) "/" } { "Back to Main page" } }
            span #log-data { "Showing " (size) " Bytes: " (start) " - " (end) " of " (all) }
            ."log-content overflow-auto p-1" style="height:80vh;" {
                div { (button("log-more-btn", "Load More")) }
                pre { (text(&log)) }
                ."no-new-alert alert alert-info d-none" { "End of Log" }
                div { (button("log-new-btn", "Load New")) }
            }
            script nonce=(request.nonce) { (PreEscaped(load)) }
        }
    };
    let title =
        format!("{} log page for history server", request.param("logType").unwrap_or("null"));
    Ok(server_page(request, &title, Needs::default(), content))
}

/// The text that the page's script loads.
pub fn plain(request: &Request) -> Result<String> {
    let Part { text, start, end, all } = read(request, length(request)?)?;
    let dir = request.site.settings.log_dir.as_deref().unwrap_or(DEFAULT_DIR);
    let kind = request.param("logType").unwrap_or("null");
    Ok(format!("==== Bytes {start}-{end} of {all} of {dir}{kind} ====\n{text}"))
}

fn length(request: &Request) -> Result<i32> {
    request.number("byteLength", DEFAULT_BYTES)
}

fn read(request: &Request, length: i32) -> Result<Part> {
    let offset = request.param("offset").map(number).transpose()?;
    let nothing = |text: String| Part { text, start: 0, end: 0, all: 0 };
    let kind = match request.param("logType") {
        Some(kind @ ("stderr" | "stdout" | "out")) => kind,
        _ => {
            let text = "Error: Log type must be one of stderr, stdout, out";
            return Ok(nothing(text.into()));
        }
    };
    let dir = &request.site.settings.log_dir;
    let part = match dir.as_deref().unwrap_or(DEFAULT_DIR) {
        // Not every server is started by a script that keeps its output.
        dir if request.site.settings.log_dir.is_none() && !Path::new(dir).is_dir() => {
            kept(offset, length)
        }
        dir => files(Path::new(dir), kind).and_then(|files| read_files(&files, offset, length)),
    };
    Ok(part
        .unwrap_or_else(|error| nothing(format!("Error getting logs due to exception: {error:#}"))))
}

/// The start and the end of what was asked for, without an offset at the end of the log.
fn range(all: u64, offset: Option<i64>, length: i32) -> anyhow::Result<(u64, u64)> {
    let length = u64::try_from(length).map_err(|_| anyhow!("{length}"))?;
    let start = match offset {
        Some(offset) => (offset.max(0) as u64).min(all),
        None => all.saturating_sub(length),
    };
    Ok((start, (start + length.min(MOST)).min(all)))
}

fn kept(offset: Option<i64>, length: i32) -> anyhow::Result<Part> {
    let (log, dropped) = shs_api::messages::all();
    let all = dropped + log.len() as u64;
    let (start, end) = range(all, offset, length)?;
    let (start, end) = (start.max(dropped), end.max(dropped));
    let bytes = &log.as_bytes()[(start - dropped) as usize..(end - dropped) as usize];
    Ok(Part { text: String::from_utf8_lossy(bytes).into(), start, end, all })
}

/// The files of the log, with older ones first. Spark can close a file, name it after its time, and
/// pack it.
fn files(dir: &Path, kind: &str) -> anyhow::Result<Vec<PathBuf>> {
    let mut names = Vec::new();
    for file in std::fs::read_dir(dir).with_context(|| format!("open {}", dir.display()))? {
        names.push(file?.file_name().to_string_lossy().into_owned());
    }
    let active = match kind {
        "out" => names.iter().find(|name| name.ends_with(".out")).cloned(),
        _ => None,
    };
    let active = active.unwrap_or_else(|| kind.to_owned());
    names.retain(|name| name.starts_with(&active));
    names
        .sort_by_key(|name| (*name == active, name.strip_suffix(".gz").unwrap_or(name).to_owned()));
    Ok(names.iter().map(|name| dir.join(name)).collect())
}

fn read_files(files: &[PathBuf], offset: Option<i64>, length: i32) -> anyhow::Result<Part> {
    let sizes: Vec<u64> = files.iter().map(|file| size(file)).collect::<anyhow::Result<_>>()?;
    let (start, end) = range(sizes.iter().sum(), offset, length)?;
    let (mut bytes, mut before) = (Vec::new(), 0);
    for (file, size) in files.iter().zip(&sizes) {
        let (from, to) =
            (start.max(before) - before, end.min(before + size).saturating_sub(before));
        if from < to {
            let read =
                open_at(file, from).and_then(|input| input.take(to - from).read_to_end(&mut bytes));
            read.with_context(|| format!("read {}", file.display()))?;
        }
        before += size;
    }
    Ok(Part { text: String::from_utf8_lossy(&bytes).into(), start, end, all: before })
}

fn is_packed(file: &Path) -> bool {
    file.extension().is_some_and(|end| end == "gz")
}

/// The size of the text. For a packed file it is only known after reading it, which is done once.
fn size(file: &Path) -> anyhow::Result<u64> {
    static KNOWN: Mutex<BTreeMap<(PathBuf, u64), u64>> = Mutex::new(BTreeMap::new());
    let context = || format!("read {}", file.display());
    let packed = std::fs::metadata(file).with_context(context)?.len();
    if !is_packed(file) {
        return Ok(packed);
    }
    let key = (file.to_owned(), packed);
    let known = || KNOWN.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(size) = known().get(&key) {
        return Ok(*size);
    }
    let mut input = GzDecoder::new(File::open(file).with_context(context)?);
    let size = std::io::copy(&mut input, &mut std::io::sink()).with_context(context)?;
    known().insert(key, size);
    Ok(size)
}

/// Opens a file at this place of its text.
fn open_at(file: &Path, start: u64) -> std::io::Result<Box<dyn Read>> {
    let mut input = File::open(file)?;
    if !is_packed(file) {
        input.seek(SeekFrom::Start(start))?;
        return Ok(Box::new(input));
    }
    let mut input = GzDecoder::new(input);
    std::io::copy(&mut (&mut input).take(start), &mut std::io::sink())?;
    Ok(Box::new(input))
}
````

`crates/web/src/request.rs`:

````diff
--- a/crates/web/src/request.rs
+++ b/crates/web/src/request.rs
@@ -4,6 +4,7 @@ use crate::text::{Clock, escape};
 use percent_encoding::percent_decode;
 use shs_api::library::Library;
 use shs_replay::scala_order::{mutable_map_order, string_map_order};
+use std::str::FromStr;
 use std::sync::Arc;
 
 /// Why a page can't be shown.
@@ -146,7 +147,7 @@ impl<'a> Request<'a> {
     }
 }
 
-pub fn number(text: &str) -> Result<i32> {
+pub fn number<T: FromStr>(text: &str) -> Result<T> {
     text.parse().map_err(|_| Problem::BadNumber(format!("For input string: \"{text}\"")))
 }
 
````

`crates/web/src/server.rs`:

````diff
--- a/crates/web/src/server.rs
+++ b/crates/web/src/server.rs
@@ -268,6 +268,7 @@ fn page_response(answer: Answer, path: &str, headers: &HeaderMap) -> HttpRespons
             (status(code), content("text/html;charset=utf-8"), html).into_response()
         }
         Answer::Json => (content("text/json;charset=utf-8"), "").into_response(),
+        Answer::Text(text) => (content("text/plain;charset=utf-8"), text).into_response(),
         Answer::File { content_type, body } => {
             // Browsers keep the file, and ask each time whether it is still the same.
             let tag = format!("\"{:08x}\"", crc32c::crc32c(body));
````

`crates/web/src/settings.rs`:

````diff
--- a/crates/web/src/settings.rs
+++ b/crates/web/src/settings.rs
@@ -20,6 +20,8 @@ pub struct Settings {
     pub streaming_metrics: Vec<String>,
     /// The path under which a proxy shows this server, whatever a request says.
     pub proxy_base: Option<String>,
+    /// The folder with the server's own log, as Spark's scripts set it in `SPARK_LOG_DIR`.
+    pub log_dir: Option<String>,
 }
 
 impl Default for Settings {
@@ -36,6 +38,7 @@ impl Default for Settings {
             streaming_reports: 100,
             streaming_metrics: Vec::new(),
             proxy_base: None,
+            log_dir: None,
         }
     }
 }
@@ -72,6 +75,7 @@ impl Settings {
                 })
                 .unwrap_or_default(),
             proxy_base: properties.text("spark.ui.proxyBase").map(str::to_owned),
+            log_dir: None,
         })
     }
 }
````

- [ ] **Step 4: Run `cargo test --workspace`**

Expected: PASS, 282 tests, and one is ignored. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(web): add the server log page"
```


### Task 6: Compare it with Spark, and write it down

**Files:**
- Modify: `README.md`
- Modify: `docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md`
- Create: `tools/compare_live.py`
- Modify: `tools/compare_pages.py`

**Interfaces:**
- Consumes: everything before
- Produces: `tools/compare_live.py`

- [ ] **Step 1: Write the code**

`README.md`:

````diff
--- a/README.md
+++ b/README.md
@@ -16,7 +16,11 @@ cargo build --release
 ./target/release/shs [--properties-file <file>] serve <folder of event logs> <folder for history files> [address]
 ```
 
-`bench` times opening the converted job and sorting its largest stage. See the [speed and size results](bench/README.md). `serve` converts the logs in a folder and shows them on `127.0.0.1:18080`, unless you give another address.
+`bench` times opening the converted job and sorting its largest stage. See the [speed and size results](bench/README.md). `serve` shows the logs in a folder on `127.0.0.1:18080`, unless you give another address.
+
+`serve` answers at once and converts the logs meanwhile, two at a time. Each job is listed as soon as the start of its log is read. When you open a job that isn't converted yet, it comes next, and a page shows how far it is. The server looks for new and changed logs every 10 seconds, or as often as `spark.history.fs.update.interval` says. The log of a job that still runs is converted again when someone opens the job.
+
+A job stays when its event log is deleted, as long as its history file is there. To convert a log again, delete its folder in the folder for history files. The "Show server log" link shows the files in `SPARK_LOG_DIR`, as Spark does, or else the last messages of the server.
 
 Spark shows only the newest jobs, stages, tasks and queries. We keep every row in the file and leave the same ones out. If your history server has its own limits, such as `spark.ui.retainedJobs`, put `--properties-file <file>` before the command, with the same file that you give to Spark. The title of the server, `spark.history.ui.maxApplications` and the `spark.ui.timeline` settings come from there too, and so do:
 
@@ -26,7 +30,7 @@ Spark shows only the newest jobs, stages, tasks and queries. We keep every row i
 - `spark.ui.groupSQLSubExecutionEnabled`, which shows SQL queries below the one that started them
 - `spark.sql.streaming.ui.retainedProgressUpdates` and `spark.sql.streaming.ui.enabledCustomMetricList`, for the charts of streaming queries
 
-The limits count when a log is converted. To use new ones for old jobs, delete the folder for history files and start again.
+The limits count when a log is converted. To use new ones for old jobs, stop the server, delete the folders of those jobs in the folder for history files, and start again. Their event logs must still be there.
 
 ## S3 and HDFS
 
@@ -65,7 +69,7 @@ Put the same `spark.fasthistory.dir` in the properties file of the server, and s
 ./target/release/shs --properties-file shs.conf serve <folder of event logs> <folder for history files>
 ```
 
-If you have no event logs, give it an empty folder. `spark.fasthistory.dir` can't be the folder for the history files that the server makes from event logs. The server starts also when the folder isn't there yet, and says so. It looks for changes every 10 seconds, so it also shows jobs that still run. It must run as a user who can read the files, for example one in the group that owns them. When a job also has an event log, the server shows the plugin's file, unless that lacks something and the log is complete. New event logs are only found when the server starts.
+If you have no event logs, give it an empty folder. `spark.fasthistory.dir` can't be the folder for the history files that the server makes from event logs. The server starts also when the folder isn't there yet, and says so. It looks there as often as for event logs, so it also shows jobs that still run. It must run as a user who can read the files, for example one in the group that owns them. When a job also has an event log, the server shows the plugin's file, unless that lacks something and the log is complete.
 
 The plugin starts a small program next to the driver and passes it the events that Spark would write to an event log, with the same secrets hidden. The program applies the same rules as the converter. If it fails, the driver's log says why, and the job goes on. More settings:
 
@@ -88,11 +92,12 @@ What else to know:
 
 Spark's scripts, styles and images in `crates/web/assets` are unchanged copies from Spark `branch-4.4`. Their licenses are next to them.
 
-Three tools compare this server with a running Spark history server that reads the same logs:
+Four tools compare this server with a running Spark history server that reads the same logs:
 
 - `tools/compare_api.py` compares the REST API
 - `tools/compare_pages.py` follows every link and compares the HTML
 - `tools/compare_browser.js` opens pages in Chromium, sorts and searches the tables, opens the graphs, plans and timelines, and compares what is on the screen
+- `tools/compare_live.py` writes, renames and deletes event logs while both servers run
 
 - [Design](docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md)
 - [Plan 1: file format and speed test](docs/superpowers/plans/2026-12-24-history-file-format-and-speed-test.md)
````

`docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md`:

````diff
--- a/docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md
+++ b/docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md
@@ -163,6 +163,9 @@ Spark’s JavaScript, CSS and images are used unchanged, with their Apache 2.0 n
 | Case | Spark | Ours |
 | --- | --- | --- |
 | Opening a job that isn’t converted yet | the browser waits | a progress page, then the job |
+| A log that isn’t converted yet | the job isn’t listed | the job is listed as soon as the start of its log is read, and until the conversion its end is the time of the log |
+| Deleting an event log | the job is gone | the job stays while its history file is there |
+| The server’s log when `SPARK_LOG_DIR` isn’t set and there is no `logs` folder | an error | the last messages of the server |
 | Downloading a job’s event log | a zip file | the same, or “not found” once the log is deleted |
 
 ## Match test
@@ -182,7 +185,7 @@ Those files cover the REST API only. Spark saves no expected HTML, so for pages
 
 **Plugin check:** run the same job on each of 4.0 to 4.4 with the event log and the plugin both on. The converted log and the plugin’s files must hold the same data.
 
-**Report:** each difference shows both values, links to both pages, and the log it came from. The reviewed list starts with the current time, one-time security codes in the HTML, and the two cases in the section above.
+**Report:** each difference shows both values, links to both pages, and the log it came from. The reviewed list starts with the current time, one-time security codes in the HTML, and the cases in the section above.
 
 ## When something goes wrong
 
@@ -193,7 +196,7 @@ Those files cover the REST API only. Spark saves no expected HTML, so for pages
 | Cut-off last line in a log | It is skipped, as Spark does for unfinished logs. |
 | Unreadable log | The server’s log says why it is left out, and other jobs carry on. |
 | Server stops during a conversion | The temporary file is ignored and the conversion restarts. |
-| Storage is unavailable | A page that needs it fails after about 30 seconds. What is in memory is still shown, and scanning retries. |
+| Storage is unavailable | A page that needs it fails after about 30 seconds. What is in memory is still shown, and scanning retries. Conversions wait until the storage answers. |
 | Odd file in the plugin’s folder | It is named and left out. Only regular files are opened, as everyone who runs jobs can write there. |
 
 ## Build order
````

`tools/compare_live.py` (new):

````python
"""Changes the event logs of two running history servers, and compares what they show after each step.
Usage: compare_live.py SPARK_URL OUR_URL FOLDER
A deleted log must be the only difference: Spark forgets the application, and we keep its history file.
FOLDER is the empty folder of event logs of both. Both need spark.history.fs.update.interval 1s."""
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

spark, ours = (url.rstrip("/") for url in sys.argv[1:3])
folder = sys.argv[3]
assert not os.listdir(folder), f"{folder} is not empty"
APP = "app-live"
PAGES = ["/", "/?showIncomplete=true", f"/history/{APP}/jobs/", f"/history/{APP}/environment/"]
API = ["", f"/{APP}", f"/{APP}/jobs", f"/{APP}/stages", f"/{APP}/executors", f"/{APP}/environment"]


def event(name, **fields):
    more = {key.replace("_", " "): value for key, value in fields.items()}
    # Without spaces, as Spark finds some events by how the line starts.
    return json.dumps({"Event": f"SparkListener{name}", **more}, separators=(",", ":")) + "\n"


def start(app=APP):
    begin = event("ApplicationStart", App_Name="live", App_ID=app, Timestamp=1_798_000_000_000, User="u")
    environment = {"JVM Information": {"Java Home": "/java"}, "Spark Properties": {"spark.a": "b"}, "Hadoop Properties": {},
                   "System Properties": {}, "Metrics Properties": {}, "Classpath Entries": {}}
    return event("LogStart", Spark_Version="4.0.0") + event("EnvironmentUpdate", **environment) + begin


def jobs(numbers):
    text = ""
    for number in numbers:
        time = 1_798_000_001_000 + number
        text += event("JobStart", Job_ID=number, Submission_Time=time, Stage_Infos=[], Stage_IDs=[], Properties={})
        text += event("JobEnd", Job_ID=number, Completion_Time=time + 5, Job_Result={"Result": "JobSucceeded"})
    return text


END = event("ApplicationEnd", Timestamp=1_798_000_009_000)


def write(name, text, how="w"):
    os.makedirs(os.path.dirname(f"{folder}/{name}"), exist_ok=True)
    with open(f"{folder}/{name}", how) as file:
        file.write(text)


def get(url):
    try:
        with urllib.request.urlopen(url, timeout=60) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def without_now(value):
    """Hides times that are now, as the two servers look at different times."""
    if isinstance(value, dict):
        return {key: without_now(one) for key, one in value.items()}
    if isinstance(value, list):
        return [without_now(one) for one in value]
    if isinstance(value, int) and abs(value / 1000 - time.time()) < 3600:
        return "now"
    return "now" if isinstance(value, str) and value.startswith(time.strftime("%Y-%m-%dT%H", time.gmtime())) else value


def shown(server):
    """What both must show alike."""
    result = {}
    for path in PAGES + [f"/api/v1/applications{path}" for path in API]:
        status, text = get(server + path)
        if status != 200:
            found = ""
        elif "/api/" in path:
            found = without_now(json.loads(text))
        else:
            # Only what the steps change. compare_pages.py compares all of a page.
            words = r"No (?:in)?completed? applications|history-summary|currently being processed|Completed Jobs|spark\.a|last-updated"
            found = sorted(set(re.findall(words, text)))
        result[path] = status, found
    return result


def rename(old, new):
    os.rename(f"{folder}/{old}", f"{folder}/{new}")


rolling = f"eventlog_v2_{APP}"
STEPS = [
    ("nothing", lambda: None),
    ("an empty log", lambda: write(f"{APP}.inprogress", "")),
    ("the start of a log", lambda: write(f"{APP}.inprogress", start())),
    ("a job", lambda: write(f"{APP}.inprogress", jobs([0]), "a")),
    ("half a line", lambda: write(f"{APP}.inprogress", jobs([1])[:50], "a")),
    ("the rest of it", lambda: write(f"{APP}.inprogress", jobs([1])[50:], "a")),
    ("the end", lambda: write(f"{APP}.inprogress", END, "a")),
    ("the last name", lambda: rename(f"{APP}.inprogress", APP)),
    ("a longer log with the same name", lambda: write(APP, start() + jobs([0, 1, 2]) + END)),
    ("another application", lambda: write("other", start("app-other") + END)),
    ("a log that is none", lambda: write("bad", "{\n")),
    ("a hidden file", lambda: write(".hidden", start("app-hidden") + END)),
    ("the log is deleted", lambda: os.remove(f"{folder}/{APP}")),
    ("a folder with only a status", lambda: write(f"{rolling}/appstatus_{APP}.inprogress", "")),
    ("its first file", lambda: write(f"{rolling}/events_1_{APP}", start() + jobs([0]))),
    ("its second file", lambda: write(f"{rolling}/events_2_{APP}", jobs([1]))),
    ("a compacted file", lambda: write(f"{rolling}/events_1_{APP}.compact", start() + jobs([0]))),
    ("its end", lambda: write(f"{rolling}/events_2_{APP}", END, "a")),
    ("its last status", lambda: rename(f"{rolling}/appstatus_{APP}.inprogress", f"{rolling}/appstatus_{APP}")),
]
bad = 0
for name, step in STEPS:
    step()
    # Both have looked again after this, and converted what they found.
    time.sleep(3.5)
    first, second = shown(spark), shown(ours)
    different = [path for path in first if first[path] != second[path]]
    bad += bool(different)
    print(f"{name}: {'the same' if not different else ''}", flush=True)
    for path in different:
        texts = str(first[path]), str(second[path])
        at = next((at for at, pair in enumerate(zip(*texts)) if pair[0] != pair[1]), 0)
        print(f"  {path}\n    Spark {texts[0][max(at - 40, 0):at + 100]}\n    ours  {texts[1][max(at - 40, 0):at + 100]}")
sys.exit(bool(bad))
````

`tools/compare_pages.py`:

````diff
--- a/tools/compare_pages.py
+++ b/tools/compare_pages.py
@@ -21,8 +21,6 @@ DEPTH = 3
 start = time.time()
 # These don't start a new line or box, so a space next to them can be seen.
 INLINE = {"a", "b", "br", "i", "span", "strong", "sup"}
-# Pages of a later plan.
-LATER = re.compile(r"/logPage/")
 DURATION = re.compile(r"(?=\d)(?:(\d+) years?)? *(?:(\d+) weeks?)? *(?:(\d+) days?)? *(?:(\d+) hours?)? *(?:(\d+) minutes?)? *(?:(\d+) seconds?)?")
 SECONDS = [365 * 86400, 7 * 86400, 86400, 3600, 60, 1]
 
@@ -159,6 +157,10 @@ def compare(path):
         if error(body) != error(our_body):
             found.append(f"{error(body)}  /  {error(our_body)}")
         return found, set()
+    if headers.get("content-type", "").startswith("text/plain"):
+        first = next((at for at, pair in enumerate(zip(body, our_body)) if pair[0] != pair[1]), min(len(body), len(our_body)))
+        same = body == our_body
+        return found + ([] if same else [f"{body[max(first - 40, 0):first + 80]!r}  /  {our_body[max(first - 40, 0):first + 80]!r}"]), set()
     pages = [tokens(*page) for page in ((body, nonces[0]), (our_body, nonces[1]))]
     pages = [without_trace(page) for page in pages]
     hide_ages(pages)
@@ -232,6 +234,12 @@ def probes(path):
 def fixed(apps):
     yield from ("/", "/?showIncomplete=true", "/?showIncomplete=x", "/nope", "/history", "/history/", "/history/nope", "/history/nope/x/")
     yield from ("/json", "/json/", "/static/nope", "/static/webui.css", "/history/nope/jobs/")
+    # Both servers need the same folder in SPARK_LOG_DIR.
+    yield from ("/logPage", "/logPage/", "/logPage/json/", "/log", "/log/?logType=nope", "/logPage/?logType=%3Cb%3E%26%27")
+    for kind in ("out", "stdout", "stderr"):
+        for more in ("", "&byteLength=0", "&byteLength=1", "&byteLength=-1", "&byteLength=x", "&byteLength=5000000", "&offset=0", "&offset=-7",
+                     "&offset=7&byteLength=300", "&offset=99999999", "&offset=x", "&offset=99999999999999999999", "&offset=2990&byteLength=9000"):
+            yield from (f"/{page}/?self&logType={kind}{more}" for page in ("logPage", "log"))
     for app in apps:
         base = f"/history/{urllib.parse.quote(app['id'])}"
         yield from (base + "/", f"{base}/?a=1", f"{base}/7", f"{base}/7/jobs/")
@@ -262,7 +270,7 @@ with ProcessPoolExecutor() as pool:
         for path in waiting:
             page, _, query = path.partition("?")
             kind = re.sub(r"\d+", "0", page), *sorted({re.sub(r"\d+", "0", part.split("=")[0]) for part in query.split("&")})
-            if path in seen or LATER.search(path) or not pattern.search(path) or (only and path.startswith("/history/") and only not in path):
+            if path in seen or not pattern.search(path) or (only and path.startswith("/history/") and only not in path):
                 continue
             seen.add(path)
             kinds[kind] += 1
````

- [ ] **Step 2: Run `cargo build --release`**

Expected: it ends with `Finished`

- [ ] **Step 3: Change logs while both servers run**

Write a file `live.conf` with

```
spark.history.fs.logDirectory /tmp/live
spark.history.ui.port 18480
spark.history.fs.update.interval 1s
```

Then run, with a Spark `branch-4.4` build in `$SPARK_HOME`:

```bash
mkdir /tmp/live
$SPARK_HOME/bin/spark-class org.apache.spark.deploy.history.HistoryServer --properties-file live.conf &
target/release/shs --properties-file live.conf serve /tmp/live /tmp/live-files 127.0.0.1:18481 &
python3 tools/compare_live.py http://127.0.0.1:18480 http://127.0.0.1:18481 /tmp/live
```

Expected: every step is the same, except for the one where the log is deleted.

- [ ] **Step 3: Compare the applications of the plans before**

Run `tools/compare_api.py` and `tools/compare_pages.py` against a Spark 4.4 server as in plan 5, with the same `SPARK_LOG_DIR` for both servers.
Expected: no differences in the REST API and the server log pages, and no new kinds in the other pages.

- [ ] **Step 3: Try many logs and a large one**

- Start with 5,000 small logs and an empty folder for history files. The home page answers within a second, and stays fast until all logs are ready.
- Copy the log of 34 GB into the folder of a running server. Open that job: the progress page counts up and then shows the job. Pages of other jobs take a few milliseconds meanwhile.
- Send `kill -9` during a conversion and start again. The job is converted again, and no `.inprogress` file stays in the folder for history files.
- Do the same with logs on S3 and on HDFS. Stop S3 for half a minute: the server says so once, and goes on when it is back.
- For about a minute each with three seeds, create, append to, rename, replace and delete logs at random while four clients read pages and REST addresses, and kill the server a few times. No answer has a status of 500 or more. At the end, the server shows the same as a new one with an empty folder for history files.

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "docs: describe the conversion in the background"
```

## Results

Measured at the end of this plan, on one machine with 4 cores. S3 was MinIO, and HDFS had one name node and one data node. Where the code blocks above and the code in the repository differ, the repository counts. The section after this one says why it changed.

With the final program:

| Test | Result |
| --- | --- |
| All tests | 335 pass. One more needs S3 or HDFS, and was run by hand on both before the last fixes. |
| 5,000 logs (548 MB), first start | answers after 0.04 s, all ready after 4.3 s, 80 MB of memory |
| The home page and the list of jobs meanwhile | 1 ms, and 5 to 20 ms |
| The same 5,000 jobs, started again | ready after 0.2 s, 59 MB of memory |
| A log of 34 GB while the server runs | ready after 33 s, 112 MB of memory |
| Pages of another job meanwhile | 1 to 5 ms |
| 19 changes to the logs with both servers running | 17 are the same as Spark 4.4. The other two are the deleted log and the step after it, where Spark has forgotten the job and we have not. |
| Server log page, 95 pages | the same as Spark 4.4 |
| 29,337 REST requests | 3 differences, all of a kind listed in plan 5 |
| Random changes to the logs while 4 clients read, with `kill -9` in between, 2 runs | 203,281 requests. 25 got an error 503, because the server had just started and had not looked at all logs yet. At the end each server showed the same as a new one. |

Shortly before the last fixes, which don't touch the pages of applications or how a log is converted:

| Test | Result |
| --- | --- |
| About 180,000 pages of all sample applications | only differences of the two kinds from the plans before |
| 41,022 REST requests | 3 differences, the same as above |
| History files from the server of plan 6 | all 26 are used as they are |
| 1,000 logs on S3 | ready after 2.4 s, in 2.2 to 3.0 s with the trial code |
| 24 logs on HDFS | ready after 3.5 s. New, growing and renamed logs are picked up. |
| S3 or HDFS away for 30 s, also at the start, and S3 that answers only some requests | reported once, then it goes on. Nothing was converted twice. |
| Two servers that share a folder for history files, 5,000 logs | both show all jobs |
| Three large logs in work, and someone opens a small one | ready after 0.01 s, and 15.3 s with the plan's code |
| 8 logs of 34 GB at once | 626 MB of memory, and the home page takes at most 27 ms |
| 1,000 clients that wait for 1,000 jobs | all get their answer after 5.5 s at the latest |
| Progress page and server log page in Chromium | no errors |

What still differs or is missing, beyond the list before the tasks:

- That list has one mistake: a letter that is cut in two at the start or end of a part of the server log looks the same in Spark. Its last two points have changed too, as the next section says.
- After `kill -9`, the temporary file of a conversion stays for 10 minutes, as another server could be writing it. With history files on S3 or HDFS, temporary files stay there and in the system's temporary folder until someone deletes them.
- While the first look at a slow storage runs, jobs of the Spark plugin appear only at its end. Until then requests for them get an error 503.
- A log with two starts of an application is listed under the first ID until it is converted, and then under the second.
- When a job has a complete file of the plugin and an event log, the log is converted too, though the result isn't shown.
- Amazon's S3, a high-availability HDFS and NFS are not tried yet.

## What the reviews changed

Eight reviews looked at the code. These are the changes against the code blocks above.

Many logs and slow ones:

- A log that someone opens gets a thread of its own when the others are busy, up to 8 conversions at once. The plan had one thread for all of them, so three large logs held up everyone.
- The queue finds a log by its name. With 50,000 logs the plan's code was still busy after 95 s, and now all are ready after 48 s.
- Results that many clients wait for are shown together, at most every 20 ms.
- The first look shows what it knows already while it waits for the rest. Before, the list stayed empty for 40 s when S3 held up some requests.

Storage that fails:

- A storage that fails at the start, or for only some files, no longer makes the server convert logs again whose history files are fine.
- A log is tried once at each look, not again and again while someone waits for it. After failures it rests longer each time.
- Errors that can pass, such as a full disk, missing rights or too many open files, are tried again without a restart. Before, a moment without free files could drop a job from the list.
- The start of a log is read from S3 without the cache. That is a quarter of the bytes, and the pieces of history files stay in memory.

Several servers and crashes:

- Two servers can share a folder for history files. With the plan's code each lost some jobs, because both wrote the same temporary file.
- Left-over files are removed, but none that another server may still be writing.

What people see:

- At most 1,000 REST requests wait, or a quarter of the files that the server may have open. The others get an error 503. The server raises its limit of open files at the start.
- A job whose log was renamed at its end shows its older state until it is converted again. It had an error 503.
- The reason why a log can't be converted is kept for each attempt, and is in the answer of the REST API too.
- A request for an unknown job gets an error 503 until the first look is done, not 404.

The server log page:

- Without `SPARK_LOG_DIR` it always shows the server's own messages. The plan looked into a folder `logs` first, which is often the one with the event logs.
- One bad log can no longer push all other messages out, and a message has only one line.
- An S3 address with a key in it is refused, as everyone who opens the page could read the key.
- A page has at most 1 MB of the log, so that many clients don't fill the memory.
- Only regular files are read, and all parts of a `.gz` file.

What matters for plan 8:

- `tools/compare_live.py`, `tools/compare_api.py` and `tools/compare_pages.py` cover the match run. The three REST differences and the two kinds on the pages belong on the reviewed list.
- Deleting event logs needs a history file that was opened again and checked. The keeper already opens each new file before it shows the job.
