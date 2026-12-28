# Spark Plugin Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A plugin for Spark 4.0 to 4.4 writes our history file while a job runs, so the job needs no event log, and `shs serve` shows the job seconds later.

**Architecture:** The plugin starts our Rust program `shs-writer` next to the driver. It passes every event to Spark's own `EventLoggingListener`, whose output goes to the program instead of a file. So the events have the same form as in an event log, and the program applies the same rules as the converter. Every few seconds it saves what it has, and the server reads that too.

```mermaid
flowchart LR
    subgraph container["Container of the driver"]
        spark["Spark driver<br/>with our plugin"] -- "events, as in an event log" --> writer["shs-writer<br/>(Rust)"]
    end
    writer -- "every 5 s, and at the end" --> files["Shared folder<br/>one folder per job"]
    files -- "looks every 10 s" --> server["shs serve"]
    logs["Event logs of older jobs"] -- "converted once" --> server
```

**Tech Stack:** Rust (edition 2024) with one new crate, `signal-hook`. Scala 2.13 and Maven for the plugin. `cargo-zigbuild` builds the program for Linux on Intel and ARM without any library, so it runs in every image.

**Spec:** [`docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md`](../specs/2026-12-23-fast-spark-history-server-design.md). This plan is step 4 of its build order. Its section "Spark plugin" has changed with this plan: the rules run in our program, not in Spark's listeners.

## Why a program next to the driver

The spec wanted to run Spark's own listeners in the driver. Two things speak against that:

- The rules would be those of the job's Spark version, but the pages are those of 4.4. Between 4.0.5 and 4.4, 21 files with rules and event formats differ, by 1,085 added and 804 removed lines. Older logs go through the rules of 4.4 as well, so with the program a job looks the same whichever way it comes in.
- The listeners would use memory and time of the driver, and each version would need a plugin of its own. Now there is one jar for all versions.

The price is a second process in the container of the driver, of 24 to 58 MB in our tests.

## Global Constraints

- The behavior to match is Spark `branch-4.4` at commit `972cdf7a`.
- The plugin works with Spark 4.0, 4.1, 4.2, 4.3 and 4.4, from one jar.
- "Losing the last few seconds on a crash is accepted."
- A problem with the history file must never stop or fail a job, or hold it up for longer than `spark.fasthistory.stopTimeout`.
- The files hide the same secrets as an event log. Only the owner and group can read them.
- The server never changes or deletes what the plugin wrote.
- "We keep every row and mark the ones Spark would drop."
- License: Apache-2.0. The server still builds without `protoc`, Node, Java or Maven.
- Before each commit: `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass.

## How to read the code blocks

A path marked "(new)" is followed by the whole file. Every other path is followed by a diff against the state after the task before. Save the diff to a file and run `git apply <file>`, or make the edits by hand. `Cargo.lock` is not shown: cargo updates it on the next build, and it is part of the commit of task 2. `plugin/build.sh` and `tools/compare_plugin.sh` must be executable.

The code was tried out as a whole with real Spark versions before this plan was split into tasks. After each task, all tests pass.

## What this plan leaves out

| Plan | Delivers | Done when |
| --- | --- | --- |
| 1 to 5 (done) | File format, the whole replay, the REST API, and all pages of an application | the comparisons find no difference that is not listed |
| 6 (this one) | The Spark plugin for 4.0 to 4.4, and running jobs in the server | its files hold the same data as converted logs |
| 7 | S3 and HDFS for the server and the plugin, conversion in the background, the progress page, new event logs while running, the server log page | the same results from S3 and HDFS as from a disk |
| 8 | Full match run and the targets | 100% match, apart from the reviewed list |

What we measured with the trial code. Each job wrote an event log and used the plugin, and we compared what the server shows for the two:

| Test | Result |
| --- | --- |
| A mixed job on 4.0.5, 4.1.4, 4.2.1, 4.3.0 and 4.4, 4,750 pages each | the same, except for the folder of the logs on the first page |
| REST API for these jobs, 2,746 requests each | the same, except for the values listed below |
| Connect server (2,612 pages) and JDBC/ODBC server (764 pages) of 4.3.0 | the same. The JDBC client ran into its time limit, so this run may have no statements. |
| 40,000 tasks in 14.5 s, twice each: no log, event log, plugin | 14.6 and 14.2 s, 15.2 and 14.3 s, 15.4 and 14.5 s |
| CPU of the driver in these runs | 43.1 and 42.6 s, 46.3 and 43.2 s, 46.7 and 43.8 s |
| CPU and memory of the program in these runs | 0.6 s, 24 to 31 MB, and no lost events |
| 1.4 million tasks at full speed, saved every second | 22 s and 58 MB |
| The Python process killed | a complete file |
| Driver and program killed at once | the last save can be read, and the job shows as incomplete |
| Program killed or halted | the job goes on, and the driver's log says the file is not complete |
| Disk full, folder missing, S3 address, program that can't start | the job goes on, and the driver's log says why |
| A job watched while it ran | it shows up within 10 s, and later as completed |

These runs are on one machine in local mode, so they say nothing yet about a cluster. The ARM program ran in an emulator, not on a real ARM machine.

What differs from an event log of the same job:

- "Last Updated", the name and folder of the log, and the download of the event log, which gives an error 404. There is no event log to download.
- The run time of tasks that had not ended when the job ended. The server counts it up to the last change of the file.

Limits that we accept:

- Only folders on a local or shared disk work. S3 and HDFS come with plan 7.
- The jar has programs for Linux on Intel and ARM. Other systems need `spark.fasthistory.writer`.
- Limits such as `spark.ui.retainedJobs` come from the settings of the job. For event logs they come from the server.
- When a driver and its program are both killed, `app.shs.tmp` and `index.shs` stay as they are. The server reads them like a finished file.
- After an error while writing the history file itself, such as a full disk, the program ends and the rest of the job is missing. Saves that fail are tried again.
- Spark closes plugins before the last listeners. Events that come after that are missing.
- When the events come faster than the program reads them, Spark drops some, as it does for its own event logs. The server then says in its log how many.

## File Structure

| File | Purpose |
| --- | --- |
| `crates/format/src/container.rs` | Changed: a history file can be saved and read while it grows |
| `crates/replay/src/follow.rs` | Reads events as they come, and saves every few seconds |
| `crates/replay/src/state/` | Changed: the state can be copied, so that a save doesn't end it |
| `crates/writer/` | The program `shs-writer` |
| `crates/api/src/library.rs` | Changed: finds the files of the plugin, and opens them again when they change |
| `crates/web/src/server.rs`, `crates/cli/src/main.rs` | Changed: new requests get the newest state |
| `plugin/src/main/scala/org/apache/spark/fasthistory/FastHistoryPlugin.scala` | The class for `spark.plugins`, and the settings |
| `plugin/src/main/scala/org/apache/spark/fasthistory/EventForwarder.scala` | Passes events on to Spark's `EventLoggingListener`, and ends in the right order |
| `plugin/src/main/scala/org/apache/spark/fasthistory/WriterProcess.scala` | Starts the program, shows its messages, and waits for its end |
| `plugin/src/main/scala/org/apache/spark/fasthistory/PipeFileSystem.scala` | Lets Spark write its event log into the program |
| `plugin/pom.xml`, `plugin/build.sh` | Build the programs and the jar |
| `tools/plugin_job.py`, `tools/compare_plugin.sh` | Run a job on several Spark versions and compare the plugin with an event log |

The layout of a job's folder:

| State | Files |
| --- | --- |
| Running, or killed | `app.shs.tmp` with the blocks so far, and `index.shs` with the newest state. Each save replaces `index.shs`. |
| Ended | `app.shs` |

---

### Task 1: A history file that can be read while it is written

**Files:**
- Modify: `crates/format/src/container.rs`
- Modify: `crates/format/tests/container.rs`

**Interfaces:**
- Consumes: `Writer` and `Reader` as they are
- Produces: `Writer::save(&mut self) -> Result<Writer>`, a writer whose `finish` makes the folder readable as it is now; `PART_NAME`, `INDEX_NAME` in `shs_format::container`; `Reader::open` also opens a folder that has only `app.shs.tmp` and `index.shs`

- [ ] **Step 1: Write the tests**

`crates/format/tests/container.rs`:

````diff
--- a/crates/format/tests/container.rs
+++ b/crates/format/tests/container.rs
@@ -96,3 +96,52 @@ fn a_reader_keeps_no_file_open() {
     });
     assert_eq!(open.collect::<Vec<_>>(), Vec::<std::path::PathBuf>::new());
 }
+
+#[test]
+fn what_was_saved_can_be_read_while_the_writer_goes_on() {
+    let dir = tempfile::tempdir().unwrap();
+    let read = |reader: &Reader, stage| reader.read(BlockKind::Tasks, stage, 0).unwrap();
+    let app = |reader: &Reader| reader.read(BlockKind::App, 0, 0).unwrap().unwrap();
+    let save = |writer: &mut Writer, text: &[u8]| {
+        let mut save = writer.save().unwrap();
+        assert_eq!(save.read(BlockKind::Tasks, 1, 0).unwrap().unwrap(), b"stage 1");
+        save.add(BlockKind::App, 0, 0, text).unwrap();
+        assert_eq!(save.read(BlockKind::App, 0, 0).unwrap().unwrap(), text);
+        save.finish().unwrap();
+        Reader::open(dir.path()).unwrap()
+    };
+    let mut writer = Writer::create(dir.path()).unwrap();
+    writer.add(BlockKind::Tasks, 1, 0, b"stage 1").unwrap();
+    let first = save(&mut writer, b"running");
+    writer.add(BlockKind::Tasks, 2, 0, b"stage 2").unwrap();
+    let second = save(&mut writer, b"still running");
+    writer.add(BlockKind::App, 0, 0, b"done").unwrap();
+    writer.finish().unwrap();
+
+    // Those who opened it before still see the same.
+    assert_eq!((app(&first), read(&first, 2)), (b"running".to_vec(), None));
+    assert_eq!(app(&second), b"still running");
+    for reader in [&first, &second, &Reader::open(dir.path()).unwrap()] {
+        assert_eq!(read(reader, 1).unwrap(), b"stage 1");
+    }
+    assert_eq!(app(&Reader::open(dir.path()).unwrap()), b"done");
+    let names = fs::read_dir(dir.path()).unwrap().map(|entry| entry.unwrap().file_name());
+    assert_eq!(names.collect::<Vec<_>>(), ["app.shs"]);
+}
+
+#[test]
+fn what_was_saved_stays_when_the_writer_is_gone() {
+    let dir = tempfile::tempdir().unwrap();
+    let mut writer = Writer::create(dir.path()).unwrap();
+    writer.add(BlockKind::Tasks, 1, 0, b"stage 1").unwrap();
+    writer.save().unwrap().finish().unwrap();
+    drop(writer.save().unwrap()); // one that failed
+    drop(writer);
+    let reader = Reader::open(dir.path()).unwrap();
+    assert_eq!(reader.read(BlockKind::Tasks, 1, 0).unwrap().unwrap(), b"stage 1");
+
+    let part = fs::OpenOptions::new().write(true).open(dir.path().join("app.shs.tmp")).unwrap();
+    part.set_len(8).unwrap();
+    let error = Reader::open(dir.path()).err().unwrap().to_string();
+    assert!(error.contains("damaged index"), "{error}");
+}
````

- [ ] **Step 2: See them fail**

Run: `cargo test -p shs-format --test container`
Expected: it doesn't compile, because `Writer` has no `save`

- [ ] **Step 3: Write the code**

`crates/format/src/container.rs`:

````diff
--- a/crates/format/src/container.rs
+++ b/crates/format/src/container.rs
@@ -4,9 +4,9 @@ use anyhow::{Context, Result, bail, ensure};
 use prost::Message;
 use std::cell::RefCell;
 use std::collections::HashMap;
-use std::fs::File;
-use std::io::{BufWriter, Write};
-use std::os::unix::fs::FileExt;
+use std::fs::{File, Permissions};
+use std::io::{BufWriter, ErrorKind, Write};
+use std::os::unix::fs::{FileExt, PermissionsExt};
 use std::path::{Path, PathBuf};
 use zstd::bulk::{Compressor, Decompressor};
 
@@ -15,6 +15,11 @@ pub const VERSION: u16 = 4;
 const HEADER_LEN: u64 = 6;
 const TRAILER_LEN: u64 = 12;
 pub const FILE_NAME: &str = "app.shs";
+/// `app.shs` while it is written.
+pub const PART_NAME: &str = "app.shs.tmp";
+/// What `app.shs.tmp` lacks to be read while the application runs, or after it was killed.
+pub const INDEX_NAME: &str = "index.shs";
+const INDEX_TEMP_NAME: &str = "index.shs.tmp";
 const ZSTD_LEVEL: i32 = 3;
 
 #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
@@ -53,22 +58,27 @@ pub fn progress_id(query: u32, block: u32) -> i64 {
 }
 
 /// Writes one `app.shs`. The file only appears under its real name after `finish`. Without that,
-/// nothing is left of it.
+/// nothing is left of it, unless `save` was used.
 /// Only one writer may use a folder at a time.
 pub struct Writer {
     out: BufWriter<File>,
-    temp: PathBuf,
-    target: PathBuf,
+    /// Where `out` is among the files of the index.
+    file: u32,
+    name: &'static str,
+    dir: PathBuf,
     offset: u64,
     blocks: HashMap<(u32, u64, u64), BlockRef>,
-    finished: bool,
+    /// What blocks before those in `out` are read from.
+    part: Option<File>,
+    /// Leaves the file there when the writer goes away without `finish`.
+    keep: bool,
 }
 
 impl Drop for Writer {
     fn drop(&mut self) {
-        if !self.finished {
+        if !self.keep {
             // There may be an error to report already, and the next writer starts the file over.
-            let _ = std::fs::remove_file(&self.temp);
+            let _ = std::fs::remove_file(self.dir.join(self.name));
         }
     }
 }
@@ -76,28 +86,45 @@ impl Drop for Writer {
 impl Writer {
     pub fn create(dir: &Path) -> Result<Self> {
         std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
-        let temp = dir.join(format!("{FILE_NAME}.tmp"));
-        let mut out = BufWriter::new(
-            File::options()
-                .read(true)
-                .write(true)
-                .create(true)
-                .truncate(true)
-                .open(&temp)
-                .with_context(|| format!("create {}", temp.display()))?,
-        );
+        Self::start(dir, PART_NAME)
+    }
+
+    fn start(dir: &Path, name: &'static str) -> Result<Self> {
+        let path = dir.join(name);
+        let mut options = File::options();
+        options.read(true).write(true).create(true).truncate(true);
+        let file = options.open(&path).with_context(|| format!("create {}", path.display()))?;
+        // As Spark does for event logs, whatever the umask is. Not every disk can do it.
+        let _ = file.set_permissions(Permissions::from_mode(0o660));
+        let mut out = BufWriter::new(file);
         out.write_all(MAGIC)?;
         out.write_all(&VERSION.to_le_bytes())?;
         Ok(Self {
             out,
-            temp,
-            target: dir.join(FILE_NAME),
+            file: 0,
+            name,
+            dir: dir.to_owned(),
             offset: HEADER_LEN,
             blocks: HashMap::new(),
-            finished: false,
+            part: None,
+            keep: false,
         })
     }
 
+    /// A writer for what the application has at this moment. Its `finish` makes the folder readable
+    /// while this writer goes on. The blocks written so far stay where they are, and the new ones go
+    /// into `index.shs`, which replaces the one from the last time.
+    pub fn save(&mut self) -> Result<Self> {
+        self.out.flush()?;
+        self.out.get_ref().sync_data()?;
+        self.keep = true;
+        let mut save = Self::start(&self.dir, INDEX_TEMP_NAME)?;
+        save.file = 1;
+        save.blocks = self.blocks.clone();
+        save.part = Some(self.out.get_ref().try_clone()?);
+        Ok(save)
+    }
+
     pub fn add(&mut self, kind: BlockKind, key_a: u64, key_b: u64, bytes: &[u8]) -> Result<()> {
         ensure!(
             !self.blocks.contains_key(&(kind as u32, key_a, key_b)),
@@ -126,7 +153,7 @@ impl Writer {
                 kind: kind as u32,
                 key_a,
                 key_b,
-                file: 0,
+                file: self.file,
                 offset: self.offset,
                 len: bytes.len() as u64,
                 crc32c,
@@ -140,16 +167,27 @@ impl Writer {
     /// Reads back a block added earlier.
     pub fn read(&mut self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<Vec<u8>>> {
         let Some(block) = self.blocks.get(&(kind as u32, key_a, key_b)) else { return Ok(None) };
-        self.out.flush()?;
+        let file = match &self.part {
+            Some(part) if block.file != self.file => part,
+            _ => {
+                self.out.flush()?;
+                self.out.get_ref()
+            }
+        };
         let mut bytes = vec![0; block.len as usize];
-        self.out.get_ref().read_exact_at(&mut bytes, block.offset)?;
+        file.read_exact_at(&mut bytes, block.offset)?;
         Ok(Some(bytes))
     }
 
     pub fn finish(mut self) -> Result<()> {
         let mut blocks: Vec<_> = std::mem::take(&mut self.blocks).into_values().collect();
-        blocks.sort_unstable_by_key(|block| block.offset);
-        let index = Index { files: vec![FILE_NAME.into()], blocks }.encode_to_vec();
+        blocks.sort_unstable_by_key(|block| (block.file, block.offset));
+        let saved = self.file == 1;
+        let files = match saved {
+            true => vec![PART_NAME.into(), INDEX_NAME.into()],
+            false => vec![FILE_NAME.into()],
+        };
+        let index = Index { files, blocks }.encode_to_vec();
         let index_len = u32::try_from(index.len()).context("the index is over 4 GiB")?;
         self.out.write_all(&index)?;
         self.out.write_all(&index_len.to_le_bytes())?;
@@ -157,56 +195,63 @@ impl Writer {
         self.out.write_all(MAGIC)?;
         self.out.flush()?;
         self.out.get_ref().sync_all()?;
-        std::fs::rename(&self.temp, &self.target)?;
-        self.finished = true;
+        let target = self.dir.join(if saved { INDEX_NAME } else { FILE_NAME });
+        std::fs::rename(self.dir.join(self.name), target)?;
+        self.keep = true;
+        if !saved {
+            // From when the application was running, if it was saved then.
+            let _ = std::fs::remove_file(self.dir.join(INDEX_NAME));
+        }
         Ok(())
     }
 }
 
-/// Reads single blocks by key. Opening reads only the index. The file is opened again for each
-/// read, because a server can have more readers than it may have open files.
+/// Reads single blocks by key. Opening reads only the index.
 pub struct Reader {
     path: PathBuf,
+    /// The files of an application that was saved while it ran. They stay open, because the writer
+    /// replaces them. `app.shs` is opened again for each read, because a server can have more
+    /// readers than it may have open files.
+    saved: Option<[File; 2]>,
     blocks: HashMap<(u32, u64, u64), BlockRef>,
 }
 
 impl Reader {
+    /// Opens `app.shs`, or what was saved while the application ran.
     pub fn open(dir: &Path) -> Result<Self> {
         let path = dir.join(FILE_NAME);
-        let file = File::open(&path).with_context(|| format!("open {}", path.display()))?;
-        let size = file.metadata()?.len();
-        ensure!(size >= HEADER_LEN + TRAILER_LEN, "{} is too short", path.display());
-
-        let mut header = [0; HEADER_LEN as usize];
-        file.read_exact_at(&mut header, 0)?;
-        ensure!(&header[..4] == MAGIC, "{} is not a history file", path.display());
-        let version = u16::from_le_bytes([header[4], header[5]]);
-        if version != VERSION {
-            bail!("{} has format version {version}, this server reads {VERSION}", path.display());
+        match File::open(&path) {
+            Err(error) if error.kind() == ErrorKind::NotFound && dir.join(INDEX_NAME).exists() => {
+                // The part first: if the application ends now, its new name makes this fail.
+                let part_path = dir.join(PART_NAME);
+                let part = File::open(&part_path)
+                    .with_context(|| format!("open {}", part_path.display()))?;
+                let path = dir.join(INDEX_NAME);
+                let file = File::open(&path).with_context(|| format!("open {}", path.display()))?;
+                let sizes = [part.metadata()?.len(), file.metadata()?.len()];
+                let blocks = read_index(&file, &path, &sizes)?;
+                Ok(Self { path, saved: Some([part, file]), blocks })
+            }
+            file => {
+                let file = file.with_context(|| format!("open {}", path.display()))?;
+                let blocks = read_index(&file, &path, &[file.metadata()?.len()])?;
+                Ok(Self { path, saved: None, blocks })
+            }
         }
-
-        let mut trailer = [0; TRAILER_LEN as usize];
-        file.read_exact_at(&mut trailer, size - TRAILER_LEN)?;
-        ensure!(&trailer[8..] == MAGIC, "{} is incomplete", path.display());
-        let len = u32::from_le_bytes(trailer[..4].try_into()?) as u64;
-        let crc = u32::from_le_bytes(trailer[4..8].try_into()?);
-        ensure!(len <= size - HEADER_LEN - TRAILER_LEN, "{} has a damaged index", path.display());
-        let mut index = vec![0; len as usize];
-        file.read_exact_at(&mut index, size - TRAILER_LEN - len)?;
-        ensure!(crc32c::crc32c(&index) == crc, "{} has a damaged index", path.display());
-
-        let index = Index::decode(index.as_slice())?;
-        let fits = |b: &BlockRef| b.offset.checked_add(b.len).is_some_and(|end| end <= size);
-        ensure!(index.blocks.iter().all(fits), "{} has a damaged index", path.display());
-        let blocks = index.blocks.into_iter().map(|b| ((b.kind, b.key_a, b.key_b), b)).collect();
-        Ok(Self { path, blocks })
     }
 
     /// Returns `None` when the job has no such block.
     pub fn read(&self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<Vec<u8>>> {
         let Some(block) = self.blocks.get(&(kind as u32, key_a, key_b)) else { return Ok(None) };
-        let file =
-            File::open(&self.path).with_context(|| format!("open {}", self.path.display()))?;
+        let opened;
+        let file = match &self.saved {
+            Some(files) => &files[block.file as usize],
+            None => {
+                opened = File::open(&self.path)
+                    .with_context(|| format!("open {}", self.path.display()))?;
+                &opened
+            }
+        };
         let mut bytes = vec![0; block.len as usize];
         file.read_exact_at(&mut bytes, block.offset)?;
         ensure!(
@@ -237,8 +282,8 @@ impl Reader {
         let mut places: Vec<_> = (ids.iter().enumerate())
             .filter_map(|(at, id)| Some((self.blocks.get(&(kind as u32, *id as u64, 0))?, at)))
             .collect();
-        places.sort_unstable_by_key(|(block, at)| (block.offset, *at));
-        for places in places.chunk_by(|a, b| a.0.offset == b.0.offset) {
+        places.sort_unstable_by_key(|(block, at)| (block.file, block.offset, *at));
+        for places in places.chunk_by(|a, b| (a.0.file, a.0.offset) == (b.0.file, b.0.offset)) {
             let block: SharedBlock =
                 self.message(kind, ids[places[0].1] as u64, 0)?.unwrap_or_default();
             for (_, at) in places {
@@ -250,6 +295,42 @@ impl Reader {
     }
 }
 
+/// Reads the index at the end of `file`, the last of the files that it is for.
+fn read_index(
+    file: &File,
+    path: &Path,
+    sizes: &[u64],
+) -> Result<HashMap<(u32, u64, u64), BlockRef>> {
+    let size = sizes[sizes.len() - 1];
+    ensure!(size >= HEADER_LEN + TRAILER_LEN, "{} is too short", path.display());
+
+    let mut header = [0; HEADER_LEN as usize];
+    file.read_exact_at(&mut header, 0)?;
+    ensure!(&header[..4] == MAGIC, "{} is not a history file", path.display());
+    let version = u16::from_le_bytes([header[4], header[5]]);
+    if version != VERSION {
+        bail!("{} has format version {version}, this server reads {VERSION}", path.display());
+    }
+
+    let mut trailer = [0; TRAILER_LEN as usize];
+    file.read_exact_at(&mut trailer, size - TRAILER_LEN)?;
+    ensure!(&trailer[8..] == MAGIC, "{} is incomplete", path.display());
+    let len = u32::from_le_bytes(trailer[..4].try_into()?) as u64;
+    let crc = u32::from_le_bytes(trailer[4..8].try_into()?);
+    ensure!(len <= size - HEADER_LEN - TRAILER_LEN, "{} has a damaged index", path.display());
+    let mut index = vec![0; len as usize];
+    file.read_exact_at(&mut index, size - TRAILER_LEN - len)?;
+    ensure!(crc32c::crc32c(&index) == crc, "{} has a damaged index", path.display());
+
+    let index = Index::decode(index.as_slice())?;
+    let fits = |block: &BlockRef| {
+        let end = block.offset.checked_add(block.len);
+        sizes.get(block.file as usize).zip(end).is_some_and(|(size, end)| end <= *size)
+    };
+    ensure!(index.blocks.iter().all(fits), "{} has a damaged index", path.display());
+    Ok(index.blocks.into_iter().map(|b| ((b.kind, b.key_a, b.key_b), b)).collect())
+}
+
 thread_local! {
     // Kept, as setting one up takes longer than its work on a column of a small stage.
     static COMPRESSOR: RefCell<Compressor<'static>> =
````

- [ ] **Step 4: Run `cargo test --workspace`**

Expected: PASS, 199 tests. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(format): read a history file while it is written"
```


### Task 2: A program that follows the events of a running job

**Files:**
- Modify: `Cargo.toml`
- Modify: `crates/format/proto/history.proto`
- Modify: `crates/replay/src/accumulables.rs`
- Modify: `crates/replay/src/convert.rs`
- Modify: `crates/replay/src/events.rs`
- Create: `crates/replay/src/follow.rs`
- Modify: `crates/replay/src/lib.rs`
- Modify: `crates/replay/src/scala_order.rs`
- Modify: `crates/replay/src/state/clients.rs`
- Modify: `crates/replay/src/state/executors.rs`
- Modify: `crates/replay/src/state/kept.rs`
- Modify: `crates/replay/src/state/mod.rs`
- Modify: `crates/replay/src/state/plan.rs`
- Modify: `crates/replay/src/state/rdd_graph.rs`
- Modify: `crates/replay/src/state/shared.rs`
- Modify: `crates/replay/src/state/sql.rs`
- Modify: `crates/replay/src/state/stages.rs`
- Modify: `crates/replay/src/state/storage.rs`
- Modify: `crates/replay/src/state/streaming.rs`
- Modify: `crates/replay/src/state/tasks.rs`
- Create: `crates/replay/tests/follow.rs`
- Create: `crates/writer/Cargo.toml`
- Create: `crates/writer/src/main.rs`
- Create: `crates/writer/tests/program.rs`

**Interfaces:**
- Consumes: `Writer::save` of task 1
- Produces: `State::live(limits)`, `State::apply(event, &mut Writer)`, `State::finish(self, Writer)`, `State: Clone`, `State::has_app`; `follow(input, dir, limits, interval, report)`; the program `shs-writer <folder> [<setting>=<value>]...`; the event `SparkFastHistoryEnd` with `Dropped Events`; `App.dropped_events`

- [ ] **Step 1: Write the tests**

`crates/replay/tests/follow.rs` (new):

````rust
//! Events that come in while the application runs. The end result must be that of its event log.
mod common;
use common::*;
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::{App, Jobs, Stages};
use shs_replay::follow::follow;
use shs_replay::limits::Limits;
use std::io::{PipeWriter, Write, pipe};
use std::path::{Path, PathBuf};
use std::thread::{JoinHandle, sleep};
use std::time::{Duration, Instant};

/// Follows what is written to the pipe. Returns the problems at the end.
fn start(dir: &Path, interval: Duration) -> (PipeWriter, JoinHandle<Vec<String>>) {
    let (input, output) = pipe().unwrap();
    let dir: PathBuf = dir.to_owned();
    let work = move || {
        let mut problems = Vec::new();
        let report = |problem: &str| problems.push(problem.to_owned());
        follow(input, &dir, &Limits::default(), interval, report).unwrap();
        problems
    };
    (output, std::thread::spawn(work))
}

fn app(dir: &Path) -> Option<App> {
    Reader::open(dir).ok()?.message(BlockKind::App, 0, 0).unwrap()
}

fn events() -> Vec<String> {
    vec![
        app_start(),
        job_start(0, &[0]),
        stage_start(0, ""),
        task_start(0, 0),
        task_start(0, 1),
        task_end(0, 0),
        task_end(0, 1),
        stage_end(0),
        job_end(0),
        app_end(),
    ]
}

#[test]
fn the_file_has_the_same_as_that_of_the_event_log() {
    let dir = tempfile::tempdir().unwrap();
    let (mut output, work) = start(dir.path(), Duration::from_millis(1));
    let events = events();
    for part in (events.join("\n") + "\n").as_bytes().chunks(150) {
        output.write_all(part).unwrap(); // lines come in pieces
        sleep(Duration::from_millis(3));
    }
    writeln!(output, r#"{{"Event":"SparkFastHistoryEnd","Dropped Events":3}}"#).unwrap();
    drop(output);
    assert_eq!(work.join().unwrap(), [""; 0]);

    let (log, ours) = (history(&events), Reader::open(dir.path()).unwrap());
    let info = app(dir.path()).unwrap();
    assert_eq!((info.completed, info.duration, info.dropped_events), (true, 39, 3));
    assert_eq!(info.last_updated, info.log_modified);
    let jobs: Jobs = ours.message(BlockKind::Jobs, 0, 0).unwrap().unwrap();
    assert_eq!(jobs, log.message(BlockKind::Jobs));
    let stages: Stages = ours.message(BlockKind::Stages, 0, 0).unwrap().unwrap();
    assert_eq!(stages, log.message(BlockKind::Stages));
    for kind in [BlockKind::Tasks, BlockKind::StageDetail] {
        assert_eq!(ours.read(kind, 0, 0).unwrap(), log.reader.read(kind, 0, 0).unwrap());
    }
}

#[test]
fn a_running_application_is_saved_also_when_nothing_more_comes() {
    let dir = tempfile::tempdir().unwrap();
    let (mut output, work) = start(dir.path(), Duration::from_millis(50));
    writeln!(output, "{}", events()[..5].join("\n")).unwrap();
    let start = Instant::now();
    while app(dir.path()).is_none() {
        assert!(start.elapsed() < Duration::from_secs(20), "nothing was saved");
        sleep(Duration::from_millis(5));
    }
    let reader = Reader::open(dir.path()).unwrap();
    assert!(!app(dir.path()).unwrap().completed);
    let stages: Stages = reader.message(BlockKind::Stages, 0, 0).unwrap().unwrap();
    assert_eq!(stages.stages[0].num_active_tasks, 2);

    // Spark was killed in the middle of a line.
    write!(output, "{}\n{{\"Event\":\"Spark", events()[5]).unwrap();
    drop(output);
    assert_eq!(work.join().unwrap(), [""; 0]);
    assert!(!app(dir.path()).unwrap().completed);
    assert!(dir.path().join("app.shs").exists() && !dir.path().join("index.shs").exists());
}

#[test]
fn nothing_after_a_bad_event_counts_but_the_end() {
    let dir = tempfile::tempdir().unwrap();
    let (mut output, work) = start(dir.path(), Duration::from_secs(60));
    let bad = r#"{"Event":"SparkListenerJobStart","Job ID":"x"}"#;
    writeln!(output, "{}\n{bad}\n{}", app_start(), job_start(1, &[1])).unwrap();
    sleep(Duration::from_millis(20));
    writeln!(output, "{}", app_end()).unwrap();
    drop(output);
    let problems = work.join().unwrap();
    assert!(problems.len() == 1 && problems[0].contains("ignored"), "{problems:?}");
    let info = app(dir.path()).unwrap();
    assert_eq!((info.completed, info.end_not_replayed, info.end_time), (true, true, 40));
}
````

`crates/writer/tests/program.rs` (new):

````rust
//! The program as the plugin starts it.
use std::io::Write;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

const START: &str = r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"app","Timestamp":1,"User":"u"}"#;
const END: &str = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":9}"#;

fn start(dir: &Path, settings: &[&str]) -> Child {
    let mut command = Command::new(env!("CARGO_BIN_EXE_shs-writer"));
    command.arg(dir.join("app")).args(settings);
    command.stdin(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap()
}

/// YARN sends SIGTERM to all programs of a container, and Spark still writes events after that.
#[test]
fn only_the_end_of_the_events_stops_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut program = start(dir.path(), &["spark.fasthistory.saveSeconds=1"]);
    let mut input = program.stdin.take().unwrap();
    writeln!(input, "{START}").unwrap();
    let saved = dir.path().join("app/index.shs");
    for _ in 0..200 {
        if !saved.exists() {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    assert!(saved.exists());
    for signal in ["-TERM", "-INT", "-HUP"] {
        let id = program.id().to_string();
        assert!(Command::new("kill").args([signal, &id]).status().unwrap().success());
    }
    writeln!(input, "{END}").unwrap();
    drop(input);
    assert!(program.wait().unwrap().success());
    assert!(dir.path().join("app/app.shs").exists() && !saved.exists());
}

#[test]
fn says_what_is_wrong() {
    let dir = tempfile::tempdir().unwrap();
    for (setting, problem) in [
        ("spark.ui.retainedJobs=1", "the log has no application start"),
        ("spark.ui.retainedJobs=many", "spark.ui.retainedJobs is \"many\""),
    ] {
        let output = start(dir.path(), &[setting]).wait_with_output().unwrap(); // without events
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(!output.status.success() && text.contains(problem), "{text}");
    }
}
````

- [ ] **Step 2: See them fail**

Run: `cargo test -p shs-replay --test follow`
Expected: it doesn't compile, because there is no `shs_replay::follow`. The tests of `shs-writer` need its other files first.

- [ ] **Step 3: Write the code**

`Cargo.toml`:

````diff
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -1,6 +1,6 @@
 [workspace]
 resolver = "3"
-members = ["crates/format", "crates/replay", "crates/api", "crates/web", "crates/cli"]
+members = ["crates/format", "crates/replay", "crates/api", "crates/web", "crates/writer", "crates/cli"]
 
 [workspace.package]
 version = "0.1.0"
@@ -31,6 +31,7 @@ roxmltree = "0.21"
 serde = { version = "1", features = ["derive"] }
 serde_json = { version = "1", features = ["float_roundtrip", "raw_value", "unbounded_depth"] }
 serde_stacker = "0.1"
+signal-hook = "0.4"
 snap = "1"
 tempfile = "3"
 tokio-stream = "0.1"
````

`crates/format/proto/history.proto`:

````diff
--- a/crates/format/proto/history.proto
+++ b/crates/format/proto/history.proto
@@ -74,6 +74,8 @@ message App {
   // With the dropped ones.
   int32 succeeded_jobs = 14;
   int32 completed_stages = 15;
+  // How many events Spark dropped before our plugin got them, because its queue was full.
+  int64 dropped_events = 19;
 }
 
 message Jobs {
````

`crates/replay/src/accumulables.rs`:

````diff
--- a/crates/replay/src/accumulables.rs
+++ b/crates/replay/src/accumulables.rs
@@ -5,7 +5,7 @@ use serde_json::value::RawValue;
 use shs_format::proto::AccumulableInfo;
 use std::borrow::Cow;
 
-#[derive(Debug, Default)]
+#[derive(Debug, Default, Clone)]
 pub struct Accumulables {
     pub user: Vec<AccumulableInfo>,
     /// The new value of each, for the metrics of SQL queries. `None` when it is not a number.
````

`crates/replay/src/convert.rs`:

````diff
--- a/crates/replay/src/convert.rs
+++ b/crates/replay/src/convert.rs
@@ -32,14 +32,15 @@ pub struct Stats {
 }
 
 /// Whole lines from one log file.
-struct Chunk {
-    path: Arc<PathBuf>,
-    text: Vec<u8>,
+pub(crate) struct Chunk {
+    pub path: Arc<PathBuf>,
+    pub text: Vec<u8>,
 }
 
 /// A reader, the parsers and this thread each work ahead of the next, a few chunks at most.
 pub fn convert(log: &EventLog, out_dir: &Path, limits: &Limits) -> Result<Stats> {
-    let mut state = State::new(Writer::create(out_dir)?, log, limits.clone());
+    let mut writer = Writer::create(out_dir)?;
+    let mut state = State::new(log, limits.clone());
     let mut stats = Stats::default();
     let threads = rayon::current_num_threads();
     let (send_chunk, chunks) = sync_channel::<Result<Chunk>>(threads);
@@ -92,7 +93,7 @@ pub fn convert(log: &EventLog, out_dir: &Path, limits: &Limits) -> Result<Stats>
                 stats.bytes += chunk.bytes;
                 stats.events += chunk.events.len() as u64;
                 for event in chunk.events {
-                    state.apply(event)?;
+                    state.apply(event, &mut writer)?;
                 }
                 if let Some(problem) = chunk.problem {
                     let line = lines_before + chunk.lines + 1;
@@ -119,7 +120,7 @@ pub fn convert(log: &EventLog, out_dir: &Path, limits: &Limits) -> Result<Stats>
     {
         state.listed_end(end);
     }
-    stats.tasks = state.finish().map_err(|error| match &stats.stopped {
+    stats.tasks = state.finish(writer).map_err(|error| match &stats.stopped {
         Some(stopped) => error.context(stopped.clone()),
         None => error,
     })?;
@@ -183,21 +184,21 @@ fn read_file(path: &Path, cut_off_is_end: bool, send: &SyncSender<Result<Chunk>>
     }
 }
 
-struct Parsed {
+pub(crate) struct Parsed {
     path: Arc<PathBuf>,
     bytes: u64,
-    events: Vec<Event>,
+    pub events: Vec<Event>,
     /// All lines, or how many come before the problem.
     lines: usize,
-    problem: Option<Problem>,
+    pub problem: Option<Problem>,
 }
 
-struct Problem {
-    error: anyhow::Error,
-    kind: Kind,
+pub(crate) struct Problem {
+    pub error: anyhow::Error,
+    pub kind: Kind,
 }
 
-enum Kind {
+pub(crate) enum Kind {
     /// Not JSON.
     Broken,
     /// Not JSON, but nothing follows it in this chunk.
@@ -206,7 +207,7 @@ enum Kind {
     Unexpected,
 }
 
-fn parse_chunk(chunk: Chunk) -> Parsed {
+pub(crate) fn parse_chunk(chunk: Chunk) -> Parsed {
     let bytes = chunk.text.len() as u64;
     let mut parsed =
         Parsed { path: chunk.path, bytes, events: Vec::new(), lines: 0, problem: None };
````

`crates/replay/src/events.rs`:

````diff
--- a/crates/replay/src/events.rs
+++ b/crates/replay/src/events.rs
@@ -82,6 +82,8 @@ impl<'de, T: Deserialize<'de>> Deserialize<'de> for Entries<T> {
 #[derive(Debug)]
 pub enum Event {
     LogStart(LogStart),
+    /// The last thing that our plugin writes.
+    WriterEnd(WriterEnd),
     AppStart(AppStart),
     AppEnd(AppEnd),
     Environment(Box<EnvironmentUpdate>),
@@ -114,6 +116,13 @@ pub enum Event {
     Client(Server, ClientStep, Box<ClientEvent>),
 }
 
+#[derive(Debug, Deserialize)]
+pub struct WriterEnd {
+    /// How many events Spark's queue had no room for.
+    #[serde(rename = "Dropped Events")]
+    pub dropped: i64,
+}
+
 #[derive(Debug, Deserialize)]
 pub struct LogStart {
     #[serde(rename = "Spark Version")]
@@ -468,7 +477,7 @@ pub struct StageCompleted {
     pub info: StageInfo,
 }
 
-#[derive(Debug, Default, Deserialize)]
+#[derive(Debug, Default, Deserialize, Clone)]
 pub struct StageInfo {
     #[serde(rename = "Stage ID")]
     pub id: i32,
@@ -498,7 +507,7 @@ pub struct StageInfo {
     pub profile: Option<i32>,
 }
 
-#[derive(Debug, Deserialize)]
+#[derive(Debug, Deserialize, Clone)]
 pub struct RddInfo {
     #[serde(rename = "RDD ID")]
     pub id: i32,
@@ -522,7 +531,7 @@ pub struct RddInfo {
 }
 
 /// The operation that made an RDD, or one around it.
-#[derive(Debug, Default)]
+#[derive(Debug, Default, Clone)]
 pub struct Scope {
     pub id: String,
     pub name: String,
@@ -673,7 +682,7 @@ pub struct TaskEnd {
     pub metrics: Metrics,
 }
 
-#[derive(Debug, Deserialize)]
+#[derive(Debug, Deserialize, Clone)]
 pub struct TaskInfo {
     #[serde(rename = "Task ID")]
     pub id: i64,
@@ -1009,6 +1018,9 @@ fn parse_known(line: &str) -> Result<Option<Event>> {
             Ok(None)
         };
     }
+    if name == "SparkFastHistoryEnd" {
+        return Ok(Some(Event::WriterEnd(read(line)?)));
+    }
     // Newer events have the full class name.
     let name = name.strip_prefix("org.apache.spark.scheduler.").unwrap_or(&name);
     let Some(name) = name.strip_prefix("SparkListener") else { return Ok(None) };
````

`crates/replay/src/follow.rs` (new):

````rust
//! Turns the events of a running application into a history file, as they come from our plugin.
use crate::convert::{Chunk, Kind, parse_chunk};
use crate::events::{Event, parse};
use crate::limits::Limits;
use crate::state::State;
use anyhow::{Context, Result};
use shs_format::container::Writer;
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::time::{Duration, Instant};

const READ_BYTES: usize = 1 << 20;
/// How many reads may wait. When the disk is slow, Spark's queue of events fills up behind them.
const WAITING: usize = 16;
/// Saving takes at most this part of the time, so that a large application is saved less often.
const SAVE_SHARE: u32 = 20;
const APP_END: &str = "{\"Event\":\"SparkListenerApplicationEnd\"";

/// Reads events until the end of `input`, and writes the history file in `dir`. Until then, what
/// came in is saved every `interval`, so that a server can show the application, and so that not
/// much is lost when this program is killed. `report` is told what went wrong but didn't end it.
pub fn follow(
    input: impl Read + Send + 'static,
    dir: &Path,
    limits: &Limits,
    interval: Duration,
    mut report: impl FnMut(&str),
) -> Result<()> {
    let mut writer = Writer::create(dir)?;
    let mut state = State::live(limits.clone());
    let (send, lines) = sync_channel(WAITING);
    std::thread::spawn(move || read_lines(input, &send));

    let path = Arc::new(PathBuf::from("the events"));
    let mut save_at = Instant::now() + interval;
    let (mut changed, mut stopped) = (false, false);
    while let Some(text) = next(&lines, changed.then_some(save_at)) {
        let text = text?;
        if !text.is_empty() {
            changed = true;
            if stopped {
                listed_end(&text, &mut state);
            } else {
                let cut_off = !text.ends_with(b"\n");
                let parsed = parse_chunk(Chunk { path: path.clone(), text });
                for event in parsed.events {
                    state.apply(event, &mut writer)?;
                }
                if let Some(problem) = parsed.problem {
                    // As the last line is when Spark was killed.
                    if !(cut_off && matches!(problem.kind, Kind::BrokenEnd)) {
                        report(&format!("the other events are ignored: {:#}", problem.error));
                    }
                    stopped = true;
                }
            }
        }
        if changed && Instant::now() >= save_at && state.has_app() {
            let start = Instant::now();
            if let Err(error) = writer.save().and_then(|save| state.clone().finish(save)) {
                report(&format!("could not save, will try again: {error:#}"));
            }
            save_at = Instant::now() + interval.max(start.elapsed() * SAVE_SHARE);
            changed = false;
        }
    }
    state.finish(writer).map(drop)
}

/// The next lines, or none of them when it is time to save. `None` at the end.
fn next(lines: &Receiver<Result<Vec<u8>>>, save_at: Option<Instant>) -> Option<Result<Vec<u8>>> {
    let Some(save_at) = save_at else { return lines.recv().ok() };
    match lines.recv_timeout(save_at.saturating_duration_since(Instant::now())) {
        Ok(text) => Some(text),
        Err(RecvTimeoutError::Timeout) => Some(Ok(Vec::new())),
        Err(RecvTimeoutError::Disconnected) => None,
    }
}

/// After an event that can't be read, Spark's list of applications still knows the end.
fn listed_end(text: &[u8], state: &mut State) {
    for line in String::from_utf8_lossy(text).lines().filter(|line| line.starts_with(APP_END)) {
        if let Ok(Some(Event::AppEnd(end))) = parse(line) {
            state.listed_end(end);
        }
    }
}

/// Sends whole lines as soon as they are there.
fn read_lines(mut input: impl Read, send: &SyncSender<Result<Vec<u8>>>) {
    let mut text = Vec::new();
    let mut buffer = vec![0; READ_BYTES];
    loop {
        let read = match input.read(&mut buffer) {
            Ok(read) => read,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => {
                let _ = send.send(Err(error).context("read the events"));
                return;
            }
        };
        if read == 0 {
            let _ = send.send(Ok(text)); // a last line that was cut off
            return;
        }
        let end = buffer[..read].iter().rposition(|&byte| byte == b'\n');
        let Some(end) = end else {
            text.extend_from_slice(&buffer[..read]);
            continue;
        };
        text.extend_from_slice(&buffer[..=end]);
        let rest = buffer[end + 1..read].to_vec();
        if send.send(Ok(std::mem::replace(&mut text, rest))).is_err() {
            return;
        }
    }
}
````

`crates/replay/src/lib.rs`:

````diff
--- a/crates/replay/src/lib.rs
+++ b/crates/replay/src/lib.rs
@@ -4,10 +4,11 @@ mod codecs;
 mod columns;
 pub mod convert;
 pub mod events;
+pub mod follow;
 pub mod limits;
 pub mod log;
 pub mod metrics;
 pub mod properties;
 pub mod reason;
 pub mod scala_order;
-mod state;
+pub mod state;
````

`crates/replay/src/scala_order.rs`:

````diff
--- a/crates/replay/src/scala_order.rs
+++ b/crates/replay/src/scala_order.rs
@@ -65,6 +65,7 @@ pub fn hash_pair(pair: (i32, i32)) -> i32 {
 }
 
 /// The keys of a `ConcurrentHashMap[(Int, Int), _]`, without its values.
+#[derive(Clone)]
 pub struct ConcurrentKeys {
     buckets: Vec<Vec<(i32, i32)>>,
     len: usize,
````

`crates/replay/src/state/clients.rs`:

````diff
--- a/crates/replay/src/state/clients.rs
+++ b/crates/replay/src/state/clients.rs
@@ -13,6 +13,7 @@ use std::collections::{BTreeMap, BTreeSet};
 
 const STARTED: &str = "STARTED";
 
+#[derive(Clone)]
 pub struct ServerState {
     server: Server,
     /// Open and closed ones. Those of Connect have the user and the ID as their key.
@@ -31,11 +32,13 @@ pub struct ServerState {
     operation_limit: i32,
 }
 
+#[derive(Clone)]
 struct Session {
     data: ClientSession,
     open: bool,
 }
 
+#[derive(Clone)]
 struct Operation {
     data: ClientOperation,
     /// Empty once it is closed.
````

`crates/replay/src/state/executors.rs`:

````diff
--- a/crates/replay/src/state/executors.rs
+++ b/crates/replay/src/state/executors.rs
@@ -13,6 +13,7 @@ pub fn add_delta(old: i64, delta: i64) -> i64 {
     (old + delta).max(0)
 }
 
+#[derive(Clone)]
 pub struct Executor {
     pub info: ExecutorSummary,
     pub host: Option<String>,
````

`crates/replay/src/state/kept.rs`:

````diff
--- a/crates/replay/src/state/kept.rs
+++ b/crates/replay/src/state/kept.rs
@@ -2,6 +2,7 @@
 use std::collections::{BTreeSet, HashMap, HashSet};
 use std::hash::Hash;
 
+#[derive(Clone)]
 pub struct Kept<K> {
     /// The age by which an entry is dropped, or `None` while it may not be.
     entries: HashMap<K, Option<i64>>,
````

`crates/replay/src/state/mod.rs`:

````diff
--- a/crates/replay/src/state/mod.rs
+++ b/crates/replay/src/state/mod.rs
@@ -42,12 +42,14 @@ use tasks::Tasks;
 /// Stage ID and attempt.
 type StageKey = (i32, i32);
 
+#[derive(Clone)]
 pub struct State {
-    writer: Writer,
     app: Option<App>,
     spark_version: String,
-    log_modified: i64,
+    /// `None` when the events come from the application itself.
+    log_modified: Option<i64>,
     log_completed: bool,
+    dropped_events: i64,
     environment: Option<Environment>,
     profiles: BTreeMap<i32, ResourceProfileInfo>,
     cpus_per_task: f64,
@@ -87,13 +89,22 @@ pub struct State {
 }
 
 impl State {
-    pub fn new(writer: Writer, log: &EventLog, limits: Limits) -> Self {
+    pub fn new(log: &EventLog, limits: Limits) -> Self {
+        Self {
+            log_modified: Some(log.modified),
+            log_completed: log.completed,
+            ..Self::live(limits)
+        }
+    }
+
+    /// For an application whose events come in while it runs.
+    pub fn live(limits: Limits) -> Self {
         Self {
-            writer,
             app: None,
             spark_version: String::new(),
-            log_modified: log.modified,
-            log_completed: log.completed,
+            log_modified: None,
+            log_completed: true,
+            dropped_events: 0,
             environment: None,
             profiles: BTreeMap::new(),
             cpus_per_task: 1.0,
@@ -133,7 +144,7 @@ impl State {
         }
     }
 
-    pub fn apply(&mut self, event: Event) -> Result<()> {
+    pub fn apply(&mut self, event: Event, writer: &mut Writer) -> Result<()> {
         match event {
             Event::TaskStart(e) => {
                 self.sql.task_started(&e);
@@ -141,8 +152,9 @@ impl State {
             }
             Event::TaskEnd(e) => {
                 self.sql.task_ended(&e);
-                self.task_end(*e)?;
+                self.task_end(*e, writer)?;
             }
+            Event::WriterEnd(e) => self.dropped_events = e.dropped,
             Event::LogStart(e) => self.spark_version = e.version,
             Event::AppStart(e) => self.app_start(e)?,
             Event::AppEnd(e) => self.app_end(e),
@@ -172,44 +184,48 @@ impl State {
             }
             Event::JobStart(mut e) => {
                 let stages = e.take_stages();
-                self.sql.job_started(&e, &stages, &mut self.writer)?;
+                self.sql.job_started(&e, &stages, writer)?;
                 if let Some(properties) = &e.properties {
                     let (tags, group) = (properties.tags.as_deref(), properties.group.as_deref());
                     self.connect.job_started(e.id, tags, group);
                     self.thrift.job_started(e.id, tags, group);
                 }
-                self.job_start(&e, stages)?;
+                self.job_start(&e, stages, writer)?;
             }
             Event::JobEnd(e) => {
-                self.sql.job_ended(&e, &mut self.writer)?;
-                self.job_end(&e)?;
+                self.sql.job_ended(&e, writer)?;
+                self.job_end(&e, writer)?;
             }
             Event::StageSubmitted(e) => {
                 self.sql.stage_submitted(&e.info);
                 self.stage_submitted(e);
             }
-            Event::StageCompleted(e) => self.stage_completed(e)?,
+            Event::StageCompleted(e) => self.stage_completed(e, writer)?,
             Event::SqlStart(e) => {
                 self.connect.query_started(e.id, &e.tags);
-                self.sql.started(*e, &mut self.writer)?;
+                self.sql.started(*e, writer)?;
             }
-            Event::SqlPlanUpdate(e) => self.sql.plan_changed(*e, &mut self.writer)?,
-            Event::SqlMetrics(e) => self.sql.metrics_added(e, &mut self.writer)?,
-            Event::SqlEnd(e) => self.sql.ended(e, &mut self.writer)?,
+            Event::SqlPlanUpdate(e) => self.sql.plan_changed(*e, writer)?,
+            Event::SqlMetrics(e) => self.sql.metrics_added(e, writer)?,
+            Event::SqlEnd(e) => self.sql.ended(e, writer)?,
             Event::DriverUpdates(e) => self.sql.driver_updates(e),
             Event::QueryStarted(e) => self.streaming.started(e),
-            Event::QueryProgress(e) => self.streaming.progress(e, &mut self.writer)?,
-            Event::QueryTerminated(e) => self.streaming.terminated(e, &mut self.writer)?,
+            Event::QueryProgress(e) => self.streaming.progress(e, writer)?,
+            Event::QueryTerminated(e) => self.streaming.terminated(e, writer)?,
             Event::Client(Server::Connect, step, e) => {
-                self.connect.apply(step, *e, &mut self.writer)?;
+                self.connect.apply(step, *e, writer)?;
             }
             Event::Client(Server::Thrift, step, e) => {
-                self.thrift.apply(step, *e, &mut self.writer)?;
+                self.thrift.apply(step, *e, writer)?;
             }
         }
         Ok(())
     }
 
+    pub fn has_app(&self) -> bool {
+        self.app.is_some()
+    }
+
     fn app_start(&mut self, e: AppStart) -> Result<()> {
         let id = e.id.context("the application has no ID")?;
         self.app = Some(App {
@@ -482,11 +498,16 @@ impl State {
 
     // ---- Jobs, stages and tasks ----
 
-    fn job_start(&mut self, e: &JobStart, stages: Vec<StageInfo>) -> Result<()> {
+    fn job_start(
+        &mut self,
+        e: &JobStart,
+        stages: Vec<StageInfo>,
+        writer: &mut Writer,
+    ) -> Result<()> {
         self.jobs.insert(e.id, Job::new(e, &stages));
         self.running_jobs.insert(e.id);
         for info in stages {
-            self.graphs.add(&info, self.limits.root_rdds, &mut self.writer)?;
+            self.graphs.add(&info, self.limits.root_rdds, writer)?;
             self.stage(info).add_job(e.id);
         }
         Ok(())
@@ -547,7 +568,7 @@ impl State {
         }
     }
 
-    fn job_end(&mut self, e: &JobEnd) -> Result<()> {
+    fn job_end(&mut self, e: &JobEnd, writer: &mut Writer) -> Result<()> {
         let Some(job) = self.jobs.get_mut(&e.id).filter(|job| job.running) else { return Ok(()) };
         self.running_jobs.remove(&e.id);
         let mut skipped = Vec::new();
@@ -566,7 +587,7 @@ impl State {
         job.ended(e.result.result == "JobSucceeded", e.time);
         for key in skipped {
             self.stage_saved(key, true);
-            self.end_stage(key)?;
+            self.end_stage(key, writer)?;
         }
         if e.result.result == "JobSucceeded" {
             self.succeeded_jobs += 1;
@@ -596,7 +617,7 @@ impl State {
         self.pools.entry(pool).or_default().insert(id);
     }
 
-    fn stage_completed(&mut self, e: StageCompleted) -> Result<()> {
+    fn stage_completed(&mut self, e: StageCompleted, writer: &mut Writer) -> Result<()> {
         let key = (e.info.id, e.info.attempt);
         if let Some(stage) = self.stages.get_mut(&key) {
             stage.completed(e.info);
@@ -619,7 +640,7 @@ impl State {
             let over = stage.has_no_active_tasks();
             self.stage_saved(key, over);
             if over {
-                self.end_stage(key)?;
+                self.end_stage(key, writer)?;
             }
         }
         if !self.dead_executors.is_empty() {
@@ -647,7 +668,7 @@ impl State {
         self.limit_tasks(key);
     }
 
-    fn task_end(&mut self, e: TaskEnd) -> Result<()> {
+    fn task_end(&mut self, e: TaskEnd, writer: &mut Writer) -> Result<()> {
         let key = (e.stage, e.attempt);
         let counts = e.reason.counts();
         let killed_as = e.reason.killed_as();
@@ -690,7 +711,7 @@ impl State {
             self.executor_saved(&id, true);
         }
         match over {
-            true => self.end_stage(key),
+            true => self.end_stage(key, writer),
             false => Ok(()),
         }
     }
@@ -705,7 +726,7 @@ impl State {
     }
 
     /// Moves a stage to the ended ones and writes the parts that only its own page needs.
-    fn end_stage(&mut self, key: StageKey) -> Result<()> {
+    fn end_stage(&mut self, key: StageKey, writer: &mut Writer) -> Result<()> {
         let Some(stage) = self.stages.remove(&key) else { return Ok(()) };
         self.stage_order.remove(key);
         let (data, mut detail) = stage.finish();
@@ -715,7 +736,7 @@ impl State {
         // shows the new stage, with the executors of both. Dropping a stage removes its executors,
         // but not its speculation summary.
         let dropped = self.dropped_details.remove(&key);
-        if let Some(old) = self.writer.read(BlockKind::StageDetail, a, b)? {
+        if let Some(old) = writer.read(BlockKind::StageDetail, a, b)? {
             let mut old: StageDetail = unpack(&old)?;
             if dropped {
                 old.executors.clear();
@@ -724,32 +745,34 @@ impl State {
             old.speculation = detail.speculation.or(old.speculation);
             detail = old;
         }
-        self.writer.replace(BlockKind::StageDetail, a, b, &pack(&detail)?)?;
-        self.tasks.write(key, &mut self.writer)
+        writer.replace(BlockKind::StageDetail, a, b, &pack(&detail)?)?;
+        self.tasks.write(key, writer)
     }
 
     /// Writes what is left. Returns the number of tasks.
-    pub fn finish(mut self) -> Result<u64> {
+    pub fn finish(mut self, mut writer: Writer) -> Result<u64> {
         for key in self.stages.keys().copied().collect::<Vec<_>>() {
             if let Some(stage) = self.stages.get_mut(&key) {
                 stage.save_executors();
             }
             self.kept_stages.save(&key, None);
-            self.end_stage(key)?;
+            self.end_stage(key, &mut writer)?;
         }
-        let tasks = self.tasks.finish(&mut self.writer)?;
+        let tasks = self.tasks.finish(&mut writer)?;
 
         let mut app = self.app.context("the log has no application start")?;
         ensure!(!app.id.is_empty(), "the application has no ID");
         app.app_spark_version = self.spark_version;
-        app.log_modified = self.log_modified;
+        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
+        app.log_modified = self.log_modified.unwrap_or(now);
+        app.dropped_events = self.dropped_events;
         app.log_completed = self.log_completed;
         app.limits = self.limits.by_name();
         app.succeeded_jobs = self.succeeded_jobs;
         app.completed_stages = self.completed_stages;
         app.last_updated = match app.completed {
-            true => self.log_modified,
-            false => SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64,
+            true => app.log_modified,
+            false => now,
         };
 
         let mut jobs = Vec::new();
@@ -768,14 +791,14 @@ impl State {
         let mut whole_rdds = Shared::new(BlockKind::Rdd);
         for (id, rdd) in self.rdds {
             let rdd = rdd.info(id, &self.executors);
-            whole_rdds.add(id.into(), rdd.encode_to_vec(), &mut self.writer)?;
+            whole_rdds.add(id.into(), rdd.encode_to_vec(), &mut writer)?;
             rdds.rdds.push(RddStorageInfo {
                 data_distribution: Vec::new(),
                 partitions: Vec::new(),
                 ..rdd
             });
         }
-        whole_rdds.write(&mut self.writer)?;
+        whole_rdds.write(&mut writer)?;
         let mut executors = self.removed_executors;
         for (id, executor) in &mut executors {
             executor.dropped = !self.kept_executors.contains(id);
@@ -800,7 +823,6 @@ impl State {
         }
         let profiles = ResourceProfiles { profiles: self.profiles.into_values().collect() };
 
-        let mut writer = self.writer;
         self.sql.finish(&mut writer)?;
         self.streaming.finish(&mut writer)?;
         self.connect.finish(&mut writer)?;
````

`crates/replay/src/state/plan.rs`:

````diff
--- a/crates/replay/src/state/plan.rs
+++ b/crates/replay/src/state/plan.rs
@@ -4,7 +4,7 @@ use shs_format::proto::{GraphEdge, PlanMetric, PlanNode, SqlDetail};
 use std::collections::HashMap;
 use std::hash::{DefaultHasher, Hash, Hasher};
 
-#[derive(Debug, Default)]
+#[derive(Debug, Default, Clone)]
 pub struct Graph {
     /// Children of a cluster are in the cluster.
     pub nodes: Vec<PlanNode>,
@@ -38,7 +38,7 @@ impl Graph {
     }
 }
 
-#[derive(Default)]
+#[derive(Default, Clone)]
 struct Builder<'a> {
     graph: Graph,
     next_id: i64,
@@ -50,6 +50,7 @@ struct Builder<'a> {
     reusable: HashMap<Same<'a>, i64>,
 }
 
+#[derive(Clone)]
 struct Same<'a> {
     plan: &'a PlanInfo,
     hash: u64,
````

`crates/replay/src/state/rdd_graph.rs`:

````diff
--- a/crates/replay/src/state/rdd_graph.rs
+++ b/crates/replay/src/state/rdd_graph.rs
@@ -8,6 +8,7 @@ use shs_format::proto::{GraphEdge, RddCluster, RddGraph, RddNode};
 use std::collections::{BTreeSet, HashMap, HashSet};
 
 /// The graphs of all stages.
+#[derive(Clone)]
 pub struct Graphs {
     /// The checksum of each stage's latest graph.
     checksums: HashMap<i32, u32>,
````

`crates/replay/src/state/shared.rs`:

````diff
--- a/crates/replay/src/state/shared.rs
+++ b/crates/replay/src/state/shared.rs
@@ -7,6 +7,7 @@ use shs_format::proto::SharedBlock;
 /// The size of a block before compression. Reading a message takes in all of its block.
 const BLOCK_BYTES: usize = 1 << 20;
 
+#[derive(Clone)]
 pub struct Shared {
     kind: BlockKind,
     /// Those not in the file yet.
````

`crates/replay/src/state/sql.rs`:

````diff
--- a/crates/replay/src/state/sql.rs
+++ b/crates/replay/src/state/sql.rs
@@ -18,6 +18,7 @@ const RUNNING: &str = "RUNNING";
 const SUCCEEDED: &str = "SUCCEEDED";
 const FAILED: &str = "FAILED";
 
+#[derive(Clone)]
 pub struct Sql {
     /// Queries that have not ended, or still have jobs running.
     live: BTreeMap<i64, Execution>,
@@ -35,7 +36,7 @@ pub struct Sql {
 type Types = BTreeMap<i64, String>;
 
 /// A Scala map with number keys, or a set if the values are `()`.
-#[derive(Default)]
+#[derive(Default, Clone)]
 struct Numbered<V> {
     /// In the order in which they were added.
     entries: Vec<(i32, V)>,
@@ -65,7 +66,7 @@ impl<V: Copy> Numbered<V> {
     }
 }
 
-#[derive(Default)]
+#[derive(Default, Clone)]
 struct Execution {
     /// Its jobs and stages are only set when it is written.
     data: SqlExecution,
@@ -106,7 +107,7 @@ impl Execution {
     }
 }
 
-#[derive(Default)]
+#[derive(Default, Clone)]
 struct Stage {
     /// How many live queries have it.
     queries: usize,
@@ -115,6 +116,7 @@ struct Stage {
 }
 
 /// What the tasks of one stage attempt reported.
+#[derive(Clone)]
 struct StageMetrics {
     attempt: i32,
     tasks: usize,
````

`crates/replay/src/state/stages.rs`:

````diff
--- a/crates/replay/src/state/stages.rs
+++ b/crates/replay/src/state/stages.rs
@@ -17,7 +17,7 @@ pub const FAILED: &str = "FAILED";
 pub const SKIPPED: &str = "SKIPPED";
 
 /// Counts distinct task indexes with one bit each.
-#[derive(Default)]
+#[derive(Default, Clone)]
 struct IndexSet {
     /// By a 64th of the index. Not a list, as a log can have any index.
     bits: BTreeMap<u32, u64>,
@@ -36,6 +36,7 @@ impl IndexSet {
 
 /// Spark keeps two views of a job: the one it updates with each event, and the one it last saved.
 /// The history server shows the saved one, so a job can miss changes from after its last save.
+#[derive(Clone)]
 pub struct Job {
     data: JobData,
     completed_stages: BTreeSet<i32>,
@@ -145,7 +146,7 @@ fn count_killed(summary: &mut BTreeMap<String, i32>, reason: Option<&str>) {
 }
 
 /// One executor's part of a stage, after `LiveExecutorStageSummary`.
-#[derive(Default)]
+#[derive(Default, Clone)]
 struct StageExecutor {
     info: ExecutorStageSummary,
     metrics: Metrics,
@@ -173,6 +174,7 @@ impl StageExecutor {
     }
 }
 
+#[derive(Clone)]
 pub struct Stage {
     pub info: StageInfo,
     /// Jobs that count this stage's tasks.
````

`crates/replay/src/state/storage.rs`:

````diff
--- a/crates/replay/src/state/storage.rs
+++ b/crates/replay/src/state/storage.rs
@@ -5,6 +5,7 @@ use crate::scala_order::{Table, hash_str};
 use shs_format::proto::{RddDataDistribution, RddPartitionInfo, RddStorageInfo};
 use std::collections::{BTreeMap, HashMap};
 
+#[derive(Clone)]
 pub struct Rdd {
     name: String,
     level: StorageLevel,
@@ -21,7 +22,7 @@ pub struct Rdd {
 }
 
 /// One executor's part of the RDD.
-#[derive(Default)]
+#[derive(Default, Clone)]
 struct Share {
     memory: i64,
     disk: i64,
````

`crates/replay/src/state/streaming.rs`:

````diff
--- a/crates/replay/src/state/streaming.rs
+++ b/crates/replay/src/state/streaming.rs
@@ -12,6 +12,7 @@ use std::collections::BTreeMap;
 /// Reports per message. The page shows the newest ones, so it needs few messages.
 const REPORTS: usize = 200;
 
+#[derive(Clone)]
 pub struct Streaming {
     /// By run ID. Each has the reports that are not written yet.
     queries: BTreeMap<String, (StreamingQuery, Vec<String>)>,
````

`crates/replay/src/state/tasks.rs`:

````diff
--- a/crates/replay/src/state/tasks.rs
+++ b/crates/replay/src/state/tasks.rs
@@ -9,6 +9,7 @@ use shs_format::container::{BlockKind, Writer};
 use shs_format::tasks::{TaskBlock, encode, merge};
 use std::collections::{BTreeSet, HashMap, HashSet};
 
+#[derive(Clone)]
 pub struct TaskRow {
     pub info: TaskInfo,
     pub error: Option<String>,
@@ -18,7 +19,7 @@ pub struct TaskRow {
     pub dropped: bool,
 }
 
-#[derive(Default)]
+#[derive(Default, Clone)]
 pub struct Tasks {
     stages: HashMap<StageKey, StageTasks>,
     written: HashSet<StageKey>,
@@ -27,7 +28,7 @@ pub struct Tasks {
     count: u64,
 }
 
-#[derive(Default)]
+#[derive(Default, Clone)]
 struct StageTasks {
     running: HashMap<i64, TaskInfo>,
     ended: Vec<TaskRow>,
````

`crates/writer/Cargo.toml` (new):

````toml
[package]
name = "shs-writer"
version.workspace = true
edition.workspace = true
license.workspace = true

[dependencies]
anyhow.workspace = true
shs-replay = { path = "../replay" }
signal-hook.workspace = true

[dev-dependencies]
tempfile.workspace = true
````

`crates/writer/src/main.rs` (new):

````rust
//! The program that our Spark plugin starts beside the driver. It reads the driver's events from its
//! standard input, one JSON object per line, and ends when the driver does.
use anyhow::{Context, Result, bail};
use shs_replay::follow::follow;
use shs_replay::limits::Limits;
use shs_replay::properties::Properties;
use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

const INTERVAL: &str = "spark.fasthistory.saveSeconds";

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [dir, settings @ ..] = &args[..] else {
        bail!("usage: shs-writer <folder for the history file> [<setting>=<value>]...");
    };
    // YARN and a terminal send these to the driver and to us. Spark then still has events to write,
    // so only the end of the input counts.
    for signal in [SIGHUP, SIGINT, SIGTERM] {
        signal_hook::flag::register(signal, Arc::new(AtomicBool::new(false)))?;
    }
    let settings = settings.join("\n");
    let interval = Properties::parse(&settings)?.number(INTERVAL, 5)?;
    let interval = Duration::from_secs(u64::try_from(interval.max(1))?);
    let limits = Limits::from_properties(&settings)?;
    follow(std::io::stdin(), Path::new(dir), &limits, interval, |problem| eprintln!("{problem}"))
        .with_context(|| format!("write the history file in {dir}"))
}
````

- [ ] **Step 4: Run `cargo test --workspace`**

Expected: PASS, 204 tests. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: write the history file of a running job from its events"
```


### Task 3: The server shows what the plugin writes

**Files:**
- Modify: `crates/api/src/library.rs`
- Modify: `crates/api/tests/library.rs`
- Modify: `crates/cli/src/main.rs`
- Modify: `crates/web/src/request.rs`
- Modify: `crates/web/src/server.rs`
- Modify: `crates/web/src/text.rs`
- Modify: `crates/web/tests/proxy.rs`
- Modify: `crates/web/tests/server.rs`

**Interfaces:**
- Consumes: `Reader::open`, `State::live` and `App.dropped_events` of tasks 1 and 2
- Produces: `Library::with_written(dir)`, `Library::refresh(report)`, `Library: Clone`; `shs_web::server::Current`, which holds the site that new requests get; `serve(listener, Current)`; `spark.fasthistory.dir` in the properties file of `shs serve`

- [ ] **Step 1: Write the tests**

`crates/api/tests/library.rs`:

````diff
--- a/crates/api/tests/library.rs
+++ b/crates/api/tests/library.rs
@@ -2,7 +2,10 @@
 use serde_json::Value;
 use shs_api::get;
 use shs_api::library::Library;
+use shs_format::container::Writer;
+use shs_replay::events::parse;
 use shs_replay::limits::Limits;
+use shs_replay::state::State;
 use std::fs;
 use std::path::Path;
 
@@ -90,3 +93,76 @@ fn an_application_without_its_name_time_or_user_is_not_listed() {
         assert_eq!(listed(START.replace(text, "null")), (1, vec![]), "{text}");
     }
 }
+
+/// Writes what our Spark plugin does, for an application that has or has not ended.
+fn written(dir: &Path, name: &str, events: &[&str], ended: bool) {
+    let mut writer = Writer::create(&dir.join(name)).unwrap();
+    let text = events.concat();
+    let mut state = State::live(Limits::default());
+    for line in text.lines() {
+        state.apply(parse(line).unwrap().unwrap(), &mut writer).unwrap();
+    }
+    match ended {
+        true => state.finish(writer).unwrap(),
+        false => state.finish(writer.save().unwrap()).unwrap(),
+    };
+}
+
+#[test]
+fn files_of_the_plugin_are_shown_as_they_change() {
+    let dir = tempfile::tempdir().unwrap();
+    let (logs, plugin) = (dir.path().join("logs"), dir.path().join("plugin"));
+    fs::create_dir_all(&logs).unwrap();
+    fs::create_dir_all(plugin.join("starting")).unwrap();
+    fs::write(plugin.join("a file"), "").unwrap();
+    let store = dir.path().join("store");
+    let library = Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}"));
+    let mut library = library.unwrap().with_written(&plugin);
+    let mut problems = Vec::new();
+    let mut states = |library: &mut Library| {
+        library.refresh(|text| problems.push(text.to_owned())).unwrap();
+        let apps: Value = serde_json::from_slice(
+            &get(library, "/api/v1/applications", "minDate=1960-01-01&minEndDate=1960-01-01").body,
+        )
+        .unwrap();
+        let apps = apps.as_array().unwrap().iter();
+        let state = |app: &Value| app["attempts"][0]["completed"].as_bool().unwrap();
+        (apps.map(state).collect::<Vec<_>>(), std::mem::take(&mut problems))
+    };
+    assert_eq!(states(&mut library), (vec![], vec![]));
+    written(&plugin, "app", &[START, ENVIRONMENT], false);
+    assert_eq!(states(&mut library), (vec![false], vec![]));
+    assert_eq!(get(&library, "/api/v1/applications/app/jobs", "").status, 200);
+    assert_eq!(get(&library, "/api/v1/applications/app/logs", "").status, 404);
+
+    // It stays as it was when the new file is bad, and the problem is told once.
+    fs::write(plugin.join("app/app.shs"), "text").unwrap();
+    let (apps, problems) = states(&mut library);
+    assert_eq!((apps, problems.len()), (vec![false], 1));
+    assert_eq!(states(&mut library), (vec![false], vec![]));
+
+    let dropped = "{\"Event\":\"SparkFastHistoryEnd\",\"Dropped Events\":3}\n";
+    written(&plugin, "app", &[START, ENVIRONMENT, END, dropped], true);
+    let lacks = "app lacks 3 events that Spark dropped".to_owned();
+    assert_eq!(states(&mut library), (vec![true], vec![lacks]));
+    fs::remove_dir_all(plugin.join("app")).unwrap();
+    assert_eq!(states(&mut library), (vec![], vec![]));
+}
+
+#[test]
+fn an_application_with_both_files_is_shown_once() {
+    let dir = tempfile::tempdir().unwrap();
+    let (logs, plugin) = (dir.path().join("logs"), dir.path().join("plugin"));
+    fs::create_dir_all(&logs).unwrap();
+    fs::write(logs.join("app"), [START, ENVIRONMENT, END].concat()).unwrap();
+    let store = dir.path().join("store");
+    for ended in [false, true] {
+        written(&plugin, "app", if ended { &[START, END] } else { &[START] }, ended);
+        let library = Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}"));
+        let mut library = library.unwrap().with_written(&plugin);
+        library.refresh(|text| panic!("{text}")).unwrap();
+        assert_eq!(library.len(), 1);
+        assert!(library.has_any(true) && !library.has_any(false));
+        assert_eq!(get(&library, "/api/v1/applications/app/logs", "").status, 200);
+    }
+}
````

`crates/web/tests/proxy.rs`:

````diff
--- a/crates/web/tests/proxy.rs
+++ b/crates/web/tests/proxy.rs
@@ -12,7 +12,7 @@ fn style(properties: &str) -> String {
     std::thread::spawn(move || {
         tokio::runtime::Runtime::new().unwrap().block_on(async {
             let listener = tokio::net::TcpListener::from_std(listener).unwrap();
-            shs_web::server::serve(listener, site).await
+            shs_web::server::serve(listener, shs_web::server::Current::new(site)).await
         })
     });
     let mut stream = std::net::TcpStream::connect(address).unwrap();
````

`crates/web/tests/server.rs`:

````diff
--- a/crates/web/tests/server.rs
+++ b/crates/web/tests/server.rs
@@ -17,7 +17,7 @@ fn serve(site: Site) -> SocketAddr {
         tokio::runtime::Runtime::new().unwrap().block_on(async {
             let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
             send.send(listener.local_addr().unwrap()).unwrap();
-            shs_web::server::serve(listener, site).await
+            shs_web::server::serve(listener, shs_web::server::Current::new(site)).await
         })
     });
     receive.recv().unwrap()
````

- [ ] **Step 2: See them fail**

Run: `cargo test -p shs-api --test library`
Expected: it doesn't compile, because `Library` has no `with_written`

- [ ] **Step 3: Write the code**

`crates/api/src/library.rs`:

````diff
--- a/crates/api/src/library.rs
+++ b/crates/api/src/library.rs
@@ -7,7 +7,7 @@ use crate::response::{Failure, Reply, Response, bad_request, json, not_found};
 use crate::settings::Settings;
 use anyhow::{Context, Result};
 use serde::Serialize;
-use shs_format::container::FILE_NAME;
+use shs_format::container::{FILE_NAME, INDEX_NAME};
 use shs_format::json::date;
 use shs_format::proto::App;
 use shs_replay::convert::convert;
@@ -15,24 +15,45 @@ use shs_replay::limits::Limits;
 use shs_replay::log::{EventLog, IN_PROGRESS};
 use std::cmp::Reverse;
 use std::collections::BTreeMap;
-use std::path::Path;
+use std::ffi::OsString;
+use std::path::{Path, PathBuf};
 use std::sync::Arc;
+use std::time::SystemTime;
 
-#[derive(Default)]
+#[derive(Default, Clone)]
 struct Application {
     name: String,
     /// The newest is first.
     attempts: Vec<Attempt>,
 }
 
+#[derive(Clone)]
 struct Attempt {
-    app: OpenApp,
-    log: EventLog,
+    app: Arc<OpenApp>,
+    /// `None` when our Spark plugin wrote the history file.
+    log: Option<EventLog>,
 }
 
+/// The folder in which our Spark plugin writes, with a folder for each application attempt.
+#[derive(Clone)]
+struct Written {
+    dir: PathBuf,
+    /// By the name of the folder. `None` when it can't be read.
+    found: BTreeMap<OsString, (Version, Option<Arc<OpenApp>>)>,
+}
+
+/// Which file a folder has, with its size and when it last changed.
+#[derive(Clone, PartialEq)]
+struct Version(&'static str, u64, SystemTime);
+
+#[derive(Clone)]
 pub struct Library {
     /// By application ID.
     apps: BTreeMap<String, Application>,
+    /// The part of `apps` that comes from event logs.
+    converted: BTreeMap<String, Application>,
+    written: Option<Written>,
+    settings: Arc<Settings>,
     /// The folder of the event logs.
     pub log_dir: String,
     /// When the folder was last looked through.
@@ -81,31 +102,89 @@ impl Library {
                     if let Some(stopped) = stopped {
                         report(&format!("the rest was not read: {stopped}"));
                     }
-                    let entry = apps.entry(app.info.id.clone()).or_default();
-                    entry.name = app.info.name.clone();
-                    entry.attempts.retain(|other| other.app.info.attempt_id != app.info.attempt_id);
-                    entry.attempts.push(Attempt { app, log });
-                    entry.attempts.sort_by_key(|attempt| Reverse(attempt.app.info.start_time));
+                    add(&mut apps, Attempt { app: Arc::new(app), log: Some(log) });
                 }
                 Err(error) => report(&format!("skipped {}: {error:#}", name.to_string_lossy())),
             }
         }
         let log_dir = std::fs::canonicalize(logs)?.display().to_string();
-        Ok(Self { apps, log_dir, scanned })
+        let settings = Arc::default();
+        Ok(Self { converted: apps.clone(), apps, written: None, settings, log_dir, scanned })
     }
 
     /// Without this, the settings are Spark's defaults.
     pub fn with_settings(mut self, settings: Settings) -> Self {
-        let settings = Arc::new(settings);
-        for attempt in self.apps.values_mut().flat_map(|app| &mut app.attempts) {
-            attempt.app.settings = settings.clone();
+        self.settings = Arc::new(settings);
+        self.apps.clear(); // so that `converted` has the only references
+        for attempt in self.converted.values_mut().flat_map(|app| &mut app.attempts) {
+            if let Some(app) = Arc::get_mut(&mut attempt.app) {
+                app.settings = self.settings.clone();
+            }
         }
+        self.apps = self.converted.clone();
         self
     }
 
+    /// Also shows what our Spark plugin writes in `dir`, from the next `refresh` on.
+    pub fn with_written(mut self, dir: &Path) -> Self {
+        self.written = Some(Written { dir: dir.to_owned(), found: BTreeMap::new() });
+        self
+    }
+
+    /// Looks for new and changed files of our Spark plugin. A file that can't be read is skipped
+    /// until it changes, and `report` is told why.
+    pub fn refresh(&mut self, mut report: impl FnMut(&str)) -> Result<()> {
+        let Some(written) = &mut self.written else { return Ok(()) };
+        self.scanned = crate::now();
+        let context = || format!("open {}", written.dir.display());
+        let mut found = BTreeMap::new();
+        for entry in std::fs::read_dir(&written.dir).with_context(context)? {
+            let name = entry?.file_name();
+            let dir = written.dir.join(&name);
+            // Other files, and applications that have not started yet.
+            let Some(version) = version(&dir) else { continue };
+            let old = written.found.remove(&name);
+            let app = match old {
+                Some((old, app)) if old == version => app,
+                old => match OpenApp::open(&dir) {
+                    Ok(mut app) => {
+                        app.settings = self.settings.clone();
+                        if app.info.completed && app.info.dropped_events > 0 {
+                            let (id, dropped) = (&app.info.id, app.info.dropped_events);
+                            report(&format!("{id} lacks {dropped} events that Spark dropped"));
+                        }
+                        Some(Arc::new(app))
+                    }
+                    Err(error) => {
+                        report(&format!("skipped {}: {error:#}", name.to_string_lossy()));
+                        old.and_then(|(_, app)| app)
+                    }
+                },
+            };
+            found.insert(name, (version, app));
+        }
+        written.found = found;
+
+        self.apps = self.converted.clone();
+        for (_, app) in written.found.values() {
+            let Some(app) = app else { continue };
+            let mut log = None;
+            if let Some(other) = self.apps.get(&app.info.id).and_then(|known| {
+                known.attempts.iter().find(|other| other.app.info.attempt_id == app.info.attempt_id)
+            }) {
+                if other.app.info.completed && !app.info.completed {
+                    continue;
+                }
+                log = other.log.clone();
+            }
+            add(&mut self.apps, Attempt { app: app.clone(), log });
+        }
+        Ok(())
+    }
+
     /// Spark finds an attempt only by its exact ID, and one without an ID only without one.
     pub fn attempt(&self, id: &str, attempt: Option<&str>) -> Option<&OpenApp> {
-        let mut attempts = self.apps.get(id)?.attempts.iter().map(|attempt| &attempt.app);
+        let mut attempts = self.apps.get(id)?.attempts.iter().map(|attempt| &*attempt.app);
         attempts.find(|app| app.attempt() == attempt)
     }
 
@@ -176,9 +255,9 @@ impl Library {
         let suffix = attempt.map(|attempt| format!("-{attempt}")).unwrap_or_default();
         let download = Download {
             file_name: format!("eventLogs-{id}{suffix}.zip"),
-            logs: wanted.map(|attempt| attempt.log.clone()).collect(),
+            logs: wanted.filter_map(|attempt| attempt.log.clone()).collect(),
         };
-        if download.check().is_err() {
+        if download.logs.is_empty() || download.check().is_err() {
             return Err(not_found(format!("Event logs are not available for app: {id}.")));
         }
         Ok(Response {
@@ -221,6 +300,23 @@ impl Library {
     }
 }
 
+/// Adds an attempt, or puts it in place of the one with the same ID.
+fn add(apps: &mut BTreeMap<String, Application>, attempt: Attempt) {
+    let info = &attempt.app.info;
+    let entry = apps.entry(info.id.clone()).or_default();
+    entry.name = info.name.clone();
+    entry.attempts.retain(|other| other.app.info.attempt_id != info.attempt_id);
+    entry.attempts.push(attempt);
+    entry.attempts.sort_by_key(|attempt| Reverse(attempt.app.info.start_time));
+}
+
+fn version(dir: &Path) -> Option<Version> {
+    [FILE_NAME, INDEX_NAME].into_iter().find_map(|name| {
+        let meta = std::fs::metadata(dir.join(name)).ok()?;
+        Some(Version(name, meta.len(), meta.modified().ok()?))
+    })
+}
+
 /// Also returns why the conversion stopped early, if it did.
 fn open_one(log: &EventLog, dir: &Path, limits: &Limits) -> Result<(OpenApp, Option<String>)> {
     if let Ok(app) = OpenApp::open(dir)
````

`crates/cli/src/main.rs`:

````diff
--- a/crates/cli/src/main.rs
+++ b/crates/cli/src/main.rs
@@ -8,11 +8,16 @@ use shs_format::tasks::TaskBlock;
 use shs_replay::convert::convert;
 use shs_replay::limits::Limits;
 use shs_replay::log::EventLog;
+use shs_replay::properties::Properties;
 use shs_web::Site;
+use shs_web::server::{Current, serve};
 use shs_web::settings::Settings as WebSettings;
 use shs_web::text::Clock;
 use std::path::Path;
-use std::time::Instant;
+use std::time::{Duration, Instant};
+
+/// How often Spark's history server looks for new logs too.
+const REFRESH: Duration = Duration::from_secs(10);
 
 const USAGE: &str = "usage:
   shs convert <event log> <output folder>
@@ -24,6 +29,7 @@ pages, such as spark.ui.retainedJobs.";
 fn main() -> Result<()> {
     let args: Vec<String> = std::env::args().skip(1).collect();
     let mut args: Vec<_> = args.iter().map(String::as_str).collect();
+    let mut written = None;
     let (mut limits, mut settings) =
         (Limits::default(), (ApiSettings::default(), WebSettings::default()));
     if let ["--properties-file", file, ..] = args[..] {
@@ -31,13 +37,18 @@ fn main() -> Result<()> {
         let text = String::from_utf8_lossy(&text);
         limits = Limits::from_properties(&text)?;
         settings = (ApiSettings::from_properties(&text)?, WebSettings::from_properties(&text)?);
+        written = Properties::parse(&text)?.text("spark.fasthistory.dir").map(str::to_owned);
         args.drain(..2);
     }
     match args[..] {
         ["convert", log, out] => run_convert(Path::new(log), Path::new(out), &limits),
         ["bench", dir] => run_bench(Path::new(dir)),
-        ["serve", logs, store] => run_serve(logs, store, "127.0.0.1:18080", &limits, settings),
-        ["serve", logs, store, address] => run_serve(logs, store, address, &limits, settings),
+        ["serve", logs, store] => {
+            run_serve(logs, store, "127.0.0.1:18080", &limits, settings, written.as_deref())
+        }
+        ["serve", logs, store, address] => {
+            run_serve(logs, store, address, &limits, settings, written.as_deref())
+        }
         _ => bail!("{USAGE}"),
     }
 }
@@ -91,19 +102,51 @@ fn run_serve(
     address: &str,
     limits: &Limits,
     (api, mut web): (ApiSettings, WebSettings),
+    written: Option<&str>,
 ) -> Result<()> {
     // Spark also takes this from the environment, where YARN puts it.
     web.proxy_base = web.proxy_base.or_else(|| std::env::var("APPLICATION_WEB_PROXY_BASE").ok());
     let start = Instant::now();
-    let library =
+    let mut library =
         Library::open(Path::new(logs), Path::new(store), limits, |problem| eprintln!("{problem}"))?
             .with_settings(api);
+    if let Some(dir) = written {
+        library = library.with_written(Path::new(dir));
+        library.refresh(|problem| eprintln!("{problem}"))?;
+    }
     let seconds = start.elapsed().as_secs_f64();
     println!("{} applications ready in {seconds:.1} s", library.len());
+    let site = Current::new(Site { library, settings: web, clock: Clock::system() });
+    if written.is_some() {
+        let site = site.clone();
+        std::thread::spawn(move || refresh(&site));
+    }
     tokio::runtime::Runtime::new()?.block_on(async {
         let listener = tokio::net::TcpListener::bind(address).await?;
         println!("listening on http://{}", listener.local_addr()?);
-        shs_web::server::serve(listener, Site { library, settings: web, clock: Clock::system() })
-            .await
+        serve(listener, site).await
     })
 }
+
+/// Shows what our Spark plugin writes, also while the applications run.
+fn refresh(site: &Current) {
+    let mut last = String::new();
+    loop {
+        std::thread::sleep(REFRESH);
+        let mut next = Site::clone(&site.get());
+        match next.library.refresh(|problem| eprintln!("{problem}")) {
+            Ok(()) => {
+                last.clear();
+                site.set(next);
+            }
+            // The storage can be away for a while, so this says it once.
+            Err(error) => {
+                let error = format!("{error:#}");
+                if error != last {
+                    eprintln!("{error}");
+                    last = error;
+                }
+            }
+        }
+    }
+}
````

`crates/web/src/request.rs`:

````diff
--- a/crates/web/src/request.rs
+++ b/crates/web/src/request.rs
@@ -28,6 +28,7 @@ pub fn bad(message: impl Into<String>) -> Problem {
 }
 
 /// The parts of the server that every page can use.
+#[derive(Clone)]
 pub struct Site {
     pub library: Library,
     pub settings: Settings,
````

`crates/web/src/server.rs`:

````diff
--- a/crates/web/src/server.rs
+++ b/crates/web/src/server.rs
@@ -14,7 +14,7 @@ use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
 use shs_api::response::Response;
 use std::io::{ErrorKind, IoSlice};
 use std::pin::Pin;
-use std::sync::Arc;
+use std::sync::{Arc, PoisonError, RwLock};
 use std::task::{Context, Poll};
 use std::time::Duration;
 use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
@@ -45,11 +45,29 @@ const PATIENCE: Patience =
 const MAX_ADDRESS: usize = 8192;
 
 /// Serves until the process ends.
-pub async fn serve(listener: TcpListener, site: Site) -> Result<()> {
+/// The site that new requests get. Those that have started keep theirs.
+#[derive(Clone)]
+pub struct Current(Arc<RwLock<Arc<Site>>>);
+
+impl Current {
+    pub fn new(site: Site) -> Self {
+        Self(Arc::new(RwLock::new(Arc::new(site))))
+    }
+
+    pub fn get(&self) -> Arc<Site> {
+        self.0.read().unwrap_or_else(PoisonError::into_inner).clone()
+    }
+
+    pub fn set(&self, site: Site) {
+        *self.0.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(site);
+    }
+}
+
+pub async fn serve(listener: TcpListener, site: Current) -> Result<()> {
     let router = Router::new()
         .fallback(axum::routing::get(answer).fallback(other_method))
         .layer(CompressionLayer::new())
-        .with_state(Arc::new(site));
+        .with_state(site);
     serve_router(listener, router, PATIENCE).await
 }
 
@@ -131,7 +149,8 @@ impl AsyncWrite for Client {
     }
 }
 
-async fn answer(State(site): State<Arc<Site>>, uri: Uri, headers: HeaderMap) -> HttpResponse {
+async fn answer(State(site): State<Current>, uri: Uri, headers: HeaderMap) -> HttpResponse {
+    let site = site.get();
     // Knox, a proxy for Hadoop clusters, sends its own path along.
     let root = headers.get("X-Forwarded-Context").and_then(|root| root.to_str().ok());
     let mut visit = Visit::new(root.unwrap_or_default());
````

`crates/web/src/text.rs`:

````diff
--- a/crates/web/src/text.rs
+++ b/crates/web/src/text.rs
@@ -131,6 +131,7 @@ pub fn long_duration(ms: i64) -> String {
 }
 
 /// Dates in the time zone of this server, as in Spark.
+#[derive(Clone)]
 pub struct Clock(TimeZone);
 
 impl Clock {
````

- [ ] **Step 4: Run `cargo test --workspace`**

Expected: PASS, 206 tests. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: show the history files of the Spark plugin, also of running jobs"
```


### Task 4: The Spark plugin

**Files:**
- Modify: `Cargo.toml`
- Create: `plugin/.gitignore`
- Create: `plugin/build.sh`
- Create: `plugin/pom.xml`
- Create: `plugin/src/main/scala/org/apache/spark/fasthistory/EventForwarder.scala`
- Create: `plugin/src/main/scala/org/apache/spark/fasthistory/FastHistoryPlugin.scala`
- Create: `plugin/src/main/scala/org/apache/spark/fasthistory/PipeFileSystem.scala`
- Create: `plugin/src/main/scala/org/apache/spark/fasthistory/WriterProcess.scala`

**Interfaces:**
- Consumes: the program `shs-writer` of task 2
- Produces: `plugin/target/spark-fast-history-0.1.0.jar` with `org.apache.spark.fasthistory.FastHistoryPlugin`

- [ ] **Step 1: Write the code**

`Cargo.toml`:

````diff
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -44,3 +44,9 @@ zstd = "0.13"
 
 [profile.release]
 debug = 1
+
+# For the program in the jar of our Spark plugin.
+[profile.plugin]
+inherits = "release"
+debug = false
+strip = true
````

`plugin/.gitignore` (new):

````
/programs/
/target/
````

`plugin/build.sh` (new):

````bash
#!/usr/bin/env bash
# Builds the plugin with our program for Linux on Intel and ARM. Needs cargo, Maven, Java 17 and
# cargo-zigbuild, which links for both: pip install cargo-zigbuild ziglang
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p plugin/programs
for machine in x86_64 aarch64; do
  target=$machine-unknown-linux-musl
  rustup target add "$target"
  cargo zigbuild --profile plugin -p shs-writer --target "$target"
  cp "${CARGO_TARGET_DIR:-target}/$target/plugin/shs-writer" "plugin/programs/shs-writer-linux-$machine"
done
mvn -B -q -f plugin/pom.xml package
ls -l plugin/target/spark-fast-history-*.jar
````

`plugin/pom.xml` (new):

````xml
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>io.github.techaddict</groupId>
  <artifactId>spark-fast-history</artifactId>
  <version>0.1.0</version>
  <name>Spark plugin for the fast history server</name>
  <licenses>
    <license>
      <name>Apache-2.0</name>
    </license>
  </licenses>

  <properties>
    <maven.compiler.release>17</maven.compiler.release>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    <!-- The oldest Spark that the plugin supports. The same jar runs on all later 4.x. -->
    <spark.version>4.0.5</spark.version>
    <scala.version>2.13.16</scala.version>
  </properties>

  <dependencies>
    <dependency>
      <groupId>org.apache.spark</groupId>
      <artifactId>spark-core_2.13</artifactId>
      <version>${spark.version}</version>
      <scope>provided</scope>
    </dependency>
  </dependencies>

  <build>
    <sourceDirectory>src/main/scala</sourceDirectory>
    <resources>
      <resource>
        <!-- Made by build.sh. -->
        <directory>programs</directory>
        <targetPath>fasthistory</targetPath>
      </resource>
    </resources>
    <plugins>
      <plugin>
        <groupId>net.alchim31.maven</groupId>
        <artifactId>scala-maven-plugin</artifactId>
        <version>4.9.2</version>
        <configuration>
          <scalaVersion>${scala.version}</scalaVersion>
          <args>
            <arg>-deprecation</arg>
            <arg>-Xfatal-warnings</arg>
          </args>
        </configuration>
        <executions>
          <execution>
            <goals>
              <goal>compile</goal>
            </goals>
          </execution>
        </executions>
      </plugin>
    </plugins>
  </build>
</project>
````

`plugin/src/main/scala/org/apache/spark/fasthistory/EventForwarder.scala` (new):

````scala
package org.apache.spark.fasthistory

import java.io.IOException
import java.net.URI
import java.util.concurrent.TimeUnit

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration

import org.apache.spark.{SparkContext, SparkFirehoseListener}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.config.{EVENT_LOG_COMPRESS, EVENT_LOG_ENABLE_ROLLING}
import org.apache.spark.scheduler.{EventLoggingListener, SparkListenerBus, SparkListenerEvent}
import org.apache.spark.util.Utils

/**
 * Passes each event on to Spark's own listener for event logs. So the events have the same form,
 * and the same secrets are hidden, as in an event log. The log goes to our program instead of a file.
 */
private class EventForwarder(sc: SparkContext, dir: String) extends SparkFirehoseListener with Logging {
  /** Calls the method of a listener that belongs to an event. */
  private object Dispatcher extends SparkListenerBus

  private val timeout = sc.conf.getTimeAsSeconds(FastHistory.StopTimeout, "60s")
  @volatile private var process: Option[WriterProcess] = None
  private var logger: Option[EventLoggingListener] = None
  private var started = false

  override def onEvent(event: SparkListenerEvent): Unit = {
    if (!started) {
      // The application has its ID by the time of the first event.
      started = true
      try start() catch {
        case NonFatal(error) => logWarning("No history file is written.", error)
      }
    }
    if (process.exists(_.isAlive)) {
      Dispatcher.postToAll(event)
    }
  }

  private def start(): Unit = {
    val name = Utils.nameForAppAndAttempt(sc.applicationId, sc.applicationAttemptId)
    val writer = WriterProcess.start(sc.conf, dir, name, timeout)
    process = Some(writer)
    val conf = sc.conf.clone().set(EVENT_LOG_ENABLE_ROLLING, false).set(EVENT_LOG_COMPRESS, false)
    val hadoopConf = new Configuration(sc.hadoopConfiguration)
    hadoopConf.setClass("fs.fasthistory.impl", classOf[PipeFileSystem], classOf[PipeFileSystem])
    hadoopConf.setBoolean("fs.fasthistory.impl.disable.cache", true)
    PipeFileSystem.output.set(writer.input)
    val events =
      try {
        val events = new EventLoggingListener(
          sc.applicationId, sc.applicationAttemptId, new URI("fasthistory:/"), conf, hadoopConf)
        events.start()
        events
      } finally {
        PipeFileSystem.output.remove()
      }
    logger = Some(events)
    Dispatcher.addListener(events)
    logInfo(s"Writing the history file in ${writer.folder}")
  }

  def stop(): Unit = {
    val metrics = sc.listenerBus.metrics.metricRegistry
    val waiting = metrics.getGauges.get(s"queue.${FastHistory.Queue}.size")
    val end = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeout)
    // Removing the listener would leave out what is still in its queue.
    while (waiting.getValue != 0 && process.forall(_.isAlive) && System.nanoTime() < end) {
      Thread.sleep(10)
    }
    process.filter(_ => waiting.getValue != 0).foreach { process =>
      logWarning(s"The program for the history file is too slow, so it is stopped after $timeout s.")
      process.kill()
    }
    // This ends the queue, and waits for the event that it is working on.
    sc.listenerBus.removeListener(this)
    process.foreach { process =>
      try logger.foreach(_.stop()) catch {
        case _: IOException => // the program ended before, which the next line reports
      }
      process.finish(metrics.counter(s"queue.${FastHistory.Queue}.numDroppedEvents").getCount)
    }
  }
}
````

`plugin/src/main/scala/org/apache/spark/fasthistory/FastHistoryPlugin.scala` (new):

````scala
package org.apache.spark.fasthistory

import java.util.{Collections, Map => JMap}

import org.apache.spark.SparkContext
import org.apache.spark.api.plugin.{DriverPlugin, ExecutorPlugin, PluginContext, SparkPlugin}
import org.apache.spark.internal.Logging

/**
 * Writes the files of the fast history server while an application runs. To use it, set
 * `spark.plugins` to this class and `spark.fasthistory.dir` to the folder for the files.
 */
class FastHistoryPlugin extends SparkPlugin {
  override def driverPlugin(): DriverPlugin = new FastHistoryDriver
  override def executorPlugin(): ExecutorPlugin = null
}

/** Whatever goes wrong here is logged, and the application goes on without a history file. */
private class FastHistoryDriver extends DriverPlugin with Logging {
  private var listener: Option[EventForwarder] = None

  override def init(sc: SparkContext, context: PluginContext): JMap[String, String] = {
    try {
      sc.conf.getOption(FastHistory.Dir) match {
        case Some(dir) =>
          val forwarder = new EventForwarder(sc, dir)
          // A queue of its own, so that it doesn't hold up others. Events from before the start of
          // the queues are kept by Spark until then.
          sc.listenerBus.addToQueue(forwarder, FastHistory.Queue)
          listener = Some(forwarder)
        case None => logWarning(s"No history file is written, because ${FastHistory.Dir} is not set.")
      }
    } catch {
      case error: Throwable => logWarning("No history file is written.", error)
    }
    Collections.emptyMap()
  }

  /** Spark calls this just before it stops the queues, when the application's end is in them. */
  override def shutdown(): Unit = listener.foreach(_.stop())
}

private object FastHistory {
  val Dir = "spark.fasthistory.dir"
  /** A program to use in place of the one in the jar, for other platforms. */
  val Writer = "spark.fasthistory.writer"
  val StopTimeout = "spark.fasthistory.stopTimeout"
  val Queue = "fasthistory"
}
````

`plugin/src/main/scala/org/apache/spark/fasthistory/PipeFileSystem.scala` (new):

````scala
package org.apache.spark.fasthistory

import java.io.{FileNotFoundException, OutputStream}
import java.net.URI

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FileSystem, FSDataInputStream, FSDataOutputStream, Path}
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.util.Progressable

/** Lets Spark write its event log to our program. The one file that it creates is the program's input. */
class PipeFileSystem extends FileSystem {
  override def getUri: URI = URI.create("fasthistory:/")

  override def create(
      path: Path,
      permission: FsPermission,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long,
      progress: Progressable): FSDataOutputStream = {
    val output = PipeFileSystem.output.get
    // `finish` writes one more line and then closes it.
    val open = new OutputStream {
      override def write(byte: Int): Unit = output.write(byte)
      override def write(bytes: Array[Byte], from: Int, count: Int): Unit =
        output.write(bytes, from, count)
      override def flush(): Unit = output.flush()
    }
    new FSDataOutputStream(open, null)
  }

  override def getFileStatus(path: Path): FileStatus = {
    if (!path.isRoot) throw new FileNotFoundException(path.toString)
    new FileStatus(0, true, 0, 0, 0, path)
  }

  override def mkdirs(path: Path, permission: FsPermission): Boolean = true
  override def rename(from: Path, to: Path): Boolean = true
  override def delete(path: Path, recursive: Boolean): Boolean = false
  override def listStatus(path: Path): Array[FileStatus] = Array.empty
  override def getWorkingDirectory: Path = new Path("fasthistory:/")
  override def setWorkingDirectory(path: Path): Unit = ()
  override def open(path: Path, bufferSize: Int): FSDataInputStream =
    throw new UnsupportedOperationException
  override def append(path: Path, size: Int, progress: Progressable): FSDataOutputStream =
    throw new UnsupportedOperationException
}

private object PipeFileSystem {
  /** What the next file goes to. */
  val output = new ThreadLocal[OutputStream]
}
````

`plugin/src/main/scala/org/apache/spark/fasthistory/WriterProcess.scala` (new):

````scala
package org.apache.spark.fasthistory

import java.io.{IOException, OutputStream}
import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.nio.file.attribute.PosixFilePermissions
import java.util.Locale
import java.util.concurrent.TimeUnit

import scala.io.Source
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.spark.SparkConf
import org.apache.spark.internal.Logging

/** Our program, which turns events into a history file. */
private class WriterProcess(process: Process, val folder: Path, timeout: Long) extends Logging {
  val input: OutputStream = process.getOutputStream

  private val messages = new Thread("fast-history-messages") {
    override def run(): Unit =
      try {
        Source.fromInputStream(process.getErrorStream, "UTF-8").getLines()
          .foreach(line => logWarning(s"History file: $line"))
      } catch {
        case NonFatal(_) => // the program has ended
      }
  }
  messages.setDaemon(true)
  messages.start()

  def isAlive: Boolean = process.isAlive

  def kill(): Unit = process.destroyForcibly()

  /** The program ends after its input does. */
  def finish(dropped: Long): Unit = {
    try {
      input.write(s"""{"Event":"SparkFastHistoryEnd","Dropped Events":$dropped}\n""".getBytes(UTF_8))
      input.close()
    } catch {
      case _: IOException => // it ended before, and its own message says why
    }
    if (!process.waitFor(timeout, TimeUnit.SECONDS)) {
      logWarning(s"The history file in $folder is still being written.")
    } else if (process.exitValue != 0) {
      logWarning(s"The history file in $folder is not complete.")
    } else {
      logInfo(s"Wrote the history file in $folder")
    }
  }
}

private object WriterProcess {
  def start(conf: SparkConf, dir: String, name: String, timeout: Long): WriterProcess = {
    val uri = new URI(dir)
    require(uri.getScheme == null || uri.getScheme == "file",
      s"${FastHistory.Dir} is $dir, but only folders on a local or shared disk work so far")
    val base = Paths.get(if (uri.getScheme == null) dir else uri.getPath)
    require(Files.isDirectory(base), s"${FastHistory.Dir} is $dir, which is not a folder")
    val folder = base.resolve(name)
    for (file <- Seq("app.shs", "index.shs")) {
      require(!Files.exists(folder.resolve(file)), s"$folder already has a history file")
    }
    Files.createDirectories(folder)
    // As Spark does for event logs, whatever the umask is.
    Files.setPosixFilePermissions(folder, PosixFilePermissions.fromString("rwxrwx---"))
    val settings = conf.getAll.collect {
      case (key, value) if key.contains(".retained") || key == "spark.fasthistory.saveSeconds" =>
        s"$key=$value"
    }
    val own = conf.getOption(FastHistory.Writer).map(Paths.get(_))
    val program = own.getOrElse(unpack())
    try {
      val command = Seq(program.toString, folder.toString) ++ settings
      val builder = new ProcessBuilder(command.asJava)
      builder.redirectOutput(ProcessBuilder.Redirect.DISCARD)
      new WriterProcess(builder.start(), folder, timeout)
    } finally {
      // A running program doesn't need its file.
      if (own.isEmpty) Files.deleteIfExists(program)
    }
  }

  private def unpack(): Path = {
    val system = System.getProperty("os.name").toLowerCase(Locale.ROOT)
    val machine = System.getProperty("os.arch") match {
      case "amd64" => "x86_64"
      case other => other
    }
    val name = s"/fasthistory/shs-writer-$system-$machine"
    val program = getClass.getResourceAsStream(name)
    require(program != null,
      s"the plugin has no program for $system on $machine, so set ${FastHistory.Writer} to one")
    try {
      val file = Files.createTempFile("shs-writer", "")
      Files.copy(program, file, StandardCopyOption.REPLACE_EXISTING)
      file.toFile.setExecutable(true)
      file
    } finally {
      program.close()
    }
  }
}
````

- [ ] **Step 2: Run `plugin/build.sh`**

Expected: a jar of about 2.8 MB. It needs `pip install cargo-zigbuild ziglang`, Maven and Java 17 or later.

- [ ] **Step 3: Run `cargo test --workspace`**

Expected: PASS, 206 tests, as before

- [ ] **Step 4: Run a job with it**

Unpack Spark 4.0.5, for example from the source package of `pyspark` on PyPI, and run any job with

```bash
bin/spark-submit --jars <the jar> --conf spark.plugins=org.apache.spark.fasthistory.FastHistoryPlugin \
  --conf spark.fasthistory.dir=<an empty folder> job.py
```

Expected: the log has "Wrote the history file in", and the folder of the job has `app.shs` and nothing else. With `spark.fasthistory.dir=/nope` the job ends well too, and the log says "No history file is written".

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: add a Spark plugin that writes history files"
```


### Task 5: Compare it on every Spark version, and write it down

**Files:**
- Modify: `README.md`
- Create: `tools/compare_plugin.sh`
- Create: `tools/plugin_job.py`

**Interfaces:**
- Consumes: everything before
- Produces: the results

- [ ] **Step 1: Write the code**

`README.md`:

````diff
--- a/README.md
+++ b/README.md
@@ -1,12 +1,13 @@
 # sparkhistoryserver.rs
 
-The goal is a fast history server for Apache Spark, written in Rust. It will convert each event log once into a small indexed file, then serve Spark's UI from that file without replaying the log.
+The goal is a fast history server for Apache Spark, written in Rust. It converts each event log once into a small indexed file, then serves Spark's UI from that file without replaying the log. New jobs can write that file themselves, with a plugin for Spark 4.0 to 4.4.
 
 The whole UI works: the list of applications, and the pages for jobs, stages, storage, the environment, executors, SQL queries, Structured Streaming, Spark Connect and JDBC/ODBC. These parts work, for event logs on local disk in every compression that Spark has:
 
 - converting an event log, also one that was cut off when its job died
 - serving these pages, with the same content as in Spark's history server
 - serving Spark's REST API at `/api/v1`, with the same answers as Spark's history server
+- a Spark plugin that writes the indexed file while a job runs, so that the job needs no event log
 
 ```bash
 cargo build --release
@@ -27,6 +28,28 @@ Spark shows only the newest jobs, stages, tasks and queries. We keep every row i
 
 The limits count when a log is converted. To use new ones for old jobs, delete the folder for history files and start again.
 
+## Spark plugin
+
+The plugin works with Spark 4.0 to 4.4 and Scala 2.13, on Linux on Intel and ARM. `plugin/build.sh` makes one jar for all of them. Add the jar to the driver, for example with `--jars`, and set:
+
+```
+spark.plugins           org.apache.spark.fasthistory.FastHistoryPlugin
+spark.fasthistory.dir   /shared/spark-history
+```
+
+The folder must exist, on a disk that the driver and the server share. S3 and HDFS don't work yet. Give the server the same `spark.fasthistory.dir` in its properties file. It looks for changes every 10 seconds, so it also shows jobs that still run.
+
+The plugin starts a small program next to the driver and passes it the events that Spark would write to an event log, with the same secrets hidden. The program applies the same rules as the converter. If it fails, the driver's log says why, and the job goes on. More settings:
+
+- `spark.fasthistory.saveSeconds` (5): how often a running job is saved. This much can be lost when the driver is killed. For large jobs it takes longer, so that saving takes at most a twentieth of the time.
+- `spark.fasthistory.stopTimeout` (60s): how long the driver waits at its end for the rest to be written.
+- `spark.fasthistory.writer`: the path of the program, for other systems, or when the driver can't run programs from its temporary folder. `cargo build --release -p shs-writer` makes it.
+- `spark.scheduler.listenerbus.eventqueue.fasthistory.capacity` (10000): how many events can wait. Spark drops more than that, and the server's log then says how many are missing.
+
+The limits, such as `spark.ui.retainedJobs`, come from the settings of the job.
+
+`tools/compare_plugin.sh` runs a job with the plugin and an event log, and compares what the server shows for both.
+
 Spark's scripts, styles and images in `crates/web/assets` are unchanged copies from Spark `branch-4.4`. Their licenses are next to them.
 
 Three tools compare this server with a running Spark history server that reads the same logs:
````

`tools/compare_plugin.sh` (new):

````bash
#!/usr/bin/env bash
# Runs a job with our plugin and with Spark's event log, on each Spark given. Then compares the
# history file from the plugin with the one that is converted from the event log.
# Usage: tools/compare_plugin.sh JAR SPARK_HOME...
# Needs `cargo build --release`, and Python with selectolax.
set -euo pipefail
jar=$(realpath "$1")
shift
tools=$(realpath "$(dirname "$0")")
shs=${CARGO_TARGET_DIR:-$tools/../target}/release/shs
python=${PYTHON:-python3}
work=$(mktemp -d)
mkdir "$work"/{logs,written,none}
trap 'kill $(jobs -p) 2>/dev/null || true' EXIT

for home in "$@"; do
  SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=python3 SPARK_HOME=$home "$home/bin/spark-submit" \
    --master 'local[2]' --jars "$jar" \
    --conf spark.plugins=org.apache.spark.fasthistory.FastHistoryPlugin \
    --conf spark.fasthistory.dir="$work/written" --conf spark.fasthistory.saveSeconds=1 \
    --conf spark.eventLog.enabled=true --conf spark.eventLog.dir="$work/logs" \
    --conf spark.ui.enabled=false "$tools/plugin_job.py" > "$work/out.txt" 2>&1 ||
    { tail -20 "$work/out.txt"; exit 1; }
  grep "history file" "$work/out.txt" | tail -1
done

port=${PORT:-18401}
urls=("http://127.0.0.1:$port" "http://127.0.0.1:$((port + 1))")
echo "spark.fasthistory.dir $work/written" > "$work/written.conf"
"$shs" serve "$work/logs" "$work/converted" "127.0.0.1:$port" &
"$shs" --properties-file "$work/written.conf" serve "$work/none" "$work/unused" "127.0.0.1:$((port + 1))" &
sleep 3
# These differ: when the log was last changed, how long a task ran that never ended, the folder of the
# logs, and the download of the log.
"$python" "$tools/compare_api.py" "${urls[@]}" | tail -1 || true
for app in "$work"/written/*; do
  "$python" "$tools/compare_pages.py" "${urls[@]}" 5 "$(basename "$app")" || true
done
````

`tools/plugin_job.py` (new):

````python
"""Something for most pages of the UI: jobs that share a stage or fail, SQL, a cache and a stream."""
import tempfile
import time

from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("plugin <job> é").getOrCreate()
sc = spark.sparkContext
sc.setJobDescription("first <b>job</b>")
sums = sc.parallelize(range(1000), 4).map(lambda x: (x % 7, x)).reduceByKey(lambda a, b: a + b)
sums.cache()
sums.count()
sums.collect()
sc.setJobGroup("group", "a group", True)
rows = spark.range(0, 200000, 1, 6).withColumn("k", F.col("id") % 100)
rows.createOrReplaceTempView("t")
spark.sql("select k, sum(id) from t group by k order by 2 desc limit 5").collect()
rows.join(rows.groupBy("k").count(), "k").agg(F.max("count")).collect()
rows.cache().count()
rows.unpersist()
try:
    sc.parallelize([1], 1).map(lambda x: x // 0).collect()
except Exception:
    print("one job failed, as it should")
counts = (
    spark.readStream.format("rate").option("rowsPerSecond", 50).load()
    .withWatermark("timestamp", "5 seconds").groupBy(F.window("timestamp", "2 seconds")).count()
)
query = (
    counts.writeStream.queryName("stream").outputMode("append").format("noop")
    .option("checkpointLocation", tempfile.mkdtemp()).trigger(processingTime="1 second").start()
)
time.sleep(6)
query.stop()
spark.stop()
````

- [ ] **Step 2: Run `cargo build --release && tools/compare_plugin.sh plugin/target/spark-fast-history-0.1.0.jar <Spark 4.0> <4.1> <4.2> <4.3> <4.4>`**

Expected: on each version, the REST API differs only in `lastUpdated`, `lastUpdatedEpoch`, `logSourceName`, `logSourceFullPath`, the `status` of the download of the event log, and `duration` for tasks that never ended. Of the pages, only the first one differs, in the folder of the logs. A Spark from PyPI needs `PYTHONPATH` with its own `pyspark` and `py4j`.

- [ ] **Step 3: Try what can go wrong**

Do each of these with a job of some minutes, on 4.0 and 4.4:

- `kill -9` for the driver only: `app.shs` appears, and the server shows the job as incomplete.
- `kill -9` for the driver and `shs-writer`: `app.shs.tmp` and `index.shs` stay, and the server shows the job as it was a few seconds before.
- `kill -9` for `shs-writer` only: the job ends well, and the driver's log says that the file is not complete.
- `kill -STOP` for `shs-writer`: the job goes on, waits for `spark.fasthistory.stopTimeout` at its end, and its log says that the program is too slow.
- a folder on a full disk, one that can't be written, and one that already has a file for this job
- the Connect server and the JDBC/ODBC server, stopped with SIGTERM. Check that the JDBC/ODBC pages do have statements.

Then run a job with 40,000 short tasks three times each without a log, with an event log, and with the plugin. Compare the time, the CPU of the driver, and the dropped events in `queue.fasthistory.numDroppedEvents`.

Expected: no job fails or takes more than 5% longer than with an event log.

- [ ] **Step 4: Compare the applications of the plans before**

Run `tools/compare_api.py`, and `tools/compare_pages.py` for a few applications, against a Spark 4.4 server as in plan 5.
Expected: no new differences, because tasks 1 to 3 change code that the converter uses.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "docs: describe the Spark plugin"
```
