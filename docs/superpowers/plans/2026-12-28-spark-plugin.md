# Spark Plugin Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A plugin for Spark 4.0 to 4.4 writes our history file while a job runs, so the job needs no event log, and `shs serve` shows the job seconds later. Event logs, history files and the plugin's files can be on a disk, on S3 or on HDFS.

**Architecture:** The plugin starts our Rust program `shs-writer` next to the driver. It passes every event to Spark's own `EventLoggingListener`, whose output goes to the program instead of a file. So the events have the same form as in an event log, and the program applies the same rules as the converter. Every few seconds it saves what it has, and the server reads that too. On S3 and HDFS, the plugin uploads what was saved, and the server reads only the parts that a page needs.

```mermaid
flowchart LR
    subgraph container["Container of the driver"]
        spark["Spark driver<br/>with our plugin"] -- "events, as in an event log" --> writer["shs-writer<br/>(Rust)"]
        writer -- "every 5 s, and at the end" --> temp["Temporary folder"]
        temp -- "new parts" --> upload["Upload by the plugin,<br/>with the job's own access"]
    end
    upload --> files["S3 or HDFS<br/>one folder per job"]
    writer -. "or directly" .-> disk["Shared disk"]
    files -- "looks every 10 s" --> server["shs serve"]
    disk --> server
    logs["Event logs of older jobs,<br/>on any of the three"] -- "converted once" --> server
```

**Tech Stack:** Rust (edition 2024). New crates are `signal-hook` for the program, and `object_store` (S3) and `hdfs-native` (HDFS, without Java) for the server. Scala 2.13 and Maven for the plugin. `cargo-zigbuild` builds the program for Linux on Intel and ARM without any library, so it runs in every image.

**Spec:** [`docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md`](../specs/2026-12-23-fast-spark-history-server-design.md). This plan is step 4 of its build order. Its section "Spark plugin" has changed with this plan: the rules run in our program, not in Spark's listeners.

## Why a program next to the driver

The spec wanted to run Spark's own listeners in the driver. Two things speak against that:

- The rules would be those of the job's Spark version, but the pages are those of 4.4. Between 4.0.5 and 4.4, 21 files with rules and event formats differ, by 1,085 added and 804 removed lines. Older logs go through the rules of 4.4 as well, so with the program a job looks the same whichever way it comes in.
- The listeners would use memory and time of the driver, and each version would need a plugin of its own. Now there is one jar for all versions.

The price is a second process in the container of the driver, of 24 to 58 MB in our tests.

## How S3 and HDFS work

- **The driver uploads, not our program.** The program writes to a temporary folder in the container. The plugin copies that with Hadoop's own classes, as Spark does with event logs. So it uses the access that the job already has, and no key is passed to another process. The jar stays at 2.8 MB.
- **Files on S3 can't grow.** So what is new since the last save becomes a new file, whose name says where it starts. Ten such files become one, and later ten of those, so there are never many. At the end there is only `app.shs`.
- **The server reads S3 and HDFS directly from Rust.** It uses Hadoop's settings from `HADOOP_CONF_DIR` and `spark.hadoop.*`, like Spark's history server. It reads files in pieces of 1 MB and keeps up to 256 MB of them in memory.
- **HDFS without Kerberos**, as decided in the spec.

## Global Constraints

- The behavior to match is Spark `branch-4.4` at commit `972cdf7a`.
- The plugin works with Spark 4.0, 4.1, 4.2, 4.3 and 4.4, from one jar.
- "Losing the last few seconds on a crash is accepted."
- A problem with the history file must never stop or fail a job, or hold it up at its end for longer than `spark.fasthistory.stopTimeout`, also when the storage doesn't answer.
- The files hide the same secrets as an event log. On a disk and on HDFS, only the owner and group can read them.
- No key for S3 is in a command line, a log or a history file of ours.
- The server never changes or deletes what the plugin wrote.
- "We keep every row and mark the ones Spark would drop."
- License: Apache-2.0. The server still builds without `protoc`, Node, Java or Maven.
- Before each commit: `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass.

## How to read the code blocks

A path marked "(new)" is followed by the whole file. Every other path is followed by a diff against the state after the task before. Save the diff to a file and run `git apply <file>`, or make the edits by hand. `Cargo.lock` is not shown: cargo updates it on the next build, and it is part of the commits of tasks 2 and 5. `plugin/build.sh` and `tools/compare_plugin.sh` must be executable.

The code was tried out as a whole with real Spark versions before this plan was split into tasks. After each task, all tests pass.

## What this plan leaves out

| Plan | Delivers | Done when |
| --- | --- | --- |
| 1 to 5 (done) | File format, the whole replay, the REST API, and all pages of an application | the comparisons find no difference that is not listed |
| 6 (this one) | The Spark plugin for 4.0 to 4.4, running jobs in the server, and S3 and HDFS for both | the plugin's files hold the same data as converted logs, from a disk, S3 and HDFS |
| 7 | Conversion in the background, the progress page, new event logs while running, the server log page | the server answers while it converts |
| 8 | Full match run and the targets | 100% match, apart from the reviewed list |

What we measured with the trial code. Each job wrote an event log and used the plugin, and we compared what the server shows for the two:

| Test | Result |
| --- | --- |
| A mixed job on 4.0.5, 4.1.4, 4.2.1, 4.3.0 and 4.4, 4,750 pages each | the same, except for the folder of the logs on the first page |
| The same with event logs, converted files and the plugin's files all on S3, and all on HDFS: 10 runs, 47,500 pages | the same |
| REST API for these jobs, 2,746 requests each | the same, except for the values listed below |
| Connect server (2,612 pages) and JDBC/ODBC server (764 pages) of 4.3.0 | the same. The JDBC client ran into its time limit, so this run may have no statements. |
| 40,000 tasks in 14.5 s, twice each: no log, event log, plugin | 14.6 and 14.2 s, 15.2 and 14.3 s, 15.4 and 14.5 s |
| CPU of the driver in these runs | 43.1 and 42.6 s, 46.3 and 43.2 s, 46.7 and 43.8 s |
| The same job with the plugin on a disk, on S3 and on HDFS | 16.5 s; 16.3 and 15.8 s; 15.8 and 16.0 s, with 48 to 50 s of CPU. The end takes 0.2 to 0.5 s. |
| CPU and memory of the program in these runs | 0.6 to 0.8 s, 24 to 43 MB, and no lost events |
| 1.4 million tasks at full speed, saved every second | 22 s and 58 MB |
| The Python process killed | a complete file |
| Driver and program killed at once | the last save can be read, and the job shows as incomplete |
| Program killed or halted | the job goes on, and the driver's log says the file is not complete |
| Disk full, folder missing, storage without a Hadoop class, program that can't start | the job goes on, and the driver's log says why |
| Driver and program killed at once, on S3 and HDFS | the last upload can be read, and the job shows as incomplete. On S3, Spark's own event log of the same job had no events at all. |
| S3 away for 12 s during a job | a complete file |
| S3 away from the start, or from the middle to the end | the job ends after `stopTimeout` at the latest, and the driver's log says the file is not complete. What was uploaded can be read. |
| Converting a log of 34 GB (0.76 GB compressed) from a disk, S3 and HDFS | 35.2 s, 35.1 s and 33.7 s, with 109 to 165 MB of memory |
| Pages of that job from S3, with 30 ms added to each request | 0.04 s for a stage that nobody opened yet, one request. 0.003 to 0.008 s for others |
| Starting with 1,500 jobs on S3, with the same delay | 3.4 s and 3,000 requests, then 4 requests every 10 s |
| A job watched while it ran | it shows up within 10 s, and later as completed |

These runs are on one machine in local mode, so they say nothing yet about a cluster. S3 was MinIO, which has the same interface, and HDFS was Hadoop 3.4.1 with one name node and one data node. Amazon's S3, a high-availability HDFS and access by the role of a machine are not tried yet. The ARM program ran in an emulator, not on a real ARM machine.

What differs from an event log of the same job:

- "Last Updated", the name and folder of the log, and the download of the event log, which gives an error 404. There is no event log to download.
- The run time of tasks that had not ended when the job ended. The server counts it up to the last change of the file.

Limits that we accept:

- Only a disk, S3 and HDFS work. The plugin itself could write to any storage that Hadoop knows, but the server could not read it.
- The temporary folder of the driver needs room for the whole history file, 124 MB for the job of 34 GB.
- With a slow connection, the plugin uploads less often than every 5 seconds, so that uploading takes at most a twentieth of the time. More can be lost then.
- The server finds a key for S3 in Hadoop's settings, in the environment, or from the role of the machine or pod. It doesn't read `~/.aws`, and doesn't know other classes in `fs.s3a.aws.credentials.provider` than the anonymous one.
- An event log on HDFS that is still written, or whose driver was killed less than an hour ago, can only be read up to its last full block. A small one is left out. The files of the plugin don't have this problem.
- When HDFS doesn't answer, a page fails after about 30 s.
- The jar has programs for Linux on Intel and ARM. Other systems need `spark.fasthistory.writer`.
- Limits such as `spark.ui.retainedJobs` come from the settings of the job. For event logs they come from the server.
- When a driver and its program are both killed, the files of the last save stay as they are. The server reads them like a finished file.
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
| `crates/format/src/place.rs` | A file or folder on a disk, or on storage that another crate reaches |
| `crates/storage/` | S3 and HDFS for the server, and the memory for what it has read. The program doesn't need it. |
| `crates/replay/src/log.rs`, `crates/api/src/download.rs` | Changed: event logs can be on other storage |
| `crates/api/src/library.rs` | Changed: finds the files of the plugin, and opens them again when they change |
| `crates/web/src/server.rs`, `crates/cli/src/main.rs` | Changed: new requests get the newest state |
| `plugin/src/main/scala/org/apache/spark/fasthistory/FastHistoryPlugin.scala` | The class for `spark.plugins`, and the settings |
| `plugin/src/main/scala/org/apache/spark/fasthistory/EventForwarder.scala` | Passes events on to Spark's `EventLoggingListener`, and ends in the right order |
| `plugin/src/main/scala/org/apache/spark/fasthistory/WriterProcess.scala` | Starts the program, shows its messages, and waits for its end |
| `plugin/src/main/scala/org/apache/spark/fasthistory/Upload.scala` | Copies the history file to S3 or HDFS while it grows |
| `plugin/src/main/scala/org/apache/spark/fasthistory/PipeFileSystem.scala` | Lets Spark write its event log into the program |
| `plugin/pom.xml`, `plugin/build.sh` | Build the programs and the jar |
| `tools/plugin_job.py`, `tools/compare_plugin.sh` | Run a job on several Spark versions and compare the plugin with an event log |

The layout of a job's folder:

| State | Files |
| --- | --- |
| Running, or killed, on a disk | `app.shs.tmp` with the blocks so far, and `index.shs` with the newest state. Each save replaces `index.shs`. |
| Running, or killed, on S3 or HDFS | `part-<start>.shs` files, which together are `app.shs.tmp`, and `index.shs` |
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
        // The second is what a Spark version that we don't know can give. Spark would stop for it.
        case error @ (NonFatal(_) | _: LinkageError) => logWarning("No history file is written.", error)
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


### Task 5: S3 and HDFS in the server

**Files:**
- Modify: `Cargo.toml`
- Modify: `crates/api/Cargo.toml`
- Modify: `crates/api/src/app.rs`
- Modify: `crates/api/src/download.rs`
- Modify: `crates/api/src/library.rs`
- Modify: `crates/api/tests/library.rs`
- Modify: `crates/cli/Cargo.toml`
- Modify: `crates/cli/src/main.rs`
- Modify: `crates/format/src/container.rs`
- Modify: `crates/format/src/lib.rs`
- Create: `crates/format/src/place.rs`
- Create: `crates/format/tests/common/mod.rs`
- Modify: `crates/format/tests/container.rs`
- Modify: `crates/replay/src/convert.rs`
- Modify: `crates/replay/src/follow.rs`
- Modify: `crates/replay/src/log.rs`
- Modify: `crates/replay/src/properties.rs`
- Modify: `crates/replay/tests/log.rs`
- Create: `crates/storage/Cargo.toml`
- Create: `crates/storage/src/cache.rs`
- Create: `crates/storage/src/hdfs.rs`
- Create: `crates/storage/src/lib.rs`
- Create: `crates/storage/src/s3.rs`
- Create: `crates/storage/src/stream.rs`
- Create: `crates/storage/tests/remote.rs`

**Interfaces:**
- Consumes: `Reader::open`, `Library::refresh` and `spark.fasthistory.dir` of tasks 1 and 3
- Produces: `shs_format::place::{Place, Entry, Remote}`; `shs_storage::Storage::new(settings)` and `Storage::place(address) -> Result<Place>`; `Reader::open`, `OpenApp::open`, `EventLog::find`, `Library::open` and `Library::with_written` take a `Place` or a path; the names `part-<start, 16 digits>.shs` for the parts of `app.shs.tmp`; `Properties::under(prefix)`

- [ ] **Step 1: Write the tests**

`crates/api/tests/library.rs`:

````diff
--- a/crates/api/tests/library.rs
+++ b/crates/api/tests/library.rs
@@ -1,4 +1,8 @@
 //! Which logs are converted again when the server starts, and what is left of old ones.
+#[path = "../../format/tests/common/mod.rs"]
+mod common;
+
+use common::Fake;
 use serde_json::Value;
 use shs_api::get;
 use shs_api::library::Library;
@@ -166,3 +170,41 @@ fn an_application_with_both_files_is_shown_once() {
         assert_eq!(get(&library, "/api/v1/applications/app/logs", "").status, 200);
     }
 }
+
+#[test]
+fn logs_and_history_files_can_be_on_other_storage() {
+    let (fake, base) = Fake::new();
+    let (logs, store, plugin) = (base.join("logs"), base.join("store"), base.join("plugin"));
+    let dir = tempfile::tempdir().unwrap();
+    let file = dir.path().join("file");
+    let open =
+        || Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}")).unwrap();
+
+    fs::write(&file, [START, ENVIRONMENT].concat()).unwrap();
+    logs.join("app.inprogress").put(&file).unwrap();
+    assert!(open().has_any(false));
+    logs.join("app.inprogress").remove().unwrap();
+    fs::write(&file, [START, ENVIRONMENT, END].concat()).unwrap();
+    logs.join("app").put(&file).unwrap();
+    let library = open();
+    assert!(library.has_any(true) && !library.has_any(false));
+    assert_eq!(library.log_dir, "fake://host/logs");
+    assert_eq!(get(&library, "/api/v1/applications/app/jobs", "").status, 200);
+    let download = get(&library, "/api/v1/applications/app/logs", "").download.unwrap();
+    assert!(download.parts().all(|part| part.is_ok()));
+    let stored = store.list().unwrap();
+    assert_eq!(stored.iter().map(|entry| &entry.name).collect::<Vec<_>>(), ["app"]);
+
+    // The next time, the log is not read, and a folder of the plugin is not looked at twice.
+    fake.asked.lock().unwrap().clear();
+    written(dir.path(), "other", &[&START.replace("\"app\"", "\"other\""), END], true);
+    plugin.join("other/app.shs").put(&dir.path().join("other/app.shs")).unwrap();
+    let mut library = open().with_written(&plugin);
+    library.refresh(|text| panic!("{text}")).unwrap();
+    assert_eq!(library.len(), 2);
+    let asked = std::mem::take(&mut *fake.asked.lock().unwrap());
+    assert!(!asked.iter().any(|asked| asked.starts_with("open ")), "{asked:?}");
+    library.refresh(|text| panic!("{text}")).unwrap();
+    assert_eq!(library.len(), 2);
+    assert_eq!(*fake.asked.lock().unwrap(), ["folders /plugin"]);
+}
````

`crates/format/tests/common/mod.rs` (new):

````rust
//! Storage that is not a disk, for tests.
use anyhow::{Context, Result};
use shs_format::place::{Entry, Listed, Place, Remote};
use std::io::Read;
use std::path::Path;
use std::sync::{Arc, Mutex};

/// Keeps its files in a folder, and notes what it was asked for.
pub struct Fake {
    dir: tempfile::TempDir,
    pub asked: Mutex<Vec<String>>,
}

impl Fake {
    pub fn new() -> (Arc<Self>, Place) {
        let dir = tempfile::tempdir().unwrap();
        let fake = Arc::new(Self { dir, asked: Mutex::default() });
        (fake.clone(), Place::remote(fake, ""))
    }

    fn at(&self, what: &str, path: &str) -> Place {
        assert!(path.starts_with('/'), "{path}");
        self.asked.lock().unwrap().push(format!("{what} {path}"));
        Place::from(&self.dir.path().join(&path[1..]))
    }
}

impl Remote for Fake {
    fn url(&self) -> &str {
        "fake://host"
    }

    fn entry(&self, path: &str) -> Result<Option<Entry>> {
        self.at("entry", path).entry()
    }

    fn list(&self, path: &str) -> Result<Vec<Entry>> {
        self.at("list", path).list()
    }

    fn folders(&self, path: &str, known: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>> {
        let mut folders = self.at("folders", path).folders(known)?;
        for (folder, files) in &mut folders {
            if known(folder) {
                *files = None;
            }
        }
        Ok(folders)
    }

    fn read(&self, path: &str, _: &Entry, offset: u64, len: usize) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.at("read", path).open()?.read_to_end(&mut bytes)?;
        let part = bytes.get(offset as usize..offset as usize + len);
        Ok(part.context("this is past the end of the file")?.to_vec())
    }

    fn open(&self, path: &str) -> Result<Box<dyn Read + Send>> {
        self.at("open", path).open()
    }

    fn put(&self, path: &str, from: &Path) -> Result<()> {
        let place = self.at("put", path);
        std::fs::create_dir_all(place.local().unwrap().parent().unwrap())?;
        place.put(from)
    }

    fn remove(&self, path: &str) -> Result<()> {
        self.at("remove", path).remove()
    }
}
````

`crates/format/tests/container.rs`:

````diff
--- a/crates/format/tests/container.rs
+++ b/crates/format/tests/container.rs
@@ -1,3 +1,6 @@
+mod common;
+
+use common::Fake;
 use shs_format::container::{BlockKind, Reader, Writer};
 use std::fs;
 
@@ -145,3 +148,76 @@ fn what_was_saved_stays_when_the_writer_is_gone() {
     let error = Reader::open(dir.path()).err().unwrap().to_string();
     assert!(error.contains("damaged index"), "{error}");
 }
+
+/// As our plugin does it: new parts, a longer first part, and then the whole file.
+#[test]
+fn a_history_file_on_other_storage_can_be_read_while_it_grows() {
+    let (dir, (_, base)) = (tempfile::tempdir().unwrap(), Fake::new());
+    let base = base.join("app");
+    let part = |start: usize, end: usize| {
+        let bytes = std::fs::read(dir.path().join("app.shs.tmp")).unwrap();
+        let end = if end == 0 { bytes.len() } else { end };
+        std::fs::write(dir.path().join("part"), &bytes[start..end]).unwrap();
+        base.join(format!("part-{start:016}.shs")).put(&dir.path().join("part")).unwrap();
+        end
+    };
+    let index = || base.join("index.shs").put(&dir.path().join("index.shs")).unwrap();
+    let check = |reader: &Reader, tasks: u64, app: &[u8]| {
+        for stage in 0..tasks {
+            let bytes = reader.read(BlockKind::Tasks, stage, 0).unwrap().unwrap();
+            assert_eq!(bytes, vec![stage as u8; 1000]);
+        }
+        assert_eq!(reader.read(BlockKind::App, 0, 0).unwrap().unwrap(), app);
+    };
+    let mut writer = Writer::create(dir.path()).unwrap();
+    let (mut start, mut readers) = (0, Vec::new());
+    for stage in 0..4 {
+        writer.add(BlockKind::Tasks, stage, 0, &[stage as u8; 1000]).unwrap();
+        let mut save = writer.save().unwrap();
+        save.add(BlockKind::App, 0, 0, format!("save {stage}").as_bytes()).unwrap();
+        save.finish().unwrap();
+        // The end of a part can be anywhere, except in the last one.
+        start = if stage == 3 {
+            part(start, 0)
+        } else {
+            part(start, 1100 * (stage as usize + 1) - 700)
+        };
+        if stage < 3 {
+            start = part(start, 0);
+        }
+        index();
+        readers.push(Reader::open(&base).unwrap());
+    }
+    for (at, reader) in readers.iter().enumerate() {
+        check(reader, at as u64 + 1, format!("save {at}").as_bytes());
+    }
+    let unused = Reader::open(&base).unwrap();
+    part(0, 0);
+    for entry in base.list().unwrap() {
+        if entry
+            .name
+            .to_str()
+            .is_some_and(|name| name.starts_with("part-") && !name.contains("00000000."))
+        {
+            base.join(entry.name).remove().unwrap();
+        }
+    }
+    assert_eq!(base.list().unwrap().len(), 2);
+    check(&readers[3], 4, b"save 3");
+    check(&Reader::open(&base).unwrap(), 4, b"save 3");
+
+    writer.add(BlockKind::App, 0, 0, b"done").unwrap();
+    writer.finish().unwrap();
+    base.join("app.shs").put(&dir.path().join("app.shs")).unwrap();
+    check(&Reader::open(&base).unwrap(), 4, b"done");
+    for entry in base.list().unwrap() {
+        if entry.name != "app.shs" {
+            base.join(entry.name).remove().unwrap();
+        }
+    }
+    for reader in [&unused, &readers[3]] {
+        check(reader, 4, b"save 3");
+    }
+    base.join("app.shs").remove().unwrap();
+    assert!(Reader::open(&base).is_err());
+}
````

`crates/replay/tests/log.rs`:

````diff
--- a/crates/replay/tests/log.rs
+++ b/crates/replay/tests/log.rs
@@ -1,8 +1,9 @@
 use lz4_flex::block::compress;
+use shs_format::place::Place;
 use shs_replay::log::{self, EventLog};
 use std::fs;
 use std::io::{ErrorKind, Read};
-use std::path::{Path, PathBuf};
+use std::path::Path;
 
 fn folder(names: &[&str]) -> tempfile::TempDir {
     let dir = tempfile::tempdir().unwrap();
@@ -12,8 +13,8 @@ fn folder(names: &[&str]) -> tempfile::TempDir {
     dir
 }
 
-fn names(files: &[PathBuf]) -> Vec<&str> {
-    files.iter().map(|path| path.file_name().unwrap().to_str().unwrap()).collect()
+fn names(files: &[Place]) -> Vec<String> {
+    files.iter().map(|path| path.name().into_owned()).collect()
 }
 
 #[test]
@@ -62,7 +63,7 @@ fn rejects_folders_with_missing_files() {
 
 fn read(path: &Path, cut_off_is_end: bool) -> std::io::Result<Vec<u8>> {
     let mut text = Vec::new();
-    log::open(path, cut_off_is_end).unwrap().read_to_end(&mut text)?;
+    log::open(&path.into(), cut_off_is_end).unwrap().read_to_end(&mut text)?;
     Ok(text)
 }
 
@@ -114,7 +115,8 @@ fn unpacks_every_codec_of_spark() {
         assert!(start.len() >= 18 && text.starts_with(&start), "{codec}: {start:?}");
     }
     fs::write(dir.path().join("app.br"), "").unwrap();
-    let error = log::open(&dir.path().join("app.br"), false).err().unwrap().to_string();
+    let error =
+        log::open(&Place::from(&dir.path().join("app.br")), false).err().unwrap().to_string();
     assert!(error.contains("unknown event log codec br"), "{error}");
 }
 
````

`crates/storage/tests/remote.rs` (new):

````rust
//! Needs an empty folder on real storage, and the settings to reach it:
//! `SHS_TEST_FOLDER=s3a://bucket/test SHS_TEST_SETTINGS='fs.s3a.endpoint=http://127.0.0.1:9000 ...'
//! cargo test -p shs-storage -- --ignored`
use shs_format::place::{Entry, Place};
use shs_storage::Storage;
use std::ffi::OsStr;
use std::io::Read;

fn folder() -> Place {
    let settings = std::env::var("SHS_TEST_SETTINGS").unwrap_or_default();
    let settings = settings.split_whitespace().filter_map(|setting| setting.split_once('='));
    let settings = settings.map(|(name, value)| (name.to_owned(), value.to_owned())).collect();
    let folder = std::env::var("SHS_TEST_FOLDER").expect("SHS_TEST_FOLDER is set");
    Storage::new(settings).place(&folder).unwrap()
}

fn names(found: &[Entry]) -> Vec<&OsStr> {
    let mut names: Vec<_> = found.iter().map(|entry| &*entry.name).collect();
    names.sort();
    names
}

#[test]
#[ignore = "needs S3 or HDFS"]
fn files_come_back_as_they_were() {
    let (dir, base) = (tempfile::tempdir().unwrap(), folder().join("files"));
    let from = dir.path().join("file");
    for (name, size) in [("empty", 0), ("a b=c%20é+", 5), ("large", (40 << 20) + 3)] {
        let bytes: Vec<u8> = (0..size).map(|at: usize| (at / 251 + at) as u8).collect();
        std::fs::write(&from, &bytes).unwrap();
        let place = base.join("one").join(name);
        assert!(place.entry().unwrap().is_none(), "{place} is there from another run");
        place.put(&from).unwrap();
        place.put(&from).unwrap(); // in place of the other
        let entry = place.entry().unwrap().unwrap();
        assert_eq!(
            (entry.name.to_str(), entry.folder, entry.size),
            (Some(name), false, size as u64)
        );
        let mut read = Vec::new();
        place.open().unwrap().read_to_end(&mut read).unwrap();
        assert!(read == bytes, "{name}");
    }
    let one = base.join("one").list().unwrap();
    assert_eq!(names(&one), ["a b=c%20é+", "empty", "large"]);
    assert!(base.join("one").entry().unwrap().unwrap().folder);
    let folders = base.folders(&|_| false).unwrap();
    assert_eq!(folders.len(), 1);
    assert_eq!(folders[0].0.name, "one");
    assert_eq!(names(folders[0].1.as_ref().unwrap()), names(&one));
    assert!(base.join("none").open().is_err());
    for entry in one {
        base.join("one").join(entry.name).remove().unwrap();
    }
    assert!(base.join("one").list().is_ok_and(|left| left.is_empty()));
}
````

- [ ] **Step 2: See them fail**

Run: `cargo test -p shs-format --test container`
Expected: it doesn't compile, because there is no `shs_format::place`

- [ ] **Step 3: Write the code**

`Cargo.toml`:

````diff
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -1,6 +1,6 @@
 [workspace]
 resolver = "3"
-members = ["crates/format", "crates/replay", "crates/api", "crates/web", "crates/writer", "crates/cli"]
+members = ["crates/format", "crates/storage", "crates/replay", "crates/api", "crates/web", "crates/writer", "crates/cli"]
 
 [workspace.package]
 version = "0.1.0"
@@ -11,15 +11,20 @@ license = "Apache-2.0"
 anyhow = "1"
 axum = { version = "0.8", default-features = false, features = ["http1", "tokio"] }
 base64 = "0.22"
+bytes = "1"
 crc32c = "0.6"
 fancy-regex = "0.22"
 form_urlencoded = "1"
+futures-util = "0.3"
+hadoop-native = "0.2"
+hdfs-native = "0.16"
 hyper = { version = "1", features = ["http1", "server"] }
 hyper-util = { version = "0.1", features = ["service", "tokio"] }
 include_dir = "0.7"
 jiff = "0.2"
 lz4_flex = { version = "0.11", default-features = false, features = ["safe-decode", "std"] }
 maud = "0.27"
+object_store = { version = "0.14", default-features = false, features = ["aws"] }
 percent-encoding = "2"
 prost = "0.14"
 prost-build = "0.14"
````

`crates/api/Cargo.toml`:

````diff
--- a/crates/api/Cargo.toml
+++ b/crates/api/Cargo.toml
@@ -15,9 +15,7 @@ serde.workspace = true
 serde_json.workspace = true
 shs-format = { path = "../format" }
 shs-replay = { path = "../replay" }
+tempfile.workspace = true
 tokio.workspace = true
 tokio-stream.workspace = true
 zip.workspace = true
-
-[dev-dependencies]
-tempfile.workspace = true
````

`crates/api/src/app.rs`:

````diff
--- a/crates/api/src/app.rs
+++ b/crates/api/src/app.rs
@@ -8,6 +8,7 @@ use anyhow::{Context, Result};
 use serde::Serialize;
 use shs_format::container::{BlockKind, Reader};
 use shs_format::peaks;
+use shs_format::place::Place;
 use shs_format::proto::{
     App, Clients, Environment, ExecutorSummary, Executors, JobData, Jobs, RddGraph, RddStorageInfo,
     Rdds, ResourceProfileInfo, ResourceProfiles, RuntimeInfo, SqlExecutions, StageData,
@@ -15,7 +16,6 @@ use shs_format::proto::{
 };
 use shs_format::tasks::TaskBlock;
 use std::collections::HashSet;
-use std::path::Path;
 use std::sync::{Arc, OnceLock};
 
 const JOB_STATUSES: [&str; 4] = ["RUNNING", "SUCCEEDED", "FAILED", "UNKNOWN"];
@@ -42,7 +42,7 @@ pub struct Sections {
 }
 
 impl OpenApp {
-    pub fn open(dir: &Path) -> Result<Self> {
+    pub fn open(dir: impl Into<Place>) -> Result<Self> {
         let reader = Reader::open(dir)?;
         let info = reader.message(BlockKind::App, 0, 0)?.context("no application block")?;
         let stages: Stages = reader.message(BlockKind::Stages, 0, 0)?.unwrap_or_default();
````

`crates/api/src/download.rs`:

````diff
--- a/crates/api/src/download.rs
+++ b/crates/api/src/download.rs
@@ -2,10 +2,9 @@
 use anyhow::{Context, Result};
 use axum::body::{Body, Bytes};
 use shs_format::json::civil;
+use shs_format::place::Place;
 use shs_replay::log::EventLog;
-use std::fs::File;
 use std::io::{Read, Take, Write};
-use std::path::PathBuf;
 use std::sync::{Arc, Mutex};
 use std::vec::IntoIter;
 use tokio::sync::Semaphore;
@@ -31,9 +30,7 @@ impl Download {
     /// `Err` when a log is gone.
     pub fn check(&self) -> Result<()> {
         for log in &self.logs {
-            for file in log.all_files()? {
-                std::fs::metadata(file)?;
-            }
+            log.all_files()?;
         }
         Ok(())
     }
@@ -94,9 +91,9 @@ struct Parts {
     zip: Option<ZipWriter<StreamWriter<Output>>>,
     output: Output,
     logs: IntoIter<EventLog>,
-    /// The files left in the current log, with their names in the zip file.
-    files: IntoIter<(String, PathBuf)>,
-    file: Option<(PathBuf, Take<File>)>,
+    /// The files left in the current log, with their names in the zip file and their sizes.
+    files: IntoIter<(String, Place, u64)>,
+    file: Option<(Place, Take<Box<dyn Read + Send>>)>,
 }
 
 impl Iterator for Parts {
@@ -125,15 +122,14 @@ impl Parts {
         let mut buffer = vec![0; PART];
         while self.output.0.lock().unwrap().len() < PART {
             if let Some((path, file)) = &mut self.file {
-                let read = file.read(&mut buffer).with_context(|| path.display().to_string())?;
+                let read = file.read(&mut buffer).with_context(|| path.to_string())?;
                 zip.write_all(&buffer[..read])?;
                 if read == 0 {
                     self.file = None;
                 }
-            } else if let Some((name, path)) = self.files.next() {
-                let file = File::open(&path).with_context(|| path.display().to_string())?;
-                // A log that is still written grows, so take what is there now.
-                let size = file.metadata()?.len();
+            } else if let Some((name, path, size)) = self.files.next() {
+                // A log that is still written grows, so take what was there before.
+                let file = path.open()?;
                 zip.start_file(name, options().large_file(is_large(size)))?;
                 self.file = Some((path, file.take(size)));
             } else if let Some(log) = self.logs.next() {
@@ -143,10 +139,10 @@ impl Parts {
                     zip.start_file(folder, options().unix_permissions(0o755))?;
                 }
                 let folder = folder.unwrap_or_default();
-                let named = log.all_files()?.into_iter().map(|path| {
-                    let name = path.file_name().unwrap_or_default().to_string_lossy();
-                    (format!("{folder}{name}"), path)
-                });
+                let named = log
+                    .all_files()?
+                    .into_iter()
+                    .map(|(path, size)| (format!("{folder}{}", path.name()), path, size));
                 self.files = named.collect::<Vec<_>>().into_iter();
             } else {
                 return Ok(false);
````

`crates/api/src/library.rs`:

````diff
--- a/crates/api/src/library.rs
+++ b/crates/api/src/library.rs
@@ -5,20 +5,22 @@ use crate::download::Download;
 use crate::query::Query;
 use crate::response::{Failure, Reply, Response, bad_request, json, not_found};
 use crate::settings::Settings;
-use anyhow::{Context, Result};
+use anyhow::Result;
 use serde::Serialize;
 use shs_format::container::{FILE_NAME, INDEX_NAME};
 use shs_format::json::date;
+use shs_format::place::{Entry, Place};
 use shs_format::proto::App;
 use shs_replay::convert::convert;
 use shs_replay::limits::Limits;
 use shs_replay::log::{EventLog, IN_PROGRESS};
 use std::cmp::Reverse;
-use std::collections::BTreeMap;
+use std::collections::{BTreeMap, HashSet};
 use std::ffi::OsString;
-use std::path::{Path, PathBuf};
-use std::sync::Arc;
-use std::time::SystemTime;
+use std::sync::{Arc, Mutex, PoisonError};
+
+/// How many files are opened at once. On S3 and HDFS this is mostly waiting.
+const AT_ONCE: usize = 32;
 
 #[derive(Default, Clone)]
 struct Application {
@@ -37,14 +39,19 @@ struct Attempt {
 /// The folder in which our Spark plugin writes, with a folder for each application attempt.
 #[derive(Clone)]
 struct Written {
-    dir: PathBuf,
-    /// By the name of the folder. `None` when it can't be read.
-    found: BTreeMap<OsString, (Version, Option<Arc<OpenApp>>)>,
+    dir: Place,
+    /// By the name of the folder.
+    found: BTreeMap<OsString, Found>,
 }
 
-/// Which file a folder has, with its size and when it last changed.
-#[derive(Clone, PartialEq)]
-struct Version(&'static str, u64, SystemTime);
+#[derive(Clone)]
+struct Found {
+    /// When the folder last changed.
+    modified: i64,
+    file: Entry,
+    /// `None` when it can't be read.
+    app: Option<Arc<OpenApp>>,
+}
 
 #[derive(Clone)]
 pub struct Library {
@@ -64,26 +71,27 @@ impl Library {
     /// Converts the logs that are new or changed since the last time, then opens all of them.
     /// A log that can't be read is skipped, and `report` is told why.
     pub fn open(
-        logs: &Path,
-        store: &Path,
+        logs: impl Into<Place>,
+        store: impl Into<Place>,
         limits: &Limits,
         mut report: impl FnMut(&str),
     ) -> Result<Self> {
+        let (logs, store) = (logs.into(), store.into());
         let scanned = crate::now();
         let mut apps: BTreeMap<String, Application> = BTreeMap::new();
-        let entries =
-            std::fs::read_dir(logs).with_context(|| format!("open {}", logs.display()))?;
-        let mut found = Vec::new();
-        for entry in entries {
-            let name = entry?.file_name();
-            if name.to_string_lossy().starts_with(['.', '_']) {
-                continue; // Spark skips hidden files too
+        let mut there: HashSet<OsString> = HashSet::new();
+        for entry in logs.list()? {
+            let name = entry.name.to_string_lossy();
+            // Spark skips hidden files too.
+            if !name.starts_with(['.', '_']) && (!entry.folder || name.starts_with("eventlog_v2_"))
+            {
+                there.insert(entry.name);
             }
-            let path = logs.join(&name);
-            if path.is_dir() && !name.to_string_lossy().starts_with("eventlog_v2_") {
-                continue;
-            }
-            match EventLog::find(&path) {
+        }
+        let names = there.iter().cloned().collect();
+        let mut found = Vec::new();
+        for (name, log) in at_once(names, |name| EventLog::find(logs.join(name))) {
+            match log {
                 Ok(log) => found.push((Reverse(log.modified), name, log)),
                 Err(error) => report(&format!("skipped {}: {error:#}", name.to_string_lossy())),
             }
@@ -91,12 +99,21 @@ impl Library {
         // Spark starts with the newest log. When two have the same attempt, the last one stays, and
         // the last one also gives the application its name.
         found.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
-        for (_, name, log) in found {
-            match open_one(&log, &store.join(&name), limits) {
+        let stored = store.entry()?.map(|_| store.list()).transpose()?.unwrap_or_default();
+        let stored: HashSet<_> = stored.into_iter().map(|entry| entry.name).collect();
+        let found = at_once(found, |(_, name, log)| {
+            stored.contains(name).then(|| open_stored(log, &store.join(name))).flatten()
+        });
+        for ((_, name, log), app) in found {
+            let opened = match app {
+                Some(app) => Ok((app, None)),
+                None => convert_one(&log, &store.join(&name), limits),
+            };
+            match opened {
                 Ok((app, stopped)) => {
                     let mut old = name.clone();
                     old.push(IN_PROGRESS);
-                    if matches!(logs.join(&old).try_exists(), Ok(false)) {
+                    if stored.contains(&old) && !there.contains(&old) {
                         remove_old(&store.join(&old), &app);
                     }
                     if let Some(stopped) = stopped {
@@ -107,7 +124,10 @@ impl Library {
                 Err(error) => report(&format!("skipped {}: {error:#}", name.to_string_lossy())),
             }
         }
-        let log_dir = std::fs::canonicalize(logs)?.display().to_string();
+        let log_dir = match logs.local() {
+            Some(path) => std::fs::canonicalize(path)?.display().to_string(),
+            None => logs.to_string(),
+        };
         let settings = Arc::default();
         Ok(Self { converted: apps.clone(), apps, written: None, settings, log_dir, scanned })
     }
@@ -126,8 +146,8 @@ impl Library {
     }
 
     /// Also shows what our Spark plugin writes in `dir`, from the next `refresh` on.
-    pub fn with_written(mut self, dir: &Path) -> Self {
-        self.written = Some(Written { dir: dir.to_owned(), found: BTreeMap::new() });
+    pub fn with_written(mut self, dir: impl Into<Place>) -> Self {
+        self.written = Some(Written { dir: dir.into(), found: BTreeMap::new() });
         self
     }
 
@@ -135,39 +155,50 @@ impl Library {
     /// until it changes, and `report` is told why.
     pub fn refresh(&mut self, mut report: impl FnMut(&str)) -> Result<()> {
         let Some(written) = &mut self.written else { return Ok(()) };
-        self.scanned = crate::now();
-        let context = || format!("open {}", written.dir.display());
-        let mut found = BTreeMap::new();
-        for entry in std::fs::read_dir(&written.dir).with_context(context)? {
-            let name = entry?.file_name();
-            let dir = written.dir.join(&name);
-            // Other files, and applications that have not started yet.
-            let Some(version) = version(&dir) else { continue };
-            let old = written.found.remove(&name);
-            let app = match old {
-                Some((old, app)) if old == version => app,
-                old => match OpenApp::open(&dir) {
-                    Ok(mut app) => {
-                        app.settings = self.settings.clone();
-                        if app.info.completed && app.info.dropped_events > 0 {
-                            let (id, dropped) = (&app.info.id, app.info.dropped_events);
-                            report(&format!("{id} lacks {dropped} events that Spark dropped"));
-                        }
-                        Some(Arc::new(app))
-                    }
-                    Err(error) => {
-                        report(&format!("skipped {}: {error:#}", name.to_string_lossy()));
-                        old.and_then(|(_, app)| app)
-                    }
-                },
+        let scanned = crate::now();
+        let folders = written.dir.folders(&|folder| {
+            written.found.get(&folder.name).is_some_and(|old| old.modified == folder.modified)
+        })?;
+        self.scanned = scanned;
+        let (mut found, mut changed) = (BTreeMap::new(), Vec::new());
+        for (folder, files) in folders {
+            let old = written.found.remove(&folder.name);
+            // Other folders, and applications that have not started yet, have no such file.
+            let file = match files {
+                Some(files) => history_file(files),
+                None => old.as_ref().map(|old| old.file.clone()),
             };
-            found.insert(name, (version, app));
+            let Some(file) = file else { continue };
+            let same = old.as_ref().is_some_and(|old| old.file == file);
+            let new = Found { modified: folder.modified, file, app: old.and_then(|old| old.app) };
+            if same {
+                found.insert(folder.name, new);
+            } else {
+                changed.push((folder.name, new));
+            }
+        }
+        for ((name, mut new), app) in
+            at_once(changed, |(name, _)| OpenApp::open(written.dir.join(name)))
+        {
+            match app {
+                Ok(mut app) => {
+                    app.settings = self.settings.clone();
+                    if app.info.completed && app.info.dropped_events > 0 {
+                        let (id, dropped) = (&app.info.id, app.info.dropped_events);
+                        report(&format!("{id} lacks {dropped} events that Spark dropped"));
+                    }
+                    new.app = Some(Arc::new(app));
+                }
+                Err(error) => {
+                    report(&format!("skipped {}: {error:#}", name.to_string_lossy()));
+                }
+            }
+            found.insert(name, new);
         }
         written.found = found;
 
         self.apps = self.converted.clone();
-        for (_, app) in written.found.values() {
-            let Some(app) = app else { continue };
+        for app in written.found.values().filter_map(|found| found.app.as_ref()) {
             let mut log = None;
             if let Some(other) = self.apps.get(&app.info.id).and_then(|known| {
                 known.attempts.iter().find(|other| other.app.info.attempt_id == app.info.attempt_id)
@@ -310,33 +341,64 @@ fn add(apps: &mut BTreeMap<String, Application>, attempt: Attempt) {
     entry.attempts.sort_by_key(|attempt| Reverse(attempt.app.info.start_time));
 }
 
-fn version(dir: &Path) -> Option<Version> {
-    [FILE_NAME, INDEX_NAME].into_iter().find_map(|name| {
-        let meta = std::fs::metadata(dir.join(name)).ok()?;
-        Some(Version(name, meta.len(), meta.modified().ok()?))
-    })
+/// The file that tells when the history of an application changed.
+fn history_file(files: Vec<Entry>) -> Option<Entry> {
+    let find = |name| files.iter().find(|file: &&Entry| file.name == name);
+    find(FILE_NAME).or_else(|| find(INDEX_NAME)).cloned()
+}
+
+/// Does the same with each item, for many of them at once, and gives them back in their order.
+fn at_once<T: Send, R: Send>(items: Vec<T>, work: impl Fn(&T) -> R + Sync) -> Vec<(T, R)> {
+    let workers = items.len().min(AT_ONCE);
+    let (left, done) = (Mutex::new(items.into_iter().enumerate()), Mutex::new(Vec::new()));
+    std::thread::scope(|scope| {
+        for _ in 0..workers {
+            scope.spawn(|| {
+                loop {
+                    let next = left.lock().unwrap_or_else(PoisonError::into_inner).next();
+                    let Some((at, item)) = next else { return };
+                    let result = work(&item);
+                    let mut done = done.lock().unwrap_or_else(PoisonError::into_inner);
+                    done.push((at, (item, result)));
+                }
+            });
+        }
+    });
+    let mut done = done.into_inner().unwrap_or_else(PoisonError::into_inner);
+    done.sort_unstable_by_key(|(at, _)| *at);
+    done.into_iter().map(|(_, both)| both).collect()
+}
+
+/// `None` when the log has to be converted again.
+fn open_stored(log: &EventLog, dir: &Place) -> Option<OpenApp> {
+    let app = OpenApp::open(dir).ok()?;
+    let same = (app.info.log_modified, app.info.log_completed) == (log.modified, log.completed);
+    same.then_some(app)
 }
 
 /// Also returns why the conversion stopped early, if it did.
-fn open_one(log: &EventLog, dir: &Path, limits: &Limits) -> Result<(OpenApp, Option<String>)> {
-    if let Ok(app) = OpenApp::open(dir)
-        && (app.info.log_modified, app.info.log_completed) == (log.modified, log.completed)
-    {
-        return Ok((app, None));
-    }
-    let stats = convert(log, dir, limits)?;
+fn convert_one(log: &EventLog, dir: &Place, limits: &Limits) -> Result<(OpenApp, Option<String>)> {
+    let stats = match dir.local() {
+        Some(dir) => convert(log, dir, limits)?,
+        None => {
+            let temp = tempfile::tempdir()?;
+            let stats = convert(log, temp.path(), limits)?;
+            dir.join(FILE_NAME).put(&temp.path().join(FILE_NAME))?;
+            stats
+        }
+    };
     Ok((OpenApp::open(dir)?, stats.stopped))
 }
 
 /// Spark takes the end off a log's name when the application ends. Removes the history file that
 /// was made before that, if there is one. A file that is not of the same application attempt is not
 /// ours, so it stays, and so does a folder with other files.
-fn remove_old(dir: &Path, app: &OpenApp) {
+fn remove_old(dir: &Place, app: &OpenApp) {
     if let Ok(old) = OpenApp::open(dir)
         && (&old.info.id, old.attempt()) == (&app.info.id, app.attempt())
-        && std::fs::remove_file(dir.join(FILE_NAME)).is_ok()
+        && dir.join(FILE_NAME).remove().is_ok()
     {
-        let _ = std::fs::remove_dir(dir);
+        let _ = dir.remove();
     }
 }
 
````

`crates/cli/Cargo.toml`:

````diff
--- a/crates/cli/Cargo.toml
+++ b/crates/cli/Cargo.toml
@@ -9,5 +9,6 @@ anyhow.workspace = true
 shs-api = { path = "../api" }
 shs-format = { path = "../format" }
 shs-replay = { path = "../replay" }
+shs-storage = { path = "../storage" }
 shs-web = { path = "../web" }
 tokio.workspace = true
````

`crates/cli/src/main.rs`:

````diff
--- a/crates/cli/src/main.rs
+++ b/crates/cli/src/main.rs
@@ -3,16 +3,19 @@ use shs_api::library::Library;
 use shs_api::settings::Settings as ApiSettings;
 use shs_format::columns::{METRICS, TASK_ID, metric};
 use shs_format::container::{BlockKind, FILE_NAME, Reader};
+use shs_format::place::Place;
 use shs_format::proto::{App, Stages};
 use shs_format::tasks::TaskBlock;
 use shs_replay::convert::convert;
 use shs_replay::limits::Limits;
 use shs_replay::log::EventLog;
 use shs_replay::properties::Properties;
+use shs_storage::Storage;
 use shs_web::Site;
 use shs_web::server::{Current, serve};
 use shs_web::settings::Settings as WebSettings;
 use shs_web::text::Clock;
+use std::collections::HashMap;
 use std::path::Path;
 use std::time::{Duration, Instant};
 
@@ -24,12 +27,14 @@ const USAGE: &str = "usage:
   shs bench <output folder>
   shs serve <folder of event logs> <folder for history files> [address, 127.0.0.1:18080]
 Put --properties-file <file> first to use the settings of Spark's history server for its limits and
-pages, such as spark.ui.retainedJobs.";
+pages, such as spark.ui.retainedJobs, and to reach S3, such as spark.hadoop.fs.s3a.endpoint. Event
+logs and history files can be on a disk, on S3 (s3a://bucket/folder), or on HDFS. For HDFS, set
+HADOOP_CONF_DIR.";
 
 fn main() -> Result<()> {
     let args: Vec<String> = std::env::args().skip(1).collect();
     let mut args: Vec<_> = args.iter().map(String::as_str).collect();
-    let mut written = None;
+    let (mut written, mut hadoop) = (None, HashMap::new());
     let (mut limits, mut settings) =
         (Limits::default(), (ApiSettings::default(), WebSettings::default()));
     if let ["--properties-file", file, ..] = args[..] {
@@ -37,23 +42,26 @@ fn main() -> Result<()> {
         let text = String::from_utf8_lossy(&text);
         limits = Limits::from_properties(&text)?;
         settings = (ApiSettings::from_properties(&text)?, WebSettings::from_properties(&text)?);
-        written = Properties::parse(&text)?.text("spark.fasthistory.dir").map(str::to_owned);
+        let all = Properties::parse(&text)?;
+        written = all.text("spark.fasthistory.dir").map(str::to_owned);
+        hadoop = all.under("spark.hadoop.");
         args.drain(..2);
     }
+    let storage = Storage::new(hadoop);
+    let written = written.map(|dir| storage.place(&dir)).transpose()?;
     match args[..] {
-        ["convert", log, out] => run_convert(Path::new(log), Path::new(out), &limits),
-        ["bench", dir] => run_bench(Path::new(dir)),
-        ["serve", logs, store] => {
-            run_serve(logs, store, "127.0.0.1:18080", &limits, settings, written.as_deref())
-        }
-        ["serve", logs, store, address] => {
-            run_serve(logs, store, address, &limits, settings, written.as_deref())
+        ["convert", log, out] => run_convert(&storage.place(log)?, Path::new(out), &limits),
+        ["bench", dir] => run_bench(&storage.place(dir)?),
+        ["serve", logs, store, ref address @ ..] if address.len() < 2 => {
+            let address = address.first().unwrap_or(&"127.0.0.1:18080");
+            let (logs, store) = (storage.place(logs)?, storage.place(store)?);
+            run_serve(&logs, &store, address, &limits, settings, written)
         }
         _ => bail!("{USAGE}"),
     }
 }
 
-fn run_convert(log: &Path, out: &Path, limits: &Limits) -> Result<()> {
+fn run_convert(log: &Place, out: &Path, limits: &Limits) -> Result<()> {
     let start = Instant::now();
     let stats = convert(&EventLog::find(log)?, out, limits)?;
     if let Some(stopped) = &stats.stopped {
@@ -73,7 +81,7 @@ fn run_convert(log: &Path, out: &Path, limits: &Limits) -> Result<()> {
 }
 
 /// Times what a page needs: opening the job, then one sorted page of its largest stage.
-fn run_bench(dir: &Path) -> Result<()> {
+fn run_bench(dir: &Place) -> Result<()> {
     let start = Instant::now();
     let reader = Reader::open(dir)?;
     let app: App = reader.message(BlockKind::App, 0, 0)?.context("no application block")?;
@@ -97,27 +105,27 @@ fn run_bench(dir: &Path) -> Result<()> {
 }
 
 fn run_serve(
-    logs: &str,
-    store: &str,
+    logs: &Place,
+    store: &Place,
     address: &str,
     limits: &Limits,
     (api, mut web): (ApiSettings, WebSettings),
-    written: Option<&str>,
+    written: Option<Place>,
 ) -> Result<()> {
     // Spark also takes this from the environment, where YARN puts it.
     web.proxy_base = web.proxy_base.or_else(|| std::env::var("APPLICATION_WEB_PROXY_BASE").ok());
     let start = Instant::now();
     let mut library =
-        Library::open(Path::new(logs), Path::new(store), limits, |problem| eprintln!("{problem}"))?
-            .with_settings(api);
+        Library::open(logs, store, limits, |problem| eprintln!("{problem}"))?.with_settings(api);
+    let watched = written.is_some();
     if let Some(dir) = written {
-        library = library.with_written(Path::new(dir));
+        library = library.with_written(&dir);
         library.refresh(|problem| eprintln!("{problem}"))?;
     }
     let seconds = start.elapsed().as_secs_f64();
     println!("{} applications ready in {seconds:.1} s", library.len());
     let site = Current::new(Site { library, settings: web, clock: Clock::system() });
-    if written.is_some() {
+    if watched {
         let site = site.clone();
         std::thread::spawn(move || refresh(&site));
     }
````

`crates/format/src/container.rs`:

````diff
--- a/crates/format/src/container.rs
+++ b/crates/format/src/container.rs
@@ -1,13 +1,17 @@
 //! File layout: MAGIC, version, blocks, index, index length, index checksum, MAGIC.
+use crate::place::{Entry, Place};
 use crate::proto::{BlockRef, Index, SharedBlock};
 use anyhow::{Context, Result, bail, ensure};
 use prost::Message;
 use std::cell::RefCell;
 use std::collections::HashMap;
+use std::ffi::OsStr;
+use std::fmt::Display;
 use std::fs::{File, Permissions};
-use std::io::{BufWriter, ErrorKind, Write};
+use std::io::{BufWriter, ErrorKind, Read, Write};
 use std::os::unix::fs::{FileExt, PermissionsExt};
 use std::path::{Path, PathBuf};
+use std::sync::{PoisonError, RwLock};
 use zstd::bulk::{Compressor, Decompressor};
 
 const MAGIC: &[u8; 4] = b"SHSF";
@@ -19,6 +23,9 @@ pub const FILE_NAME: &str = "app.shs";
 pub const PART_NAME: &str = "app.shs.tmp";
 /// What `app.shs.tmp` lacks to be read while the application runs, or after it was killed.
 pub const INDEX_NAME: &str = "index.shs";
+/// Other storage than a disk has `app.shs.tmp` in parts, as most of it can't add to a file. The name
+/// of a part has the position at which it starts. It can grow, and then replaces those after it.
+const PART_START: &str = "part-";
 const INDEX_TEMP_NAME: &str = "index.shs.tmp";
 const ZSTD_LEVEL: i32 = 3;
 
@@ -208,17 +215,33 @@ impl Writer {
 
 /// Reads single blocks by key. Opening reads only the index.
 pub struct Reader {
-    path: PathBuf,
-    /// The files of an application that was saved while it ran. They stay open, because the writer
-    /// replaces them. `app.shs` is opened again for each read, because a server can have more
-    /// readers than it may have open files.
-    saved: Option<[File; 2]>,
+    files: Files,
     blocks: HashMap<(u32, u64, u64), BlockRef>,
 }
 
+enum Files {
+    /// `app.shs`, which is opened again for each read, because a server can have more readers than
+    /// it may have open files.
+    Done(PathBuf),
+    /// The files of an application that was saved while it ran. They stay open, because the writer
+    /// replaces them.
+    Saved(PathBuf, [File; 2]),
+    /// `index.shs` is in memory, for the same reason. It is empty when there is an `app.shs`.
+    Remote { dir: Place, parts: RwLock<Vec<Part>>, index: Vec<u8> },
+}
+
+/// A file on other storage that has a part of `app.shs` or all of it.
+#[derive(Clone)]
+struct Part {
+    start: u64,
+    entry: Entry,
+}
+
 impl Reader {
     /// Opens `app.shs`, or what was saved while the application ran.
-    pub fn open(dir: &Path) -> Result<Self> {
+    pub fn open(dir: impl Into<Place>) -> Result<Self> {
+        let place = dir.into();
+        let Some(dir) = place.local() else { return Self::open_remote(place) };
         let path = dir.join(FILE_NAME);
         match File::open(&path) {
             Err(error) if error.kind() == ErrorKind::NotFound && dir.join(INDEX_NAME).exists() => {
@@ -229,39 +252,86 @@ impl Reader {
                 let path = dir.join(INDEX_NAME);
                 let file = File::open(&path).with_context(|| format!("open {}", path.display()))?;
                 let sizes = [part.metadata()?.len(), file.metadata()?.len()];
-                let blocks = read_index(&file, &path, &sizes)?;
-                Ok(Self { path, saved: Some([part, file]), blocks })
+                let blocks = read_index(&path.display(), &sizes, |at, len| read(&file, at, len))?;
+                Ok(Self { files: Files::Saved(path, [part, file]), blocks })
             }
             file => {
                 let file = file.with_context(|| format!("open {}", path.display()))?;
-                let blocks = read_index(&file, &path, &[file.metadata()?.len()])?;
-                Ok(Self { path, saved: None, blocks })
+                let sizes = [file.metadata()?.len()];
+                let blocks = read_index(&path.display(), &sizes, |at, len| read(&file, at, len))?;
+                Ok(Self { files: Files::Done(path), blocks })
             }
         }
     }
 
+    fn open_remote(dir: Place) -> Result<Self> {
+        let (mut index, mut parts) = (Vec::new(), parts(&dir)?);
+        let mut path = dir.join(FILE_NAME);
+        if !is_done(&parts) {
+            path = dir.join(INDEX_NAME);
+            path.open()?.read_to_end(&mut index).with_context(|| format!("read {path}"))?;
+            // The parts that an index needs are there before it.
+            parts = self::parts(&dir)?;
+        }
+        let end = parts.iter().map(|part| part.start + part.entry.size).max().unwrap_or(0);
+        let blocks = match index.is_empty() {
+            true => read_index(&path, &[end], |at, len| path.read(&parts[0].entry, at, len))?,
+            false => read_index(&path, &[end, index.len() as u64], |at, len| {
+                Ok(index[at as usize..][..len].to_vec())
+            })?,
+        };
+        Ok(Self { files: Files::Remote { dir, parts: RwLock::new(parts), index }, blocks })
+    }
+
     /// Returns `None` when the job has no such block.
     pub fn read(&self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<Vec<u8>>> {
         let Some(block) = self.blocks.get(&(kind as u32, key_a, key_b)) else { return Ok(None) };
-        let opened;
-        let file = match &self.saved {
-            Some(files) => &files[block.file as usize],
-            None => {
-                opened = File::open(&self.path)
-                    .with_context(|| format!("open {}", self.path.display()))?;
-                &opened
+        let len = block.len as usize;
+        let bytes = match &self.files {
+            Files::Done(path) => {
+                let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
+                read(&file, block.offset, len)?
+            }
+            Files::Saved(_, files) => read(&files[block.file as usize], block.offset, len)?,
+            Files::Remote { index, .. } if block.file == 1 => {
+                index[block.offset as usize..][..len].to_vec()
+            }
+            Files::Remote { dir, parts, .. } => {
+                let known = parts.read().unwrap_or_else(PoisonError::into_inner).clone();
+                match read_parts(dir, &known, block.offset, len) {
+                    Ok(bytes) => bytes,
+                    // They can have been replaced by a longer one, or by `app.shs`.
+                    Err(error) => {
+                        let now = self::parts(dir)?;
+                        if now
+                            .iter()
+                            .map(|part| &part.entry)
+                            .eq(known.iter().map(|part| &part.entry))
+                        {
+                            return Err(error);
+                        }
+                        let bytes = read_parts(dir, &now, block.offset, len)?;
+                        *parts.write().unwrap_or_else(PoisonError::into_inner) = now;
+                        bytes
+                    }
+                }
             }
         };
-        let mut bytes = vec![0; block.len as usize];
-        file.read_exact_at(&mut bytes, block.offset)?;
         ensure!(
             crc32c::crc32c(&bytes) == block.crc32c,
             "{kind:?} block {key_a}/{key_b} of {} is damaged. Delete this file and restart the server to convert the event log again",
-            self.path.display()
+            self.path()
         );
         Ok(Some(bytes))
     }
 
+    fn path(&self) -> String {
+        match &self.files {
+            Files::Done(path) | Files::Saved(path, _) => path.display().to_string(),
+            Files::Remote { dir, .. } => dir.join(FILE_NAME).to_string(),
+        }
+    }
+
     pub fn message<M: Message + Default>(
         &self,
         kind: BlockKind,
@@ -295,39 +365,78 @@ impl Reader {
     }
 }
 
-/// Reads the index at the end of `file`, the last of the files that it is for.
+fn read(file: &File, offset: u64, len: usize) -> Result<Vec<u8>> {
+    let mut bytes = vec![0; len];
+    file.read_exact_at(&mut bytes, offset)?;
+    Ok(bytes)
+}
+
+/// The files that have what the writer has in `app.shs.tmp` or `app.shs`, in their order.
+fn parts(dir: &Place) -> Result<Vec<Part>> {
+    let found = dir.list()?;
+    if let Some(entry) = found.iter().find(|entry| entry.name == FILE_NAME) {
+        return Ok(vec![Part { start: 0, entry: entry.clone() }]);
+    }
+    let start = |name: &OsStr| {
+        name.to_str()?.strip_prefix(PART_START)?.strip_suffix(".shs")?.parse::<u64>().ok()
+    };
+    let part = |entry: Entry| Some(Part { start: start(&entry.name)?, entry });
+    let mut parts: Vec<_> = found.into_iter().filter_map(part).collect();
+    parts.sort_by_key(|part| part.start);
+    Ok(parts)
+}
+
+fn is_done(parts: &[Part]) -> bool {
+    matches!(parts, [part] if part.entry.name == FILE_NAME)
+}
+
+/// A block can be in several parts, and several parts can have it.
+fn read_parts(dir: &Place, parts: &[Part], offset: u64, len: usize) -> Result<Vec<u8>> {
+    let (mut at, end) = (offset, offset + len as u64);
+    let mut bytes = Vec::with_capacity(len);
+    while at < end {
+        let has = |part: &&Part| (part.start..part.start + part.entry.size).contains(&at);
+        let part = parts.iter().find(has);
+        let part = part.with_context(|| format!("{dir} lacks a part"))?;
+        let until = end.min(part.start + part.entry.size);
+        let file = dir.join(&part.entry.name);
+        bytes.extend(file.read(&part.entry, at - part.start, (until - at) as usize)?);
+        at = until;
+    }
+    Ok(bytes)
+}
+
+/// Reads the index at the end of the last of the files that it is for.
 fn read_index(
-    file: &File,
-    path: &Path,
+    path: &dyn Display,
     sizes: &[u64],
+    read: impl Fn(u64, usize) -> Result<Vec<u8>>,
 ) -> Result<HashMap<(u32, u64, u64), BlockRef>> {
     let size = sizes[sizes.len() - 1];
-    ensure!(size >= HEADER_LEN + TRAILER_LEN, "{} is too short", path.display());
+    ensure!(size >= HEADER_LEN + TRAILER_LEN, "{path} is too short");
 
-    let mut header = [0; HEADER_LEN as usize];
-    file.read_exact_at(&mut header, 0)?;
-    ensure!(&header[..4] == MAGIC, "{} is not a history file", path.display());
+    // The end first, because other storage reads some more before it, and keeps that.
+    let trailer = read(size - TRAILER_LEN, TRAILER_LEN as usize)?;
+    let header = read(0, HEADER_LEN as usize)?;
+    ensure!(&header[..4] == MAGIC, "{path} is not a history file");
     let version = u16::from_le_bytes([header[4], header[5]]);
     if version != VERSION {
-        bail!("{} has format version {version}, this server reads {VERSION}", path.display());
+        bail!("{path} has format version {version}, this server reads {VERSION}");
     }
 
-    let mut trailer = [0; TRAILER_LEN as usize];
-    file.read_exact_at(&mut trailer, size - TRAILER_LEN)?;
-    ensure!(&trailer[8..] == MAGIC, "{} is incomplete", path.display());
+    ensure!(&trailer[8..] == MAGIC, "{path} is incomplete");
     let len = u32::from_le_bytes(trailer[..4].try_into()?) as u64;
     let crc = u32::from_le_bytes(trailer[4..8].try_into()?);
-    ensure!(len <= size - HEADER_LEN - TRAILER_LEN, "{} has a damaged index", path.display());
-    let mut index = vec![0; len as usize];
-    file.read_exact_at(&mut index, size - TRAILER_LEN - len)?;
-    ensure!(crc32c::crc32c(&index) == crc, "{} has a damaged index", path.display());
+    ensure!(len <= size - HEADER_LEN - TRAILER_LEN, "{path} has a damaged index");
+    let index = read(size - TRAILER_LEN - len, len as usize)?;
+    ensure!(crc32c::crc32c(&index) == crc, "{path} has a damaged index");
 
     let index = Index::decode(index.as_slice())?;
     let fits = |block: &BlockRef| {
         let end = block.offset.checked_add(block.len);
         sizes.get(block.file as usize).zip(end).is_some_and(|(size, end)| end <= *size)
     };
-    ensure!(index.blocks.iter().all(fits), "{} has a damaged index", path.display());
+    ensure!(index.blocks.iter().all(fits), "{path} has a damaged index");
     Ok(index.blocks.into_iter().map(|b| ((b.kind, b.key_a, b.key_b), b)).collect())
 }
 
````

`crates/format/src/lib.rs`:

````diff
--- a/crates/format/src/lib.rs
+++ b/crates/format/src/lib.rs
@@ -3,6 +3,7 @@ pub mod columns;
 pub mod container;
 pub mod json;
 pub mod peaks;
+pub mod place;
 pub mod tasks;
 pub mod text;
 
````

`crates/format/src/place.rs` (new):

````rust
//! Files and folders on a disk, or on storage that the crate `shs-storage` reaches.
use anyhow::{Context, Result};
use std::ffi::OsString;
use std::fmt;
use std::fs::{File, Metadata};
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

/// What storage knows about a file or folder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub name: OsString,
    pub folder: bool,
    pub size: u64,
    /// In milliseconds since 1970. 0 when the storage doesn't have it, as S3 for a folder.
    pub modified: i64,
}

/// A folder and what is in it. `None` when the caller of `Place::folders` knows that already, or when
/// it can't be read.
pub type Listed = (Entry, Option<Vec<Entry>>);

/// Storage that is not a disk. A path starts with a slash and has no other at its end.
pub trait Remote: Send + Sync {
    /// What all paths follow, such as `s3a://bucket`.
    fn url(&self) -> &str;
    fn entry(&self, path: &str) -> Result<Option<Entry>>;
    /// A folder that is not there may be an error or empty.
    fn list(&self, path: &str) -> Result<Vec<Entry>>;
    fn folders(&self, path: &str, known: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>>;
    /// Reads a part of the file that `entry` is of. It may keep it for the next time.
    fn read(&self, path: &str, entry: &Entry, offset: u64, len: usize) -> Result<Vec<u8>>;
    /// Reads the file from its start.
    fn open(&self, path: &str) -> Result<Box<dyn Read + Send>>;
    /// Copies a file from the disk. Others see it when it is complete, or not at all.
    fn put(&self, path: &str, from: &Path) -> Result<()>;
    /// Deletes a file, or a folder that is empty.
    fn remove(&self, path: &str) -> Result<()>;
}

#[derive(Clone)]
pub struct Place {
    remote: Option<Arc<dyn Remote>>,
    path: PathBuf,
}

impl<P: AsRef<Path> + ?Sized> From<&P> for Place {
    fn from(path: &P) -> Self {
        Self { remote: None, path: path.as_ref().to_owned() }
    }
}

impl From<&Place> for Place {
    fn from(place: &Place) -> Self {
        place.clone()
    }
}

impl fmt::Display for Place {
    fn fmt(&self, out: &mut fmt::Formatter) -> fmt::Result {
        write!(
            out,
            "{}{}",
            self.remote.as_ref().map_or("", |remote| remote.url()),
            self.path.display()
        )
    }
}

impl fmt::Debug for Place {
    fn fmt(&self, out: &mut fmt::Formatter) -> fmt::Result {
        write!(out, "{self}")
    }
}

impl PartialEq for Place {
    fn eq(&self, other: &Self) -> bool {
        let url = |place: &Self| place.remote.as_ref().map(|remote| remote.url().to_owned());
        self.path == other.path && url(self) == url(other)
    }
}

impl Place {
    pub fn remote(remote: Arc<dyn Remote>, path: &str) -> Self {
        let path = format!("/{}", path.trim_matches('/'));
        Self { remote: Some(remote), path: path.into() }
    }

    /// The path, if this is on a disk.
    pub fn local(&self) -> Option<&Path> {
        self.remote.is_none().then_some(&self.path)
    }

    pub fn join(&self, name: impl AsRef<Path>) -> Self {
        Self { remote: self.remote.clone(), path: self.path.join(name) }
    }

    pub fn name(&self) -> std::borrow::Cow<'_, str> {
        self.path.file_name().unwrap_or_default().to_string_lossy()
    }

    /// `None` when it doesn't exist.
    pub fn entry(&self) -> Result<Option<Entry>> {
        let found = match &self.remote {
            Some(remote) => remote.entry(&self.text()),
            None => match std::fs::metadata(&self.path) {
                Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
                found => found
                    .map_err(Into::into)
                    .and_then(|meta| entry(self.path.file_name().unwrap_or_default().into(), &meta))
                    .map(Some),
            },
        };
        found.with_context(|| format!("open {self}"))
    }

    pub fn list(&self) -> Result<Vec<Entry>> {
        let found = match &self.remote {
            Some(remote) => remote.list(&self.text()),
            None => list(&self.path),
        };
        found.with_context(|| format!("open {self}"))
    }

    /// The folders in this one, with what is in them. May leave that out for those that are `known`,
    /// where asking for it takes long.
    pub fn folders(&self, known: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>> {
        let found = match &self.remote {
            Some(remote) => remote.folders(&self.text(), known),
            None => list(&self.path).map(|all| {
                let folders = all.into_iter().filter(|entry| entry.folder);
                let listed = |entry: Entry| {
                    let files = list(&self.path.join(&entry.name)).ok();
                    (entry, files)
                };
                folders.map(listed).collect()
            }),
        };
        found.with_context(|| format!("open {self}"))
    }

    /// Reads a file from its start.
    pub fn open(&self) -> Result<Box<dyn Read + Send>> {
        let opened = match &self.remote {
            Some(remote) => remote.open(&self.text()),
            None => File::open(&self.path).map(|file| Box::new(file) as _).map_err(Into::into),
        };
        opened.with_context(|| format!("open {self}"))
    }

    /// Copies a file from the disk. Others see it when it is complete, or not at all.
    pub fn put(&self, from: &Path) -> Result<()> {
        let done = match &self.remote {
            Some(remote) => remote.put(&self.text(), from),
            None => std::fs::copy(from, &self.path).map(drop).map_err(Into::into),
        };
        done.with_context(|| format!("write {self}"))
    }

    /// Deletes a file, or a folder that is empty.
    pub fn remove(&self) -> Result<()> {
        let done = match &self.remote {
            Some(remote) => remote.remove(&self.text()),
            None if self.path.is_dir() => std::fs::remove_dir(&self.path).map_err(Into::into),
            None => std::fs::remove_file(&self.path).map_err(Into::into),
        };
        done.with_context(|| format!("delete {self}"))
    }

    /// Reads a part of a file that is not on a disk.
    pub(crate) fn read(&self, entry: &Entry, offset: u64, len: usize) -> Result<Vec<u8>> {
        let remote = self.remote.as_ref().context("this file is on a disk")?;
        remote.read(&self.text(), entry, offset, len).with_context(|| format!("read {self}"))
    }

    /// The paths of other storage are texts, as they were made from some.
    fn text(&self) -> std::borrow::Cow<'_, str> {
        self.path.to_string_lossy()
    }
}

fn list(folder: &Path) -> Result<Vec<Entry>> {
    let mut found = Vec::new();
    for file in std::fs::read_dir(folder)? {
        let file = file?;
        // This follows links. What is gone by now, or is a link to nothing, is left out.
        if let Ok(meta) = std::fs::metadata(file.path()) {
            found.push(entry(file.file_name(), &meta)?);
        }
    }
    Ok(found)
}

fn entry(name: OsString, meta: &Metadata) -> Result<Entry> {
    let modified = meta.modified()?.duration_since(UNIX_EPOCH).unwrap_or_default();
    Ok(Entry {
        name,
        folder: meta.is_dir(),
        size: meta.len(),
        modified: modified.as_millis() as i64,
    })
}
````

`crates/replay/src/convert.rs`:

````diff
--- a/crates/replay/src/convert.rs
+++ b/crates/replay/src/convert.rs
@@ -7,8 +7,9 @@ use anyhow::{Context, Result};
 use rayon::prelude::*;
 use serde_json::error::Category;
 use shs_format::container::Writer;
+use shs_format::place::Place;
 use std::io::Read;
-use std::path::{Path, PathBuf};
+use std::path::Path;
 use std::sync::Arc;
 use std::sync::mpsc::{SyncSender, sync_channel};
 
@@ -33,7 +34,7 @@ pub struct Stats {
 
 /// Whole lines from one log file.
 pub(crate) struct Chunk {
-    pub path: Arc<PathBuf>,
+    pub path: Arc<Place>,
     pub text: Vec<u8>,
 }
 
@@ -80,7 +81,7 @@ pub fn convert(log: &EventLog, out_dir: &Path, limits: &Limits) -> Result<Stats>
             }
         });
         let parsed = parsed; // dropped on return, which stops the other two
-        let (mut file, mut lines_before) = (Arc::new(PathBuf::new()), 0);
+        let (mut file, mut lines_before) = (Arc::new(Place::from("")), 0);
         let mut broken_end: Option<anyhow::Error> = None;
         for batch in &parsed {
             for chunk in batch? {
@@ -97,7 +98,7 @@ pub fn convert(log: &EventLog, out_dir: &Path, limits: &Limits) -> Result<Stats>
                 }
                 if let Some(problem) = chunk.problem {
                     let line = lines_before + chunk.lines + 1;
-                    let error = problem.error.context(format!("{}, line {line}", file.display()));
+                    let error = problem.error.context(format!("{file}, line {line}"));
                     match problem.kind {
                         Kind::Unexpected => {
                             stats.stopped = Some(format!("{error:#}"));
@@ -132,7 +133,7 @@ pub fn convert(log: &EventLog, out_dir: &Path, limits: &Limits) -> Result<Stats>
 fn find_end(log: &EventLog) -> Result<Option<AppEnd>> {
     let mut end = None;
     if let Some(last) = log.files.last() {
-        let size = std::fs::metadata(last)?.len();
+        let size = last.entry()?.with_context(|| format!("{last} is gone"))?.size;
         last_end(last, size.saturating_sub(LIST_TAIL_BYTES), &mut end)?;
     }
     if end.is_none() {
@@ -147,9 +148,9 @@ fn find_end(log: &EventLog) -> Result<Option<AppEnd>> {
 
 /// Looks only at the events that Spark's list needs. Returns false if one of them is bad, as Spark
 /// then reads no further.
-fn last_end(path: &Path, skip: u64, end: &mut Option<AppEnd>) -> Result<bool> {
+fn last_end(path: &Place, skip: u64, end: &mut Option<AppEnd>) -> Result<bool> {
     let mut input = log::open(path, false)?;
-    let context = || format!("read {}", path.display());
+    let context = || format!("read {path}");
     std::io::copy(&mut (&mut input).take(skip), &mut std::io::sink()).with_context(context)?;
     let (mut carry, mut text) = (Vec::new(), Vec::new());
     while log::next_chunk(&mut *input, &mut carry, &mut text, CHUNK_BYTES, MAX_LINE_BYTES)
@@ -170,14 +171,14 @@ fn last_end(path: &Path, skip: u64, end: &mut Option<AppEnd>) -> Result<bool> {
     Ok(true)
 }
 
-fn read_file(path: &Path, cut_off_is_end: bool, send: &SyncSender<Result<Chunk>>) -> Result<()> {
-    let path = Arc::new(path.to_owned());
+fn read_file(path: &Place, cut_off_is_end: bool, send: &SyncSender<Result<Chunk>>) -> Result<()> {
+    let path = Arc::new(path.clone());
     let mut input = log::open(&path, cut_off_is_end)?;
     let mut carry = Vec::new();
     loop {
         let mut text = Vec::with_capacity(CHUNK_BYTES + (64 << 10));
         let more = log::next_chunk(&mut *input, &mut carry, &mut text, CHUNK_BYTES, MAX_LINE_BYTES)
-            .with_context(|| format!("read {}", path.display()))?;
+            .with_context(|| format!("read {path}"))?;
         if !more || send.send(Ok(Chunk { path: path.clone(), text })).is_err() {
             return Ok(());
         }
@@ -185,7 +186,7 @@ fn read_file(path: &Path, cut_off_is_end: bool, send: &SyncSender<Result<Chunk>>
 }
 
 pub(crate) struct Parsed {
-    path: Arc<PathBuf>,
+    path: Arc<Place>,
     bytes: u64,
     pub events: Vec<Event>,
     /// All lines, or how many come before the problem.
````

`crates/replay/src/follow.rs`:

````diff
--- a/crates/replay/src/follow.rs
+++ b/crates/replay/src/follow.rs
@@ -5,8 +5,9 @@ use crate::limits::Limits;
 use crate::state::State;
 use anyhow::{Context, Result};
 use shs_format::container::Writer;
+use shs_format::place::Place;
 use std::io::{ErrorKind, Read};
-use std::path::{Path, PathBuf};
+use std::path::Path;
 use std::sync::Arc;
 use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
 use std::time::{Duration, Instant};
@@ -33,7 +34,7 @@ pub fn follow(
     let (send, lines) = sync_channel(WAITING);
     std::thread::spawn(move || read_lines(input, &send));
 
-    let path = Arc::new(PathBuf::from("the events"));
+    let path = Arc::new(Place::from("the events"));
     let mut save_at = Instant::now() + interval;
     let (mut changed, mut stopped) = (false, false);
     while let Some(text) = next(&lines, changed.then_some(save_at)) {
````

`crates/replay/src/log.rs`:

````diff
--- a/crates/replay/src/log.rs
+++ b/crates/replay/src/log.rs
@@ -1,10 +1,8 @@
 //! Finds an event log's files and opens each as a stream of lines.
 use crate::codecs::Blocks;
 use anyhow::{Context, Result, bail, ensure};
-use std::fs::File;
+use shs_format::place::{Entry, Place};
 use std::io::{BufReader, ErrorKind, Read};
-use std::path::{Path, PathBuf};
-use std::time::UNIX_EPOCH;
 
 const COMPACTED: &str = ".compact";
 /// The end of the name of a log that the application still writes.
@@ -14,11 +12,11 @@ pub const IN_PROGRESS: &str = ".inprogress";
 #[derive(Debug, Clone, PartialEq)]
 pub struct EventLog {
     /// The file or folder.
-    pub path: PathBuf,
+    pub path: Place,
     /// The folder's name. `None` for a single file.
     pub folder: Option<String>,
     /// The files to read, in write order.
-    pub files: Vec<PathBuf>,
+    pub files: Vec<Place>,
     /// False while the application writes the log, and for good if it was killed. Then the end of
     /// a file can be missing.
     pub completed: bool,
@@ -27,86 +25,80 @@ pub struct EventLog {
 }
 
 impl EventLog {
-    pub fn find(path: &Path) -> Result<Self> {
-        if !path.is_dir() {
-            let files = vec![path.to_owned()];
-            let completed = !name(path).trim_end_matches(COMPACTED).ends_with(IN_PROGRESS);
-            let modified = modified(path)?;
-            return Ok(Self { path: path.to_owned(), folder: None, files, completed, modified });
+    pub fn find(path: impl Into<Place>) -> Result<Self> {
+        let path = path.into();
+        let entry = path.entry()?.with_context(|| format!("{path} is not there"))?;
+        if !entry.folder {
+            let completed = !path.name().trim_end_matches(COMPACTED).ends_with(IN_PROGRESS);
+            let (files, modified) = (vec![path.clone()], entry.modified);
+            return Ok(Self { path, folder: None, files, completed, modified });
         }
-        let all_files = list(path)?;
-        let status = all_files.iter().find(|path| name(path).starts_with("appstatus_"));
-        let status = status.with_context(|| format!("{} has no appstatus file", path.display()))?;
-        let completed = !name(status).ends_with(IN_PROGRESS);
+        let all_files = list(&path)?;
+        let status = all_files.iter().map(name).find(|name| name.starts_with("appstatus_"));
+        let status = status.with_context(|| format!("{path} has no appstatus file"))?;
+        let completed = !status.ends_with(IN_PROGRESS);
 
         let mut parts = Vec::new();
-        for path in &all_files {
-            let name = name(path);
+        for entry in &all_files {
+            let name = name(entry);
             if let Some(rest) = name.strip_prefix("events_") {
                 let number = rest.split('_').next().unwrap_or_default();
                 let number: u64 =
                     number.parse().with_context(|| format!("bad log file name {name}"))?;
-                parts.push((number, name.ends_with(COMPACTED), path.clone()));
+                parts.push((number, name.ends_with(COMPACTED), entry));
             }
         }
-        parts.sort();
+        parts.sort_by(|a, b| (a.0, a.1, &a.2.name).cmp(&(b.0, b.1, &b.2.name)));
         // A compacted file holds what still matters of all files up to its number.
         if let Some(last) = parts.iter().rposition(|(_, compacted, _)| *compacted) {
             parts.drain(..last);
         }
         for pair in parts.windows(2) {
             let (last, next) = (pair[0].0, pair[1].0);
-            ensure!(next == last + 1, "{}: events_{next} follows events_{last}", path.display());
+            ensure!(next == last + 1, "{path}: events_{next} follows events_{last}");
         }
-        let files: Vec<_> = parts.into_iter().map(|(_, _, path)| path).collect();
-        let last =
-            files.last().with_context(|| format!("{} has no event files", path.display()))?;
-        let modified = modified(last)?;
-        let folder = Some(name(path).into_owned());
-        Ok(Self { path: path.to_owned(), folder, files, completed, modified })
+        let last = parts.last().with_context(|| format!("{path} has no event files"))?;
+        let modified = last.2.modified;
+        let files = parts.iter().map(|(_, _, entry)| path.join(&entry.name)).collect();
+        let folder = Some(path.name().into_owned());
+        Ok(Self { path, folder, files, completed, modified })
     }
 
-    /// All files that are there now, for a download. While the application runs, files are added
-    /// and renamed.
-    pub fn all_files(&self) -> Result<Vec<PathBuf>> {
+    /// All files that are there now and their sizes, for a download. While the application runs,
+    /// files are added and renamed.
+    pub fn all_files(&self) -> Result<Vec<(Place, u64)>> {
         if self.folder.is_none() {
-            return Ok(vec![self.path.clone()]);
+            let entry = self.path.entry()?.with_context(|| format!("{} is gone", self.path))?;
+            return Ok(vec![(self.path.clone(), entry.size)]);
         }
         let files = list(&self.path)?;
         for start in ["appstatus_", "events_"] {
-            let found = files.iter().any(|path| name(path).starts_with(start));
-            ensure!(found, "{} has no {start} file", self.path.display());
+            let found = files.iter().any(|entry| name(entry).starts_with(start));
+            ensure!(found, "{} has no {start} file", self.path);
         }
-        Ok(files)
+        Ok(files.into_iter().map(|entry| (self.path.join(entry.name), entry.size)).collect())
     }
 }
 
-fn list(folder: &Path) -> Result<Vec<PathBuf>> {
-    let entries =
-        std::fs::read_dir(folder).with_context(|| format!("open {}", folder.display()))?;
-    let mut files = entries.map(|entry| Ok(entry?.path())).collect::<Result<Vec<PathBuf>>>()?;
+fn list(folder: &Place) -> Result<Vec<Entry>> {
+    let mut files = folder.list()?;
     // Hadoop's checksums of local files, which Spark doesn't see.
-    files.retain(|path| !(name(path).starts_with('.') && name(path).ends_with(".crc")));
-    files.sort();
+    files.retain(|entry| !(name(entry).starts_with('.') && name(entry).ends_with(".crc")));
+    files.sort_by(|a, b| a.name.cmp(&b.name));
     Ok(files)
 }
 
-fn name(path: &Path) -> std::borrow::Cow<'_, str> {
-    path.file_name().unwrap_or_default().to_string_lossy()
-}
-
-fn modified(path: &Path) -> Result<i64> {
-    let meta = std::fs::metadata(path).with_context(|| format!("open {}", path.display()))?;
-    Ok(meta.modified()?.duration_since(UNIX_EPOCH)?.as_millis() as i64)
+fn name(entry: &Entry) -> std::borrow::Cow<'_, str> {
+    entry.name.to_string_lossy()
 }
 
 /// With `cut_off_is_end`, a compressed file without its end is read as far as it goes.
-pub fn open(path: &Path, cut_off_is_end: bool) -> Result<Box<dyn Read + Send>> {
-    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
-    let name = name(path);
+pub fn open(path: &Place, cut_off_is_end: bool) -> Result<Box<dyn Read + Send>> {
+    let file = path.open()?;
+    let name = path.name();
     let name = name.trim_end_matches(COMPACTED).trim_end_matches(IN_PROGRESS);
     let input: Box<dyn Read + Send> = match name.rsplit_once('.') {
-        None => return Ok(Box::new(file)),
+        None => return Ok(file),
         Some((_, "zstd")) => Box::new(zstd::Decoder::new(file)?),
         Some((_, codec)) => match Blocks::new(codec, BufReader::new(file)) {
             Some(blocks) => Box::new(blocks),
````

`crates/replay/src/properties.rs`:

````diff
--- a/crates/replay/src/properties.rs
+++ b/crates/replay/src/properties.rs
@@ -1,6 +1,6 @@
 //! The settings in a properties file, such as `spark-defaults.conf`, as Spark reads them.
 use anyhow::{Context, Result};
-use std::collections::BTreeMap;
+use std::collections::{BTreeMap, HashMap};
 
 pub struct Properties(BTreeMap<String, String>);
 
@@ -13,6 +13,14 @@ impl Properties {
         self.0.get(name).map(String::as_str)
     }
 
+    /// The settings whose names start with `prefix`, without it.
+    pub fn under(&self, prefix: &str) -> HashMap<String, String> {
+        let own = self.0.iter().filter_map(|(name, value)| {
+            Some((name.strip_prefix(prefix)?.to_owned(), value.clone()))
+        });
+        own.collect()
+    }
+
     pub fn number(&self, name: &str, default: i32) -> Result<i32> {
         let Some(value) = self.text(name) else { return Ok(default) };
         value.trim().parse().with_context(|| format!("{name} is {value:?}"))
````

`crates/storage/Cargo.toml` (new):

````toml
[package]
name = "shs-storage"
version.workspace = true
edition.workspace = true
license.workspace = true

[dependencies]
anyhow.workspace = true
bytes.workspace = true
futures-util.workspace = true
hadoop-native.workspace = true
hdfs-native.workspace = true
object_store.workspace = true
shs-format = { path = "../format" }
tokio.workspace = true

[dev-dependencies]
tempfile.workspace = true
````

`crates/storage/src/cache.rs` (new):

````rust
//! Keeps parts of files in memory. A page makes several small reads of a history file, and each
//! would be a request.
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use shs_format::place::{Entry, Listed, Remote};
use std::collections::{BTreeMap, HashMap};
use std::io::Read;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

/// Files are read and kept in pieces of this size, so that most history files are one piece.
const PIECE: u64 = 1 << 20;

/// The address of a file, its size, when it changed, and which piece of it.
type Key = (Arc<str>, u64, i64, u64);

pub struct Cache {
    limit: usize,
    kept: Mutex<Kept>,
}

#[derive(Default)]
struct Kept {
    pieces: HashMap<Key, (Bytes, u64)>,
    /// By when they were last used.
    order: BTreeMap<u64, Key>,
    size: usize,
    clock: u64,
}

impl Cache {
    pub fn new(limit: usize) -> Self {
        Self { limit, kept: Mutex::default() }
    }

    fn get(&self, key: &Key) -> Option<Bytes> {
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        let Kept { pieces, order, clock, .. } = &mut *kept;
        let (bytes, used) = pieces.get_mut(key)?;
        *clock += 1;
        order.remove(used);
        order.insert(*clock, key.clone());
        *used = *clock;
        Some(bytes.clone())
    }

    fn put(&self, key: Key, bytes: Bytes) {
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        kept.clock += 1;
        let clock = kept.clock;
        kept.size += bytes.len();
        if let Some((old, used)) = kept.pieces.insert(key.clone(), (bytes, clock)) {
            kept.size -= old.len();
            kept.order.remove(&used);
        }
        kept.order.insert(clock, key);
        while kept.size > self.limit
            && let Some((_, oldest)) = kept.order.pop_first()
            && let Some((old, _)) = kept.pieces.remove(&oldest)
        {
            kept.size -= old.len();
        }
    }
}

/// Storage whose reads go through a cache.
pub struct Cached<R> {
    remote: R,
    cache: Arc<Cache>,
}

impl<R: Remote> Cached<R> {
    pub fn new(remote: R, cache: Arc<Cache>) -> Self {
        Self { remote, cache }
    }
}

impl<R: Remote> Remote for Cached<R> {
    fn url(&self) -> &str {
        self.remote.url()
    }

    fn entry(&self, path: &str) -> Result<Option<Entry>> {
        self.remote.entry(path)
    }

    fn list(&self, path: &str) -> Result<Vec<Entry>> {
        self.remote.list(path)
    }

    fn folders(&self, path: &str, known: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>> {
        self.remote.folders(path, known)
    }

    fn read(&self, path: &str, entry: &Entry, offset: u64, len: usize) -> Result<Vec<u8>> {
        let end = offset.checked_add(len as u64).filter(|end| *end <= entry.size);
        let end = end.context("this is past the end of the file")?;
        if len == 0 {
            return Ok(Vec::new());
        }
        let address: Arc<str> = format!("{}{path}", self.url()).into();
        let key = |piece| (address.clone(), entry.size, entry.modified, piece);
        let numbers = offset / PIECE..(end - 1) / PIECE + 1;
        let mut pieces: Vec<_> = numbers.clone().map(|piece| self.cache.get(&key(piece))).collect();
        // One request for everything from the first to the last piece that is missing.
        if let Some(first) = pieces.iter().position(Option::is_none) {
            let last = pieces.iter().rposition(Option::is_none).unwrap_or(first);
            let from = (numbers.start + first as u64) * PIECE;
            let until = ((numbers.start + last as u64 + 1) * PIECE).min(entry.size);
            let read = self.remote.read(path, entry, from, (until - from) as usize)?;
            ensure!(read.len() as u64 == until - from, "the file has become shorter");
            for (at, bytes) in read.chunks(PIECE as usize).enumerate() {
                // A copy, so that dropping a piece frees its memory.
                let bytes = Bytes::copy_from_slice(bytes);
                self.cache.put(key(numbers.start + (first + at) as u64), bytes.clone());
                pieces[first + at] = Some(bytes);
            }
        }
        let mut found = Vec::with_capacity(len);
        for (number, piece) in numbers.zip(pieces) {
            let piece = piece.context("a piece is missing")?;
            let start = number * PIECE;
            let from = offset.saturating_sub(start) as usize;
            let until = ((end - start) as usize).min(piece.len());
            found.extend_from_slice(&piece[from..until]);
        }
        Ok(found)
    }

    fn open(&self, path: &str) -> Result<Box<dyn Read + Send>> {
        self.remote.open(path)
    }

    fn put(&self, path: &str, from: &Path) -> Result<()> {
        self.remote.put(path, from)
    }

    fn remove(&self, path: &str) -> Result<()> {
        self.remote.remove(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file of 5 MiB and a bit, which counts the requests.
    struct Numbers(Mutex<Vec<(u64, usize)>>);

    const SIZE: usize = (5 << 20) + 10;

    fn byte(at: usize) -> u8 {
        (at / 1000 + at) as u8
    }

    impl Remote for Numbers {
        fn url(&self) -> &str {
            "test://"
        }
        fn entry(&self, _: &str) -> Result<Option<Entry>> {
            unreachable!()
        }
        fn list(&self, _: &str) -> Result<Vec<Entry>> {
            unreachable!()
        }
        fn folders(&self, _: &str, _: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>> {
            unreachable!()
        }
        fn read(&self, _: &str, _: &Entry, offset: u64, len: usize) -> Result<Vec<u8>> {
            self.0.lock().unwrap().push((offset, len));
            Ok((offset as usize..offset as usize + len).map(byte).collect())
        }
        fn open(&self, _: &str) -> Result<Box<dyn Read + Send>> {
            unreachable!()
        }
        fn put(&self, _: &str, _: &Path) -> Result<()> {
            unreachable!()
        }
        fn remove(&self, _: &str) -> Result<()> {
            unreachable!()
        }
    }

    #[test]
    fn reads_whole_pieces_once_and_forgets_the_oldest() {
        const MB: usize = PIECE as usize;
        let cache = Arc::new(Cache::new(3 * MB));
        let file = Cached::new(Numbers(Mutex::default()), cache.clone());
        let entry = Entry { name: "a".into(), folder: false, size: SIZE as u64, modified: 1 };
        let read = |offset: usize, len: usize| {
            let bytes = file.read("/a", &entry, offset as u64, len).unwrap();
            assert!(bytes.iter().copied().eq((offset..offset + len).map(byte)), "{offset} {len}");
            std::mem::take(&mut *file.remote.0.lock().unwrap())
        };
        assert_eq!(read(SIZE - 12, 12), [(4 << 20, MB + 10)]);
        assert_eq!(read(SIZE - 100, 50), []);
        assert_eq!(read(10, 0), []);
        assert_eq!(read(MB - 1, 2), [(0, 2 * MB)]);
        assert_eq!(read(5, 10), []);
        // The last piece was used the longest ago, so it had to go.
        assert_eq!(read(SIZE - 100, 1), []);
        assert_eq!(read(SIZE - 1, 1), [(5 << 20, 10)]);
        // Now it is there again in place of the second one.
        assert_eq!(read(0, SIZE), [(1 << 20, 3 * MB)]);
        assert!(cache.kept.lock().unwrap().size <= 3 * MB);
        assert!(file.read("/a", &entry, SIZE as u64 - 1, 2).is_err());
        let newer = Entry { modified: 2, ..entry.clone() };
        file.read("/a", &newer, 0, 1).unwrap();
        assert_eq!(file.remote.0.lock().unwrap().len(), 1);
    }
}
````

`crates/storage/src/hdfs.rs` (new):

````rust
//! HDFS without Kerberos. Hadoop's own files say where its servers are.
use crate::{stream, wait};
use anyhow::{Result, ensure};
use bytes::Bytes;
use hadoop_native::config::Configuration;
use hdfs_native::client::FileStatus;
use hdfs_native::{Client, ClientBuilder, HdfsError, WriteOptions};
use shs_format::place::{Entry, Listed, Remote};
use std::collections::HashMap;
use std::io::Read;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// How much is sent at once.
const PIECE: usize = 1 << 20;
/// A folder that changed this long ago has changed for the last time when its time stays the same,
/// also if the clocks differ a little. In milliseconds.
const SETTLED: i64 = 60_000;

/// Someone may be waiting for a page. Hadoop's default of 15 can take minutes.
const ATTEMPTS: (&str, &str) = ("dfs.client.failover.max.attempts", "5");

pub struct Hdfs {
    url: String,
    client: Client,
}

impl Hdfs {
    pub fn new(url: &str, host: &str, settings: &Configuration) -> Result<Self> {
        let mut settings: HashMap<_, _> = settings.iter().collect();
        settings.entry(ATTEMPTS.0).or_insert(ATTEMPTS.1);
        let mut builder = ClientBuilder::new().with_config(settings);
        if !host.is_empty() {
            builder = builder.with_url(url); // else it is `fs.defaultFS`
        }
        Ok(Self { url: url.to_owned(), client: builder.build()? })
    }
}

fn entry(status: &FileStatus) -> Entry {
    let name = status.path.rsplit('/').next().unwrap_or_default().into();
    let modified = status.modification_time as i64;
    Entry { name, folder: status.isdir, size: status.length as u64, modified }
}

impl Remote for Hdfs {
    fn url(&self) -> &str {
        &self.url
    }

    fn entry(&self, path: &str) -> Result<Option<Entry>> {
        match wait(self.client.get_file_info(path)) {
            Ok(status) => Ok(Some(entry(&status))),
            Err(HdfsError::FileNotFound(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn list(&self, path: &str) -> Result<Vec<Entry>> {
        Ok(wait(self.client.list_status(path, false))?.iter().map(entry).collect())
    }

    /// A folder has a time, which changes with each file that comes, goes or gets a new name.
    fn folders(&self, path: &str, known: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
        let mut found = Vec::new();
        for folder in self.list(path)?.into_iter().filter(|entry| entry.folder) {
            if folder.modified < now - SETTLED && known(&folder) {
                found.push((folder, None));
                continue;
            }
            let path = format!("{}/{}", path.trim_end_matches('/'), folder.name.to_string_lossy());
            let files = self.list(&path).ok();
            found.push((folder, files));
        }
        Ok(found)
    }

    fn read(&self, path: &str, _: &Entry, offset: u64, len: usize) -> Result<Vec<u8>> {
        wait(async {
            let file = self.client.read(path).await?;
            ensure!(offset as usize + len <= file.file_length(), "the file has become shorter");
            Ok(file.read_range(offset as usize, len).await?.into())
        })
    }

    fn open(&self, path: &str) -> Result<Box<dyn Read + Send>> {
        let file = wait(self.client.read(path))?;
        Ok(stream::read(Box::pin(file.read_range_stream(0, file.file_length()))))
    }

    fn put(&self, path: &str, from: &Path) -> Result<()> {
        let mut input = std::fs::File::open(from)?;
        let part = format!("{path}.tmp");
        wait(async {
            // As Spark does for event logs.
            let options = WriteOptions::default().overwrite(true).permission(0o660);
            let mut file = self.client.create(&part, options).await?;
            let mut piece = vec![0; PIECE];
            loop {
                let read = input.read(&mut piece)?;
                if read == 0 {
                    break;
                }
                file.write_bytes(Bytes::copy_from_slice(&piece[..read])).await?;
            }
            file.close().await?;
            self.client.rename(&part, path, true).await?;
            Ok(())
        })
    }

    fn remove(&self, path: &str) -> Result<()> {
        wait(self.client.delete(path, false))?;
        Ok(())
    }
}
````

`crates/storage/src/lib.rs` (new):

````rust
//! Files on S3 and HDFS, for the server. Hadoop's settings say how to reach them, as for Spark.
mod cache;
mod hdfs;
mod s3;
mod stream;

use anyhow::{Context, Result, bail};
use cache::Cached;
use hadoop_native::config::Configuration;
use shs_format::place::{Place, Remote};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use tokio::runtime::Runtime;

/// How much of the files that were read stays in memory.
const CACHE_BYTES: usize = 256 << 20;

/// Opens places by their address.
pub struct Storage {
    settings: HashMap<String, String>,
    cache: Arc<cache::Cache>,
    /// By the start of the address, such as `s3a://bucket`.
    opened: Mutex<HashMap<String, Arc<dyn Remote>>>,
}

impl Storage {
    /// Uses these settings of Hadoop, such as `fs.s3a.endpoint`, and those in the files of
    /// `HADOOP_CONF_DIR`. As in Spark, a key for S3 in the environment comes before those files.
    pub fn new(mut settings: HashMap<String, String>) -> Self {
        let names = ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"];
        if let [Ok(key), Ok(secret), token] = names.map(std::env::var)
            && !settings.contains_key("fs.s3a.access.key")
        {
            settings.insert("fs.s3a.access.key".into(), key);
            settings.insert("fs.s3a.secret.key".into(), secret);
            settings.insert("fs.s3a.session.token".into(), token.unwrap_or_default());
        }
        Self { settings, cache: Arc::new(cache::Cache::new(CACHE_BYTES)), opened: Mutex::default() }
    }

    /// Finds a file or folder by an address with `s3a:`, `hdfs:` or `file:`, or by a path on a disk.
    /// Doesn't check that it is there.
    pub fn place(&self, address: &str) -> Result<Place> {
        let Some((scheme, rest)) = address.split_once(":/") else {
            return Ok(Place::from(address));
        };
        if scheme == "file" {
            return Ok(Place::from(&format!("/{}", rest.trim_start_matches('/'))));
        }
        let rest =
            rest.strip_prefix('/').with_context(|| format!("{address} is not an address"))?;
        let (host, path) = rest.split_once('/').unwrap_or((rest, ""));
        let url = format!("{scheme}://{host}");
        let mut opened = self.opened.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(remote) = opened.get(&url) {
            return Ok(Place::remote(remote.clone(), path));
        }
        let context = || format!("open {url}");
        let settings = Configuration::new(None, Some(self.settings.clone()));
        let settings = settings.context("read the files of HADOOP_CONF_DIR")?;
        let remote: Arc<dyn Remote> = match scheme {
            "s3a" | "s3" | "s3n" => {
                let s3 = s3::S3::new(&url, host, &settings).with_context(context)?;
                Arc::new(Cached::new(s3, self.cache.clone()))
            }
            "hdfs" => {
                let hdfs = hdfs::Hdfs::new(&url, host, &settings).with_context(context)?;
                Arc::new(Cached::new(hdfs, self.cache.clone()))
            }
            _ => bail!("{address} is on storage that is not supported. Use s3a, hdfs, or a disk."),
        };
        opened.insert(url, remote.clone());
        Ok(Place::remote(remote, path))
    }
}

/// The clients are asynchronous, and the rest of the server's work is not. This must not be called
/// from asynchronous code.
fn wait<T>(work: impl Future<Output = T>) -> T {
    runtime().block_on(work)
}

fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| Runtime::new().expect("the system can start threads"))
}
````

`crates/storage/src/s3.rs` (new):

````rust
//! S3 and storage with the same interface, with the settings of Hadoop's S3A.
use crate::{stream, wait};
use anyhow::{Result, ensure};
use futures_util::TryStreamExt;
use hadoop_native::config::Configuration;
use object_store::aws::{AmazonS3, AmazonS3Builder, resolve_bucket_region};
use object_store::path::Path as Key;
use object_store::{
    ClientOptions, Error, ObjectMeta, ObjectStore, ObjectStoreExt, RetryConfig, WriteMultipart,
};
use shs_format::place::{Entry, Listed, Remote};
use std::collections::BTreeMap;
use std::io::Read;
use std::path::Path;
use std::time::Duration;

/// Someone may be waiting for a page.
const RETRY: Duration = Duration::from_secs(30);
/// Above this, a file is sent in several requests.
const PART: usize = 16 << 20;

pub struct S3 {
    url: String,
    store: AmazonS3,
}

impl S3 {
    pub fn new(url: &str, bucket: &str, settings: &Configuration) -> Result<Self> {
        ensure!(!bucket.is_empty(), "the address has no bucket");
        let get = |name: &str| {
            let own = settings.get(&format!("fs.s3a.bucket.{bucket}.{name}"));
            let value = own.or_else(|| settings.get(&format!("fs.s3a.{name}")));
            value.map(str::trim).filter(|value| !value.is_empty())
        };
        // Without a key in the settings, this finds one in the environment, or asks the machine.
        let mut builder = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_retry(RetryConfig { retry_timeout: RETRY, ..Default::default() });
        if let (Some(key), Some(secret)) = (get("access.key"), get("secret.key")) {
            builder = builder.with_access_key_id(key).with_secret_access_key(secret);
            if let Some(token) = get("session.token") {
                builder = builder.with_token(token);
            }
        }
        let providers = get("aws.credentials.provider").unwrap_or_default();
        if providers.ends_with("AnonymousAWSCredentialsProvider") {
            builder = builder.with_skip_signature(true);
        }
        let endpoint = get("endpoint").filter(|endpoint| *endpoint != "s3.amazonaws.com");
        if let Some(endpoint) = endpoint {
            let plain = get("connection.ssl.enabled").is_some_and(|value| value == "false");
            let endpoint = match endpoint.contains("://") {
                true => endpoint.to_owned(),
                false => format!("{}://{endpoint}", if plain { "http" } else { "https" }),
            };
            let by_path = get("path.style.access").is_some_and(|value| value == "true");
            let (scheme, host) = endpoint.split_once("://").unwrap_or_default();
            builder = builder.with_allow_http(scheme == "http");
            builder = builder.with_virtual_hosted_style_request(!by_path);
            builder = builder.with_endpoint(match by_path {
                true => endpoint,
                false => format!("{scheme}://{bucket}.{host}"),
            });
        }
        let region = get("endpoint.region").map(str::to_owned).or_else(|| {
            let known = ["AWS_REGION", "AWS_DEFAULT_REGION"].map(std::env::var);
            if endpoint.is_some() || known.iter().any(Result::is_ok) {
                return None;
            }
            // S3 tells it to anyone. If that fails, the first request says what is wrong.
            wait(resolve_bucket_region(bucket, &ClientOptions::default())).ok()
        });
        if let Some(region) = region {
            builder = builder.with_region(region);
        }
        Ok(Self { url: url.to_owned(), store: builder.build()? })
    }
}

fn key(path: &str) -> Result<Key> {
    Ok(Key::parse(path)?)
}

fn file(name: &str, meta: &ObjectMeta) -> Entry {
    let modified = meta.last_modified.timestamp_millis();
    Entry { name: name.into(), folder: false, size: meta.size, modified }
}

fn folder(name: &str) -> Entry {
    Entry { name: name.into(), folder: true, size: 0, modified: 0 }
}

impl Remote for S3 {
    fn url(&self) -> &str {
        &self.url
    }

    fn entry(&self, path: &str) -> Result<Option<Entry>> {
        let key = key(path)?;
        let name = key.filename().unwrap_or_default();
        match wait(self.store.head(&key)) {
            Ok(meta) => return Ok(Some(file(name, &meta))),
            Err(Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        let first = wait(self.store.list(Some(&key)).try_next())?;
        Ok(first.map(|_| folder(name)))
    }

    fn list(&self, path: &str) -> Result<Vec<Entry>> {
        let base = key(path)?;
        let found = wait(self.store.list_with_delimiter(Some(&base)))?;
        let folders = found.common_prefixes.iter().filter_map(|key| key.filename()).map(folder);
        // Hadoop makes an empty file for a folder, which has the folder's name here.
        let files = found.objects.iter().filter(|meta| meta.location != base);
        let files = files.filter_map(|meta| Some(file(meta.location.filename()?, meta)));
        Ok(folders.chain(files).collect())
    }

    /// A request gives 1,000 files whichever folder they are in, so this asks for all of them.
    fn folders(&self, path: &str, _: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>> {
        let base = key(path)?;
        let all: Vec<_> = wait(self.store.list(Some(&base)).try_collect())?;
        let mut folders: BTreeMap<String, Vec<Entry>> = BTreeMap::new();
        for meta in &all {
            let Some(names) = meta.location.prefix_match(&base) else { continue };
            let names: Vec<_> = names.collect();
            if let [folder, name] = &names[..] {
                let files = folders.entry(folder.as_ref().to_owned()).or_default();
                files.push(file(name.as_ref(), meta));
            }
        }
        Ok(folders.into_iter().map(|(name, files)| (folder(&name), Some(files))).collect())
    }

    fn read(&self, path: &str, _: &Entry, offset: u64, len: usize) -> Result<Vec<u8>> {
        let key = key(path)?;
        Ok(wait(self.store.get_range(&key, offset..offset + len as u64))?.into())
    }

    fn open(&self, path: &str) -> Result<Box<dyn Read + Send>> {
        let found = wait(self.store.get(&key(path)?))?;
        Ok(stream::read(found.into_stream()))
    }

    fn put(&self, path: &str, from: &Path) -> Result<()> {
        let key = key(path)?;
        let mut input = std::fs::File::open(from)?;
        if input.metadata()?.len() <= PART as u64 {
            wait(self.store.put(&key, std::fs::read(from)?.into()))?;
            return Ok(());
        }
        wait(async {
            let upload = self.store.put_multipart(&key).await?;
            let mut upload = WriteMultipart::new_with_chunk_size(upload, PART);
            let mut piece = vec![0; PART];
            loop {
                let read = match input.read(&mut piece) {
                    Ok(0) => break,
                    Ok(read) => read,
                    Err(error) => {
                        upload.abort().await?;
                        return Err(error.into());
                    }
                };
                upload.wait_for_capacity(4).await?;
                upload.write(&piece[..read]);
            }
            upload.finish().await?;
            Ok(())
        })
    }

    fn remove(&self, path: &str) -> Result<()> {
        Ok(wait(self.store.delete(&key(path)?))?)
    }
}
````

`crates/storage/src/stream.rs` (new):

````rust
//! Reads a file from its start, some way ahead of who uses it.
use crate::runtime;
use bytes::{Buf, Bytes};
use futures_util::{Stream, StreamExt};
use std::fmt::Display;
use std::io::{Error, Read, Result};
use tokio::sync::mpsc::{Receiver, channel};

/// How many pieces wait. The clients make them from 8 KiB to a few MiB large.
const AHEAD: usize = 64;

struct Pieces {
    pieces: Receiver<Result<Bytes>>,
    piece: Bytes,
}

pub fn read(
    stream: impl Stream<Item = std::result::Result<Bytes, impl Display>> + Send + Unpin + 'static,
) -> Box<dyn Read + Send> {
    let (send, pieces) = channel(AHEAD);
    let mut stream = stream.map(|piece| piece.map_err(|error| Error::other(error.to_string())));
    runtime().spawn(async move {
        while let Some(piece) = stream.next().await {
            let failed = piece.is_err();
            // Nobody is there when the reader has seen enough.
            if send.send(piece).await.is_err() || failed {
                return;
            }
        }
    });
    Box::new(Pieces { pieces, piece: Bytes::new() })
}

impl Read for Pieces {
    fn read(&mut self, buffer: &mut [u8]) -> Result<usize> {
        while self.piece.is_empty() {
            match self.pieces.blocking_recv() {
                Some(piece) => self.piece = piece?,
                None => return Ok(0),
            }
        }
        let len = buffer.len().min(self.piece.len());
        self.piece.copy_to_slice(&mut buffer[..len]);
        Ok(len)
    }
}
````

- [ ] **Step 4: Run `cargo test --workspace`**

Expected: PASS, 209 tests, and one is ignored. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 5: Run the ignored test on real storage**

For S3, start MinIO with a bucket `shs`. For HDFS, start a name node and a data node, for example `MiniDFSCluster` from `hadoop-client-minicluster` 3.4.1. Then run, each with an empty folder:

```bash
SHS_TEST_FOLDER=s3a://shs/test SHS_TEST_SETTINGS='fs.s3a.endpoint=http://127.0.0.1:9000 fs.s3a.path.style.access=true fs.s3a.access.key=<key> fs.s3a.secret.key=<secret>' \
  cargo test -p shs-storage -- --ignored
SHS_TEST_FOLDER=hdfs://localhost:9000/test cargo test -p shs-storage -- --ignored
```

Expected: PASS for both.

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "feat: read and write on S3 and HDFS"
```


### Task 6: The plugin uploads to S3 and HDFS

**Files:**
- Modify: `plugin/src/main/scala/org/apache/spark/fasthistory/EventForwarder.scala`
- Create: `plugin/src/main/scala/org/apache/spark/fasthistory/Upload.scala`
- Modify: `plugin/src/main/scala/org/apache/spark/fasthistory/WriterProcess.scala`

**Interfaces:**
- Consumes: the plugin of task 4, and the names of parts of task 5
- Produces: `spark.fasthistory.dir` can be any address that Hadoop knows; `Upload(local, target, conf)` with `start()` and `finish(complete, end)`

- [ ] **Step 1: Write the code**

`plugin/src/main/scala/org/apache/spark/fasthistory/EventForwarder.scala`:

````diff
--- a/plugin/src/main/scala/org/apache/spark/fasthistory/EventForwarder.scala
+++ b/plugin/src/main/scala/org/apache/spark/fasthistory/EventForwarder.scala
@@ -2,11 +2,13 @@ package org.apache.spark.fasthistory
 
 import java.io.IOException
 import java.net.URI
+import java.nio.file.Files
 import java.util.concurrent.TimeUnit
 
 import scala.util.control.NonFatal
 
 import org.apache.hadoop.conf.Configuration
+import org.apache.hadoop.fs.Path
 
 import org.apache.spark.{SparkContext, SparkFirehoseListener}
 import org.apache.spark.internal.Logging
@@ -24,6 +26,8 @@ private class EventForwarder(sc: SparkContext, dir: String) extends SparkFirehos
 
   private val timeout = sc.conf.getTimeAsSeconds(FastHistory.StopTimeout, "60s")
   @volatile private var process: Option[WriterProcess] = None
+  /** Set when the history file goes to other storage than a disk. */
+  private var upload: Option[Upload] = None
   private var logger: Option[EventLoggingListener] = None
   private var started = false
 
@@ -43,7 +47,17 @@ private class EventForwarder(sc: SparkContext, dir: String) extends SparkFirehos
 
   private def start(): Unit = {
     val name = Utils.nameForAppAndAttempt(sc.applicationId, sc.applicationAttemptId)
-    val writer = WriterProcess.start(sc.conf, dir, name, timeout)
+    val folder = Folders.local(dir) match {
+      case Some(base) => Folders.create(base, dir, name)
+      case None =>
+        val folder = Files.createTempDirectory("fast-history")
+        val upload = new Upload(folder, new Path(dir, name), sc.hadoopConfiguration)
+        // Storage that doesn't answer must not hold up the events, so it has a thread of its own.
+        upload.start()
+        this.upload = Some(upload)
+        folder
+    }
+    val writer = WriterProcess.start(sc.conf, folder, s"$dir/$name")
     process = Some(writer)
     val conf = sc.conf.clone().set(EVENT_LOG_ENABLE_ROLLING, false).set(EVENT_LOG_COMPRESS, false)
     val hadoopConf = new Configuration(sc.hadoopConfiguration)
@@ -61,7 +75,7 @@ private class EventForwarder(sc: SparkContext, dir: String) extends SparkFirehos
       }
     logger = Some(events)
     Dispatcher.addListener(events)
-    logInfo(s"Writing the history file in ${writer.folder}")
+    logInfo(s"Writing the history file in ${writer.target}")
   }
 
   def stop(): Unit = {
@@ -82,7 +96,16 @@ private class EventForwarder(sc: SparkContext, dir: String) extends SparkFirehos
       try logger.foreach(_.stop()) catch {
         case _: IOException => // the program ended before, which the next line reports
       }
-      process.finish(metrics.counter(s"queue.${FastHistory.Queue}.numDroppedEvents").getCount)
+      val dropped = metrics.counter(s"queue.${FastHistory.Queue}.numDroppedEvents").getCount
+      val written = process.finish(dropped, end)
+      val uploaded = upload.forall(_.finish(written, end))
+      if (written && uploaded) {
+        logInfo(s"Wrote the history file in ${process.target}")
+      } else {
+        val reason = if (written) " It could not be uploaded in time." else ""
+        logWarning(s"The history file in ${process.target} is not complete.$reason")
+      }
+      if (upload.nonEmpty) Folders.delete(process.folder)
     }
   }
 }
````

`plugin/src/main/scala/org/apache/spark/fasthistory/Upload.scala` (new):

````scala
package org.apache.spark.fasthistory

import java.io.{ByteArrayInputStream, InputStream, IOException, UncheckedIOException}
import java.nio.channels.{Channels, FileChannel}
import java.nio.file.{Files, NoSuchFileException, Path}
import java.nio.file.attribute.FileTime
import java.util.concurrent.TimeUnit

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{CommonPathCapabilities, FileContext, FileSystem, Options, Path => HPath, StreamCapabilities}
import org.apache.hadoop.fs.permission.FsPermission

import org.apache.spark.internal.Logging

/**
 * Copies the history file from the driver's disk to `target`, with the access to storage that the
 * application has. Most storage can't add to a file, so what is new since the last time becomes a
 * new file, whose name says where it starts. Ten of them become one, and later ten of those.
 * In the end there is one file with everything.
 */
private class Upload(local: Path, target: HPath, conf: Configuration)
  extends Thread("fast-history-upload") with Logging {
  import Upload._

  private lazy val fs = target.getFileSystem(conf)
  // Object stores show a file when it is complete, and take long to rename one. Others are the
  // opposite in both, and can add to files.
  private lazy val renames = fs.hasPathCapability(target, CommonPathCapabilities.FS_APPEND)
  private lazy val files = FileContext.getFileContext(target.toUri, conf)

  /** Where each part starts, and how often it was made from others. */
  private var parts = Vector.empty[(Long, Int)]
  private var uploaded = 0L
  private var lastSave: Option[FileTime] = None
  /** Whether the file is complete, once the program has ended. */
  private var ended: Option[Boolean] = None
  private var prepared = false
  private var failed = false
  @volatile private var done = false

  setDaemon(true)

  override def run(): Unit = {
    try {
      var next = System.nanoTime()
      while (waitForEnd().isEmpty) {
        if (System.nanoTime() >= next) {
          // The first contact can take long, and doesn't come again.
          if (!prepared) tryTo(())
          val start = System.nanoTime()
          tryTo(save())
          // At most this part of the time, so that a large application is saved less often.
          val end = System.nanoTime()
          next = end + (end - start) * SaveShare
        }
      }
      done = tryTo(if (ended.contains(true)) finishAll() else save())
      // The application waits for this, so not when the storage never worked.
      while (!done && prepared) {
        Thread.sleep(PollMillis)
        done = tryTo(if (ended.contains(true)) finishAll() else save())
      }
    } catch {
      case error: Throwable => logWarning(s"No history file is written in $target.", error)
    }
  }

  /** Storage can be away for a while, so this says it once and lets the caller try again. */
  private def tryTo(work: => Unit): Boolean = {
    try {
      if (!prepared) prepare()
      prepared = true
      work
      failed = false
    } catch {
      case error @ (_: IOException | _: UncheckedIOException) =>
        if (!failed) logWarning(s"Could not write in $target, will try again.", error)
        failed = true
    }
    !failed
  }

  private def prepare(): Unit = {
    for (name <- Seq(Done, Index)) {
      require(!fs.exists(new HPath(target, name)), s"$target already has a history file")
    }
    // As Spark does for event logs, whatever the umask is.
    FileSystem.mkdirs(fs, target, new FsPermission("770"))
  }

  /** Waits until `end` for the last upload. Returns whether all of the file is there. */
  def finish(complete: Boolean, end: Long): Boolean = {
    synchronized {
      ended = Some(complete)
      notifyAll()
    }
    // 0 would be without a limit.
    join(math.max(TimeUnit.NANOSECONDS.toMillis(end - System.nanoTime()), 1))
    done && complete
  }

  private def waitForEnd(): Option[Boolean] = synchronized {
    if (ended.isEmpty) wait(PollMillis)
    ended
  }

  /** Copies what the program has saved since the last time. */
  private def save(): Unit = {
    try {
      val index = local.resolve(Index)
      val time = Files.getLastModifiedTime(index)
      if (!lastSave.contains(time)) {
        // The program replaces this file as a whole. What it needs is in the other one before that.
        val bytes = Files.readAllBytes(index)
        val end = Files.size(local.resolve(Part))
        if (end > uploaded) {
          putPart(uploaded, end)
          parts :+= ((uploaded, 0))
          uploaded = end
        }
        put(Index, new ByteArrayInputStream(bytes))
        lastSave = Some(time)
        merge()
      }
    } catch {
      case _: NoSuchFileException => // not saved yet, or complete by now
    }
  }

  /** Who has the old index finds the same bytes in the longer part. */
  private def merge(): Unit = {
    val last = parts.takeRight(MergeParts)
    if (last.size == MergeParts && last.forall(_._2 == last.head._2)) {
      val (start, level) = last.head
      putPart(start, uploaded)
      parts = parts.dropRight(MergeParts) :+ ((start, level + 1))
      last.tail.foreach { case (start, _) => delete(partName(start)) }
      merge()
    }
  }

  private def finishAll(): Unit = {
    val input = Files.newInputStream(local.resolve(Done))
    try put(Done, input) finally input.close()
    (Index +: parts.map { case (start, _) => partName(start) }).foreach(delete)
  }

  private def putPart(start: Long, end: Long): Unit = {
    val channel = FileChannel.open(local.resolve(Part))
    try {
      channel.position(start)
      put(partName(start), Channels.newInputStream(channel), end - start)
    } finally {
      channel.close()
    }
  }

  private def put(name: String, input: InputStream, size: Long = Long.MaxValue): Unit = {
    val path = new HPath(target, name)
    val to = if (renames) path.suffix(".tmp") else path
    val output = fs.create(to, true)
    try {
      val buffer = new Array[Byte](1 << 16)
      var left = size
      var read = 0
      while (left > 0 && read >= 0) {
        output.write(buffer, 0, read)
        left -= read
        read = input.read(buffer, 0, math.min(left, buffer.length).toInt)
      }
    } catch {
      case error: Throwable =>
        // Closing it would make a file of what is there.
        if (output.hasCapability(StreamCapabilities.ABORTABLE_STREAM)) output.abort()
        throw error
    }
    output.close()
    if (renames) {
      fs.setPermission(to, new FsPermission("660"))
      files.rename(to, path, Options.Rename.OVERWRITE)
    }
  }

  /** What stays by mistake does no harm. */
  private def delete(name: String): Unit =
    try fs.delete(new HPath(target, name), false) catch {
      case NonFatal(error) => logInfo(s"Could not delete $name in $target.", error)
    }
}

private object Upload {
  private val Done = "app.shs"
  private val Part = "app.shs.tmp"
  private val Index = "index.shs"
  private val PollMillis = 1000L
  private val SaveShare = 20
  private val MergeParts = 10

  private def partName(start: Long): String = f"part-$start%016d.shs"
}
````

`plugin/src/main/scala/org/apache/spark/fasthistory/WriterProcess.scala`:

````diff
--- a/plugin/src/main/scala/org/apache/spark/fasthistory/WriterProcess.scala
+++ b/plugin/src/main/scala/org/apache/spark/fasthistory/WriterProcess.scala
@@ -1,7 +1,6 @@
 package org.apache.spark.fasthistory
 
 import java.io.{IOException, OutputStream}
-import java.net.URI
 import java.nio.charset.StandardCharsets.UTF_8
 import java.nio.file.{Files, Path, Paths, StandardCopyOption}
 import java.nio.file.attribute.PosixFilePermissions
@@ -12,11 +11,13 @@ import scala.io.Source
 import scala.jdk.CollectionConverters._
 import scala.util.control.NonFatal
 
+import org.apache.hadoop.fs.{Path => HPath}
+
 import org.apache.spark.SparkConf
 import org.apache.spark.internal.Logging
 
 /** Our program, which turns events into a history file. */
-private class WriterProcess(process: Process, val folder: Path, timeout: Long) extends Logging {
+private class WriterProcess(process: Process, val folder: Path, val target: String) extends Logging {
   val input: OutputStream = process.getOutputStream
 
   private val messages = new Thread("fast-history-messages") {
@@ -35,30 +36,33 @@ private class WriterProcess(process: Process, val folder: Path, timeout: Long) e
 
   def kill(): Unit = process.destroyForcibly()
 
-  /** The program ends after its input does. */
-  def finish(dropped: Long): Unit = {
+  /** The program ends after its input does. Returns whether it did, and all went well. */
+  def finish(dropped: Long, end: Long): Boolean = {
     try {
       input.write(s"""{"Event":"SparkFastHistoryEnd","Dropped Events":$dropped}\n""".getBytes(UTF_8))
       input.close()
     } catch {
       case _: IOException => // it ended before, and its own message says why
     }
-    if (!process.waitFor(timeout, TimeUnit.SECONDS)) {
-      logWarning(s"The history file in $folder is still being written.")
-    } else if (process.exitValue != 0) {
-      logWarning(s"The history file in $folder is not complete.")
+    if (process.waitFor(end - System.nanoTime(), TimeUnit.NANOSECONDS)) {
+      process.exitValue == 0
     } else {
-      logInfo(s"Wrote the history file in $folder")
+      kill()
+      false
     }
   }
 }
 
-private object WriterProcess {
-  def start(conf: SparkConf, dir: String, name: String, timeout: Long): WriterProcess = {
-    val uri = new URI(dir)
-    require(uri.getScheme == null || uri.getScheme == "file",
-      s"${FastHistory.Dir} is $dir, but only folders on a local or shared disk work so far")
-    val base = Paths.get(if (uri.getScheme == null) dir else uri.getPath)
+private object Folders {
+  /** The folder `dir`, if it is on a disk. */
+  def local(dir: String): Option[Path] = {
+    val uri = new HPath(dir).toUri
+    if (uri.getScheme == null || uri.getScheme == "file") Some(Paths.get(uri.getPath)) else None
+  }
+
+  /** Makes the folder of one application. */
+  def create(base: Path, dir: String, name: String): Path = {
+    // Else this would write to the container's own disk when the shared one is missing.
     require(Files.isDirectory(base), s"${FastHistory.Dir} is $dir, which is not a folder")
     val folder = base.resolve(name)
     for (file <- Seq("app.shs", "index.shs")) {
@@ -67,6 +71,19 @@ private object WriterProcess {
     Files.createDirectories(folder)
     // As Spark does for event logs, whatever the umask is.
     Files.setPosixFilePermissions(folder, PosixFilePermissions.fromString("rwxrwx---"))
+    folder
+  }
+
+  /** Deletes a folder that has only files. */
+  def delete(folder: Path): Unit = {
+    folder.toFile.listFiles().foreach(_.delete())
+    Files.delete(folder)
+  }
+}
+
+private object WriterProcess {
+  /** `target` is where the history file goes in the end, for messages. */
+  def start(conf: SparkConf, folder: Path, target: String): WriterProcess = {
     val settings = conf.getAll.collect {
       case (key, value) if key.contains(".retained") || key == "spark.fasthistory.saveSeconds" =>
         s"$key=$value"
@@ -77,7 +94,7 @@ private object WriterProcess {
       val command = Seq(program.toString, folder.toString) ++ settings
       val builder = new ProcessBuilder(command.asJava)
       builder.redirectOutput(ProcessBuilder.Redirect.DISCARD)
-      new WriterProcess(builder.start(), folder, timeout)
+      new WriterProcess(builder.start(), folder, target)
     } finally {
       // A running program doesn't need its file.
       if (own.isEmpty) Files.deleteIfExists(program)
````

- [ ] **Step 2: Run `plugin/build.sh`**

Expected: a jar of about 2.8 MB

- [ ] **Step 3: Run a job with it on S3 and on HDFS**

Run the job of task 4 with `spark.fasthistory.dir=s3a://shs/history` and with an address on HDFS. For S3, the job needs `hadoop-aws` in the version of its Hadoop, and the settings `spark.hadoop.fs.s3a.*`.

Expected: while it runs, the folder of the job has `index.shs` and at most a few dozen `part-*.shs`. At the end it has only `app.shs`. `shs serve` with the same `spark.fasthistory.dir` shows the job within about 10 seconds, first as incomplete.

- [ ] **Step 4: Commit**

```bash
git add -A && git commit -m "feat: let the Spark plugin write to S3 and HDFS"
```


### Task 7: Compare it on every Spark version, and write it down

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
 
-The whole UI works: the list of applications, and the pages for jobs, stages, storage, the environment, executors, SQL queries, Structured Streaming, Spark Connect and JDBC/ODBC. These parts work, for event logs on local disk in every compression that Spark has:
+The whole UI works: the list of applications, and the pages for jobs, stages, storage, the environment, executors, SQL queries, Structured Streaming, Spark Connect and JDBC/ODBC. These parts work, for event logs on a disk, S3 or HDFS, in every compression that Spark has:
 
 - converting an event log, also one that was cut off when its job died
 - serving these pages, with the same content as in Spark's history server
 - serving Spark's REST API at `/api/v1`, with the same answers as Spark's history server
+- a Spark plugin that writes the indexed file while a job runs, so that the job needs no event log
 
 ```bash
 cargo build --release
@@ -27,6 +28,45 @@ Spark shows only the newest jobs, stages, tasks and queries. We keep every row i
 
 The limits count when a log is converted. To use new ones for old jobs, delete the folder for history files and start again.
 
+## S3 and HDFS
+
+The folders for event logs, for history files, and of the plugin can each be on a disk, on S3 or on HDFS:
+
+```
+target/release/shs --properties-file shs.conf serve s3a://bucket/spark-logs s3a://bucket/converted-logs
+```
+
+The server uses Hadoop's settings, from the files in `HADOOP_CONF_DIR` and from `spark.hadoop.*` in the properties file, as Spark's history server does.
+
+- S3: `fs.s3a.endpoint`, `fs.s3a.endpoint.region`, `fs.s3a.path.style.access`, `fs.s3a.connection.ssl.enabled`, `fs.s3a.access.key`, `fs.s3a.secret.key` and `fs.s3a.session.token`, also for a single bucket (`fs.s3a.bucket.<name>.`). Without a key it uses the one in the environment, or the role of the machine or pod. It doesn't read `~/.aws`.
+- HDFS: the address of the name node, or the name of a high-availability service. `HADOOP_USER_NAME` sets the user. Kerberos is not supported.
+
+It keeps up to 256 MB of what it has read in memory. An event log on HDFS that is still written can only be read up to its last full block.
+
+## Spark plugin
+
+The plugin works with Spark 4.0 to 4.4 and Scala 2.13, on Linux on Intel and ARM. `plugin/build.sh` makes one jar for all of them. Add the jar to the driver, for example with `--jars`, and set:
+
+```
+spark.plugins           org.apache.spark.fasthistory.FastHistoryPlugin
+spark.fasthistory.dir   /shared/spark-history
+```
+
+The folder can be on S3 (`s3a://bucket/folder`), on HDFS (`hdfs://...`), or on a disk that the driver and the server share, where it must exist. On S3 and HDFS the driver uploads the file with the same access that the job has, so the job needs `hadoop-aws` for S3, as for any other file there. Give the server the same `spark.fasthistory.dir` in its properties file. It looks for changes every 10 seconds, so it also shows jobs that still run.
+
+The plugin starts a small program next to the driver and passes it the events that Spark would write to an event log, with the same secrets hidden. The program applies the same rules as the converter. If it fails, the driver's log says why, and the job goes on. More settings:
+
+- `spark.fasthistory.saveSeconds` (5): how often a running job is saved. This much can be lost when the driver is killed. For large jobs it takes longer, so that saving takes at most a twentieth of the time.
+- `spark.fasthistory.stopTimeout` (60s): how long the driver waits at its end for the rest to be written and uploaded.
+- `spark.fasthistory.writer`: the path of the program, for other systems, or when the driver can't run programs from its temporary folder. `cargo build --release -p shs-writer` makes it.
+- `spark.scheduler.listenerbus.eventqueue.fasthistory.capacity` (10000): how many events can wait. Spark drops more than that, and the server's log then says how many are missing.
+
+The limits, such as `spark.ui.retainedJobs`, come from the settings of the job.
+
+`tools/compare_plugin.sh` runs a job with the plugin and an event log, and compares what the server shows for both. To test the server's access to real storage, see `crates/storage/tests/remote.rs`.
+
+## Development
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
# To write on S3 or HDFS, set WRITTEN to an empty folder there, and HADOOP_CONF_DIR for how to reach it.
# For S3, JAR can be a list with commas that also has hadoop-aws and the AWS bundle for that Spark.
set -euo pipefail
jar=$1
shift
tools=$(realpath "$(dirname "$0")")
shs=${CARGO_TARGET_DIR:-$tools/../target}/release/shs
python=${PYTHON:-python3}
work=$(mktemp -d)
mkdir "$work"/{logs,written,none}
written=${WRITTEN:-$work/written}
trap 'kill $(jobs -p) 2>/dev/null || true' EXIT

for home in "$@"; do
  SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=python3 SPARK_HOME=$home "$home/bin/spark-submit" \
    --master 'local[2]' --jars "$jar" \
    --conf spark.plugins=org.apache.spark.fasthistory.FastHistoryPlugin \
    --conf spark.fasthistory.dir="$written" --conf spark.fasthistory.saveSeconds=1 \
    --conf spark.eventLog.enabled=true --conf spark.eventLog.dir="$work/logs" \
    --conf spark.ui.enabled=false "$tools/plugin_job.py" > "$work/out.txt" 2>&1 ||
    { tail -20 "$work/out.txt"; exit 1; }
  grep "history file" "$work/out.txt" | tail -1
done

port=${PORT:-18401}
urls=("http://127.0.0.1:$port" "http://127.0.0.1:$((port + 1))")
echo "spark.fasthistory.dir $written" > "$work/written.conf"
"$shs" serve "$work/logs" "$work/converted" "127.0.0.1:$port" &
"$shs" --properties-file "$work/written.conf" serve "$work/none" "$work/unused" "127.0.0.1:$((port + 1))" &
sleep 3
# These differ: when the log was last changed, how long a task ran that never ended, the folder of the
# logs, and the download of the log.
"$python" "$tools/compare_api.py" "${urls[@]}" | tail -1 || true
for app in "$work"/logs/*; do
  "$python" "$tools/compare_pages.py" "${urls[@]}" 5 "${app##*/eventlog_v2_}" || true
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

Expected: on each version, the REST API differs only in `lastUpdated`, `lastUpdatedEpoch`, `logSourceName`, `logSourceFullPath`, the `status` of the download of the event log, and `duration` for tasks that never ended. Of the pages, only the first one differs, in the folder of the logs. A Spark from PyPI needs `PYTHONPATH` with its own `pyspark` and `py4j`. Do the same with `WRITTEN` set to a folder on S3 and on HDFS.

- [ ] **Step 3: Try what can go wrong**

Do each of these with a job of some minutes, on 4.0 and 4.4:

- `kill -9` for the driver only: `app.shs` appears, and the server shows the job as incomplete.
- `kill -9` for the driver and `shs-writer`: `app.shs.tmp` and `index.shs` stay, and the server shows the job as it was a few seconds before.
- `kill -9` for `shs-writer` only: the job ends well, and the driver's log says that the file is not complete.
- `kill -STOP` for `shs-writer`: the job goes on, waits for `spark.fasthistory.stopTimeout` at its end, and its log says that the program is too slow.
- a folder on a full disk, one that can't be written, and one that already has a file for this job
- S3 and HDFS that are stopped and started again during the job, stopped before its end, or not there at all
- a wrong key for S3, and an address such as `gs://bucket/folder`
- the first two kills again with the files on S3 and on HDFS
- the Connect server and the JDBC/ODBC server, stopped with SIGTERM. Check that the JDBC/ODBC pages do have statements.

Then run a job with 40,000 short tasks three times each without a log, with an event log, and with the plugin on a disk and on S3. Compare the time, the CPU of the driver, and the dropped events in `queue.fasthistory.numDroppedEvents`.

Expected: no job fails or takes more than 5% longer than with an event log.

- [ ] **Step 4: Compare the applications of the plans before**

Run `tools/compare_api.py`, and `tools/compare_pages.py` for a few applications, against a Spark 4.4 server as in plan 5.
Expected: no new differences, because tasks 1, 2, 3 and 5 change code that the converter uses.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "docs: describe the Spark plugin"
```

---

## Results

Measured at the end of this plan, with the final jar and server, on one machine with 4 cores. The jobs ran in local mode. S3 was MinIO, and HDFS was Hadoop 3.4.1 with one name node and one data node. Where the code blocks above and the code in the repository differ, the repository counts. The section after this one says why it changed.

### The plugin's files against converted event logs

Each job wrote an event log and used the plugin, and we compared what the server shows for the two.

| Comparison | Result |
| --- | --- |
| `tools/compare_plugin.sh` on 4.0.5, 4.1.4, 4.2.1, 4.3.0 and 4.4, each with the plugin's folder on a disk, on S3 and on HDFS: 15 jobs, 71,250 pages, about 41,000 REST requests | only the differences listed below |
| JDBC/ODBC server of 4.4 (disk) and 4.0.5 (S3), with seven statements sent with `beeline`, ended with SIGTERM: 4,021 pages and 2,138 requests each | the same data. The page lists all seven statements. |
| Connect server of 4.4 (disk) and 4.0.5 (HDFS), with one session that never ended, ended with SIGTERM: 4,183 pages and 1,174 requests each | the same data |

Pages of the Connect and JDBC/ODBC servers show the time since the start, and how long an open session has lasted. These numbers differ by some milliseconds, because the two pages are not made at the same moment.

### What can go wrong

Each case ran on 4.0.5 and 4.4, with the same outcome on both. In no case did a job fail that would not have failed without the plugin.

| Case | What happened |
| --- | --- |
| Driver killed with `kill -9` | On a disk the program completes the file. On S3 and HDFS the last upload can be read. The server shows the job as incomplete. The program ends and deletes its temporary folder. |
| Driver and program killed at once | On a disk, S3 and HDFS the last save can be read, and the job shows as incomplete. The temporary folder of an upload stays behind. |
| Program killed | The job goes on, and the driver's log says that the file is not complete. |
| Program halted with `kill -STOP` | The job goes on. Its end takes 15 s longer, which is `stopTimeout`, and the driver's log says that the file is not complete. |
| Disk full, folder read-only, folder missing, folder that already has a file for this job | The job goes on, and the driver's log says why there is no file or no complete one. |
| S3 or HDFS away for 12 s | A complete file. |
| S3 or HDFS away until the end | The end takes 15 s longer. The driver's log says that the file is not complete. What was uploaded before can be read. |
| S3 or HDFS away from the start | The end takes up to 15 s longer, and the driver's log says that the file is not complete. |
| Wrong key for S3, or an address with `gs://` | The job goes on, and the driver's log says why. |
| `System.exit` in place of `spark.stop()` | A complete file on a disk, S3 and HDFS. The exit code of the job stays the same. |
| Upload of the whole file never ends (a proxy holds it back) | The parts are complete by then. The server shows the job as completed, with all its tasks. |

A job that was watched while it ran showed up in the server after about 10 s, and as completed within 10 s of its end.

### Cost for the job

The job has 40,000 tasks that do nearly nothing, on 4.3.0 with three cores. The four kinds took turns, nine times each. We had planned three rounds, but single runs of one kind differed by up to 2.9 s, so we added six.

| Kind | Time, mean (range) | Against an event log | CPU of the driver, mean |
| --- | --- | --- | --- |
| No log | 14.3 s (13.1 to 16.0) | 1.4% less | 42.3 s |
| Event log on a disk | 14.5 s (13.8 to 16.2) | | 43.6 s |
| Plugin on a disk | 15.2 s (14.3 to 16.2) | 5.2% more | 45.6 s |
| Plugin on S3 | 15.7 s (14.9 to 16.5) | 8.1% more | 47.4 s |

So the goal of at most 5% more than an event log was narrowly missed on a disk, and missed on S3. To find out why, we ran more kinds, six times each. The jars of S3 alone, given with `--jars` to a job that uses none of them, made it 3.3% slower:

| Kind, all with the same jars | Time, mean | Against the event log on the same storage |
| --- | --- | --- |
| Event log on a disk | 14.5 s | |
| Plugin on a disk | 14.9 s | 2.6% more |
| Event log on S3 | 14.7 s | |
| Plugin on S3 | 15.1 s | 2.5% more |

With the jar on Spark's own class path in place of `--jars`, the plugin on a disk took 2.1% more time than an event log, and 0.6% more CPU in the driver (five runs each). Real tasks take longer than these, so their share is smaller.

In all these runs Spark dropped no event. The program used 0.5 to 0.7 s of CPU and 17 to 26 MB of memory. The end of the job took 0.1 to 0.7 s, against 0 to 0.5 s with an event log.

### The converter and the pages of earlier plans

| Test | Result |
| --- | --- |
| REST API of 30 applications against Spark's server at `972cdf7a`: 43,439 requests | 13 differences, all in the list of SQL queries of `app-odd`. Spark fails there, as plan 5 says. |
| All pages of 7 of these applications: 34,921 | No new difference. What remains is in plan 5: a default setting that depends on the heap of Spark's server, the jobs pages of `app-order` and `local-thrift`, which fail in Spark, and the words of an error 400. |
| Converting the log of 34 GB (0.76 GB compressed) from a disk, three times | 26.3 to 28.0 s, with 104 to 113 MB of memory. The history file has 124 MB. |
| The same from S3 | 30.6 s, with 169 MB of memory |
| The same 34 GB sent to the plugin's program, as fast as `zstdcat` gives them | 80 s, with 47 MB of memory |

`plugin/test.sh` passes on 4.0.5 and 4.4, on S3 and on HDFS. The test of real storage in `crates/storage/tests/remote.rs` passes on both.

### What differs from an event log of the same job

- "Last Updated", and the name and folder of the log.
- The download of the event log gives an error 404, because there is no event log.
- The run time of tasks that had not ended when the job ended. The server counts it up to the last change of the file.

### Limits

Those in the list near the start of this plan still count, with these changes and additions:

- The program may use 128 MB of memory, which `spark.fasthistory.memory` changes. When a job needs more, the program first leaves out the oldest of what Spark's own UI drops. This is the one exception to "We keep every row". If that is not enough, the file ends early, and the logs of the driver and the server say so.
- The driver waits at most 15 s at its end, not 60 s. When it ends without `spark.stop()`, it waits at most half of the time that Hadoop gives its shutdown hooks, which is also 15 s by default.
- The folder of the plugin must exist on a disk and on HDFS. On S3 there is nothing to create. The server starts without the folder, says so, and keeps looking.
- History files have the mode 0660 on a disk and on HDFS, also the converted ones. So the server must run as their owner or in their group.
- The jar must reach the executors too. With the jar only on the driver's class path, no executor starts, because Spark loads the class in each of them. We saw this with `local-cluster`.
- When a driver on a slow storage is killed, more than 5 s can be missing. The time between two uploads is 20 times as long as an upload takes. In one run on HDFS, the server had 5 of about 25 jobs after the kill.
- After `kill -9`, S3's own client can leave a block of up to 8 MB in the driver's temporary folder.

Not tried yet: Amazon's S3, HDFS with high availability, access by the role of a machine, a real ARM machine, and a cluster with YARN or Kubernetes.

## What the reviews changed

Seven reviews looked at the code of tasks 1 to 6. These are the changes against the code blocks above.

The program and the file format:

- The memory of the program has a limit, `spark.fasthistory.memory`. There was none in the plan, and a container has little to spare beside the driver. The tasks of a large stage are now written in parts of about 8,000 rows, and a save counts the memory that its copy needs.
- Files with such parts have the format version 5, so that an older server says that it can't read them, and doesn't show wrong numbers. Other files keep version 4.
- When the file ends early, it says why, and the server repeats that in its log. The end of the application is still read, so the job doesn't seem to run for good.
- No setting that the program can't read, no name of a folder and no SIGQUIT stops it any more.

The plugin:

- Only threads of our own touch the program, the disk and the storage. A program that hangs, or a disk that doesn't answer, can no longer cut off the end of Spark's own event log.
- The default of `spark.fasthistory.stopTimeout` went from 60 s to 15 s, for the same reason: Hadoop interrupts a driver that takes longer than 30 s to end.
- Its connection to storage is its own. `FileSystem.closeAll()` in a job used to close it.
- Uploads wait on the disk and not in the driver's heap, whatever the job has set for S3.
- At the end, the plugin first uploads what the parts lack, and then the whole file. So a short time is enough for a complete history.
- The program deletes the temporary folder when the driver is killed, also when that happens during the last upload, or when a script started the program.
- Giving up an upload to HDFS leaves no `.tmp` file there.
- `plugin/test.sh` is new. It runs up to 19 cases with real Spark, each with a time limit, and reads merged parts with the server.

The server:

- One odd file in the plugin's folder can't stop it. Pipes, devices and links to them are not opened. Files of a few KB that would take gigabytes of memory are refused. An error while reading one file only ends the work on that file.
- For a damaged file of the plugin, it no longer advises to delete it. That file is the only copy.
- A complete event log stays in place of a plugin's file that lacks events.
- When S3 or HDFS doesn't answer, a page fails after about 30 s. Before, it could take 15 minutes and block all others.
- It tries logs and files again that the storage didn't give. Logs that can never be read hide no others.
- It reads `core-site.xml` and `hdfs-site.xml` as Hadoop does, with variables, included files and final settings. Session tokens don't get into the log or a page.
- Two servers can share a folder for history files on HDFS.

What matters for plan 7:

- New event logs are still only found when the server starts. `Library::refresh` looks every 10 s for the plugin's files, and for logs that the storage didn't give before.
- The server converts all logs before it answers the first request, also those on S3 and HDFS.
- `refresh` works on a copy of the library, and new requests get that copy when it is done. Conversion in the background can work the same way.
