# Replay Rules and REST API Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Convert everything Spark's core listener keeps from an event log, and serve it through Spark's REST API with the same answers as Spark.

**Architecture:** `shs-format` gets version 2 of the file, with records shaped like Spark's API. `shs-replay` ports the rules of Spark's `AppStatusListener` and applies events in log order. The new `shs-api` turns a path and query into an answer without any network code, so tests call it directly, and a thin axum layer serves it. `shs serve` converts a folder of logs and listens.

**Tech Stack:** Rust (edition 2024), prost and protox for Protobuf, zstd, serde_json, rayon, axum with tokio. Python for the comparison tools, with PySpark 4.3.0 and Java 17 to run Spark's history server.

**Spec:** [`docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md`](../specs/2026-12-23-fast-spark-history-server-design.md). This plan is the core of step 2 of its build order.

## Global Constraints

- The behavior to match is Spark `branch-4.4` at commit `972cdf7a`.
- Event logs from all earlier Spark versions are read.
- Open a converted job, files on local disk: under 0.5 s.
- Sort or page a 100,000-task table: under 0.2 s.
- Convert an old log: at least 3 times faster than Spark's replay to disk (1,270 s for the 33.9 GB log).
- Stored size: no larger than the zstd-compressed event log.
- The file starts with a format version. Protobuf field numbers and task column numbers are never reused.
- Event logs are never changed or deleted.
- License: Apache-2.0. No `protoc` is needed to build.
- Before each commit: `cargo fmt --all --check` passes.

## What this plan leaves out

The spec's step 2 is large, so its rarer parts move to a plan of their own. This replaces the table in plan 1:

| Plan | Delivers | Done when |
| --- | --- | --- |
| 1 (done) | File format, speed test | targets met |
| 2 (this one) | Replay rules of Spark's core listener, the application list, the REST API, `shs serve` | Spark's 61 saved API results match, and so does a live Spark server |
| 3 | The rest of the replay: Spark's limits on kept jobs, stages, tasks and executors, SQL, streaming, Connect and Thrift server data, scheduler pools, the RDD graph, stream blocks, lz4, lzf and snappy logs, compacted logs, logs cut off by a crash, and the remaining API paths | live comparison of those paths |
| 4 | The pages, S3 and HDFS, background conversion | the HTML, table and browser comparisons match |
| 5 | The Spark plugin for 4.0 to 4.4 | its files hold the same data as converted logs |
| 6 | Full match run and the targets, on S3 and HDFS too | 100% match, apart from the reviewed list |

Until plan 3:

- A log whose last line is cut off is an error, reported by name while the other logs load.
- A job with over 1,000 jobs or stages, a stage with over 100,000 tasks, or over 100 removed executors shows all of them, where Spark drops the oldest.
- `/sql`, `/streaming`, `/logs`, the stage page's `/taskTable` and the RDD graph answer 404.

Task blocks are still read whole. The 100,000-task page takes about a tenth of its target, so the spec's groups of 4,096 rows are not needed yet.

Small differences from Spark that we accept:

- An error that comes from Spark's web framework has the same status here, but not its HTML page.
- `taskList` with a negative offset or length, or a length near the 32-bit limit, gives a plain result where Spark fails or overflows.
- Dates with less common time zone names use only the day. Quantiles in hexadecimal are refused.
- `lastUpdated` of an application that has not ended is the time we converted its log. Spark uses the time it scanned the log.
- When a log lacks the start of some tasks, an executor's peak memory in a stage can be lower than Spark's.

## Rules that are easy to get wrong

- Only running jobs may be searched when a stage starts. Searching all jobs makes a log with 100,000 jobs take minutes.
- Spark saves most records when something ends, and what is still open once more when the log ends. Between the two, a page can show an older value. The code calls this `save`, and it is why some numbers look late.
- Some API lists come in the order of Scala's hash tables. `scala_order.rs` reproduces that order.
- Executor memory follows 4.4: a removed block gives its memory back. Spark 4.3 adds it a second time.
- Answers are compared as parsed JSON. White space is not part of the match.
- Property values that look like secrets are hidden when they are served, as in Spark, not in the file.

## File Structure

| File | Responsibility |
| --- | --- |
| `crates/format/proto/history.proto` | Records stored in the file, named like Spark's API |
| `crates/format/build.rs`, `src/json.rs`, `src/peaks.rs` | Turn those records into Spark's JSON |
| `crates/format/src/columns.rs` | Task column numbers |
| `crates/format/src/container.rs`, `src/tasks.rs` | Also read back, replace and merge blocks |
| `crates/replay/src/events.rs`, `metrics.rs`, `accumulables.rs`, `reason.rs` | What is read from each event |
| `crates/replay/src/scala_order.rs` | The order of Scala's hash tables |
| `crates/replay/src/state/mod.rs` | Which event changes what, and when a stage is written |
| `crates/replay/src/state/{executors,stages,storage,tasks}.rs` | The rules for each kind of record |
| `crates/replay/src/{columns,convert}.rs` | Task rows to columns, and the parallel reading |
| `crates/api/src/library.rs` | The applications: opening, listing, date filters |
| `crates/api/src/{app,stages,tasks}.rs` | One application's answers |
| `crates/api/src/{dates,query,quantiles,response}.rs` | Spark's rules for parameters and errors |
| `crates/api/src/server.rs`, `crates/cli/src/main.rs` | HTTP, and the commands |
| `crates/api/tests/spark/` | Spark's sample logs and saved answers |
| `crates/api/tests/rules/` | Two more logs, and the answers of a Spark 4.3.0 server. Already in the repository |
| `tools/*.py` | Make those logs, save Spark's answers, compare two servers |

---

### Task 1: File format version 2

**Files:**
- Create: `crates/format/src/columns.rs`, `crates/format/src/json.rs`, `crates/format/src/peaks.rs`
- Modify: `Cargo.toml`, `crates/format/Cargo.toml`, `crates/format/build.rs`, `crates/format/proto/history.proto`, `crates/format/src/lib.rs`, `crates/format/src/container.rs`, `crates/format/src/tasks.rs`
- Test: `crates/format/tests/container.rs`, `crates/format/tests/tasks.rs`, `crates/format/tests/json.rs`

**Interfaces:**
- Consumes: `Writer::{create, add, finish}`, `Reader::{open, read}`, `Column`, `StrBuilder`, `encode`, `TaskBlock` from plan 1.
- Produces: `VERSION = 2`; `BlockKind::{App, Tasks, Jobs, Stages, StageDetail, Executors, Environment, ResourceProfiles, Rdds}`; `Writer::replace(&mut self, kind, key_a, key_b, bytes: &[u8]) -> Result<()>`; `Writer::read(&mut self, kind, key_a, key_b) -> Result<Option<Vec<u8>>>`; `Reader::message::<T>(&self, kind, key_a, key_b) -> Result<Option<T>>`; `container::{pack, unpack}` for compressed records; `tasks::merge(old: &TaskBlock, new: Vec<(u32, Column)>, sort: u32) -> Result<Vec<u8>>`; `TaskBlock::ints(&self, id: u32) -> Result<Vec<i64>>`; `TaskBlock::column_ids`; the numbers in `columns`; `peaks::{COUNT, position}`; the records in `proto`, which `serde_json` writes as Spark's API does.

The other two crates still use version 1. This task takes them out of the workspace, and tasks 2 and 5 bring them back.

- [ ] **Step 1: Write the failing tests**

`crates/format/tests/container.rs`:

```rust
use shs_format::container::{BlockKind, Reader, Writer};
use std::fs;

fn write_sample(dir: &std::path::Path) {
    let mut writer = Writer::create(dir).unwrap();
    writer.add(BlockKind::App, 0, 0, b"app").unwrap();
    writer.add(BlockKind::Tasks, 7, 1, b"tasks of stage 7").unwrap();
    writer.finish().unwrap();
}

#[test]
fn reads_back_each_block_by_key() {
    let dir = tempfile::tempdir().unwrap();
    write_sample(dir.path());
    let reader = Reader::open(dir.path()).unwrap();
    assert_eq!(reader.read(BlockKind::App, 0, 0).unwrap().unwrap(), b"app");
    assert_eq!(reader.read(BlockKind::Tasks, 7, 1).unwrap().unwrap(), b"tasks of stage 7");
    assert!(reader.read(BlockKind::Tasks, 8, 0).unwrap().is_none());
}

#[test]
fn a_block_can_only_be_added_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(dir.path()).unwrap();
    writer.add(BlockKind::Tasks, 1, 0, b"first").unwrap();
    let error = writer.add(BlockKind::Tasks, 1, 0, b"second").unwrap_err().to_string();
    assert!(error.contains("already added"), "{error}");
}

#[test]
fn unfinished_file_is_not_visible() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(dir.path()).unwrap();
    writer.add(BlockKind::App, 0, 0, b"app").unwrap();
    assert!(!dir.path().join("app.shs").exists());
    drop(writer);
    assert!(Reader::open(dir.path()).is_err());
}

#[test]
fn damage_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    write_sample(dir.path());
    let path = dir.path().join("app.shs");
    let good = fs::read(&path).unwrap();

    let mut bad_block = good.clone();
    bad_block[8] ^= 1;
    fs::write(&path, &bad_block).unwrap();
    let reader = Reader::open(dir.path()).unwrap();
    assert!(reader.read(BlockKind::App, 0, 0).unwrap_err().to_string().contains("damaged"));

    let mut bad_index = good.clone();
    bad_index[good.len() - 13] ^= 1; // the last byte before the 12-byte trailer
    fs::write(&path, &bad_index).unwrap();
    let error = Reader::open(dir.path()).err().unwrap().to_string();
    assert!(error.contains("damaged index"), "{error}");

    fs::write(&path, &good[..good.len() - 1]).unwrap();
    assert!(Reader::open(dir.path()).is_err());

    let mut newer = good;
    newer[4] = 9;
    fs::write(&path, &newer).unwrap();
    let error = Reader::open(dir.path()).err().unwrap().to_string();
    assert!(error.contains("format version 9"), "{error}");
}

#[test]
fn a_block_can_be_read_back_and_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(dir.path()).unwrap();
    assert!(writer.read(BlockKind::Tasks, 1, 0).unwrap().is_none());
    writer.add(BlockKind::Tasks, 1, 0, b"first").unwrap();
    writer.add(BlockKind::Tasks, 2, 0, b"other").unwrap();
    assert_eq!(writer.read(BlockKind::Tasks, 1, 0).unwrap().unwrap(), b"first");
    writer.replace(BlockKind::Tasks, 1, 0, b"second").unwrap();
    writer.finish().unwrap();
    let reader = Reader::open(dir.path()).unwrap();
    assert_eq!(reader.read(BlockKind::Tasks, 1, 0).unwrap().unwrap(), b"second");
    assert_eq!(reader.read(BlockKind::Tasks, 2, 0).unwrap().unwrap(), b"other");
}
```

`crates/format/tests/tasks.rs`:

```rust
use shs_format::tasks::{Column, StrBuilder, TaskBlock, encode, merge};

#[test]
fn columns_round_trip_at_every_width() {
    let mut hosts = StrBuilder::default();
    ["a", "b", "a"].iter().for_each(|h| hosts.push(h));
    let hosts = hosts.finish();
    assert_eq!(hosts, Column::Str { dict: vec!["a".into(), "b".into()], codes: vec![0, 1, 0] });
    let columns = vec![
        (1, Column::Int(vec![5, 5, 5])),
        (2, Column::Int(vec![-1, 0, 254])),
        (3, Column::Int(vec![0, 65_535, 1])),
        (4, Column::Int(vec![0, 4_294_967_295, 1])),
        (5, Column::Int(vec![i64::MIN, 0, i64::MAX])),
        (6, hosts),
        (7, Column::Int(vec![0, 256, 1])),
        (8, Column::Int(vec![0, 65_536, 1])),
        (9, Column::Int(vec![0, 4_294_967_296, 1])),
        (10, Column::Str { dict: vec!["x".into()], codes: vec![0, 0, 0] }),
    ];
    let block = TaskBlock::parse(encode(3, &columns).unwrap()).unwrap();
    assert_eq!(block.rows(), 3);
    for (id, column) in &columns {
        assert_eq!(&block.column(*id).unwrap(), column, "column {id}");
    }
}

#[test]
fn a_text_column_without_rows_stays_text() {
    let columns = vec![(1, StrBuilder::default().finish())];
    let block = TaskBlock::parse(encode(0, &columns).unwrap()).unwrap();
    assert_eq!(block.column(1).unwrap(), columns[0].1);
}

#[test]
fn pages_sort_both_ways_with_task_id_ties() {
    let columns = vec![(1, Column::Int(vec![13, 11, 12, 10])), (2, Column::Int(vec![7, 9, 7, 1]))];
    let block = TaskBlock::parse(encode(4, &columns).unwrap()).unwrap();
    assert_eq!(block.page(2, 1, false, 0, 4).unwrap(), [3, 2, 0, 1]);
    assert_eq!(block.page(2, 1, true, 0, 4).unwrap(), [1, 0, 2, 3]);
    assert_eq!(block.page(2, 1, false, 2, 1).unwrap(), [0]);
    assert_eq!(block.page(2, 1, true, 0, 1).unwrap(), [1]);
}

#[test]
fn rejects_uneven_and_cut_off_data() {
    assert!(encode(2, &[(1, Column::Int(vec![1]))]).is_err());
    let bytes = encode(2, &[(1, Column::Int(vec![1, 2]))]).unwrap();
    let block = TaskBlock::parse(bytes[..bytes.len() - 1].to_vec()).unwrap();
    assert!(block.column(1).is_err());
    assert!(TaskBlock::parse(vec![1, 2]).is_err());
}

#[test]
fn merged_rows_are_sorted_together() {
    let text = |values: &[&str]| {
        let mut text = StrBuilder::default();
        values.iter().for_each(|value| text.push(value));
        text.finish()
    };
    let old = vec![(1, Column::Int(vec![1, 4])), (2, text(&["a", "b"]))];
    let old = TaskBlock::parse(encode(2, &old).unwrap()).unwrap();
    let new = vec![(1, Column::Int(vec![3, 2])), (2, text(&["b", "c"]))];
    let block = TaskBlock::parse(merge(&old, new, 1).unwrap()).unwrap();
    assert_eq!(block.ints(1).unwrap(), [1, 2, 3, 4]);
    let Column::Str { dict, codes } = block.column(2).unwrap() else { panic!("not text") };
    let values: Vec<_> = codes.iter().map(|&code| dict[code as usize].as_str()).collect();
    assert_eq!(values, ["a", "c", "b", "b"]);
}

#[test]
fn merging_uneven_or_missing_columns_is_an_error() {
    let ints = |id, values: &[i64]| (id, Column::Int(values.to_vec()));
    let old = encode(2, &[ints(1, &[1, 4]), ints(2, &[10, 40])]).unwrap();
    let old = TaskBlock::parse(old).unwrap();
    assert!(merge(&old, vec![ints(1, &[3, 2]), ints(2, &[5])], 1).is_err());
    assert!(merge(&old, vec![ints(1, &[3, 2]), ints(2, &[5, 6, 7])], 1).is_err());
    assert!(merge(&old, vec![ints(1, &[3, 2])], 1).is_err());
}
```

`crates/format/tests/json.rs`:

```rust
use shs_format::proto::{ExecutorStageSummary, JobData, PeakMetrics};

#[test]
fn messages_become_sparks_json() {
    let job = JobData { job_id: 3, submission_time: Some(1_430_917_381_651), ..Default::default() };
    let json = serde_json::to_value(&job).unwrap();
    assert_eq!(json["jobId"], 3);
    assert_eq!(json["submissionTime"], "2015-05-06T13:03:01.651GMT");
    assert_eq!(json["stageIds"], serde_json::json!([]));
    assert!(json.get("completionTime").is_none(), "Spark leaves out what is not set");
    assert!(json.get("skippedStages").is_none(), "not in Spark's API");
}

#[test]
fn peaks_are_listed_by_name() {
    let mut values = vec![0; shs_format::peaks::COUNT];
    values[0] = 7;
    let peaks = Some(PeakMetrics { values });
    let summary = ExecutorStageSummary { peak_memory_metrics: peaks, ..Default::default() };
    let json = serde_json::to_value(&summary).unwrap();
    let peaks = json["peakMemoryMetrics"].as_object().unwrap();
    assert_eq!(peaks["JVMHeapMemory"], 7);
    let mut names: Vec<_> = peaks.keys().map(String::as_str).collect();
    names.sort_unstable();
    assert_eq!(names, NAMES);
}

/// Sorted, from Spark's `ExecutorMetricType`.
const NAMES: [&str; 23] = [
    "ConcurrentGCCount",
    "ConcurrentGCTime",
    "DirectPoolMemory",
    "JVMHeapMemory",
    "JVMOffHeapMemory",
    "MajorGCCount",
    "MajorGCTime",
    "MappedPoolMemory",
    "MinorGCCount",
    "MinorGCTime",
    "OffHeapExecutionMemory",
    "OffHeapStorageMemory",
    "OffHeapUnifiedMemory",
    "OnHeapExecutionMemory",
    "OnHeapStorageMemory",
    "OnHeapUnifiedMemory",
    "ProcessTreeJVMRSSMemory",
    "ProcessTreeJVMVMemory",
    "ProcessTreeOtherRSSMemory",
    "ProcessTreeOtherVMemory",
    "ProcessTreePythonRSSMemory",
    "ProcessTreePythonVMemory",
    "TotalGCTime",
];

#[test]
fn a_time_that_is_not_known_yet_is_just_before_1970() {
    assert_eq!(shs_format::json::format_date(-1), "1969-12-31T23:59:59.999GMT");
}
```

- [ ] **Step 2: Set up the workspace**

`Cargo.toml`:

```toml
[workspace]
resolver = "3"
members = ["crates/format"]

[workspace.package]
version = "0.1.0"
edition = "2024"
license = "Apache-2.0"

[workspace.dependencies]
anyhow = "1"
axum = { version = "0.8", default-features = false, features = ["http1", "tokio"] }
crc32c = "0.6"
form_urlencoded = "1"
percent-encoding = "2"
prost = "0.14"
prost-build = "0.14"
prost-types = "0.14"
protox = "0.9"
rayon = "1"
regex = "1"
serde = { version = "1", features = ["derive"] }
serde_json = { version = "1", features = ["raw_value"] }
tempfile = "3"
tokio = { version = "1", features = ["net", "rt-multi-thread"] }
zstd = "0.13"

[profile.release]
debug = 1
```

`crates/format/Cargo.toml`:

```toml
[package]
name = "shs-format"
version.workspace = true
edition.workspace = true
license.workspace = true

[dependencies]
anyhow.workspace = true
crc32c.workspace = true
prost.workspace = true
serde.workspace = true
zstd.workspace = true

[build-dependencies]
prost-build.workspace = true
prost-types.workspace = true
protox.workspace = true

[dev-dependencies]
tempfile.workspace = true
serde_json.workspace = true
```

- [ ] **Step 3: Run the tests to make sure they fail**

Run: `cargo test -p shs-format`
Expected: FAIL to compile, with errors such as "no `merge` in `tasks`" and "no variant `App`"

- [ ] **Step 4: Write the schema**

The build script adds the JSON rules: camelCase names, dates as text, no `null` values, and no fields that Spark's API lacks.

`crates/format/proto/history.proto`:

```proto
syntax = "proto3";
package shs.v1;

// ---- The container ----

// Where one block is. key_a and key_b depend on the kind, e.g. stage ID and attempt.
message BlockRef {
  uint32 kind = 1;
  uint64 key_a = 2;
  uint64 key_b = 3;
  uint32 file = 4;
  uint64 offset = 5;
  uint64 len = 6;
  fixed32 crc32c = 7;
}

message Index {
  repeated string files = 1;
  repeated BlockRef blocks = 2;
}

// ---- Task columns ----

// value = base + unsigned little-endian integer of `width` bytes (0, 1, 2, 4 or 8).
// In a text column, value is a position in the dictionary, a compressed Dictionary.
message ColumnMeta {
  reserved 6;
  uint32 id = 1;
  sint64 base = 2;
  uint32 width = 3;
  uint64 offset = 4;
  uint64 len = 5;
  bool text = 7;
  uint64 dict_offset = 8;
  uint64 dict_len = 9;
}

message TaskHeader {
  uint32 rows = 1;
  repeated ColumnMeta columns = 2;
}

message Dictionary {
  repeated string values = 1;
}

// ---- What the pages and the REST API show ----
// Names follow Spark's REST API, so these messages turn into its JSON as they are.
// Times are milliseconds since 1970. Spark uses -1 for "not yet".

message App {
  string id = 1;
  string name = 2;
  optional string attempt_id = 3;
  int64 start_time = 4;
  int64 end_time = 5;
  // When the event log last changed or, for an application that has not ended, when it was read.
  int64 last_updated = 6;
  int64 duration = 7;
  string spark_user = 8;
  bool completed = 9;
  string app_spark_version = 10;
  optional int32 exit_code = 11;
  // When the event log last changed.
  int64 log_modified = 12;
}

message Jobs {
  repeated JobData jobs = 1;
}

message JobData {
  int32 job_id = 1;
  string name = 2;
  optional string description = 3;
  optional int64 submission_time = 4;
  optional int64 completion_time = 5;
  repeated int32 stage_ids = 6;
  optional string job_group = 7;
  repeated string job_tags = 8;
  string status = 9;
  int32 num_tasks = 10;
  int32 num_active_tasks = 11;
  int32 num_completed_tasks = 12;
  int32 num_skipped_tasks = 13;
  int32 num_failed_tasks = 14;
  int32 num_killed_tasks = 15;
  int32 num_completed_indices = 16;
  int32 num_active_stages = 17;
  int32 num_completed_stages = 18;
  int32 num_skipped_stages = 19;
  int32 num_failed_stages = 20;
  map<string, int32> killed_tasks_summary = 21;
  // Not in the REST API: the pages need them.
  repeated int32 skipped_stages = 22;
  optional int64 sql_execution_id = 23;
}

message Stages {
  repeated StageData stages = 1;
}

message StageData {
  string status = 1;
  int32 stage_id = 2;
  int32 attempt_id = 3;
  int32 num_tasks = 4;
  int32 num_active_tasks = 5;
  int32 num_complete_tasks = 6;
  int32 num_failed_tasks = 7;
  int32 num_killed_tasks = 8;
  int32 num_completed_indices = 9;
  optional int64 submission_time = 10;
  optional int64 first_task_launched_time = 11;
  optional int64 completion_time = 12;
  optional string failure_reason = 13;
  int64 executor_deserialize_time = 14;
  int64 executor_deserialize_cpu_time = 15;
  int64 executor_run_time = 16;
  int64 executor_cpu_time = 17;
  int64 result_size = 18;
  int64 jvm_gc_time = 19;
  int64 result_serialization_time = 20;
  int64 memory_bytes_spilled = 21;
  int64 disk_bytes_spilled = 22;
  int64 peak_execution_memory = 23;
  int64 input_bytes = 24;
  int64 input_records = 25;
  int64 output_bytes = 26;
  int64 output_records = 27;
  int64 shuffle_remote_blocks_fetched = 28;
  int64 shuffle_local_blocks_fetched = 29;
  int64 shuffle_fetch_wait_time = 30;
  int64 shuffle_remote_bytes_read = 31;
  int64 shuffle_remote_bytes_read_to_disk = 32;
  int64 shuffle_local_bytes_read = 33;
  int64 shuffle_read_bytes = 34;
  int64 shuffle_read_records = 35;
  int64 shuffle_corrupt_merged_block_chunks = 36;
  int64 shuffle_merged_fetch_fallback_count = 37;
  int64 shuffle_merged_remote_blocks_fetched = 38;
  int64 shuffle_merged_local_blocks_fetched = 39;
  int64 shuffle_merged_remote_chunks_fetched = 40;
  int64 shuffle_merged_local_chunks_fetched = 41;
  int64 shuffle_merged_remote_bytes_read = 42;
  int64 shuffle_merged_local_bytes_read = 43;
  int64 shuffle_remote_reqs_duration = 44;
  int64 shuffle_merged_remote_reqs_duration = 45;
  int64 shuffle_write_bytes = 46;
  int64 shuffle_write_time = 47;
  int64 shuffle_write_records = 48;
  string name = 49;
  optional string description = 50;
  string details = 51;
  string scheduling_pool = 52;
  repeated int32 rdd_ids = 53;
  repeated AccumulableInfo accumulator_updates = 54;
  map<string, int32> killed_tasks_summary = 55;
  int32 resource_profile_id = 56;
  optional PeakMetrics peak_executor_metrics = 57;
  bool is_shuffle_push_enabled = 58;
  int32 shuffle_mergers_count = 59;
  // Not in the REST API: the stage page needs them.
  repeated int32 job_ids = 60;
  map<string, int64> locality = 61;
}

message AccumulableInfo {
  int64 id = 1;
  optional string name = 2;
  optional string update = 3;
  optional string value = 4;
}

// One value per name in peaks::NAMES, in that order.
message PeakMetrics {
  repeated int64 values = 1;
}

// The parts of a stage that only its own page needs.
message StageDetail {
  map<string, ExecutorStageSummary> executors = 1;
  optional SpeculationStageSummary speculation = 2;
}

message ExecutorStageSummary {
  int64 task_time = 1;
  int32 failed_tasks = 2;
  int32 succeeded_tasks = 3;
  int32 killed_tasks = 4;
  int64 input_bytes = 5;
  int64 input_records = 6;
  int64 output_bytes = 7;
  int64 output_records = 8;
  int64 shuffle_read = 9;
  int64 shuffle_read_records = 10;
  int64 shuffle_write = 11;
  int64 shuffle_write_records = 12;
  int64 memory_bytes_spilled = 13;
  int64 disk_bytes_spilled = 14;
  optional PeakMetrics peak_memory_metrics = 15;
  bool is_excluded_for_stage = 16;
}

message SpeculationStageSummary {
  int32 num_tasks = 1;
  int32 num_active_tasks = 2;
  int32 num_completed_tasks = 3;
  int32 num_failed_tasks = 4;
  int32 num_killed_tasks = 5;
}

message Executors {
  repeated ExecutorSummary executors = 1;
  repeated ProcessSummary processes = 2;
}

message ExecutorSummary {
  string id = 1;
  optional string host_port = 2;
  bool is_active = 3;
  int32 rdd_blocks = 4;
  int64 memory_used = 5;
  int64 disk_used = 6;
  int32 total_cores = 7;
  int32 max_tasks = 8;
  int32 active_tasks = 9;
  int32 failed_tasks = 10;
  int32 completed_tasks = 11;
  int32 total_tasks = 12;
  int64 total_duration = 13;
  int64 total_gc_time = 14;
  int64 total_input_bytes = 15;
  int64 total_shuffle_read = 16;
  int64 total_shuffle_write = 17;
  int64 max_memory = 18;
  int64 add_time = 19;
  optional int64 remove_time = 20;
  optional string remove_reason = 21;
  map<string, string> executor_logs = 22;
  optional MemoryMetrics memory_metrics = 23;
  optional PeakMetrics peak_memory_metrics = 24;
  map<string, string> attributes = 25;
  map<string, ResourceInformation> resources = 26;
  int32 resource_profile_id = 27;
  bool is_excluded = 28;
  repeated int32 excluded_in_stages = 29;
}

message MemoryMetrics {
  int64 used_on_heap_storage_memory = 1;
  int64 used_off_heap_storage_memory = 2;
  int64 total_on_heap_storage_memory = 3;
  int64 total_off_heap_storage_memory = 4;
}

message ResourceInformation {
  string name = 1;
  repeated string addresses = 2;
}

message ProcessSummary {
  string id = 1;
  string host_port = 2;
  bool is_active = 3;
  int32 total_cores = 4;
  int64 add_time = 5;
  map<string, string> process_logs = 6;
}

message Rdds {
  repeated RddStorageInfo rdds = 1;
}

message RddStorageInfo {
  int32 id = 1;
  string name = 2;
  int32 num_partitions = 3;
  int32 num_cached_partitions = 4;
  string storage_level = 5;
  int64 memory_used = 6;
  int64 disk_used = 7;
  repeated RddDataDistribution data_distribution = 8;
  repeated RddPartitionInfo partitions = 9;
}

message RddDataDistribution {
  optional string address = 1;
  int64 memory_used = 2;
  int64 memory_remaining = 3;
  int64 disk_used = 4;
  optional int64 on_heap_memory_used = 5;
  optional int64 off_heap_memory_used = 6;
  optional int64 on_heap_memory_remaining = 7;
  optional int64 off_heap_memory_remaining = 8;
}

message RddPartitionInfo {
  string block_name = 1;
  string storage_level = 2;
  int64 memory_used = 3;
  int64 disk_used = 4;
  repeated string executors = 5;
}

// As the log has it. Whoever shows the properties must redact them first.
message Environment {
  RuntimeInfo runtime = 1;
  map<string, string> spark_properties = 2;
  map<string, string> hadoop_properties = 3;
  map<string, string> system_properties = 4;
  map<string, string> metrics_properties = 5;
  map<string, string> classpath_entries = 6;
}

message RuntimeInfo {
  optional string java_version = 1;
  optional string java_home = 2;
  optional string scala_version = 3;
}

message ResourceProfiles {
  repeated ResourceProfileInfo profiles = 1;
}

message ResourceProfileInfo {
  int32 id = 1;
  map<string, ExecutorResourceRequest> executor_resources = 2;
  map<string, TaskResourceRequest> task_resources = 3;
}

message ExecutorResourceRequest {
  string resource_name = 1;
  int64 amount = 2;
  string discovery_script = 3;
  string vendor = 4;
}

message TaskResourceRequest {
  string resource_name = 1;
  double amount = 2;
}
```

`crates/format/build.rs`:

```rust
use prost_types::field_descriptor_proto::{Label, Type};

/// Fields shown as a date. Every other time is a duration.
const DATES: [&str; 5] = [
    "App.start_time",
    "App.end_time",
    "App.last_updated",
    "ExecutorSummary.add_time",
    "ProcessSummary.add_time",
];
const OPTIONAL_DATES: [&str; 6] = [
    "JobData.submission_time",
    "JobData.completion_time",
    "StageData.submission_time",
    "StageData.first_task_launched_time",
    "StageData.completion_time",
    "ExecutorSummary.remove_time",
];
/// Fields the pages need but the REST API does not have.
const NOT_IN_API: [&str; 4] = [
    "JobData.skipped_stages",
    "JobData.sql_execution_id",
    "StageData.job_ids",
    "StageData.locality",
];

/// Generates the messages, with the serde attributes that turn them into Spark's REST API JSON.
fn main() {
    println!("cargo:rerun-if-changed=proto/history.proto");
    let files =
        protox::compile(["proto/history.proto"], ["proto"]).expect("history.proto is valid");
    let mut config = prost_build::Config::new();
    config.btree_map(["."]);
    config.type_attribute(".", "#[derive(serde::Serialize)] #[serde(rename_all = \"camelCase\")]");
    for message in files.file.iter().flat_map(|file| &file.message_type) {
        for field in &message.field {
            let single = field.label() != Label::Repeated;
            if field.proto3_optional() || (single && field.r#type() == Type::Message) {
                let path = format!("{}.{}", message.name(), field.name());
                config.field_attribute(path, "#[serde(skip_serializing_if = \"Option::is_none\")]");
            }
        }
    }
    for path in DATES {
        config.field_attribute(path, "#[serde(serialize_with = \"crate::json::date\")]");
    }
    for path in OPTIONAL_DATES {
        config.field_attribute(path, "#[serde(serialize_with = \"crate::json::optional_date\")]");
    }
    for path in NOT_IN_API {
        config.field_attribute(path, "#[serde(skip)]");
    }
    config.field_attribute(
        "RddStorageInfo.data_distribution",
        "#[serde(skip_serializing_if = \"Vec::is_empty\")]",
    );
    config.field_attribute("PeakMetrics.values", "#[serde(flatten, with = \"crate::peaks\")]");
    config.field_attribute("ExecutorSummary.total_gc_time", "#[serde(rename = \"totalGCTime\")]");
    config.compile_fds(files).expect("generate Rust types");
}
```

`crates/format/src/json.rs`:

```rust
//! Dates the way Spark's REST API writes them, such as `2015-02-03T16:43:07.191GMT`.
use serde::Serializer;

pub fn format_date(ms: i64) -> String {
    let (days, ms) = (ms.div_euclid(86_400_000), ms.rem_euclid(86_400_000));
    let (year, month, day) = civil(days);
    let (hour, minute, second) = (ms / 3_600_000, ms / 60_000 % 60, ms / 1000 % 60);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{:03}GMT", ms % 1000)
}

pub fn date<S: Serializer>(ms: &i64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&format_date(*ms))
}

/// The field is left out when there is no date, so `None` never gets here.
pub fn optional_date<S: Serializer>(ms: &Option<i64>, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&format_date(ms.unwrap_or_default()))
}

/// Days since 1970 to a date, after Howard Hinnant's `civil_from_days`.
fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year = (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year + year / 4 - year / 100);
    let shifted = (5 * day_of_year + 2) / 153; // months since March
    let month = if shifted < 10 { shifted + 3 } else { shifted - 9 };
    let day = day_of_year - (153 * shifted + 2) / 5 + 1;
    (year + era * 400 + i64::from(month <= 2), month, day)
}
```

`crates/format/src/peaks.rs`:

```rust
//! Peak executor metrics: one value per name, in this order. The order is part of the file format.
use serde::Serializer;
use serde::ser::SerializeMap;

pub const COUNT: usize = 23;
pub const NAMES: [&str; COUNT] = [
    "JVMHeapMemory",
    "JVMOffHeapMemory",
    "OnHeapExecutionMemory",
    "OffHeapExecutionMemory",
    "OnHeapStorageMemory",
    "OffHeapStorageMemory",
    "OnHeapUnifiedMemory",
    "OffHeapUnifiedMemory",
    "DirectPoolMemory",
    "MappedPoolMemory",
    "ProcessTreeJVMVMemory",
    "ProcessTreeJVMRSSMemory",
    "ProcessTreePythonVMemory",
    "ProcessTreePythonRSSMemory",
    "ProcessTreeOtherVMemory",
    "ProcessTreeOtherRSSMemory",
    "MinorGCCount",
    "MinorGCTime",
    "MajorGCCount",
    "MajorGCTime",
    TOTAL_GC_TIME,
    "ConcurrentGCCount",
    "ConcurrentGCTime",
];
pub const TOTAL_GC_TIME: &str = "TotalGCTime";

pub fn position(name: &str) -> Option<usize> {
    NAMES.iter().position(|known| *known == name)
}

pub fn serialize<S: Serializer>(values: &[i64], serializer: S) -> Result<S::Ok, S::Error> {
    let mut map = serializer.serialize_map(Some(COUNT))?;
    for (name, value) in NAMES.iter().zip(values) {
        map.serialize_entry(name, value)?;
    }
    map.end()
}
```

`crates/format/src/columns.rs`:

```rust
//! Task column numbers. They are part of the file format, so never reuse or renumber one.

pub const TASK_ID: u32 = 1;
pub const INDEX: u32 = 2;
pub const ATTEMPT: u32 = 3;
pub const PARTITION: u32 = 4;
pub const LAUNCH: u32 = 5;
/// 0 when the task was still running at the end of the log.
pub const FINISH: u32 = 6;
/// When the driver began to fetch the result, or 0.
pub const RESULT_FETCH_START: u32 = 7;
pub const SPECULATIVE: u32 = 8;
/// 0 only for tasks still running at the end of the log.
pub const HAS_METRICS: u32 = 9;
pub const EXECUTOR: u32 = 10;
pub const HOST: u32 = 11;
pub const LOCALITY: u32 = 12;
pub const STATUS: u32 = 13;
pub const ERROR: u32 = 14;
/// Accumulators the user named, as the REST API's JSON. Empty when there are none.
pub const ACCUMULATORS: u32 = 15;
/// Tells an empty error message from none.
pub const HAS_ERROR: u32 = 16;

/// The metric at position `m` is in column `METRICS + m`.
pub const METRICS: u32 = 20;
pub const METRIC_COUNT: usize = 34;

/// Positions of the task metrics.
pub mod metric {
    pub const DESERIALIZE_TIME: usize = 0;
    pub const DESERIALIZE_CPU_TIME: usize = 1;
    pub const RUN_TIME: usize = 2;
    pub const CPU_TIME: usize = 3;
    pub const PEAK_MEMORY: usize = 4;
    pub const RESULT_SIZE: usize = 5;
    pub const GC_TIME: usize = 6;
    pub const SERIALIZATION_TIME: usize = 7;
    pub const MEMORY_SPILLED: usize = 8;
    pub const DISK_SPILLED: usize = 9;
    pub const INPUT_BYTES: usize = 10;
    pub const INPUT_RECORDS: usize = 11;
    pub const OUTPUT_BYTES: usize = 12;
    pub const OUTPUT_RECORDS: usize = 13;
    pub const REMOTE_BLOCKS: usize = 14;
    pub const LOCAL_BLOCKS: usize = 15;
    pub const FETCH_WAIT: usize = 16;
    pub const REMOTE_BYTES: usize = 17;
    pub const REMOTE_BYTES_TO_DISK: usize = 18;
    pub const LOCAL_BYTES: usize = 19;
    pub const READ_RECORDS: usize = 20;
    pub const REMOTE_REQUESTS: usize = 21;
    pub const WRITE_BYTES: usize = 22;
    pub const WRITE_TIME: usize = 23;
    pub const WRITE_RECORDS: usize = 24;
    // Push-based shuffle.
    pub const CORRUPT_CHUNKS: usize = 25;
    pub const FETCH_FALLBACKS: usize = 26;
    pub const MERGED_REMOTE_BLOCKS: usize = 27;
    pub const MERGED_LOCAL_BLOCKS: usize = 28;
    pub const MERGED_REMOTE_CHUNKS: usize = 29;
    pub const MERGED_LOCAL_CHUNKS: usize = 30;
    pub const MERGED_REMOTE_BYTES: usize = 31;
    pub const MERGED_LOCAL_BYTES: usize = 32;
    pub const MERGED_REMOTE_REQUESTS: usize = 33;
}
```

`crates/format/src/lib.rs`:

```rust
//! The history file format: checksummed blocks plus an index that locates them.
pub mod columns;
pub mod container;
pub mod json;
pub mod peaks;
pub mod tasks;

#[allow(clippy::large_enum_variant)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/shs.v1.rs"));
}
```

- [ ] **Step 5: Extend blocks and task columns**

`crates/format/src/container.rs`:

```rust
//! File layout: MAGIC, version, blocks, index, index length, index checksum, MAGIC.
use crate::proto::{BlockRef, Index};
use anyhow::{Context, Result, bail, ensure};
use prost::Message;
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 4] = b"SHSF";
pub const VERSION: u16 = 2;
const HEADER_LEN: u64 = 6;
const TRAILER_LEN: u64 = 12;
const FILE_NAME: &str = "app.shs";
const ZSTD_LEVEL: i32 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum BlockKind {
    App = 1,
    /// Keys: stage ID and attempt.
    Tasks = 2,
    Jobs = 3,
    Stages = 4,
    /// Keys: stage ID and attempt.
    StageDetail = 5,
    Executors = 6,
    Environment = 7,
    ResourceProfiles = 8,
    Rdds = 9,
}

/// Writes one `app.shs`. The file only appears under its real name after `finish`.
/// Only one writer may use a folder at a time.
pub struct Writer {
    out: BufWriter<File>,
    temp: PathBuf,
    target: PathBuf,
    offset: u64,
    blocks: HashMap<(u32, u64, u64), BlockRef>,
}

impl Writer {
    pub fn create(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        let temp = dir.join(format!("{FILE_NAME}.tmp"));
        let mut out = BufWriter::new(
            File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&temp)
                .with_context(|| format!("create {}", temp.display()))?,
        );
        out.write_all(MAGIC)?;
        out.write_all(&VERSION.to_le_bytes())?;
        Ok(Self {
            out,
            temp,
            target: dir.join(FILE_NAME),
            offset: HEADER_LEN,
            blocks: HashMap::new(),
        })
    }

    pub fn add(&mut self, kind: BlockKind, key_a: u64, key_b: u64, bytes: &[u8]) -> Result<()> {
        ensure!(
            !self.blocks.contains_key(&(kind as u32, key_a, key_b)),
            "{kind:?} block {key_a}/{key_b} was already added"
        );
        self.replace(kind, key_a, key_b, bytes)
    }

    /// Adds a block, or puts it in place of the one with the same key. The old bytes stay in the
    /// file as unused space, so this is for rare cases.
    pub fn replace(&mut self, kind: BlockKind, key_a: u64, key_b: u64, bytes: &[u8]) -> Result<()> {
        self.out.write_all(bytes)?;
        let block = BlockRef {
            kind: kind as u32,
            key_a,
            key_b,
            file: 0,
            offset: self.offset,
            len: bytes.len() as u64,
            crc32c: crc32c::crc32c(bytes),
        };
        self.blocks.insert((kind as u32, key_a, key_b), block);
        self.offset += bytes.len() as u64;
        Ok(())
    }

    /// Reads back a block added earlier.
    pub fn read(&mut self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<Vec<u8>>> {
        let Some(block) = self.blocks.get(&(kind as u32, key_a, key_b)) else { return Ok(None) };
        self.out.flush()?;
        let mut bytes = vec![0; block.len as usize];
        self.out.get_ref().read_exact_at(&mut bytes, block.offset)?;
        Ok(Some(bytes))
    }

    pub fn finish(mut self) -> Result<()> {
        let mut blocks: Vec<_> = self.blocks.into_values().collect();
        blocks.sort_unstable_by_key(|block| block.offset);
        let index = Index { files: vec![FILE_NAME.into()], blocks }.encode_to_vec();
        let index_len = u32::try_from(index.len()).context("the index is over 4 GiB")?;
        self.out.write_all(&index)?;
        self.out.write_all(&index_len.to_le_bytes())?;
        self.out.write_all(&crc32c::crc32c(&index).to_le_bytes())?;
        self.out.write_all(MAGIC)?;
        self.out.into_inner()?.sync_all()?;
        std::fs::rename(&self.temp, &self.target)?;
        Ok(())
    }
}

/// Reads single blocks by key. Opening reads only the index.
pub struct Reader {
    path: PathBuf,
    file: File,
    blocks: HashMap<(u32, u64, u64), BlockRef>,
}

impl Reader {
    pub fn open(dir: &Path) -> Result<Self> {
        let path = dir.join(FILE_NAME);
        let file = File::open(&path).with_context(|| format!("open {}", path.display()))?;
        let size = file.metadata()?.len();
        ensure!(size >= HEADER_LEN + TRAILER_LEN, "{} is too short", path.display());

        let mut header = [0; HEADER_LEN as usize];
        file.read_exact_at(&mut header, 0)?;
        ensure!(&header[..4] == MAGIC, "{} is not a history file", path.display());
        let version = u16::from_le_bytes([header[4], header[5]]);
        if version != VERSION {
            bail!("{} has format version {version}, this server reads {VERSION}", path.display());
        }

        let mut trailer = [0; TRAILER_LEN as usize];
        file.read_exact_at(&mut trailer, size - TRAILER_LEN)?;
        ensure!(&trailer[8..] == MAGIC, "{} is incomplete", path.display());
        let len = u32::from_le_bytes(trailer[..4].try_into()?) as u64;
        let crc = u32::from_le_bytes(trailer[4..8].try_into()?);
        ensure!(len <= size - HEADER_LEN - TRAILER_LEN, "{} has a damaged index", path.display());
        let mut index = vec![0; len as usize];
        file.read_exact_at(&mut index, size - TRAILER_LEN - len)?;
        ensure!(crc32c::crc32c(&index) == crc, "{} has a damaged index", path.display());

        let index = Index::decode(index.as_slice())?;
        let fits = |b: &BlockRef| b.offset.checked_add(b.len).is_some_and(|end| end <= size);
        ensure!(index.blocks.iter().all(fits), "{} has a damaged index", path.display());
        let blocks = index.blocks.into_iter().map(|b| ((b.kind, b.key_a, b.key_b), b)).collect();
        Ok(Self { path, file, blocks })
    }

    /// Returns `None` when the job has no such block.
    pub fn read(&self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<Vec<u8>>> {
        let Some(block) = self.blocks.get(&(kind as u32, key_a, key_b)) else { return Ok(None) };
        let mut bytes = vec![0; block.len as usize];
        self.file.read_exact_at(&mut bytes, block.offset)?;
        ensure!(
            crc32c::crc32c(&bytes) == block.crc32c,
            "{kind:?} block {key_a}/{key_b} of {} is damaged. Delete this file and restart the server to convert the event log again",
            self.path.display()
        );
        Ok(Some(bytes))
    }

    pub fn message<M: Message + Default>(
        &self,
        kind: BlockKind,
        key_a: u64,
        key_b: u64,
    ) -> Result<Option<M>> {
        self.read(kind, key_a, key_b)?.map(|bytes| unpack(&bytes)).transpose()
    }
}

/// How every block except the tasks is stored: a compressed Protobuf message.
pub fn pack(message: &impl Message) -> Result<Vec<u8>> {
    Ok(zstd::encode_all(&message.encode_to_vec()[..], ZSTD_LEVEL)?)
}

pub fn unpack<M: Message + Default>(bytes: &[u8]) -> Result<M> {
    Ok(M::decode(&zstd::decode_all(bytes)?[..])?)
}
```

`crates/format/src/tasks.rs`:

```rust
//! One stage's tasks, stored by column so a page decodes only the columns it needs.
use crate::proto::{ColumnMeta, Dictionary, TaskHeader};
use anyhow::{Context, Result, bail, ensure};
use prost::Message;
use std::collections::HashMap;

const ZSTD_LEVEL: i32 = 3;

#[derive(Clone, Debug, PartialEq)]
pub enum Column {
    Int(Vec<i64>),
    Str { dict: Vec<String>, codes: Vec<i64> },
}

/// Builds a string column, keeping each distinct value once.
#[derive(Default)]
pub struct StrBuilder {
    dict: Vec<String>,
    codes: Vec<i64>,
    seen: HashMap<String, i64>,
}

impl StrBuilder {
    pub fn push(&mut self, value: &str) {
        let code = match self.seen.get(value) {
            Some(code) => *code,
            None => {
                let code = self.dict.len() as i64;
                self.dict.push(value.to_owned());
                self.seen.insert(value.to_owned(), code);
                code
            }
        };
        self.codes.push(code);
    }

    pub fn finish(self) -> Column {
        Column::Str { dict: self.dict, codes: self.codes }
    }
}

/// Layout: header length (u32), header, then the compressed columns.
pub fn encode(rows: usize, columns: &[(u32, Column)]) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    let mut metas = Vec::with_capacity(columns.len());
    for (id, column) in columns {
        let (values, dict) = match column {
            Column::Int(values) => (values, None),
            Column::Str { dict, codes } => (codes, Some(dict)),
        };
        ensure!(values.len() == rows, "column {id} has {} rows, expected {rows}", values.len());
        let (base, width, raw) = pack(values);
        let packed = zstd::bulk::compress(&raw, ZSTD_LEVEL)?;
        let (offset, len) = (body.len() as u64, packed.len() as u64);
        body.extend_from_slice(&packed);
        let dict_offset = body.len() as u64;
        if let Some(values) = dict {
            let values = Dictionary { values: values.clone() }.encode_to_vec();
            body.extend_from_slice(&zstd::encode_all(&values[..], ZSTD_LEVEL)?);
        }
        metas.push(ColumnMeta {
            id: *id,
            base,
            width,
            offset,
            len,
            text: dict.is_some(),
            dict_offset,
            dict_len: body.len() as u64 - dict_offset,
        });
    }
    let header = TaskHeader { rows: rows as u32, columns: metas }.encode_to_vec();
    let mut out = Vec::with_capacity(4 + header.len() + body.len());
    out.extend_from_slice(&(header.len() as u32).to_le_bytes());
    out.extend_from_slice(&header);
    out.extend_from_slice(&body);
    Ok(out)
}

/// Adds rows to a block and sorts them all by the numeric column `sort`.
pub fn merge(old: &TaskBlock, new: Vec<(u32, Column)>, sort: u32) -> Result<Vec<u8>> {
    let missing = old.column_ids().find(|id| new.iter().all(|(new, _)| new != id));
    ensure!(missing.is_none(), "task column {missing:?} is missing");
    let mut columns = Vec::with_capacity(new.len());
    for (id, new) in new {
        let column = match (old.column(id)?, new) {
            (Column::Int(mut values), Column::Int(more)) => {
                values.extend(more);
                Column::Int(values)
            }
            (Column::Str { mut dict, mut codes }, Column::Str { dict: more, codes: rows }) => {
                let first = dict.len() as i64;
                dict.extend(more);
                codes.extend(rows.into_iter().map(|code| first + code));
                Column::Str { dict, codes }
            }
            _ => bail!("task column {id} changed its type"),
        };
        columns.push((id, column));
    }
    let keys = columns.iter().find_map(|(id, column)| match column {
        Column::Int(keys) if *id == sort => Some(keys),
        _ => None,
    });
    let keys = keys.with_context(|| format!("no numeric task column {sort}"))?;
    let mut order: Vec<usize> = (0..keys.len()).collect();
    order.sort_by_key(|&row| keys[row]);
    for (id, column) in &mut columns {
        let (Column::Int(values) | Column::Str { codes: values, .. }) = column;
        ensure!(values.len() == order.len(), "column {id} has {} rows", values.len());
        *values = order.iter().map(|&row| values[row]).collect();
    }
    encode(order.len(), &columns)
}

pub struct TaskBlock {
    bytes: Vec<u8>,
    body: usize,
    header: TaskHeader,
}

impl TaskBlock {
    pub fn parse(bytes: Vec<u8>) -> Result<Self> {
        let len = bytes.first_chunk::<4>().context("task block is too short")?;
        let body = 4 + u32::from_le_bytes(*len) as usize;
        let header = TaskHeader::decode(bytes.get(4..body).context("task header is cut off")?)?;
        Ok(Self { bytes, body, header })
    }

    pub fn rows(&self) -> usize {
        self.header.rows as usize
    }

    pub fn column(&self, id: u32) -> Result<Column> {
        let meta = self.header.columns.iter().find(|c| c.id == id);
        let meta = meta.with_context(|| format!("no task column {id}"))?;
        let packed = self.part(meta.offset, meta.len)?;
        ensure!(meta.width <= 8, "column {id} has the wrong width");
        let raw = zstd::bulk::decompress(packed, self.rows() * meta.width as usize)?;
        let values = unpack(meta.base, meta.width, &raw, self.rows())?;
        if !meta.text {
            return Ok(Column::Int(values));
        }
        let dict = zstd::decode_all(self.part(meta.dict_offset, meta.dict_len)?)?;
        Ok(Column::Str { dict: Dictionary::decode(&dict[..])?.values, codes: values })
    }

    fn part(&self, offset: u64, len: u64) -> Result<&[u8]> {
        let body = &self.bytes[self.body..];
        let end = offset.checked_add(len).context("column is cut off")?;
        body.get(offset as usize..end as usize).context("column is cut off")
    }

    pub fn ints(&self, id: u32) -> Result<Vec<i64>> {
        match self.column(id)? {
            Column::Int(values) => Ok(values),
            Column::Str { .. } => bail!("task column {id} is text"),
        }
    }

    pub fn column_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.header.columns.iter().map(|column| column.id)
    }

    /// Row numbers for one page, sorted by a numeric column. Ties follow `tie`, the task ID.
    pub fn page(
        &self,
        sort: u32,
        tie: u32,
        desc: bool,
        offset: usize,
        len: usize,
    ) -> Result<Vec<usize>> {
        let (keys, ties) = (self.ints(sort)?, self.ints(tie)?);
        let mut order: Vec<usize> = (0..self.rows()).collect();
        order.sort_unstable_by_key(|&row| (keys[row], ties[row]));
        if desc {
            order.reverse();
        }
        Ok(order.into_iter().skip(offset).take(len).collect())
    }
}

fn pack(values: &[i64]) -> (i64, u32, Vec<u8>) {
    let base = values.iter().copied().min().unwrap_or(0);
    let range = values.iter().copied().max().unwrap_or(0).wrapping_sub(base) as u64;
    let width = match range {
        0 => 0,
        1..=0xff => 1,
        0x100..=0xffff => 2,
        0x1_0000..=0xffff_ffff => 4,
        _ => 8,
    };
    let mut raw = Vec::with_capacity(values.len() * width);
    for value in values {
        raw.extend_from_slice(&(value.wrapping_sub(base) as u64).to_le_bytes()[..width]);
    }
    (base, width as u32, raw)
}

fn unpack(base: i64, width: u32, raw: &[u8], rows: usize) -> Result<Vec<i64>> {
    if width == 0 {
        return Ok(vec![base; rows]);
    }
    let width = width as usize;
    ensure!(raw.len() == rows * width, "column has the wrong size");
    Ok(raw
        .chunks_exact(width)
        .map(|chunk| {
            let mut value = [0; 8];
            value[..width].copy_from_slice(chunk);
            base.wrapping_add(u64::from_le_bytes(value) as i64)
        })
        .collect())
}
```

- [ ] **Step 6: Run the tests**

Run: `cargo test -p shs-format`
Expected: PASS, 14 tests

- [ ] **Step 7: Commit**

```bash
git add -A && git commit -m "feat(format): version 2, with records shaped like Spark's API"
```

### Task 2: Everything the replay reads from events

**Files:**
- Create: `crates/replay/src/metrics.rs`, `crates/replay/src/accumulables.rs`, `crates/replay/src/reason.rs`, `crates/replay/src/scala_order.rs`
- Modify: `Cargo.toml`, `crates/replay/Cargo.toml`, `crates/replay/src/lib.rs`, `crates/replay/src/events.rs`, `crates/replay/src/log.rs`
- Delete: `crates/replay/src/convert.rs`, `crates/replay/src/columns.rs`, `crates/replay/tests/convert.rs`, `crates/replay/tests/convert_columns.rs` (task 3 writes new ones)
- Test: `crates/replay/tests/reason.rs`, `crates/replay/tests/scala_order.rs`

**Interfaces:**
- Consumes: `columns::{METRIC_COUNT, metric}`, `peaks::{COUNT, position}`, `proto::{AccumulableInfo, PeakMetrics}` from task 1; `log::{files, open, next_chunk}` from plan 1.
- Produces: `events::parse(line: &str) -> Result<Option<Event>>`, `None` for events that are not used; `Event` and its records; `StorageLevel::{is_valid, description}`; `TaskInfo::status`; `Metrics(pub [i64; METRIC_COUNT])` with `add`; `ExecutorMetrics`; `Peaks::{raise, message}`; `Accumulables { user, total }`; `Reason::{counts, error, killed_as, is_resubmitted}`; `Counts { completed, failed, killed, active }`; `scala_order::{Table, hash_long, hash_str}`; `log::modified(files: &[PathBuf]) -> Result<i64>`.

- [ ] **Step 1: Remove the first conversion and bring the crate back**

Run: `git rm -q crates/replay/src/convert.rs crates/replay/src/columns.rs crates/replay/tests/convert.rs crates/replay/tests/convert_columns.rs`
Expected: no output

`Cargo.toml`:

```toml
[workspace]
resolver = "3"
members = ["crates/format", "crates/replay"]

[workspace.package]
version = "0.1.0"
edition = "2024"
license = "Apache-2.0"

[workspace.dependencies]
anyhow = "1"
axum = { version = "0.8", default-features = false, features = ["http1", "tokio"] }
crc32c = "0.6"
form_urlencoded = "1"
percent-encoding = "2"
prost = "0.14"
prost-build = "0.14"
prost-types = "0.14"
protox = "0.9"
rayon = "1"
regex = "1"
serde = { version = "1", features = ["derive"] }
serde_json = { version = "1", features = ["raw_value"] }
tempfile = "3"
tokio = { version = "1", features = ["net", "rt-multi-thread"] }
zstd = "0.13"

[profile.release]
debug = 1
```

`crates/replay/Cargo.toml`:

```toml
[package]
name = "shs-replay"
version.workspace = true
edition.workspace = true
license.workspace = true

[dependencies]
anyhow.workspace = true
prost.workspace = true
rayon.workspace = true
serde.workspace = true
serde_json.workspace = true
shs-format = { path = "../format" }
zstd.workspace = true

[dev-dependencies]
tempfile.workspace = true
```

- [ ] **Step 2: Write the failing tests**

`crates/replay/tests/reason.rs`:

```rust
use shs_replay::reason::{Counts, Reason};

fn reason(json: &str) -> Reason {
    serde_json::from_str(json).unwrap()
}

/// The texts of Spark's `TaskEndReason.toErrorString`.
#[test]
fn every_reason_has_sparks_text() {
    for (json, text) in [
        (r#"{"Reason":"Resubmitted"}"#, "Resubmitted (resubmitted due to lost executor)"),
        (r#"{"Reason":"TaskResultLost"}"#, "TaskResultLost (result lost from block manager)"),
        (
            r#"{"Reason":"TaskKilled","Kill Reason":"another attempt succeeded"}"#,
            "another attempt succeeded",
        ),
        (r#"{"Reason":"TaskKilled"}"#, "unknown reason"),
        (r#"{"Reason":"UnknownReason"}"#, "UnknownReason"),
        (
            r#"{"Reason":"TaskCommitDenied","Job ID":1,"Partition ID":2,"Attempt Number":3}"#,
            "TaskCommitDenied (Driver denied task commit) for job: 1, partition: 2, attemptNumber: 3",
        ),
        (
            r#"{"Reason":"ExecutorLostFailure","Executor ID":"4","Exit Caused By App":false,"Loss Reason":"gone"}"#,
            "ExecutorLostFailure (executor 4 exited unrelated to the running tasks) Reason: gone",
        ),
        (
            r#"{"Reason":"ExecutorLostFailure","Executor ID":"4"}"#,
            "ExecutorLostFailure (executor 4 exited caused by one of the running tasks)",
        ),
        (
            r#"{"Reason":"FetchFailed","Block Manager Address":{"Executor ID":"1","Host":"h","Port":7},"Shuffle ID":2,"Map ID":3,"Map Index":4,"Reduce ID":5,"Message":"m"}"#,
            "FetchFailed(BlockManagerId(1, h, 7, None), shuffleId=2, mapIndex=4, mapId=3, reduceId=5, message=\nm\n)",
        ),
        (
            r#"{"Reason":"FetchFailed","Shuffle ID":2,"Map ID":3,"Reduce ID":5,"Message":"m"}"#,
            "FetchFailed(null, shuffleId=2, mapIndex=Unknown, mapId=3, reduceId=5, message=\nm\n)",
        ),
        (
            r#"{"Reason":"FetchFailed","Shuffle ID":2,"Map ID":3,"Map Index":-2147483648,"Reduce ID":5,"Message":"m"}"#,
            "FetchFailed(null, shuffleId=2, mapIndex=Unknown, mapId=3, reduceId=5, message=\nm\n)",
        ),
        (
            r#"{"Reason":"ExceptionFailure","Class Name":"E","Description":"d","Full Stack Trace":"full"}"#,
            "full",
        ),
        (
            r#"{"Reason":"ExceptionFailure","Class Name":"E","Description":"d","Stack Trace":[{"Declaring Class":"a.B","Method Name":"c","File Name":"B.scala","Line Number":9},{"Declaring Class":"a.D","Method Name":"e","File Name":"D.java","Line Number":-2}]}"#,
            "E: d\n        a.B.c(B.scala:9)\n        a.D.e(Native Method)",
        ),
    ] {
        assert_eq!(reason(json).error().as_deref(), Some(text), "{json}");
    }
    assert_eq!(reason(r#"{"Reason":"Success"}"#).error(), None);
}

#[test]
fn reasons_count_as_completed_failed_or_killed() {
    for (kind, completed, failed, killed, active) in [
        ("Success", 1, 0, 0, 1),
        ("TaskKilled", 0, 0, 1, 1),
        ("TaskCommitDenied", 0, 0, 1, 1),
        ("Resubmitted", 0, 1, 0, 0),
        ("FetchFailed", 0, 1, 0, 1),
    ] {
        let counts = reason(&format!(r#"{{"Reason":"{kind}"}}"#)).counts();
        assert_eq!(counts, Counts { completed, failed, killed, active }, "{kind}");
    }
}
```

`crates/replay/tests/scala_order.rs`:

```rust
use shs_replay::scala_order::{Table, hash_long, hash_str};

#[test]
fn hashes_follow_java_and_scala() {
    assert_eq!(hash_str("driver"), -1_323_526_104); // "driver".hashCode in Java
    assert_eq!(hash_str(""), 0);
    assert_eq!(hash_long(7), 7);
    assert_eq!(hash_long(-1), -1);
    assert_eq!(hash_long(1 << 32), 1);
}

#[test]
fn entries_are_listed_by_bucket() {
    let order = |values: &[i64]| {
        let table = Table::with_len(values.len());
        let mut values = values.to_vec();
        values.sort_by_key(|&value| table.key(hash_long(value)));
        values
    };
    assert_eq!(order(&[17, 3, 16, 2]), [16, 17, 2, 3]); // 16 buckets
    let mut many: Vec<i64> = (0..12).rev().collect();
    many.push(40);
    let sorted: Vec<i64> = (0..9).chain([40]).chain(9..12).collect();
    assert_eq!(order(&many), sorted); // 32 buckets, and 40 goes to the ninth
}
```

- [ ] **Step 3: Run them to make sure they fail**

Run: `cargo test -p shs-replay`
Expected: FAIL to compile, because `convert.rs` is gone and `reason` and `scala_order` don't exist

- [ ] **Step 4: Write the readers**

`Reason` holds Spark's texts for each way a task can end. In `Peaks`, -1 in the first place means that no reading came in yet, as in Spark.

`crates/replay/src/lib.rs`:

```rust
//! Turns Spark event logs into history files.
mod accumulables;
pub mod events;
pub mod log;
pub mod metrics;
pub mod reason;
pub mod scala_order;
```

`crates/replay/src/events.rs`:

```rust
//! The event log fields the replay needs. Missing fields take the default Spark uses.
use crate::accumulables::Accumulables;
use crate::metrics::{ExecutorMetrics, Metrics};
use crate::reason::Reason;
use anyhow::Result;
use serde::{Deserialize, Deserializer};
use std::borrow::Cow;
use std::collections::BTreeMap;

/// Spark reads a `null` like a missing field.
fn or_default<'de, D: Deserializer<'de>, T: Deserialize<'de> + Default>(
    deserializer: D,
) -> Result<T, D::Error> {
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

pub type Text = BTreeMap<String, String>;

#[derive(Debug)]
pub enum Event {
    LogStart(LogStart),
    AppStart(AppStart),
    AppEnd(AppEnd),
    Environment(Box<EnvironmentUpdate>),
    ResourceProfile(ResourceProfile),
    ExecutorAdded(ExecutorAdded),
    ExecutorRemoved(ExecutorRemoved),
    /// The flag says whether the executor or node is excluded or back in use.
    Excluded(Exclusion, bool),
    ExcludedForStage(Exclusion),
    BlockManagerAdded(BlockManagerAdded),
    BlockUpdated(BlockUpdated),
    Unpersist(Unpersist),
    ProcessAdded(ProcessAdded),
    MetricsUpdate(MetricsUpdate),
    StageMetrics(Box<StageMetrics>),
    JobStart(JobStart),
    JobEnd(JobEnd),
    StageSubmitted(StageSubmitted),
    StageCompleted(StageCompleted),
    TaskStart(Box<TaskStart>),
    TaskEnd(Box<TaskEnd>),
}

#[derive(Debug, Deserialize)]
pub struct LogStart {
    #[serde(rename = "Spark Version")]
    pub version: String,
}

#[derive(Debug, Deserialize)]
pub struct AppStart {
    #[serde(rename = "App Name")]
    pub name: String,
    #[serde(rename = "App ID")]
    pub id: Option<String>,
    #[serde(rename = "Timestamp")]
    pub time: i64,
    #[serde(rename = "User")]
    pub user: Option<String>,
    #[serde(rename = "App Attempt ID")]
    pub attempt: Option<String>,
    #[serde(rename = "Driver Logs")]
    pub driver_logs: Option<Text>,
    #[serde(rename = "Driver Attributes")]
    pub driver_attributes: Option<Text>,
}

#[derive(Debug, Deserialize)]
pub struct AppEnd {
    #[serde(rename = "Timestamp")]
    pub time: i64,
    #[serde(rename = "ExitCode")]
    pub exit_code: Option<i32>,
}

#[derive(Debug, Deserialize)]
pub struct EnvironmentUpdate {
    #[serde(rename = "JVM Information", default, deserialize_with = "or_default")]
    pub jvm: Text,
    #[serde(rename = "Spark Properties", default, deserialize_with = "or_default")]
    pub spark: Text,
    #[serde(rename = "Hadoop Properties")]
    pub hadoop: Option<Text>,
    #[serde(rename = "System Properties", default, deserialize_with = "or_default")]
    pub system: Text,
    #[serde(rename = "Metrics Properties")]
    pub metrics: Option<Text>,
    #[serde(rename = "Classpath Entries", default, deserialize_with = "or_default")]
    pub classpath: Text,
}

#[derive(Debug, Deserialize)]
pub struct ResourceProfile {
    #[serde(rename = "Resource Profile Id")]
    pub id: i32,
    #[serde(rename = "Executor Resource Requests", default, deserialize_with = "or_default")]
    pub executor: BTreeMap<String, ExecutorRequest>,
    #[serde(rename = "Task Resource Requests", default, deserialize_with = "or_default")]
    pub task: BTreeMap<String, TaskRequest>,
}

#[derive(Debug, Deserialize)]
pub struct ExecutorRequest {
    #[serde(rename = "Resource Name")]
    pub name: String,
    #[serde(rename = "Amount")]
    pub amount: i64,
    #[serde(rename = "Discovery Script", default, deserialize_with = "or_default")]
    pub discovery_script: String,
    #[serde(rename = "Vendor", default, deserialize_with = "or_default")]
    pub vendor: String,
}

#[derive(Debug, Deserialize)]
pub struct TaskRequest {
    #[serde(rename = "Resource Name")]
    pub name: String,
    #[serde(rename = "Amount")]
    pub amount: f64,
}

#[derive(Debug, Deserialize)]
pub struct ExecutorAdded {
    #[serde(rename = "Timestamp")]
    pub time: i64,
    #[serde(rename = "Executor ID")]
    pub id: String,
    #[serde(rename = "Executor Info")]
    pub info: ExecutorInfo,
}

#[derive(Debug, Deserialize)]
pub struct ExecutorInfo {
    #[serde(rename = "Host")]
    pub host: String,
    #[serde(rename = "Total Cores")]
    pub cores: i32,
    #[serde(rename = "Log Urls", default, deserialize_with = "or_default")]
    pub logs: Text,
    #[serde(rename = "Attributes")]
    pub attributes: Option<Text>,
    #[serde(rename = "Resources")]
    pub resources: Option<BTreeMap<String, Resource>>,
    #[serde(rename = "Resource Profile Id")]
    pub profile: Option<i32>,
}

#[derive(Debug, Deserialize)]
pub struct Resource {
    pub name: String,
    #[serde(default, deserialize_with = "or_default")]
    pub addresses: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct ExecutorRemoved {
    #[serde(rename = "Timestamp")]
    pub time: i64,
    #[serde(rename = "Executor ID")]
    pub id: String,
    #[serde(rename = "Removed Reason")]
    pub reason: Option<String>,
}

/// Spark renamed "blacklisted" to "excluded" in 3.1. Both names have the same fields, and the
/// events for a node have a host in place of an executor.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Exclusion {
    pub executor_id: Option<String>,
    pub host_id: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    pub stage_id: i32,
    #[serde(default, deserialize_with = "or_default")]
    pub stage_attempt_id: i32,
}

#[derive(Debug, Deserialize)]
pub struct BlockManagerId {
    #[serde(rename = "Executor ID")]
    pub executor: String,
    #[serde(rename = "Host")]
    pub host: String,
    #[serde(rename = "Port")]
    pub port: i32,
}

#[derive(Debug, Deserialize)]
pub struct BlockManagerAdded {
    #[serde(rename = "Block Manager ID")]
    pub manager: BlockManagerId,
    #[serde(rename = "Maximum Memory")]
    pub memory: i64,
    #[serde(rename = "Timestamp")]
    pub time: Option<i64>,
    #[serde(rename = "Maximum Onheap Memory")]
    pub on_heap: Option<i64>,
    #[serde(rename = "Maximum Offheap Memory")]
    pub off_heap: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct BlockUpdated {
    #[serde(rename = "Block Updated Info")]
    pub info: BlockInfo,
}

#[derive(Debug, Deserialize)]
pub struct BlockInfo {
    #[serde(rename = "Block Manager ID")]
    pub manager: BlockManagerId,
    #[serde(rename = "Block ID")]
    pub block: String,
    #[serde(rename = "Storage Level")]
    pub level: StorageLevel,
    #[serde(rename = "Memory Size")]
    pub memory: i64,
    #[serde(rename = "Disk Size")]
    pub disk: i64,
}

#[derive(Debug, Default, Clone, Copy, Deserialize)]
pub struct StorageLevel {
    #[serde(rename = "Use Disk")]
    pub disk: bool,
    #[serde(rename = "Use Memory")]
    pub memory: bool,
    #[serde(rename = "Use Off Heap", default, deserialize_with = "or_default")]
    pub off_heap: bool,
    #[serde(rename = "Deserialized")]
    pub deserialized: bool,
    #[serde(rename = "Replication")]
    pub replication: i32,
}

impl StorageLevel {
    pub fn is_valid(&self) -> bool {
        (self.memory || self.disk) && self.replication > 0
    }

    pub fn description(&self) -> String {
        let disk = if self.disk { "Disk " } else { "" };
        let memory = match (self.memory, self.off_heap) {
            (true, true) => "Memory (off heap) ",
            (true, false) => "Memory ",
            _ => "",
        };
        let form = if self.deserialized { "Deserialized" } else { "Serialized" };
        format!("{disk}{memory}{form} {}x Replicated", self.replication)
    }
}

#[derive(Debug, Deserialize)]
pub struct Unpersist {
    #[serde(rename = "RDD ID")]
    pub rdd: i32,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessAdded {
    pub time: i64,
    pub process_id: String,
    pub info: ProcessInfo,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessInfo {
    pub host_port: String,
    pub cores: i32,
    #[serde(default, deserialize_with = "or_default")]
    pub log_url_info: Text,
}

/// The task updates are not read. They are empty in logs, except those of a driver that runs tasks
/// itself, where they could only add zeros to tasks still running at the end of the log.
#[derive(Debug, Deserialize)]
pub struct MetricsUpdate {
    #[serde(rename = "Executor ID")]
    pub executor: String,
    #[serde(rename = "Executor Metrics Updated")]
    pub updates: Option<Vec<StagePeaks>>,
}

#[derive(Debug, Deserialize)]
pub struct StagePeaks {
    #[serde(rename = "Stage ID")]
    pub stage: i32,
    #[serde(rename = "Stage Attempt ID")]
    pub attempt: i32,
    #[serde(rename = "Executor Metrics", default)]
    pub metrics: ExecutorMetrics,
}

#[derive(Debug, Deserialize)]
pub struct StageMetrics {
    #[serde(rename = "Executor ID")]
    pub executor: String,
    #[serde(rename = "Stage ID")]
    pub stage: i32,
    #[serde(rename = "Stage Attempt ID")]
    pub attempt: i32,
    #[serde(rename = "Executor Metrics", default)]
    pub metrics: ExecutorMetrics,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Properties {
    #[serde(rename = "spark.job.description")]
    pub description: Option<String>,
    #[serde(rename = "spark.jobGroup.id")]
    pub group: Option<String>,
    #[serde(rename = "spark.job.tags")]
    pub tags: Option<String>,
    #[serde(rename = "spark.sql.execution.id")]
    pub sql_execution: Option<String>,
    #[serde(rename = "spark.scheduler.pool")]
    pub pool: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct JobStart {
    #[serde(rename = "Job ID")]
    pub id: i32,
    #[serde(rename = "Submission Time")]
    pub time: Option<i64>,
    #[serde(rename = "Stage IDs")]
    pub stage_ids: Vec<i32>,
    #[serde(rename = "Stage Infos")]
    pub stages: Option<Vec<StageInfo>>,
    #[serde(rename = "Properties")]
    pub properties: Option<Properties>,
}

#[derive(Debug, Deserialize)]
pub struct JobEnd {
    #[serde(rename = "Job ID")]
    pub id: i32,
    #[serde(rename = "Completion Time")]
    pub time: Option<i64>,
    #[serde(rename = "Job Result")]
    pub result: JobResult,
}

#[derive(Debug, Deserialize)]
pub struct JobResult {
    #[serde(rename = "Result")]
    pub result: String,
}

#[derive(Debug, Deserialize)]
pub struct StageSubmitted {
    #[serde(rename = "Stage Info")]
    pub info: StageInfo,
    #[serde(rename = "Properties")]
    pub properties: Option<Properties>,
}

#[derive(Debug, Deserialize)]
pub struct StageCompleted {
    #[serde(rename = "Stage Info")]
    pub info: StageInfo,
}

#[derive(Debug, Default, Deserialize)]
pub struct StageInfo {
    #[serde(rename = "Stage ID")]
    pub id: i32,
    #[serde(rename = "Stage Attempt ID", default, deserialize_with = "or_default")]
    pub attempt: i32,
    #[serde(rename = "Stage Name")]
    pub name: String,
    #[serde(rename = "Number of Tasks")]
    pub tasks: i32,
    #[serde(rename = "RDD Info", default, deserialize_with = "or_default")]
    pub rdds: Vec<RddInfo>,
    #[serde(rename = "Details")]
    pub details: Option<String>,
    #[serde(rename = "Submission Time")]
    pub submitted: Option<i64>,
    #[serde(rename = "Completion Time")]
    pub completed: Option<i64>,
    #[serde(rename = "Failure Reason")]
    pub failure: Option<String>,
    #[serde(rename = "Accumulables", default)]
    pub accumulables: Accumulables,
    #[serde(rename = "Shuffle Push Enabled")]
    pub push_enabled: Option<bool>,
    #[serde(rename = "Shuffle Push Mergers Count")]
    pub push_mergers: Option<i32>,
    #[serde(rename = "Resource Profile Id")]
    pub profile: Option<i32>,
}

#[derive(Debug, Deserialize)]
pub struct RddInfo {
    #[serde(rename = "RDD ID")]
    pub id: i32,
    #[serde(rename = "Name")]
    pub name: String,
    #[serde(rename = "Number of Partitions")]
    pub partitions: i32,
    #[serde(rename = "Storage Level")]
    pub level: StorageLevel,
}

#[derive(Debug, Deserialize)]
pub struct TaskStart {
    #[serde(rename = "Stage ID")]
    pub stage: i32,
    #[serde(rename = "Stage Attempt ID", default, deserialize_with = "or_default")]
    pub attempt: i32,
    #[serde(rename = "Task Info")]
    pub info: TaskInfo,
}

#[derive(Debug, Deserialize)]
pub struct TaskEnd {
    #[serde(rename = "Stage ID")]
    pub stage: i32,
    #[serde(rename = "Stage Attempt ID", default, deserialize_with = "or_default")]
    pub attempt: i32,
    #[serde(rename = "Task End Reason")]
    pub reason: Reason,
    #[serde(rename = "Task Info")]
    pub info: TaskInfo,
    #[serde(rename = "Task Executor Metrics", default)]
    pub peaks: ExecutorMetrics,
    #[serde(rename = "Task Metrics", default)]
    pub metrics: Metrics,
}

#[derive(Debug, Deserialize)]
pub struct TaskInfo {
    #[serde(rename = "Task ID")]
    pub id: i64,
    #[serde(rename = "Index")]
    pub index: u32,
    #[serde(rename = "Attempt", default = "unknown_attempt")]
    pub attempt: i64,
    #[serde(rename = "Partition ID", default = "unknown_partition")]
    pub partition: i64,
    #[serde(rename = "Launch Time")]
    pub launch: i64,
    #[serde(rename = "Finish Time")]
    pub finish: i64,
    #[serde(rename = "Getting Result Time")]
    pub getting_result: i64,
    #[serde(rename = "Executor ID")]
    pub executor: String,
    #[serde(rename = "Host")]
    pub host: String,
    #[serde(rename = "Locality")]
    pub locality: String,
    #[serde(rename = "Speculative", default, deserialize_with = "or_default")]
    pub speculative: bool,
    #[serde(rename = "Failed")]
    pub failed: bool,
    #[serde(rename = "Killed", default, deserialize_with = "or_default")]
    pub killed: bool,
    #[serde(rename = "Accumulables", default)]
    pub accumulables: Accumulables,
}

fn unknown_attempt() -> i64 {
    1
}

fn unknown_partition() -> i64 {
    -1
}

impl TaskInfo {
    pub fn status(&self) -> &'static str {
        match (self.finish != 0, self.failed, self.killed) {
            (false, _, _) if self.getting_result != 0 => "GET RESULT",
            (false, _, _) => "RUNNING",
            (_, true, _) => "FAILED",
            (_, _, true) => "KILLED",
            _ => "SUCCESS",
        }
    }
}

#[derive(Deserialize)]
struct Name {
    #[serde(rename = "Event")]
    event: String,
}

/// Returns `None` for events the replay ignores. Spark puts the name first, so it is read cheaply.
pub fn parse(line: &str) -> Result<Option<Event>> {
    const PREFIX: &str = "{\"Event\":\"";
    let name = match line.strip_prefix(PREFIX) {
        Some(rest) => Cow::Borrowed(rest.split('"').next().unwrap_or_default()),
        None => Cow::Owned(serde_json::from_str::<Name>(line)?.event),
    };
    // Newer events have the full class name.
    let name = name.strip_prefix("org.apache.spark.scheduler.").unwrap_or(&name);
    let Some(name) = name.strip_prefix("SparkListener") else { return Ok(None) };
    Ok(Some(match name {
        "TaskStart" => Event::TaskStart(serde_json::from_str(line)?),
        "TaskEnd" => Event::TaskEnd(serde_json::from_str(line)?),
        "LogStart" => Event::LogStart(serde_json::from_str(line)?),
        "ApplicationStart" => Event::AppStart(serde_json::from_str(line)?),
        "ApplicationEnd" => Event::AppEnd(serde_json::from_str(line)?),
        "EnvironmentUpdate" => Event::Environment(serde_json::from_str(line)?),
        "ResourceProfileAdded" => Event::ResourceProfile(serde_json::from_str(line)?),
        "ExecutorAdded" => Event::ExecutorAdded(serde_json::from_str(line)?),
        "ExecutorRemoved" => Event::ExecutorRemoved(serde_json::from_str(line)?),
        "ExecutorBlacklisted" | "ExecutorExcluded" | "NodeBlacklisted" | "NodeExcluded" => {
            Event::Excluded(serde_json::from_str(line)?, true)
        }
        "ExecutorUnblacklisted" | "ExecutorUnexcluded" | "NodeUnblacklisted" | "NodeUnexcluded" => {
            Event::Excluded(serde_json::from_str(line)?, false)
        }
        "ExecutorBlacklistedForStage"
        | "ExecutorExcludedForStage"
        | "NodeBlacklistedForStage"
        | "NodeExcludedForStage" => Event::ExcludedForStage(serde_json::from_str(line)?),
        "BlockManagerAdded" => Event::BlockManagerAdded(serde_json::from_str(line)?),
        "BlockUpdated" => Event::BlockUpdated(serde_json::from_str(line)?),
        "UnpersistRDD" => Event::Unpersist(serde_json::from_str(line)?),
        "MiscellaneousProcessAdded" => Event::ProcessAdded(serde_json::from_str(line)?),
        "ExecutorMetricsUpdate" => Event::MetricsUpdate(serde_json::from_str(line)?),
        "StageExecutorMetrics" => Event::StageMetrics(serde_json::from_str(line)?),
        "JobStart" => Event::JobStart(serde_json::from_str(line)?),
        "JobEnd" => Event::JobEnd(serde_json::from_str(line)?),
        "StageSubmitted" => Event::StageSubmitted(serde_json::from_str(line)?),
        "StageCompleted" => Event::StageCompleted(serde_json::from_str(line)?),
        _ => return Ok(None),
    }))
}
```

`crates/replay/src/metrics.rs`:

```rust
//! Task metrics and peak executor metrics, as arrays so they can be added and compared in a loop.
use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use shs_format::columns::{METRIC_COUNT, metric as m};
use shs_format::peaks;
use shs_format::proto::PeakMetrics;
use std::borrow::Cow;

/// One value per position in `shs_format::columns::metric`. Spark uses zeros for missing metrics.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Metrics(pub [i64; METRIC_COUNT]);

impl Default for Metrics {
    fn default() -> Self {
        Self([0; METRIC_COUNT])
    }
}

impl Metrics {
    pub fn add(&mut self, other: &Metrics) {
        self.0.iter_mut().zip(other.0).for_each(|(total, value)| *total += value);
    }
}

impl<'de> Deserialize<'de> for Metrics {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Option::<TaskMetrics>::deserialize(deserializer)?.unwrap_or_default().into())
    }
}

macro_rules! metrics {
    ($name:ident { $($field:ident = $key:literal),* $(,)? } $($part:ident: $kind:ident = $part_key:literal),*) => {
        #[derive(Debug, Default, Deserialize)]
        #[serde(default)]
        struct $name {
            $(#[serde(rename = $key)] $field: i64,)*
            $(#[serde(rename = $part_key)] $part: Option<$kind>,)*
        }
    };
}

metrics!(TaskMetrics {
    deserialize_time = "Executor Deserialize Time",
    deserialize_cpu_time = "Executor Deserialize CPU Time",
    run_time = "Executor Run Time",
    cpu_time = "Executor CPU Time",
    peak_memory = "Peak Execution Memory",
    result_size = "Result Size",
    gc_time = "JVM GC Time",
    serialization_time = "Result Serialization Time",
    memory_spilled = "Memory Bytes Spilled",
    disk_spilled = "Disk Bytes Spilled",
}
    read: ShuffleRead = "Shuffle Read Metrics",
    write: ShuffleWrite = "Shuffle Write Metrics",
    input: Input = "Input Metrics",
    output: Output = "Output Metrics"
);
metrics!(ShuffleRead {
    remote_blocks = "Remote Blocks Fetched",
    local_blocks = "Local Blocks Fetched",
    fetch_wait = "Fetch Wait Time",
    remote_bytes = "Remote Bytes Read",
    remote_to_disk = "Remote Bytes Read To Disk",
    local_bytes = "Local Bytes Read",
    records = "Total Records Read",
    remote_requests = "Remote Requests Duration",
} push: PushRead = "Push Based Shuffle");
metrics!(PushRead {
    corrupt_chunks = "Corrupt Merged Block Chunks",
    fallbacks = "Merged Fetch Fallback Count",
    remote_blocks = "Merged Remote Blocks Fetched",
    local_blocks = "Merged Local Blocks Fetched",
    remote_chunks = "Merged Remote Chunks Fetched",
    local_chunks = "Merged Local Chunks Fetched",
    remote_bytes = "Merged Remote Bytes Read",
    local_bytes = "Merged Local Bytes Read",
    remote_requests = "Merged Remote Requests Duration",
});
metrics!(ShuffleWrite {
    bytes = "Shuffle Bytes Written",
    time = "Shuffle Write Time",
    records = "Shuffle Records Written",
});
metrics!(Input { bytes = "Bytes Read", records = "Records Read" });
metrics!(Output { bytes = "Bytes Written", records = "Records Written" });

impl From<TaskMetrics> for Metrics {
    fn from(task: TaskMetrics) -> Self {
        let read = task.read.unwrap_or_default();
        let push = read.push.unwrap_or_default();
        let write = task.write.unwrap_or_default();
        let input = task.input.unwrap_or_default();
        let output = task.output.unwrap_or_default();
        let mut all = [0; METRIC_COUNT];
        all[m::DESERIALIZE_TIME] = task.deserialize_time;
        all[m::DESERIALIZE_CPU_TIME] = task.deserialize_cpu_time;
        all[m::RUN_TIME] = task.run_time;
        all[m::CPU_TIME] = task.cpu_time;
        all[m::PEAK_MEMORY] = task.peak_memory;
        all[m::RESULT_SIZE] = task.result_size;
        all[m::GC_TIME] = task.gc_time;
        all[m::SERIALIZATION_TIME] = task.serialization_time;
        all[m::MEMORY_SPILLED] = task.memory_spilled;
        all[m::DISK_SPILLED] = task.disk_spilled;
        all[m::INPUT_BYTES] = input.bytes;
        all[m::INPUT_RECORDS] = input.records;
        all[m::OUTPUT_BYTES] = output.bytes;
        all[m::OUTPUT_RECORDS] = output.records;
        all[m::REMOTE_BLOCKS] = read.remote_blocks;
        all[m::LOCAL_BLOCKS] = read.local_blocks;
        all[m::FETCH_WAIT] = read.fetch_wait;
        all[m::REMOTE_BYTES] = read.remote_bytes;
        all[m::REMOTE_BYTES_TO_DISK] = read.remote_to_disk;
        all[m::LOCAL_BYTES] = read.local_bytes;
        all[m::READ_RECORDS] = read.records;
        all[m::REMOTE_REQUESTS] = read.remote_requests;
        all[m::WRITE_BYTES] = write.bytes;
        all[m::WRITE_TIME] = write.time;
        all[m::WRITE_RECORDS] = write.records;
        all[m::CORRUPT_CHUNKS] = push.corrupt_chunks;
        all[m::FETCH_FALLBACKS] = push.fallbacks;
        all[m::MERGED_REMOTE_BLOCKS] = push.remote_blocks;
        all[m::MERGED_LOCAL_BLOCKS] = push.local_blocks;
        all[m::MERGED_REMOTE_CHUNKS] = push.remote_chunks;
        all[m::MERGED_LOCAL_CHUNKS] = push.local_chunks;
        all[m::MERGED_REMOTE_BYTES] = push.remote_bytes;
        all[m::MERGED_LOCAL_BYTES] = push.local_bytes;
        all[m::MERGED_REMOTE_REQUESTS] = push.remote_requests;
        Self(all)
    }
}

/// One reading of an executor's metrics. A name the log does not have counts as 0.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExecutorMetrics(pub [i64; peaks::COUNT]);

impl Default for ExecutorMetrics {
    fn default() -> Self {
        Self([0; peaks::COUNT])
    }
}

impl<'de> Deserialize<'de> for ExecutorMetrics {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Values;
        impl<'de> Visitor<'de> for Values {
            type Value = ExecutorMetrics;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("executor metrics")
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(ExecutorMetrics::default())
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut metrics = ExecutorMetrics::default();
                while let Some(name) = map.next_key::<Cow<str>>()? {
                    match peaks::position(&name) {
                        Some(position) => metrics.0[position] = map.next_value()?,
                        None => drop(map.next_value::<IgnoredAny>()?),
                    }
                }
                Ok(metrics)
            }
        }
        deserializer.deserialize_any(Values)
    }
}

/// The highest value seen of each metric.
#[derive(Debug, Clone, Copy)]
pub struct Peaks([i64; peaks::COUNT]);

impl Default for Peaks {
    /// As in Spark, -1 in the first place means that no reading came in yet.
    fn default() -> Self {
        let mut values = [0; peaks::COUNT];
        values[0] = -1;
        Self(values)
    }
}

impl Peaks {
    /// Returns whether any metric went up.
    pub fn raise(&mut self, reading: &ExecutorMetrics) -> bool {
        let mut raised = false;
        for (peak, &value) in self.0.iter_mut().zip(&reading.0) {
            if value > *peak {
                (*peak, raised) = (value, true);
            }
        }
        raised
    }

    pub fn message(&self) -> Option<PeakMetrics> {
        (self.0[0] > -1).then(|| PeakMetrics { values: self.0.to_vec() })
    }
}
```

`crates/replay/src/accumulables.rs`:

```rust
//! Accumulators in a task or stage. Only the ones the user made are kept, as in Spark's UI.
use serde::de::{SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use shs_format::proto::AccumulableInfo;
use std::borrow::Cow;

#[derive(Debug, Default)]
pub struct Accumulables {
    pub user: Vec<AccumulableInfo>,
    /// How many the log has, with Spark's own.
    pub total: usize,
}

/// Borrows from the log where it can. An `Option<Cow<str>>` would always copy.
#[derive(Deserialize)]
struct Text<'a>(#[serde(borrow)] Cow<'a, str>);

#[derive(Deserialize)]
struct Raw<'a> {
    #[serde(rename = "ID")]
    id: i64,
    #[serde(rename = "Name", borrow)]
    name: Option<Text<'a>>,
    #[serde(rename = "Update", borrow)]
    update: Option<&'a RawValue>,
    #[serde(rename = "Value", borrow)]
    value: Option<&'a RawValue>,
    #[serde(rename = "Internal")]
    internal: Option<bool>,
    #[serde(rename = "Metadata", borrow)]
    metadata: Option<Text<'a>>,
}

impl<'de> Deserialize<'de> for Accumulables {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct List;
        impl<'de> Visitor<'de> for List {
            type Value = Accumulables;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a list of accumulables")
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(Accumulables::default())
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut list = Accumulables::default();
                while let Some(raw) = seq.next_element::<Raw>()? {
                    list.total += 1;
                    if raw.internal != Some(true) && raw.metadata.is_none_or(|m| m.0 != "sql") {
                        list.user.push(AccumulableInfo {
                            id: raw.id,
                            name: raw.name.map(|name| name.0.into_owned()),
                            update: raw.update.map(text),
                            value: raw.value.map(text),
                        });
                    }
                }
                Ok(list)
            }
        }
        deserializer.deserialize_any(List)
    }
}

/// The value as Jackson's `asText` gives it. Spark writes user values as strings.
fn text(value: &RawValue) -> String {
    match value.get().as_bytes().first() {
        Some(b'"') => serde_json::from_str(value.get()).unwrap_or_default(),
        Some(b'[' | b'{') => String::new(),
        _ => value.get().to_owned(),
    }
}
```

`crates/replay/src/reason.rs`:

```rust
//! Why a task ended, and the text Spark shows for it.
use crate::events::BlockManagerId;
use serde::Deserialize;

/// Each kind of reason uses some of these fields.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Reason {
    #[serde(rename = "Reason")]
    pub kind: String,
    #[serde(rename = "Kill Reason")]
    kill_reason: Option<String>,
    #[serde(rename = "Class Name")]
    class: Option<String>,
    #[serde(rename = "Description")]
    description: Option<String>,
    #[serde(rename = "Stack Trace")]
    stack_trace: Option<Vec<Frame>>,
    #[serde(rename = "Full Stack Trace")]
    full_stack_trace: Option<String>,
    #[serde(rename = "Block Manager Address")]
    address: Option<BlockManagerId>,
    #[serde(rename = "Shuffle ID")]
    shuffle: i64,
    #[serde(rename = "Map ID")]
    map: i64,
    #[serde(rename = "Map Index")]
    map_index: Option<i64>,
    #[serde(rename = "Reduce ID")]
    reduce: i64,
    #[serde(rename = "Message")]
    message: Option<String>,
    #[serde(rename = "Job ID")]
    job: Option<i64>,
    #[serde(rename = "Partition ID")]
    partition: Option<i64>,
    #[serde(rename = "Attempt Number")]
    attempt: Option<i64>,
    #[serde(rename = "Executor ID")]
    executor: Option<String>,
    #[serde(rename = "Exit Caused By App")]
    caused_by_app: Option<bool>,
    #[serde(rename = "Loss Reason")]
    loss_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Frame {
    #[serde(rename = "Declaring Class")]
    class: String,
    #[serde(rename = "Method Name")]
    method: String,
    #[serde(rename = "File Name")]
    file: Option<String>,
    #[serde(rename = "Line Number")]
    line: i64,
}

/// How much one task end changes each counter.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Counts {
    pub completed: i32,
    pub failed: i32,
    pub killed: i32,
    pub active: i32,
}

impl Reason {
    pub fn is_resubmitted(&self) -> bool {
        self.kind == "Resubmitted"
    }

    pub fn counts(&self) -> Counts {
        let (completed, failed, killed, active) = match self.kind.as_str() {
            "Success" => (1, 0, 0, 1),
            "TaskKilled" | "TaskCommitDenied" => (0, 0, 1, 1),
            "Resubmitted" => (0, 1, 0, 0), // the task had already ended once
            _ => (0, 1, 0, 1),
        };
        Counts { completed, failed, killed, active }
    }

    /// The task's error message.
    pub fn error(&self) -> Option<String> {
        match self.kind.as_str() {
            "Success" => None,
            "TaskKilled" => Some(self.kill_reason().to_owned()),
            _ => Some(self.text()),
        }
    }

    /// What a killed task counts under in the stage's and job's summary.
    pub fn killed_as(&self) -> Option<String> {
        match self.kind.as_str() {
            "TaskKilled" => Some(self.kill_reason().to_owned()),
            "TaskCommitDenied" => Some(self.text()),
            _ => None,
        }
    }

    fn kill_reason(&self) -> &str {
        self.kill_reason.as_deref().unwrap_or("unknown reason")
    }

    /// Spark's `toErrorString`.
    fn text(&self) -> String {
        match self.kind.as_str() {
            "Resubmitted" => "Resubmitted (resubmitted due to lost executor)".into(),
            "FetchFailed" => self.fetch_failed(),
            "ExceptionFailure" => match &self.full_stack_trace {
                Some(trace) => trace.clone(),
                None => self.exception(),
            },
            "TaskResultLost" => "TaskResultLost (result lost from block manager)".into(),
            "TaskCommitDenied" => format!(
                "TaskCommitDenied (Driver denied task commit) for job: {}, partition: {}, attemptNumber: {}",
                self.job.unwrap_or(-1),
                self.partition.unwrap_or(-1),
                self.attempt.unwrap_or(-1)
            ),
            "ExecutorLostFailure" => {
                let cause = match self.caused_by_app.unwrap_or(true) {
                    true => "caused by one of the running tasks",
                    false => "unrelated to the running tasks",
                };
                let executor = self.executor.as_deref().unwrap_or("Unknown");
                let reason = self.loss_reason.as_ref().map(|r| format!(" Reason: {r}"));
                format!(
                    "ExecutorLostFailure (executor {executor} exited {cause}){}",
                    reason.unwrap_or_default()
                )
            }
            "ExecutorShutdownFailure" => format!(
                "ExecutorShutdownFailure (executor {} was shutting down)",
                self.executor.as_deref().unwrap_or_default()
            ),
            other => other.to_owned(), // UnknownReason
        }
    }

    fn fetch_failed(&self) -> String {
        let address = match &self.address {
            Some(id) => format!("BlockManagerId({}, {}, {}, None)", id.executor, id.host, id.port),
            None => "null".into(),
        };
        let index = self.map_index.filter(|&index| index != i64::from(i32::MIN));
        let index = index.map_or("Unknown".into(), |index| index.to_string());
        format!(
            "FetchFailed({address}, shuffleId={}, mapIndex={index}, mapId={}, reduceId={}, message=\n{}\n)",
            self.shuffle,
            self.map,
            self.reduce,
            self.message.as_deref().unwrap_or("Unknown reason")
        )
    }

    /// For logs older than Spark 1.4, which have no full stack trace.
    fn exception(&self) -> String {
        let frames: Vec<_> =
            self.stack_trace.iter().flatten().map(|frame| format!("        {frame}")).collect();
        format!(
            "{}: {}\n{}",
            self.class.as_deref().unwrap_or_default(),
            self.description.as_deref().unwrap_or_default(),
            frames.join("\n")
        )
    }
}

/// As Java prints a `StackTraceElement`.
impl std::fmt::Display for Frame {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}.{}", self.class, self.method)?;
        match (&self.file, self.line) {
            (_, -2) => write!(f, "(Native Method)"),
            (Some(file), line) if line >= 0 => write!(f, "({file}:{line})"),
            (Some(file), _) => write!(f, "({file})"),
            (None, _) => write!(f, "(Unknown Source)"),
        }
    }
}
```

`crates/replay/src/scala_order.rs`:

```rust
//! The order in which Scala's `mutable.HashMap` lists its entries. Spark's API returns some lists
//! in this order, so ours must too. Follows Scala 2.13, where a map never shrinks.

/// Tracks how large the table of one map has grown.
#[derive(Debug, Clone, Copy)]
pub struct Table {
    buckets: usize,
}

impl Default for Table {
    fn default() -> Self {
        Self { buckets: 16 }
    }
}

impl Table {
    /// Call before adding a new key to a map that has `len` entries. Scala can also grow a map when
    /// `update` changes a key it already has, which this does not cover.
    pub fn grow(&mut self, len: usize) {
        if len + 1 >= self.buckets * 3 / 4 {
            self.buckets *= 2;
        }
    }

    /// The table after adding `len` keys to an empty map.
    pub fn with_len(len: usize) -> Self {
        let mut table = Self::default();
        (0..len).for_each(|len| table.grow(len));
        table
    }

    /// Entries sorted by this key are in the map's order, if equal keys keep the order of adding.
    pub fn key(&self, hash: i32) -> (usize, i32) {
        let hash = hash ^ (hash as u32 >> 16) as i32;
        (hash as u32 as usize & (self.buckets - 1), hash)
    }
}

pub fn hash_long(value: i64) -> i32 {
    match i32::try_from(value) {
        Ok(value) => value,
        Err(_) => (value ^ (value as u64 >> 32) as i64) as i32,
    }
}

/// Java's `String.hashCode`.
pub fn hash_str(value: &str) -> i32 {
    value.encode_utf16().fold(0, |hash, unit| hash.wrapping_mul(31).wrapping_add(unit as i32))
}
```

`crates/replay/src/log.rs`:

```rust
//! Opens single-file and rolling event logs as one stream of lines.
use anyhow::{Context, Result, bail, ensure};
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

/// The log's files in write order. A rolling log is a folder of `events_<n>_<app>` files.
pub fn files(path: &Path) -> Result<Vec<PathBuf>> {
    if path.is_file() {
        return Ok(vec![path.to_owned()]);
    }
    let mut parts = Vec::new();
    for entry in std::fs::read_dir(path).with_context(|| format!("open {}", path.display()))? {
        let path = entry?.path();
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        if let Some(rest) = name.strip_prefix("events_") {
            let number = rest.split('_').next().unwrap_or_default();
            let number: u64 =
                number.parse().with_context(|| format!("bad log file name {name}"))?;
            ensure!(!name.ends_with(".compact"), "compacted logs are not supported yet: {name}");
            parts.push((number, path));
        }
    }
    ensure!(!parts.is_empty(), "{} has no event files", path.display());
    parts.sort();
    for pair in parts.windows(2) {
        let (last, next) = (pair[0].0, pair[1].0);
        ensure!(next == last + 1, "{}: events_{next} follows events_{last}", path.display());
    }
    Ok(parts.into_iter().map(|(_, path)| path).collect())
}

/// When the log last changed, in milliseconds since 1970.
pub fn modified(files: &[PathBuf]) -> Result<i64> {
    let last = files.last().context("the log has no files")?;
    let time = std::fs::metadata(last)?.modified()?;
    Ok(time.duration_since(UNIX_EPOCH)?.as_millis() as i64)
}

pub fn open(path: &Path) -> Result<Box<dyn Read + Send>> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    match name.trim_end_matches(".inprogress").rsplit_once('.').map(|(_, codec)| codec) {
        None => Ok(Box::new(BufReader::new(file))),
        Some("zstd") => Ok(Box::new(zstd::Decoder::new(file)?)),
        Some(codec) => bail!("unsupported event log codec {codec}"),
    }
}

/// Fills `chunk` with whole lines, about `target` bytes. Returns false at the end of the input.
/// `carry` keeps the start of a line that did not fit.
pub fn next_chunk(
    input: &mut dyn Read,
    carry: &mut Vec<u8>,
    chunk: &mut Vec<u8>,
    target: usize,
) -> Result<bool> {
    chunk.clear();
    chunk.append(carry);
    loop {
        let start = chunk.len();
        let read = input.take(target as u64).read_to_end(chunk)?;
        if read == 0 {
            return Ok(!chunk.is_empty());
        }
        if let Some(end) = chunk[start..].iter().rposition(|&byte| byte == b'\n') {
            let end = start + end;
            carry.extend_from_slice(&chunk[end + 1..]);
            chunk.truncate(end + 1);
            return Ok(true);
        }
    }
}
```

- [ ] **Step 5: Run the tests**

Run: `cargo test -p shs-replay`
Expected: PASS, 8 tests

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "feat(replay): read every event that Spark's core listener uses"
```

### Task 3: Replay rules and conversion

**Files:**
- Create: `crates/replay/src/state/mod.rs`, `crates/replay/src/state/executors.rs`, `crates/replay/src/state/stages.rs`, `crates/replay/src/state/storage.rs`, `crates/replay/src/state/tasks.rs`, `crates/replay/src/columns.rs`, `crates/replay/src/convert.rs`
- Modify: `crates/replay/src/lib.rs`
- Test: `crates/replay/tests/common/mod.rs`, `crates/replay/tests/convert.rs`, `crates/replay/tests/convert_columns.rs`, `crates/replay/tests/rules.rs`

**Interfaces:**
- Consumes: everything tasks 1 and 2 produce.
- Produces: `convert::convert(log_path: &Path, out_dir: &Path) -> Result<Stats>` with `Stats { bytes: u64, events: u64, tasks: u64 }`. The file it writes has one block each of `App`, `Jobs`, `Stages`, `Executors`, `Rdds`, `ResourceProfiles` and, if the log has one, `Environment`, all under keys 0 and 0, and one `Tasks` and one `StageDetail` block per stage attempt, under stage ID and attempt.

These files follow Spark's [`AppStatusListener.scala`](https://github.com/apache/spark/blob/972cdf7a/core/src/main/scala/org/apache/spark/status/AppStatusListener.scala) and [`LiveEntity.scala`](https://github.com/apache/spark/blob/972cdf7a/core/src/main/scala/org/apache/spark/status/LiveEntity.scala). Read a rule there when a test and the code disagree.

- [ ] **Step 1: Write the failing tests**

`crates/replay/tests/common/mod.rs`:

```rust
//! Small event logs for the tests, and the history files they turn into.
#![allow(dead_code)] // each test file uses a part of this
use shs_format::container::{BlockKind, Reader};
use shs_format::tasks::{Column, TaskBlock};
use shs_replay::convert::convert;

/// The converted log. Its folder goes away with it.
pub struct History {
    _dir: tempfile::TempDir,
    pub reader: Reader,
}

pub fn history(lines: &[String]) -> History {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    std::fs::write(&log, lines.join("\n")).unwrap();
    convert(&log, &dir.path().join("out")).unwrap();
    let reader = Reader::open(&dir.path().join("out")).unwrap();
    History::new(dir, reader)
}

impl History {
    pub fn new(dir: tempfile::TempDir, reader: Reader) -> Self {
        Self { _dir: dir, reader }
    }

    pub fn message<T: prost::Message + Default>(&self, kind: BlockKind) -> T {
        self.reader.message(kind, 0, 0).unwrap().unwrap()
    }

    pub fn tasks(&self, stage: u64, attempt: u64) -> TaskBlock {
        let bytes = self.reader.read(BlockKind::Tasks, stage, attempt).unwrap().unwrap();
        TaskBlock::parse(bytes).unwrap()
    }
}

pub fn text(block: &TaskBlock, column: u32) -> Vec<String> {
    let Column::Str { dict, codes } = block.column(column).unwrap() else { panic!("not text") };
    codes.iter().map(|&code| dict[code as usize].clone()).collect()
}

pub fn app_start() -> String {
    r#"{"Event":"SparkListenerApplicationStart","App Name":"demo","App ID":"app-1","Timestamp":1,"User":"u"}"#.into()
}

pub fn app_end() -> String {
    r#"{"Event":"SparkListenerApplicationEnd","Timestamp":40}"#.into()
}

pub fn job_start(id: u32, stages: &[u32]) -> String {
    let infos: Vec<_> = stages.iter().map(|&stage| stage_info(stage, "")).collect();
    format!(
        r#"{{"Event":"SparkListenerJobStart","Job ID":{id},"Submission Time":4,"Stage Infos":[{}],"Stage IDs":{stages:?}}}"#,
        infos.join(",")
    )
}

pub fn job_end(id: u32) -> String {
    format!(
        r#"{{"Event":"SparkListenerJobEnd","Job ID":{id},"Completion Time":31,"Job Result":{{"Result":"JobSucceeded"}}}}"#
    )
}

fn stage_info(id: u32, more: &str) -> String {
    format!(
        r#"{{"Stage ID":{id},"Stage Attempt ID":0,"Stage Name":"count","Number of Tasks":3{more}}}"#
    )
}

/// `more` is added to the stage's fields.
pub fn stage_start(id: u32, more: &str) -> String {
    let info = stage_info(id, &format!(r#","Submission Time":5{more}"#));
    format!(r#"{{"Event":"SparkListenerStageSubmitted","Stage Info":{info}}}"#)
}

pub fn stage_end(id: u32) -> String {
    let info = stage_info(id, r#","Submission Time":5,"Completion Time":30"#);
    format!(r#"{{"Event":"SparkListenerStageCompleted","Stage Info":{info}}}"#)
}

fn task_info(id: u32, more: &str) -> String {
    format!(
        r#"{{"Task ID":{id},"Index":{id},"Attempt":0,"Launch Time":10,"Executor ID":"1","Host":"h","Locality":"ANY","Speculative":false,"Getting Result Time":0{more},"Accumulables":[]}}"#
    )
}

pub fn task_start(stage: u32, id: u32) -> String {
    let info = task_info(id, r#","Finish Time":0,"Failed":false,"Killed":false"#);
    format!(
        r#"{{"Event":"SparkListenerTaskStart","Stage ID":{stage},"Stage Attempt ID":0,"Task Info":{info}}}"#
    )
}

/// `reason` is JSON, such as `{"Reason":"Success"}`.
pub fn task_end_with(stage: u32, id: u32, reason: &str) -> String {
    let (failed, killed) = match reason {
        r if r.contains("Success") => (false, false),
        r if r.contains("TaskKilled") => (false, true),
        _ => (true, false),
    };
    let info = task_info(id, &format!(r#","Finish Time":20,"Failed":{failed},"Killed":{killed}"#));
    format!(
        r#"{{"Event":"SparkListenerTaskEnd","Stage ID":{stage},"Stage Attempt ID":0,"Task Type":"ResultTask","Task End Reason":{reason},"Task Info":{info},"Task Metrics":{{"JVM GC Time":{},"Shuffle Read Metrics":{{"Total Records Read":3}}}}}}"#,
        id + 7
    )
}

pub fn task_end(stage: u32, id: u32) -> String {
    task_end_with(stage, id, r#"{"Reason":"Success"}"#)
}

pub fn executor_added(id: &str) -> String {
    format!(
        r#"{{"Event":"SparkListenerExecutorAdded","Timestamp":2,"Executor ID":"{id}","Executor Info":{{"Host":"h","Total Cores":4,"Log Urls":{{}}}}}}"#
    )
}

pub fn block_manager_added(executor: &str, off_heap: u32) -> String {
    format!(
        r#"{{"Event":"SparkListenerBlockManagerAdded","Block Manager ID":{{"Executor ID":"{executor}","Host":"h","Port":7}},"Maximum Memory":1000,"Timestamp":3,"Maximum Onheap Memory":1000,"Maximum Offheap Memory":{off_heap}}}"#
    )
}

/// `copies` is 0 when the block is removed. Spark then keeps the memory flag.
pub fn block_updated(executor: &str, block: &str, copies: u32, memory: u32) -> String {
    format!(
        r#"{{"Event":"SparkListenerBlockUpdated","Block Updated Info":{{"Block Manager ID":{{"Executor ID":"{executor}","Host":"h","Port":7}},"Block ID":"{block}","Storage Level":{{"Use Disk":false,"Use Memory":true,"Deserialized":true,"Replication":{copies}}},"Memory Size":{memory},"Disk Size":0}}}}"#
    )
}

/// A stage that caches RDD 0.
pub fn caching_stage(id: u32) -> String {
    let rdd = r#","RDD Info":[{"RDD ID":0,"Name":"numbers","Number of Partitions":3,"Storage Level":{"Use Disk":false,"Use Memory":true,"Deserialized":true,"Replication":1}}]"#;
    stage_start(id, rdd)
}
```

`crates/replay/tests/convert.rs`:

```rust
mod common;
use common::*;
use shs_format::columns::{ERROR, METRICS, STATUS, TASK_ID, metric};
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::{App, Jobs, Stages};
use shs_replay::convert::convert;
use std::fs;

const GC_TIME: u32 = METRICS + metric::GC_TIME as u32;

fn lines() -> Vec<String> {
    vec![
        r#"{"Event":"SparkListenerLogStart","Spark Version":"4.3.0"}"#.into(),
        app_start(),
        job_start(0, &[0]),
        stage_start(0, ""),
        task_start(0, 0),
        task_start(0, 1),
        task_start(0, 2),
        task_end(0, 2),
        task_end_with(0, 0, r#"{"Reason":"TaskResultLost"}"#),
        stage_end(0),
        r#"{"Event":"org.example.SomethingNew","x":1}"#.into(),
        task_end(0, 1), // ends after its stage
        job_end(0),
        app_end(),
    ]
}

fn check(history: &History) {
    let app: App = history.message(BlockKind::App);
    assert_eq!((app.id.as_str(), app.end_time, app.completed), ("app-1", 40, true));
    let jobs: Jobs = history.message(BlockKind::Jobs);
    let job = &jobs.jobs[0];
    assert_eq!((job.status.as_str(), job.stage_ids.as_slice()), ("SUCCEEDED", &[0][..]));
    assert_eq!((job.num_completed_tasks, job.num_failed_tasks), (2, 1));
    let stages: Stages = history.message(BlockKind::Stages);
    let stage = &stages.stages[0];
    assert_eq!((stage.num_complete_tasks, stage.num_failed_tasks), (2, 1));
    assert_eq!((stage.submission_time, stage.completion_time), (Some(5), Some(30)));

    let block = history.tasks(0, 0);
    assert_eq!(block.ints(TASK_ID).unwrap(), [0, 1, 2]);
    assert_eq!(block.ints(GC_TIME).unwrap(), [7, 8, 9]);
    assert_eq!(block.ints(METRICS + metric::READ_RECORDS as u32).unwrap(), [3; 3]);
    assert_eq!(text(&block, STATUS), ["FAILED", "SUCCESS", "SUCCESS"]);
    assert_eq!(text(&block, ERROR)[0], "TaskResultLost (result lost from block manager)");
}

#[test]
fn converts_a_single_plain_file() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    fs::write(&log, lines().join("\n")).unwrap(); // no newline at the end
    let stats = convert(&log, &dir.path().join("out")).unwrap();
    assert_eq!((stats.events, stats.tasks), (13, 3));
    check(&history(&lines()));
}

#[test]
fn converts_a_rolling_zstd_log_in_number_order() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("eventlog_v2_app-1");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("appstatus_app-1"), "").unwrap();
    let lines = lines();
    for (number, part) in [(9, &lines[..5]), (10, &lines[5..])] {
        let text = part.join("\n") + "\n";
        let packed = zstd::encode_all(text.as_bytes(), 1).unwrap();
        fs::write(log.join(format!("events_{number}_app-1.zstd")), packed).unwrap();
    }
    convert(&log, &dir.path().join("out")).unwrap();
    let reader = Reader::open(&dir.path().join("out")).unwrap();
    check(&History::new(dir, reader));
}

#[test]
fn bad_input_is_an_error_and_leaves_no_file() {
    let cut_off = "{\"Event\":\"SparkListenerTaskEnd\",\"Stage ID\":";
    for bad in [cut_off.as_bytes(), b"not an event", b"{\"Event\":\"\xff\"}"] {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("app-1");
        let text = [app_start().as_bytes(), bad, app_end().as_bytes()].join(&b'\n');
        fs::write(&log, text).unwrap();
        let error = format!("{:#}", convert(&log, &dir.path().join("out")).unwrap_err());
        assert!(error.contains("app-1, line 2:"), "{error}");
        assert!(Reader::open(&dir.path().join("out")).is_err());
    }
}

#[test]
fn events_with_other_spacing_are_read() {
    let spaced: Vec<_> =
        lines().iter().map(|l| l.replacen("{\"Event\":", "{ \"Event\" : ", 1)).collect();
    check(&history(&spaced));
}

#[test]
fn a_bad_line_is_named_by_file_and_number() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("eventlog_v2_app");
    fs::create_dir(&log).unwrap();
    let good = app_end();
    fs::write(log.join("events_1_app"), format!("{good}\n")).unwrap();
    // The bad lines are over 4 MB into the file, so the count must carry over between chunks.
    let bad = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":"x"}"#;
    let text = format!("{}\n{bad}\n{bad}\n", format!("{good}\n").repeat(100_000));
    fs::write(log.join("events_2_app"), text).unwrap();
    let error = format!("{:#}", convert(&log, &dir.path().join("out")).unwrap_err());
    assert!(error.contains("events_2_app, line 100002:"), "{error}");
}

#[test]
fn a_log_without_an_application_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    fs::write(&log, app_end()).unwrap();
    let error = convert(&log, &dir.path().join("out")).unwrap_err().to_string();
    assert!(error.contains("no application start"), "{error}");
}
```

`crates/replay/tests/convert_columns.rs`:

```rust
mod common;
use common::*;
use shs_format::columns::*;

/// Every field has its own value, so a wrong JSON name or a swapped column shows up.
#[test]
fn every_field_lands_in_its_column() {
    let start = |id: u32| task_start(3, id);
    let full = r#"{"Event":"SparkListenerTaskEnd","Stage ID":3,"Stage Attempt ID":0,"Task End Reason":{"Reason":"TaskResultLost"},"Task Info":{"Task ID":1,"Index":2,"Attempt":3,"Partition ID":4,"Launch Time":5,"Executor ID":"e","Host":"h","Locality":"ANY","Speculative":true,"Getting Result Time":7,"Finish Time":6,"Failed":true,"Killed":false,"Accumulables":[{"ID":1,"Name":"internal.x","Update":1,"Value":2,"Internal":true},{"ID":2,"Name":"rows","Update":"1","Value":"2","Metadata":"sql"},{"ID":3,"Name":"mine","Update":"4","Value":"5"}]},"Task Metrics":{"Executor Deserialize Time":100,"Executor Deserialize CPU Time":101,"Executor Run Time":102,"Executor CPU Time":103,"Peak Execution Memory":104,"Result Size":105,"JVM GC Time":106,"Result Serialization Time":107,"Memory Bytes Spilled":108,"Disk Bytes Spilled":109,"Input Metrics":{"Bytes Read":110,"Records Read":111},"Output Metrics":{"Bytes Written":112,"Records Written":113},"Shuffle Read Metrics":{"Remote Blocks Fetched":114,"Local Blocks Fetched":115,"Fetch Wait Time":116,"Remote Bytes Read":117,"Remote Bytes Read To Disk":118,"Local Bytes Read":119,"Total Records Read":120,"Remote Requests Duration":121,"Push Based Shuffle":{"Corrupt Merged Block Chunks":125,"Merged Fetch Fallback Count":126,"Merged Remote Blocks Fetched":127,"Merged Local Blocks Fetched":128,"Merged Remote Chunks Fetched":129,"Merged Local Chunks Fetched":130,"Merged Remote Bytes Read":131,"Merged Local Bytes Read":132,"Merged Remote Requests Duration":133}},"Shuffle Write Metrics":{"Shuffle Bytes Written":122,"Shuffle Write Time":123,"Shuffle Records Written":124}}}"#;
    // As Spark 1.x wrote it.
    let old = r#"{"Event":"SparkListenerTaskEnd","Stage ID":3,"Stage Attempt ID":0,"Task End Reason":{"Reason":"Success"},"Task Info":{"Task ID":2,"Index":0,"Launch Time":5,"Executor ID":"e","Host":"h","Locality":"ANY","Getting Result Time":0,"Finish Time":6,"Failed":false}}"#;
    let lines = [
        app_start(),
        stage_start(3, ""),
        start(1),
        start(2),
        full.into(),
        old.into(),
        stage_end(3),
    ];
    let block = history(&lines).tasks(3, 0);

    for (column, values) in [
        (TASK_ID, [1, 2]),
        (INDEX, [2, 0]),
        (ATTEMPT, [3, 1]),
        (PARTITION, [4, -1]),
        (LAUNCH, [5, 5]),
        (FINISH, [6, 6]),
        (RESULT_FETCH_START, [7, 0]),
        (SPECULATIVE, [1, 0]),
        (HAS_METRICS, [1, 1]),
        (HAS_ERROR, [1, 0]),
    ] {
        assert_eq!(block.ints(column).unwrap(), values, "column {column}");
    }
    for (column, values) in [
        (EXECUTOR, ["e", "e"]),
        (HOST, ["h", "h"]),
        (LOCALITY, ["ANY", "ANY"]),
        (STATUS, ["FAILED", "SUCCESS"]),
        (ERROR, ["TaskResultLost (result lost from block manager)", ""]),
        (ACCUMULATORS, [r#"[{"id":3,"name":"mine","update":"4","value":"5"}]"#, ""]),
    ] {
        assert_eq!(text(&block, column), values, "column {column}");
    }
    for metric in 0..METRIC_COUNT as u32 {
        let values = [100 + i64::from(metric), 0];
        assert_eq!(block.ints(METRICS + metric).unwrap(), values, "metric {metric}");
    }
}
```

`crates/replay/tests/rules.rs`:

```rust
//! Replay rules that neither Spark's saved answers nor its 4.3 server can show, or show only in
//! large logs.
mod common;
use common::*;
use shs_format::columns::{STATUS, TASK_ID};
use shs_format::container::BlockKind;
use shs_format::proto::{App, ExecutorSummary, Executors, Jobs, Rdds, StageData, Stages};

fn executor(history: &History, id: &str) -> ExecutorSummary {
    let all: Executors = history.message(BlockKind::Executors);
    all.executors.into_iter().find(|executor| executor.id == id).unwrap()
}

fn stage(history: &History, id: i32) -> StageData {
    let all: Stages = history.message(BlockKind::Stages);
    all.stages.into_iter().find(|stage| stage.stage_id == id).unwrap()
}

#[test]
fn tasks_still_running_at_the_end_are_kept() {
    let lines = [app_start(), stage_start(0, ""), task_start(0, 5), task_start(0, 4)];
    let history = history(&lines);
    assert_eq!(stage(&history, 0).num_active_tasks, 2);
    assert_eq!(stage(&history, 0).status, "ACTIVE");
    let block = history.tasks(0, 0);
    assert_eq!(block.ints(TASK_ID).unwrap(), [4, 5]);
    assert_eq!(text(&block, STATUS), ["RUNNING", "RUNNING"]);
}

#[test]
fn tasks_that_start_after_their_stage_ended_are_merged_in() {
    let lines = [
        app_start(),
        stage_start(0, ""),
        task_start(0, 3),
        task_end(0, 3),
        stage_end(0),
        task_start(0, 1),
        task_end(0, 1),
    ];
    assert_eq!(history(&lines).tasks(0, 0).ints(TASK_ID).unwrap(), [1, 3]);
}

#[test]
fn an_end_without_a_start_counts_but_has_no_row() {
    let lines = [
        app_start(),
        stage_start(0, ""),
        task_start(0, 1),
        task_end(0, 1),
        task_end(0, 2),
        stage_end(0),
    ];
    let history = history(&lines);
    assert_eq!(history.tasks(0, 0).ints(TASK_ID).unwrap(), [1]);
    let stage = stage(&history, 0);
    assert_eq!((stage.num_complete_tasks, stage.jvm_gc_time), (2, 8));
}

#[test]
fn a_resubmitted_task_fails_once_and_ends_once() {
    let lines = [
        app_start(),
        executor_added("1"),
        stage_start(0, ""),
        task_start(0, 1),
        task_end(0, 1),
        task_end_with(0, 1, r#"{"Reason":"Resubmitted"}"#),
        stage_end(0),
    ];
    let history = history(&lines);
    let stage = stage(&history, 0);
    let counts = (stage.num_active_tasks, stage.num_complete_tasks, stage.num_failed_tasks);
    assert_eq!(counts, (0, 1, 1));
    assert_eq!(executor(&history, "1").total_duration, 10);
}

#[test]
fn stages_that_never_ran_are_skipped_when_the_job_ends() {
    let lines = [app_start(), job_start(0, &[0, 1]), stage_start(1, ""), stage_end(1), job_end(0)];
    let history = history(&lines);
    assert_eq!(stage(&history, 0).status, "SKIPPED");
    let jobs: Jobs = history.message(BlockKind::Jobs);
    let job = &jobs.jobs[0];
    assert_eq!((job.num_skipped_stages, job.num_skipped_tasks), (1, 3));
    assert_eq!(job.skipped_stages, [0]);
}

/// Spark 4.4 changed this: before, a removed block with its memory flag set was added once more.
#[test]
fn a_removed_block_gives_its_memory_back() {
    let lines = [
        app_start(),
        executor_added("1"),
        block_manager_added("1", 0),
        block_updated("1", "broadcast_0_piece0", 1, 70),
        block_updated("1", "broadcast_1_piece0", 1, 30),
        block_updated("1", "broadcast_0_piece0", 0, 70),
        block_updated("1", "test_block", 1, 5), // neither an RDD nor a broadcast
    ];
    let executor = executor(&history(&lines), "1");
    assert_eq!(executor.memory_used, 30);
    assert_eq!(executor.memory_metrics.unwrap().used_on_heap_storage_memory, 30);
}

/// Spark 4.4 also ignores the removal of a block that the executor never had.
#[test]
fn removing_an_unknown_rdd_block_changes_no_rdd() {
    let lines = [
        app_start(),
        executor_added("1"),
        executor_added("2"),
        block_manager_added("1", 0),
        block_manager_added("2", 0),
        caching_stage(0),
        block_updated("1", "rdd_0_0", 1, 50),
        block_updated("2", "rdd_0_0", 0, 50),
    ];
    let history = history(&lines);
    let rdds: Rdds = history.message(BlockKind::Rdds);
    let rdd = &rdds.rdds[0];
    assert_eq!((rdd.num_cached_partitions, rdd.memory_used), (1, 50));
    assert_eq!(executor(&history, "2").rdd_blocks, 0);
}

/// Another 4.4 change: the executor reports its blocks again, so they must not count twice.
#[test]
fn blocks_are_counted_anew_when_a_block_manager_registers_again() {
    let lines = [
        app_start(),
        executor_added("1"),
        block_manager_added("1", 0),
        caching_stage(0),
        block_updated("1", "rdd_0_0", 1, 50),
        block_updated("1", "rdd_0_1", 1, 20),
        block_manager_added("1", 0),
        block_updated("1", "rdd_0_0", 1, 50),
    ];
    let history = history(&lines);
    let executor = executor(&history, "1");
    assert_eq!((executor.rdd_blocks, executor.memory_used), (1, 50));
    let rdds: Rdds = history.message(BlockKind::Rdds);
    assert_eq!((rdds.rdds[0].num_cached_partitions, rdds.rdds[0].memory_used), (1, 50));
}

/// A block on two executors, and one of them is removed.
#[test]
fn a_removed_executor_takes_its_share_of_a_copied_block() {
    let removed = r#"{"Event":"SparkListenerExecutorRemoved","Timestamp":9,"Executor ID":"2","Removed Reason":"idle"}"#;
    let lines = [
        app_start(),
        executor_added("1"),
        executor_added("2"),
        block_manager_added("1", 0),
        block_manager_added("2", 0),
        caching_stage(0),
        block_updated("1", "rdd_0_0", 1, 50),
        block_updated("2", "rdd_0_0", 1, 50),
        removed.into(),
    ];
    let history = history(&lines);
    let rdds: Rdds = history.message(BlockKind::Rdds);
    let rdd = &rdds.rdds[0];
    assert_eq!((rdd.memory_used, rdd.partitions[0].executors.as_slice()), (50, &["1".into()][..]));
    let executor = executor(&history, "2");
    assert_eq!((executor.is_active, executor.remove_reason.as_deref()), (false, Some("idle")));
}

/// Spark 4.4: a driver has off-heap memory only in local mode, where it also has cores.
#[test]
fn only_a_driver_that_runs_tasks_has_off_heap_memory() {
    let off_heap = |lines: &[String]| {
        executor(&history(lines), "driver").memory_metrics.unwrap().total_off_heap_storage_memory
    };
    assert_eq!(off_heap(&[app_start(), block_manager_added("driver", 9)]), 0);
    let local = [app_start(), executor_added("driver"), block_manager_added("driver", 9)];
    assert_eq!(off_heap(&local), 9);
}

/// PySpark writes `null` for a vendor that was not given, and Spark ignores a profile's `cpus` that
/// makes no sense.
#[test]
fn an_odd_resource_profile_is_read_as_in_spark() {
    let environment = r#"{"Event":"SparkListenerEnvironmentUpdate","JVM Information":{},"Spark Properties":{"spark.task.cpus":"2"},"System Properties":{},"Classpath Entries":{}}"#;
    let profile = r#"{"Event":"SparkListenerResourceProfileAdded","Resource Profile Id":0,"Executor Resource Requests":{"gpu":{"Resource Name":"gpu","Amount":1,"Discovery Script":null,"Vendor":null}},"Task Resource Requests":{"cpus":{"Resource Name":"cpus","Amount":0}}}"#;
    let lines = [app_start(), environment.into(), profile.into(), executor_added("1")];
    assert_eq!(executor(&history(&lines), "1").max_tasks, 2);
}

/// A job that ended must not take part in a stage that starts later.
#[test]
fn only_running_jobs_count_a_new_stage() {
    let lines = [
        app_start(),
        job_start(0, &[0]),
        job_end(0),
        job_start(1, &[0]),
        stage_start(0, ""),
        task_start(0, 0),
        task_end(0, 0),
    ];
    let jobs: Jobs = history(&lines).message(BlockKind::Jobs);
    let tasks: Vec<_> = jobs.jobs.iter().map(|job| job.num_completed_tasks).collect();
    assert_eq!(tasks, [0, 1]);
}

#[test]
fn an_unfinished_application_was_updated_when_it_was_read() {
    let ended: App = history(&[app_start(), app_end()]).message(BlockKind::App);
    assert_eq!(ended.last_updated, ended.log_modified);
    let running: App = history(&[app_start()]).message(BlockKind::App);
    assert!(running.last_updated >= running.log_modified && !running.completed);
}
```

- [ ] **Step 2: Run them to make sure they fail**

Run: `cargo test -p shs-replay`
Expected: FAIL to compile, "unresolved import `shs_replay::convert`"

- [ ] **Step 3: Write the state**

`mod.rs` decides which event changes what. The other files hold one kind of record each. Tasks stay in memory only until their stage ends.

`crates/replay/src/lib.rs`:

```rust
//! Turns Spark event logs into history files.
mod accumulables;
mod columns;
pub mod convert;
pub mod events;
pub mod log;
pub mod metrics;
pub mod reason;
pub mod scala_order;
mod state;
```

`crates/replay/src/state/mod.rs`:

```rust
//! What the log's events add up to, after Spark's `AppStatusListener`. When Spark replays a log,
//! it saves most things only when they end, and those still open once more at the end of the log.
mod executors;
mod stages;
mod storage;
mod tasks;

use crate::events::*;
use crate::metrics::ExecutorMetrics;
use anyhow::{Context, Result, ensure};
use executors::{DRIVER, Executor, is_usable, parse_cpus, task_slots};
use shs_format::container::{BlockKind, Writer, pack, unpack};
use shs_format::proto::{
    App, Environment, ExecutorResourceRequest, ExecutorSummary, Executors, Jobs, ProcessSummary,
    Rdds, ResourceProfileInfo, ResourceProfiles, RuntimeInfo, StageData, StageDetail, Stages,
    TaskResourceRequest,
};
use stages::{Job, PENDING, SKIPPED, Stage};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{SystemTime, UNIX_EPOCH};
use storage::Rdd;
pub use tasks::TaskRow;
use tasks::Tasks;

/// Stage ID and attempt.
type StageKey = (i32, i32);

pub struct State {
    writer: Writer,
    app: Option<App>,
    spark_version: String,
    log_modified: i64,
    environment: Option<Environment>,
    profiles: BTreeMap<i32, ResourceProfileInfo>,
    cpus_per_task: f64,
    jobs: BTreeMap<i32, Job>,
    /// So that a new stage needn't look at every job there ever was.
    running_jobs: BTreeSet<i32>,
    /// Stages that have not ended, or still have tasks running.
    stages: BTreeMap<StageKey, Stage>,
    ended_stages: BTreeMap<StageKey, StageData>,
    executors: BTreeMap<String, Executor>,
    /// Removed executors that can still get metrics from a stage.
    dead_executors: BTreeMap<String, Executor>,
    removed_executors: BTreeMap<String, ExecutorSummary>,
    processes: BTreeMap<String, ProcessSummary>,
    rdds: BTreeMap<i32, Rdd>,
    tasks: Tasks,
}

impl State {
    /// `log_modified` is when the event log last changed.
    pub fn new(writer: Writer, log_modified: i64) -> Self {
        Self {
            writer,
            app: None,
            spark_version: String::new(),
            log_modified,
            environment: None,
            profiles: BTreeMap::new(),
            cpus_per_task: 1.0,
            jobs: BTreeMap::new(),
            running_jobs: BTreeSet::new(),
            stages: BTreeMap::new(),
            ended_stages: BTreeMap::new(),
            executors: BTreeMap::new(),
            dead_executors: BTreeMap::new(),
            removed_executors: BTreeMap::new(),
            processes: BTreeMap::new(),
            rdds: BTreeMap::new(),
            tasks: Tasks::default(),
        }
    }

    pub fn apply(&mut self, event: Event) -> Result<()> {
        match event {
            Event::TaskStart(e) => self.task_start(*e),
            Event::TaskEnd(e) => self.task_end(*e)?,
            Event::LogStart(e) => self.spark_version = e.version,
            Event::AppStart(e) => self.app_start(e)?,
            Event::AppEnd(e) => self.app_end(e),
            Event::Environment(e) => self.environment(*e),
            Event::ResourceProfile(e) => self.resource_profile(e),
            Event::ExecutorAdded(e) => self.executor_added(e),
            Event::ExecutorRemoved(e) => self.executor_removed(e),
            Event::Excluded(e, excluded) => self.excluded(&e, excluded),
            Event::ExcludedForStage(e) => self.excluded_for_stage(&e),
            Event::BlockManagerAdded(e) => self.block_manager_added(e),
            Event::BlockUpdated(e) => self.block_updated(&e.info),
            Event::Unpersist(e) => {
                if let Some(rdd) = self.rdds.remove(&e.rdd) {
                    rdd.release(&mut self.executors);
                }
            }
            Event::ProcessAdded(e) => self.process_added(e),
            Event::MetricsUpdate(e) => {
                for update in e.updates.unwrap_or_default() {
                    let stage = (update.stage, update.attempt);
                    self.executor_metrics(stage, &e.executor, &update.metrics, false);
                }
            }
            Event::StageMetrics(e) => {
                self.executor_metrics((e.stage, e.attempt), &e.executor, &e.metrics, true);
            }
            Event::JobStart(e) => self.job_start(e),
            Event::JobEnd(e) => self.job_end(&e)?,
            Event::StageSubmitted(e) => self.stage_submitted(e),
            Event::StageCompleted(e) => self.stage_completed(e)?,
        }
        Ok(())
    }

    fn app_start(&mut self, e: AppStart) -> Result<()> {
        let id = e.id.context("the application has no ID")?;
        self.app = Some(App {
            id,
            name: e.name,
            attempt_id: e.attempt,
            start_time: e.time,
            end_time: -1,
            spark_user: e.user.unwrap_or_default(),
            ..Default::default()
        });
        if let (Some(logs), Some(driver)) = (e.driver_logs, self.executors.get_mut(DRIVER)) {
            driver.info.executor_logs = logs;
            driver.info.attributes = e.driver_attributes.unwrap_or_default();
        }
        Ok(())
    }

    fn app_end(&mut self, e: AppEnd) {
        let Some(app) = &mut self.app else { return };
        app.end_time = e.time;
        app.duration = e.time - app.start_time;
        app.completed = true;
        app.exit_code = e.exit_code;
    }

    fn environment(&mut self, mut e: EnvironmentUpdate) {
        if let Some(cpus) = e.spark.get("spark.task.cpus").and_then(|cpus| parse_cpus(cpus)) {
            self.cpus_per_task = cpus;
        }
        self.environment = Some(Environment {
            runtime: Some(RuntimeInfo {
                java_version: e.jvm.remove("Java Version"),
                java_home: e.jvm.remove("Java Home"),
                scala_version: e.jvm.remove("Scala Version"),
            }),
            spark_properties: e.spark,
            hadoop_properties: e.hadoop.unwrap_or_default(),
            system_properties: e.system,
            metrics_properties: e.metrics.unwrap_or_default(),
            classpath_entries: e.classpath,
        });
    }

    fn resource_profile(&mut self, e: ResourceProfile) {
        let executor = e.executor.into_iter().map(|(key, r)| {
            let request = ExecutorResourceRequest {
                resource_name: r.name,
                amount: r.amount,
                discovery_script: r.discovery_script,
                vendor: r.vendor,
            };
            (key, request)
        });
        let task = e
            .task
            .into_iter()
            .map(|(key, r)| (key, TaskResourceRequest { resource_name: r.name, amount: r.amount }));
        let profile = ResourceProfileInfo {
            id: e.id,
            executor_resources: executor.collect(),
            task_resources: task.collect(),
        };
        self.profiles.insert(e.id, profile);
    }

    fn process_added(&mut self, e: ProcessAdded) {
        let process = self.processes.entry(e.process_id.clone()).or_insert_with(|| {
            ProcessSummary { id: e.process_id, add_time: e.time, ..Default::default() }
        });
        process.host_port = e.info.host_port;
        process.is_active = true;
        process.total_cores = e.info.cores;
        process.process_logs = e.info.log_url_info;
    }

    // ---- Executors and storage ----

    fn executor(&mut self, id: &str, time: i64) -> &mut Executor {
        self.executors.entry(id.to_owned()).or_insert_with(|| Executor::new(id, time))
    }

    fn executor_added(&mut self, e: ExecutorAdded) {
        let profile = self.profiles.get(&e.info.profile.unwrap_or(0));
        let cpus = profile.and_then(|p| p.task_resources.get("cpus")).map(|r| r.amount);
        let cpus = cpus.filter(|cpus| is_usable(*cpus));
        let max_tasks = task_slots(e.info.cores, cpus.unwrap_or(self.cpus_per_task));
        self.executor(&e.id, e.time).added(e, max_tasks);
    }

    fn executor_removed(&mut self, e: ExecutorRemoved) {
        let Some(mut executor) = self.executors.remove(&e.id) else { return };
        executor.info.is_active = false;
        executor.info.remove_time = Some(e.time);
        executor.info.remove_reason = e.reason;
        self.removed_executors.insert(e.id.clone(), executor.summary());
        self.drop_from_rdds(&e.id, false);
        if self.has_stage_before(e.time) {
            self.dead_executors.insert(e.id, executor);
        }
    }

    fn has_stage_before(&self, time: i64) -> bool {
        self.stages.values().any(|stage| stage.info.submitted.unwrap_or(0) < time)
    }

    fn drop_from_rdds(&mut self, executor: &str, keep_sizes: bool) {
        for rdd in self.rdds.values_mut() {
            if rdd.remove_share(executor) {
                rdd.save(&self.executors);
            }
        }
        for rdd in self.rdds.values_mut() {
            rdd.remove_executor(executor, keep_sizes);
            rdd.save(&self.executors);
        }
    }

    fn excluded(&mut self, e: &Exclusion, excluded: bool) {
        if let Some(executor) = e.executor_id.as_ref().and_then(|id| self.executors.get_mut(id)) {
            executor.info.is_excluded = excluded;
        }
        if let Some(host) = &e.host_id {
            for (id, executor) in &mut self.executors {
                if id != DRIVER && executor.host_name() == host {
                    executor.info.is_excluded = excluded;
                }
            }
        }
    }

    fn excluded_for_stage(&mut self, e: &Exclusion) {
        let mut stage = self.stages.get_mut(&(e.stage_id, e.stage_attempt_id));
        if let Some(id) = &e.executor_id {
            if let Some(stage) = &mut stage {
                stage.exclude(id);
            }
            if let Some(executor) = self.executors.get_mut(id) {
                executor.excluded_in.insert(e.stage_id);
            }
        }
        let Some(host) = &e.host_id else { return };
        for (id, executor) in self.executors.iter_mut().filter(|(id, _)| *id != DRIVER) {
            // Spark compares the stage's executors by host only, and the others also by address.
            if let Some(stage) = stage.as_mut().filter(|_| executor.host.as_ref() == Some(host)) {
                stage.exclude(id);
            }
            if executor.host_name() == host {
                executor.excluded_in.insert(e.stage_id);
            }
        }
    }

    fn block_manager_added(&mut self, e: BlockManagerAdded) {
        let id = &e.manager.executor;
        if self.executor(id, e.time.unwrap_or(-1)).info.host_port.is_some() {
            // The block manager registered again, so its blocks are gone.
            self.drop_from_rdds(id, true);
            let executor = self.executor(id, -1);
            executor.info.rdd_blocks = 0;
            executor.info.memory_used = 0;
            executor.info.disk_used = 0;
        }
        self.executor(id, -1).block_manager_added(&e);
    }

    fn block_updated(&mut self, info: &BlockInfo) {
        let id = &info.manager.executor;
        let rdd = info.block.strip_prefix("rdd_").and_then(|rest| rest.split('_').next());
        let rdd: Option<i32> = rdd.and_then(|id| id.parse().ok());
        if rdd.is_none() && !info.block.starts_with("broadcast_") {
            return;
        }
        let sign = |used: bool| if info.level.is_valid() && used { 1 } else { -1 };
        let memory = info.memory * sign(info.level.memory);
        let disk = info.disk * sign(info.level.disk);
        if let Some(executor) = self.executors.get_mut(id) {
            executor.use_storage(&info.level, memory, disk);
        }
        let Some(rdd_id) = rdd else { return };
        let Some(rdd) = self.rdds.get_mut(&rdd_id) else { return };
        if !info.level.is_valid() && !rdd.has_block(&info.block, id) {
            return;
        }
        let gained = rdd.update_block(info, memory, disk);
        let mut has_blocks = false;
        if let Some(executor) = self.executors.get_mut(id) {
            has_blocks = true;
            if executor.info.rdd_blocks + gained > 0 {
                rdd.update_share(executor, &info.level, memory, disk);
            } else {
                rdd.remove_share(id);
            }
            executor.info.rdd_blocks += gained;
        }
        for (other_id, other) in &mut self.rdds {
            if *other_id == rdd_id || (has_blocks && other.refresh_share(id)) {
                other.save(&self.executors);
            }
        }
    }

    fn executor_metrics(
        &mut self,
        stage: StageKey,
        id: &str,
        reading: &ExecutorMetrics,
        for_stage: bool,
    ) {
        if let Some(executor) = self.executors.get_mut(id) {
            executor.peaks.raise(reading);
        } else if let Some(executor) = self.dead_executors.get_mut(id).filter(|_| for_stage)
            && executor.peaks.raise(reading)
        {
            self.removed_executors.insert(id.to_owned(), executor.summary());
        }
        if let Some(stage) = self.stages.get_mut(&stage) {
            stage.raise_peaks(id, reading);
        }
    }

    // ---- Jobs, stages and tasks ----

    fn job_start(&mut self, mut e: JobStart) {
        let stages = e.stages.take().unwrap_or_else(|| {
            let unknown = |id: &i32| StageInfo {
                id: *id,
                name: "unknown".into(),
                details: Some("unknown".into()),
                ..Default::default()
            };
            e.stage_ids.iter().map(unknown).collect()
        });
        self.jobs.insert(e.id, Job::new(&e, &stages));
        self.running_jobs.insert(e.id);
        for info in stages {
            self.stage(info).add_job(e.id);
        }
    }

    /// Finds or starts the stage, and gives it the newer description.
    fn stage(&mut self, info: StageInfo) -> &mut Stage {
        let key = (info.id, info.attempt);
        match self.stages.entry(key) {
            std::collections::btree_map::Entry::Occupied(entry) => {
                let stage = entry.into_mut();
                stage.info = info;
                stage
            }
            std::collections::btree_map::Entry::Vacant(entry) => entry.insert(Stage::new(info)),
        }
    }

    fn job_end(&mut self, e: &JobEnd) -> Result<()> {
        let Some(job) = self.jobs.get_mut(&e.id).filter(|job| job.running) else { return Ok(()) };
        self.running_jobs.remove(&e.id);
        let mut skipped = Vec::new();
        for (key, stage) in &mut self.stages {
            if stage.status == PENDING && job.has_stage(key.0) {
                stage.status = SKIPPED;
                job.stage_skipped(&stage.info);
                skipped.push(*key);
            }
        }
        job.ended(e.result.result == "JobSucceeded", e.time);
        skipped.into_iter().try_for_each(|key| self.end_stage(key))
    }

    fn stage_submitted(&mut self, e: StageSubmitted) {
        let id = e.info.id;
        for rdd in &e.info.rdds {
            if rdd.level.is_valid() {
                self.rdds.entry(rdd.id).or_insert_with(|| Rdd::new(rdd));
            }
        }
        let mut jobs = Vec::new();
        for job_id in &self.running_jobs {
            if let Some(job) = self.jobs.get_mut(job_id).filter(|job| job.has_stage(id)) {
                job.stage_submitted(id);
                jobs.push(*job_id);
            }
        }
        let properties = e.properties.unwrap_or_default();
        self.stage(e.info).submitted(jobs, properties.description, properties.pool);
    }

    fn stage_completed(&mut self, e: StageCompleted) -> Result<()> {
        let key = (e.info.id, e.info.attempt);
        if let Some(stage) = self.stages.get_mut(&key) {
            stage.completed(e.info);
            for id in &stage.jobs {
                if let Some(job) = self.jobs.get_mut(id) {
                    job.stage_completed(&stage.info, stage.status);
                }
            }
            for id in &stage.excluded_executors {
                if let Some(executor) = self.executors.get_mut(id) {
                    executor.excluded_in.remove(&key.0);
                }
            }
            if stage.has_no_active_tasks() {
                self.end_stage(key)?;
            }
        }
        if !self.dead_executors.is_empty() {
            let mut dead = std::mem::take(&mut self.dead_executors);
            dead.retain(|_, e| self.has_stage_before(e.info.remove_time.unwrap_or(0)));
            self.dead_executors = dead;
        }
        Ok(())
    }

    fn task_start(&mut self, e: TaskStart) {
        if let Some(stage) = self.stages.get_mut(&(e.stage, e.attempt)) {
            stage.task_started(&e.info);
            for id in &stage.jobs {
                if let Some(job) = self.jobs.get_mut(id) {
                    job.task_started();
                }
            }
        }
        if let Some(executor) = self.executors.get_mut(&e.info.executor) {
            executor.task_started();
        }
        self.tasks.start(e);
    }

    fn task_end(&mut self, e: TaskEnd) -> Result<()> {
        let key = (e.stage, e.attempt);
        let counts = e.reason.counts();
        let killed_as = e.reason.killed_as();
        let had_start = self.tasks.is_running(key, e.info.id);
        let mut over = false;
        if let Some(stage) = self.stages.get_mut(&key) {
            stage.task_ended(&e, had_start, counts, killed_as.as_deref());
            over = stage.is_over();
            for id in &stage.jobs {
                if let Some(job) = self.jobs.get_mut(id) {
                    job.task_ended(&e, counts, killed_as.as_deref());
                    if over {
                        job.save();
                    }
                }
            }
        }
        if let Some(executor) = self.executors.get_mut(&e.info.executor) {
            executor.task_ended(&e);
        }
        if had_start {
            self.tasks.end(e);
        }
        match over {
            true => self.end_stage(key),
            false => Ok(()),
        }
    }

    /// Moves a stage to the ended ones and writes the parts that only its own page needs.
    fn end_stage(&mut self, key: StageKey) -> Result<()> {
        let Some(stage) = self.stages.remove(&key) else { return Ok(()) };
        let (data, mut detail) = stage.finish();
        self.ended_stages.insert(key, data);
        let (a, b) = block_key(key);
        // When two jobs share a stage, Spark can start the stage over after it ended. It then
        // shows the new stage, with the executors of both.
        if let Some(old) = self.writer.read(BlockKind::StageDetail, a, b)? {
            let mut old: StageDetail = unpack(&old)?;
            old.executors.append(&mut detail.executors);
            old.speculation = detail.speculation.or(old.speculation);
            detail = old;
        }
        self.writer.replace(BlockKind::StageDetail, a, b, &pack(&detail)?)?;
        self.tasks.write(key, &mut self.writer)
    }

    /// Writes what is left. Returns the number of tasks.
    pub fn finish(mut self) -> Result<u64> {
        for key in self.stages.keys().copied().collect::<Vec<_>>() {
            if let Some(stage) = self.stages.get_mut(&key) {
                stage.save_executors();
            }
            self.end_stage(key)?;
        }
        let tasks = self.tasks.finish(&mut self.writer)?;

        let mut app = self.app.context("the log has no application start")?;
        ensure!(!app.id.is_empty(), "the application has no ID");
        app.app_spark_version = self.spark_version;
        app.log_modified = self.log_modified;
        app.last_updated = match app.completed {
            true => self.log_modified,
            false => SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64,
        };

        let mut jobs = Vec::new();
        for mut job in self.jobs.into_values() {
            if job.running {
                job.save();
            }
            jobs.extend(job.saved);
        }
        for rdd in self.rdds.values_mut() {
            rdd.save(&self.executors);
        }
        let mut executors = self.removed_executors;
        executors.extend(self.executors.into_iter().map(|(id, e)| (id, e.summary())));
        let executors = Executors {
            executors: executors.into_values().collect(),
            processes: self.processes.into_values().collect(),
        };
        let stages = Stages { stages: self.ended_stages.into_values().collect() };
        let rdds = Rdds { rdds: self.rdds.into_iter().map(|(id, rdd)| rdd.info(id)).collect() };
        let profiles = ResourceProfiles { profiles: self.profiles.into_values().collect() };

        let mut writer = self.writer;
        writer.add(BlockKind::App, 0, 0, &pack(&app)?)?;
        writer.add(BlockKind::Jobs, 0, 0, &pack(&Jobs { jobs })?)?;
        writer.add(BlockKind::Stages, 0, 0, &pack(&stages)?)?;
        writer.add(BlockKind::Executors, 0, 0, &pack(&executors)?)?;
        writer.add(BlockKind::Rdds, 0, 0, &pack(&rdds)?)?;
        writer.add(BlockKind::ResourceProfiles, 0, 0, &pack(&profiles)?)?;
        if let Some(environment) = self.environment {
            writer.add(BlockKind::Environment, 0, 0, &pack(&environment)?)?;
        }
        writer.finish()?;
        Ok(tasks)
    }
}

fn block_key(stage: StageKey) -> (u64, u64) {
    (stage.0 as u64, stage.1 as u64)
}
```

`crates/replay/src/state/executors.rs`:

```rust
//! Executors, after `LiveExecutor` in Spark.
use crate::events::{BlockManagerAdded, ExecutorAdded, StorageLevel, TaskEnd};
use crate::metrics::Peaks;
use shs_format::columns::metric as m;
use shs_format::proto::{ExecutorSummary, MemoryMetrics, ResourceInformation};
use std::collections::BTreeSet;

pub const DRIVER: &str = "driver";

pub fn add_delta(old: i64, delta: i64) -> i64 {
    (old + delta).max(0)
}

pub struct Executor {
    pub info: ExecutorSummary,
    pub host: Option<String>,
    pub peaks: Peaks,
    pub excluded_in: BTreeSet<i32>,
}

impl Executor {
    pub fn new(id: &str, time: i64) -> Self {
        Self {
            info: ExecutorSummary {
                id: id.to_owned(),
                is_active: true,
                add_time: time,
                ..Default::default()
            },
            host: None,
            peaks: Peaks::default(),
            excluded_in: BTreeSet::new(),
        }
    }

    pub fn summary(&self) -> ExecutorSummary {
        ExecutorSummary {
            host_port: self.address(),
            peak_memory_metrics: self.peaks.message(),
            excluded_in_stages: self.excluded_in.iter().copied().collect(),
            ..self.info.clone()
        }
    }

    pub fn address(&self) -> Option<String> {
        self.info.host_port.clone().or_else(|| self.host.clone())
    }

    /// The host, without the port when only the address is known.
    pub fn host_name(&self) -> &str {
        match (&self.host, &self.info.host_port) {
            (Some(host), _) => host,
            (None, Some(address)) => address.rsplit_once(':').map_or(address, |(host, _)| host),
            (None, None) => "",
        }
    }

    pub fn added(&mut self, event: ExecutorAdded, max_tasks: i32) {
        let info = event.info;
        self.host = Some(info.host);
        self.info.is_active = true;
        self.info.total_cores = info.cores;
        self.info.max_tasks = max_tasks;
        self.info.executor_logs = info.logs;
        self.info.attributes = info.attributes.unwrap_or_default();
        self.info.resources = (info.resources.unwrap_or_default().into_iter())
            .map(|(key, r)| (key, ResourceInformation { name: r.name, addresses: r.addresses }))
            .collect();
        self.info.resource_profile_id = info.profile.unwrap_or(0);
    }

    pub fn block_manager_added(&mut self, event: &BlockManagerAdded) {
        let manager = &event.manager;
        self.info.host_port = Some(format!("{}:{}", manager.host, manager.port));
        if let Some(on_heap) = event.on_heap {
            // A driver without cores runs no tasks, so it has no off-heap memory to show.
            let runs_tasks = manager.executor != DRIVER || self.info.total_cores > 0;
            self.info.memory_metrics = Some(MemoryMetrics {
                total_on_heap_storage_memory: on_heap,
                total_off_heap_storage_memory: event.off_heap.filter(|_| runs_tasks).unwrap_or(0),
                ..Default::default()
            });
        }
        self.info.is_active = true;
        self.info.max_memory = event.memory;
    }

    pub fn use_storage(&mut self, level: &StorageLevel, memory: i64, disk: i64) {
        if let Some(metrics) = &mut self.info.memory_metrics {
            let used = match level.off_heap {
                true => &mut metrics.used_off_heap_storage_memory,
                false => &mut metrics.used_on_heap_storage_memory,
            };
            *used = add_delta(*used, memory);
        }
        self.info.memory_used = add_delta(self.info.memory_used, memory);
        self.info.disk_used = add_delta(self.info.disk_used, disk);
    }

    pub fn task_started(&mut self) {
        self.info.active_tasks += 1;
        self.info.total_tasks += 1;
    }

    pub fn task_ended(&mut self, event: &TaskEnd) {
        let counts = event.reason.counts();
        self.info.active_tasks -= counts.active;
        self.info.completed_tasks += counts.completed;
        self.info.failed_tasks += counts.failed;
        self.peaks.raise(&event.peaks);
        // A resubmitted task was already counted when it ended the first time.
        if !event.reason.is_resubmitted() {
            let metrics = &event.metrics.0;
            self.info.total_duration += event.info.finish - event.info.launch;
            self.info.total_gc_time += metrics[m::GC_TIME];
            self.info.total_input_bytes += metrics[m::INPUT_BYTES];
            self.info.total_shuffle_read += metrics[m::LOCAL_BYTES] + metrics[m::REMOTE_BYTES];
            self.info.total_shuffle_write += metrics[m::WRITE_BYTES];
        }
    }
}

/// How many tasks fit on `cores`. Spark counts in billionths of a core, so 1 / 0.1 is 10, not 9.
pub fn task_slots(cores: i32, cpus_per_task: f64) -> i32 {
    let per_task = billionths(cpus_per_task).unwrap_or(BILLION);
    i32::try_from(i64::from(cores) * BILLION / per_task).unwrap_or(i32::MAX)
}

const BILLION: i64 = 1_000_000_000;

fn billionths(cpus: f64) -> Option<i64> {
    let valid = (1e-9..=f64::from(i32::MAX)).contains(&cpus);
    valid.then(|| (cpus * BILLION as f64).round() as i64)
}

/// Spark ignores other values, in a resource profile as in `spark.task.cpus`.
pub fn is_usable(cpus: f64) -> bool {
    billionths(cpus).is_some()
}

pub fn parse_cpus(text: &str) -> Option<f64> {
    text.parse().ok().filter(|cpus| is_usable(*cpus))
}
```

`crates/replay/src/state/stages.rs`:

```rust
//! Jobs and stages, after `LiveJob` and `LiveStage` in Spark.
use crate::events::{JobStart, StageInfo, TaskEnd, TaskInfo};
use crate::metrics::{Metrics, Peaks};
use crate::reason::Counts;
use crate::scala_order::{Table, hash_long};
use shs_format::columns::metric as m;
use shs_format::proto::{
    ExecutorStageSummary, JobData, SpeculationStageSummary, StageData, StageDetail,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};

pub const PENDING: &str = "PENDING";
pub const ACTIVE: &str = "ACTIVE";
pub const COMPLETE: &str = "COMPLETE";
pub const FAILED: &str = "FAILED";
pub const SKIPPED: &str = "SKIPPED";

/// Counts distinct task indexes with one bit each.
#[derive(Default)]
struct IndexSet {
    bits: Vec<u64>,
    len: i32,
}

impl IndexSet {
    fn insert(&mut self, index: u32) {
        let (word, bit) = (index as usize / 64, 1 << (index % 64));
        if word >= self.bits.len() {
            self.bits.resize(word + 1, 0);
        }
        if self.bits[word] & bit == 0 {
            self.bits[word] |= bit;
            self.len += 1;
        }
    }
}

/// Spark keeps two views of a job: the one it updates with each event, and the one it last saved.
/// The history server shows the saved one, so a job can miss changes from after its last save.
pub struct Job {
    data: JobData,
    completed_stages: BTreeSet<i32>,
    skipped_stages: BTreeSet<i32>,
    /// By stage ID.
    completed_indexes: BTreeMap<i32, IndexSet>,
    pub running: bool,
    pub saved: Option<JobData>,
}

impl Job {
    pub fn new(event: &JobStart, stages: &[StageInfo]) -> Self {
        // As in Spark, the job is named after its last stage.
        let last = stages.iter().max_by_key(|stage| stage.id);
        let properties = event.properties.as_ref();
        let tags = properties.and_then(|p| p.tags.as_deref()).unwrap_or_default();
        let tags: BTreeSet<_> = tags.split(',').filter(|tag| !tag.is_empty()).collect();
        let sql = properties.and_then(|p| p.sql_execution.as_deref());
        let data = JobData {
            job_id: event.id,
            name: last.map(|stage| stage.name.clone()).unwrap_or_default(),
            description: properties.and_then(|p| p.description.clone()),
            submission_time: event.time.filter(|time| *time > 0),
            stage_ids: stages.iter().map(|stage| stage.id).collect(),
            job_group: properties.and_then(|p| p.group.clone()),
            job_tags: tags.into_iter().map(str::to_owned).collect(),
            status: "RUNNING".into(),
            num_tasks: stages.iter().filter(|s| s.completed.is_none()).map(|s| s.tasks).sum(),
            sql_execution_id: sql.and_then(|id| id.parse().ok()),
            ..Default::default()
        };
        Self {
            data,
            completed_stages: BTreeSet::new(),
            skipped_stages: BTreeSet::new(),
            completed_indexes: BTreeMap::new(),
            running: true,
            saved: None,
        }
    }

    pub fn has_stage(&self, stage: i32) -> bool {
        self.data.stage_ids.contains(&stage)
    }

    pub fn save(&mut self) {
        let indices = self.completed_indexes.values().map(|set| set.len).sum();
        self.saved = Some(JobData {
            num_completed_indices: indices,
            num_completed_stages: self.completed_stages.len() as i32,
            num_skipped_stages: self.skipped_stages.len() as i32,
            skipped_stages: self.skipped_stages.iter().copied().collect(),
            ..self.data.clone()
        });
    }

    pub fn ended(&mut self, succeeded: bool, time: Option<i64>) {
        self.data.status = if succeeded { "SUCCEEDED" } else { "FAILED" }.into();
        self.data.completion_time = time.filter(|time| *time > 0);
        self.running = false;
        self.save();
    }

    pub fn stage_submitted(&mut self, stage: i32) {
        self.completed_stages.remove(&stage);
        self.data.num_active_stages += 1;
    }

    pub fn stage_completed(&mut self, info: &StageInfo, status: &str) {
        match status {
            COMPLETE => drop(self.completed_stages.insert(info.id)),
            SKIPPED => self.stage_skipped(info),
            _ => self.data.num_failed_stages += 1,
        }
        self.data.num_active_stages -= 1;
    }

    pub fn stage_skipped(&mut self, info: &StageInfo) {
        self.skipped_stages.insert(info.id);
        self.data.num_skipped_tasks += info.tasks;
    }

    pub fn task_started(&mut self) {
        self.data.num_active_tasks += 1;
    }

    pub fn task_ended(&mut self, event: &TaskEnd, counts: Counts, killed_as: Option<&str>) {
        self.data.num_active_tasks -= counts.active;
        self.data.num_completed_tasks += counts.completed;
        self.data.num_failed_tasks += counts.failed;
        self.data.num_killed_tasks += counts.killed;
        if counts.completed > 0 {
            self.completed_indexes.entry(event.stage).or_default().insert(event.info.index);
        }
        count_killed(&mut self.data.killed_tasks_summary, killed_as);
    }
}

fn count_killed(summary: &mut BTreeMap<String, i32>, reason: Option<&str>) {
    if let Some(reason) = reason {
        *summary.entry(reason.to_owned()).or_default() += 1;
    }
}

/// One executor's part of a stage, after `LiveExecutorStageSummary`.
#[derive(Default)]
struct StageExecutor {
    info: ExecutorStageSummary,
    metrics: Metrics,
    peaks: Peaks,
    saved: Option<ExecutorStageSummary>,
}

impl StageExecutor {
    fn save(&mut self) {
        let metrics = &self.metrics.0;
        self.saved = Some(ExecutorStageSummary {
            input_bytes: metrics[m::INPUT_BYTES],
            input_records: metrics[m::INPUT_RECORDS],
            output_bytes: metrics[m::OUTPUT_BYTES],
            output_records: metrics[m::OUTPUT_RECORDS],
            shuffle_read: metrics[m::REMOTE_BYTES] + metrics[m::LOCAL_BYTES],
            shuffle_read_records: metrics[m::READ_RECORDS],
            shuffle_write: metrics[m::WRITE_BYTES],
            shuffle_write_records: metrics[m::WRITE_RECORDS],
            memory_bytes_spilled: metrics[m::MEMORY_SPILLED],
            disk_bytes_spilled: metrics[m::DISK_SPILLED],
            peak_memory_metrics: self.peaks.message(),
            ..self.info.clone()
        });
    }
}

pub struct Stage {
    pub info: StageInfo,
    /// Jobs that count this stage's tasks.
    pub jobs: Vec<i32>,
    pub status: &'static str,
    pub excluded_executors: BTreeSet<String>,
    job_ids: BTreeSet<i32>,
    description: Option<String>,
    pool: String,
    active: i32,
    completed: i32,
    failed: i32,
    killed: i32,
    completed_indexes: IndexSet,
    killed_summary: BTreeMap<String, i32>,
    first_launch: Option<i64>,
    locality: BTreeMap<String, i64>,
    metrics: Metrics,
    peaks: Peaks,
    executors: BTreeMap<String, StageExecutor>,
    active_by_executor: HashMap<String, i32>,
    speculation: Option<SpeculationStageSummary>,
}

impl Stage {
    pub fn new(info: StageInfo) -> Self {
        Self {
            info,
            jobs: Vec::new(),
            status: PENDING,
            excluded_executors: BTreeSet::new(),
            job_ids: BTreeSet::new(),
            description: None,
            pool: "default".into(),
            active: 0,
            completed: 0,
            failed: 0,
            killed: 0,
            completed_indexes: IndexSet::default(),
            killed_summary: BTreeMap::new(),
            first_launch: None,
            locality: BTreeMap::new(),
            metrics: Metrics::default(),
            peaks: Peaks::default(),
            executors: BTreeMap::new(),
            active_by_executor: HashMap::new(),
            speculation: None,
        }
    }

    pub fn add_job(&mut self, job: i32) {
        self.jobs.push(job);
        self.job_ids.insert(job);
    }

    pub fn submitted(&mut self, jobs: Vec<i32>, description: Option<String>, pool: Option<String>) {
        self.status = ACTIVE;
        self.job_ids = jobs.iter().copied().collect();
        self.jobs = jobs;
        self.description = description;
        self.pool = pool.unwrap_or_else(|| "default".into());
    }

    pub fn completed(&mut self, info: StageInfo) {
        self.status = match (&info.failure, info.submitted) {
            (Some(_), _) => FAILED,
            (None, Some(_)) => COMPLETE,
            (None, None) => SKIPPED,
        };
        self.info = info;
        self.executors.values_mut().for_each(StageExecutor::save);
    }

    /// Whether the stage ended and so did its tasks, which can happen in either order.
    pub fn is_over(&self) -> bool {
        self.active == 0 && matches!(self.status, COMPLETE | FAILED)
    }

    pub fn has_no_active_tasks(&self) -> bool {
        self.active == 0
    }

    pub fn exclude(&mut self, executor: &str) {
        self.executor(executor).info.is_excluded_for_stage = true;
        self.excluded_executors.insert(executor.to_owned());
    }

    fn executor(&mut self, id: &str) -> &mut StageExecutor {
        if !self.executors.contains_key(id) {
            self.executors.insert(id.to_owned(), StageExecutor::default());
        }
        self.executors.get_mut(id).expect("just added")
    }

    pub fn raise_peaks(&mut self, executor: &str, reading: &crate::metrics::ExecutorMetrics) {
        self.peaks.raise(reading);
        let executor = self.executor(executor);
        if executor.peaks.raise(reading) {
            executor.save();
        }
    }

    pub fn task_started(&mut self, task: &TaskInfo) {
        if task.speculative {
            let speculation = self.speculation.get_or_insert_default();
            speculation.num_active_tasks += 1;
            speculation.num_tasks += 1;
        }
        self.active += 1;
        self.first_launch = Some(self.first_launch.map_or(task.launch, |t| t.min(task.launch)));
        *entry(&mut self.locality, &task.locality) += 1;
        match self.active_by_executor.get_mut(&task.executor) {
            Some(active) => *active += 1,
            None => drop(self.active_by_executor.insert(task.executor.clone(), 1)),
        }
    }

    /// `had_start` is false when the log has no start for this task. Then its metrics don't count.
    pub fn task_ended(
        &mut self,
        event: &TaskEnd,
        had_start: bool,
        counts: Counts,
        killed_as: Option<&str>,
    ) {
        if had_start {
            self.metrics.add(&event.metrics);
        }
        self.active -= counts.active;
        self.completed += counts.completed;
        self.failed += counts.failed;
        self.killed += counts.killed;
        if counts.completed > 0 {
            self.completed_indexes.insert(event.info.index);
        }
        count_killed(&mut self.killed_summary, killed_as);
        self.peaks.raise(&event.peaks);

        let id = &event.info.executor;
        let active = self.active_by_executor.entry(id.clone()).or_default();
        *active -= counts.active;
        let last_task = *active == 0;
        let executor = self.executor(id);
        executor.peaks.raise(&event.peaks);
        if !event.reason.is_resubmitted() {
            executor.info.task_time += event.info.finish - event.info.launch;
        }
        executor.info.succeeded_tasks += counts.completed;
        executor.info.failed_tasks += counts.failed;
        executor.info.killed_tasks += counts.killed;
        if had_start {
            executor.metrics.add(&event.metrics);
        }
        if last_task {
            executor.save();
        }
        if event.info.speculative {
            let speculation = self.speculation.get_or_insert_default();
            speculation.num_active_tasks -= counts.active;
            speculation.num_completed_tasks += counts.completed;
            speculation.num_failed_tasks += counts.failed;
            speculation.num_killed_tasks += counts.killed;
        }
    }

    /// For stages still open at the end of the log.
    pub fn save_executors(&mut self) {
        self.executors.values_mut().for_each(StageExecutor::save);
    }

    pub fn finish(self) -> (StageData, StageDetail) {
        let metrics = &self.metrics.0;
        let info = self.info;
        let mut accumulators = info.accumulables.user;
        let table = Table::with_len(info.accumulables.total);
        accumulators.sort_by_key(|acc| table.key(hash_long(acc.id)));
        let data = StageData {
            status: self.status.into(),
            stage_id: info.id,
            attempt_id: info.attempt,
            num_tasks: info.tasks,
            num_active_tasks: self.active,
            num_complete_tasks: self.completed,
            num_failed_tasks: self.failed,
            num_killed_tasks: self.killed,
            num_completed_indices: self.completed_indexes.len,
            submission_time: info.submitted,
            first_task_launched_time: self.first_launch,
            completion_time: info.completed,
            failure_reason: info.failure,
            executor_deserialize_time: metrics[m::DESERIALIZE_TIME],
            executor_deserialize_cpu_time: metrics[m::DESERIALIZE_CPU_TIME],
            executor_run_time: metrics[m::RUN_TIME],
            executor_cpu_time: metrics[m::CPU_TIME],
            result_size: metrics[m::RESULT_SIZE],
            jvm_gc_time: metrics[m::GC_TIME],
            result_serialization_time: metrics[m::SERIALIZATION_TIME],
            memory_bytes_spilled: metrics[m::MEMORY_SPILLED],
            disk_bytes_spilled: metrics[m::DISK_SPILLED],
            peak_execution_memory: metrics[m::PEAK_MEMORY],
            input_bytes: metrics[m::INPUT_BYTES],
            input_records: metrics[m::INPUT_RECORDS],
            output_bytes: metrics[m::OUTPUT_BYTES],
            output_records: metrics[m::OUTPUT_RECORDS],
            shuffle_remote_blocks_fetched: metrics[m::REMOTE_BLOCKS],
            shuffle_local_blocks_fetched: metrics[m::LOCAL_BLOCKS],
            shuffle_fetch_wait_time: metrics[m::FETCH_WAIT],
            shuffle_remote_bytes_read: metrics[m::REMOTE_BYTES],
            shuffle_remote_bytes_read_to_disk: metrics[m::REMOTE_BYTES_TO_DISK],
            shuffle_local_bytes_read: metrics[m::LOCAL_BYTES],
            shuffle_read_bytes: metrics[m::LOCAL_BYTES] + metrics[m::REMOTE_BYTES],
            shuffle_read_records: metrics[m::READ_RECORDS],
            shuffle_corrupt_merged_block_chunks: metrics[m::CORRUPT_CHUNKS],
            shuffle_merged_fetch_fallback_count: metrics[m::FETCH_FALLBACKS],
            shuffle_merged_remote_blocks_fetched: metrics[m::MERGED_REMOTE_BLOCKS],
            shuffle_merged_local_blocks_fetched: metrics[m::MERGED_LOCAL_BLOCKS],
            shuffle_merged_remote_chunks_fetched: metrics[m::MERGED_REMOTE_CHUNKS],
            shuffle_merged_local_chunks_fetched: metrics[m::MERGED_LOCAL_CHUNKS],
            shuffle_merged_remote_bytes_read: metrics[m::MERGED_REMOTE_BYTES],
            shuffle_merged_local_bytes_read: metrics[m::MERGED_LOCAL_BYTES],
            shuffle_remote_reqs_duration: metrics[m::REMOTE_REQUESTS],
            shuffle_merged_remote_reqs_duration: metrics[m::MERGED_REMOTE_REQUESTS],
            shuffle_write_bytes: metrics[m::WRITE_BYTES],
            shuffle_write_time: metrics[m::WRITE_TIME],
            shuffle_write_records: metrics[m::WRITE_RECORDS],
            name: info.name,
            description: self.description,
            details: info.details.unwrap_or_default(),
            scheduling_pool: self.pool,
            rdd_ids: info.rdds.iter().map(|rdd| rdd.id).collect(),
            accumulator_updates: accumulators,
            killed_tasks_summary: self.killed_summary,
            resource_profile_id: info.profile.unwrap_or(0),
            peak_executor_metrics: self.peaks.message(),
            is_shuffle_push_enabled: info.push_enabled.unwrap_or(false),
            shuffle_mergers_count: info.push_mergers.unwrap_or(0),
            job_ids: self.job_ids.into_iter().collect(),
            locality: self.locality,
        };
        let executors = self.executors.into_iter();
        let executors = executors.filter_map(|(id, e)| Some((id, e.saved?))).collect();
        (data, StageDetail { executors, speculation: self.speculation })
    }
}

/// The entry for `key`, without copying the key when it is already there.
fn entry<'a>(map: &'a mut BTreeMap<String, i64>, key: &str) -> &'a mut i64 {
    if !map.contains_key(key) {
        map.insert(key.to_owned(), 0);
    }
    map.get_mut(key).expect("just added")
}
```

`crates/replay/src/state/storage.rs`:

```rust
//! Cached RDDs, after `LiveRDD` in Spark.
use super::executors::{Executor, add_delta};
use crate::events::{BlockInfo, RddInfo, StorageLevel};
use crate::scala_order::{Table, hash_str};
use shs_format::proto::{RddDataDistribution, RddPartitionInfo, RddStorageInfo};
use std::collections::{BTreeMap, HashMap};

pub struct Rdd {
    name: String,
    level: StorageLevel,
    num_partitions: i32,
    memory: i64,
    disk: i64,
    /// Block name to position in `partitions`.
    positions: HashMap<String, u64>,
    partitions: BTreeMap<u64, RddPartitionInfo>,
    next_position: u64,
    /// By executor.
    shares: BTreeMap<String, Share>,
    table: Table,
}

/// One executor's part of the RDD.
#[derive(Default)]
struct Share {
    memory: i64,
    disk: i64,
    on_heap: i64,
    off_heap: i64,
    added: u64,
    /// Spark fills this in when it saves the RDD and then keeps it until the share changes, even
    /// when the executor's own numbers change in between.
    shown: Option<RddDataDistribution>,
}

impl Rdd {
    pub fn new(info: &RddInfo) -> Self {
        Self {
            name: info.name.clone(),
            level: info.level,
            num_partitions: info.partitions,
            memory: 0,
            disk: 0,
            positions: HashMap::new(),
            partitions: BTreeMap::new(),
            next_position: 0,
            shares: BTreeMap::new(),
            table: Table::default(),
        }
    }

    pub fn has_block(&self, block: &str, executor: &str) -> bool {
        let position = self.positions.get(block);
        position.is_some_and(|p| self.partitions[p].executors.iter().any(|e| e == executor))
    }

    /// Changes one block. Returns how many blocks the executor gained: 1, 0 or -1.
    pub fn update_block(&mut self, info: &BlockInfo, memory: i64, disk: i64) -> i32 {
        let id = &info.manager.executor;
        let position = *self.positions.entry(info.block.clone()).or_insert_with(|| {
            self.next_position += 1;
            self.next_position
        });
        let old = self.partitions.remove(&position).unwrap_or_default();
        let mut executors = old.executors;
        let gained = if !info.level.is_valid() {
            executors.retain(|e| e != id);
            -1
        } else if executors.contains(id) {
            0
        } else {
            executors.push(id.clone());
            1
        };
        if executors.is_empty() {
            self.positions.remove(&info.block);
        } else {
            let memory = add_delta(old.memory_used, memory);
            let disk = add_delta(old.disk_used, disk);
            let partition = self.partition(info.block.clone(), executors, memory, disk);
            self.partitions.insert(position, partition);
        }
        self.memory = add_delta(self.memory, memory);
        self.disk = add_delta(self.disk, disk);
        gained
    }

    fn partition(
        &self,
        block_name: String,
        executors: Vec<String>,
        memory_used: i64,
        disk_used: i64,
    ) -> RddPartitionInfo {
        let level = StorageLevel {
            disk: disk_used > 0,
            memory: memory_used > 0,
            off_heap: self.level.off_heap,
            deserialized: memory_used > 0 && self.level.deserialized,
            replication: executors.len() as i32,
        };
        let storage_level = level.description();
        RddPartitionInfo { block_name, storage_level, memory_used, disk_used, executors }
    }

    /// Changes the executor's share of the RDD.
    pub fn update_share(
        &mut self,
        executor: &Executor,
        level: &StorageLevel,
        memory: i64,
        disk: i64,
    ) {
        if !self.shares.contains_key(&executor.info.id) {
            self.table.grow(self.shares.len());
            self.next_position += 1;
            let share = Share { added: self.next_position, ..Default::default() };
            self.shares.insert(executor.info.id.clone(), share);
        }
        let share = self.shares.get_mut(&executor.info.id).expect("just added");
        share.memory = add_delta(share.memory, memory);
        share.disk = add_delta(share.disk, disk);
        if executor.info.memory_metrics.is_some() {
            let used = if level.off_heap { &mut share.off_heap } else { &mut share.on_heap };
            *used = add_delta(*used, memory);
        }
        share.shown = None;
    }

    pub fn remove_share(&mut self, executor: &str) -> bool {
        self.shares.remove(executor).is_some()
    }

    /// Makes the next `save` compute the executor's share again. Returns whether it has one.
    pub fn refresh_share(&mut self, executor: &str) -> bool {
        let share = self.shares.get_mut(executor);
        share.map(|share| share.shown = None).is_some()
    }

    /// Takes the executor off every partition. `keep_sizes` leaves the sizes of the partitions
    /// that other executors also have.
    pub fn remove_executor(&mut self, executor: &str, keep_sizes: bool) {
        let has_it = |p: &RddPartitionInfo| p.executors.iter().any(|e| e == executor);
        let positions: Vec<_> = self
            .partitions
            .iter()
            .filter(|(_, p)| has_it(p))
            .map(|(position, _)| *position)
            .collect();
        for position in positions {
            let Some(mut old) = self.partitions.remove(&position) else { continue };
            let copies = old.executors.len() as i64;
            old.executors.retain(|e| e != executor);
            if copies == 1 {
                self.positions.remove(&old.block_name);
                self.memory = add_delta(self.memory, -old.memory_used);
                self.disk = add_delta(self.disk, -old.disk_used);
                continue;
            }
            let (memory, disk) = match keep_sizes {
                true => (0, 0),
                false => (old.memory_used / copies, old.disk_used / copies),
            };
            self.memory = add_delta(self.memory, -memory);
            self.disk = add_delta(self.disk, -disk);
            let (memory, disk) =
                (add_delta(old.memory_used, -memory), add_delta(old.disk_used, -disk));
            let partition = self.partition(old.block_name, old.executors, memory, disk);
            self.partitions.insert(position, partition);
        }
    }

    /// What Spark does when it stores the RDD: fixes the shares that changed since the last time.
    pub fn save(&mut self, executors: &BTreeMap<String, Executor>) {
        for (id, share) in &mut self.shares {
            let (None, Some(executor)) = (&share.shown, executors.get(id)) else { continue };
            let info = &executor.info;
            let heap = info.memory_metrics.as_ref();
            share.shown = Some(RddDataDistribution {
                address: executor.address(),
                memory_used: share.memory,
                memory_remaining: info.max_memory - info.memory_used,
                disk_used: share.disk,
                on_heap_memory_used: heap.map(|_| share.on_heap),
                off_heap_memory_used: heap.map(|_| share.off_heap),
                on_heap_memory_remaining: heap
                    .map(|h| h.total_on_heap_storage_memory - h.used_on_heap_storage_memory),
                off_heap_memory_remaining: heap
                    .map(|h| h.total_off_heap_storage_memory - h.used_off_heap_storage_memory),
            });
        }
    }

    /// Gives the executors back what the RDD used, for when it is dropped.
    pub fn release(self, executors: &mut BTreeMap<String, Executor>) {
        for id in self.partitions.values().flat_map(|partition| &partition.executors) {
            if let Some(executor) = executors.get_mut(id) {
                executor.info.rdd_blocks -= 1;
            }
        }
        for (id, share) in self.shares {
            let Some(executor) = executors.get_mut(&id) else { continue };
            if let Some(metrics) = &mut executor.info.memory_metrics {
                let (used, released) = match self.level.off_heap {
                    true => (&mut metrics.used_off_heap_storage_memory, share.off_heap),
                    false => (&mut metrics.used_on_heap_storage_memory, share.on_heap),
                };
                *used = add_delta(*used, -released);
            }
            executor.info.memory_used = add_delta(executor.info.memory_used, -share.memory);
            executor.info.disk_used = add_delta(executor.info.disk_used, -share.disk);
        }
    }

    pub fn info(self, id: i32) -> RddStorageInfo {
        let mut shares: Vec<_> = self.shares.into_iter().collect();
        shares.sort_by_key(|(id, share)| (self.table.key(hash_str(id)), share.added));
        RddStorageInfo {
            id,
            name: self.name,
            num_partitions: self.num_partitions,
            num_cached_partitions: self.partitions.len() as i32,
            storage_level: self.level.description(),
            memory_used: self.memory,
            disk_used: self.disk,
            data_distribution: shares.into_iter().filter_map(|(_, share)| share.shown).collect(),
            partitions: self.partitions.into_values().collect(),
        }
    }
}
```

`crates/replay/src/state/tasks.rs`:

```rust
//! Task rows. They are kept only until their stage ends, then written as one block.
use super::{StageKey, block_key};
use crate::columns;
use crate::events::{TaskEnd, TaskInfo, TaskStart};
use crate::metrics::Metrics;
use anyhow::Result;
use shs_format::columns::TASK_ID;
use shs_format::container::{BlockKind, Writer};
use shs_format::tasks::{TaskBlock, encode, merge};
use std::collections::{HashMap, HashSet};

pub struct TaskRow {
    pub info: TaskInfo,
    pub error: Option<String>,
    /// `None` while the task is running.
    pub metrics: Option<Metrics>,
}

#[derive(Default)]
pub struct Tasks {
    stages: HashMap<StageKey, StageTasks>,
    written: HashSet<StageKey>,
    count: u64,
}

#[derive(Default)]
struct StageTasks {
    running: HashMap<i64, TaskInfo>,
    ended: Vec<TaskRow>,
}

impl Tasks {
    pub fn start(&mut self, event: TaskStart) {
        let stage = self.stages.entry((event.stage, event.attempt)).or_default();
        stage.running.insert(event.info.id, event.info);
    }

    pub fn is_running(&self, stage: StageKey, task: i64) -> bool {
        self.stages.get(&stage).is_some_and(|stage| stage.running.contains_key(&task))
    }

    pub fn end(&mut self, event: TaskEnd) {
        let stage = self.stages.entry((event.stage, event.attempt)).or_default();
        stage.running.remove(&event.info.id);
        let error = event.reason.error();
        stage.ended.push(TaskRow { info: event.info, error, metrics: Some(event.metrics) });
    }

    /// Writes the tasks of a stage that ended. Tasks can still start after that when the scheduler
    /// was late to hear of it. Those wait for `finish`, so that no block is rewritten many times.
    pub fn write(&mut self, key: StageKey, writer: &mut Writer) -> Result<()> {
        let done = self.stages.get(&key).is_some_and(|stage| stage.running.is_empty());
        if !done || !self.written.insert(key) {
            return Ok(());
        }
        let stage = self.stages.remove(&key).unwrap_or_default();
        self.add(key, stage.ended, writer)
    }

    /// Writes the tasks that are left, with those still running. Returns the number of all tasks.
    pub fn finish(mut self, writer: &mut Writer) -> Result<u64> {
        let mut stages: Vec<_> = std::mem::take(&mut self.stages).into_iter().collect();
        stages.sort_unstable_by_key(|(key, _)| *key);
        for (key, mut stage) in stages {
            let running = stage.running.into_values();
            stage.ended.extend(running.map(|info| TaskRow { info, error: None, metrics: None }));
            self.add(key, stage.ended, writer)?;
        }
        Ok(self.count)
    }

    fn add(&mut self, key: StageKey, mut rows: Vec<TaskRow>, writer: &mut Writer) -> Result<()> {
        self.count += rows.len() as u64;
        rows.sort_unstable_by_key(|row| row.info.id);
        let columns = columns::build(&rows);
        let (a, b) = block_key(key);
        let block = match writer.read(BlockKind::Tasks, a, b)? {
            Some(old) => merge(&TaskBlock::parse(old)?, columns, TASK_ID)?,
            None => encode(rows.len(), &columns)?,
        };
        writer.replace(BlockKind::Tasks, a, b, &block)
    }
}
```

- [ ] **Step 4: Write the columns and the conversion**

One thread reads, all cores parse, and one thread applies the events in log order. They work at the same time, because applying is now a real part of the work.

`crates/replay/src/columns.rs`:

```rust
//! Turns task rows into the columns of a task block.
use crate::state::TaskRow;
use shs_format::columns::*;
use shs_format::tasks::{Column, StrBuilder};

type Number = (u32, fn(&TaskRow) -> i64);

const NUMBERS: [Number; 10] = [
    (TASK_ID, |t| t.info.id),
    (INDEX, |t| t.info.index.into()),
    (ATTEMPT, |t| t.info.attempt),
    (PARTITION, |t| t.info.partition),
    (LAUNCH, |t| t.info.launch),
    (FINISH, |t| t.info.finish),
    (RESULT_FETCH_START, |t| t.info.getting_result),
    (SPECULATIVE, |t| t.info.speculative.into()),
    (HAS_METRICS, |t| t.metrics.is_some().into()),
    (HAS_ERROR, |t| t.error.is_some().into()),
];

type Text = (u32, fn(&TaskRow) -> &str);

const TEXTS: [Text; 5] = [
    (EXECUTOR, |t| &t.info.executor),
    (HOST, |t| &t.info.host),
    (LOCALITY, |t| &t.info.locality),
    (STATUS, |t| t.info.status()),
    (ERROR, |t| t.error.as_deref().unwrap_or_default()),
];

pub fn build(tasks: &[TaskRow]) -> Vec<(u32, Column)> {
    let mut columns = Vec::with_capacity(NUMBERS.len() + TEXTS.len() + 1 + METRIC_COUNT);
    for (id, get) in NUMBERS {
        columns.push((id, Column::Int(tasks.iter().map(get).collect())));
    }
    for (id, get) in TEXTS {
        let mut text = StrBuilder::default();
        tasks.iter().for_each(|task| text.push(get(task)));
        columns.push((id, text.finish()));
    }
    columns.push((ACCUMULATORS, accumulators(tasks)));
    for metric in 0..METRIC_COUNT {
        let value = |t: &TaskRow| t.metrics.as_ref().map_or(0, |metrics| metrics.0[metric]);
        columns.push((METRICS + metric as u32, Column::Int(tasks.iter().map(value).collect())));
    }
    columns
}

fn accumulators(tasks: &[TaskRow]) -> Column {
    let mut text = StrBuilder::default();
    for task in tasks {
        match task.info.accumulables.user.as_slice() {
            [] => text.push(""),
            user => text.push(&serde_json::to_string(user).expect("plain fields")),
        }
    }
    text.finish()
}
```

`crates/replay/src/convert.rs`:

```rust
//! Reads a log once: chunks are parsed in parallel, then applied in log order.
use crate::events::{Event, parse};
use crate::log;
use crate::state::State;
use anyhow::{Context, Result};
use rayon::prelude::*;
use shs_format::container::Writer;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::{SyncSender, sync_channel};

const CHUNK_BYTES: usize = 4 << 20;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    pub bytes: u64,
    pub events: u64,
    pub tasks: u64,
}

/// Whole lines from one log file.
struct Chunk {
    path: Arc<PathBuf>,
    text: Vec<u8>,
}

/// A reader, the parsers and this thread each work ahead of the next, a few chunks at most.
pub fn convert(log_path: &Path, out_dir: &Path) -> Result<Stats> {
    let files = log::files(log_path)?;
    let mut state = State::new(Writer::create(out_dir)?, log::modified(&files)?);
    let mut stats = Stats::default();
    let threads = rayon::current_num_threads();
    let (send_chunk, chunks) = sync_channel::<Result<Chunk>>(threads);
    let (send_parsed, parsed) = sync_channel::<Result<Vec<Parsed>>>(1);

    std::thread::scope(|scope| -> Result<()> {
        scope.spawn(move || {
            for file in files {
                if let Err(error) = read_file(file, &send_chunk) {
                    // The receiver only goes away after its own error, which is reported instead.
                    let _ = send_chunk.send(Err(error));
                    return;
                }
            }
        });
        scope.spawn(move || {
            while let Ok(first) = chunks.recv() {
                // Chunks before a read error are still parsed, as they may have an earlier error.
                let (mut batch, mut failed) = (Vec::new(), None);
                for chunk in std::iter::once(first).chain(chunks.iter().take(threads - 1)) {
                    match chunk {
                        Ok(chunk) => batch.push(chunk),
                        Err(error) => {
                            failed = Some(error);
                            break;
                        }
                    }
                }
                let batch = batch.into_par_iter().map(parse_chunk).collect();
                if send_parsed.send(Ok(batch)).is_err() {
                    return;
                }
                if let Some(error) = failed {
                    let _ = send_parsed.send(Err(error));
                    return;
                }
            }
        });
        let parsed = parsed; // dropped on error, which stops the other two
        let (mut file, mut lines_before) = (Arc::new(PathBuf::new()), 0);
        for batch in &parsed {
            for chunk in batch? {
                if file != chunk.path {
                    (file, lines_before) = (chunk.path, 0);
                }
                let events = chunk.events.map_err(|error| {
                    let line = lines_before + chunk.lines + 1;
                    error.context(format!("{}, line {line}", file.display()))
                })?;
                lines_before += chunk.lines;
                stats.bytes += chunk.bytes;
                stats.events += events.len() as u64;
                for event in events {
                    state.apply(event)?;
                }
            }
        }
        Ok(())
    })?;
    stats.tasks = state.finish()?;
    Ok(stats)
}

fn read_file(path: PathBuf, send: &SyncSender<Result<Chunk>>) -> Result<()> {
    let path = Arc::new(path);
    let mut input = log::open(&path)?;
    let mut carry = Vec::new();
    loop {
        let mut text = Vec::with_capacity(CHUNK_BYTES + (64 << 10));
        let more = log::next_chunk(&mut *input, &mut carry, &mut text, CHUNK_BYTES)
            .with_context(|| format!("read {}", path.display()))?;
        if !more || send.send(Ok(Chunk { path: path.clone(), text })).is_err() {
            return Ok(());
        }
    }
}

struct Parsed {
    path: Arc<PathBuf>,
    bytes: u64,
    events: Result<Vec<Event>>,
    /// All lines, or how many come before the error.
    lines: usize,
}

fn parse_chunk(chunk: Chunk) -> Parsed {
    let mut lines = 0;
    let events = parse_lines(&chunk.text, &mut lines);
    Parsed { path: chunk.path, bytes: chunk.text.len() as u64, events, lines }
}

fn parse_lines(text: &[u8], lines: &mut usize) -> Result<Vec<Event>> {
    // Checked once here, so that the JSON parser needn't check each string.
    let text = std::str::from_utf8(text).inspect_err(|error| {
        *lines = text[..error.valid_up_to()].iter().filter(|&&byte| byte == b'\n').count();
    })?;
    let mut events = Vec::new();
    for line in text.lines() {
        if !line.is_empty() {
            events.extend(parse(line)?);
        }
        *lines += 1;
    }
    Ok(events)
}
```

- [ ] **Step 5: Run the tests**

Run: `cargo test -p shs-replay`
Expected: PASS, 28 tests

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "feat(replay): follow the rules of Spark's core listener"
```

### Task 4: REST API

**Files:**
- Create: `crates/api/Cargo.toml`, `crates/api/src/lib.rs`, `crates/api/src/library.rs`, `crates/api/src/app.rs`, `crates/api/src/stages.rs`, `crates/api/src/tasks.rs`, `crates/api/src/dates.rs`, `crates/api/src/query.rs`, `crates/api/src/quantiles.rs`, `crates/api/src/response.rs`
- Modify: `Cargo.toml`
- Test: `crates/api/tests/spark_results.rs`, `crates/api/tests/spark/`

**Interfaces:**
- Consumes: `convert::convert`; `Reader::{open, read, message}`; `TaskBlock`; the records and column numbers from task 1; `log::{files, modified}`.
- Produces: `Library::open(logs: &Path, store: &Path, report: impl FnMut(&str)) -> Result<Library>`, which converts what is not converted yet and reports logs it can't read; `Library::len`; `shs_api::get(library: &Library, path: &str, query: &str) -> Response`; `Response { status: u16, content_type: &'static str, body: Vec<u8> }`.

- [ ] **Step 1: Get Spark's test data**

```bash
git init -q /tmp/shs-spark
git -C /tmp/shs-spark fetch -q --depth 1 --filter=blob:none https://github.com/apache/spark.git 972cdf7a5657c5cae4f7042d4ee76d04c526fd86
git -C /tmp/shs-spark sparse-checkout set --no-cone /core/src/test/resources/spark-events /core/src/test/resources/HistoryServerExpectations
git -C /tmp/shs-spark checkout -q FETCH_HEAD
mkdir -p crates/api/tests/spark
cp -r /tmp/shs-spark/core/src/test/resources/spark-events crates/api/tests/spark/logs
cp -r /tmp/shs-spark/core/src/test/resources/HistoryServerExpectations crates/api/tests/spark/expected
```

Run: `ls crates/api/tests/spark/logs | wc -l; ls crates/api/tests/spark/expected | wc -l`
Expected: 20, then 61

The requests come from `HistoryServerSuite.scala`. Each saved file is named after its case, with every sign that is not a letter or digit replaced by `_`.

`crates/api/tests/spark/cases.txt`:

```text
application list json -> applications
completed app list json -> applications?status=completed
running app list json -> applications?status=running
minDate app list json -> applications?minDate=2015-02-10
maxDate app list json -> applications?maxDate=2015-02-10
maxDate2 app list json -> applications?maxDate=2015-02-03T16:42:40.000GMT
minEndDate app list json -> applications?minEndDate=2015-05-06T13:03:00.950GMT
maxEndDate app list json -> applications?maxEndDate=2015-05-06T13:03:00.950GMT
minEndDate and maxEndDate app list json -> applications?minEndDate=2015-03-16&maxEndDate=2015-05-06T13:03:00.950GMT
minDate and maxEndDate app list json -> applications?minDate=2015-03-16&maxEndDate=2015-05-06T13:03:00.950GMT
limit app list json -> applications?limit=3
one app json -> applications/local-1422981780767
one app multi-attempt json -> applications/local-1426533911241
one app with non-zero exit code json -> applications/local-1430917381536
job list json -> applications/local-1422981780767/jobs
job list from multi-attempt app json(1) -> applications/local-1426533911241/1/jobs
job list from multi-attempt app json(2) -> applications/local-1426533911241/2/jobs
one job json -> applications/local-1422981780767/jobs/0
succeeded job list json -> applications/local-1422981780767/jobs?status=succeeded
succeeded&failed job list json -> applications/local-1422981780767/jobs?status=succeeded&status=failed
executor list json -> applications/local-1422981780767/executors
executor list with executor metrics json -> applications/application_1553914137147_0018/executors
stage list json -> applications/local-1422981780767/stages
complete stage list json -> applications/local-1422981780767/stages?status=complete
failed stage list json -> applications/local-1422981780767/stages?status=failed
one stage json -> applications/local-1422981780767/stages/1
one stage json with details -> applications/local-1422981780767/stages/1?details=true&taskStatus=success
one stage attempt json -> applications/local-1422981780767/stages/1/0
one stage attempt json details with failed task -> applications/local-1422981780767/stages/1/0?details=true&taskStatus=failed
one stage json with partitionId -> applications/local-1642039451826/stages/2
stage task summary w shuffle write -> applications/local-1430917381534/stages/0/0/taskSummary
stage task summary w shuffle read -> applications/local-1430917381534/stages/1/0/taskSummary
stage task summary w/ custom quantiles -> applications/local-1430917381534/stages/0/0/taskSummary?quantiles=0.01,0.5,0.99
stage task list -> applications/local-1430917381534/stages/0/0/taskList
stage task list w/ offset & length -> applications/local-1430917381534/stages/0/0/taskList?offset=10&length=50
stage task list w/ sortBy -> applications/local-1430917381534/stages/0/0/taskList?sortBy=DECREASING_RUNTIME
stage task list w/ sortBy short names: -runtime -> applications/local-1430917381534/stages/0/0/taskList?sortBy=-runtime
stage task list w/ sortBy short names: runtime -> applications/local-1430917381534/stages/0/0/taskList?sortBy=runtime
stage task list w/ status -> applications/app-20161115172038-0000/stages/0/0/taskList?status=failed
stage task list w/ status & offset & length -> applications/local-1430917381534/stages/0/0/taskList?status=success&offset=1&length=2
stage task list w/ status & sortBy short names: runtime -> applications/local-1430917381534/stages/0/0/taskList?status=success&sortBy=runtime
stage task list with partitionId -> applications/local-1642039451826/stages/0/0/taskList
stage list with accumulable json -> applications/local-1426533911241/1/stages
stage with accumulable json -> applications/local-1426533911241/1/stages/0/0
stage task list from multi-attempt app json(1) -> applications/local-1426533911241/1/stages/0/0/taskList
stage task list from multi-attempt app json(2) -> applications/local-1426533911241/2/stages/0/0/taskList
excludeOnFailure for stage -> applications/app-20180109111548-0000/stages/0/0
excludeOnFailure node for stage -> applications/application_1516285256255_0012/stages/0/0
rdd list storage json -> applications/local-1422981780767/storage/rdd
executor node excludeOnFailure -> applications/app-20161116163331-0000/executors
executor node excludeOnFailure unexcluding -> applications/app-20161115172038-0000/executors
executor memory usage -> applications/app-20161116163331-0000/executors
executor resource information -> applications/application_1555004656427_0144/executors
multiple resource profiles -> applications/application_1578436911597_0052/environment
stage list with peak metrics -> applications/app-20200706201101-0003/stages
stage with peak metrics -> applications/app-20200706201101-0003/stages/2/0
stage with summaries -> applications/app-20200706201101-0003/stages/2/0?withSummaries=true
app environment -> applications/app-20161116163331-0000/environment
one rdd storage json -> applications/local-1422981780767/storage/rdd/0
miscellaneous process -> applications/application_1555004656427_0144/allmiscellaneousprocess
stage with speculation summary -> applications/application_1628109047826_1317105/stages/0/0/
```

`crates/api/tests/spark/README.md`:

```markdown
# Spark's test data

`logs` and `expected` are copies of `spark-events` and `HistoryServerExpectations` from Apache Spark, `branch-4.4` at commit `972cdf7a5657c5cae4f7042d4ee76d04c526fd86`, folder `core/src/test/resources`. They are under the Apache License 2.0, Copyright 2014 and onwards The Apache Software Foundation. `cases.txt` lists the requests from Spark's `HistoryServerSuite.scala`.
```

- [ ] **Step 2: Write the failing test**

`Cargo.toml`:

```toml
[workspace]
resolver = "3"
members = ["crates/format", "crates/replay", "crates/api"]

[workspace.package]
version = "0.1.0"
edition = "2024"
license = "Apache-2.0"

[workspace.dependencies]
anyhow = "1"
axum = { version = "0.8", default-features = false, features = ["http1", "tokio"] }
crc32c = "0.6"
form_urlencoded = "1"
percent-encoding = "2"
prost = "0.14"
prost-build = "0.14"
prost-types = "0.14"
protox = "0.9"
rayon = "1"
regex = "1"
serde = { version = "1", features = ["derive"] }
serde_json = { version = "1", features = ["raw_value"] }
tempfile = "3"
tokio = { version = "1", features = ["net", "rt-multi-thread"] }
zstd = "0.13"

[profile.release]
debug = 1
```

`crates/api/Cargo.toml`:

```toml
[package]
name = "shs-api"
version.workspace = true
edition.workspace = true
license.workspace = true

[dependencies]
anyhow.workspace = true
axum.workspace = true
form_urlencoded.workspace = true
percent-encoding.workspace = true
regex.workspace = true
serde.workspace = true
serde_json.workspace = true
shs-format = { path = "../format" }
shs-replay = { path = "../replay" }
tokio.workspace = true

[dev-dependencies]
tempfile.workspace = true
```

`crates/api/tests/spark_results.rs`:

```rust
//! Compares our answers with Spark's: the 61 that Spark's own history server test has, and ones
//! saved from a running Spark history server.
use serde_json::Value;
use shs_api::library::Library;
use std::path::{Path, PathBuf};

fn tests(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests").join(name)
}

fn open(logs: &str) -> (tempfile::TempDir, Library) {
    let store = tempfile::tempdir().unwrap();
    let mut problems = Vec::new();
    let library =
        Library::open(&tests(logs), store.path(), |text| problems.push(text.to_owned())).unwrap();
    assert!(problems.is_empty(), "{problems:#?}");
    (store, library)
}

/// Spark's test blanks the values that depend on where and when it runs.
fn blank(value: &mut Value) {
    match value {
        Value::Array(items) => items.iter_mut().for_each(blank),
        Value::Object(fields) => {
            for (name, value) in fields {
                match name.as_str() {
                    "lastUpdated" | "logSourceName" | "logSourceFullPath" => *value = "".into(),
                    "lastUpdatedEpoch" => *value = 0.into(),
                    _ => blank(value),
                }
            }
        }
        _ => {}
    }
}

/// Lists every place where two values differ.
fn diff(at: &str, expected: &Value, found: &Value, out: &mut Vec<String>) {
    match (expected, found) {
        (Value::Object(a), Value::Object(b)) => {
            for (name, value) in a {
                match b.get(name) {
                    Some(other) => diff(&format!("{at}.{name}"), value, other, out),
                    None => out.push(format!("{at}.{name}: missing, expected {value}")),
                }
            }
            for (name, value) in b.iter().filter(|(name, _)| !a.contains_key(*name)) {
                out.push(format!("{at}.{name}: not expected, found {value}"));
            }
        }
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
            for (i, (a, b)) in a.iter().zip(b).enumerate() {
                diff(&format!("{at}[{i}]"), a, b, out);
            }
        }
        (a, b) if a == b => {}
        (a, b) => out.push(format!("{at}: expected {a}, found {b}")),
    }
}

/// Compares our answer to one request, without the parts that depend on the machine.
fn check(library: &Library, request: &str, mut expected: Value) -> Result<(), String> {
    let (path, query) = request.split_once('?').unwrap_or((request, ""));
    let response = shs_api::get(library, &format!("/api/v1/{path}"), query);
    if response.status != 200 {
        let text = String::from_utf8_lossy(&response.body);
        return Err(format!("{request}: status {} {text}", response.status));
    }
    let mut found: Value = serde_json::from_slice(&response.body).unwrap();
    blank(&mut found);
    blank(&mut expected);
    let mut differences = Vec::new();
    diff("", &expected, &found, &mut differences);
    if differences.is_empty() {
        return Ok(());
    }
    let total = differences.len();
    differences.truncate(5);
    Err(format!("{request}: {total} differences\n  {}", differences.join("\n  ")))
}

fn assert_all_match(results: Vec<Result<(), String>>, count: usize) {
    assert_eq!(results.len(), count);
    let failures: Vec<_> = results.into_iter().filter_map(Result::err).collect();
    assert!(failures.is_empty(), "{} of {count} differ\n{}", failures.len(), failures.join("\n"));
}

#[test]
fn answers_match_what_spark_saved() {
    let (_store, library) = open("spark/logs");
    let cases = std::fs::read_to_string(tests("spark/cases.txt")).unwrap();
    let results = cases.lines().map(|line| {
        let (name, request) = line.split_once(" -> ").unwrap();
        let file = name.replace(|c: char| !c.is_ascii_alphanumeric(), "_");
        let expected = tests("spark/expected").join(format!("{file}_expectation.json"));
        check(&library, request, serde_json::from_slice(&std::fs::read(expected).unwrap()).unwrap())
    });
    assert_all_match(results.collect(), 61);
}

/// One log with what Spark's own logs lack, and the answers of a Spark 4.3.0 history server. It has
/// cached and dropped RDDs, failed, killed and speculative tasks, user accumulators, and executors
/// that were excluded or released.
#[test]
fn answers_match_a_spark_server_for_more_rules() {
    let (_store, library) = open("rules/logs");
    let answers = std::fs::read_to_string(tests("rules/answers.jsonl")).unwrap();
    let results = answers.lines().map(|line| {
        let saved: Value = serde_json::from_str(line).unwrap();
        check(&library, saved["request"].as_str().unwrap(), saved["answer"].clone())
    });
    assert_all_match(results.collect(), 59);
}

#[test]
fn bad_requests_get_sparks_answers() {
    let (_store, library) = open("spark/logs");
    for (path, query, status, message) in [
        ("applications/foobar", "", 404, "unknown app: foobar"),
        ("applications/local-1422981780767/stages/12345", "", 404, "unknown stage: 12345"),
        (
            "applications/local-1422981780767/stages/1/1",
            "",
            404,
            "unknown attempt for stage 1.  Found attempts: [0]",
        ),
        ("applications/local-1422981780767/stages/flimflam", "", 404, ""),
        (
            "applications/local-1430917381534/stages/0/0/taskSummary",
            "quantiles=foo,0.1",
            400,
            "Bad value for parameter \"quantiles\".  Expected a double, got \"foo\"",
        ),
        ("foobar", "", 404, ""),
        (
            "applications/local-1422981780767/jobs/x",
            "",
            404,
            "/api/v1/applications/local-1422981780767/jobs/x",
        ),
        (
            "applications/local-1422981780767/holdstatus",
            "",
            503,
            "Hold status not available through the history server.",
        ),
    ] {
        let response = shs_api::get(&library, &format!("/api/v1/{path}"), query);
        let text = String::from_utf8(response.body).unwrap();
        assert_eq!((response.status, text.as_str()), (status, message), "{path}");
    }
}

/// Spark reads these loosely. What it answers was checked on a Spark 4.3.0 server.
#[test]
fn unusual_requests_get_sparks_answers() {
    let (_store, library) = open("spark/logs");
    let ask = |request: &str| {
        let (path, query) = request.split_once('?').unwrap_or((request, ""));
        let response = shs_api::get(&library, &format!("/api/v1/{path}"), query);
        (response.status, serde_json::from_slice::<Value>(&response.body).unwrap_or_default())
    };
    let app = "applications/local-1422981780767";
    for (odd, usual) in [
        ("applications/local%2D1422981780767/jobs/0".to_owned(), format!("{app}/jobs/0")),
        ("applications?limit=&minDate=&maxDate=&minEndDate=".into(), "applications".into()),
        (
            format!("{app}/stages/0/0/taskList?offset=&length=&sortBy="),
            format!("{app}/stages/0/0/taskList"),
        ),
        (format!("{app}/stages/0?details="), format!("{app}/stages/0")),
        ("applications?status=completed&status=".into(), "applications?status=completed".into()),
    ] {
        assert_eq!(ask(&odd), ask(&usual), "{odd}");
        assert_eq!(ask(&odd).0, 200, "{odd}");
    }
    assert_eq!(ask("applications?status="), (200, serde_json::json!([])));
    let (status, summary) = ask(&format!("{app}/stages/0/0/taskSummary?quantiles=0.5f,Infinity"));
    assert_eq!((status, &summary["quantiles"]), (200, &serde_json::json!([0.5, "Infinity"])));
    assert_eq!(ask(&format!("{app}/stages/0/0/taskSummary?quantiles=nan")).0, 400);
}

/// Spark starts with the newest log, so the older of two copies is what it shows in the end.
#[test]
fn the_older_of_two_logs_of_one_attempt_is_shown() {
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    std::fs::create_dir(&logs).unwrap();
    let now = std::time::SystemTime::now();
    for (file, age, attempt) in [("a", 20, 1), ("b", 90, 1), ("c", 50, 2)] {
        let line = format!(
            r#"{{"Event":"SparkListenerApplicationStart","App Name":"{file}","App ID":"x y","Timestamp":1,"User":"u","App Attempt ID":"{attempt}"}}"#
        );
        std::fs::write(logs.join(file), line).unwrap();
        let log = std::fs::File::options().write(true).open(logs.join(file)).unwrap();
        log.set_modified(now - std::time::Duration::from_secs(age)).unwrap();
    }
    let library = Library::open(&logs, &dir.path().join("store"), |text| panic!("{text}")).unwrap();
    let response = shs_api::get(&library, "/api/v1/applications/x%20y", "");
    let app: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(app["name"], "b");
    // They started at the same time, so the one read last comes last.
    let attempts = app["attempts"].as_array().unwrap().iter();
    assert_eq!(attempts.map(|attempt| &attempt["attemptId"]).collect::<Vec<_>>(), ["2", "1"]);
}
```

- [ ] **Step 3: Run it to make sure it fails**

Run: `cargo test -p shs-api`
Expected: FAIL to compile, "cannot find module or crate `shs_api`"

- [ ] **Step 4: Write the parameters and errors**

Spark answers 404 for most parameters it can't read, and 400 for a bad date or quantile.

`crates/api/src/response.rs`:

```rust
//! What a request gives back.
use serde::Serialize;

#[derive(Debug, PartialEq)]
pub struct Response {
    pub status: u16,
    pub content_type: &'static str,
    pub body: Vec<u8>,
}

/// A request that can't be answered: its status and message.
#[derive(Debug)]
pub struct Failure(pub u16, pub String);

pub type Reply = Result<Response, Failure>;

pub fn json(value: &impl Serialize) -> Reply {
    let body = serde_json::to_vec(value).map_err(|error| Failure(500, error.to_string()))?;
    Ok(json_text(body))
}

/// An answer that is JSON already.
pub fn json_text(body: Vec<u8>) -> Response {
    Response { status: 200, content_type: "application/json", body }
}

pub fn not_found(message: impl Into<String>) -> Failure {
    Failure(404, message.into())
}

pub fn bad_request(message: impl Into<String>) -> Failure {
    Failure(400, message.into())
}

pub fn unavailable(message: impl Into<String>) -> Failure {
    Failure(503, message.into())
}

impl From<Failure> for Response {
    fn from(Failure(status, message): Failure) -> Self {
        Self { status, content_type: "text/plain", body: message.into_bytes() }
    }
}

/// A damaged file or the like.
impl From<anyhow::Error> for Failure {
    fn from(error: anyhow::Error) -> Self {
        Failure(500, format!("{error:#}"))
    }
}
```

`crates/api/src/query.rs`:

```rust
//! The query part of a request. A bad value gives 404, as in Spark's web framework.
use crate::response::{Failure, not_found};
use std::str::FromStr;

pub struct Query(Vec<(String, String)>);

impl Query {
    pub fn parse(text: &str) -> Self {
        Self(form_urlencoded::parse(text.as_bytes()).into_owned().collect())
    }

    pub fn first(&self, name: &str) -> Option<&str> {
        self.0.iter().find(|(key, _)| key == name).map(|(_, value)| value.as_str())
    }

    /// Like `first`, but an empty value counts as missing.
    pub fn given(&self, name: &str) -> Option<&str> {
        self.first(name).filter(|value| !value.is_empty())
    }

    pub fn flag(&self, name: &str, default: bool) -> bool {
        self.given(name).map_or(default, |value| value.eq_ignore_ascii_case("true"))
    }

    pub fn number<T: FromStr>(&self, name: &str) -> Result<Option<T>, Failure> {
        self.given(name).map(|value| value.parse().map_err(|_| not_found(""))).transpose()
    }

    /// Every value of a parameter that takes one of `allowed`, in any case. Gives them as in
    /// `allowed`. An empty value fits nothing.
    pub fn choices(
        &self,
        name: &str,
        allowed: &[&'static str],
    ) -> Result<Vec<&'static str>, Failure> {
        let values = self.0.iter().filter(|(key, _)| key == name);
        values
            .map(|(_, value)| {
                if value.is_empty() {
                    return Ok("");
                }
                let found = allowed.iter().find(|known| known.eq_ignore_ascii_case(value));
                found.copied().ok_or_else(|| not_found(""))
            })
            .collect()
    }
}
```

`crates/api/src/dates.rs`:

```rust
//! Reads the dates in a query, after Spark's `SimpleDateParam`. Java is lenient here: numbers can
//! have any length, too large ones roll over, and what follows a complete date is ignored.

const DAY: i64 = 86_400_000;

/// Accepts `2015-02-03T16:42:40.000GMT` and `2015-02-03`. Milliseconds since 1970.
pub fn parse(text: &str) -> Option<i64> {
    let mut rest = text;
    let year = number(&mut rest)?;
    let month = after(&mut rest, '-')?;
    let day = days(year, month)? + after(&mut rest, '-')? - 1;
    let day = day.checked_mul(DAY)?;
    // Like Spark, take only the day when the rest is not a time with a zone.
    Some(day.wrapping_add(time(rest).unwrap_or(0)))
}

/// Days from 1970 to the start of a month, after Howard Hinnant's `days_from_civil`.
fn days(year: i64, month: i64) -> Option<i64> {
    let months = year.checked_mul(12)? + month - 3; // counted from March
    let (year, shifted) = (months.div_euclid(12), months.rem_euclid(12));
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * shifted + 2) / 5;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    Some(era * 146_097 + day_of_era - 719_468)
}

/// `T16:42:40.000GMT`, in milliseconds since the start of the day in GMT.
fn time(mut rest: &str) -> Option<i64> {
    let hours = after(&mut rest, 'T')?;
    let minutes = hours * 60 + after(&mut rest, ':')?;
    let seconds = minutes * 60 + after(&mut rest, ':')?;
    let millis = seconds * 1000 + after(&mut rest, '.')?;
    Some(millis - zone(rest)?)
}

/// `+0100`, `GMT`, `GMT+1:00` or a common name, in milliseconds. Java knows more names. For those,
/// only the day counts here.
fn zone(text: &str) -> Option<i64> {
    let text = text.trim_start().to_ascii_uppercase();
    if text.starts_with(['+', '-']) {
        return offset(&text, text.get(1..3)?, text.get(3..5)?);
    }
    if let Some(rest) = text.strip_prefix("GMT") {
        let given = rest.strip_prefix(['+', '-']).and_then(|rest| rest.split_once(':'));
        let Some((hours, minutes)) = given else { return Some(0) };
        return offset(rest, hours, minutes.get(..2)?);
    }
    let names = [
        ("UTC", 0),
        ("EST", -5),
        ("EDT", -4),
        ("CST", -6),
        ("CDT", -5),
        ("MST", -7),
        ("MDT", -6),
        ("PST", -8),
        ("PDT", -7),
        ("CEST", 2),
        ("CET", 1),
    ];
    let named = names.iter().find(|(name, _)| text.starts_with(name));
    named.map(|(_, hours)| hours * 3_600_000)
}

fn offset(signed: &str, hours: &str, minutes: &str) -> Option<i64> {
    let digits = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit());
    if !digits(hours) || !digits(minutes) {
        return None;
    }
    let (hours, minutes): (i64, i64) = (hours.parse().ok()?, minutes.parse().ok()?);
    let size = (hours * 60 + minutes) * 60_000;
    let size = if signed.starts_with('-') { -size } else { size };
    (hours < 24 && minutes < 60).then_some(size)
}

/// The number that follows a sign.
fn after(rest: &mut &str, sign: char) -> Option<i64> {
    *rest = rest.strip_prefix(sign)?;
    number(rest)
}

fn number(rest: &mut &str) -> Option<i64> {
    let text = rest.trim_start_matches([' ', '\t']);
    let digits = text.strip_prefix('-').unwrap_or(text);
    let count = digits.bytes().take_while(u8::is_ascii_digit).count();
    let (number, after) = text.split_at(text.len() - digits.len() + count);
    *rest = after;
    // Java's own limit is higher, but no such date matters.
    number.parse().ok().filter(|_| count <= 9)
}

#[cfg(test)]
mod tests {
    use super::parse;

    #[test]
    fn reads_what_spark_reads() {
        for (text, expected) in [
            ("1970-01-01", Some(0)),
            ("2015-02-10", Some(1_423_526_400_000)),
            ("2015-02-03T16:42:40.000GMT", Some(1_422_981_760_000)),
            ("2015-02-03T16:42:40.123+0130", Some(1_422_976_360_123)),
            ("2015-02-03T16:42:40.000GMT-01:00", Some(1_422_985_360_000)),
            ("2015-02-03T16:42", Some(1_422_921_600_000)),
            ("3000-01-01", Some(32_503_680_000_000)),
            ("2015-02-03T16:42:40.000PST", Some(1_423_010_560_000)),
            ("2015-02-03T16:42:40.000 GMT", Some(1_422_981_760_000)),
            ("2015-02-03T16:42:40.0GMT", Some(1_422_981_760_000)),
            ("2015-02-03T16:42:40.000", Some(1_422_921_600_000)),
            ("2015-02-03T16:42:40.000 0100", Some(1_422_921_600_000)),
            ("2015-02-03T16:42:40.000+01:00", Some(1_422_921_600_000)),
            ("2015-02-03T16:42:40.000+2500", Some(1_422_921_600_000)),
            ("2015-02-03T16:42:40.000GMT+1:30", Some(1_422_976_360_000)),
            ("2015-02-03T16:42:40.000gmt", Some(1_422_981_760_000)),
            ("2015-02-03T16:42:40.000é", Some(1_422_921_600_000)),
            ("292278994-08-17T999999999:0:0.0GMT", Some(-9_219_772_036_884_351_616)),
            (" 2015-2-3x", Some(1_422_921_600_000)),
            ("2015-13-01", Some(1_451_606_400_000)),
            ("2015-02-30", Some(1_425_254_400_000)),
            ("2015-02", None),
            ("yesterday", None),
            ("", None),
        ] {
            assert_eq!(parse(text), expected, "{text}");
        }
    }
}
```

`crates/api/src/quantiles.rs`:

```rust
//! Quantiles, picked the way Spark picks them: no value in between, always one of the readings.
use crate::response::{Failure, bad_request};
use serde::{Serialize, Serializer};

/// Java writes `NaN` and the infinities as text, because JSON has no numbers for them.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Double(pub f64);

impl Serialize for Double {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            value if value.is_nan() => serializer.serialize_str("NaN"),
            f64::INFINITY => serializer.serialize_str("Infinity"),
            f64::NEG_INFINITY => serializer.serialize_str("-Infinity"),
            value => serializer.serialize_f64(value),
        }
    }
}

pub type Doubles = Vec<Double>;

/// Reads `0.25,0.5` and sorts it.
pub fn parse(text: &str) -> Result<Vec<f64>, Failure> {
    let mut quantiles = Vec::new();
    let parts = text.trim_end_matches(',');
    if parts.is_empty() && !text.is_empty() {
        return Ok(quantiles);
    }
    for part in parts.split(',') {
        let quantile = double(part.trim()).ok_or_else(|| {
            let message = "Bad value for parameter \"quantiles\".  Expected a double, got";
            bad_request(format!("{message} \"{part}\""))
        })?;
        quantiles.push(quantile);
    }
    quantiles.sort_by(f64::total_cmp);
    Ok(quantiles)
}

/// Reads a number as Java does, which takes a type letter and only these names.
fn double(text: &str) -> Option<f64> {
    match text.trim_start_matches(['+', '-']) {
        "NaN" | "Infinity" => text.parse().ok(),
        name if name.starts_with(|c: char| c.is_ascii_alphabetic()) => None,
        _ => text.strip_suffix(['f', 'F', 'd', 'D']).unwrap_or(text).parse().ok(),
    }
}

pub fn doubles(values: &[f64]) -> Doubles {
    values.iter().copied().map(Double).collect()
}

/// The positions to read in a sorted list of `count` values.
pub fn positions(quantiles: &[f64], count: usize) -> Vec<usize> {
    quantiles.iter().map(|q| ((q * count as f64) as usize).min(count - 1)).collect()
}

/// Sorts `values` and reads the positions. A position past the end gives `NaN`.
pub fn pick(mut values: Vec<i64>, positions: &[usize]) -> Doubles {
    values.sort_unstable();
    let value = |position: &usize| values.get(*position).map_or(f64::NAN, |value| *value as f64);
    positions.iter().map(value).map(Double).collect()
}
```

- [ ] **Step 5: Write the applications and their answers**

`crates/api/src/lib.rs`:

```rust
//! Spark's REST API over history files. `get` answers a request without any network, so tests can
//! call it directly.
mod app;
mod dates;
pub mod library;
mod quantiles;
mod query;
mod response;
mod stages;
mod tasks;

use library::Library;
use percent_encoding::percent_decode_str;
use query::Query;
pub use response::Response;
use response::{Reply, json, not_found};
use serde::Serialize;
use std::time::{SystemTime, UNIX_EPOCH};

/// The Spark version whose API this is: branch-4.4 at 972cdf7a.
const SPARK_VERSION: &str = "4.4.0-SNAPSHOT";

#[derive(Serialize)]
struct Version {
    spark: &'static str,
}

/// `path` starts after the host, such as `/api/v1/applications`.
pub fn get(library: &Library, path: &str, query: &str) -> Response {
    let query = Query::parse(query);
    route(library, path, &query).unwrap_or_else(Response::from)
}

fn route(library: &Library, path: &str, query: &Query) -> Reply {
    let raw: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    let decoded: Vec<_> =
        raw.iter().map(|part| percent_decode_str(part).decode_utf8_lossy()).collect();
    let segments: Vec<&str> = decoded.iter().map(|part| part.as_ref()).collect();
    let ["api", "v1", rest @ ..] = &segments[..] else { return Err(not_found("")) };
    match rest {
        ["version"] => json(&Version { spark: SPARK_VERSION }),
        ["applications"] => library.list(query),
        ["applications", id] => library.one(id),
        ["applications", id, tail @ ..] => {
            // An attempt ID comes before the page's name, and no page has a name like an ID.
            let (attempt, page) = match PAGES.contains(&raw[4]) {
                true => (None, tail),
                false => (Some(tail[0]), &tail[1..]),
            };
            if let (Some(attempt), []) = (attempt, page) {
                return library.one_attempt(id, attempt);
            }
            let app = library.attempt(id, attempt).ok_or_else(|| app::no_such_app(id, attempt))?;
            app::handle(app, page, path, query)
        }
        _ => Err(not_found("")),
    }
}

const PAGES: [&str; 9] = [
    "jobs",
    "stages",
    "executors",
    "allexecutors",
    "allmiscellaneousprocess",
    "storage",
    "environment",
    "holdstatus",
    "threads",
];

/// Milliseconds since 1970.
fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}
```

`crates/api/src/library.rs`:

```rust
//! The applications in a folder of event logs, and the history files made from them.
use crate::app::OpenApp;
use crate::dates;
use crate::query::Query;
use crate::response::{Failure, Reply, bad_request, json, not_found};
use anyhow::{Context, Result};
use serde::Serialize;
use shs_format::json::date;
use shs_format::proto::App;
use shs_replay::{convert::convert, log};
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Default)]
struct Application {
    name: String,
    /// The newest is first.
    attempts: Vec<OpenApp>,
}

pub struct Library {
    /// By application ID.
    apps: BTreeMap<String, Application>,
    log_dir: String,
}

impl Library {
    /// Converts the logs that are new or changed since the last time, then opens all of them.
    /// A log that can't be read is skipped, and `report` is told why.
    pub fn open(logs: &Path, store: &Path, mut report: impl FnMut(&str)) -> Result<Self> {
        let mut apps: BTreeMap<String, Application> = BTreeMap::new();
        let entries =
            std::fs::read_dir(logs).with_context(|| format!("open {}", logs.display()))?;
        let mut found = Vec::new();
        for entry in entries {
            let name = entry?.file_name();
            if name.to_string_lossy().starts_with(['.', '_']) {
                continue; // Spark skips hidden files too
            }
            match log::files(&logs.join(&name)).and_then(|files| log::modified(&files)) {
                Ok(modified) => found.push((Reverse(modified), name)),
                Err(error) => report(&format!("skipped {}: {error:#}", name.to_string_lossy())),
            }
        }
        // Spark starts with the newest log. When two have the same attempt, the last one stays, and
        // the last one also gives the application its name.
        found.sort();
        for (Reverse(modified), name) in found {
            match open_one(&logs.join(&name), &store.join(&name), modified) {
                Ok(app) => {
                    let entry = apps.entry(app.info.id.clone()).or_default();
                    entry.name = app.info.name.clone();
                    entry.attempts.retain(|other| other.info.attempt_id != app.info.attempt_id);
                    entry.attempts.push(app);
                    entry.attempts.sort_by_key(|app| Reverse(app.info.start_time));
                }
                Err(error) => report(&format!("skipped {}: {error:#}", name.to_string_lossy())),
            }
        }
        let log_dir = std::fs::canonicalize(logs)?.display().to_string();
        Ok(Self { apps, log_dir })
    }

    /// Spark finds an attempt only by its exact ID, and one without an ID only without one.
    pub fn attempt(&self, id: &str, attempt: Option<&str>) -> Option<&OpenApp> {
        self.apps.get(id)?.attempts.iter().find(|app| app.attempt() == attempt)
    }

    pub fn len(&self) -> usize {
        self.apps.len()
    }

    pub fn is_empty(&self) -> bool {
        self.apps.is_empty()
    }

    pub fn list(&self, query: &Query) -> Reply {
        let statuses = query.choices("status", &["COMPLETED", "RUNNING"])?;
        let started = (day(query, "minDate", "2010-01-01")?, day(query, "maxDate", "3000-01-01")?);
        let ended =
            (day(query, "minEndDate", "2010-01-01")?, day(query, "maxEndDate", "3000-01-01")?);
        let limit: Option<i32> = query.number("limit")?;
        let mut apps: Vec<_> = self.apps.iter().collect();
        apps.sort_by_key(|(id, app)| Reverse((app.attempts[0].info.end_time, *id)));
        let shown = apps.into_iter().filter(|(_, app)| {
            let attempts = &app.attempts;
            let running = !attempts[0].info.completed;
            let status = if running { "RUNNING" } else { "COMPLETED" };
            (statuses.is_empty() || statuses.contains(&status))
                && attempts.iter().any(|app| {
                    let end_fits = match running {
                        true => ended.1 > crate::now(),
                        false => (ended.0..=ended.1).contains(&app.info.end_time),
                    };
                    (started.0..=started.1).contains(&app.info.start_time) && end_fits
                })
        });
        let limit = limit.map_or(usize::MAX, |limit| limit.max(0) as usize);
        json(&shown.take(limit).map(|(_, app)| self.view(app)).collect::<Vec<_>>())
    }

    pub fn one(&self, id: &str) -> Reply {
        let app = self.apps.get(id);
        json(&self.view(app.ok_or_else(|| not_found(format!("unknown app: {id}")))?))
    }

    pub fn one_attempt(&self, id: &str, attempt: &str) -> Reply {
        let app = self.attempt(id, Some(attempt));
        let app = app.ok_or_else(|| not_found(format!("unknown app {id}, attempt {attempt}")))?;
        json(&self.attempt_view(&app.info))
    }

    fn view<'a>(&'a self, app: &'a Application) -> AppView<'a> {
        AppView {
            id: &app.attempts[0].info.id,
            name: &app.name,
            attempts: app.attempts.iter().map(|app| self.attempt_view(&app.info)).collect(),
        }
    }

    fn attempt_view<'a>(&'a self, app: &'a App) -> AttemptView<'a> {
        AttemptView {
            attempt_id: app.attempt_id.as_deref(),
            start_time: app.start_time,
            end_time: app.end_time,
            last_updated: app.last_updated,
            duration: app.duration,
            spark_user: &app.spark_user,
            completed: app.completed,
            app_spark_version: &app.app_spark_version,
            exit_code: app.exit_code,
            log_source_name: &self.log_dir,
            log_source_full_path: &self.log_dir,
            start_time_epoch: app.start_time,
            end_time_epoch: app.end_time,
            last_updated_epoch: app.last_updated,
        }
    }
}

fn open_one(log_path: &Path, dir: &Path, modified: i64) -> Result<OpenApp> {
    if let Ok(app) = OpenApp::open(dir)
        && app.info.log_modified == modified
    {
        return Ok(app);
    }
    convert(log_path, dir)?;
    OpenApp::open(dir)
}

fn day(query: &Query, name: &str, default: &str) -> Result<i64, Failure> {
    let text = query.given(name).unwrap_or(default);
    dates::parse(text).ok_or_else(|| bad_request(format!("Couldn't parse date: {text}")))
}

#[derive(Serialize)]
struct AppView<'a> {
    id: &'a str,
    name: &'a str,
    attempts: Vec<AttemptView<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AttemptView<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt_id: Option<&'a str>,
    #[serde(serialize_with = "date")]
    start_time: i64,
    #[serde(serialize_with = "date")]
    end_time: i64,
    #[serde(serialize_with = "date")]
    last_updated: i64,
    duration: i64,
    spark_user: &'a str,
    completed: bool,
    app_spark_version: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    exit_code: Option<i32>,
    log_source_name: &'a str,
    log_source_full_path: &'a str,
    start_time_epoch: i64,
    end_time_epoch: i64,
    last_updated_epoch: i64,
}
```

`crates/api/src/app.rs`:

```rust
//! One application's pages: everything under `/applications/<id>`, or `<id>/<attempt>`.
use crate::query::Query;
use crate::response::{Failure, Reply, bad_request, json, not_found, unavailable};
use crate::stages;
use crate::tasks::Logs;
use anyhow::{Context, Result};
use regex::Regex;
use serde::Serialize;
use shs_format::container::{BlockKind, Reader};
use shs_format::peaks;
use shs_format::proto::{
    App, Environment, ExecutorSummary, Executors, Jobs, Rdds, ResourceProfileInfo,
    ResourceProfiles, RuntimeInfo, StageData, StageDetail, Stages,
};
use shs_format::tasks::TaskBlock;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::LazyLock;

const JOB_STATUSES: [&str; 4] = ["RUNNING", "SUCCEEDED", "FAILED", "UNKNOWN"];
const DRIVER: &str = "driver";

/// An open history file.
pub struct OpenApp {
    pub info: App,
    reader: Reader,
}

impl OpenApp {
    pub fn open(dir: &Path) -> Result<Self> {
        let reader = Reader::open(dir)?;
        let info = reader.message(BlockKind::App, 0, 0)?.context("no application block")?;
        Ok(Self { info, reader })
    }

    pub fn stages(&self) -> Result<Vec<StageData>> {
        let stages: Option<Stages> = self.reader.message(BlockKind::Stages, 0, 0)?;
        Ok(stages.unwrap_or_default().stages)
    }

    pub fn stage_detail(&self, stage: i32, attempt: i32) -> Result<StageDetail> {
        let detail = self.reader.message(BlockKind::StageDetail, stage as u64, attempt as u64)?;
        Ok(detail.unwrap_or_default())
    }

    pub fn task_block(&self, stage: i32, attempt: i32) -> Result<Option<TaskBlock>> {
        let bytes = self.reader.read(BlockKind::Tasks, stage as u64, attempt as u64)?;
        bytes.map(TaskBlock::parse).transpose()
    }

    fn executors(&self) -> Result<Executors> {
        Ok(self.reader.message(BlockKind::Executors, 0, 0)?.unwrap_or_default())
    }

    pub fn executor_logs(&self) -> Result<Logs> {
        let executors = self.executors()?.executors.into_iter();
        Ok(executors.map(|executor| (executor.id, executor.executor_logs)).collect())
    }
}

/// `page` is the part of `path` that follows the application ID and attempt.
pub fn handle(app: &OpenApp, page: &[&str], path: &str, query: &Query) -> Reply {
    // Spark repeats a path that it doesn't know, but not below "stages".
    let unknown = || not_found(path);
    match page {
        ["jobs"] => jobs(app, query),
        ["jobs", id] => job(app, number(id).map_err(|_| unknown())?),
        ["stages"] => stages::list(app, query),
        ["stages", id] => stages::attempts(app, number(id)?, query),
        ["stages", id, attempt] => stages::attempt(app, number(id)?, number(attempt)?, query),
        ["stages", id, attempt, "taskSummary"] => {
            stages::task_summary(app, number(id)?, number(attempt)?, query)
        }
        ["stages", id, attempt, "taskList"] => {
            stages::task_list(app, number(id)?, number(attempt)?, query)
        }
        ["executors"] => executors(app, true),
        ["allexecutors"] => executors(app, false),
        ["allmiscellaneousprocess"] => json(&app.executors()?.processes),
        ["storage", "rdd"] => rdds(app),
        ["storage", "rdd", id] => rdd(app, number(id).map_err(|_| unknown())?),
        ["environment"] => environment(app),
        ["holdstatus"] => Err(unavailable("Hold status not available through the history server.")),
        ["executors", id, "threads"] => threads(id),
        ["threads"] => threads(query.first("executorId").unwrap_or_default()),
        ["stages", ..] => Err(not_found("")),
        _ => Err(unknown()),
    }
}

/// An ID in a path. Spark's web framework answers 404 when it is not a number.
fn number(text: &str) -> Result<i32, Failure> {
    let digits = text.bytes().all(|byte| byte.is_ascii_digit());
    text.parse().ok().filter(|_| digits).ok_or_else(|| not_found(""))
}

fn threads(executor: &str) -> Reply {
    if executor != DRIVER && !executor.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(bad_request("Invalid executorId: neither 'driver' nor number."));
    }
    Err(unavailable("Thread dumps not available through the history server."))
}

fn read_jobs(app: &OpenApp) -> Result<Jobs> {
    Ok(app.reader.message(BlockKind::Jobs, 0, 0)?.unwrap_or_default())
}

/// Newest first.
fn jobs(app: &OpenApp, query: &Query) -> Reply {
    let statuses = query.choices("status", &JOB_STATUSES)?;
    let mut jobs = read_jobs(app)?.jobs;
    jobs.reverse();
    jobs.retain(|job| statuses.is_empty() || statuses.contains(&job.status.as_str()));
    json(&jobs)
}

fn job(app: &OpenApp, id: i32) -> Reply {
    let job = read_jobs(app)?.jobs.into_iter().find(|job| job.job_id == id);
    json(&job.ok_or_else(|| not_found(format!("unknown job: {id}")))?)
}

/// Spark still writes the names from before 3.1 too.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ExecutorView {
    is_blacklisted: bool,
    blacklisted_in_stages: Vec<i32>,
    #[serde(flatten)]
    executor: ExecutorSummary,
}

fn executors(app: &OpenApp, active_only: bool) -> Reply {
    let mut executors = app.executors()?.executors;
    if active_only {
        // Spark reads its index of active executors backwards.
        executors.retain(|executor| executor.is_active);
        executors.reverse();
    }
    let view = |mut executor: ExecutorSummary| {
        if executor.id == DRIVER {
            show_app_as_driver(&app.info, &mut executor);
        }
        ExecutorView {
            is_blacklisted: executor.is_excluded,
            blacklisted_in_stages: executor.excluded_in_stages.clone(),
            executor,
        }
    };
    json(&executors.into_iter().map(view).collect::<Vec<_>>())
}

/// The driver's time is the application's, and its garbage collection comes from its peaks.
fn show_app_as_driver(app: &App, driver: &mut ExecutorSummary) {
    driver.total_duration = match app.end_time {
        0 => driver.total_duration,
        end if end < 0 => crate::now() - app.start_time,
        end => end - app.start_time,
    };
    if let Some(peaks) = &driver.peak_memory_metrics
        && let Some(position) = peaks::position(peaks::TOTAL_GC_TIME)
    {
        driver.total_gc_time = peaks.values[position];
    }
}

fn read_rdds(app: &OpenApp) -> Result<Rdds> {
    Ok(app.reader.message(BlockKind::Rdds, 0, 0)?.unwrap_or_default())
}

fn rdds(app: &OpenApp) -> Reply {
    let mut rdds = read_rdds(app)?.rdds;
    rdds.retain(|rdd| rdd.num_cached_partitions > 0);
    json(&rdds)
}

fn rdd(app: &OpenApp, id: i32) -> Reply {
    let rdd = read_rdds(app)?.rdds.into_iter().find(|rdd| rdd.id == id);
    json(&rdd.ok_or_else(|| not_found(format!("no rdd found w/ id {id}")))?)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EnvironmentView {
    runtime: RuntimeInfo,
    spark_properties: Vec<(String, String)>,
    hadoop_properties: Vec<(String, String)>,
    system_properties: Vec<(String, String)>,
    metrics_properties: Vec<(String, String)>,
    classpath_entries: Vec<(String, String)>,
    resource_profiles: Vec<ResourceProfileInfo>,
}

fn environment(app: &OpenApp) -> Reply {
    let environment: Option<Environment> = app.reader.message(BlockKind::Environment, 0, 0)?;
    // Spark gives the same answer as for an application it does not know.
    let environment = environment.ok_or_else(|| no_such_app(&app.info.id, app.attempt()))?;
    let profiles: Option<ResourceProfiles> =
        app.reader.message(BlockKind::ResourceProfiles, 0, 0)?;
    json(&EnvironmentView {
        runtime: environment.runtime.unwrap_or_default(),
        spark_properties: redact(environment.spark_properties),
        hadoop_properties: redact(environment.hadoop_properties),
        system_properties: redact(environment.system_properties),
        metrics_properties: redact(environment.metrics_properties),
        classpath_entries: environment.classpath_entries.into_iter().collect(),
        resource_profiles: profiles.unwrap_or_default().profiles,
    })
}

impl OpenApp {
    pub fn attempt(&self) -> Option<&str> {
        self.info.attempt_id.as_deref()
    }
}

pub fn no_such_app(id: &str, attempt: Option<&str>) -> Failure {
    let attempt = attempt.map(|attempt| format!("/{attempt}"));
    not_found(format!("no such app: {id}{}", attempt.unwrap_or_default()))
}

/// Hides values that look secret, by Spark's default for `spark.redaction.regex`.
fn redact(properties: BTreeMap<String, String>) -> Vec<(String, String)> {
    static SECRET: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new("(?i)secret|password|token|access[.]?key|credential").expect("a valid pattern")
    });
    let hide = |(key, value): (String, String)| {
        let secret = SECRET.is_match(&key) || SECRET.is_match(&value);
        (key, if secret { "*********(redacted)".into() } else { value })
    };
    properties.into_iter().map(hide).collect()
}
```

`crates/api/src/stages.rs`:

```rust
//! `/stages` and everything below it, after Spark's `StagesResource`.
use crate::app::OpenApp;
use crate::quantiles::{self, Double, Doubles, doubles, pick};
use crate::query::Query;
use crate::response::{Failure, Reply, json, json_text, not_found};
use crate::tasks::{Logs, STATUSES, Sort, TaskSummary, Tasks, TasksById};
use serde::Serialize;
use shs_format::peaks;
use shs_format::proto::{ExecutorStageSummary, SpeculationStageSummary, StageData, StageDetail};
use std::collections::BTreeMap;

const STAGE_STATUSES: [&str; 5] = ["ACTIVE", "COMPLETE", "FAILED", "PENDING", "SKIPPED"];

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StageView<'a> {
    #[serde(flatten)]
    stage: &'a StageData,
    #[serde(skip_serializing_if = "Option::is_none")]
    tasks: Option<TasksById<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    executor_summary: Option<BTreeMap<String, ExecutorView>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    speculation_summary: Option<SpeculationStageSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    task_metrics_distributions: Option<TaskSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    executor_metrics_distributions: Option<ExecutorDistributions>,
}

/// Spark still writes the names from before 3.1 too.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ExecutorView {
    is_blacklisted_for_stage: bool,
    #[serde(flatten)]
    summary: ExecutorStageSummary,
}

/// What a request wants to see of each stage.
struct Options {
    details: bool,
    summaries: bool,
    quantiles: Vec<f64>,
    task_statuses: Vec<&'static str>,
}

impl Options {
    fn parse(query: &Query, details: bool) -> Result<Self, Failure> {
        Ok(Self {
            details: query.flag("details", details),
            summaries: query.flag("withSummaries", false),
            quantiles: quantiles::parse(
                query.first("quantiles").unwrap_or("0.0,0.25,0.5,0.75,1.0"),
            )?,
            task_statuses: query.choices("taskStatus", &STATUSES)?,
        })
    }
}

pub fn list(app: &OpenApp, query: &Query) -> Reply {
    let options = Options::parse(query, false)?;
    let statuses = query.choices("status", &STAGE_STATUSES)?;
    let mut stages = app.stages()?;
    stages.reverse();
    stages.retain(|stage| statuses.is_empty() || statuses.contains(&stage.status.as_str()));
    if options.details && !options.task_statuses.is_empty() {
        stages.retain(|stage| options.task_statuses.iter().any(|status| has_task(stage, status)));
    }
    write_list(app, &stages, &options)
}

fn has_task(stage: &StageData, status: &str) -> bool {
    let known = stage.num_failed_tasks
        + stage.num_killed_tasks
        + stage.num_active_tasks
        + stage.num_complete_tasks;
    let count = match status {
        "FAILED" => stage.num_failed_tasks,
        "KILLED" => stage.num_killed_tasks,
        "RUNNING" => stage.num_active_tasks,
        "SUCCESS" => stage.num_complete_tasks,
        _ => stage.num_tasks - known,
    };
    count > 0
}

pub fn attempts(app: &OpenApp, id: i32, query: &Query) -> Reply {
    let options = Options::parse(query, true)?;
    let mut stages = app.stages()?;
    stages.retain(|stage| stage.stage_id == id);
    if stages.is_empty() {
        return Err(not_found(format!("unknown stage: {id}")));
    }
    write_list(app, &stages, &options)
}

pub fn attempt(app: &OpenApp, id: i32, attempt: i32, query: &Query) -> Reply {
    let options = Options::parse(query, true)?;
    let mut stages = app.stages()?;
    stages.retain(|stage| stage.stage_id == id);
    let found: Vec<_> = stages.iter().map(|stage| stage.attempt_id.to_string()).collect();
    stages.retain(|stage| stage.attempt_id == attempt);
    if stages.is_empty() {
        return Err(not_found(match found.is_empty() {
            true => format!("unknown stage: {id}"),
            false => {
                format!("unknown attempt for stage {id}.  Found attempts: [{}]", found.join(","))
            }
        }));
    }
    let mut body = Vec::new();
    write_stage(app, &stages[0], &options, &app.executor_logs()?, &mut body)?;
    Ok(json_text(body))
}

/// One stage at a time, because all tasks of an application can be a lot to hold.
fn write_list(app: &OpenApp, stages: &[StageData], options: &Options) -> Reply {
    let logs = app.executor_logs()?;
    let mut body = vec![b'['];
    for (position, stage) in stages.iter().enumerate() {
        if position > 0 {
            body.push(b',');
        }
        write_stage(app, stage, options, &logs, &mut body)?;
    }
    body.push(b']');
    Ok(json_text(body))
}

fn write_stage(
    app: &OpenApp,
    stage: &StageData,
    options: &Options,
    logs: &Logs,
    body: &mut Vec<u8>,
) -> Result<(), Failure> {
    let (mut detail, mut block) = (StageDetail::default(), None);
    if options.details || options.summaries {
        detail = app.stage_detail(stage.stage_id, stage.attempt_id)?;
        block = app.task_block(stage.stage_id, stage.attempt_id)?;
    }
    let tasks = Tasks::new(block.as_ref(), app.info.last_updated);
    let mut view = StageView {
        stage,
        tasks: None,
        executor_summary: None,
        speculation_summary: None,
        task_metrics_distributions: None,
        executor_metrics_distributions: None,
    };
    if options.summaries {
        view.task_metrics_distributions = tasks.summary(&options.quantiles)?;
        view.executor_metrics_distributions =
            ExecutorDistributions::new(&detail, &options.quantiles);
    }
    if options.details {
        let rows = tasks.page(Sort::Id, &options.task_statuses, 0, usize::MAX)?;
        view.tasks = Some(TasksById(tasks.view(rows, logs)?));
        let executors = detail.executors.into_iter().map(|(id, summary)| {
            let is_blacklisted_for_stage = summary.is_excluded_for_stage;
            (id, ExecutorView { is_blacklisted_for_stage, summary })
        });
        view.executor_summary = Some(executors.collect());
        view.speculation_summary = detail.speculation;
    }
    serde_json::to_writer(body, &view).map_err(|error| Failure(500, error.to_string()))
}

pub fn task_summary(app: &OpenApp, id: i32, attempt: i32, query: &Query) -> Reply {
    let quantiles =
        quantiles::parse(query.first("quantiles").unwrap_or("0.05,0.25,0.5,0.75,0.95"))?;
    let block = app.task_block(id, attempt)?;
    let summary = Tasks::new(block.as_ref(), app.info.last_updated).summary(&quantiles)?;
    match summary {
        Some(summary) => json(&summary),
        None => Err(not_found(format!("No tasks reported metrics for {id} / {attempt} yet."))),
    }
}

pub fn task_list(app: &OpenApp, id: i32, attempt: i32, query: &Query) -> Reply {
    let offset: i32 = query.number("offset")?.unwrap_or(0);
    let length: i32 = query.number("length")?.unwrap_or(20);
    let sort = match query.given("sortBy") {
        Some(name) => Sort::parse(name).ok_or_else(|| not_found(""))?,
        None => Sort::Id,
    };
    let statuses = query.choices("status", &STATUSES)?;
    let block = app.task_block(id, attempt)?;
    let logs = app.executor_logs()?;
    let tasks = Tasks::new(block.as_ref(), app.info.last_updated);
    let rows = tasks.page(sort, &statuses, offset.max(0) as usize, length.max(0) as usize)?;
    json(&tasks.view(rows, &logs)?)
}

/// Spark's `ExecutorMetricsDistributions`: each number's quantiles over the stage's executors.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ExecutorDistributions {
    quantiles: Doubles,
    task_time: Doubles,
    failed_tasks: Doubles,
    succeeded_tasks: Doubles,
    killed_tasks: Doubles,
    input_bytes: Doubles,
    input_records: Doubles,
    output_bytes: Doubles,
    output_records: Doubles,
    shuffle_read: Doubles,
    shuffle_read_records: Doubles,
    shuffle_write: Doubles,
    shuffle_write_records: Doubles,
    memory_bytes_spilled: Doubles,
    disk_bytes_spilled: Doubles,
    peak_memory_metrics: BTreeMap<&'static str, Doubles>,
}

impl ExecutorDistributions {
    fn new(detail: &StageDetail, quantiles: &[f64]) -> Option<Self> {
        if detail.executors.is_empty() {
            return None;
        }
        let choose = |values: Vec<i64>| match values.len() {
            0 => vec![Double(0.0); quantiles.len()],
            count => pick(values, &quantiles::positions(quantiles, count)),
        };
        let each = |value: fn(&ExecutorStageSummary) -> i64| {
            choose(detail.executors.values().map(value).collect())
        };
        let peaks = detail.executors.values().filter_map(|e| e.peak_memory_metrics.as_ref());
        let peak = |position: usize| choose(peaks.clone().map(|p| p.values[position]).collect());
        let names = peaks::NAMES.iter().enumerate();
        Some(Self {
            quantiles: doubles(quantiles),
            task_time: each(|e| e.task_time),
            failed_tasks: each(|e| e.failed_tasks.into()),
            succeeded_tasks: each(|e| e.succeeded_tasks.into()),
            killed_tasks: each(|e| e.killed_tasks.into()),
            input_bytes: each(|e| e.input_bytes),
            input_records: each(|e| e.input_records),
            output_bytes: each(|e| e.output_bytes),
            output_records: each(|e| e.output_records),
            shuffle_read: each(|e| e.shuffle_read),
            shuffle_read_records: each(|e| e.shuffle_read_records),
            shuffle_write: each(|e| e.shuffle_write),
            shuffle_write_records: each(|e| e.shuffle_write_records),
            memory_bytes_spilled: each(|e| e.memory_bytes_spilled),
            disk_bytes_spilled: each(|e| e.disk_bytes_spilled),
            peak_memory_metrics: names.map(|(position, name)| (*name, peak(position))).collect(),
        })
    }
}
```

`crates/api/src/tasks.rs`:

```rust
//! Task lists and summaries, read from a stage's task block.
use crate::quantiles::{Doubles, doubles, pick, positions};
use crate::response::Failure;
use anyhow::{Context, Result};
use serde::Serialize;
use serde::ser::{SerializeMap, Serializer};
use serde_json::value::RawValue;
use shs_format::columns::{self as c, METRIC_COUNT, metric as m};
use shs_format::json;
use shs_format::tasks::{Column, TaskBlock};
use std::collections::BTreeMap;

pub const STATUSES: [&str; 5] = ["RUNNING", "KILLED", "FAILED", "SUCCESS", "UNKNOWN"];

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Sort {
    Id,
    RunTime,
    RunTimeDescending,
}

impl Sort {
    pub fn parse(text: &str) -> Option<Self> {
        match text.to_ascii_lowercase().as_str() {
            "id" => Some(Self::Id),
            "runtime" | "increasing_runtime" => Some(Self::RunTime),
            "-runtime" | "decreasing_runtime" => Some(Self::RunTimeDescending),
            _ => None,
        }
    }
}

pub type Logs = BTreeMap<String, BTreeMap<String, String>>;

/// The numbers behind the pages of one stage.
pub struct Tasks<'a> {
    block: Option<&'a TaskBlock>,
    /// When the log last changed. A task still running then counts as running until this moment.
    log_modified: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskData<'a> {
    task_id: i64,
    index: i64,
    attempt: i64,
    partition_id: i64,
    launch_time: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    result_fetch_start: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration: Option<i64>,
    executor_id: &'a str,
    host: &'a str,
    status: &'a str,
    task_locality: &'a str,
    speculative: bool,
    accumulator_updates: &'a RawValue,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_message: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    task_metrics: Option<TaskMetrics>,
    executor_logs: &'a BTreeMap<String, String>,
    scheduler_delay: i64,
    getting_result_time: i64,
}

/// Task metrics in the shape of the REST API: numbers for one task, lists for a summary.
macro_rules! metric_groups {
    ($($name:ident { $($field:ident = $metric:expr),* $(,)? })*) => {$(
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct $name<T> { $($field: T),* }

        impl<T> $name<T> {
            fn new(get: &impl Fn(usize) -> T) -> Self {
                Self { $($field: get($metric)),* }
            }
        }
    )*};
}

metric_groups! {
    Input { bytes_read = m::INPUT_BYTES, records_read = m::INPUT_RECORDS }
    Output { bytes_written = m::OUTPUT_BYTES, records_written = m::OUTPUT_RECORDS }
    PushRead {
        corrupt_merged_block_chunks = m::CORRUPT_CHUNKS,
        merged_fetch_fallback_count = m::FETCH_FALLBACKS,
        remote_merged_blocks_fetched = m::MERGED_REMOTE_BLOCKS,
        local_merged_blocks_fetched = m::MERGED_LOCAL_BLOCKS,
        remote_merged_chunks_fetched = m::MERGED_REMOTE_CHUNKS,
        local_merged_chunks_fetched = m::MERGED_LOCAL_CHUNKS,
        remote_merged_bytes_read = m::MERGED_REMOTE_BYTES,
        local_merged_bytes_read = m::MERGED_LOCAL_BYTES,
        remote_merged_reqs_duration = m::MERGED_REMOTE_REQUESTS,
    }
    ReadCounts {
        remote_blocks_fetched = m::REMOTE_BLOCKS,
        local_blocks_fetched = m::LOCAL_BLOCKS,
        fetch_wait_time = m::FETCH_WAIT,
        remote_bytes_read = m::REMOTE_BYTES,
        remote_bytes_read_to_disk = m::REMOTE_BYTES_TO_DISK,
        remote_reqs_duration = m::REMOTE_REQUESTS,
    }
    Write {
        bytes_written = m::WRITE_BYTES,
        write_time = m::WRITE_TIME,
        records_written = m::WRITE_RECORDS,
    }
    WriteSummary {
        write_bytes = m::WRITE_BYTES,
        write_records = m::WRITE_RECORDS,
        write_time = m::WRITE_TIME,
    }
    Main {
        executor_deserialize_time = m::DESERIALIZE_TIME,
        executor_deserialize_cpu_time = m::DESERIALIZE_CPU_TIME,
        executor_run_time = m::RUN_TIME,
        executor_cpu_time = m::CPU_TIME,
        result_size = m::RESULT_SIZE,
        jvm_gc_time = m::GC_TIME,
        result_serialization_time = m::SERIALIZATION_TIME,
        memory_bytes_spilled = m::MEMORY_SPILLED,
        disk_bytes_spilled = m::DISK_SPILLED,
        peak_execution_memory = m::PEAK_MEMORY,
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TaskMetrics {
    #[serde(flatten)]
    main: Main<i64>,
    input_metrics: Input<i64>,
    output_metrics: Output<i64>,
    shuffle_read_metrics: ShuffleRead,
    shuffle_write_metrics: Write<i64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ShuffleRead {
    #[serde(flatten)]
    counts: ReadCounts<i64>,
    local_bytes_read: i64,
    records_read: i64,
    shuffle_push_read_metrics: PushRead<i64>,
}

impl TaskMetrics {
    fn new(get: &impl Fn(usize) -> i64) -> Self {
        Self {
            main: Main::new(get),
            input_metrics: Input::new(get),
            output_metrics: Output::new(get),
            shuffle_read_metrics: ShuffleRead {
                counts: ReadCounts::new(get),
                local_bytes_read: get(m::LOCAL_BYTES),
                records_read: get(m::READ_RECORDS),
                shuffle_push_read_metrics: PushRead::new(get),
            },
            shuffle_write_metrics: Write::new(get),
        }
    }
}

/// Spark's `TaskMetricDistributions`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskSummary {
    quantiles: Doubles,
    duration: Doubles,
    getting_result_time: Doubles,
    scheduler_delay: Doubles,
    #[serde(flatten)]
    main: Main<Doubles>,
    input_metrics: Input<Doubles>,
    output_metrics: Output<Doubles>,
    shuffle_read_metrics: ShuffleReadSummary,
    shuffle_write_metrics: WriteSummary<Doubles>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ShuffleReadSummary {
    read_bytes: Doubles,
    read_records: Doubles,
    total_blocks_fetched: Doubles,
    #[serde(flatten)]
    counts: ReadCounts<Doubles>,
    shuffle_push_read_metrics_dist: PushRead<Doubles>,
}

/// A decoded text column.
struct Texts {
    dict: Vec<String>,
    codes: Vec<i64>,
}

impl Texts {
    fn read(block: &TaskBlock, column: u32) -> Result<Self> {
        match block.column(column)? {
            Column::Str { dict, codes } => Ok(Self { dict, codes }),
            Column::Int(_) => anyhow::bail!("task column {column} is not text"),
        }
    }

    fn get(&self, row: usize) -> &str {
        &self.dict[self.codes[row] as usize]
    }
}

/// The times of a stage's tasks.
struct Times {
    launch: Vec<i64>,
    fetch_start: Vec<i64>,
    duration: Vec<i64>,
}

impl Times {
    fn read(block: &TaskBlock, log_modified: i64) -> Result<Self> {
        let launch = block.ints(c::LAUNCH)?;
        let end = block.ints(c::FINISH)?.into_iter();
        let end = end.map(|finish| if finish == 0 { log_modified } else { finish });
        let duration = end.zip(&launch).map(|(end, launch)| end - launch).collect();
        Ok(Self { launch, fetch_start: block.ints(c::RESULT_FETCH_START)?, duration })
    }

    fn getting_result(&self, row: usize) -> i64 {
        match (self.fetch_start[row], self.duration[row]) {
            (start, _) if start <= 0 => 0,
            (start, duration) if duration > 0 => self.launch[row] + duration - start,
            (start, _) => crate::now() - start,
        }
    }

    /// The part of the task's time that no other number explains.
    fn scheduler_delay(&self, row: usize, metric: &impl Fn(usize) -> i64) -> i64 {
        let known = metric(m::RUN_TIME) + metric(m::DESERIALIZE_TIME);
        let known = known + metric(m::SERIALIZATION_TIME) + self.getting_result(row);
        (self.duration[row] - known).max(0)
    }
}

impl<'a> Tasks<'a> {
    pub fn new(block: Option<&'a TaskBlock>, log_modified: i64) -> Self {
        Self { block, log_modified }
    }

    /// The rows of one page, in order.
    pub fn page(
        &self,
        sort: Sort,
        statuses: &[&str],
        offset: usize,
        length: usize,
    ) -> Result<Vec<usize>> {
        let Some(block) = self.block else { return Ok(Vec::new()) };
        let mut rows: Vec<usize> = (0..block.rows()).collect();
        if sort != Sort::Id {
            let keys = self.sort_keys(block)?;
            rows.sort_by_key(|row| keys[*row]);
        }
        if sort == Sort::RunTimeDescending {
            rows.reverse();
        }
        if !statuses.is_empty() {
            let status = Texts::read(block, c::STATUS)?;
            rows.retain(|row| statuses.contains(&status.get(*row)));
        }
        Ok(rows.into_iter().skip(offset).take(length).collect())
    }

    /// Spark sorts tasks that failed by `-time - 1`, so they come before all that succeeded.
    fn sort_keys(&self, block: &TaskBlock) -> Result<Vec<i64>> {
        let status = Texts::read(block, c::STATUS)?;
        let has_metrics = block.ints(c::HAS_METRICS)?;
        let mut times = block.ints(m::RUN_TIME as u32 + c::METRICS)?;
        for (row, time) in times.iter_mut().enumerate() {
            if has_metrics[row] == 0 {
                *time = -1;
            } else if status.get(row) != "SUCCESS" {
                *time = -*time - 1;
            }
        }
        Ok(times)
    }

    /// Writes the rows as a JSON list, or as an object by task ID.
    pub fn view(&self, rows: Vec<usize>, logs: &'a Logs) -> Result<TaskRows<'a>> {
        let Some(block) = self.block else { return Ok(TaskRows { rows, table: None }) };
        let mut metrics = Vec::with_capacity(METRIC_COUNT);
        for metric in 0..METRIC_COUNT as u32 {
            metrics.push(block.ints(c::METRICS + metric)?);
        }
        let accumulators = Texts::read(block, c::ACCUMULATORS)?;
        let parse = |text: &String| {
            let text = if text.is_empty() { "[]" } else { text };
            RawValue::from_string(text.to_owned()).context("bad accumulators")
        };
        let table = Table {
            id: block.ints(c::TASK_ID)?,
            index: block.ints(c::INDEX)?,
            attempt: block.ints(c::ATTEMPT)?,
            partition: block.ints(c::PARTITION)?,
            speculative: block.ints(c::SPECULATIVE)?,
            has_metrics: block.ints(c::HAS_METRICS)?,
            has_error: block.ints(c::HAS_ERROR)?,
            executor: Texts::read(block, c::EXECUTOR)?,
            host: Texts::read(block, c::HOST)?,
            locality: Texts::read(block, c::LOCALITY)?,
            status: Texts::read(block, c::STATUS)?,
            error: Texts::read(block, c::ERROR)?,
            accumulators: accumulators.dict.iter().map(parse).collect::<Result<_>>()?,
            accumulator_codes: accumulators.codes,
            times: Times::read(block, self.log_modified)?,
            metrics,
            logs,
            no_logs: BTreeMap::new(),
        };
        Ok(TaskRows { rows, table: Some(table) })
    }

    /// `None` when no task has metrics.
    pub fn summary(&self, quantiles: &[f64]) -> Result<Option<TaskSummary>, Failure> {
        let Some(block) = self.block else { return Ok(None) };
        let status = Texts::read(block, c::STATUS)?;
        let has_metrics = block.ints(c::HAS_METRICS)?;
        let mut metrics = Vec::with_capacity(METRIC_COUNT);
        for metric in 0..METRIC_COUNT as u32 {
            metrics.push(block.ints(c::METRICS + metric)?);
        }
        let times = Times::read(block, self.log_modified)?;
        // Times cover every task, but the metrics only those that succeeded.
        let measured: Vec<_> = (0..block.rows()).filter(|row| has_metrics[*row] == 1).collect();
        let good: Vec<_> =
            measured.iter().copied().filter(|row| status.get(*row) == "SUCCESS").collect();
        let count = good.iter().filter(|row| metrics[m::RUN_TIME][**row] >= 0).count();
        if count == 0 {
            return Ok(None);
        }
        let positions = positions(quantiles, count);
        let choose = |rows: &[usize], value: &dyn Fn(usize) -> i64| {
            let values = rows.iter().map(|row| value(*row)).filter(|value| *value >= 0);
            pick(values.collect(), &positions)
        };
        let all: Vec<_> = (0..block.rows()).collect();
        let metric = |metric: usize| choose(&good, &|row| metrics[metric][row]);
        let sum = |a: usize, b: usize| choose(&good, &|row| metrics[a][row] + metrics[b][row]);
        Ok(Some(TaskSummary {
            quantiles: doubles(quantiles),
            duration: choose(&all, &|row| times.duration[row]),
            getting_result_time: choose(&measured, &|row| times.getting_result(row)),
            scheduler_delay: choose(&measured, &|row| {
                times.scheduler_delay(row, &|metric| metrics[metric][row])
            }),
            main: Main::new(&metric),
            input_metrics: Input::new(&metric),
            output_metrics: Output::new(&metric),
            shuffle_read_metrics: ShuffleReadSummary {
                read_bytes: sum(m::LOCAL_BYTES, m::REMOTE_BYTES),
                read_records: metric(m::READ_RECORDS),
                total_blocks_fetched: sum(m::LOCAL_BLOCKS, m::REMOTE_BLOCKS),
                counts: ReadCounts::new(&metric),
                shuffle_push_read_metrics_dist: PushRead::new(&metric),
            },
            shuffle_write_metrics: WriteSummary::new(&metric),
        }))
    }
}

struct Table<'a> {
    id: Vec<i64>,
    index: Vec<i64>,
    attempt: Vec<i64>,
    partition: Vec<i64>,
    speculative: Vec<i64>,
    has_metrics: Vec<i64>,
    has_error: Vec<i64>,
    executor: Texts,
    host: Texts,
    locality: Texts,
    status: Texts,
    error: Texts,
    accumulators: Vec<Box<RawValue>>,
    accumulator_codes: Vec<i64>,
    times: Times,
    metrics: Vec<Vec<i64>>,
    logs: &'a Logs,
    no_logs: BTreeMap<String, String>,
}

impl Table<'_> {
    fn task(&self, row: usize) -> TaskData<'_> {
        let metric = |metric: usize| self.metrics[metric][row];
        let times = &self.times;
        let status = self.status.get(row);
        let finished = matches!(status, "FAILED" | "KILLED" | "SUCCESS");
        let duration = Some(times.duration[row]).filter(|duration| *duration > 0);
        let has_metrics = self.has_metrics[row] == 1;
        let fetch_start = Some(times.fetch_start[row]).filter(|start| *start > 0);
        let executor = self.executor.get(row);
        TaskData {
            task_id: self.id[row],
            index: self.index[row],
            attempt: self.attempt[row],
            partition_id: self.partition[row],
            launch_time: json::format_date(times.launch[row]),
            result_fetch_start: fetch_start.map(json::format_date),
            duration,
            executor_id: executor,
            host: self.host.get(row),
            status,
            task_locality: self.locality.get(row),
            speculative: self.speculative[row] == 1,
            accumulator_updates: &self.accumulators[self.accumulator_codes[row] as usize],
            error_message: (self.has_error[row] == 1).then(|| self.error.get(row)),
            task_metrics: has_metrics.then(|| TaskMetrics::new(&metric)),
            executor_logs: self.logs.get(executor).unwrap_or(&self.no_logs),
            scheduler_delay: match finished && has_metrics && duration.is_some() {
                true => times.scheduler_delay(row, &metric),
                false => 0,
            },
            getting_result_time: times.getting_result(row),
        }
    }
}

pub struct TaskRows<'a> {
    rows: Vec<usize>,
    table: Option<Table<'a>>,
}

impl TaskRows<'_> {
    fn tasks(&self) -> impl Iterator<Item = TaskData<'_>> {
        self.table.iter().flat_map(|table| self.rows.iter().map(|row| table.task(*row)))
    }
}

impl Serialize for TaskRows<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.tasks())
    }
}

/// The same rows as an object by task ID, for a stage's details.
pub struct TasksById<'a>(pub TaskRows<'a>);

impl Serialize for TasksById<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        for task in self.0.tasks() {
            map.serialize_entry(&task.task_id, &task)?;
        }
        map.end()
    }
}
```

- [ ] **Step 6: Run the tests**

Run: `cargo test -p shs-api`
Expected: PASS, 6 tests. One compares Spark's 61 saved answers, another the 59 in `tests/rules`

- [ ] **Step 7: Make sure that the comparison can fail**

Change `"jobId" : 0` to `"jobId" : 9` in `crates/api/tests/spark/expected/one_job_json_expectation.json`, run the test again, and check that it reports "1 of 61 differ". Then undo the change with a fresh copy from `/tmp/shs-spark`.

- [ ] **Step 8: Commit**

```bash
git add -A && git commit -m "feat(api): answer Spark's REST API from history files"
```

### Task 5: `shs serve`

**Files:**
- Create: `crates/api/src/server.rs`
- Modify: `Cargo.toml`, `crates/api/src/lib.rs`, `crates/cli/Cargo.toml`, `crates/cli/src/main.rs`

**Interfaces:**
- Consumes: `Library::open`, `Library::len`, `shs_api::get` from task 4.
- Produces: `server::serve(listener: tokio::net::TcpListener, library: Library) -> Result<()>`; the command `shs serve <folder of event logs> <folder for history files> [address]`, by default on `127.0.0.1:18080`.

- [ ] **Step 1: Write the server**

`crates/api/src/server.rs`:

```rust
//! The HTTP side of the server.
use crate::library::Library;
use anyhow::{Context, Result};
use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, Uri, header};
use axum::response::IntoResponse;
use std::sync::Arc;
use tokio::net::TcpListener;

/// Serves until the process ends.
pub async fn serve(listener: TcpListener, library: Library) -> Result<()> {
    let router = Router::new().fallback(axum::routing::get(answer)).with_state(Arc::new(library));
    axum::serve(listener, router).await.context("serve")
}

async fn answer(State(library): State<Arc<Library>>, uri: Uri) -> impl IntoResponse {
    let work = move || crate::get(&library, uri.path(), uri.query().unwrap_or_default());
    // Reading a large stage takes a while, so it must not hold up other requests.
    match tokio::task::spawn_blocking(work).await {
        Ok(response) => {
            let status = StatusCode::from_u16(response.status).expect("a valid status");
            (status, [(header::CONTENT_TYPE, response.content_type)], response.body)
        }
        Err(_) => {
            (StatusCode::INTERNAL_SERVER_ERROR, [(header::CONTENT_TYPE, "text/plain")], vec![])
        }
    }
}
```

`crates/api/src/lib.rs`:

```rust
//! Spark's REST API over history files. `get` answers a request without any network, so tests can
//! call it directly.
mod app;
mod dates;
pub mod library;
mod quantiles;
mod query;
mod response;
pub mod server;
mod stages;
mod tasks;

use library::Library;
use percent_encoding::percent_decode_str;
use query::Query;
pub use response::Response;
use response::{Reply, json, not_found};
use serde::Serialize;
use std::time::{SystemTime, UNIX_EPOCH};

/// The Spark version whose API this is: branch-4.4 at 972cdf7a.
const SPARK_VERSION: &str = "4.4.0-SNAPSHOT";

#[derive(Serialize)]
struct Version {
    spark: &'static str,
}

/// `path` starts after the host, such as `/api/v1/applications`.
pub fn get(library: &Library, path: &str, query: &str) -> Response {
    let query = Query::parse(query);
    route(library, path, &query).unwrap_or_else(Response::from)
}

fn route(library: &Library, path: &str, query: &Query) -> Reply {
    let raw: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    let decoded: Vec<_> =
        raw.iter().map(|part| percent_decode_str(part).decode_utf8_lossy()).collect();
    let segments: Vec<&str> = decoded.iter().map(|part| part.as_ref()).collect();
    let ["api", "v1", rest @ ..] = &segments[..] else { return Err(not_found("")) };
    match rest {
        ["version"] => json(&Version { spark: SPARK_VERSION }),
        ["applications"] => library.list(query),
        ["applications", id] => library.one(id),
        ["applications", id, tail @ ..] => {
            // An attempt ID comes before the page's name, and no page has a name like an ID.
            let (attempt, page) = match PAGES.contains(&raw[4]) {
                true => (None, tail),
                false => (Some(tail[0]), &tail[1..]),
            };
            if let (Some(attempt), []) = (attempt, page) {
                return library.one_attempt(id, attempt);
            }
            let app = library.attempt(id, attempt).ok_or_else(|| app::no_such_app(id, attempt))?;
            app::handle(app, page, path, query)
        }
        _ => Err(not_found("")),
    }
}

const PAGES: [&str; 9] = [
    "jobs",
    "stages",
    "executors",
    "allexecutors",
    "allmiscellaneousprocess",
    "storage",
    "environment",
    "holdstatus",
    "threads",
];

/// Milliseconds since 1970.
fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}
```

- [ ] **Step 2: Write the commands**

`Cargo.toml`:

```toml
[workspace]
resolver = "3"
members = ["crates/format", "crates/replay", "crates/api", "crates/cli"]

[workspace.package]
version = "0.1.0"
edition = "2024"
license = "Apache-2.0"

[workspace.dependencies]
anyhow = "1"
axum = { version = "0.8", default-features = false, features = ["http1", "tokio"] }
crc32c = "0.6"
form_urlencoded = "1"
percent-encoding = "2"
prost = "0.14"
prost-build = "0.14"
prost-types = "0.14"
protox = "0.9"
rayon = "1"
regex = "1"
serde = { version = "1", features = ["derive"] }
serde_json = { version = "1", features = ["raw_value"] }
tempfile = "3"
tokio = { version = "1", features = ["net", "rt-multi-thread"] }
zstd = "0.13"

[profile.release]
debug = 1
```

`crates/cli/Cargo.toml`:

```toml
[package]
name = "shs"
version.workspace = true
edition.workspace = true
license.workspace = true

[dependencies]
anyhow.workspace = true
shs-api = { path = "../api" }
shs-format = { path = "../format" }
shs-replay = { path = "../replay" }
tokio.workspace = true
```

`crates/cli/src/main.rs`:

```rust
use anyhow::{Context, Result, bail, ensure};
use shs_api::library::Library;
use shs_format::columns::{METRICS, TASK_ID, metric};
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::{App, Stages};
use shs_format::tasks::TaskBlock;
use shs_replay::convert::convert;
use std::path::Path;
use std::time::Instant;

const USAGE: &str = "usage:
  shs convert <event log> <output folder>
  shs bench <output folder>
  shs serve <folder of event logs> <folder for history files> [address, 127.0.0.1:18080]";

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["convert", log, out] => run_convert(Path::new(log), Path::new(out)),
        ["bench", dir] => run_bench(Path::new(dir)),
        ["serve", logs, store] => run_serve(Path::new(logs), Path::new(store), "127.0.0.1:18080"),
        ["serve", logs, store, address] => run_serve(Path::new(logs), Path::new(store), address),
        _ => bail!("{USAGE}"),
    }
}

fn run_convert(log: &Path, out: &Path) -> Result<()> {
    let start = Instant::now();
    let stats = convert(log, out)?;
    let seconds = start.elapsed().as_secs_f64();
    let size = std::fs::metadata(out.join("app.shs"))?.len() as f64;
    println!(
        "{} tasks, {} events, {:.2} GB of JSON",
        stats.tasks,
        stats.events,
        stats.bytes as f64 / 1e9
    );
    println!("converted in {seconds:.1} s ({:.0} MB/s)", stats.bytes as f64 / 1e6 / seconds);
    println!("app.shs is {:.1} MB", size / 1e6);
    Ok(())
}

/// Times what a page needs: opening the job, then one sorted page of its largest stage.
fn run_bench(dir: &Path) -> Result<()> {
    let start = Instant::now();
    let reader = Reader::open(dir)?;
    let app: App = reader.message(BlockKind::App, 0, 0)?.context("no application block")?;
    let stages: Stages = reader.message(BlockKind::Stages, 0, 0)?.context("no stages block")?;
    let open = start.elapsed().as_secs_f64() * 1e3;
    println!("open {}: {open:.1} ms ({} stages)", app.id, stages.stages.len());

    let stage = stages.stages.iter().max_by_key(|s| s.num_complete_tasks).context("no stages")?;
    let start = Instant::now();
    let (id, attempt) = (stage.stage_id as u64, stage.attempt_id as u64);
    let bytes = reader.read(BlockKind::Tasks, id, attempt)?.context("no tasks")?;
    let block = TaskBlock::parse(bytes)?;
    ensure!(block.rows() > 0, "the largest stage has no tasks");
    let rows = block.page(METRICS + metric::GC_TIME as u32, TASK_ID, true, 0, 20)?;
    for column in block.column_ids() {
        std::hint::black_box((block.column(column)?, &rows));
    }
    let page = start.elapsed().as_secs_f64() * 1e3;
    println!("sorted page of {} tasks: {page:.1} ms", block.rows());
    Ok(())
}

fn run_serve(logs: &Path, store: &Path, address: &str) -> Result<()> {
    let start = Instant::now();
    let library = Library::open(logs, store, |problem| eprintln!("{problem}"))?;
    let seconds = start.elapsed().as_secs_f64();
    println!("{} applications ready in {seconds:.1} s", library.len());
    tokio::runtime::Runtime::new()?.block_on(async {
        let listener = tokio::net::TcpListener::bind(address).await?;
        println!("listening on http://{}/api/v1", listener.local_addr()?);
        shs_api::server::serve(listener, library).await
    })
}
```

- [ ] **Step 3: Check the whole workspace**

Run: `cargo clippy --workspace --all-targets -- -D warnings`
Expected: PASS

Run: `cargo test --workspace`
Expected: PASS, 48 tests

- [ ] **Step 4: Ask the server something**

```bash
cargo build --release
./target/release/shs serve crates/api/tests/spark/logs /tmp/shs-store 127.0.0.1:18081 & SERVER=$!
sleep 3
curl -s http://127.0.0.1:18081/api/v1/applications/local-1422981780767/jobs/0; echo
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:18081/api/v1/applications/nothing
kill $SERVER
```

Expected: "18 applications ready", a job with `"jobId":0`, then 404

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(cli): serve Spark's REST API"
```

### Task 6: Comparison with a running Spark server, and speed

**Files:**
- Create: `tools/compare_api.py`, `tools/record_api.py`, `tools/rules_log.py`, `tools/order_log.py`
- Modify: `README.md`, `bench/README.md`, `bench/wide_log.py`

**Interfaces:**
- Consumes: `shs serve`, `shs convert`, `shs bench`; the logs in `crates/api/tests`; the log generators in `bench/` from plan 1.
- Produces: `compare_api.py SPARK_URL OUR_URL`, which exits with 1 when anything differs.

- [ ] **Step 1: Add the tools**

`rules_log.py` runs real Spark jobs, and `order_log.py` writes a log by hand. The two logs in `crates/api/tests/rules` came from them.

`tools/compare_api.py`:

```python
"""Asks two history servers for everything in Spark's REST API and lists each difference.
Usage: compare_api.py SPARK_URL OUR_URL, such as http://127.0.0.1:18080 http://127.0.0.1:18081"""
import collections
import json
import sys
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

spark, ours = (url.rstrip("/") + "/api/v1/" for url in sys.argv[1:3])
QUANTILES = "quantiles=0.0,0.01,0.33,0.5,0.99,1.0"


def get(url):
    try:
        with urllib.request.urlopen(url, timeout=60) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode(errors="replace")


def differences(at, a, b):
    if type(a) is dict and type(b) is dict:
        for key in sorted(a.keys() | b.keys()):
            if key not in b:
                yield f"{at}.{key}", a[key], "(missing)"
            elif key not in a:
                yield f"{at}.{key}", "(missing)", b[key]
            else:
                yield from differences(f"{at}.{key}", a[key], b[key])
    elif type(a) is list and type(b) is list and len(a) == len(b):
        for index, pair in enumerate(zip(a, b)):
            yield from differences(f"{at}[{index}]", *pair)
    elif type(a) is not type(b) or a != b:
        yield at, a, b


def stage_paths(base, stage):
    one = f"{base}/stages/{stage['stageId']}"
    attempt = f"{one}/{stage['attemptId']}"
    yield from (one, f"{one}?details=false", f"{one}?withSummaries=true&{QUANTILES}", attempt)
    yield from (f"{one}?taskStatus={status}" for status in ("failed", "running", "unknown"))
    yield f"{attempt}?withSummaries=true&details=false"
    yield from (f"{attempt}/taskSummary", f"{attempt}/taskSummary?{QUANTILES}")
    yield f"{attempt}/taskList"
    yield f"{attempt}/taskList?length=100000"
    for sort in ("ID", "runtime", "-runtime", "DECREASING_RUNTIME"):
        for status in ("", "&status=failed", "&status=success&status=killed"):
            yield f"{attempt}/taskList?sortBy={sort}{status}"
            yield f"{attempt}/taskList?sortBy={sort}{status}&offset=3&length=5"


def app_paths(app, attempt):
    base = f"applications/{app['id']}"
    if "attemptId" in attempt:
        base += f"/{attempt['attemptId']}"
        yield base
    pages = "jobs stages executors allexecutors allmiscellaneousprocess storage/rdd environment holdstatus"
    yield from (f"{base}/{page}" for page in pages.split())
    yield from (f"{base}/jobs?status={status}" for status in ("running", "succeeded", "failed", "nonsense"))
    for status in ("active", "complete", "failed", "pending", "skipped", "nonsense"):
        yield f"{base}/stages?status={status}"
    yield f"{base}/stages?details=true"
    yield f"{base}/stages?details=true&taskStatus=failed&withSummaries=true"
    yield from (f"{base}/jobs/999999", f"{base}/stages/999999", f"{base}/storage/rdd/999999")
    yield from (f"{base}/jobs/x", f"{base}/storage/rdd/x", f"{base}/stages/x", f"{base}/stages/0/0/x", f"{base}/jobs/0/x", f"{base}/nonsense", f"{base}/executors/1/threads", f"{base}/executors/x/threads")
    yield from (f"{base}/jobs/{job['jobId']}" for job in get(f"{spark}{base}/jobs")[1])
    for stage in get(f"{spark}{base}/stages")[1]:
        yield from stage_paths(base, stage)
    for rdd in range(60):
        yield f"{base}/storage/rdd/{rdd}"


def all_paths():
    yield from ("applications", "applications?status=running", "applications?limit=2", "applications/nonsense")
    yield from (f"applications?{name}=2018-01-09" for name in ("minDate", "maxDate", "minEndDate", "maxEndDate"))
    yield "applications?minDate=yesterday"
    for app in get(f"{spark}applications")[1]:
        yield f"applications/{app['id']}"
        yield from (f"applications/{app['id']}/{page}" for page in ("jobs", "77"))
        for attempt in app["attempts"]:
            yield from app_paths(app, attempt)


def compare(path):
    (a, a_body), (b, b_body) = get(spark + path), get(ours + path)
    if a != b:
        return path, [("status", a, b)]
    if a == 404 and a_body.startswith("<html"):
        return path, []  # the web framework's own page
    return path, list(differences("", a_body, b_body))


paths = list(dict.fromkeys(all_paths()))
with ThreadPoolExecutor(4) as pool:
    results = list(pool.map(compare, paths))
bad = [(path, found) for path, found in results if found]
for path, found in bad:
    print(f"{path}: {len(found)} differences")
    for at, a, b in found[:4]:
        print(f"  {at or 'whole answer'}\n    Spark: {str(a)[:160]}\n    ours:  {str(b)[:160]}")
fields = collections.Counter(at.rsplit(".", 1)[-1] for _, found in bad for at, _, _ in found)
print(f"{len(paths)} requests, {len(bad)} with differences", dict(fields.most_common(20)))
sys.exit(bool(bad))
```

`tools/record_api.py`:

```python
"""Saves a Spark history server's answers about one application, one request per line.
Adds to the file. Usage: record_api.py SPARK_URL APP_ID OUT_FILE"""
import json
import sys
import urllib.error
import urllib.request

url, app, out = sys.argv[1:4]
base = f"applications/{app}"


def get(path):
    with urllib.request.urlopen(f"{url.rstrip('/')}/api/v1/{path}", timeout=60) as response:
        return json.loads(response.read())


paths = [base, f"{base}/stages?details=true&withSummaries=true&taskStatus=failed"]
pages = "jobs stages executors allexecutors storage/rdd environment"
paths += [f"{base}/{page}" for page in pages.split()]
paths += [f"{base}/storage/rdd/{rdd['id']}" for rdd in get(f"{base}/storage/rdd")]
for stage in get(f"{base}/stages"):
    if stage["status"] == "SKIPPED":
        continue
    attempt = f"{base}/stages/{stage['stageId']}/{stage['attemptId']}"
    paths += [f"{attempt}?details=false", f"{attempt}/taskSummary"]
    paths += [f"{attempt}/taskList?length=100&sortBy=-runtime"]
count = 0
with open(out, "a") as file:
    for path in paths:
        try:
            answer = get(path)
        except urllib.error.HTTPError:  # a stage without a successful task has no summary
            continue
        file.write(json.dumps({"request": path, "answer": answer}, separators=(",", ":")) + "\n")
        count += 1
print(f"{count} answers")
```

`tools/rules_log.py`:

```python
"""Runs small jobs that use the replay rules Spark's sample logs miss, with event logging on:
failed and killed tasks, retries, cached and dropped RDDs, user accumulators, released executors,
job groups and tags, and skipped stages. Takes about a minute. Usage: rules_log.py OUT_FOLDER"""
import os
import sys
import threading
import time

from pyspark import SparkConf, SparkContext, StorageLevel, TaskContext

out = os.path.abspath(sys.argv[1])
os.makedirs(out, exist_ok=True)
conf = SparkConf().setMaster("local-cluster[2,2,1024]").setAppName("rules")
for key, value in {
    "spark.eventLog.enabled": "true",
    "spark.eventLog.dir": f"file://{out}",
    "spark.eventLog.logBlockUpdates.enabled": "true",
    "spark.eventLog.logStageExecutorMetrics": "true",
    "spark.executor.memory": "1g",
    "spark.executor.cores": "2",
    # Idle executors are released, also when they hold cached blocks.
    "spark.dynamicAllocation.enabled": "true",
    "spark.dynamicAllocation.shuffleTracking.enabled": "true",
    "spark.dynamicAllocation.shuffleTracking.timeout": "3s",
    "spark.dynamicAllocation.initialExecutors": "2",
    "spark.dynamicAllocation.executorIdleTimeout": "3s",
    "spark.dynamicAllocation.cachedExecutorIdleTimeout": "4s",
    "spark.excludeOnFailure.enabled": "true",
    "spark.excludeOnFailure.task.maxTaskAttemptsPerExecutor": "2",
    "spark.excludeOnFailure.task.maxTaskAttemptsPerNode": "3",
    "spark.excludeOnFailure.stage.maxFailedTasksPerExecutor": "3",
    "spark.excludeOnFailure.stage.maxFailedExecutorsPerNode": "3",
    "spark.scheduler.excludeOnFailure.unschedulableTaskSetTimeout": "1s",
    "spark.speculation": "true",
    "spark.speculation.interval": "100ms",
    "spark.speculation.quantile": "0.5",
    "spark.ui.enabled": "false",
    "spark.test.password": "made-up",
}.items():
    conf.set(key, value)
sc = SparkContext(conf=conf)
sc.setLogLevel("OFF")


def attempt(action):
    try:
        action()
    except Exception as error:
        print("expected failure:", type(error).__name__)


def fail_first(x):
    if TaskContext.get().attemptNumber() == 0 and x % 4 == 0:
        raise ValueError(f"first try of {x}")
    return x


def fail_always(x):
    if x == 7:
        raise ValueError("always")
    return x


def slow_once(x):
    time.sleep(6 if x == 3 and TaskContext.get().attemptNumber() == 0 else 0.3)
    return x


sc.setJobGroup("cache", "cache three RDDs")
sc.addJobTag("b-tag")
sc.addJobTag("a-tag")
memory = sc.parallelize(range(100000), 6).map(lambda x: (x % 10, x)).setName("in memory")
memory.persist(StorageLevel.MEMORY_ONLY)
both = memory.map(lambda kv: kv[1]).setName("both").persist(StorageLevel.MEMORY_AND_DISK_2)
disk = memory.mapValues(str).persist(StorageLevel.DISK_ONLY)
for rdd in (memory, both, disk):
    rdd.count()
counts = memory.reduceByKey(lambda a, b: a + b, 4)
counts.count()
counts.count()  # skips a stage
sc.clearJobTags()

sc.setJobGroup("accumulators", "twenty of them")
user = [sc.accumulator(0) for _ in range(20)]
sc.parallelize(range(8), 8).foreach(lambda x: [a.add(x) for a in user])

sc.setJobGroup("failures", "tasks that fail")
attempt(lambda: sc.parallelize(range(8), 8).map(fail_first).count())
attempt(lambda: sc.parallelize(range(8), 8).map(fail_always).count())
sc.setJobGroup("speculation", "one slow task")
sc.parallelize(range(6), 6).map(slow_once).count()
sc.setJobGroup("cancelled", "cancelled")
threading.Timer(2, lambda: sc.cancelJobGroup("cancelled")).start()
attempt(lambda: sc.parallelize(range(8), 8).foreach(lambda x: time.sleep(5)))
both.unpersist(blocking=True)
time.sleep(10)  # the executors are released
sc.setJobGroup("again", "on new executors")
attempt(lambda: disk.reduceByKey(lambda a, b: a, 3).count())
print("application", sc.applicationId)
sc.stop()
```

`tools/order_log.py`:

```python
"""Writes a small event log whose lists Spark returns in the order of its hash tables.
Usage: order_log.py OUT_FILE"""
import json
import sys

START = 1_766_000_000_000  # 2025-12-17
ids = [40, 3, 17, 33, 1, 2**33, 2**31 + 5, 70000, 16, 12, 65539, 64, 48, 49]
executors = ["driver", "1", "2", "10", "11", "25", "100", "37", "8", "a-long-executor-name", "19", "42", "5", "77"]
level = {"Use Disk": False, "Use Memory": True, "Use Off Heap": False, "Deserialized": True, "Replication": 1}
accumulators = [{"ID": i, "Name": f"acc {i}", "Update": "1", "Value": str(i), "Internal": False, "Count Failed Values": False} for i in ids]


def stage(**more):
    rdd = {"RDD ID": 0, "Name": "numbers", "Number of Partitions": len(executors), "Number of Cached Partitions": 0, "Storage Level": level, "Barrier": False, "Parent IDs": [], "Memory Size": 0, "Disk Size": 0}
    return {"Stage ID": 0, "Stage Attempt ID": 0, "Stage Name": "count", "Number of Tasks": 1, "RDD Info": [rdd], "Parent IDs": [], "Details": "", "Submission Time": START + 5, "Accumulables": [], "Resource Profile Id": 0, **more}


def manager(executor):
    return {"Executor ID": executor, "Host": "h" + executor, "Port": 7}


task = {"Task ID": 0, "Index": 0, "Attempt": 0, "Partition ID": 0, "Launch Time": START + 10, "Executor ID": "1", "Host": "h1", "Locality": "ANY", "Speculative": False, "Getting Result Time": 0, "Finish Time": 0, "Failed": False, "Killed": False, "Accumulables": []}
events = [
    {"Event": "LogStart", "Spark Version": "4.3.0"},
    {"Event": "ApplicationStart", "App Name": "order", "App ID": "app-order", "Timestamp": START + 1, "User": "spark"},
    {"Event": "JobStart", "Job ID": 0, "Submission Time": START + 4, "Stage Infos": [stage()], "Stage IDs": [0], "Properties": {}},
]
events += [{"Event": "BlockManagerAdded", "Block Manager ID": manager(e), "Maximum Memory": 1000, "Timestamp": START + 3, "Maximum Onheap Memory": 1000, "Maximum Offheap Memory": 0} for e in executors]
events += [{"Event": "StageSubmitted", "Stage Info": stage(), "Properties": {}}]
events += [
    {"Event": "BlockUpdated", "Block Updated Info": {"Block Manager ID": manager(e), "Block ID": f"rdd_0_{i}", "Storage Level": level, "Memory Size": 10 + i, "Disk Size": 0}}
    for i, e in enumerate(executors)
]
events += [
    {"Event": "TaskStart", "Stage ID": 0, "Stage Attempt ID": 0, "Task Info": task},
    {"Event": "TaskEnd", "Stage ID": 0, "Stage Attempt ID": 0, "Task Type": "ResultTask", "Task End Reason": {"Reason": "Success"}, "Task Info": {**task, "Finish Time": START + 20, "Accumulables": accumulators}},
    {"Event": "StageCompleted", "Stage Info": stage(**{"Completion Time": START + 30, "Accumulables": accumulators})},
    {"Event": "JobEnd", "Job ID": 0, "Completion Time": START + 31, "Job Result": {"Result": "JobSucceeded"}},
    {"Event": "ApplicationEnd", "Timestamp": START + 40},
]
with open(sys.argv[1], "w") as out:
    for event in events:
        out.write(json.dumps({**event, "Event": "SparkListener" + event["Event"]}, separators=(",", ":")) + "\n")
```

- [ ] **Step 2: Compare the two servers**

```bash
python3 -m venv /tmp/shs-venv && /tmp/shs-venv/bin/pip install -q pyspark==4.3.0 zstandard
mkdir -p /tmp/shs-logs && cp -r crates/api/tests/spark/logs/. crates/api/tests/rules/logs/. /tmp/shs-logs/
printf 'spark.history.fs.logDirectory /tmp/shs-logs\nspark.history.ui.port 18080\n' > /tmp/shs-spark.conf
export SPARK_HOME=$(echo /tmp/shs-venv/lib/python3*/site-packages/pyspark)
$SPARK_HOME/bin/spark-class org.apache.spark.deploy.history.HistoryServer --properties-file /tmp/shs-spark.conf > /tmp/shs-spark.log 2>&1 & SPARK=$!
./target/release/shs serve /tmp/shs-logs /tmp/shs-store-compare 127.0.0.1:18081 & OURS=$!
sleep 15
python3 tools/compare_api.py http://127.0.0.1:18080 http://127.0.0.1:18081
kill $SPARK $OURS
```

Both servers must get the folder in the same form, because Spark shows it as given. It takes about 20 seconds. Expected: over 4,000 requests, and only these differences, which are changes between Spark 4.3.0 and the 4.4 commit we follow:

| Path | Spark 4.3.0 | Ours, as in 4.4 |
| --- | --- | --- |
| `/holdstatus` | 404, the path is new in 4.4 | 503 |
| `totalOffHeapStorageMemory` of the driver in `app-20161116163331-0000` | 524288000 | 0, because that driver ran no tasks ([SPARK-57867](https://issues.apache.org/jira/browse/SPARK-57867)) |

Any other difference is a bug in our rules. Fix it, and add a test for it to `crates/replay/tests/rules.rs`.

- [ ] **Step 3: Measure speed and size again**

The wide log now needs the event that starts its stage, because a task of an unknown stage is not shown:

`bench/wide_log.py`:

```python
"""Makes a log with one stage of 100,000 tasks from a generated log.
Usage: wide_log.py EVENTS_FILE.zstd OUT.zstd"""
import io
import re
import sys
from collections import Counter

import zstandard

TASKS = 100_000
TASK_IDS = re.compile(r'"Task ID":\d+,"Index":\d+')
STAGE_ID = re.compile(r'"Stage ID":(\d+)')


def main(source, target):
    with open(source, "rb") as raw:
        reader = zstandard.ZstdDecompressor().stream_reader(raw, read_across_frames=True)
        lines = io.TextIOWrapper(reader, encoding="utf8").read().splitlines()

    def events(name):
        return [line for line in lines if line.startswith(f'{{"Event":"SparkListener{name}"')]

    # Tasks come from every stage, so their values repeat as little as possible.
    ends = events("TaskEnd")
    stage = Counter(STAGE_ID.search(line)[1] for line in ends).most_common(1)[0][0]
    start = next(line for line in events("TaskStart") if STAGE_ID.search(line)[1] == stage)
    submitted = next(
        line for line in events("StageSubmitted") if STAGE_ID.search(line)[1] == stage
    )
    done = next(line for line in events("StageCompleted") if STAGE_ID.search(line)[1] == stage)

    with open(target, "wb") as raw, zstandard.ZstdCompressor().stream_writer(raw) as out:

        def write(line):
            out.write((line + "\n").encode())

        for line in events("LogStart") + events("ApplicationStart"):
            write(line)
        write(submitted)
        for task in range(TASKS):
            ids = f'"Task ID":{task},"Index":{task}'
            write(TASK_IDS.sub(ids, start, count=1))
            end = STAGE_ID.sub(f'"Stage ID":{stage}', ends[task % len(ends)], count=1)
            write(TASK_IDS.sub(ids, end, count=1))
        write(done)


if __name__ == "__main__":
    main(*sys.argv[1:])
```

Make the two logs as in step 2 of task 6 in [plan 1](2026-12-24-history-file-format-and-speed-test.md), then:

```bash
./target/release/shs convert /tmp/shs-large/eventlog_v2_app-bigbench-0001 /tmp/shs-out-large
./target/release/shs bench /tmp/shs-out-large
./target/release/shs convert /tmp/shs-wide.zstd /tmp/shs-out-wide
./target/release/shs bench /tmp/shs-out-wide
```

Times from the trial run of this code on 4 cores:

| Measure | Target | Trial run |
| --- | --- | --- |
| Convert 33.9 GB of JSON, 5,408,640 tasks | under 423 s | 38 to 40 s, 88 to 90 MB peak memory |
| Stored size | under 775 MB | 123.7 MB |
| Open the job | under 500 ms | about 3 ms |
| Sorted page of 100,000 tasks, all columns decoded | under 200 ms | 25 to 40 ms, or 31 ms as an HTTP request for one sorted page |

- [ ] **Step 4: Record the results**

In `bench/README.md`, replace the results with the new ones, and keep the Spark baseline. In its notes, say that executors, storage and the environment are now included, that SQL plans and metrics by operator come in plan 3, and that applying events in order now takes part of the time.

In `README.md`, replace the paragraph that says there is no server, and add the `serve` command:

```markdown
There is no UI yet. These parts work, for plain and zstd event logs on local disk:

- converting a finished job's event log
- serving Spark's REST API at `/api/v1`, with the same answers as Spark's history server, apart from SQL, streaming and the raw log download

    shs serve <folder of event logs> <folder for history files> [address]
```

Also link this plan below plan 1.

- [ ] **Step 5: Check everything once more and commit**

Run: `cargo test --workspace`
Expected: PASS, 48 tests

```bash
git add -A && git commit -m "feat: compare with a running Spark server, and measure again"
```
