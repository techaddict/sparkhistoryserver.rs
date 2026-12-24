# History File Format and Speed Test Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Convert a 34 GB event log into one history file, and show that opening a job and sorting a task table meet the spec's speed and size targets.

**Architecture:** `shs-format` writes and reads `app.shs`: checksummed blocks, then an index at the end. `shs-replay` reads an event log once, parsing chunks on every core and applying events in log order. The `shs` program converts a log and times the reads a page needs.

**Tech Stack:** Rust (edition 2024), prost and protox for Protobuf, zstd, serde_json, rayon. Python with PySpark 4.3.0 for the test logs only.

**Spec:** [`docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md`](../specs/2026-12-23-fast-spark-history-server-design.md). This plan is step 1 of its build order.

## Global Constraints

- Open a converted job, files on local disk: under 0.5 s.
- Sort or page a 100,000-task table: under 0.2 s.
- Convert an old log: at least 3 times faster than Spark's replay to disk.
- Stored size: no larger than the zstd-compressed event log.
- Rows with equal sort values are ordered by task ID.
- The index is always written last, under a temporary name, then published.
- The file starts with a format version. New fields can be added without breaking older servers, so Protobuf field numbers and task column numbers are never reused.
- License: Apache-2.0. No `protoc` is needed to build.

## What this plan leaves out

It keeps only what the speed test needs. These parts of the spec come in later plans ([plan 2](2026-12-24-replay-rules-and-rest-api.md) has a newer version of this table):

| Plan | Delivers | Done when |
| --- | --- | --- |
| 1 (this one) | File format, conversion of jobs, stages and tasks, speed test | the targets above are met or a miss is explained |
| 2 | All of Spark's replay rules, the other log codecs, compacted logs, logs cut off by a crash, tasks still running when the log ends, a new format version, the row limits, the REST API | Spark's 61 saved API results match, then live API comparison |
| 3 | The server and its pages, S3 and HDFS, background conversion | the HTML, table and browser comparisons match |
| 4 | The Spark plugin for 4.0 to 4.4 | its files hold the same data as converted logs |
| 5 | Full match run and the targets, on S3 and HDFS too | 100% match, apart from the reviewed list |

Task blocks are read whole here. The spec's groups of 4,096 rows are only for blocks over 8 MB, so plan 2 adds them if a real stage gets that big.

## File Structure

| File | Responsibility |
| --- | --- |
| `crates/format/proto/history.proto` | Records stored in the file |
| `crates/format/src/container.rs` | Blocks, index, checksums, safe publish |
| `crates/format/src/tasks.rs` | One stage's tasks by column, sorted pages |
| `crates/replay/src/log.rs` | Finds and opens log files, splits them into chunks of whole lines |
| `crates/replay/src/events.rs` | JSON events and their defaults |
| `crates/replay/src/columns.rs` | Task column numbers and where each value comes from |
| `crates/replay/src/convert.rs` | Parallel parsing, ordered replay, writing the file |
| `crates/cli/src/main.rs` | `shs convert` and `shs bench` |
| `bench/*.py`, `bench/README.md` | Test logs and measured results |

---

### Task 1: Block file with an index

**Files:**
- Create: `Cargo.toml`, `rustfmt.toml`, `.gitignore`, `crates/format/Cargo.toml`, `crates/format/build.rs`, `crates/format/proto/history.proto`, `crates/format/src/lib.rs`, `crates/format/src/container.rs`
- Test: `crates/format/tests/container.rs`

**Interfaces:**
- Consumes: nothing.
- Produces: `BlockKind::{Summary, Tasks}`; `Writer::create(dir: &Path) -> Result<Writer>`; `Writer::add(&mut self, kind: BlockKind, key_a: u64, key_b: u64, bytes: &[u8]) -> Result<()>`; `Writer::finish(self) -> Result<()>`; `Reader::open(dir: &Path) -> Result<Reader>`; `Reader::read(&self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<Vec<u8>>>`; the Protobuf types in `shs_format::proto`.

- [ ] **Step 1: Create the workspace and schema**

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
crc32c = "0.6"
prost = "0.14"
prost-build = "0.14"
protox = "0.9"
rayon = "1"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tempfile = "3"
zstd = "0.13"

[profile.release]
debug = 1
```

`rustfmt.toml`:

```toml
max_width = 100
use_small_heuristics = "Max"
```

`.gitignore`:

```text
target/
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
zstd.workspace = true

[build-dependencies]
prost-build.workspace = true
protox.workspace = true

[dev-dependencies]
tempfile.workspace = true
```

`crates/format/build.rs`:

```rust
fn main() {
    println!("cargo:rerun-if-changed=proto/history.proto");
    let files =
        protox::compile(["proto/history.proto"], ["proto"]).expect("history.proto is valid");
    prost_build::compile_fds(files).expect("generate Rust types");
}
```

`crates/format/proto/history.proto`:

```proto
syntax = "proto3";
package shs.v1;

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

// value = base + unsigned little-endian integer of `width` bytes (0, 1, 2, 4 or 8).
// In a text column, value is a position in dict.
message ColumnMeta {
  uint32 id = 1;
  sint64 base = 2;
  uint32 width = 3;
  uint64 offset = 4;
  uint64 len = 5;
  repeated string dict = 6;
  bool text = 7;
}

message TaskHeader {
  uint32 rows = 1;
  repeated ColumnMeta columns = 2;
}

message StageSummary {
  uint64 stage_id = 1;
  uint64 attempt = 2;
  string name = 3;
  uint32 num_tasks = 4;
  uint32 completed_tasks = 5;
  uint32 failed_tasks = 6;
  optional int64 submitted_ms = 7;
  optional int64 completed_ms = 8;
}

message JobSummary {
  uint64 job_id = 1;
  optional int64 submitted_ms = 2;
  optional int64 completed_ms = 3;
  repeated uint64 stage_ids = 4;
  bool succeeded = 5;
}

message Summary {
  string app_id = 1;
  string app_name = 2;
  string spark_version = 3;
  optional int64 started_ms = 4;
  optional int64 ended_ms = 5;
  repeated JobSummary jobs = 6;
  repeated StageSummary stages = 7;
}
```

`crates/format/src/lib.rs`:

```rust
//! The history file format: checksummed blocks plus an index that locates them.
pub mod container;

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/shs.v1.rs"));
}
```

Create an empty `crates/format/src/container.rs`.

- [ ] **Step 2: Write the failing test**

`crates/format/tests/container.rs`:

```rust
use shs_format::container::{BlockKind, Reader, Writer};
use std::fs;

fn write_sample(dir: &std::path::Path) {
    let mut writer = Writer::create(dir).unwrap();
    writer.add(BlockKind::Summary, 0, 0, b"summary").unwrap();
    writer.add(BlockKind::Tasks, 7, 1, b"tasks of stage 7").unwrap();
    writer.finish().unwrap();
}

#[test]
fn reads_back_each_block_by_key() {
    let dir = tempfile::tempdir().unwrap();
    write_sample(dir.path());
    let reader = Reader::open(dir.path()).unwrap();
    assert_eq!(reader.read(BlockKind::Summary, 0, 0).unwrap().unwrap(), b"summary");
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
    writer.add(BlockKind::Summary, 0, 0, b"summary").unwrap();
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
    assert!(reader.read(BlockKind::Summary, 0, 0).unwrap_err().to_string().contains("damaged"));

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
```

- [ ] **Step 3: Run it to make sure it fails**

Run: `cargo test -p shs-format`
Expected: a compile error, `unresolved imports ... BlockKind, Reader, Writer`

- [ ] **Step 4: Write the container**

`crates/format/src/container.rs`:

```rust
//! File layout: MAGIC, version, blocks, index, index length, index checksum, MAGIC.
use crate::proto::{BlockRef, Index};
use anyhow::{Context, Result, bail, ensure};
use prost::Message;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 4] = b"SHSF";
pub const VERSION: u16 = 1;
const HEADER_LEN: u64 = 6;
const TRAILER_LEN: u64 = 12;
const FILE_NAME: &str = "app.shs";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum BlockKind {
    Summary = 1,
    Tasks = 2,
}

/// Writes one `app.shs`. The file only appears under its real name after `finish`.
/// Only one writer may use a folder at a time.
pub struct Writer {
    out: BufWriter<File>,
    temp: PathBuf,
    target: PathBuf,
    offset: u64,
    blocks: Vec<BlockRef>,
    keys: HashSet<(u32, u64, u64)>,
}

impl Writer {
    pub fn create(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        let temp = dir.join(format!("{FILE_NAME}.tmp"));
        let mut out = BufWriter::new(
            File::create(&temp).with_context(|| format!("create {}", temp.display()))?,
        );
        out.write_all(MAGIC)?;
        out.write_all(&VERSION.to_le_bytes())?;
        Ok(Self {
            out,
            temp,
            target: dir.join(FILE_NAME),
            offset: HEADER_LEN,
            blocks: Vec::new(),
            keys: HashSet::new(),
        })
    }

    pub fn add(&mut self, kind: BlockKind, key_a: u64, key_b: u64, bytes: &[u8]) -> Result<()> {
        ensure!(
            self.keys.insert((kind as u32, key_a, key_b)),
            "{kind:?} block {key_a}/{key_b} was already added"
        );
        self.out.write_all(bytes)?;
        self.blocks.push(BlockRef {
            kind: kind as u32,
            key_a,
            key_b,
            file: 0,
            offset: self.offset,
            len: bytes.len() as u64,
            crc32c: crc32c::crc32c(bytes),
        });
        self.offset += bytes.len() as u64;
        Ok(())
    }

    pub fn finish(mut self) -> Result<()> {
        let index = Index { files: vec![FILE_NAME.into()], blocks: self.blocks }.encode_to_vec();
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
        let blocks = index.blocks.into_iter().map(|b| ((b.kind, b.key_a, b.key_b), b)).collect();
        Ok(Self { file, blocks })
    }

    /// Returns `None` when the job has no such block.
    pub fn read(&self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<Vec<u8>>> {
        let Some(block) = self.blocks.get(&(kind as u32, key_a, key_b)) else { return Ok(None) };
        let mut bytes = vec![0; block.len as usize];
        self.file.read_exact_at(&mut bytes, block.offset)?;
        ensure!(
            crc32c::crc32c(&bytes) == block.crc32c,
            "{kind:?} block {key_a}/{key_b} is damaged"
        );
        Ok(Some(bytes))
    }
}
```

- [ ] **Step 5: Run the tests**

Run: `cargo test -p shs-format`
Expected: `4 passed`

- [ ] **Step 6: Commit**

```bash
git add Cargo.toml Cargo.lock rustfmt.toml .gitignore crates/format
git commit -m "feat: add checksummed block file with an index"
```

### Task 2: Tasks stored by column

**Files:**
- Create: `crates/format/src/tasks.rs`
- Modify: `crates/format/src/lib.rs`
- Test: `crates/format/tests/tasks.rs`

**Interfaces:**
- Consumes: `proto::{ColumnMeta, TaskHeader}` from Task 1.
- Produces: `Column::Int(Vec<i64>)` and `Column::Str { dict: Vec<String>, codes: Vec<i64> }`; `StrBuilder` with `Default`, `push(&mut self, &str)` and `finish(self) -> Column`; `encode(rows: usize, columns: &[(u32, Column)]) -> Result<Vec<u8>>`; `TaskBlock::parse(bytes: Vec<u8>) -> Result<TaskBlock>`, `rows(&self) -> usize`, `column(&self, id: u32) -> Result<Column>`, `page(&self, sort: u32, tie: u32, desc: bool, offset: usize, len: usize) -> Result<Vec<usize>>`.

- [ ] **Step 1: Write the failing test**

`crates/format/tests/tasks.rs`:

```rust
use shs_format::tasks::{Column, StrBuilder, TaskBlock, encode};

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
```

- [ ] **Step 2: Run it to make sure it fails**

Run: `cargo test -p shs-format --test tasks`
Expected: a compile error, `unresolved import shs_format::tasks`

- [ ] **Step 3: Write the column encoding**

Each integer column stores its smallest value once, then every value's distance from it in 0, 1, 2, 4 or 8 bytes, compressed with zstd. Text columns store each distinct value once and a number per row.

`crates/format/src/lib.rs`:

```rust
//! The history file format: checksummed blocks plus an index that locates them.
pub mod container;
pub mod tasks;

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/shs.v1.rs"));
}
```

`crates/format/src/tasks.rs`:

```rust
//! One stage's tasks, stored by column so a page decodes only the columns it needs.
use crate::proto::{ColumnMeta, TaskHeader};
use anyhow::{Context, Result, ensure};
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
        let (values, dict, text) = match column {
            Column::Int(values) => (values, Vec::new(), false),
            Column::Str { dict, codes } => (codes, dict.clone(), true),
        };
        ensure!(values.len() == rows, "column {id} has {} rows, expected {rows}", values.len());
        let (base, width, raw) = pack(values);
        let packed = zstd::bulk::compress(&raw, ZSTD_LEVEL)?;
        let (offset, len) = (body.len() as u64, packed.len() as u64);
        metas.push(ColumnMeta { id: *id, base, width, offset, len, dict, text });
        body.extend_from_slice(&packed);
    }
    let header = TaskHeader { rows: rows as u32, columns: metas }.encode_to_vec();
    let mut out = Vec::with_capacity(4 + header.len() + body.len());
    out.extend_from_slice(&(header.len() as u32).to_le_bytes());
    out.extend_from_slice(&header);
    out.extend_from_slice(&body);
    Ok(out)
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
        let start = self.body + meta.offset as usize;
        let packed =
            self.bytes.get(start..start + meta.len as usize).context("column is cut off")?;
        let raw = zstd::bulk::decompress(packed, self.rows() * meta.width as usize)?;
        let values = unpack(meta.base, meta.width, &raw, self.rows())?;
        Ok(if meta.text {
            Column::Str { dict: meta.dict.clone(), codes: values }
        } else {
            Column::Int(values)
        })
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
        let (Column::Int(keys), Column::Int(ties)) = (self.column(sort)?, self.column(tie)?) else {
            anyhow::bail!("columns {sort} and {tie} must be numeric");
        };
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
    ensure!(width <= 8 && raw.len() == rows * width, "column has the wrong size");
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

- [ ] **Step 4: Run the tests**

Run: `cargo test -p shs-format`
Expected: `4 passed` twice

- [ ] **Step 5: Commit**

```bash
git add crates/format
git commit -m "feat: store a stage's tasks by column"
```

### Task 3: Event log reader

**Files:**
- Create: `crates/replay/Cargo.toml`, `crates/replay/src/lib.rs`, `crates/replay/src/log.rs`
- Modify: `Cargo.toml`
- Test: `crates/replay/tests/log.rs`

**Interfaces:**
- Consumes: nothing.
- Produces: `log::files(path: &Path) -> Result<Vec<PathBuf>>`; `log::open(path: &Path) -> Result<Box<dyn Read + Send>>`; `log::next_chunk(input: &mut dyn Read, carry: &mut Vec<u8>, chunk: &mut Vec<u8>, target: usize) -> Result<bool>`.

- [ ] **Step 1: Create the crate**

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
crc32c = "0.6"
prost = "0.14"
prost-build = "0.14"
protox = "0.9"
rayon = "1"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tempfile = "3"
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

`crates/replay/src/lib.rs`:

```rust
//! Turns Spark event logs into history files.
pub mod log;
```

Create an empty `crates/replay/src/log.rs`.

- [ ] **Step 2: Write the failing test**

`crates/replay/tests/log.rs`:

```rust
use shs_replay::log;
use std::fs;
use std::io::Read;

#[test]
fn rolling_files_come_in_number_order() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["events_10_app", "events_9_app", "appstatus_app", "events_8_app.zstd"] {
        fs::write(dir.path().join(name), "").unwrap();
    }
    let names: Vec<_> =
        log::files(dir.path()).unwrap().iter().map(|p| p.file_name().unwrap().to_owned()).collect();
    assert_eq!(names, ["events_8_app.zstd", "events_9_app", "events_10_app"]);
}

#[test]
fn opens_plain_and_zstd_and_names_other_codecs() {
    let dir = tempfile::tempdir().unwrap();
    let packed = [&b"hel"[..], b"lo"].map(|part| zstd::encode_all(part, 1).unwrap()).concat();
    for (name, bytes) in [("app", &b"hello"[..]), ("app.zstd.inprogress", &packed)] {
        fs::write(dir.path().join(name), bytes).unwrap();
        let mut text = String::new();
        log::open(&dir.path().join(name)).unwrap().read_to_string(&mut text).unwrap();
        assert_eq!(text, "hello", "{name}");
    }
    fs::write(dir.path().join("app.lz4"), "").unwrap();
    let error = log::open(&dir.path().join("app.lz4")).err().unwrap().to_string();
    assert!(error.contains("lz4"), "{error}");
}

#[test]
fn chunks_never_split_a_line() {
    let text = b"aaaa\nbb\ncccccccccccccccccccc\nd";
    let (mut input, mut carry, mut chunk) = (&text[..], Vec::new(), Vec::new());
    let mut chunks = Vec::new();
    while log::next_chunk(&mut input, &mut carry, &mut chunk, 6).unwrap() {
        chunks.push(String::from_utf8(chunk.clone()).unwrap());
    }
    assert_eq!(chunks.concat().as_bytes(), text);
    assert!(chunks[..chunks.len() - 1].iter().all(|c| c.ends_with('\n')), "{chunks:?}");
}

#[test]
fn rejects_missing_and_compacted_files() {
    for (names, message) in [
        (["events_1_app", "events_3_app"], "events_3 follows events_1"),
        (["events_1_app", "events_1_app.zstd"], "events_1 follows events_1"),
        (["events_1_app.compact", "events_2_app"], "compacted"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        for name in names {
            fs::write(dir.path().join(name), "").unwrap();
        }
        let error = log::files(dir.path()).unwrap_err().to_string();
        assert!(error.contains(message), "{error}");
    }
}
```

- [ ] **Step 3: Run it to make sure it fails**

Run: `cargo test -p shs-replay`
Expected: a compile error, `cannot find function files in module log`

- [ ] **Step 4: Write the reader**

`crates/replay/src/log.rs`:

```rust
//! Opens single-file and rolling event logs as one stream of lines.
use anyhow::{Context, Result, bail, ensure};
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};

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
Expected: `4 passed`

- [ ] **Step 6: Commit**

```bash
git add Cargo.toml Cargo.lock crates/replay
git commit -m "feat: read single and rolling event logs"
```

### Task 4: Conversion

**Files:**
- Create: `crates/replay/src/events.rs`, `crates/replay/src/columns.rs`, `crates/replay/src/convert.rs`
- Modify: `crates/replay/src/lib.rs`
- Test: `crates/replay/tests/convert.rs`, `crates/replay/tests/convert_columns.rs`

**Interfaces:**
- Consumes: `Writer`, `BlockKind` (Task 1); `Column`, `StrBuilder`, `encode` (Task 2); `log::{files, open, next_chunk}` (Task 3).
- Produces: `convert::convert(log_path: &Path, out_dir: &Path) -> Result<Stats>` with `Stats { bytes: u64, events: u64, tasks: u64 }`; `columns::TASK_ID`, `columns::GC_TIME`, `columns::all() -> Vec<u32>`. It writes one `Summary` block at key 0/0 and one `Tasks` block per stage attempt, at key stage ID/attempt. A task end with no matching start gets no row, and a stage is never written twice.

- [ ] **Step 1: Write the failing tests**

`crates/replay/tests/convert.rs`:

```rust
use prost::Message;
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::Summary;
use shs_format::tasks::{Column, TaskBlock};
use shs_replay::{columns, convert::convert};
use std::fs;
use std::path::Path;

fn task_end(id: u64, gc: u64, failed: bool) -> String {
    format!(
        r#"{{"Event":"SparkListenerTaskEnd","Stage ID":0,"Stage Attempt ID":0,"Task Type":"ResultTask","Task Info":{{"Task ID":{id},"Index":{id},"Attempt":0,"Launch Time":10,"Executor ID":"1","Host":"h","Locality":"ANY","Speculative":false,"Getting Result Time":0,"Finish Time":20,"Failed":{failed},"Killed":false,"Accumulables":[]}},"Task Metrics":{{"JVM GC Time":{gc},"Shuffle Read Metrics":{{"Total Records Read":3}}}}}}"#
    )
}

fn lines() -> Vec<String> {
    let stage = |event: &str, end: &str| {
        format!(
            r#"{{"Event":"{event}","Stage Info":{{"Stage ID":0,"Stage Attempt ID":0,"Stage Name":"count","Number of Tasks":3,"Submission Time":5{end}}}}}"#
        )
    };
    let start = |id: u64| {
        format!(
            r#"{{"Event":"SparkListenerTaskStart","Stage ID":0,"Stage Attempt ID":0,"Task Info":{{"Task ID":{id}}}}}"#
        )
    };
    vec![
        r#"{"Event":"SparkListenerLogStart","Spark Version":"4.3.0"}"#.into(),
        r#"{"Event":"SparkListenerApplicationStart","App Name":"demo","App ID":"app-1","Timestamp":1,"User":"u"}"#.into(),
        r#"{"Event":"SparkListenerJobStart","Job ID":0,"Submission Time":4,"Stage Infos":[],"Stage IDs":[0]}"#.into(),
        stage("SparkListenerStageSubmitted", ""),
        start(0),
        start(1),
        start(2),
        task_end(2, 7, false),
        task_end(0, 9, true),
        stage("SparkListenerStageCompleted", r#","Completion Time":30"#),
        r#"{"Event":"org.example.SomethingNew","x":1}"#.into(),
        task_end(1, 7, false), // ends after its stage
        r#"{"Event":"SparkListenerJobEnd","Job ID":0,"Completion Time":31,"Job Result":{"Result":"JobSucceeded"}}"#.into(),
        r#"{"Event":"SparkListenerApplicationEnd","Timestamp":40}"#.into(),
    ]
}

fn check(out: &Path) {
    let reader = Reader::open(out).unwrap();
    let summary = reader.read(BlockKind::Summary, 0, 0).unwrap().unwrap();
    let summary = Summary::decode(summary.as_slice()).unwrap();
    assert_eq!((summary.app_id.as_str(), summary.ended_ms), ("app-1", Some(40)));
    assert_eq!(summary.jobs[0].stage_ids, [0]);
    assert_eq!(summary.jobs.len(), 1);
    let job = &summary.jobs[0];
    assert_eq!((job.submitted_ms, job.completed_ms, job.succeeded), (Some(4), Some(31), true));
    let stage = &summary.stages[0];
    assert_eq!(stage.submitted_ms, Some(5));
    assert_eq!((stage.completed_tasks, stage.failed_tasks, stage.completed_ms), (2, 1, Some(30)));

    let block = TaskBlock::parse(reader.read(BlockKind::Tasks, 0, 0).unwrap().unwrap()).unwrap();
    assert_eq!(block.column(columns::TASK_ID).unwrap(), Column::Int(vec![0, 1, 2]));
    assert_eq!(block.column(columns::GC_TIME).unwrap(), Column::Int(vec![9, 7, 7]));
    assert_eq!(block.column(4).unwrap(), Column::Int(vec![-1; 3])); // no Partition ID in the log
    assert_eq!(block.column(40).unwrap(), Column::Int(vec![3; 3]));
    assert_eq!(block.page(columns::GC_TIME, columns::TASK_ID, false, 0, 2).unwrap(), [1, 2]);
}

#[test]
fn converts_a_single_plain_file() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    fs::write(&log, lines().join("\n")).unwrap(); // no newline at the end
    let stats = convert(&log, &dir.path().join("out")).unwrap();
    assert_eq!((stats.events, stats.tasks), (13, 3));
    check(&dir.path().join("out"));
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
    check(&dir.path().join("out"));
}

#[test]
fn bad_input_is_an_error_and_leaves_no_file() {
    let good = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":40}"#;
    for bad in ["{\"Event\":\"SparkListenerTaskEnd\",\"Stage ID\":", "not an event"] {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("app-1");
        fs::write(&log, format!("{bad}\n{good}\n")).unwrap();
        assert!(convert(&log, &dir.path().join("out")).is_err(), "{bad}");
        assert!(Reader::open(&dir.path().join("out")).is_err());
    }
}

#[test]
fn events_with_other_spacing_are_read() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    let spaced: Vec<_> =
        lines().iter().map(|l| l.replacen("{\"Event\":", "{ \"Event\" : ", 1)).collect();
    fs::write(&log, spaced.join("\n")).unwrap();
    convert(&log, &dir.path().join("out")).unwrap();
    check(&dir.path().join("out"));
}

#[test]
fn ends_without_a_start_are_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    let mut lines = lines();
    lines.insert(7, task_end(8, 1, false)); // while the stage is open
    let after_stage = lines.len() - 2;
    lines.insert(after_stage, task_end(9, 1, false)); // after the stage was written
    lines.push(r#"{"Event":"SparkListenerJobEnd","Job ID":7,"Completion Time":9,"Job Result":{"Result":"JobSucceeded"}}"#.into());
    fs::write(&log, lines.join("\n")).unwrap();
    let stats = convert(&log, &dir.path().join("out")).unwrap();
    assert_eq!(stats.tasks, 3);
    check(&dir.path().join("out"));
}

#[test]
fn a_bad_line_is_named_by_file_and_number() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("eventlog_v2_app");
    fs::create_dir(&log).unwrap();
    let good = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":40}"#;
    fs::write(log.join("events_1_app"), format!("{good}\n")).unwrap();
    // The bad lines are over 4 MB into the file, so the count must carry over between chunks.
    let bad = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":"x"}"#;
    let text = format!("{}\n{bad}\n{bad}\n", format!("{good}\n").repeat(100_000));
    fs::write(log.join("events_2_app"), text).unwrap();
    let error = format!("{:#}", convert(&log, &dir.path().join("out")).unwrap_err());
    assert!(error.contains("events_2_app, line 100002:"), "{error}");
}
```

`crates/replay/tests/convert_columns.rs`:

```rust
use shs_format::container::{BlockKind, Reader};
use shs_format::tasks::{Column, TaskBlock};
use shs_replay::{columns, convert::convert};

/// Every field has its own value, so a wrong JSON name or a swapped column shows up.
#[test]
fn every_field_lands_in_its_column() {
    let dir = tempfile::tempdir().unwrap();
    let start = |id: u64| {
        format!(
            r#"{{"Event":"SparkListenerTaskStart","Stage ID":3,"Stage Attempt ID":1,"Task Info":{{"Task ID":{id}}}}}"#
        )
    };
    let stage = r#"{"Event":"SparkListenerStageCompleted","Stage Info":{"Stage ID":3,"Stage Attempt ID":1,"Stage Name":"s","Number of Tasks":3}}"#;
    let end = r#"{"Event":"SparkListenerTaskEnd","Stage ID":3,"Stage Attempt ID":1,"Task Info":{"Task ID":1,"Index":2,"Attempt":3,"Partition ID":4,"Launch Time":5,"Executor ID":"e","Host":"h","Locality":"ANY","Speculative":true,"Getting Result Time":7,"Finish Time":6,"Failed":true,"Killed":false},"Task Metrics":{"Executor Deserialize Time":20,"Executor Deserialize CPU Time":21,"Executor Run Time":22,"Executor CPU Time":23,"Peak Execution Memory":24,"Result Size":25,"JVM GC Time":26,"Result Serialization Time":27,"Memory Bytes Spilled":28,"Disk Bytes Spilled":29,"Shuffle Read Metrics":{"Remote Blocks Fetched":34,"Local Blocks Fetched":35,"Fetch Wait Time":36,"Remote Bytes Read":37,"Remote Bytes Read To Disk":38,"Local Bytes Read":39,"Total Records Read":40,"Remote Requests Duration":41},"Shuffle Write Metrics":{"Shuffle Bytes Written":42,"Shuffle Write Time":43,"Shuffle Records Written":44},"Input Metrics":{"Bytes Read":30,"Records Read":31},"Output Metrics":{"Bytes Written":32,"Records Written":33}}}"#;
    let old = r#"{"Event":"SparkListenerTaskEnd","Stage ID":3,"Stage Attempt ID":1,"Task Info":{"Task ID":2,"Index":0,"Launch Time":5,"Executor ID":"e","Host":"h","Locality":"ANY","Getting Result Time":0,"Finish Time":6,"Failed":false,"Killed":true}}"#;
    // The last start comes after the stage was written, so it is ignored.
    let log = [&start(1), &start(2), end, old, stage, &start(9)].map(|s| s.to_string()).join("\n");
    std::fs::write(dir.path().join("log"), log).unwrap();
    convert(&dir.path().join("log"), &dir.path().join("out")).unwrap();

    let reader = Reader::open(&dir.path().join("out")).unwrap();
    let block = TaskBlock::parse(reader.read(BlockKind::Tasks, 3, 1).unwrap().unwrap()).unwrap();
    let text = |id| match block.column(id).unwrap() {
        Column::Str { dict, codes } => {
            codes.iter().map(|&c| dict[c as usize].clone()).collect::<Vec<_>>()
        }
        other => panic!("{other:?}"),
    };
    assert_eq!([10, 11, 12].map(|id| text(id)[0].clone()), ["e", "h", "ANY"]);
    assert_eq!(text(13), ["FAILED", "KILLED"]);
    for id in columns::all().into_iter().filter(|id| !(10..=13).contains(id)) {
        let first = if id == 8 || id == 9 { 1 } else { id as i64 };
        let second = match id {
            1 => 2,
            3 => 1,
            4 => -1,
            5 => 5,
            6 => 6,
            _ => 0,
        };
        assert_eq!(block.column(id).unwrap(), Column::Int(vec![first, second]), "column {id}");
    }
}
```

- [ ] **Step 2: Run it to make sure it fails**

Run: `cargo test -p shs-replay --test convert`
Expected: a compile error, `unresolved imports shs_replay::columns, shs_replay::convert`

- [ ] **Step 3: Write the event types**

Field names and defaults follow Spark's `JsonProtocol`.

`crates/replay/src/lib.rs`:

```rust
//! Turns Spark event logs into history files.
pub mod columns;
pub mod convert;
pub mod events;
pub mod log;
```

`crates/replay/src/events.rs`:

```rust
//! The event log fields this step needs. Missing fields take the default Spark uses.
use anyhow::Result;
use serde::Deserialize;
use std::borrow::Cow;

#[derive(Debug)]
pub enum Event {
    LogStart(LogStart),
    AppStart(AppStart),
    AppEnd(AppEnd),
    JobStart(JobStart),
    JobEnd(JobEnd),
    StageSubmitted(StageEvent),
    StageCompleted(StageEvent),
    TaskStart(TaskStart),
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
}

#[derive(Debug, Deserialize)]
pub struct AppEnd {
    #[serde(rename = "Timestamp")]
    pub time: i64,
}

#[derive(Debug, Deserialize)]
pub struct JobStart {
    #[serde(rename = "Job ID")]
    pub id: u64,
    #[serde(rename = "Submission Time")]
    pub time: Option<i64>,
    #[serde(rename = "Stage IDs", default)]
    pub stages: Vec<u64>,
}

#[derive(Debug, Deserialize)]
pub struct JobEnd {
    #[serde(rename = "Job ID")]
    pub id: u64,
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
pub struct StageEvent {
    #[serde(rename = "Stage Info")]
    pub info: StageInfo,
}

#[derive(Debug, Deserialize)]
pub struct StageInfo {
    #[serde(rename = "Stage ID")]
    pub id: u64,
    #[serde(rename = "Stage Attempt ID", default)]
    pub attempt: u64,
    #[serde(rename = "Stage Name")]
    pub name: String,
    #[serde(rename = "Number of Tasks")]
    pub tasks: u32,
    #[serde(rename = "Submission Time")]
    pub submitted: Option<i64>,
    #[serde(rename = "Completion Time")]
    pub completed: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct TaskStart {
    #[serde(rename = "Stage ID")]
    pub stage: u64,
    #[serde(rename = "Stage Attempt ID", default)]
    pub attempt: u64,
    #[serde(rename = "Task Info")]
    pub info: StartedTask,
}

#[derive(Debug, Deserialize)]
pub struct StartedTask {
    #[serde(rename = "Task ID")]
    pub id: i64,
}

#[derive(Debug, Deserialize)]
pub struct TaskEnd {
    #[serde(rename = "Stage ID")]
    pub stage: u64,
    #[serde(rename = "Stage Attempt ID", default)]
    pub attempt: u64,
    #[serde(rename = "Task Info")]
    pub info: TaskInfo,
    #[serde(rename = "Task Metrics", default)]
    pub metrics: Option<TaskMetrics>,
}

#[derive(Debug, Deserialize)]
pub struct TaskInfo {
    #[serde(rename = "Task ID")]
    pub id: i64,
    #[serde(rename = "Index")]
    pub index: i64,
    #[serde(rename = "Attempt", default = "unknown_attempt")]
    pub attempt: i64,
    #[serde(rename = "Partition ID", default = "unknown_partition")]
    pub partition: i64,
    #[serde(rename = "Launch Time")]
    pub launch: i64,
    #[serde(rename = "Finish Time")]
    pub finish: i64,
    #[serde(rename = "Getting Result Time", default)]
    pub getting_result: i64,
    #[serde(rename = "Executor ID")]
    pub executor: String,
    #[serde(rename = "Host")]
    pub host: String,
    #[serde(rename = "Locality")]
    pub locality: String,
    #[serde(rename = "Speculative", default)]
    pub speculative: bool,
    #[serde(rename = "Failed", default)]
    pub failed: bool,
    #[serde(rename = "Killed", default)]
    pub killed: bool,
}

fn unknown_attempt() -> i64 {
    1
}

fn unknown_partition() -> i64 {
    -1
}

macro_rules! metrics {
    ($name:ident { $($field:ident = $key:literal),* $(,)? }) => {
        #[derive(Debug, Default, Deserialize)]
        #[serde(default)]
        pub struct $name { $(#[serde(rename = $key)] pub $field: i64),* }
    };
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct TaskMetrics {
    #[serde(rename = "Executor Deserialize Time")]
    pub deserialize_time: i64,
    #[serde(rename = "Executor Deserialize CPU Time")]
    pub deserialize_cpu_time: i64,
    #[serde(rename = "Executor Run Time")]
    pub run_time: i64,
    #[serde(rename = "Executor CPU Time")]
    pub cpu_time: i64,
    #[serde(rename = "Peak Execution Memory")]
    pub peak_memory: i64,
    #[serde(rename = "Result Size")]
    pub result_size: i64,
    #[serde(rename = "JVM GC Time")]
    pub gc_time: i64,
    #[serde(rename = "Result Serialization Time")]
    pub serialization_time: i64,
    #[serde(rename = "Memory Bytes Spilled")]
    pub memory_spilled: i64,
    #[serde(rename = "Disk Bytes Spilled")]
    pub disk_spilled: i64,
    #[serde(rename = "Shuffle Read Metrics")]
    pub shuffle_read: ShuffleRead,
    #[serde(rename = "Shuffle Write Metrics")]
    pub shuffle_write: ShuffleWrite,
    #[serde(rename = "Input Metrics")]
    pub input: Input,
    #[serde(rename = "Output Metrics")]
    pub output: Output,
}

metrics!(ShuffleRead {
    remote_blocks = "Remote Blocks Fetched",
    local_blocks = "Local Blocks Fetched",
    fetch_wait = "Fetch Wait Time",
    remote_bytes = "Remote Bytes Read",
    remote_to_disk = "Remote Bytes Read To Disk",
    local_bytes = "Local Bytes Read",
    records = "Total Records Read",
    remote_requests = "Remote Requests Duration",
});
metrics!(ShuffleWrite {
    bytes = "Shuffle Bytes Written",
    time = "Shuffle Write Time",
    records = "Shuffle Records Written",
});
metrics!(Input { bytes = "Bytes Read", records = "Records Read" });
metrics!(Output { bytes = "Bytes Written", records = "Records Written" });

#[derive(Deserialize)]
struct Name {
    #[serde(rename = "Event")]
    event: String,
}

/// Returns `None` for events this step ignores. Spark puts the name first, so it is read cheaply.
pub fn parse(line: &[u8]) -> Result<Option<Event>> {
    const PREFIX: &[u8] = b"{\"Event\":\"";
    let name = match line.strip_prefix(PREFIX) {
        Some(rest) => Cow::Borrowed(rest.split(|&byte| byte == b'"').next().unwrap_or_default()),
        None => Cow::Owned(serde_json::from_slice::<Name>(line)?.event.into_bytes()),
    };
    Ok(Some(match &*name {
        b"SparkListenerLogStart" => Event::LogStart(serde_json::from_slice(line)?),
        b"SparkListenerApplicationStart" => Event::AppStart(serde_json::from_slice(line)?),
        b"SparkListenerApplicationEnd" => Event::AppEnd(serde_json::from_slice(line)?),
        b"SparkListenerJobStart" => Event::JobStart(serde_json::from_slice(line)?),
        b"SparkListenerJobEnd" => Event::JobEnd(serde_json::from_slice(line)?),
        b"SparkListenerStageSubmitted" => Event::StageSubmitted(serde_json::from_slice(line)?),
        b"SparkListenerStageCompleted" => Event::StageCompleted(serde_json::from_slice(line)?),
        b"SparkListenerTaskStart" => Event::TaskStart(serde_json::from_slice(line)?),
        b"SparkListenerTaskEnd" => Event::TaskEnd(serde_json::from_slice(line)?),
        _ => return Ok(None),
    }))
}
```

- [ ] **Step 4: Write the task columns**

`crates/replay/src/columns.rs`:

```rust
//! Task column numbers. They are part of the file format, so never reuse or renumber one.
use crate::events::{TaskEnd, TaskMetrics};
use shs_format::tasks::{Column, StrBuilder};

pub const TASK_ID: u32 = 1;
pub const GC_TIME: u32 = 26;

type Info = (u32, fn(&TaskEnd) -> i64);
type Metric = (u32, fn(&TaskMetrics) -> i64);
type Text = (u32, fn(&TaskEnd) -> &str);

const INFO: [Info; 9] = [
    (TASK_ID, |t| t.info.id),
    (2, |t| t.info.index),
    (3, |t| t.info.attempt),
    (4, |t| t.info.partition),
    (5, |t| t.info.launch),
    (6, |t| t.info.finish),
    (7, |t| t.info.getting_result),
    (8, |t| t.info.speculative as i64),
    // Whether the log had metrics. Spark shows zeros when it did not.
    (9, |t| t.metrics.is_some() as i64),
];

const TEXT: [Text; 4] = [
    (10, |t| &t.info.executor),
    (11, |t| &t.info.host),
    (12, |t| &t.info.locality),
    (13, |t| match (t.info.failed, t.info.killed) {
        (true, _) => "FAILED",
        (_, true) => "KILLED",
        _ => "SUCCESS",
    }),
];

const METRICS: [Metric; 25] = [
    (20, |m| m.deserialize_time),
    (21, |m| m.deserialize_cpu_time),
    (22, |m| m.run_time),
    (23, |m| m.cpu_time),
    (24, |m| m.peak_memory),
    (25, |m| m.result_size),
    (GC_TIME, |m| m.gc_time),
    (27, |m| m.serialization_time),
    (28, |m| m.memory_spilled),
    (29, |m| m.disk_spilled),
    (30, |m| m.input.bytes),
    (31, |m| m.input.records),
    (32, |m| m.output.bytes),
    (33, |m| m.output.records),
    (34, |m| m.shuffle_read.remote_blocks),
    (35, |m| m.shuffle_read.local_blocks),
    (36, |m| m.shuffle_read.fetch_wait),
    (37, |m| m.shuffle_read.remote_bytes),
    (38, |m| m.shuffle_read.remote_to_disk),
    (39, |m| m.shuffle_read.local_bytes),
    (40, |m| m.shuffle_read.records),
    (41, |m| m.shuffle_read.remote_requests),
    (42, |m| m.shuffle_write.bytes),
    (43, |m| m.shuffle_write.time),
    (44, |m| m.shuffle_write.records),
];

/// Every column number, for reading all of a task row.
pub fn all() -> Vec<u32> {
    let info = INFO.iter().map(|c| c.0);
    info.chain(TEXT.iter().map(|c| c.0)).chain(METRICS.iter().map(|c| c.0)).collect()
}

pub fn build(tasks: &[TaskEnd]) -> Vec<(u32, Column)> {
    let none = TaskMetrics::default();
    let mut columns = Vec::with_capacity(INFO.len() + TEXT.len() + METRICS.len());
    for (id, get) in INFO {
        columns.push((id, Column::Int(tasks.iter().map(get).collect())));
    }
    for (id, get) in TEXT {
        let mut text = StrBuilder::default();
        tasks.iter().for_each(|task| text.push(get(task)));
        columns.push((id, text.finish()));
    }
    for (id, get) in METRICS {
        let values = tasks.iter().map(|t| get(t.metrics.as_ref().unwrap_or(&none))).collect();
        columns.push((id, Column::Int(values)));
    }
    columns
}
```

- [ ] **Step 5: Write the conversion**

`crates/replay/src/convert.rs`:

```rust
//! Reads a log once: chunks are parsed in parallel, then applied in log order.
use crate::events::{Event, StageInfo, TaskEnd, parse};
use crate::{columns, log};
use anyhow::{Context, Result};
use prost::Message;
use rayon::prelude::*;
use shs_format::container::{BlockKind, Writer};
use shs_format::proto::{JobSummary, StageSummary, Summary};
use shs_format::tasks;
use std::collections::{BTreeMap, HashSet};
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

pub fn convert(log_path: &Path, out_dir: &Path) -> Result<Stats> {
    let files = log::files(log_path)?;
    let mut state = State::new(Writer::create(out_dir)?);
    let (send, receive) = sync_channel::<Result<Chunk>>(2 * rayon::current_num_threads());

    std::thread::scope(|scope| -> Result<()> {
        scope.spawn(move || {
            for file in files {
                if let Err(error) = read_file(file, &send) {
                    // The receiver only goes away after its own error, which is reported instead.
                    let _ = send.send(Err(error));
                    return;
                }
            }
        });
        let receive = receive; // dropped on error, which stops the reader
        let (mut file, mut lines_before) = (Arc::new(PathBuf::new()), 0);
        while let Ok(first) = receive.recv() {
            let mut batch = vec![first?];
            while batch.len() < rayon::current_num_threads() {
                let Ok(next) = receive.recv() else { break };
                batch.push(next?);
            }
            let parsed: Vec<Parsed> = batch.par_iter().map(parse_chunk).collect();
            for (chunk, parsed) in batch.iter().zip(parsed) {
                if file != chunk.path {
                    (file, lines_before) = (chunk.path.clone(), 0);
                }
                let (events, lines) = parsed.map_err(|(error, line)| {
                    let line = lines_before + line + 1;
                    error.context(format!("{}, line {line}", file.display()))
                })?;
                lines_before += lines;
                state.stats.bytes += chunk.text.len() as u64;
                for event in events {
                    state.apply(event)?;
                }
            }
        }
        Ok(())
    })?;
    state.finish()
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

/// A chunk's events and its number of lines, or the error and how many lines come before it.
type Parsed = Result<(Vec<Event>, usize), (anyhow::Error, usize)>;

fn parse_chunk(chunk: &Chunk) -> Parsed {
    let mut events = Vec::new();
    let mut lines = 0;
    for line in chunk.text.split_inclusive(|&byte| byte == b'\n') {
        let text = line.strip_suffix(b"\n").unwrap_or(line);
        if !text.is_empty() {
            events.extend(parse(text).map_err(|error| (error, lines))?);
        }
        lines += 1;
    }
    Ok((events, lines))
}

struct Stage {
    summary: StageSummary,
    running: HashSet<i64>,
    done: bool,
    tasks: Vec<TaskEnd>,
}

struct State {
    writer: Writer,
    summary: Summary,
    jobs: BTreeMap<u64, JobSummary>,
    open: BTreeMap<(u64, u64), Stage>,
    written: HashSet<(u64, u64)>,
    stats: Stats,
}

impl State {
    fn new(writer: Writer) -> Self {
        Self {
            writer,
            summary: Summary::default(),
            jobs: BTreeMap::new(),
            open: BTreeMap::new(),
            written: HashSet::new(),
            stats: Stats::default(),
        }
    }

    fn apply(&mut self, event: Event) -> Result<()> {
        self.stats.events += 1;
        match event {
            Event::LogStart(e) => self.summary.spark_version = e.version,
            Event::AppStart(e) => {
                self.summary.app_id = e.id.unwrap_or_default();
                self.summary.app_name = e.name;
                self.summary.started_ms = Some(e.time);
            }
            Event::AppEnd(e) => self.summary.ended_ms = Some(e.time),
            Event::JobStart(e) => {
                let job = JobSummary {
                    job_id: e.id,
                    submitted_ms: e.time,
                    stage_ids: e.stages,
                    ..Default::default()
                };
                self.jobs.insert(e.id, job);
            }
            Event::JobEnd(e) => {
                let Some(job) = self.jobs.get_mut(&e.id) else { return Ok(()) };
                job.completed_ms = e.time;
                job.succeeded = e.result.result == "JobSucceeded";
            }
            Event::StageSubmitted(e) => {
                if let Some(stage) = self.stage((e.info.id, e.info.attempt)) {
                    stage.describe(e.info);
                }
            }
            Event::StageCompleted(e) => {
                let key = (e.info.id, e.info.attempt);
                if let Some(stage) = self.stage(key) {
                    stage.describe(e.info);
                    stage.done = true;
                    self.close_if_finished(key)?;
                }
            }
            Event::TaskStart(e) => {
                if let Some(stage) = self.stage((e.stage, e.attempt)) {
                    stage.running.insert(e.info.id);
                }
            }
            Event::TaskEnd(e) => {
                let key = (e.stage, e.attempt);
                // Spark can drop events when its queue is full. Its UI has no row for a task without
                // a start, so skip it. Spark still counts it in the stage's totals; plan 2 adds that.
                let Some(stage) = self.open.get_mut(&key) else { return Ok(()) };
                if !stage.running.remove(&e.info.id) {
                    return Ok(());
                }
                match e.info.failed || e.info.killed {
                    true => stage.summary.failed_tasks += 1,
                    false => stage.summary.completed_tasks += 1,
                }
                stage.tasks.push(*e);
                self.stats.tasks += 1;
                self.close_if_finished(key)?;
            }
        }
        Ok(())
    }

    /// Finds or starts a stage. Returns `None` once its tasks are written, so it is written once.
    fn stage(&mut self, key: (u64, u64)) -> Option<&mut Stage> {
        if self.written.contains(&key) {
            return None;
        }
        Some(self.open.entry(key).or_insert_with(|| Stage {
            summary: StageSummary { stage_id: key.0, attempt: key.1, ..Default::default() },
            running: HashSet::new(),
            done: false,
            tasks: Vec::new(),
        }))
    }

    /// Tasks can end after their stage does, so both must be over before the tasks are written.
    fn close_if_finished(&mut self, key: (u64, u64)) -> Result<()> {
        if self.open.get(&key).is_some_and(|stage| stage.done && stage.running.is_empty()) {
            self.close(key)?;
        }
        Ok(())
    }

    fn close(&mut self, key: (u64, u64)) -> Result<()> {
        let Some(mut stage) = self.open.remove(&key) else { return Ok(()) };
        stage.tasks.sort_unstable_by_key(|task| task.info.id);
        let block = tasks::encode(stage.tasks.len(), &columns::build(&stage.tasks))?;
        self.writer.add(BlockKind::Tasks, key.0, key.1, &block)?;
        self.written.insert(key);
        self.summary.stages.push(stage.summary);
        Ok(())
    }

    fn finish(mut self) -> Result<Stats> {
        for key in self.open.keys().copied().collect::<Vec<_>>() {
            self.close(key)?;
        }
        self.summary.jobs = self.jobs.into_values().collect();
        self.summary.stages.sort_by_key(|stage| (stage.stage_id, stage.attempt));
        self.writer.add(BlockKind::Summary, 0, 0, &self.summary.encode_to_vec())?;
        self.writer.finish()?;
        Ok(self.stats)
    }
}

impl Stage {
    fn describe(&mut self, info: StageInfo) {
        self.summary.name = info.name;
        self.summary.num_tasks = info.tasks;
        self.summary.submitted_ms = info.submitted;
        self.summary.completed_ms = info.completed;
    }
}
```

- [ ] **Step 6: Run the tests**

Run: `cargo test -p shs-replay`
Expected: `6 passed`, `1 passed` and `4 passed`

- [ ] **Step 7: Commit**

```bash
git add crates/replay
git commit -m "feat: convert an event log into a history file"
```

### Task 5: Command line

**Files:**
- Create: `crates/cli/Cargo.toml`, `crates/cli/src/main.rs`
- Modify: `Cargo.toml`

**Interfaces:**
- Consumes: `convert`, `columns` (Task 4); `Reader`, `BlockKind` (Task 1); `TaskBlock` (Task 2).
- Produces: `shs convert <event log> <output folder>` and `shs bench <output folder>`.

- [ ] **Step 1: Create the program**

`Cargo.toml`:

```toml
[workspace]
resolver = "3"
members = ["crates/format", "crates/replay", "crates/cli"]

[workspace.package]
version = "0.1.0"
edition = "2024"
license = "Apache-2.0"

[workspace.dependencies]
anyhow = "1"
crc32c = "0.6"
prost = "0.14"
prost-build = "0.14"
protox = "0.9"
rayon = "1"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tempfile = "3"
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
prost.workspace = true
shs-format = { path = "../format" }
shs-replay = { path = "../replay" }
```

`crates/cli/src/main.rs`:

```rust
use anyhow::{Context, Result, bail, ensure};
use prost::Message;
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::Summary;
use shs_format::tasks::TaskBlock;
use shs_replay::{columns, convert::convert};
use std::path::Path;
use std::time::Instant;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["convert", log, out] => run_convert(Path::new(log), Path::new(out)),
        ["bench", dir] => run_bench(Path::new(dir)),
        _ => bail!("usage: shs convert <event log> <output folder> | shs bench <output folder>"),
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
    let summary = reader.read(BlockKind::Summary, 0, 0)?.context("no summary block")?;
    let summary = Summary::decode(summary.as_slice())?;
    println!(
        "open job: {:.1} ms ({} stages)",
        start.elapsed().as_secs_f64() * 1e3,
        summary.stages.len()
    );

    let stage = summary.stages.iter().max_by_key(|s| s.completed_tasks).context("no stages")?;
    let start = Instant::now();
    let bytes =
        reader.read(BlockKind::Tasks, stage.stage_id, stage.attempt)?.context("no tasks")?;
    let block = TaskBlock::parse(bytes)?;
    ensure!(block.rows() > 0, "the largest stage has no tasks");
    let rows = block.page(columns::GC_TIME, columns::TASK_ID, true, 0, 20)?;
    for column in columns::all() {
        std::hint::black_box((block.column(column)?, &rows));
    }
    println!(
        "sorted page of {} tasks: {:.1} ms",
        block.rows(),
        start.elapsed().as_secs_f64() * 1e3
    );
    Ok(())
}
```

- [ ] **Step 2: Check the whole workspace**

Run: `cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test`
Expected: no warnings, 19 tests pass

- [ ] **Step 3: Check the usage message**

Run: `cargo run -q --bin shs`
Expected: `Error: usage: shs convert <event log> <output folder> | shs bench <output folder>`

- [ ] **Step 4: Commit**

```bash
git add Cargo.toml Cargo.lock crates/cli
git commit -m "feat: add convert and bench commands"
```

### Task 6: Speed and size test

**Files:**
- Create: `bench/seed_log.py`, `bench/large_log.py`, `bench/wide_log.py`, `bench/README.md`

**Interfaces:**
- Consumes: `shs convert` and `shs bench` (Task 5).
- Produces: measured results against the targets, in `bench/README.md`.

- [ ] **Step 1: Add the log generators**

`bench/seed_log.py`:

```python
"""Runs three 10,000-task queries, about a minute, with event logging on. Usage: seed_log.py OUT_FOLDER"""
import os
import sys

from pyspark.sql import SparkSession

out = os.path.abspath(sys.argv[1])
os.makedirs(out, exist_ok=True)
spark = (
    SparkSession.builder.master("local[8]")
    .appName("bench")
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.dir", f"file://{out}")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.shuffle.partitions", "10000")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
for _ in range(3):
    counts = spark.range(0, 20000, 1, 16).selectExpr("id % 997 k", "id v").groupBy("k").count()
    counts.write.format("noop").mode("overwrite").save()
spark.stop()
```

`bench/large_log.py`:

```python
"""Repeats a small event log into a large rolling one, with new IDs, times and metric values.
Usage: large_log.py SEED_LOG_FOLDER COPIES OUT_FOLDER   (180 copies give about 34 GB of JSON)"""
import glob
import io
import os
import random
import re
import sys
from multiprocessing import Pool

import zstandard

APP = "app-bigbench-0001"
COPIES_PER_FILE = 4
MIN_COPY_SPAN_MS = 70_000
TIMES = {"Launch Time", "Finish Time", "Submission Time", "Completion Time", "time", "Getting Result Time"}
METRICS = [
    "Executor Run Time", "Executor CPU Time", "Executor Deserialize Time", "Executor Deserialize CPU Time",
    "JVM GC Time", "Result Size", "Shuffle Bytes Written", "Shuffle Write Time", "Peak Execution Memory",
]
IDS = ["Job ID", "Stage ID", "Task ID", "executionId", "rootExecutionId"]
NUMBER = re.compile(r'"(%s)":(\d+)' % "|".join(IDS + sorted(TIMES) + METRICS))
# A stage's own parents are followed by "Details". Other "Parent IDs" belong to RDDs.
STAGE_IDS = re.compile(r'("Stage IDs":\[|"Parent IDs":\[(?=[\d,]*\],"Details"))([\d,]*)\]')
FINISHED = re.compile(r'"(?:Finish Time|Submission Time|Completion Time|time)":(\d+)')
SQL_ID = re.compile(r'"spark\.sql\.execution(\.root)?\.id":"(\d+)"')


def read_seed(folder):
    files = glob.glob(f"{folder}/events_*.zstd")
    files.sort(key=lambda path: int(re.search(r"events_(\d+)", path)[1]))
    lines = []
    for path in files:
        with open(path, "rb") as raw:
            reader = zstandard.ZstdDecompressor().stream_reader(raw, read_across_frames=True)
            lines += io.TextIOWrapper(reader, encoding="utf8").read().splitlines()
    first = next(i for i, line in enumerate(lines) if "SQLExecutionStart" in line[:120])
    last = next(i for i, line in enumerate(lines) if "SparkListenerApplicationEnd" in line[:60])
    return lines[:first], lines[first:last], lines[last:]


def id_steps(body):
    def count(key):
        return max(int(value) for line in body for value in re.findall(rf'"{key}":(\d+)', line)) + 1

    steps = {key: count(key) for key in IDS[:4]}
    steps["rootExecutionId"] = steps["executionId"]
    return steps


def copy_span(body):
    times = [int(value) for line in body for value in FINISHED.findall(line) if value != "0"]
    return max(MIN_COPY_SPAN_MS, max(times) - min(times) + 1000)


def shift(line, copy, span, steps, rng):
    def number(match):
        key, value = match[1], int(match[2])
        if key in steps:
            value += copy * steps[key]
        elif key in TIMES:
            value += copy * span if value else 0
        else:
            value = int(value * rng.uniform(0.6, 1.6)) + rng.randrange(4)
        return f'"{key}":{value}'

    line = NUMBER.sub(number, line)
    if "SparkListenerTask" in line[:40]:
        return line
    move = lambda ids: ",".join(str(int(i) + copy * steps["Stage ID"]) for i in ids.split(",") if i)
    line = STAGE_IDS.sub(lambda m: m[1] + move(m[2]) + "]", line)
    query = lambda m: f'"spark.sql.execution{m[1] or ""}.id":"{int(m[2]) + copy * steps["executionId"]}"'
    return SQL_ID.sub(query, line)


def write_file(job):
    seed, number, copies, is_last, out = job
    head, body, tail = read_seed(seed)
    span, steps, rng = copy_span(body), id_steps(body), random.Random(number)
    raw = tasks = 0
    with open(f"{out}/events_{number}_{APP}.zstd", "wb") as file:
        with zstandard.ZstdCompressor().stream_writer(file) as stream:

            def write(line):
                nonlocal raw
                data = (line + "\n").encode()
                raw += len(data)
                stream.write(data)

            for line in head if number == 1 else head[:1]:
                write(re.sub(r'"App ID":"[^"]+"', f'"App ID":"{APP}"', line))
            for copy in copies:
                for line in body:
                    write(shift(line, copy, span, steps, rng))
                    tasks += line.startswith('{"Event":"SparkListenerTaskEnd"')
            if is_last:
                end = lambda m: f'"Timestamp":{int(m[1]) + copies[-1] * span}'
                for line in tail:
                    write(re.sub(r'"Timestamp":(\d+)', end, line))
    return raw, tasks


def main(seed, copies, target):
    copies = int(copies)
    out = f"{target}/eventlog_v2_{APP}"
    os.makedirs(out)
    open(f"{out}/appstatus_{APP}", "w").close()
    groups = [range(i, min(i + COPIES_PER_FILE, copies)) for i in range(0, copies, COPIES_PER_FILE)]
    jobs = [(seed, i + 1, group, i == len(groups) - 1, out) for i, group in enumerate(groups)]
    with Pool() as pool:
        results = pool.map(write_file, jobs, chunksize=1)
    print(f"{sum(r[0] for r in results) / 1e9:.1f} GB of JSON, {sum(r[1] for r in results)} tasks")


if __name__ == "__main__":
    main(*sys.argv[1:])
```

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
    done = next(line for line in events("StageCompleted") if STAGE_ID.search(line)[1] == stage)

    with open(target, "wb") as raw, zstandard.ZstdCompressor().stream_writer(raw) as out:

        def write(line):
            out.write((line + "\n").encode())

        for line in events("LogStart") + events("ApplicationStart"):
            write(line)
        for task in range(TASKS):
            ids = f'"Task ID":{task},"Index":{task}'
            write(TASK_IDS.sub(ids, start, count=1))
            end = STAGE_ID.sub(f'"Stage ID":{stage}', ends[task % len(ends)], count=1)
            write(TASK_IDS.sub(ids, end, count=1))
        write(done)


if __name__ == "__main__":
    main(*sys.argv[1:])
```

- [ ] **Step 2: Generate the logs**

This needs Rust, Java 17 or later, Python 3 and about 2 GB of disk, and takes about 8 minutes.

```bash
python3 -m venv /tmp/shs-venv && /tmp/shs-venv/bin/pip install pyspark==4.3.0 zstandard
/tmp/shs-venv/bin/python bench/seed_log.py /tmp/shs-seed
/tmp/shs-venv/bin/python bench/large_log.py /tmp/shs-seed/eventlog_v2_* 180 /tmp/shs-large
/tmp/shs-venv/bin/python bench/wide_log.py /tmp/shs-large/eventlog_v2_app-bigbench-0001/events_1_app-bigbench-0001.zstd /tmp/shs-wide.zstd
```

Expected: `large_log.py` prints about 34 GB of JSON and 5,408,640 tasks.

- [ ] **Step 3: Convert and time them**

```bash
cargo build --release
./target/release/shs convert /tmp/shs-large/eventlog_v2_app-bigbench-0001 /tmp/shs-out-large
./target/release/shs bench /tmp/shs-out-large
./target/release/shs convert /tmp/shs-wide.zstd /tmp/shs-out-wide
./target/release/shs bench /tmp/shs-out-wide
```

Run each `bench` command five times and note the range. Expected: the conversions report 5,408,640 and 100,000 tasks. Times from the trial run of this code on 4 cores:

| Measure | Target | Trial run |
| --- | --- | --- |
| Convert 33.9 GB of JSON, 5,408,640 tasks | under 423 s, a third of Spark's 1,270 s to disk | 34.4 s, 78 MB peak memory |
| Stored size | under 775 MB, the zstd log | 122 MB |
| Open the job (index and summary) | under 500 ms | 0.5 to 0.9 ms, up to 9 ms with a cold cache |
| Sorted page of 100,000 tasks, all columns decoded | under 200 ms | 25 to 32 ms, cold or cached |

Peak memory is `ru_maxrss` from Python's `resource.getrusage(resource.RUSAGE_CHILDREN)` after running the command as a child process. A cold cache means the file was dropped with `os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)` first.

Read these with care, and keep these notes in the README:

- "Events" counts only the kinds this step uses, so it is lower than the number of lines in the log.
- The converter does less than Spark here. SQL plans, per-operator metrics, executors and the environment come in plan 2, and will add time and size.
- It used 85 s of processor time across several cores, so part of the gain over Spark is parallel work.
- The read times leave out HTTP and page building.
- The logs repeat one small job. Real logs may compress less well, which also makes reading slower.

- [ ] **Step 4: Record the results**

Write `bench/README.md` with the machine's core count, the four commands above, the numbers they printed, and this Spark baseline for a log of the same size and shape:

| Spark 4.3.0 history server, 33.9 GB of JSON, 4 cores | First open | Peak memory |
| --- | --- | --- |
| Saving to disk (RocksDB, Protobuf), 4 GB heap | 1,270 s | 1.5 GB |
| Reopening that saved copy after a restart | 1.5 s | 0.8 GB |
| In memory, 10 GB heap | 370 s | 4.7 GB |
| In memory, default 1 GB heap | fails after 267 s, out of memory | 1.3 GB |

Spark's saved copy takes 1,660 MB. Once the job is open, its pages take up to 0.3 s, apart from the first stage page in memory at 2.8 s.

If a target is missed, say which one and by how much, and stop for a decision before plan 2.

- [ ] **Step 5: Commit**

```bash
git add bench
git commit -m "bench: add large log generators and first results"
```
