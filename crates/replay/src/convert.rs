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
