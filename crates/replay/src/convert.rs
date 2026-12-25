//! Reads a log once: chunks are parsed in parallel, then applied in log order.
use crate::events::{Event, parse};
use crate::limits::Limits;
use crate::log::{self, EventLog};
use crate::state::State;
use anyhow::{Context, Result};
use rayon::prelude::*;
use serde_json::error::Category;
use shs_format::container::Writer;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::{SyncSender, sync_channel};

const CHUNK_BYTES: usize = 4 << 20;
/// Spark skips longer lines.
const MAX_LINE_BYTES: usize = 256 << 20;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Stats {
    pub bytes: u64,
    pub events: u64,
    pub tasks: u64,
    /// Why the rest of the log was not read. Like Spark, we stop at an event that lacks a field.
    pub stopped: Option<String>,
}

/// Whole lines from one log file.
struct Chunk {
    path: Arc<PathBuf>,
    text: Vec<u8>,
}

/// A reader, the parsers and this thread each work ahead of the next, a few chunks at most.
pub fn convert(log: &EventLog, out_dir: &Path, limits: &Limits) -> Result<Stats> {
    let mut state = State::new(Writer::create(out_dir)?, log.modified, limits.clone());
    let mut stats = Stats::default();
    let threads = rayon::current_num_threads();
    let (send_chunk, chunks) = sync_channel::<Result<Chunk>>(threads);
    let (send_parsed, parsed) = sync_channel::<Result<Vec<Parsed>>>(1);

    std::thread::scope(|scope| -> Result<()> {
        scope.spawn(move || {
            for file in &log.files {
                if let Err(error) = read_file(file, !log.completed, &send_chunk) {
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
        let parsed = parsed; // dropped on return, which stops the other two
        let (mut file, mut lines_before) = (Arc::new(PathBuf::new()), 0);
        let mut broken_end: Option<anyhow::Error> = None;
        for batch in &parsed {
            for chunk in batch? {
                if file != chunk.path {
                    (file, lines_before) = (chunk.path, 0);
                } else if let Some(error) = broken_end {
                    return Err(error); // it was not the end of the file
                }
                broken_end = None;
                stats.bytes += chunk.bytes;
                stats.events += chunk.events.len() as u64;
                for event in chunk.events {
                    state.apply(event)?;
                }
                if let Some(problem) = chunk.problem {
                    let line = lines_before + chunk.lines + 1;
                    let error = problem.error.context(format!("{}, line {line}", file.display()));
                    match problem.kind {
                        Kind::Unexpected => {
                            stats.stopped = Some(format!("{error:#}"));
                            return Ok(());
                        }
                        // An application that was killed can leave half a line.
                        Kind::BrokenEnd if !log.completed => broken_end = Some(error),
                        _ => return Err(error),
                    }
                }
                lines_before += chunk.lines;
            }
        }
        Ok(())
    })?;
    stats.tasks = state.finish()?;
    Ok(stats)
}

fn read_file(path: &Path, cut_off_is_end: bool, send: &SyncSender<Result<Chunk>>) -> Result<()> {
    let path = Arc::new(path.to_owned());
    let mut input = log::open(&path, cut_off_is_end)?;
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
    events: Vec<Event>,
    /// All lines, or how many come before the problem.
    lines: usize,
    problem: Option<Problem>,
}

struct Problem {
    error: anyhow::Error,
    kind: Kind,
}

enum Kind {
    /// Not JSON.
    Broken,
    /// Not JSON, but nothing follows it in this chunk.
    BrokenEnd,
    /// Not what the event should look like.
    Unexpected,
}

fn parse_chunk(chunk: Chunk) -> Parsed {
    let bytes = chunk.text.len() as u64;
    let mut parsed =
        Parsed { path: chunk.path, bytes, events: Vec::new(), lines: 0, problem: None };
    // Checked once here, so that the JSON parser needn't check each string.
    let (text, invalid) = match std::str::from_utf8(&chunk.text) {
        Ok(text) => (text, None),
        Err(error) => {
            let valid = &chunk.text[..error.valid_up_to()];
            let start = valid.iter().rposition(|&byte| byte == b'\n').map_or(0, |end| end + 1);
            let last = !chunk.text[start..].contains(&b'\n');
            (std::str::from_utf8(&valid[..start]).unwrap_or_default(), Some((error, last)))
        }
    };
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        if !line.is_empty() && line.len() <= MAX_LINE_BYTES {
            match parse(line) {
                Ok(event) => parsed.events.extend(event),
                Err(error) => {
                    let json = error.downcast_ref::<serde_json::Error>().map(|e| e.classify());
                    let kind = match json {
                        Some(Category::Syntax | Category::Eof) if lines.next().is_some() => {
                            Kind::Broken
                        }
                        Some(Category::Syntax | Category::Eof) => Kind::BrokenEnd,
                        _ => Kind::Unexpected,
                    };
                    parsed.problem = Some(Problem { error, kind });
                    return parsed;
                }
            }
        }
        parsed.lines += 1;
    }
    parsed.problem = invalid.map(|(error, last)| Problem {
        error: error.into(),
        kind: if last { Kind::BrokenEnd } else { Kind::Broken },
    });
    parsed
}
