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
