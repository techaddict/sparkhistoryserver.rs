//! Reads a log once: chunks are parsed in parallel, then applied in log order.
use crate::count::Has;
use crate::events::{AppEnd, Event, parse};
use crate::limits::Limits;
use crate::log::{self, EventLog};
use crate::state::State;
use anyhow::{Context, Result};
use rayon::prelude::*;
use serde_json::error::Category;
use shs_format::container::Writer;
use shs_format::place::Place;
use shs_format::proto::App;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::mpsc::{SyncSender, sync_channel};

const CHUNK_BYTES: usize = 4 << 20;
/// `spark.history.fs.endEventReparseChunkSize`. Spark takes it off the size of the file on disk,
/// also when that is compressed.
const LIST_TAIL_BYTES: u64 = 1 << 20;
/// How much of a log is read to find the start of its application, and how much text that may give.
/// Only the environment comes before it.
const START_BYTES: usize = 1 << 18;
const START_TEXT: u64 = 1 << 23;
/// The events that Spark reads for its list of applications.
const LISTED: [&[u8]; 4] =
    [b"ApplicationStart\"", b"ApplicationEnd\"", b"LogStart\"", b"EnvironmentUpdate\","];

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Stats {
    pub bytes: u64,
    pub events: u64,
    pub tasks: u64,
    /// Why the rest of the log was not read. Like Spark, we stop at an event that lacks a field.
    pub stopped: Option<String>,
}

/// Whole lines from one log file.
pub(crate) struct Chunk {
    pub path: Arc<Place>,
    pub text: Vec<u8>,
}

pub fn convert(log: &EventLog, out_dir: &Path, limits: &Limits) -> Result<Stats> {
    convert_counted(log, out_dir, limits, &Arc::default())
}

/// Also counts how many bytes of the log's files were read. A reader, the parsers and this thread
/// each work ahead of the next, a few chunks at most.
pub fn convert_counted(
    log: &EventLog,
    out_dir: &Path,
    limits: &Limits,
    read: &Arc<AtomicU64>,
) -> Result<Stats> {
    convert_checked(log, out_dir, limits, read, |_, _| Ok(()))
}

/// The same, but leaves no file when `check` fails. That gets the application, and a way to find out
/// what else the file has, which takes a while for a large one.
pub fn convert_checked(
    log: &EventLog,
    out_dir: &Path,
    limits: &Limits,
    read: &Arc<AtomicU64>,
    check: impl Fn(&App, &mut dyn FnMut() -> Result<Has>) -> Result<()>,
) -> Result<Stats> {
    let mut writer = Writer::create_own(out_dir)?;
    let mut state = State::new(log, limits.clone());
    let mut stats = Stats::default();
    let threads = rayon::current_num_threads();
    let (send_chunk, chunks) = sync_channel::<Result<Chunk>>(threads);
    let (send_parsed, parsed) = sync_channel::<Result<Vec<Parsed>>>(1);

    std::thread::scope(|scope| -> Result<()> {
        scope.spawn(move || {
            for file in &log.files {
                let sent = read_file(file, !log.completed, limits.max_line, read, &send_chunk);
                if let Err(error) = sent {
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
                let batch = batch.into_par_iter();
                let batch = batch.map(|chunk| parse_chunk(&chunk, limits.max_line)).collect();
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
        let (mut file, mut lines_before) = (Arc::new(Place::from("")), 0);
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
                    state.apply(event, &mut writer)?;
                }
                if let Some(problem) = chunk.problem {
                    let line = lines_before + chunk.lines + 1;
                    let error = problem.error.context(format!("{file}, line {line}"));
                    match problem.kind {
                        Kind::Unexpected => {
                            state.stopped = format!("{error:#}");
                            stats.stopped = Some(state.stopped.clone());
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
    // Of a log in progress, Spark's list needs no more than the start and the environment.
    if stats.stopped.is_some()
        && log.completed
        && let Some(end) = find_end(log, limits.max_line)?
    {
        state.listed_end(end);
    }
    let app = state.app().cloned();
    let (tasks, mut writer) = state.write(writer).map_err(|error| match &stats.stopped {
        Some(stopped) => error.context(stopped.clone()),
        None => error,
    })?;
    stats.tasks = tasks;
    if let Some(app) = app {
        check(&app, &mut || Has::written(&mut writer, tasks))?;
    }
    writer.finish()?;
    Ok(stats)
}

/// What the start of a log says about its application. `None` when that is not there.
pub fn read_start(log: &EventLog) -> Result<Option<App>> {
    let Some(first) = log.files.first() else { return Ok(None) };
    let mut input = BufReader::new(log::open_start(first, START_BYTES)?.take(START_TEXT));
    let (mut version, mut line) = (String::new(), Vec::new());
    // The last line can be cut off. The bytes are already here, so an error means that they are
    // damaged.
    while input.read_until(b'\n', &mut line).is_ok() && line.ends_with(b"\n") {
        let text = String::from_utf8_lossy(&line);
        let text = text.trim_end_matches(['\r', '\n']);
        let event = if text.is_empty() { Ok(None) } else { parse(text) };
        line.clear();
        match event {
            Ok(Some(Event::LogStart(start))) => version = start.version,
            Ok(Some(Event::AppStart(start))) => {
                let Some(id) = start.id.filter(|id| !id.is_empty()) else { break };
                return Ok(Some(App {
                    id,
                    name: start.name,
                    attempt_id: start.attempt,
                    start_time: start.time,
                    spark_user: start.user,
                    app_spark_version: version,
                    ..Default::default()
                }));
            }
            Ok(_) => {}
            Err(_) => break,
        }
    }
    Ok(None)
}

/// Finds the application's end as Spark does for its list of applications: near the end of the last
/// file, or else by reading the whole log.
fn find_end(log: &EventLog, max_line: usize) -> Result<Option<AppEnd>> {
    let mut end = None;
    if let Some(last) = log.files.last() {
        let size = last.entry()?.with_context(|| format!("{last} is gone"))?.size;
        last_end(last, size.saturating_sub(LIST_TAIL_BYTES), max_line, &mut end)?;
    }
    if end.is_none() {
        for file in &log.files {
            if !last_end(file, 0, max_line, &mut end)? {
                break;
            }
        }
    }
    Ok(end)
}

/// Looks only at the events that Spark's list needs. Returns false if one of them is bad, as Spark
/// then reads no further.
fn last_end(path: &Place, skip: u64, max_line: usize, end: &mut Option<AppEnd>) -> Result<bool> {
    let mut input = log::open(path, false)?;
    let context = || format!("read {path}");
    std::io::copy(&mut (&mut input).take(skip), &mut std::io::sink()).with_context(context)?;
    let (mut carry, mut text) = (Vec::new(), Vec::new());
    while log::next_chunk(&mut *input, &mut carry, &mut text, CHUNK_BYTES, max_line)
        .with_context(context)?
    {
        for line in text.split(|&byte| byte == b'\n') {
            let name = line.strip_prefix(b"{\"Event\":\"SparkListener");
            if !name.is_some_and(|name| LISTED.iter().any(|listed| name.starts_with(listed))) {
                continue;
            }
            match std::str::from_utf8(line).map(parse) {
                Ok(Ok(Some(Event::AppEnd(event)))) => *end = Some(event),
                Ok(Ok(_)) => {}
                _ => return Ok(false),
            }
        }
    }
    Ok(true)
}

fn read_file(
    path: &Place,
    cut_off_is_end: bool,
    max_line: usize,
    read: &Arc<AtomicU64>,
    send: &SyncSender<Result<Chunk>>,
) -> Result<()> {
    let path = Arc::new(path.clone());
    let mut input = log::open_counted(&path, cut_off_is_end, read)?;
    let mut carry = Vec::new();
    loop {
        let mut text = Vec::with_capacity(CHUNK_BYTES + (64 << 10));
        let more = log::next_chunk(&mut *input, &mut carry, &mut text, CHUNK_BYTES, max_line)
            .with_context(|| format!("read {path}"))?;
        if !more || send.send(Ok(Chunk { path: path.clone(), text })).is_err() {
            return Ok(());
        }
    }
}

pub(crate) struct Parsed {
    path: Arc<Place>,
    bytes: u64,
    pub events: Vec<Event>,
    /// All lines, or how many come before the problem.
    lines: usize,
    pub problem: Option<Problem>,
}

pub(crate) struct Problem {
    pub error: anyhow::Error,
    pub kind: Kind,
}

pub(crate) enum Kind {
    /// Not JSON.
    Broken,
    /// Not JSON, but nothing follows it in this chunk.
    BrokenEnd,
    /// Not what the event should look like.
    Unexpected,
}

pub(crate) fn parse_chunk(chunk: &Chunk, max_line: usize) -> Parsed {
    let bytes = chunk.text.len() as u64;
    let mut parsed =
        Parsed { path: chunk.path.clone(), bytes, events: Vec::new(), lines: 0, problem: None };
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
        if !line.is_empty() && line.len() <= max_line {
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
