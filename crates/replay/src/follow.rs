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
const ENDS: [&str; 2] =
    ["{\"Event\":\"SparkListenerApplicationEnd\"", "{\"Event\":\"SparkFastHistoryEnd\""];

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
    // Without an application there is nothing to save yet.
    while let Some(text) = next(&lines, (changed && state.has_app()).then_some(save_at)) {
        let text = text?;
        if !text.is_empty() {
            changed = true;
            if stopped {
                read_end(&text, &mut state);
            } else {
                let cut_off = !text.ends_with(b"\n");
                let chunk = Chunk { path: path.clone(), text };
                let parsed = parse_chunk(&chunk);
                for event in parsed.events {
                    state.apply(event, &mut writer)?;
                }
                if let Some(problem) = parsed.problem {
                    // As the last line is when Spark was killed.
                    if !(cut_off && matches!(problem.kind, Kind::BrokenEnd)) {
                        report(&format!("the other events are ignored: {:#}", problem.error));
                    }
                    stopped = true;
                    read_end(&chunk.text, &mut state); // it can be in the same lines
                }
            }
        }
        if changed && Instant::now() >= save_at && state.has_app() {
            let start = Instant::now();
            changed = false;
            if let Err(error) = writer.save().and_then(|save| state.clone().finish(save)) {
                report(&format!("could not save, will try again: {error:#}"));
                changed = true;
            }
            save_at = Instant::now() + interval.max(start.elapsed() * SAVE_SHARE);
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

/// After an event that can't be read, Spark's list of applications still knows the end. What our
/// plugin says at the end counts too.
fn read_end(text: &[u8], state: &mut State) {
    let text = String::from_utf8_lossy(text);
    for line in text.lines().filter(|line| ENDS.iter().any(|end| line.starts_with(end))) {
        match parse(line) {
            Ok(Some(Event::AppEnd(end))) => state.listed_end(end),
            Ok(Some(Event::WriterEnd(end))) => state.dropped_events = end.dropped,
            _ => {}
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
