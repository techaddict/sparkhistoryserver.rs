//! Turns the events of a running application into a history file, as they come from our plugin.
use crate::convert::{Chunk, Kind, parse_chunk};
use crate::events::{Event, parse};
use crate::limits::Limits;
use crate::memory;
use crate::state::State;
use anyhow::{Context, Result};
use shs_format::container::{INDEX_NAME, Writer};
use shs_format::place::Place;
use std::io::{ErrorKind, Read};
use std::path::Path;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const READ_BYTES: usize = 1 << 20;
/// Saving takes at most this part of the time, so that a large application is saved less often.
const SAVE_SHARE: u32 = 20;
/// Of what a save replaces, at most this much is written in a second.
const SAVE_BYTES: u64 = 1 << 20;
const ENDS: [&str; 2] =
    ["{\"Event\":\"SparkListenerApplicationEnd\"", "{\"Event\":\"SparkFastHistoryEnd\""];

/// What the thread with the state waits for.
enum Message {
    Lines(Vec<u8>),
    /// A line that was too long.
    Skipped,
    /// Nothing more comes, or it can't be read.
    End(Result<()>),
    /// A save ended. Has the size of what the next one replaces.
    Saved(Result<u64>),
}

/// Reads events until the end of `input`, and writes the history file in `dir`. Until then, what
/// came in is saved every `interval`, so that a server can show the application, and so that not
/// much is lost when this program is killed. `report` is told what went wrong but didn't end it.
///
/// Stays below `memory` bytes, if the program counts them: what Spark would have dropped is then
/// left out. If that is not enough, or an event is bad, only the end of the application still counts.
pub fn follow(
    input: impl Read + Send + 'static,
    dir: &Path,
    limits: &Limits,
    interval: Duration,
    memory: usize,
    mut report: impl FnMut(&str),
) -> Result<()> {
    let mut writer = Writer::create(dir)?;
    let mut state = State::live(limits.clone());
    let (send, messages) = channel();
    // When the disk is slow or many events come at once, they wait here. Spark's own queue drops
    // what it has no room for.
    let waiting = Arc::new(Waiting { bytes: Mutex::default(), changed: Condvar::new() });
    let (room, sender, most) = (waiting.clone(), send.clone(), memory / 8);
    std::thread::spawn(move || read_lines(input, most, &room, &sender));

    // The rest is for what the count lacks, and for what a save and the end need.
    let (enough, most) = (memory / 2, memory / 4 * 3);
    let megabytes = memory >> 20;
    let path = Arc::new(Place::from("the events"));
    let mut save_at = Instant::now() + interval;
    let mut saving: Option<JoinHandle<()>> = None;
    let (mut changed, mut stopped) = (false, false);
    // How much memory was in use after the last try to forget something.
    let (mut forgot, mut tried) = (false, 0);
    loop {
        // Without an application there is nothing to save yet.
        let can_save = changed && saving.is_none() && state.has_app();
        match next(&messages, can_save.then_some(save_at)) {
            Some(Message::Lines(text)) if !text.is_empty() => {
                waiting.remove(text.len());
                changed |= !stopped;
                if stopped {
                    read_end(&text, &mut state);
                } else {
                    let cut_off = !text.ends_with(b"\n");
                    let chunk = Chunk { path: path.clone(), text };
                    let parsed = parse_chunk(&chunk, usize::MAX); // `read_lines` has a limit
                    for event in parsed.events {
                        state.apply(event, &mut writer)?;
                    }
                    if let Some(problem) = parsed.problem {
                        // As the last line is when Spark was killed.
                        if !(cut_off && matches!(problem.kind, Kind::BrokenEnd)) {
                            state.stopped = format!("{:#}", problem.error);
                            report(&format!("the other events are ignored: {}", state.stopped));
                        }
                        stopped = true;
                        read_end(&chunk.text, &mut state); // it can be in the same lines
                    }
                }
            }
            Some(Message::Lines(_)) | None => {}
            Some(Message::Skipped) => report("left out an event that is too long"),
            Some(Message::End(result)) => {
                result?;
                break;
            }
            Some(Message::Saved(result)) => {
                saving = None;
                let bytes = result.unwrap_or_else(|error| {
                    report(&format!("could not save, will try again: {error:#}"));
                    changed = true;
                    0
                });
                save_at = save_at.max(Instant::now() + Duration::from_secs(bytes / SAVE_BYTES));
            }
        }
        tried = tried.min(memory::used());
        if !stopped && memory::used() > enough {
            // What a save still needs is only free after it.
            if memory::used() > most
                && let Some(save) = saving.take()
            {
                let _ = save.join();
            }
            // This looks at everything, so not for each event.
            if saving.is_none() && memory::used() > (tried + memory / 64).min(most) {
                let got = state.forget_dropped(&mut writer, || memory::used() < enough / 8 * 7)?;
                tried = memory::used();
                if got && !std::mem::replace(&mut forgot, true) {
                    report(&format!(
                        "the history needs more than {megabytes} MB of memory, so what Spark's own \
                         UI drops is left out from now on"
                    ));
                }
            }
            if memory::used() > most {
                state.stopped = format!(
                    "the history needs more than {megabytes} MB of memory also without what Spark's \
                     own UI drops"
                );
                report(&format!("{}, so it ends here", state.stopped));
                stopped = true;
            }
        }
        if can_save && changed && saving.is_none() && Instant::now() >= save_at {
            changed = false;
            save_at = Instant::now() + interval;
            // Events make copies of what they change during the save. When there may be no room for
            // those, they wait.
            let wait = memory::used() > most / 2;
            match save(&mut state, &mut writer, dir, &send, wait) {
                Ok(thread) => saving = Some(thread),
                Err(error) => drop(send.send(Message::Saved(Err(error)))),
            }
        }
    }
    if let Some(save) = saving {
        let _ = save.join();
    }
    state.finish(writer).map(drop)
}

/// Saves in a thread of its own, so that events don't wait for the disk. With `wait`, this returns
/// when the thread no longer needs the state.
fn save(
    state: &mut State,
    writer: &mut Writer,
    dir: &Path,
    send: &Sender<Message>,
    wait: bool,
) -> Result<JoinHandle<()>> {
    let start = Instant::now();
    let (copy, save) = state.save(writer)?;
    let (index, send) = (dir.join(INDEX_NAME), send.clone());
    let (written, all_written) = channel::<()>();
    let work = move || {
        let result = copy.write(save);
        drop(written);
        let result = result.and_then(|(_, save)| save.finish());
        let result = result.and_then(|()| Ok(index.metadata()?.len()));
        // As if the file was larger.
        let slow = u64::from(SAVE_SHARE) * start.elapsed().as_millis() as u64 * SAVE_BYTES / 1000;
        let _ = send.send(Message::Saved(result.map(|bytes| bytes.max(slow))));
    };
    let thread = std::thread::Builder::new().spawn(work)?;
    if wait {
        let _ = all_written.recv(); // fails when the thread drops the other side
    }
    Ok(thread)
}

/// `None` when it is time to save.
fn next(messages: &Receiver<Message>, save_at: Option<Instant>) -> Option<Message> {
    match save_at {
        Some(at) => messages.recv_timeout(at.saturating_duration_since(Instant::now())).ok(),
        None => messages.recv().ok(), // we have a sender too, so there is always one
    }
}

/// How many bytes were read and wait.
struct Waiting {
    bytes: Mutex<usize>,
    changed: Condvar,
}

impl Waiting {
    /// Waits until there is room, but takes any number when nothing else waits.
    fn add(&self, new: usize, most: usize) {
        let bytes = self.bytes.lock().unwrap_or_else(PoisonError::into_inner);
        let full = |bytes: &mut usize| *bytes > 0 && *bytes + new > most;
        *self.changed.wait_while(bytes, full).unwrap_or_else(PoisonError::into_inner) += new;
    }

    fn remove(&self, old: usize) {
        *self.bytes.lock().unwrap_or_else(PoisonError::into_inner) -= old;
        self.changed.notify_one();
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

/// Sends whole lines as soon as they are there. No more than `most` bytes of them wait, and a line
/// that is longer is left out.
fn read_lines(mut input: impl Read, most: usize, waiting: &Waiting, send: &Sender<Message>) {
    let mut text = Vec::new();
    let mut buffer = vec![0; READ_BYTES];
    let mut skipping = false;
    let lines = |text: Vec<u8>| {
        waiting.add(text.len(), most);
        send.send(Message::Lines(text)).is_ok()
    };
    loop {
        let read = match input.read(&mut buffer) {
            Ok(read) => read,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => {
                let _ = send.send(Message::End(Err(error).context("read the events")));
                return;
            }
        };
        if read == 0 {
            lines(text); // a last line that was cut off
            let _ = send.send(Message::End(Ok(())));
            return;
        }
        let mut new = &buffer[..read];
        if skipping {
            let Some(end) = new.iter().position(|&byte| byte == b'\n') else { continue };
            (new, skipping) = (&new[end + 1..], false);
        }
        let Some(end) = new.iter().rposition(|&byte| byte == b'\n') else {
            text.extend_from_slice(new);
            if text.len() > most {
                (text, skipping) = (Vec::new(), true);
                let _ = send.send(Message::Skipped);
            }
            continue;
        };
        text.extend_from_slice(&new[..=end]);
        let rest = new[end + 1..].to_vec();
        if !lines(std::mem::replace(&mut text, rest)) {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn only_so_many_bytes_wait() {
        let (input, mut output) = std::io::pipe().unwrap();
        std::thread::spawn(move || while output.write_all(&[b'\n'; 10_000]).is_ok() {});
        let (send, messages) = channel();
        let waiting = Arc::new(Waiting { bytes: Mutex::default(), changed: Condvar::new() });
        let (room, most) = (waiting.clone(), READ_BYTES);
        std::thread::spawn(move || read_lines(input, most, &room, &send));

        for _ in 0..2 {
            let mut bytes = 0;
            while let Ok(message) = messages.recv_timeout(Duration::from_millis(500)) {
                let Message::Lines(text) = message else { panic!("not lines") };
                bytes += text.len();
            }
            assert!(bytes <= most && bytes > most / 2, "{bytes}");
            waiting.remove(bytes);
        }
    }
}
