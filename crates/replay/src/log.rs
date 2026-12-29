//! Finds an event log's files and opens each as a stream of lines.
use crate::codecs::Blocks;
use anyhow::{Context, Result, bail, ensure};
use shs_format::place::{Entry, Place};
use std::io::{BufReader, Cursor, ErrorKind, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const COMPACTED: &str = ".compact";
/// The end of the name of a log that the application still writes.
pub const IN_PROGRESS: &str = ".inprogress";

/// A single file, or a folder of `events_<n>_<app>` files.
#[derive(Debug, Clone, PartialEq)]
pub struct EventLog {
    /// The file or folder.
    pub path: Place,
    /// The folder's name. `None` for a single file.
    pub folder: Option<String>,
    /// The files to read, in write order.
    pub files: Vec<Place>,
    /// False while the application writes the log, and for good if it was killed. Then the end of
    /// a file can be missing.
    pub completed: bool,
    /// When the log last changed, in milliseconds since 1970.
    pub modified: i64,
    /// Of all files to read.
    pub size: u64,
}

impl EventLog {
    pub fn find(path: impl Into<Place>) -> Result<Self> {
        let path = path.into();
        let entry = path.entry()?.with_context(|| format!("{path} is not there"))?;
        match entry.folder {
            true => Self::folder(path.clone(), path.list()?),
            false => Ok(Self::file(path, &entry)),
        }
    }

    /// A log in a single file.
    pub fn file(path: Place, entry: &Entry) -> Self {
        let completed = !path.name().trim_end_matches(COMPACTED).ends_with(IN_PROGRESS);
        let (files, modified, size) = (vec![path.clone()], entry.modified, entry.size);
        Self { path, folder: None, files, completed, modified, size }
    }

    /// A log in a folder with these files.
    pub fn folder(path: Place, files: Vec<Entry>) -> Result<Self> {
        let all_files = visible(files);
        let status = all_files.iter().map(name).find(|name| name.starts_with("appstatus_"));
        let status = status.with_context(|| format!("{path} has no appstatus file"))?;
        let completed = !status.ends_with(IN_PROGRESS);

        let mut parts = Vec::new();
        for entry in &all_files {
            let name = name(entry);
            if let Some(rest) = name.strip_prefix("events_") {
                let number = rest.split('_').next().unwrap_or_default();
                let number: u64 =
                    number.parse().with_context(|| format!("bad log file name {name}"))?;
                parts.push((number, name.ends_with(COMPACTED), entry));
            }
        }
        parts.sort_by(|a, b| (a.0, a.1, &a.2.name).cmp(&(b.0, b.1, &b.2.name)));
        // A compacted file holds what still matters of all files up to its number.
        if let Some(last) = parts.iter().rposition(|(_, compacted, _)| *compacted) {
            parts.drain(..last);
        }
        for pair in parts.windows(2) {
            let (last, next) = (pair[0].0, pair[1].0);
            ensure!(next == last + 1, "{path}: events_{next} follows events_{last}");
        }
        let last = parts.last().with_context(|| format!("{path} has no event files"))?;
        let modified = last.2.modified;
        let size = parts.iter().map(|(_, _, entry)| entry.size).sum();
        let files = parts.iter().map(|(_, _, entry)| path.join(&entry.name)).collect();
        let folder = Some(path.name().into_owned());
        Ok(Self { path, folder, files, completed, modified, size })
    }

    /// All files that are there now and their sizes, for a download. While the application runs,
    /// files are added and renamed.
    pub fn all_files(&self) -> Result<Vec<(Place, u64)>> {
        if self.folder.is_none() {
            let entry = self.path.entry()?.with_context(|| format!("{} is gone", self.path))?;
            return Ok(vec![(self.path.clone(), entry.size)]);
        }
        let files = visible(self.path.list()?);
        for start in ["appstatus_", "events_"] {
            let found = files.iter().any(|entry| name(entry).starts_with(start));
            ensure!(found, "{} has no {start} file", self.path);
        }
        Ok(files.into_iter().map(|entry| (self.path.join(entry.name), entry.size)).collect())
    }

    /// Whether the log is still as it was found.
    pub fn is_unchanged(&self) -> Result<bool> {
        let mut now = Self::find(&self.path)?;
        // S3 has milliseconds in the list of a folder, but not for a single file.
        if self.path.local().is_none() && now.modified == self.modified / 1000 * 1000 {
            now.modified = self.modified;
        }
        Ok(now == *self)
    }

    /// Deletes all its files for good. Fails before that when there is an event file that is not one
    /// of `files`, as nobody has checked it.
    pub fn delete(&self) -> Result<()> {
        let mut files: Vec<_> = self.all_files()?.into_iter().map(|(file, _)| file).collect();
        if self.folder.is_some() {
            let is_event = |file: &Place| file.name().starts_with("events_");
            let is_known = |file: &Place| !is_event(file) || self.files.contains(file);
            ensure!(
                files.iter().all(is_known),
                "{} has files that were not there when it was checked",
                self.path
            );
            files.retain(|file| is_event(file) || file.name().starts_with("appstatus_"));
        }
        // A folder without this file is no log any more. So when we don't get to the end, nobody takes
        // the rest for the whole log. On S3 there can be one from when it was in progress too, and that
        // must not be left alone.
        // The last event file goes last, as its time tells of what state of the log the rest is.
        let is_last = |file: &Place| self.files.last() == Some(file);
        let order = |name: &str| (!name.starts_with("appstatus_"), !name.ends_with(IN_PROGRESS));
        files.sort_by_key(|file| (is_last(file), order(&file.name())));
        match self.folder {
            Some(_) => delete_files(&self.path, files),
            None => files.iter().try_for_each(Place::remove),
        }
    }
}

/// Deletes files of a rolling log in this order, and its folder.
pub fn delete_files(folder: &Place, files: Vec<Place>) -> Result<()> {
    for file in &files {
        file.remove()?;
    }
    // Few files have one. S3 has no folders, and someone else may have put something there.
    for file in &files {
        let _ = folder.join(format!(".{}.crc", file.name())).remove();
    }
    let _ = folder.remove();
    Ok(())
}

fn visible(mut files: Vec<Entry>) -> Vec<Entry> {
    // Hadoop's checksums of local files, which Spark doesn't see.
    files.retain(|entry| !(name(entry).starts_with('.') && name(entry).ends_with(".crc")));
    files.sort_by(|a, b| a.name.cmp(&b.name));
    files
}

fn name(entry: &Entry) -> std::borrow::Cow<'_, str> {
    entry.name.to_string_lossy()
}

/// With `cut_off_is_end`, a compressed file without its end is read as far as it goes.
pub fn open(path: &Place, cut_off_is_end: bool) -> Result<Box<dyn Read + Send>> {
    unpack(path, path.open()?, cut_off_is_end)
}

/// Opens no more than the first `most` bytes of the file.
pub fn open_start(path: &Place, most: usize) -> Result<Box<dyn Read + Send>> {
    unpack(path, Box::new(Cursor::new(path.start(most)?)), true)
}

/// Also counts how many bytes of the file were read.
pub fn open_counted(
    path: &Place,
    cut_off_is_end: bool,
    count: &Arc<AtomicU64>,
) -> Result<Box<dyn Read + Send>> {
    unpack(path, Box::new(Counted(path.open()?, count.clone())), cut_off_is_end)
}

fn unpack(
    path: &Place,
    file: Box<dyn Read + Send>,
    cut_off_is_end: bool,
) -> Result<Box<dyn Read + Send>> {
    let name = path.name();
    let name = name.trim_end_matches(COMPACTED).trim_end_matches(IN_PROGRESS);
    let input: Box<dyn Read + Send> = match name.rsplit_once('.') {
        None => return Ok(file),
        Some((_, "zstd")) => Box::new(zstd::Decoder::new(file)?),
        Some((_, codec)) => match Blocks::new(codec, BufReader::new(file)) {
            Some(blocks) => Box::new(blocks),
            None => bail!("unknown event log codec {codec}"),
        },
    };
    Ok(if cut_off_is_end { Box::new(UntilCut(input)) } else { input })
}

struct Counted(Box<dyn Read + Send>, Arc<AtomicU64>);

impl Read for Counted {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let read = self.0.read(buffer)?;
        self.1.fetch_add(read as u64, Ordering::Relaxed);
        Ok(read)
    }
}

struct UntilCut(Box<dyn Read + Send>);

impl Read for UntilCut {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        match self.0.read(buffer) {
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(0),
            read => read,
        }
    }
}

/// Fills `chunk` with whole lines, about `target` bytes. Returns false at the end of the input.
/// `carry` keeps the start of a line that did not fit. A line much longer than `max_line` is not
/// kept in memory, and becomes an empty one.
pub fn next_chunk(
    input: &mut dyn Read,
    carry: &mut Vec<u8>,
    chunk: &mut Vec<u8>,
    target: usize,
    max_line: usize,
) -> Result<bool> {
    chunk.clear();
    chunk.append(carry);
    let mut skipping = false;
    loop {
        // All of the chunk is one line so far. It may have a byte more for a `\r`.
        if skipping || chunk.len() > max_line + 1 {
            skipping = true;
            *chunk = Vec::new();
        }
        let start = chunk.len();
        let read = input.take(target as u64).read_to_end(chunk)?;
        if read == 0 {
            return Ok(!chunk.is_empty());
        }
        if skipping && let Some(end) = chunk.iter().position(|&byte| byte == b'\n') {
            chunk.drain(..end);
            skipping = false;
        }
        if let Some(end) = chunk[start..].iter().rposition(|&byte| byte == b'\n') {
            let end = start + end;
            carry.extend_from_slice(&chunk[end + 1..]);
            chunk.truncate(end + 1);
            return Ok(true);
        }
    }
}
