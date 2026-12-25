//! Finds an event log's files and opens each as a stream of lines.
use crate::codecs::Blocks;
use anyhow::{Context, Result, bail, ensure};
use std::fs::File;
use std::io::{BufReader, ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

const COMPACTED: &str = ".compact";
/// The end of the name of a log that the application still writes.
pub const IN_PROGRESS: &str = ".inprogress";

/// A single file, or a folder of `events_<n>_<app>` files.
#[derive(Debug, Clone, PartialEq)]
pub struct EventLog {
    /// The file or folder.
    pub path: PathBuf,
    /// The folder's name. `None` for a single file.
    pub folder: Option<String>,
    /// The files to read, in write order.
    pub files: Vec<PathBuf>,
    /// False while the application writes the log, and for good if it was killed. Then the end of
    /// a file can be missing.
    pub completed: bool,
    /// When the log last changed, in milliseconds since 1970.
    pub modified: i64,
}

impl EventLog {
    pub fn find(path: &Path) -> Result<Self> {
        if !path.is_dir() {
            let files = vec![path.to_owned()];
            let completed = !name(path).trim_end_matches(COMPACTED).ends_with(IN_PROGRESS);
            let modified = modified(path)?;
            return Ok(Self { path: path.to_owned(), folder: None, files, completed, modified });
        }
        let all_files = list(path)?;
        let status = all_files.iter().find(|path| name(path).starts_with("appstatus_"));
        let status = status.with_context(|| format!("{} has no appstatus file", path.display()))?;
        let completed = !name(status).ends_with(IN_PROGRESS);

        let mut parts = Vec::new();
        for path in &all_files {
            let name = name(path);
            if let Some(rest) = name.strip_prefix("events_") {
                let number = rest.split('_').next().unwrap_or_default();
                let number: u64 =
                    number.parse().with_context(|| format!("bad log file name {name}"))?;
                parts.push((number, name.ends_with(COMPACTED), path.clone()));
            }
        }
        parts.sort();
        // A compacted file holds what still matters of all files up to its number.
        if let Some(last) = parts.iter().rposition(|(_, compacted, _)| *compacted) {
            parts.drain(..last);
        }
        for pair in parts.windows(2) {
            let (last, next) = (pair[0].0, pair[1].0);
            ensure!(next == last + 1, "{}: events_{next} follows events_{last}", path.display());
        }
        let files: Vec<_> = parts.into_iter().map(|(_, _, path)| path).collect();
        let last =
            files.last().with_context(|| format!("{} has no event files", path.display()))?;
        let modified = modified(last)?;
        let folder = Some(name(path).into_owned());
        Ok(Self { path: path.to_owned(), folder, files, completed, modified })
    }

    /// All files that are there now, for a download. While the application runs, files are added
    /// and renamed.
    pub fn all_files(&self) -> Result<Vec<PathBuf>> {
        if self.folder.is_none() {
            return Ok(vec![self.path.clone()]);
        }
        let files = list(&self.path)?;
        for start in ["appstatus_", "events_"] {
            let found = files.iter().any(|path| name(path).starts_with(start));
            ensure!(found, "{} has no {start} file", self.path.display());
        }
        Ok(files)
    }
}

fn list(folder: &Path) -> Result<Vec<PathBuf>> {
    let entries =
        std::fs::read_dir(folder).with_context(|| format!("open {}", folder.display()))?;
    let mut files = entries.map(|entry| Ok(entry?.path())).collect::<Result<Vec<PathBuf>>>()?;
    // Hadoop's checksums of local files, which Spark doesn't see.
    files.retain(|path| !(name(path).starts_with('.') && name(path).ends_with(".crc")));
    files.sort();
    Ok(files)
}

fn name(path: &Path) -> std::borrow::Cow<'_, str> {
    path.file_name().unwrap_or_default().to_string_lossy()
}

fn modified(path: &Path) -> Result<i64> {
    let meta = std::fs::metadata(path).with_context(|| format!("open {}", path.display()))?;
    Ok(meta.modified()?.duration_since(UNIX_EPOCH)?.as_millis() as i64)
}

/// With `cut_off_is_end`, a compressed file without its end is read as far as it goes.
pub fn open(path: &Path, cut_off_is_end: bool) -> Result<Box<dyn Read + Send>> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let name = name(path);
    let name = name.trim_end_matches(COMPACTED).trim_end_matches(IN_PROGRESS);
    let input: Box<dyn Read + Send> = match name.rsplit_once('.') {
        None => return Ok(Box::new(file)),
        Some((_, "zstd")) => Box::new(zstd::Decoder::new(file)?),
        Some((_, codec)) => match Blocks::new(codec, BufReader::new(file)) {
            Some(blocks) => Box::new(blocks),
            None => bail!("unknown event log codec {codec}"),
        },
    };
    Ok(if cut_off_is_end { Box::new(UntilCut(input)) } else { input })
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
