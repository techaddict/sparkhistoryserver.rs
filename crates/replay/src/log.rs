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
