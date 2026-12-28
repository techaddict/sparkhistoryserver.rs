//! An application's event logs as a zip file, made while it is sent.
use anyhow::{Context, Result};
use axum::body::{Body, Bytes};
use shs_format::json::civil;
use shs_replay::log::EventLog;
use std::fs::File;
use std::io::{Read, Take, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::vec::IntoIter;
use tokio::sync::Semaphore;
use tokio::sync::mpsc::channel;
use tokio_stream::wrappers::ReceiverStream;
use zip::write::{SimpleFileOptions, StreamWriter};
use zip::{DateTime, ZipWriter};

/// Making a part of a zip file holds one of tokio's 512 threads for blocking work, which all
/// requests share. Only this many parts are made at once.
static TURNS: Semaphore = Semaphore::const_new(16);

/// The size of a part, and of a read.
const PART: usize = 1 << 18;

#[derive(Debug, PartialEq)]
pub struct Download {
    pub file_name: String,
    pub logs: Vec<EventLog>,
}

impl Download {
    /// `Err` when a log is gone.
    pub fn check(&self) -> Result<()> {
        for log in &self.logs {
            for file in log.all_files()? {
                std::fs::metadata(file)?;
            }
        }
        Ok(())
    }

    /// The zip file in parts. After an error it has no end, so nobody takes it for a complete one.
    pub fn parts(self) -> impl Iterator<Item = Result<Vec<u8>>> + Send {
        let output = Output::default();
        Parts {
            zip: Some(ZipWriter::new_stream(output.clone())),
            output,
            logs: self.logs.into_iter(),
            files: Vec::new().into_iter(),
            file: None,
        }
    }

    /// Cut off when a file can't be read, because the status is sent already.
    pub fn body(self) -> Body {
        self.send(&TURNS)
    }

    fn send(self, turns: &'static Semaphore) -> Body {
        let (sender, receiver) = channel(2);
        tokio::spawn(async move {
            let file_name = self.file_name.clone();
            let mut parts = self.parts();
            // No turn and no thread is held while the client is waited for.
            let error = loop {
                let turn = turns.acquire().await;
                let work = tokio::task::spawn_blocking(move || (parts.next(), parts));
                let part = work.await;
                drop(turn);
                let part = match part {
                    Ok((Some(Ok(part)), rest)) => {
                        parts = rest;
                        part
                    }
                    Ok((Some(Err(error)), _)) => break error,
                    Ok((None, _)) => return,
                    Err(panic) => break panic.into(),
                };
                // This fails when the client is gone. The server closes the connection of one that
                // takes nothing for too long.
                if sender.send(Ok(Bytes::from(part))).await.is_err() {
                    return;
                }
            };
            crate::report(&format!("{file_name} was cut off: {error:#}"));
            // The client must not see a normal end.
            let _ = sender.send(Err(std::io::Error::other(error))).await;
        });
        Body::from_stream(ReceiverStream::new(receiver))
    }
}

struct Parts {
    /// `None` after the end or an error.
    zip: Option<ZipWriter<StreamWriter<Output>>>,
    output: Output,
    logs: IntoIter<EventLog>,
    /// The files left in the current log, with their names in the zip file.
    files: IntoIter<(String, PathBuf)>,
    file: Option<(PathBuf, Take<File>)>,
}

impl Iterator for Parts {
    type Item = Result<Vec<u8>>;

    fn next(&mut self) -> Option<Self::Item> {
        let mut zip = self.zip.take()?;
        let result = match self.fill(&mut zip) {
            Ok(true) => {
                self.zip = Some(zip);
                Ok(())
            }
            Ok(false) => zip.finish().map(|_| ()).map_err(Into::into),
            Err(error) => Err(error),
        };
        Some(result.map(|()| std::mem::take(&mut *self.output.0.lock().unwrap())))
    }
}

impl Parts {
    /// Returns false when all files are written.
    ///
    /// A folder becomes a folder in the zip file. Java's `ZipInputStream` reads a zip file from its
    /// start only if every entry is deflated, and its sizes are 64-bit only from 4 GiB on.
    fn fill(&mut self, zip: &mut ZipWriter<StreamWriter<Output>>) -> Result<bool> {
        let mut buffer = vec![0; PART];
        while self.output.0.lock().unwrap().len() < PART {
            if let Some((path, file)) = &mut self.file {
                let read = file.read(&mut buffer).with_context(|| path.display().to_string())?;
                zip.write_all(&buffer[..read])?;
                if read == 0 {
                    self.file = None;
                }
            } else if let Some((name, path)) = self.files.next() {
                let file = File::open(&path).with_context(|| path.display().to_string())?;
                // A log that is still written grows, so take what is there now.
                let size = file.metadata()?.len();
                zip.start_file(name, options().large_file(is_large(size)))?;
                self.file = Some((path, file.take(size)));
            } else if let Some(log) = self.logs.next() {
                let folder = log.folder.as_ref().map(|name| format!("{name}/"));
                if let Some(folder) = &folder {
                    // `add_directory` would store it.
                    zip.start_file(folder, options().unix_permissions(0o755))?;
                }
                let folder = folder.unwrap_or_default();
                let named = log.all_files()?.into_iter().map(|path| {
                    let name = path.file_name().unwrap_or_default().to_string_lossy();
                    (format!("{folder}{name}"), path)
                });
                self.files = named.collect::<Vec<_>>().into_iter();
            } else {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// What the zip writer has written since the last part.
#[derive(Clone, Default)]
struct Output(Arc<Mutex<Vec<u8>>>);

impl Write for Output {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Level 1 is faster, but can make a file 12% larger.
const LEVEL: i64 = 2;

/// Whether an entry of `size` bytes can need 64-bit sizes. From level 2 on, data that can't be
/// compressed is stored in blocks of almost 16 KiB or more, with at most 6 bytes added to each.
fn is_large(size: u64) -> bool {
    largest_deflated(size) > u64::from(u32::MAX)
}

fn largest_deflated(size: u64) -> u64 {
    size + size / 2048 + 64
}

/// Spark gives entries the current time too, but in its server's time zone. This is UTC.
fn options() -> SimpleFileOptions {
    let seconds = crate::now() / 1000;
    let (year, month, day) = civil(seconds.div_euclid(86_400));
    let (hour, minute) = (seconds / 3600 % 24, seconds / 60 % 60);
    let time = DateTime::from_date_and_time(
        year as u16,
        month as u8,
        day as u8,
        hour as u8,
        minute as u8,
        (seconds % 60) as u8,
    );
    SimpleFileOptions::default()
        .compression_level(Some(LEVEL))
        .last_modified_time(time.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use std::path::Path;
    use std::time::Duration;
    use tokio::runtime::Runtime;

    /// Bytes that can't be compressed.
    fn noise(size: usize) -> Vec<u8> {
        let mut state = 1u64;
        let words = std::iter::repeat_with(|| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()
        });
        words.flatten().take(size).collect()
    }

    fn download(dir: &Path, name: &str, data: &[u8]) -> Download {
        let path = dir.join(name);
        std::fs::write(&path, data).unwrap();
        Download { file_name: "x.zip".into(), logs: vec![EventLog::find(&path).unwrap()] }
    }

    #[test]
    fn sizes_are_64_bit_when_the_deflated_log_can_need_it() {
        assert!(!is_large(4_290_000_000));
        assert!(is_large(4_294_000_000));
        assert!(is_large(u64::from(u32::MAX)));

        let dir = tempfile::tempdir().unwrap();
        for size in [0, 1, 10_000, 40_000, 5_000_000] {
            let parts = download(dir.path(), "log", &noise(size)).parts();
            let packed = parts.collect::<Result<Vec<_>>>().unwrap().concat();
            let mut zip = zip::ZipArchive::new(std::io::Cursor::new(&packed)).unwrap();
            let deflated = zip.by_index_raw(0).unwrap().compressed_size();
            assert!(deflated <= largest_deflated(size as u64), "{size}: {deflated}");
        }
    }

    #[test]
    fn a_stalled_client_keeps_no_turn() {
        let dir = tempfile::tempdir().unwrap();
        let data = noise(5_000_000);
        let turns: &Semaphore = Box::leak(Box::new(Semaphore::new(1)));
        Runtime::new().unwrap().block_on(async {
            let _stalled = download(dir.path(), "log", &data).send(turns);
            tokio::task::yield_now().await;
            let other = download(dir.path(), "other", &data).send(turns);
            let other = tokio::time::timeout(Duration::from_secs(60), to_bytes(other, usize::MAX));
            assert!(other.await.unwrap().unwrap().len() > data.len());
        });
    }
}
