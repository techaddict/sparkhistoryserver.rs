//! An application's event logs as a zip file, made while it is sent.
use anyhow::Result;
use axum::body::{Body, Bytes};
use shs_replay::log::EventLog;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use tokio::sync::mpsc::{Sender, channel};
use tokio_stream::wrappers::ReceiverStream;
use zip::ZipWriter;
use zip::write::SimpleFileOptions;

#[derive(Debug, PartialEq)]
pub struct Download {
    pub file_name: String,
    pub logs: Vec<EventLog>,
}

impl Download {
    /// `Err` when a log is gone.
    pub fn check(&self) -> Result<()> {
        for file in self.logs.iter().flat_map(|log| &log.all_files) {
            std::fs::metadata(file)?;
        }
        Ok(())
    }

    /// A folder becomes a folder in the zip file.
    ///
    /// Java's `ZipInputStream` reads a zip file from its start only if every entry is deflated,
    /// and its sizes are 64-bit only from 4 GiB on.
    pub fn write(&self, output: impl Write) -> Result<()> {
        let mut zip = ZipWriter::new_stream(output);
        let options = SimpleFileOptions::default().compression_level(Some(1));
        for log in &self.logs {
            let folder = log.folder.as_ref().map(|name| format!("{name}/"));
            if let Some(folder) = &folder {
                // `add_directory` would store it.
                zip.start_file(folder, options.unix_permissions(0o755))?;
            }
            for path in &log.all_files {
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                let file = File::open(path)?;
                // A log that is still written grows, so take what is there now.
                let size = file.metadata()?.len();
                zip.start_file(
                    format!("{}{name}", folder.as_deref().unwrap_or_default()),
                    options.large_file(size >= u64::from(u32::MAX)),
                )?;
                std::io::copy(&mut BufReader::with_capacity(1 << 20, file).take(size), &mut zip)?;
            }
        }
        zip.finish()?;
        Ok(())
    }

    /// Cut off when a file can't be read, because the status is sent already.
    pub fn body(self) -> Body {
        let (sender, receiver) = channel(4);
        tokio::task::spawn_blocking(move || {
            let mut output = BufWriter::with_capacity(1 << 16, Chunks(sender.clone()));
            if let Err(error) = self.write(&mut output) {
                let _ = sender.blocking_send(Err(std::io::Error::other(error)));
            }
        });
        Body::from_stream(ReceiverStream::new(receiver))
    }
}

/// Fails once the reader has gone, which ends the work.
struct Chunks(Sender<std::io::Result<Bytes>>);

impl Write for Chunks {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let sent = self.0.blocking_send(Ok(Bytes::copy_from_slice(data)));
        sent.map_err(|_| std::io::ErrorKind::BrokenPipe)?;
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
