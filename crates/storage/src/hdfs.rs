//! HDFS without Kerberos. Hadoop's own files say where its servers are.
use crate::{stream, wait};
use anyhow::{Result, ensure};
use bytes::Bytes;
use futures_util::TryStreamExt;
use hadoop_native::config::Configuration;
use hdfs_native::client::FileStatus;
use hdfs_native::{Client, ClientBuilder, HdfsError, WriteOptions};
use shs_format::place::{Entry, Listed, Remote};
use std::collections::HashMap;
use std::io::{Error, ErrorKind, Read};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// How much is sent at once.
const PIECE: usize = 1 << 20;
/// How many pieces wait while a file is read. They have about 64 KiB.
const AHEAD: usize = 64;
/// A folder that changed this long ago has changed for the last time when its time stays the same,
/// also if the clocks differ a little. In milliseconds.
const SETTLED: i64 = 60_000;

/// Someone may be waiting for a page. Hadoop's default of 15 can take minutes.
const ATTEMPTS: (&str, &str) = ("dfs.client.failover.max.attempts", "5");

pub struct Hdfs {
    url: String,
    client: Client,
}

impl Hdfs {
    pub fn new(url: &str, settings: &Configuration) -> Result<Self> {
        let mut settings: HashMap<_, _> = settings.iter().collect();
        settings.entry(ATTEMPTS.0).or_insert(ATTEMPTS.1);
        let client = ClientBuilder::new().with_config(settings).with_url(url).build()?;
        Ok(Self { url: url.to_owned(), client })
    }
}

fn failed(error: HdfsError) -> Error {
    let kind = match error {
        HdfsError::FileNotFound(_) => ErrorKind::NotFound,
        _ => ErrorKind::Other,
    };
    Error::new(kind, error.to_string())
}

fn entry(status: &FileStatus) -> Entry {
    let name = status.path.rsplit('/').next().unwrap_or_default().into();
    let modified = status.modification_time as i64;
    Entry { name, folder: status.isdir, size: status.length as u64, modified }
}

impl Remote for Hdfs {
    fn url(&self) -> &str {
        &self.url
    }

    fn entry(&self, path: &str) -> Result<Option<Entry>> {
        match wait(self.client.get_file_info(path)) {
            Ok(status) => Ok(Some(entry(&status))),
            Err(HdfsError::FileNotFound(_)) => Ok(None),
            Err(error) => Err(failed(error).into()),
        }
    }

    fn list(&self, path: &str) -> Result<Vec<Entry>> {
        let found = wait(self.client.list_status(path, false)).map_err(failed)?;
        Ok(found.iter().map(entry).collect())
    }

    /// A folder has a time, which changes with each file that comes, goes or gets a new name.
    fn folders(&self, path: &str, known: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
        let mut found = Vec::new();
        for folder in self.list(path)?.into_iter().filter(|entry| entry.folder) {
            if folder.modified < now - SETTLED && known(&folder) {
                found.push((folder, Ok(None)));
                continue;
            }
            let path = format!("{}/{}", path.trim_end_matches('/'), folder.name.to_string_lossy());
            found.push((folder, self.list(&path).map(Some)));
        }
        Ok(found)
    }

    fn read(&self, path: &str, _: &Entry, offset: u64, len: usize) -> Result<Vec<u8>> {
        wait(async {
            let file = self.client.read(path).await.map_err(failed)?;
            ensure!(offset as usize + len <= file.file_length(), "the file has become shorter");
            Ok(file.read_range(offset as usize, len).await.map_err(failed)?.into())
        })
    }

    fn open(&self, path: &str) -> Result<Box<dyn Read + Send>> {
        let file = wait(self.client.read(path)).map_err(failed)?;
        let pieces = file.read_range_stream(0, file.file_length()).map_err(failed);
        Ok(stream::read(Box::pin(pieces), AHEAD))
    }

    fn put(&self, path: &str, from: &Path) -> Result<()> {
        let mut input = std::fs::File::open(from)?;
        let part = format!("{path}.tmp");
        wait(async {
            // As Spark does for event logs.
            let options = WriteOptions::default().overwrite(true).permission(0o660);
            let mut file = self.client.create(&part, options).await?;
            let mut piece = vec![0; PIECE];
            loop {
                let read = input.read(&mut piece)?;
                if read == 0 {
                    break;
                }
                file.write_bytes(Bytes::copy_from_slice(&piece[..read])).await?;
            }
            file.close().await?;
            self.client.rename(&part, path, true).await?;
            Ok(())
        })
    }

    fn remove(&self, path: &str) -> Result<()> {
        wait(self.client.delete(path, false))?;
        Ok(())
    }
}
