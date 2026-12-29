//! HDFS without Kerberos. Hadoop's own files say where its servers are.
use crate::settings::Settings;
use crate::{answer, runtime, stream, wait};
use anyhow::Result;
use bytes::Bytes;
use futures_util::{TryFutureExt, TryStreamExt};
use hdfs_native::client::FileStatus;
use hdfs_native::{Client, ClientBuilder, HdfsError, WriteOptions};
use shs_format::place::{Entry, Listed, Remote, is_away};
use std::collections::HashMap;
use std::io::{Error, ErrorKind, Read};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::timeout;

/// How much is sent at once.
const PIECE: usize = 1 << 20;
/// How many pieces wait while a file is read. They have about 64 KiB.
const AHEAD: usize = 64;
/// A folder that changed this long ago has changed for the last time when its time stays the same,
/// also if the clocks differ a little. In milliseconds.
const SETTLED: i64 = 60_000;
/// How long a failed write waits to delete what it left.
const TO_DELETE: Duration = Duration::from_secs(5);

/// Someone may be waiting for a page. Hadoop's defaults can take many minutes.
const DEFAULTS: [(&str, &str); 4] = [
    ("dfs.client.failover.max.attempts", "5"),
    ("dfs.client.socket-timeout", "10000"),
    ("ipc.client.connect.timeout", "10000"),
    ("ipc.client.rpc-timeout.ms", "10000"),
];
/// The settings that the client needs to find its servers.
const NEEDED: [&str; 7] = [
    "dfs.client.failover.",
    "dfs.client.socket-timeout",
    "dfs.ha.namenodes",
    "dfs.namenode.rpc-address",
    "dfs.nameservices",
    "fs.defaultFS",
    "ipc.client.",
];

pub struct Hdfs {
    url: String,
    client: Client,
}

impl Hdfs {
    pub fn new(url: &str, settings: &Settings) -> Result<Self> {
        let mut settings: HashMap<_, _> = settings.all(&NEEDED)?.collect();
        for (name, value) in DEFAULTS {
            settings.entry(name).or_insert(value);
        }
        let client = ClientBuilder::new().with_config(settings).with_url(url).build()?;
        Ok(Self { url: url.to_owned(), client })
    }
}

fn failed(error: HdfsError) -> Error {
    let kind = match &error {
        HdfsError::FileNotFound(_) => ErrorKind::NotFound,
        HdfsError::IOError(_)
        | HdfsError::OperationFailed(_)
        | HdfsError::DataTransferError(_)
        | HdfsError::BlocksNotFound(_)
        | HdfsError::LookupError(_) => ErrorKind::TimedOut,
        // While servers start or change their roles.
        HdfsError::RPCError(class, _)
            if class.ends_with(".StandbyException") || class.ends_with(".RetriableException") =>
        {
            ErrorKind::TimedOut
        }
        HdfsError::RPCError(class, _) if class.ends_with(".AccessControlException") => {
            ErrorKind::PermissionDenied
        }
        _ => ErrorKind::Other,
    };
    // Java's stack trace follows.
    Error::new(kind, error.to_string().lines().next().unwrap_or_default())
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
        match wait(self.client.get_file_info(path).map_err(failed)) {
            Ok(status) => Ok(Some(entry(&status))),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn list(&self, path: &str) -> Result<Vec<Entry>> {
        let left = self.client.list_status_iter(path, false);
        let mut found = Vec::new();
        // Each has its time, as a large folder takes many requests.
        runtime().block_on(async {
            while let Some(status) =
                answer(async { left.next().await.transpose().map_err(failed) }).await?
            {
                found.push(entry(&status));
            }
            Ok(found)
        })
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
            let files = self.list(&path).map(Some);
            // The next ones would only wait too.
            if files.as_ref().is_err_and(is_away) {
                files?;
            } else {
                found.push((folder, files));
            }
        }
        Ok(found)
    }

    fn read(&self, path: &str, _: &Entry, offset: u64, len: usize) -> Result<Vec<u8>> {
        Ok(wait(async {
            let file = self.client.read(path).await.map_err(failed)?;
            if offset as usize + len > file.file_length() {
                return Err(Error::other("the file has become shorter"));
            }
            Ok(file.read_range(offset as usize, len).await.map_err(failed)?.into())
        })?)
    }

    fn start(&self, path: &str, most: usize) -> Result<Vec<u8>> {
        Ok(wait(async {
            let file = self.client.read(path).await.map_err(failed)?;
            let len = most.min(file.file_length());
            Ok(file.read_range(0, len).await.map_err(failed)?.into())
        })?)
    }

    fn open(&self, path: &str) -> Result<Box<dyn Read + Send>> {
        let file = wait(self.client.read(path).map_err(failed))?;
        let pieces = file.read_range_stream(0, file.file_length()).map_err(failed);
        Ok(stream::read(Box::pin(pieces), AHEAD))
    }

    fn put(&self, path: &str, from: &Path) -> Result<()> {
        let mut input = std::fs::File::open(from)?;
        // Another server can write the same file at the same time.
        let part = format!("{path}.{}.tmp", uuid::Uuid::new_v4());
        let sent = (|| {
            // As Spark does for event logs.
            let options = WriteOptions::default().permission(0o660);
            let mut file = wait(self.client.create(&part, options).map_err(failed))?;
            let mut piece = vec![0; PIECE];
            loop {
                let read = input.read(&mut piece)?;
                if read == 0 {
                    break;
                }
                let bytes = Bytes::copy_from_slice(&piece[..read]);
                wait(file.write_bytes(bytes).map_err(failed))?;
            }
            wait(file.close().map_err(failed))?;
            wait(self.client.rename(&part, path, true).map_err(failed))
        })();
        if sent.is_err() {
            // The next try has another name. Some servers can answer while others don't.
            let delete = async { timeout(TO_DELETE, self.client.delete(&part, false)).await };
            let _ = runtime().block_on(delete);
        }
        Ok(sent?)
    }

    fn remove(&self, path: &str) -> Result<()> {
        wait(self.client.delete(path, false).map_err(failed))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_rights_are_no_other_error() {
        let class = "org.apache.hadoop.security.AccessControlException";
        let error = failed(HdfsError::RPCError(class.into(), "Permission denied\n\tat".into()));
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    }
}
