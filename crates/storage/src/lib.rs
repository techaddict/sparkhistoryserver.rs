//! Files on S3 and HDFS, for the server. Hadoop's settings say how to reach them, as for Spark.
mod cache;
mod hdfs;
mod listing;
mod s3;
mod stream;

use anyhow::{Context, Result, bail};
use cache::Cached;
use hadoop_native::config::Configuration;
use shs_format::place::{Place, Remote};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use tokio::runtime::Runtime;

/// How much of the files that were read stays in memory.
const CACHE_BYTES: usize = 256 << 20;

/// Opens places by their address.
pub struct Storage {
    settings: HashMap<String, String>,
    cache: Arc<cache::Cache>,
    /// By the start of the address, such as `s3a://bucket`.
    opened: Mutex<HashMap<String, Arc<dyn Remote>>>,
}

impl Storage {
    /// Uses these settings of Hadoop, such as `fs.s3a.endpoint`, and those in the files of
    /// `HADOOP_CONF_DIR`. As in Spark, a key for S3 in the environment comes before those files.
    pub fn new(mut settings: HashMap<String, String>) -> Self {
        let names = ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"];
        if let [Ok(key), Ok(secret), token] = names.map(std::env::var)
            && !settings.contains_key("fs.s3a.access.key")
        {
            settings.insert("fs.s3a.access.key".into(), key);
            settings.insert("fs.s3a.secret.key".into(), secret);
            settings.insert("fs.s3a.session.token".into(), token.unwrap_or_default());
        }
        Self { settings, cache: Arc::new(cache::Cache::new(CACHE_BYTES)), opened: Mutex::default() }
    }

    /// Finds a file or folder by an address with `s3a:`, `hdfs:` or `file:`, or by a path on a disk.
    /// Doesn't check that it is there.
    pub fn place(&self, address: &str) -> Result<Place> {
        let parts = address.split_once(":/").filter(|(scheme, _)| !scheme.contains('/'));
        let Some((scheme, rest)) = parts else { return Ok(Place::from(address)) };
        if scheme == "file" {
            return Ok(Place::from(&format!("/{}", rest.trim_start_matches('/'))));
        }
        let rest =
            rest.strip_prefix('/').with_context(|| format!("{address} is not an address"))?;
        let (host, path) = rest.split_once('/').unwrap_or((rest, ""));
        // The same place always gets the same address.
        let scheme = if ["s3", "s3n"].contains(&scheme) { "s3a" } else { scheme };
        let mut url = format!("{scheme}://{host}");
        let settings = || {
            let settings = Configuration::new(None, Some(self.settings.clone()));
            settings.context("read the files of HADOOP_CONF_DIR")
        };
        if url == "hdfs://"
            && let Some(default) = settings()?.get("fs.defaultFS")
            && let Some(rest) = default.strip_prefix(&url)
        {
            url.push_str(rest.split('/').next().unwrap_or_default());
        }
        let mut opened = self.opened.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(remote) = opened.get(&url) {
            return Ok(Place::remote(remote.clone(), path));
        }
        let context = || format!("open {url}");
        let settings = settings()?;
        let remote: Arc<dyn Remote> = match scheme {
            "s3a" => {
                let s3 = s3::S3::new(&url, host, &settings).with_context(context)?;
                Arc::new(Cached::new(s3, self.cache.clone()))
            }
            "hdfs" => {
                let hdfs = hdfs::Hdfs::new(&url, &settings).with_context(context)?;
                Arc::new(Cached::new(hdfs, self.cache.clone()))
            }
            _ => bail!("{address} is on storage that is not supported. Use s3a, hdfs, or a disk."),
        };
        opened.insert(url, remote.clone());
        Ok(Place::remote(remote, path))
    }
}

/// The clients are asynchronous, and the rest of the server's work is not. This must not be called
/// from asynchronous code.
fn wait<T>(work: impl Future<Output = T>) -> T {
    runtime().block_on(work)
}

fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| Runtime::new().expect("the system can start threads"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_can_be_written_in_several_ways() {
        let settings = [
            ("fs.s3a.endpoint", "http://127.0.0.1:1"),
            ("fs.s3a.path.style.access", "true"),
            ("fs.defaultFS", "hdfs://127.0.0.1:1/any"),
        ];
        let settings = settings.map(|(name, value)| (name.to_owned(), value.to_owned()));
        let storage = Storage::new(settings.into());
        let place = |address: &str| storage.place(address).unwrap();
        assert_eq!(place("s3://bucket/a"), place("s3a://bucket/a/"));
        assert_ne!(place("s3a://bucket/a"), place("s3a://bucket/b"));
        assert_ne!(place("s3a://bucket/a"), place("s3a://other/a"));
        assert_eq!(place("hdfs:///a"), place("hdfs://127.0.0.1:1/a"));
        assert_eq!(place("hdfs:///a").to_string(), "hdfs://127.0.0.1:1/a");
        assert_eq!(place("file:///a/b"), Place::from("/a/b"));
        // Names on a disk can have anything.
        assert_eq!(place("/a:/b"), Place::from("/a:/b"));
        assert!(storage.place("ftp://host/a").is_err() && storage.place("s3a:///a").is_err());
    }
}
