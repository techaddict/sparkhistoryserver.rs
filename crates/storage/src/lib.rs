//! Files on S3 and HDFS, for the server. Hadoop's settings say how to reach them, as for Spark.
mod cache;
mod hdfs;
mod listing;
mod s3;
mod settings;
mod stream;

use anyhow::{Context, Result, bail, ensure};
use cache::Cached;
use settings::Settings;
use shs_format::place::{Place, Remote};
use std::collections::HashMap;
use std::future::Future;
use std::io::{Error, ErrorKind};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::time::timeout;

/// How much of the files that were read stays in memory.
const CACHE_BYTES: usize = 256 << 20;

/// How long anyone waits for an answer, with all tries. A page holds one of the server's threads until
/// then.
const PATIENCE: Duration = Duration::from_secs(30);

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
        // A token only goes with the key from the same place, which may have none.
        let keys = settings.keys().filter_map(|name| name.strip_suffix(".access.key"));
        let tokens: Vec<_> = keys.map(|start| format!("{start}.session.token")).collect();
        for token in tokens {
            settings.entry(token).or_default();
        }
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

    /// Like `place`, but a path alone is on the storage in `fs.defaultFS`, as in Spark's settings.
    pub fn place_in_spark(&self, address: &str) -> Result<Place> {
        if address.split('/').next().is_some_and(|start| start.contains(':')) {
            return self.place(address);
        }
        let settings =
            Settings::read(&self.settings).context("read the files of HADOOP_CONF_DIR")?;
        let default = settings.get("fs.defaultFS")?.and_then(|url| url.split_once("://"));
        let Some((scheme, rest)) = default.filter(|(scheme, _)| *scheme != "file") else {
            return self.place(address);
        };
        ensure!(address.starts_with('/'), "{address} is neither a whole path nor an address");
        let host = rest.split('/').next().unwrap_or_default();
        self.place(&format!("{scheme}://{host}{address}"))
    }

    /// Finds a file or folder by an address with `s3a:`, `hdfs:` or `file:`, or by a path on a disk.
    /// Doesn't check that it is there.
    pub fn place(&self, address: &str) -> Result<Place> {
        let parts = address.split_once(":/").filter(|(scheme, _)| !scheme.contains('/'));
        let Some((scheme, rest)) = parts else { return Ok(Place::from(address)) };
        if scheme == "file" {
            return Ok(Place::from(&format!("/{}", rest.trim_start_matches('/'))));
        }
        let (host, path) = match rest.strip_prefix('/') {
            Some(rest) => rest.split_once('/').unwrap_or((rest, "")),
            // Hadoop takes this too.
            None if scheme == "hdfs" => ("", rest),
            // The messages about addresses don't repeat them, as there can be a key in them.
            None => bail!("the address needs two slashes: {scheme}://"),
        };
        // The same place always gets the same address.
        let scheme = if ["s3", "s3n"].contains(&scheme) { "s3a" } else { scheme };
        // Old versions of Hadoop took a key there. Everyone who sees the pages would see it too. A key
        // can have a slash, so the `@` can be in what looks like the path.
        ensure!(
            scheme != "s3a" || !host.contains(['@', ':', '%']),
            "the address of a bucket can't have a key in it. Set spark.hadoop.fs.s3a.access.key and \
             spark.hadoop.fs.s3a.secret.key instead"
        );
        // Hadoop allows a user there and doesn't use it. It could come with a password.
        let host = if scheme == "hdfs" { without_user(host) } else { host };
        let mut url = format!("{scheme}://{host}");
        let settings =
            || Settings::read(&self.settings).context("read the files of HADOOP_CONF_DIR");
        if url == "hdfs://" {
            let settings = settings()?;
            let default = settings.get("fs.defaultFS")?.and_then(|url| url.strip_prefix("hdfs://"));
            let host = default.and_then(|rest| rest.split('/').next()).unwrap_or_default();
            ensure!(!host.is_empty(), "{address} has no server, and neither has fs.defaultFS");
            url.push_str(without_user(host));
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
            _ => bail!("storage with {scheme}:// is not supported. Use s3a, hdfs, or a disk."),
        };
        opened.insert(url, remote.clone());
        Ok(Place::remote(remote, path))
    }
}

fn without_user(host: &str) -> &str {
    host.rsplit_once('@').map_or(host, |(_, host)| host)
}

/// The clients are asynchronous, and the rest of the server's work is not. This must not be called
/// from asynchronous code.
fn wait<T>(work: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
    runtime().block_on(answer(work))
}

async fn answer<T>(work: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
    timeout(PATIENCE, work).await.unwrap_or_else(|_| {
        let seconds = PATIENCE.as_secs();
        Err(Error::new(ErrorKind::TimedOut, format!("no answer within {seconds} s")))
    })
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
        assert_eq!(place("hdfs:/a/b"), place("hdfs:///a/b"));
        assert_eq!(place("file:///a/b"), Place::from("/a/b"));
        // Names on a disk can have anything.
        assert_eq!(place("/a:/b"), Place::from("/a:/b"));
        assert!(storage.place("ftp://host/a").is_err() && storage.place("s3a:///a").is_err());
        assert!(storage.place("s3a:/a").is_err());
    }

    /// Checked on a Spark server built from branch-4.4 at 972cdf7a.
    #[test]
    fn a_path_in_sparks_settings_is_on_the_default_storage() {
        let place = |default: &str, address: &str| {
            let settings = [("fs.defaultFS".to_owned(), default.to_owned())];
            let place = Storage::new(settings.into()).place_in_spark(address);
            place.map(|place| place.to_string()).map_err(|error| format!("{error:#}"))
        };
        let hdfs = "hdfs://127.0.0.1:1/any";
        assert_eq!(place(hdfs, "/logs").unwrap(), "hdfs://127.0.0.1:1/logs");
        assert_eq!(place(hdfs, "file:/logs").unwrap(), "/logs");
        assert_eq!(place(hdfs, "hdfs://127.0.0.1:2/logs").unwrap(), "hdfs://127.0.0.1:2/logs");
        assert!(place(hdfs, "logs").is_err());
        for default in ["file:///", "file:/", ""] {
            assert_eq!(place(default, "/logs").unwrap(), "/logs");
        }
        let error = place("s3a://KEY:SECRET@bucket", "/logs").unwrap_err();
        assert!(!error.contains("KEY") && !error.contains("SECRET"), "{error}");
    }

    #[test]
    fn nobody_sees_a_key_in_an_address() {
        let settings = [
            ("fs.s3a.endpoint", "http://127.0.0.1:1"),
            ("fs.s3a.path.style.access", "true"),
            ("fs.defaultFS", "hdfs://me:SECRET@127.0.0.1:1"),
        ];
        let settings = settings.map(|(name, value)| (name.to_owned(), value.to_owned()));
        let storage = Storage::new(settings.into());
        for address in [
            "s3a://KEY:SECRET@bucket/x",
            "s3://KEY:SECRET@bucket/x",
            "s3n://KEY:SEC/RET@bucket/x",
            "s3a://KEY@bucket",
            "s3a://KEY%3ASECRET@bucket/x",
            "s3a:/KEY:SECRET@bucket/x",
            "S3A://KEY:SECRET@bucket/x",
        ] {
            let error = format!("{:#}", storage.place(address).unwrap_err());
            assert!(!["KEY", "SEC", "RET"].iter().any(|part| error.contains(part)), "{error}");
        }
        // Only a bucket can't have it.
        assert!(storage.place("s3a://bucket/a@b:c%").is_ok());
        for address in ["hdfs://me:SECRET@127.0.0.1:1/a", "hdfs://me@127.0.0.1:1/a", "hdfs:///a"] {
            assert_eq!(storage.place(address).unwrap().to_string(), "hdfs://127.0.0.1:1/a");
        }
    }
}
