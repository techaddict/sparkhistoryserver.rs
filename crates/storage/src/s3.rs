//! S3 and storage with the same interface, with the settings of Hadoop's S3A.
use crate::listing::Connector;
use crate::{runtime, stream, wait};
use anyhow::{Result, ensure};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream as streams};
use hadoop_native::config::Configuration;
use object_store::aws::{AmazonS3, AmazonS3Builder, resolve_bucket_region};
use object_store::path::Path as Key;
use object_store::{
    ClientOptions, Error, GetOptions, GetResult, ObjectMeta, ObjectStore, ObjectStoreExt,
    RetryConfig, WriteMultipart,
};
use regex::Regex;
use shs_format::place::{Entry, Listed, Remote};
use std::collections::BTreeMap;
use std::io::{ErrorKind, Read};
use std::ops::Range;
use std::path::Path;
use std::sync::LazyLock;
use std::time::Duration;

/// Someone may be waiting for a page.
const RETRY: Duration = Duration::from_secs(30);
/// Above this, a file is sent in several requests.
const PART: usize = 16 << 20;
/// A file is read from its start in requests of this size, and so many at once. In a single one, the
/// client would stop after half a minute, and a log can take longer to convert.
const PIECE: u64 = 8 << 20;
const AT_ONCE: usize = 3;

#[derive(Clone)]
pub struct S3 {
    url: String,
    store: AmazonS3,
}

impl S3 {
    pub fn new(url: &str, bucket: &str, settings: &Configuration) -> Result<Self> {
        ensure!(!bucket.is_empty(), "the address has no bucket");
        let get = |name: &str| {
            let own = settings.get(&format!("fs.s3a.bucket.{bucket}.{name}"));
            let value = own.or_else(|| settings.get(&format!("fs.s3a.{name}")));
            value.map(str::trim).filter(|value| !value.is_empty())
        };
        // Without a key in the settings, this finds one in the environment, or asks the machine.
        let mut builder = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_http_connector(Connector::default())
            .with_retry(RetryConfig { retry_timeout: RETRY, ..Default::default() });
        if let (Some(key), Some(secret)) = (get("access.key"), get("secret.key")) {
            builder = builder.with_access_key_id(key).with_secret_access_key(secret);
            if let Some(token) = get("session.token") {
                builder = builder.with_token(token);
            }
        }
        let providers = get("aws.credentials.provider").unwrap_or_default();
        if providers.ends_with("AnonymousAWSCredentialsProvider") {
            builder = builder.with_skip_signature(true);
        }
        let endpoint = get("endpoint").filter(|endpoint| *endpoint != "s3.amazonaws.com");
        if let Some(endpoint) = endpoint {
            let plain = get("connection.ssl.enabled").is_some_and(|value| value == "false");
            let endpoint = match endpoint.contains("://") {
                true => endpoint.to_owned(),
                false => format!("{}://{endpoint}", if plain { "http" } else { "https" }),
            };
            let by_path = get("path.style.access").is_some_and(|value| value == "true");
            let (scheme, host) = endpoint.split_once("://").unwrap_or_default();
            builder = builder.with_allow_http(scheme == "http");
            builder = builder.with_virtual_hosted_style_request(!by_path);
            builder = builder.with_endpoint(match by_path {
                true => endpoint,
                false => format!("{scheme}://{bucket}.{host}"),
            });
        }
        let region = get("endpoint.region").map(str::to_owned).or_else(|| {
            let known = ["AWS_REGION", "AWS_DEFAULT_REGION"].map(std::env::var);
            if endpoint.is_some() || known.iter().any(Result::is_ok) {
                return None;
            }
            // S3 tells it to anyone. If that fails, the first request says what is wrong.
            wait(resolve_bucket_region(bucket, &ClientOptions::default())).ok()
        });
        if let Some(region) = region {
            builder = builder.with_region(region);
        }
        Ok(Self { url: url.to_owned(), store: builder.build()? })
    }

    /// Fails when the file is not the one with this tag any more.
    async fn piece(
        &self,
        key: &Key,
        range: Range<u64>,
        tag: Option<String>,
    ) -> object_store::Result<GetResult> {
        let options = GetOptions::new().with_range(Some(range)).with_if_match(tag);
        self.store.get_opts(key, options).await
    }
}

/// Another file can take the place of one that is being read. Then the old one is not there any more.
fn failed(error: Error) -> std::io::Error {
    let kind = match error {
        Error::NotFound { .. } | Error::Precondition { .. } => ErrorKind::NotFound,
        _ => ErrorKind::Other,
    };
    let mut text = error.to_string();
    // The first cause, such as a refused connection, is not always in it.
    let causes = std::iter::successors(std::error::Error::source(&error), |cause| cause.source());
    if let Some(cause) = causes.last().map(|cause| cause.to_string())
        && !text.contains(&cause)
    {
        text += &format!(": {cause}");
    }
    std::io::Error::new(kind, same_text(&text))
}

/// Without what is different each time, so that the server can say once that S3 is away.
fn same_text(error: &str) -> String {
    static DIFFERENT: LazyLock<Regex> = LazyLock::new(|| {
        let took = r" in [\d.]+(ns|µs|ms|s)(, after \d+ retries)?";
        let request = r"(?s)<(RequestId|HostId)>.*?</(RequestId|HostId)>";
        Regex::new(&format!("{took}|{request}")).expect("the pattern is valid")
    });
    DIFFERENT.replace_all(error, "").into_owned()
}

fn key(path: &str) -> Result<Key> {
    Ok(Key::parse(path)?)
}

fn file(name: &str, meta: &ObjectMeta) -> Entry {
    let modified = meta.last_modified.timestamp_millis();
    Entry { name: name.into(), folder: false, size: meta.size, modified }
}

fn folder(name: &str) -> Entry {
    Entry { name: name.into(), folder: true, size: 0, modified: 0 }
}

impl Remote for S3 {
    fn url(&self) -> &str {
        &self.url
    }

    fn entry(&self, path: &str) -> Result<Option<Entry>> {
        let key = key(path)?;
        let Some(name) = key.filename() else { return Ok(Some(folder(""))) };
        match wait(self.store.head(&key)) {
            Ok(meta) => return Ok(Some(file(name, &meta))),
            Err(Error::NotFound { .. }) => {}
            Err(error) => return Err(failed(error).into()),
        }
        let first = wait(self.store.list(Some(&key)).try_next()).map_err(failed)?;
        Ok(first.map(|_| folder(name)))
    }

    fn list(&self, path: &str) -> Result<Vec<Entry>> {
        let base = key(path)?;
        let found = wait(self.store.list_with_delimiter(Some(&base))).map_err(failed)?;
        let folders = found.common_prefixes.iter().filter_map(|key| key.filename()).map(folder);
        // Hadoop makes an empty file for a folder, which has the folder's name here.
        let files = found.objects.iter().filter(|meta| meta.location != base);
        let files = files.filter_map(|meta| Some(file(meta.location.filename()?, meta)));
        Ok(folders.chain(files).collect())
    }

    /// A request gives 1,000 files whichever folder they are in, so this asks for all of them.
    fn folders(&self, path: &str, _: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>> {
        let base = key(path)?;
        let all: Vec<_> = wait(self.store.list(Some(&base)).try_collect()).map_err(failed)?;
        let mut folders: BTreeMap<String, Vec<Entry>> = BTreeMap::new();
        for meta in &all {
            let Some(names) = meta.location.prefix_match(&base) else { continue };
            let names: Vec<_> = names.collect();
            if let [folder, name] = &names[..] {
                let files = folders.entry(folder.as_ref().to_owned()).or_default();
                files.push(file(name.as_ref(), meta));
            }
        }
        Ok(folders.into_iter().map(|(name, files)| (folder(&name), Ok(Some(files)))).collect())
    }

    fn read(&self, path: &str, _: &Entry, offset: u64, len: usize) -> Result<Vec<u8>> {
        let key = key(path)?;
        let bytes = wait(self.store.get_range(&key, offset..offset + len as u64));
        Ok(bytes.map_err(failed)?.into())
    }

    fn open(&self, path: &str) -> Result<Box<dyn Read + Send>> {
        let (key, this) = (key(path)?, self.clone());
        let (first, size, tag) = wait(async {
            let first = match self.piece(&key, 0..PIECE, None).await {
                Ok(first) => first,
                // An empty file has no first piece.
                Err(error) => match self.store.head(&key).await {
                    Ok(meta) if meta.size == 0 => return Ok((Bytes::new(), 0, None)),
                    _ => return Err(error),
                },
            };
            let (size, tag) = (first.meta.size, first.meta.e_tag.clone());
            Ok((first.bytes().await?, size, tag))
        })
        .map_err(failed)?;
        let rest = streams::iter((PIECE..size).step_by(PIECE as usize)).map(move |start| {
            let (store, key, tag) = (this.clone(), key.clone(), tag.clone());
            // On its own, so that it doesn't run out of time while the reader is busy.
            let piece = runtime().spawn(async move {
                let range = start..(start + PIECE).min(size);
                store.piece(&key, range, tag).await?.bytes().await
            });
            async { piece.await? }
        });
        let all = streams::once(async { Ok(first) }).chain(rest.buffered(AT_ONCE));
        Ok(stream::read(Box::pin(all.map_err(failed)), 1))
    }

    fn put(&self, path: &str, from: &Path) -> Result<()> {
        let key = key(path)?;
        let mut input = std::fs::File::open(from)?;
        if input.metadata()?.len() <= PART as u64 {
            wait(self.store.put(&key, std::fs::read(from)?.into())).map_err(failed)?;
            return Ok(());
        }
        wait(async {
            let upload = self.store.put_multipart(&key).await.map_err(failed)?;
            let mut upload = WriteMultipart::new_with_chunk_size(upload, PART);
            let mut piece = vec![0; PART];
            let sent: Result<()> = async {
                loop {
                    let read = input.read(&mut piece)?;
                    if read == 0 {
                        return Ok(());
                    }
                    upload.wait_for_capacity(4).await.map_err(failed)?;
                    upload.write(&piece[..read]);
                }
            }
            .await;
            if let Err(error) = sent {
                // S3 keeps the parts otherwise, and they cost.
                let _ = upload.abort().await;
                return Err(error);
            }
            upload.finish().await.map_err(failed)?;
            Ok(())
        })
    }

    fn remove(&self, path: &str) -> Result<()> {
        Ok(wait(self.store.delete(&key(path)?)).map_err(failed)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_same_problem_has_the_same_text() {
        let away = |time| {
            same_text(&format!("Error performing GET http://a/b{time}, max_retries: 10 - refused"))
        };
        assert_eq!(away(" in 2.500820034s, after 10 retries"), away(" in 13.1ms"));
        let denied = |id| format!("403 Forbidden: <Code>No</Code><RequestId>{id}</RequestId>");
        assert_eq!(same_text(&denied("1A")), same_text(&denied("2B")));
        assert!(same_text(&denied("1A")).contains("<Code>No</Code>"));
    }
}
