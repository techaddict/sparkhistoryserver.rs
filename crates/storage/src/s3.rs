//! S3 and storage with the same interface, with the settings of Hadoop's S3A.
use crate::listing::Connector;
use crate::settings::Settings;
use crate::{answer, runtime, stream, wait};
use anyhow::{Result, ensure};
use bytes::Bytes;
use futures_util::{StreamExt, TryFutureExt, TryStreamExt, stream as streams};
use object_store::aws::{AmazonS3, AmazonS3Builder, AwsCredential, resolve_bucket_region};
use object_store::client::HttpError;
use object_store::list::{PaginatedListOptions, PaginatedListStore};
use object_store::path::Path as Key;
use object_store::{
    BackoffConfig, ClientOptions, Error, GetOptions, GetResult, ObjectMeta, ObjectStore,
    ObjectStoreExt, RetryConfig, RetryError, StaticCredentialProvider, WriteMultipart,
};
use regex::Regex;
use shs_format::place::{Entry, Listed, Remote};
use std::collections::BTreeMap;
use std::io::{ErrorKind, Read};
use std::net::IpAddr;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// How long a request is tried again, and the longest time between two tries. This ends before
/// `PATIENCE`, so that the error says what is wrong.
const RETRY: Duration = Duration::from_secs(25);
const PAUSE: Duration = Duration::from_secs(3);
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
    pub fn new(url: &str, bucket: &str, settings: &Settings) -> Result<Self> {
        ensure!(!bucket.is_empty(), "the address has no bucket");
        let own = format!("fs.s3a.bucket.{bucket}");
        let get = |name: &str| match settings.get(&format!("{own}.{name}")) {
            Ok(None) => settings.get(&format!("fs.s3a.{name}")),
            found => found,
        };
        let is_set = |name: &str, default: bool| -> Result<bool> {
            let value = get(name)?.unwrap_or_default().to_lowercase();
            Ok(value.parse().unwrap_or(default))
        };
        let mut retry = RetryConfig { retry_timeout: RETRY, ..Default::default() };
        // The time is the limit.
        retry.max_retries = usize::MAX;
        retry.backoff = BackoffConfig { max_backoff: PAUSE, ..Default::default() };
        // Without a key in the settings, this finds one in the environment, or asks the machine.
        let mut builder = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_http_connector(Connector::default())
            .with_retry(retry);
        // All parts of a key are from the same place, as a token only fits to its key.
        for start in [own.as_str(), "fs.s3a"] {
            let part = |name: &str| settings.get(&format!("{start}.{name}"));
            if let (Some(key), Some(secret)) = (part("access.key")?, part("secret.key")?) {
                let credential = AwsCredential {
                    key_id: key.to_owned(),
                    secret_key: secret.to_owned(),
                    token: part("session.token")?.map(str::to_owned),
                };
                let provider = StaticCredentialProvider::new(credential);
                builder = builder.with_credentials(Arc::new(provider));
                break;
            }
        }
        let providers = get("aws.credentials.provider")?.unwrap_or_default();
        if providers.ends_with("AnonymousAWSCredentialsProvider") {
            builder = builder.with_skip_signature(true);
        }
        let mut region = get("endpoint.region")?.map(str::to_owned);
        let secure = is_set("connection.ssl.enabled", true)?;
        let endpoint = get("endpoint")?.unwrap_or_default();
        let (scheme, host) =
            endpoint.split_once("://").unwrap_or((if secure { "https" } else { "http" }, endpoint));
        let host = host.trim_end_matches('/');
        if !["", "s3.amazonaws.com"].contains(&host) {
            let by_path = is_set("path.style.access", false)? || is_ip_address(host);
            builder = builder.with_allow_http(scheme == "http");
            builder = builder.with_virtual_hosted_style_request(!by_path);
            builder = builder.with_endpoint(match by_path {
                true => format!("{scheme}://{host}"),
                false => format!("{scheme}://{bucket}.{host}"),
            });
            region = region.or_else(|| region_of(host));
        } else if region.is_none()
            && ["AWS_REGION", "AWS_DEFAULT_REGION"].iter().all(|name| std::env::var(name).is_err())
        {
            // S3 tells it to anyone. If that fails, the first request says what is wrong.
            let options = ClientOptions::default();
            region = wait(resolve_bucket_region(bucket, &options).map_err(failed)).ok();
        }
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

    /// Up to `most` bytes from the start. `None` for an empty file, which has no first piece.
    async fn first(&self, key: &Key, most: u64) -> object_store::Result<Option<GetResult>> {
        match self.piece(key, 0..most, None).await {
            Ok(first) => Ok(Some(first)),
            Err(error) => match self.store.head(key).await {
                Ok(meta) if meta.size == 0 => Ok(None),
                _ => Err(error),
            },
        }
    }
}

fn without_port(host: &str) -> &str {
    match host.rsplit_once(':') {
        Some((name, port)) if port.bytes().all(|byte| byte.is_ascii_digit()) => name,
        _ => host,
    }
}

/// There can't be a name of a bucket before one.
fn is_ip_address(host: &str) -> bool {
    without_port(host).trim_matches(['[', ']']).parse::<IpAddr>().is_ok()
}

/// The region in the name of a server, found as in Hadoop's `DefaultS3ClientFactory`.
fn region_of(host: &str) -> Option<String> {
    let host = without_port(host);
    let find = |pattern: &str| {
        let found = Regex::new(pattern).expect("the pattern is valid").captures(host)?;
        Some(found[1].to_owned())
    };
    find(r"^(?:.+\.)?([a-z0-9-]+)\.vpce\.amazonaws\.com(?:\.cn)?$")
        .or_else(|| find(r"^(?:.+\.)?s3[.-]([a-z0-9-]+)\.amazonaws\.com$"))
        .or_else(|| find(r"^(?:.+\.)?([a-z0-9-]+)\.amazonaws\.com$"))
        .or_else(|| find(r"^(?:.+\.)?s3[.-]([a-z0-9-]+)\."))
}

/// Another file can take the place of one that is being read. Then the old one is not there any more.
fn failed(error: Error) -> std::io::Error {
    let causes =
        || std::iter::successors(std::error::Error::source(&error), |cause| cause.source());
    let answer = causes().find_map(|cause| cause.downcast_ref::<RetryError>());
    let status = answer.and_then(|answer| answer.status());
    let is_away = match status {
        Some(status) => status.is_server_error() || status.as_u16() == 429,
        None => answer.is_some() || causes().any(|cause| cause.is::<HttpError>()),
    };
    let kind = match error {
        Error::NotFound { .. } | Error::Precondition { .. } => ErrorKind::NotFound,
        Error::PermissionDenied { .. } | Error::Unauthenticated { .. } => {
            ErrorKind::PermissionDenied
        }
        _ if is_away => ErrorKind::TimedOut,
        _ => ErrorKind::Other,
    };
    let text = match status {
        Some(status) => {
            let reason = answer.and_then(|answer| answer.body()).map(reason).unwrap_or_default();
            format!("the storage answered {status}{reason}")
        }
        // The first cause, such as a refused connection. What comes before it has the time.
        None if is_away => {
            let cause = causes().last().map(|cause| cause.to_string()).unwrap_or_default();
            format!("no answer: {cause}")
        }
        None => error.to_string(),
    };
    std::io::Error::new(kind, text)
}

/// What an answer of S3 says about an error. The rest of it is different each time, and can have the
/// token of the request.
fn reason(answer: &str) -> String {
    let text = |name: &str| {
        let (_, rest) = answer.split_once(&format!("<{name}>"))?;
        Some(rest.split_once(&format!("</{name}>"))?.0)
    };
    let found: Vec<_> = ["Code", "Message"].into_iter().filter_map(text).collect();
    if found.is_empty() { String::new() } else { format!(" ({})", found.join(": ")) }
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
        match wait(self.store.head(&key).map_err(failed)) {
            Ok(meta) => return Ok(Some(file(name, &meta))),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let first = wait(self.store.list(Some(&key)).try_next().map_err(failed))?;
        Ok(first.map(|_| folder(name)))
    }

    fn list(&self, path: &str) -> Result<Vec<Entry>> {
        let base = key(path)?;
        let prefix = Some(format!("{base}/")).filter(|prefix| prefix != "/");
        let (mut found, mut next) = (Vec::new(), None);
        // Each request has its time, as a large folder takes many.
        loop {
            let options = PaginatedListOptions {
                delimiter: Some("/".into()),
                page_token: next,
                ..Default::default()
            };
            let page = wait(self.store.list_paginated(prefix.as_deref(), options).map_err(failed))?;
            let folders = page.result.common_prefixes.iter();
            found.extend(folders.filter_map(|key| key.filename()).map(folder));
            // Hadoop makes an empty file for a folder, which has the folder's name here.
            let files = page.result.objects.iter().filter(|meta| meta.location != base);
            found.extend(files.filter_map(|meta| Some(file(meta.location.filename()?, meta))));
            next = page.page_token;
            if next.is_none() {
                return Ok(found);
            }
        }
    }

    /// A request gives 1,000 files whichever folder they are in, so this asks for all of them.
    fn folders(&self, path: &str, _: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>> {
        let base = key(path)?;
        let mut left = self.store.list(Some(&base)).map_err(failed);
        let all: Vec<_> = runtime().block_on(async {
            let mut all = Vec::new();
            while let Some(meta) = answer(left.try_next()).await? {
                all.push(meta);
            }
            Ok::<_, std::io::Error>(all)
        })?;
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
        let bytes = self.store.get_range(&key, offset..offset + len as u64);
        Ok(wait(bytes.map_err(failed))?.into())
    }

    fn start(&self, path: &str, most: usize) -> Result<Vec<u8>> {
        let key = key(path)?;
        let start = async {
            match self.first(&key, most as u64).await? {
                Some(first) => first.bytes().await,
                None => Ok(Bytes::new()),
            }
        };
        Ok(wait(start.map_err(failed))?.into())
    }

    fn open(&self, path: &str) -> Result<Box<dyn Read + Send>> {
        let (key, this) = (key(path)?, self.clone());
        let first = async {
            let Some(first) = self.first(&key, PIECE).await? else {
                return Ok((Bytes::new(), 0, None));
            };
            let (size, tag) = (first.meta.size, first.meta.e_tag.clone());
            Ok((first.bytes().await?, size, tag))
        };
        let (first, size, tag) = wait(first.map_err(failed))?;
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

    /// The client has a limit for each request, and nobody waits for a page meanwhile.
    fn put(&self, path: &str, from: &Path) -> Result<()> {
        let key = key(path)?;
        let mut input = std::fs::File::open(from)?;
        if input.metadata()?.len() <= PART as u64 {
            runtime()
                .block_on(self.store.put(&key, std::fs::read(from)?.into()))
                .map_err(failed)?;
            return Ok(());
        }
        runtime().block_on(async {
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
        Ok(wait(self.store.delete(&key(path)?).map_err(failed))?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shs_format::place::is_denied;

    #[test]
    fn an_error_has_nothing_of_the_request() {
        let answer = |time| {
            format!(
                "<?xml version=\"1.0\"?><Error><Code>ExpiredToken</Code><Message>The token has \
                 expired.</Message><Token-0>secret</Token-0><ServerTime>{time}</ServerTime></Error>"
            )
        };
        assert_eq!(reason(&answer("1")), " (ExpiredToken: The token has expired.)");
        assert_eq!(reason(&answer("1")), reason(&answer("2")));
        assert_eq!(reason("<html>secret</html>"), "");
    }

    /// Such an error is tried again later, as someone can give us the rights.
    #[test]
    fn missing_rights_are_no_other_error() {
        use std::io::Write;
        for status in ["403 Forbidden", "401 Unauthorized"] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let mut stream = stream.unwrap();
                    // The whole request, as the client may not be done with it otherwise.
                    let mut request = Vec::<u8>::new();
                    while !request.windows(4).any(|end| end == b"\r\n\r\n") {
                        let mut part = [0; 1024];
                        match stream.read(&mut part).unwrap() {
                            0 => break,
                            read => request.extend(&part[..read]),
                        }
                    }
                    let head = "Content-Length: 0\r\nConnection: close";
                    write!(stream, "HTTP/1.1 {status}\r\n{head}\r\n\r\n").unwrap();
                }
            });
            let settings = [
                ("fs.s3a.endpoint", format!("http://{address}")),
                ("fs.s3a.access.key", "key".into()),
                ("fs.s3a.secret.key", "secret".into()),
            ];
            let settings = settings.map(|(name, value)| (name.to_owned(), value)).into();
            let settings = Settings::read(&settings).unwrap();
            let s3 = S3::new("s3a://bucket", "bucket", &settings).unwrap();
            let file = tempfile::NamedTempFile::new().unwrap();
            for result in [
                s3.entry("/a").map(drop),
                s3.list("/a").map(drop),
                s3.folders("/a", &|_| false).map(drop),
                s3.start("/a", 9).map(drop),
                s3.open("/a").map(drop),
                s3.put("/a", file.path()),
            ] {
                let error = result.unwrap_err();
                assert!(is_denied(&error), "{status}: {error:?}");
            }
        }
    }

    #[test]
    fn a_server_can_have_its_region_in_its_name() {
        for (host, region) in [
            ("s3.eu-west-1.amazonaws.com", "eu-west-1"),
            ("s3-eu-west-1.amazonaws.com:443", "eu-west-1"),
            ("s3.dualstack.eu-west-1.amazonaws.com", "eu-west-1"),
            ("s3-fips.us-gov-west-1.amazonaws.com", "us-gov-west-1"),
            ("bucket.vpce-1a-2b.s3.us-west-2.vpce.amazonaws.com", "us-west-2"),
            ("s3.cn-north-1.amazonaws.com.cn", "cn-north-1"),
        ] {
            assert_eq!(region_of(host).as_deref(), Some(region), "{host}");
        }
        for host in ["127.0.0.1:9000", "minio.example.com", "localhost:9000"] {
            assert_eq!(region_of(host), None);
        }
        for (host, is) in [("127.0.0.1:9000", true), ("[::1]:9000", true), ("a.b:1", false)] {
            assert_eq!(is_ip_address(host), is, "{host}");
        }
    }
}
