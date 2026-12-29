//! The HTTP side of the server.
use crate::request::plain_path;
use crate::settings::Settings;
use crate::text::Clock;
use crate::{Answer, Site, Visit, error_page};
use anyhow::Result;
use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response as HttpResponse};
use axum::serve::Listener;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
use shs_api::keeper::Keeper;
use shs_api::library::Library;
use shs_api::response::Response;
use std::io::{ErrorKind, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::{Sleep, sleep};
use tower_http::compression::CompressionLayer;

/// These could end a text in a script or a tag.
const NOT_IN_PAGES: &AsciiSet =
    &CONTROLS.add(b' ').add(b'"').add(b'\'').add(b'<').add(b'>').add(b'\\');

/// How long the server waits for a client. After that it closes the connection.
#[derive(Clone, Copy)]
struct Patience {
    /// For the whole head of a request, also of the first and of the next one.
    request: Duration,
    /// For a client that takes nothing of its answer, which stays in memory meanwhile. The
    /// system's buffers hold megabytes, so from a slow client that keeps reading we may hear only
    /// every few minutes.
    answer: Duration,
}

/// The first is that of Spark's web server.
const PATIENCE: Patience =
    Patience { request: Duration::from_secs(30), answer: Duration::from_secs(600) };

/// How long a page waits for a conversion before it tells how far that is.
const SOON: Duration = Duration::from_secs(1);
/// How often a history file is opened that was replaced while it was read. Several servers can do that
/// for a running application.
const TRIES: usize = 5;
/// When a program should ask again that can't wait, in seconds.
const LATER: &str = "5";
/// The client gives up before.
const FOREVER: Duration = Duration::from_secs(86_400);

/// The longest address. In Spark's web server it is the limit for all of a request's head.
const MAX_ADDRESS: usize = 8192;

/// What a server needs to make a `Site` for each request.
#[derive(Clone)]
pub struct Server {
    pub keeper: Arc<Keeper>,
    pub settings: Arc<Settings>,
    pub clock: Clock,
    /// How many requests of programs can wait for conversions at once. Each holds a connection, and
    /// there can only be so many.
    pub waits: Arc<Semaphore>,
}

impl Server {
    fn site(&self, library: Arc<Library>) -> Site {
        Site { library, settings: self.settings.clone(), clock: self.clock.clone() }
    }
}

/// Serves until the process ends.
pub async fn serve(listener: TcpListener, server: Server) -> Result<()> {
    let router = Router::new()
        .fallback(axum::routing::get(answer).fallback(other_method))
        .layer(CompressionLayer::new())
        .with_state(server);
    serve_router(listener, router, PATIENCE).await
}

async fn serve_router(mut listener: TcpListener, router: Router, patience: Patience) -> Result<()> {
    let mut http = http1::Builder::new();
    http.timer(TokioTimer::new()).header_read_timeout(patience.request);
    loop {
        // This one goes on after errors, such as too many open files.
        let (stream, _) = Listener::accept(&mut listener).await;
        let client = Client { stream, patience: patience.answer, waiting: None };
        let service = TowerToHyperService::new(router.clone());
        // An error only means that the client is gone or was too slow.
        tokio::spawn(http.serve_connection(TokioIo::new(client), service));
    }
}

/// A connection that fails when the client takes nothing for too long.
struct Client {
    stream: TcpStream,
    patience: Duration,
    /// Set while the client takes nothing.
    waiting: Option<Pin<Box<Sleep>>>,
}

impl Client {
    fn or_too_slow(
        &mut self,
        context: &mut Context,
        written: Poll<std::io::Result<usize>>,
    ) -> Poll<std::io::Result<usize>> {
        if written.is_ready() {
            self.waiting = None;
            return written;
        }
        let waiting = self.waiting.get_or_insert_with(|| Box::pin(sleep(self.patience)));
        waiting.as_mut().poll(context).map(|()| Err(ErrorKind::TimedOut.into()))
    }
}

impl AsyncRead for Client {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context,
        buffer: &mut ReadBuf,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(context, buffer)
    }
}

impl AsyncWrite for Client {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context,
        bytes: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write(context, bytes);
        self.or_too_slow(context, written)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context,
        parts: &[IoSlice],
    ) -> Poll<std::io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write_vectored(context, parts);
        self.or_too_slow(context, written)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(context)
    }
}

async fn answer(State(server): State<Server>, uri: Uri, headers: HeaderMap) -> HttpResponse {
    // Knox, a proxy for Hadoop clusters, sends its own path along.
    let root = headers.get("X-Forwarded-Context").and_then(|root| root.to_str().ok());
    let mut visit = Visit::new(root.unwrap_or_default());
    if let Some(base) = &server.settings.proxy_base {
        visit.root = utf8_percent_encode(base, NOT_IN_PAGES).to_string();
    }
    let policy = policy(&visit.nonce);
    let mut response = match plain_path(uri.path()) {
        _ if uri.path().len() + uri.query().unwrap_or_default().len() > MAX_ADDRESS => {
            let answer = Answer::Error { status: 414, message: "URI Too Long".into() };
            page_response(answer, uri.path(), &headers)
        }
        None => {
            let answer = Answer::Error { status: 400, message: "Bad Request".into() };
            page_response(answer, uri.path(), &headers)
        }
        Some(path) => answer_path(server, visit, path, uri, headers).await,
    };
    protect(response.headers_mut(), &policy);
    response
}

/// Waits for the application's history file first. A page tells how far that is, but a program that
/// uses the REST API only wants the answer.
async fn answer_path(
    server: Server,
    visit: Visit,
    path: String,
    uri: Uri,
    headers: HeaderMap,
) -> HttpResponse {
    let needs = server.site(server.keeper.library()).needs(&path);
    let is_api = path.starts_with("/api/");
    let request = Arc::new((visit, path, uri, headers));
    let mut tries = 1;
    loop {
        let library = match &needs {
            Some((id, attempt)) => {
                let wait = is_api.then(|| server.waits.try_acquire());
                let patience = match &wait {
                    None => SOON,
                    Some(Ok(_)) => FOREVER,
                    // Too many wait already, so this one only gets what is there.
                    Some(Err(_)) => Duration::ZERO,
                };
                server.keeper.ready(id, attempt.as_deref(), patience).await
            }
            None => server.keeper.library(),
        };
        let (site, request) = (server.site(library), request.clone());
        let (needs, keeper) = (needs.clone().filter(|_| tries < TRIES), server.keeper.clone());
        let work = move || {
            let (visit, path, uri, headers) = &*request;
            let query = uri.query().unwrap_or_default();
            let response = match is_api {
                true => api_response(shs_api::get(&site.library, path, query)),
                false => page_response(site.get(visit, path, query), path, headers),
            };
            // The history file can have been replaced since we opened it.
            let failed = response.status() == StatusCode::INTERNAL_SERVER_ERROR;
            let renewed = needs
                .filter(|_| failed)
                .is_some_and(|(id, attempt)| keeper.renew(&site.library, &id, attempt.as_deref()));
            (!renewed).then_some(response)
        };
        // Reading a large stage takes a while, so it must not hold up other requests.
        match tokio::task::spawn_blocking(work).await {
            Ok(Some(response)) => return response,
            Ok(None) => tries += 1,
            Err(_) => {
                let plain = [(header::CONTENT_TYPE, "text/plain")];
                return (StatusCode::INTERNAL_SERVER_ERROR, plain, "").into_response();
            }
        }
    }
}

/// Nothing here can be changed.
async fn other_method(method: Method, uri: Uri, headers: HeaderMap) -> HttpResponse {
    let mut response = match method {
        Method::OPTIONS => ().into_response(),
        _ => {
            let answer = Answer::Error { status: 405, message: "Method Not Allowed".into() };
            page_response(answer, uri.path(), &headers)
        }
    };
    response.headers_mut().insert(header::ALLOW, HeaderValue::from_static("GET, HEAD, OPTIONS"));
    protect(response.headers_mut(), &policy(&Visit::new("").nonce));
    response
}

/// The headers that Spark sends with everything. The policy decides which scripts may run.
fn protect(headers: &mut HeaderMap, policy: &str) {
    let fixed = [
        (header::CACHE_CONTROL, "no-cache, no-store, must-revalidate"),
        (header::CONTENT_SECURITY_POLICY, policy),
        (header::X_FRAME_OPTIONS, "SAMEORIGIN"),
        (header::X_XSS_PROTECTION, "0"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ];
    for (name, value) in fixed {
        let value = HeaderValue::from_str(value).expect("plain text");
        headers.entry(name).or_insert(value);
    }
}

fn policy(nonce: &str) -> String {
    format!(
        "default-src 'self'; script-src 'self' 'nonce-{nonce}'; style-src 'self' 'unsafe-inline'; \
         img-src 'self' data:; object-src 'none'; base-uri 'self'; frame-ancestors 'self';"
    )
}

fn page_response(answer: Answer, path: &str, headers: &HeaderMap) -> HttpResponse {
    let status = |status| StatusCode::from_u16(status).expect("a valid status");
    let content = |content_type: &'static str| [(header::CONTENT_TYPE, content_type)];
    match answer {
        Answer::Page { status: code, html } => {
            (status(code), content("text/html;charset=utf-8"), html).into_response()
        }
        Answer::Json => (content("text/json;charset=utf-8"), "").into_response(),
        Answer::Text(text) => (content("text/plain;charset=utf-8"), text).into_response(),
        Answer::File { content_type, body } => {
            // Browsers keep the file, and ask each time whether it is still the same.
            let tag = format!("\"{:08x}\"", crc32c::crc32c(body));
            let known = headers.get_all(header::IF_NONE_MATCH).iter();
            let mut known = known.filter_map(|tags| tags.to_str().ok()).flat_map(|t| t.split(','));
            // A proxy that compresses the file puts `W/` before the tag.
            let known = known.any(|known| {
                let known = known.trim();
                known == "*" || known.strip_prefix("W/").unwrap_or(known) == tag
            });
            let caching = [(header::CACHE_CONTROL, "no-cache".to_owned()), (header::ETAG, tag)];
            if known {
                return (StatusCode::NOT_MODIFIED, caching).into_response();
            }
            (content(content_type), caching, body).into_response()
        }
        Answer::Redirect { to, permanent } => {
            let code = if permanent { 301 } else { 302 };
            match HeaderValue::from_bytes(to.as_bytes()) {
                Ok(to) => (status(code), [(header::LOCATION, to)]).into_response(),
                Err(_) => status(400).into_response(),
            }
        }
        Answer::Error { status: code, message } => {
            let page = error_page(code, path, &message);
            (status(code), content("text/html;charset=utf-8"), page).into_response()
        }
    }
}

fn api_response(response: Response) -> HttpResponse {
    let status = StatusCode::from_u16(response.status).expect("a valid status");
    let content_type = [(header::CONTENT_TYPE, response.content_type)];
    if status == StatusCode::SERVICE_UNAVAILABLE {
        // The connection is needed for others.
        let headers = [(header::RETRY_AFTER, LATER), (header::CONNECTION, "close")];
        return (status, content_type, headers, response.body).into_response();
    }
    let Some(download) = response.download else {
        return (status, content_type, response.body).into_response();
    };
    let disposition = format!("attachment; filename={}", download.file_name);
    let disposition = [(header::CONTENT_DISPOSITION, latin1(&disposition))];
    (status, content_type, disposition, download.body()).into_response()
}

/// Like Spark's web server, which puts a space for a letter that Latin-1 doesn't have.
fn latin1(text: &str) -> HeaderValue {
    let bytes = text.encode_utf16().map(|unit| match u8::try_from(unit) {
        Ok(byte) if byte >= b' ' && byte != 0x7f => byte,
        _ => b' ',
    });
    HeaderValue::from_bytes(&bytes.collect::<Vec<_>>()).expect("no control characters")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpStream};
    use std::thread;
    use std::time::Instant;

    const SHORT: Duration = Duration::from_millis(500);
    const LONG: Duration = Duration::from_secs(3600);
    /// More than the buffers of the system take.
    const SIZE: usize = 60_000_000;

    fn start(patience: Patience) -> SocketAddr {
        let (send, receive) = std::sync::mpsc::channel();
        thread::spawn(move || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                send.send(listener.local_addr().unwrap()).unwrap();
                let router = Router::new()
                    .route("/small", axum::routing::get(|| async { "small" }))
                    .route("/large", axum::routing::get(|| async { vec![0; SIZE] }));
                serve_router(listener, router, patience).await
            })
        });
        receive.recv().unwrap()
    }

    fn connect(address: SocketAddr, text: &str) -> TcpStream {
        let mut stream = TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        stream.write_all(text.as_bytes()).unwrap();
        stream
    }

    #[test]
    fn a_client_that_asks_nothing_is_cut() {
        let address = start(Patience { request: SHORT, answer: LONG });
        for text in ["", "GET /small HTTP/1.1\r\nHost: ", "GET /small HTTP/1.1\r\nHost: x\r\n\r\n"]
        {
            let start = Instant::now();
            let mut answer = String::new();
            connect(address, text).read_to_string(&mut answer).unwrap();
            assert_eq!(answer.ends_with("small"), text.ends_with("\r\n\r\n"), "{answer}");
            assert!(start.elapsed() >= SHORT);
        }
    }

    #[test]
    fn a_client_that_takes_nothing_is_cut_and_a_slow_one_is_not() {
        let address = start(Patience { request: SHORT, answer: SHORT });
        let ask =
            || connect(address, "GET /large HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
        let mut stalled = ask();
        let mut slow = ask();
        let start = Instant::now();
        let mut size = 0;
        // So small that the slow one needs at least 30 reads, and three times its patience.
        let mut part = vec![0; 2_000_000];
        loop {
            match slow.read(&mut part).unwrap() {
                0 => break,
                count => size += count,
            }
            thread::sleep(SHORT / 10);
        }
        assert!(size > SIZE && start.elapsed() > SHORT * 2, "{size} {:?}", start.elapsed());
        thread::sleep(SHORT * 2);
        let mut size = 0;
        while let Ok(count @ 1..) = stalled.read(&mut part) {
            size += count;
        }
        assert!(size < SIZE, "{size}");
    }
}
