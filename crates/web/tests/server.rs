//! What only a real connection shows.
mod common;

use shs_web::Site;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use tempfile::TempDir;

fn start() -> (SocketAddr, TempDir) {
    let (site, store) = common::site("api/tests/rules/logs", "");
    (serve(site), store)
}

fn serve(site: Site) -> SocketAddr {
    let (send, receive) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            send.send(listener.local_addr().unwrap()).unwrap();
            shs_web::server::serve(listener, shs_web::server::Current::new(site)).await
        })
    });
    receive.recv().unwrap()
}

fn ask(address: SocketAddr, path: &str, headers: &str) -> Vec<u8> {
    send(address, "GET", path, headers)
}

fn send(address: SocketAddr, method: &str, path: &str, headers: &str) -> Vec<u8> {
    let mut stream = TcpStream::connect(address).unwrap();
    write!(stream, "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{headers}\r\n")
        .unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).unwrap();
    answer
}

/// The status line, the headers in lower case, and the body.
fn get(address: SocketAddr, path: &str, headers: &str) -> (String, String, Vec<u8>) {
    let answer = ask(address, path, headers);
    let end = answer.windows(4).position(|part| part == b"\r\n\r\n").unwrap();
    let head = String::from_utf8(answer[..end].to_vec()).unwrap().to_lowercase();
    let (status, headers) = head.split_once("\r\n").unwrap();
    (status.to_owned(), headers.to_owned(), answer[end + 4..].to_vec())
}

#[test]
fn only_the_scripts_of_a_page_may_run_on_it() {
    let (address, _store) = start();
    let (status, headers, body) = get(address, "/history/app-rules/jobs/", "");
    assert_eq!(status, "http/1.1 200 ok");
    let nonce = headers.split("'nonce-").nth(1).unwrap().split('\'').next().unwrap();
    let body = String::from_utf8(body).unwrap();
    assert!(body.contains(&format!("<script nonce=\"{nonce}\">")));
    let (_, others, _) = get(address, "/history/app-rules/jobs/", "");
    assert!(!others.contains(nonce));
    for header in [
        "cache-control: no-cache, no-store, must-revalidate",
        "x-frame-options: sameorigin",
        "x-content-type-options: nosniff",
        "content-type: text/html;charset=utf-8",
    ] {
        assert!(headers.contains(header), "{header}");
    }
}

#[test]
fn browsers_can_keep_static_files() {
    let (address, _store) = start();
    let (_, headers, body) = get(address, "/static/webui.css", "");
    assert!(
        headers.contains("cache-control: no-cache\r\n")
            || headers.ends_with("cache-control: no-cache")
    );
    let tag = headers.split("etag: ").nth(1).unwrap().split("\r\n").next().unwrap();
    let (status, _, again) =
        get(address, "/static/webui.css", &format!("If-None-Match: {tag}\r\n"));
    assert_eq!((status.as_str(), again.len()), ("http/1.1 304 not modified", 0));
    for (known, status) in [
        (format!("W/{tag}"), "304"),
        (format!("\"x\", W/{tag}"), "304"),
        ("*".into(), "304"),
        ("\"x\", W/\"y\"".into(), "200"),
    ] {
        let answer = get(address, "/static/webui.css", &format!("If-None-Match: {known}\r\n"));
        assert_eq!(answer.0.split(' ').nth(1), Some(status), "{known}");
    }
    let (_, headers, small) = get(address, "/static/webui.css", "Accept-Encoding: gzip\r\n");
    assert!(headers.contains("content-encoding: gzip"));
    assert!(small.len() < body.len() / 2);
}

#[test]
fn an_error_is_a_page_without_markup_from_the_address() {
    let (address, _store) = start();
    let (status, _, body) = get(address, "/history/app-rules/stages/pool/?poolname=%3Cb%3E", "");
    assert_eq!(status, "http/1.1 400 bad request");
    let body = String::from_utf8(body).unwrap();
    assert!(body.contains("Unknown pool") && !body.contains("<b>"));
}

#[test]
fn the_api_is_on_the_same_server() {
    let (address, _store) = start();
    let (status, headers, body) = get(address, "/api/v1/applications/app-rules", "");
    assert_eq!(status, "http/1.1 200 ok");
    assert!(headers.contains("content-type: application/json"));
    assert!(String::from_utf8(body).unwrap().contains("\"app-rules\""));
}

/// Like Spark's server, which sends Latin-1.
#[test]
fn an_id_can_have_any_letters() {
    let dir = tempfile::tempdir().unwrap();
    let start = r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"ï日😀\n","Timestamp":1,"User":"u"}"#;
    std::fs::create_dir(dir.path().join("logs")).unwrap();
    std::fs::write(dir.path().join("logs/x"), start).unwrap();
    let (site, _store) = common::site(dir.path().join("logs").to_str().unwrap(), "");
    let answer = ask(serve(site), "/api/v1/applications/%C3%AF%E6%97%A5%F0%9F%98%80%0A/logs", "");
    assert!(answer.starts_with(b"HTTP/1.1 200 "), "{}", answer.escape_ascii());
    let name = b"filename=eventLogs-\xef    .zip\r\n";
    let found = answer.windows(name.len()).any(|bytes| bytes == name);
    assert!(found, "{}", answer.escape_ascii());
}

/// Recorded from Spark's history server.
#[test]
fn odd_addresses_answer_like_sparks() {
    let (address, _store) = start();
    let long = format!("/?a={}", "b".repeat(9000));
    for (path, status) in [
        ("//x", 400),
        ("/history//x", 400),
        ("/%zz", 400),
        ("/%", 400),
        ("/static%2Fwebui.css", 400),
        ("/a/../../x", 400),
        ("/static/./webui.css", 200),
        ("/static/sql/../webui.css", 200),
        ("/static/..", 200),
        ("/history/app-rules/./jobs/", 200),
        (&long, 414),
    ] {
        let answer = get(address, path, "");
        assert_eq!(answer.0.split(' ').nth(1), Some(status.to_string().as_str()), "{path}");
    }
    let answer = ask(address, "/history/app-rules?x=é", "");
    let location = "location: /history/app-rules/?x=é\r\n".as_bytes();
    assert!(answer.windows(location.len()).any(|part| part == location));
}

#[test]
fn other_methods_change_nothing() {
    let (address, _store) = start();
    for (method, status) in [("OPTIONS", "200"), ("POST", "405"), ("DELETE", "405")] {
        let answer = String::from_utf8(send(address, method, "/", "")).unwrap().to_lowercase();
        assert_eq!(answer.split(' ').nth(1), Some(status));
        assert!(answer.contains("allow: get, head, options\r\n"), "{answer}");
        assert!(answer.contains("x-content-type-options: nosniff\r\n"), "{answer}");
    }
}
