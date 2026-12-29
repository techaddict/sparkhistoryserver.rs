//! Not every test file uses all of this.
#![allow(dead_code)]

use shs_api::folders::Folders;
use shs_api::keeper::Keeper;
use shs_api::library::Library;
use shs_format::place::Place;
use shs_replay::limits::Limits;
use shs_web::server::Server;
use shs_web::settings::Settings;
use shs_web::text::Clock;
use shs_web::{Answer, Site, Visit};
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;

/// How many programs can wait for a conversion at once.
pub const WAITS: usize = 3;

/// The server for a folder of logs in this repository. The folder must live as long as the server.
pub fn site(logs: &str, properties: &str) -> (Site, TempDir) {
    let store = tempfile::tempdir().unwrap();
    let logs = Path::new(env!("CARGO_MANIFEST_DIR")).join("..").join(logs);
    let limits = Limits::from_properties(properties).unwrap();
    let library = Library::open(&logs, store.path(), &limits, |text| panic!("{text}")).unwrap();
    let settings = Settings::from_properties(properties).unwrap();
    (Site { library, settings: settings.into(), clock: Clock::utc() }, store)
}

/// A server on the network, for a folder of logs in this repository or elsewhere. It has looked for
/// logs once, and has not converted them.
pub fn serve(logs: &str, properties: &str) -> (SocketAddr, Arc<Keeper>, TempDir) {
    let store = tempfile::tempdir().unwrap();
    let logs = Path::new(env!("CARGO_MANIFEST_DIR")).join("..").join(logs);
    let (address, keeper) = serve_places(&(&logs).into(), &store.path().into(), properties);
    (address, keeper, store)
}

pub fn serve_places(logs: &Place, store: &Place, properties: &str) -> (SocketAddr, Arc<Keeper>) {
    let limits = Limits::from_properties(properties).unwrap();
    let report = |text: &str| eprintln!("{text}");
    let (logs, store) = (logs.clone(), store.clone());
    let keeper =
        Keeper::new(Folders::one(logs).unwrap(), store, None, &limits, Default::default(), report);
    let keeper = Arc::new(keeper.unwrap());
    keeper.look().unwrap();
    let settings = Settings::from_properties(properties).unwrap().into();
    let waits = Arc::new(tokio::sync::Semaphore::new(WAITS));
    let server = Server { keeper: keeper.clone(), settings, clock: Clock::utc(), waits };
    let (send, receive) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            send.send(listener.local_addr().unwrap()).unwrap();
            shs_web::server::serve(listener, server).await
        })
    });
    (receive.recv().unwrap(), keeper)
}

pub fn send(address: SocketAddr, method: &str, path: &str, headers: &str) -> Vec<u8> {
    let mut stream = TcpStream::connect(address).unwrap();
    write!(stream, "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{headers}\r\n")
        .unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).unwrap();
    answer
}

/// The answer in one line, or the whole page.
pub fn get(site: &Site, address: &str) -> String {
    get_below(site, "", address)
}

pub fn get_below(site: &Site, root: &str, address: &str) -> String {
    let (path, query) = address.split_once('?').unwrap_or((address, ""));
    let visit = Visit::new(root);
    match site.get(&visit, path, query) {
        Answer::Page { status: 200, html } => html.replace(&visit.nonce, "NONCE"),
        Answer::Page { status, .. } => format!("{status} page"),
        Answer::Json => "json".into(),
        Answer::Text(text) => text,
        Answer::File { content_type, .. } => content_type.into(),
        Answer::Redirect { to, permanent } => {
            format!("{} {to}", if permanent { 301 } else { 302 })
        }
        Answer::Error { status, message } => format!("{status} {message}"),
    }
}

/// Compares a page with a saved one. `tools/compare_pages.py` found the saved ones equal to those of
/// Spark's history server. After a change, compare again, and then save the new pages with
/// `SAVE_PAGES=1 cargo test -p shs-web`.
pub fn check(site: &Site, name: &str, address: &str) {
    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("tests/pages/{name}.html"));
    let page = get(site, address);
    assert!(page.starts_with("<!DOCTYPE html>"), "{address}: {page}");
    // One tag per line, so that `git diff` shows what changed.
    let mut page = page.replace("><", ">\n<");
    if let Some((before, after)) = page.split_once("Time since start: </strong>") {
        let (_, after) = after.split_once("</li>").unwrap();
        page = format!("{before}Time since start: </strong>LONG</li>{after}");
    }
    // Something that never ended runs until now. Nothing in the logs of these tests took a year.
    let hide = |line: &str| match line.strip_prefix("<td>").and_then(|l| l.strip_suffix("</td>")) {
        Some(cell) if is_years(cell) => "<td>LONG</td>".to_owned(),
        _ => line.to_owned(),
    };
    page = page.split('\n').map(hide).collect::<Vec<_>>().join("\n");
    if std::env::var_os("SAVE_PAGES").is_some() {
        fs::write(&file, &page).unwrap();
    }
    let saved = fs::read_to_string(&file).unwrap_or_default();
    if let Some((at, (ours, saved))) =
        page.lines().zip(saved.lines()).enumerate().find(|(_, (ours, saved))| ours != saved)
    {
        panic!("{name}.html, line {}:\n{ours}\ninstead of\n{saved}", at + 1);
    }
    assert_eq!(page.len(), saved.len(), "{name}.html");
}

/// Whether this is a duration of a year or more, such as `3 years 6 weeks 4 days`.
fn is_years(cell: &str) -> bool {
    let words: Vec<_> = cell.split_whitespace().collect();
    words.len().is_multiple_of(2)
        && words.get(1).is_some_and(|unit| unit.starts_with("year"))
        && words.chunks(2).all(|part| {
            part[0].parse::<u32>().is_ok()
                && ["year", "week", "day"].contains(&part[1].trim_end_matches('s'))
        })
}
