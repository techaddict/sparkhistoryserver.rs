//! What the server shows while event logs are converted.
mod common;

use common::{send, serve};
use std::fs;
use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant};

const LOG: &str = r#"{"Event":"SparkListenerApplicationStart","App Name":"a <b>","App ID":"app","Timestamp":1,"User":"u"}
{"Event":"SparkListenerEnvironmentUpdate"}
{"Event":"SparkListenerApplicationEnd","Timestamp":9}
"#;

fn get(address: SocketAddr, path: &str) -> String {
    String::from_utf8(send(address, "GET", path, "")).unwrap()
}

#[test]
fn an_application_can_be_opened_before_its_log_is_converted() {
    let logs = tempfile::tempdir().unwrap();
    fs::write(logs.path().join("app"), LOG).unwrap();
    fs::write(logs.path().join("other"), LOG.replace("\"app\"", "\"other\"")).unwrap();
    let (address, keeper, _store) = serve(logs.path().to_str().unwrap(), "");

    // The list has both, and only the pages of an application need its history file.
    let home = get(address, "/");
    assert!(home.contains("There are 2 event log(s) currently being processed"), "{home}");
    let list = get(address, "/api/v1/applications?minDate=1960-01-01");
    assert!(list.contains("\"app\"") && list.contains("\"other\""), "{list}");
    let start = Instant::now();
    assert!(get(address, "/history/other").contains("301 Moved"));
    assert!(start.elapsed() < Duration::from_secs(1), "this needs no history file");
    let page = get(address, "/history/other/jobs/");
    assert!(page.contains("200 OK") && page.contains("The event log of other is converted once"));
    assert!(page.contains("setTimeout(() => location.reload(), 1000);"));
    assert!(page.contains("before this one: 0") && page.contains("a &lt;b&gt;"), "{page}");

    // A program gets the answer when it is there.
    let program = thread::spawn(move || get(address, "/api/v1/applications/app/environment"));
    thread::sleep(Duration::from_millis(300));
    assert!(!program.is_finished());
    keeper.convert_all();
    assert!(program.join().unwrap().contains("200 OK"));
    assert!(!get(address, "/history/other/jobs/").contains("converted once"));
    assert!(!get(address, "/").contains("currently being processed"));
}

#[test]
fn a_log_that_can_not_be_converted_says_why() {
    let logs = tempfile::tempdir().unwrap();
    let start = LOG.lines().next().unwrap();
    fs::write(logs.path().join("app"), format!("{start}\n{{\n")).unwrap();
    let (address, keeper, _store) = serve(logs.path().to_str().unwrap(), "");
    keeper.convert_all();
    let page = get(address, "/history/app/jobs/");
    assert!(page.contains("404 Not Found") && page.contains("Application app not found."));
    assert!(page.contains("can't be converted: ") && page.contains("line 2: EOF"), "{page}");
    assert!(get(address, "/api/v1/applications?minDate=1960-01-01").ends_with("\r\n\r\n[]"));
    // An application that nobody has heard of has no reason.
    assert!(!get(address, "/history/other/jobs/").contains("can't be converted"));
}

#[test]
fn a_history_file_can_be_deleted_while_the_server_runs() {
    let logs = tempfile::tempdir().unwrap();
    fs::write(logs.path().join("app"), LOG).unwrap();
    let (address, keeper, store) = serve(logs.path().to_str().unwrap(), "");
    keeper.convert_all();
    let environment = "/api/v1/applications/app/environment";
    assert!(get(address, environment).contains("200 OK"));

    // The log is converted again.
    let file = store.path().join("app/app.shs");
    fs::remove_file(&file).unwrap();
    let program = thread::spawn(move || get(address, environment));
    thread::sleep(Duration::from_millis(300));
    keeper.convert_all();
    assert!(program.join().unwrap().contains("200 OK"));

    // Without the log, the history file is all there is.
    fs::remove_file(logs.path().join("app")).unwrap();
    keeper.look().unwrap();
    assert!(get(address, environment).contains("200 OK"));
    fs::remove_file(&file).unwrap();
    assert!(get(address, environment).contains("404"));
    assert!(get(address, "/api/v1/applications?minDate=1960-01-01").ends_with("\r\n\r\n[]"));
}
