//! What the server shows while event logs are converted.
mod common;
#[path = "../../format/tests/common/mod.rs"]
mod fake;

use common::{WAITS, send, serve, serve_places};
use fake::Fake;
use std::fs;
use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant};

const LOG: &str = r#"{"Event":"SparkListenerApplicationStart","App Name":"a <b>","App ID":"app","Timestamp":1,"User":"u"}
{"Event":"SparkListenerEnvironmentUpdate"}
{"Event":"SparkListenerApplicationEnd","Timestamp":9}
"#;

/// Of an application that never ends.
const START: &str = r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"app","Timestamp":1,"User":"u"}
"#;

fn start_of(id: &str, attempt: &str) -> String {
    START.replace("\"app\"", &format!("\"{id}\",\"App Attempt ID\":\"{attempt}\""))
}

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
    assert!(page.contains("This event log comes next.") && page.contains("a &lt;b&gt;"), "{page}");

    // One with attempts, which still runs.
    for attempt in ["1", "2"] {
        let start = start_of("both", attempt);
        fs::write(logs.path().join(format!("both_{attempt}.inprogress")), start).unwrap();
    }
    keeper.look().unwrap();
    let start = Instant::now();
    assert!(get(address, "/history/both/1").contains("301 Moved"));
    assert!(start.elapsed() < Duration::from_secs(1), "this needs no history file");
    let page = get(address, "/history/both/1/");
    assert!(page.contains("of both is converted first. It still grows"), "{page}");
    assert!(page.contains("come before this one: 1"), "{page}");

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
    let answer = get(address, "/api/v1/applications/app/jobs");
    let reason = "no such app: app. Its event log can't be converted: ";
    assert!(answer.contains("404 Not Found") && answer.contains(reason), "{answer}");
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

/// Else they take all connections that the server can have.
#[test]
fn only_some_programs_can_wait_at_once() {
    let logs = tempfile::tempdir().unwrap();
    fs::write(logs.path().join("app"), LOG).unwrap();
    let (address, keeper, _store) = serve(logs.path().to_str().unwrap(), "");
    let environment = "/api/v1/applications/app/environment";
    let programs: Vec<_> =
        (0..WAITS).map(|_| thread::spawn(move || get(address, environment))).collect();
    thread::sleep(Duration::from_millis(300));
    let start = Instant::now();
    let answer = get(address, environment).to_lowercase();
    assert!(answer.contains("503 service") && answer.contains("retry-after: 5\r\n"), "{answer}");
    assert!(get(address, "/").contains("200 OK"));
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(programs.iter().all(|program| !program.is_finished()));
    keeper.convert_all();
    for program in programs {
        assert!(program.join().unwrap().contains("200 OK"));
    }
    // Nobody waits any more, and what is ready needs no wait.
    assert!(get(address, environment).contains("200 OK"));
}

#[test]
fn each_attempt_that_can_not_be_converted_has_its_own_reason() {
    let logs = tempfile::tempdir().unwrap();
    for attempt in ["1", "2"] {
        let start = start_of("m", attempt);
        fs::write(logs.path().join(format!("m_{attempt}")), start + "{\n").unwrap();
    }
    let (address, keeper, _store) = serve(logs.path().to_str().unwrap(), "");
    keeper.convert_all();
    let page = |path: &str| {
        let page = get(address, path);
        assert!(page.contains("404 Not Found"), "{page}");
        page
    };
    let reasons = |page: String| {
        ["1", "2", "3"].map(|attempt| {
            page.contains(&format!("The event log of attempt {attempt} can't be converted: "))
        })
    };
    assert_eq!(reasons(page("/history/m/")), [true, true, false]);
    assert_eq!(reasons(page("/history/m/1/jobs/")), [true, false, false]);
    assert_eq!(reasons(page("/history/m/2/jobs/")), [false, true, false]);
    assert_eq!(reasons(page("/history/m/3/jobs/")), [false; 3]);
    let answers = ["1", "2", "3"].map(|n| page(&format!("/api/v1/applications/m/{n}/jobs")));
    let reasons = answers.map(|answer| {
        answer.split_once("Its event log can't be converted: ").map(|x| x.1.to_owned())
    });
    assert!(
        reasons[0].is_some() && reasons[1].is_some() && reasons[0] != reasons[1],
        "{reasons:?}"
    );
    assert!(reasons[2].is_none());
}

#[test]
fn a_page_says_when_a_log_can_not_be_read_for_now() {
    let logs = tempfile::tempdir().unwrap();
    fs::write(logs.path().join("app"), LOG).unwrap();
    let (address, keeper, _store) = serve(logs.path().to_str().unwrap(), "");
    assert!(get(address, "/").contains("There are 1 event log(s)"));
    // The log is gone, which only the next look finds out.
    fs::remove_file(logs.path().join("app")).unwrap();
    keeper.convert_all();
    let page = get(address, "/history/app/jobs/");
    assert!(page.contains("200 OK") && page.contains("tries it again when it looks"), "{page}");
    keeper.look().unwrap();
    assert!(get(address, "/history/app/jobs/").contains("404 Not Found"));
}

/// The log is converted already, so nobody waits for that.
#[test]
fn a_page_says_when_a_history_file_can_not_be_opened_for_now() {
    let (fake, base) = Fake::new();
    let (logs, store) = (base.join("logs"), base.join("store"));
    fs::create_dir(fake.dir.path().join("logs")).unwrap();
    fs::write(fake.dir.path().join("logs/app"), LOG).unwrap();
    serve_places(&logs, &store, "").1.convert_all();
    fake.fail(|asked| (asked == "list /store/app").then(|| std::io::ErrorKind::TimedOut.into()));
    let (address, keeper) = serve_places(&logs, &store, "");
    let reason = "The storage gives no answer for the history file of this application.";
    let environment = "/api/v1/applications/app/environment";
    let start = Instant::now();
    let answer = get(address, environment);
    assert!(answer.contains("503 Service") && answer.contains(reason), "{answer}");
    let page = get(address, "/history/app/jobs/");
    assert!(page.contains(reason) && !page.contains("is converted once"), "{page}");
    assert!(page.contains("setTimeout(() => location.reload(), 1000);"));
    assert!(start.elapsed() < Duration::from_secs(1));
    fake.fail(|_| None);
    keeper.look().unwrap();
    assert!(get(address, environment).contains("200 OK"));
}

/// Like Spark, which knows then that there may be some.
#[test]
fn nobody_is_told_to_look_for_mistakes_while_logs_are_in_work() {
    let logs = tempfile::tempdir().unwrap();
    fs::write(logs.path().join("app.inprogress"), START).unwrap();
    let (address, keeper, _store) = serve(logs.path().to_str().unwrap(), "");
    for (convert, asks) in [(false, false), (true, true)] {
        if convert {
            keeper.convert_all();
        }
        let page = get(address, "/");
        assert!(page.contains("No completed applications found!"), "{page}");
        assert_eq!(page.contains("Did you specify the correct logging directory?"), asks);
        // Spark has a line end there, which counts as a space.
        assert_eq!(page.contains("<br> It is also possible"), asks);
    }
}

#[test]
fn an_application_that_is_not_found_yet_may_still_come() {
    let (fake, base) = Fake::new();
    let logs = base.join("logs");
    fs::create_dir(fake.dir.path().join("logs")).unwrap();
    fs::write(fake.dir.path().join("logs/app"), LOG).unwrap();
    // The first look can't even list the logs.
    fake.fail(|asked| (asked == "list /logs").then(|| std::io::ErrorKind::TimedOut.into()));
    let (address, keeper) = serve_places(&logs, &base.join("store"), "");
    let page = get(address, "/history/app/jobs/");
    assert!(page.contains("503 Service") && page.contains("Application app not found, but"));
    assert!(page.contains("setTimeout(() => location.reload(), 1000);"), "{page}");
    let answer = get(address, "/api/v1/applications/app/jobs").to_lowercase();
    assert!(answer.contains("503 service") && answer.contains("retry-after: 5\r\n"), "{answer}");
    fake.fail(|_| None);
    keeper.look().unwrap();
    assert!(get(address, "/history/app/jobs/").contains("200 OK"));
    assert!(get(address, "/history/other/jobs/").contains("404 Not Found"));
}
