//! Which logs are converted again when the server starts, and what is left of old ones.
use serde_json::Value;
use shs_api::get;
use shs_api::library::Library;
use shs_replay::limits::Limits;
use std::fs;
use std::path::Path;

const START: &str = r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"app","Timestamp":1,"User":"u"}
"#;
const ENVIRONMENT: &str = r#"{"Event":"SparkListenerEnvironmentUpdate"}
"#;
const END: &str = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":9}
"#;

/// Starts the server and returns whether its only application is shown as completed.
fn completed(dir: &Path) -> bool {
    let (logs, store) = (dir.join("logs"), dir.join("store"));
    let report = |text: &str| panic!("{text}");
    let library = Library::open(&logs, &store, &Limits::default(), report).unwrap();
    assert_eq!(library.len(), 1);
    let app: Value =
        serde_json::from_slice(&get(&library, "/api/v1/applications/app", "").body).unwrap();
    app["attempts"][0]["completed"].as_bool().unwrap()
}

/// Only the name of the status file changes then.
#[test]
fn a_rolling_log_is_read_again_when_it_is_completed() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("logs/eventlog_v2_app");
    fs::create_dir_all(&log).unwrap();
    fs::write(log.join("events_1_app"), [START, ENVIRONMENT, END].concat()).unwrap();
    fs::write(log.join("appstatus_app.inprogress"), "").unwrap();
    assert!(!completed(dir.path()));
    fs::rename(log.join("appstatus_app.inprogress"), log.join("appstatus_app")).unwrap();
    assert!(completed(dir.path()));
}

#[test]
fn the_history_file_of_a_log_goes_when_the_log_is_renamed() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    fs::write(logs.join("app.inprogress"), START).unwrap();
    assert!(!completed(dir.path()));
    // Not ours, so they stay, with their folders.
    fs::create_dir(store.join("other.inprogress")).unwrap();
    fs::write(store.join("other.inprogress/app.shs"), "text").unwrap();

    fs::remove_file(logs.join("app.inprogress")).unwrap();
    fs::write(logs.join("app"), [START, END].concat()).unwrap();
    fs::copy(logs.join("app"), logs.join("other")).unwrap();
    assert!(completed(dir.path()));
    assert!(store.join("app/app.shs").exists());
    assert!(!store.join("app.inprogress").exists());
    assert!(store.join("other.inprogress/app.shs").exists());
}

/// Spark can leave both, and then each has its history file.
#[test]
fn the_history_file_of_a_log_that_is_still_there_stays() {
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    fs::create_dir_all(&logs).unwrap();
    fs::write(logs.join("app.inprogress"), START).unwrap();
    fs::write(logs.join("app"), [START, END].concat()).unwrap();
    completed(dir.path());
    assert!(dir.path().join("store/app.inprogress/app.shs").exists());
}

/// Spark stops reading at such an event, and then knows no application.
#[test]
fn an_application_without_its_name_time_or_user_is_not_listed() {
    let listed = |start: String| {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("app"), start + ENVIRONMENT + END).unwrap();
        let mut problems = Vec::new();
        let report = |text: &str| problems.push(text.to_owned());
        let store = dir.path().join(".store");
        let library = Library::open(dir.path(), &store, &Limits::default(), report).unwrap();
        (library.len(), problems)
    };
    for field in [r#""App Name":"a","#, r#""Timestamp":1,"#, r#","User":"u""#] {
        let (count, problems) = listed(START.replace(field, ""));
        assert_eq!(count, 0, "{field}");
        assert!(problems[0].contains("line 1: missing field"), "{problems:?}");
    }
    for text in [r#""a""#, r#""u""#] {
        assert_eq!(listed(START.replace(text, "null")), (1, vec![]), "{text}");
    }
}
