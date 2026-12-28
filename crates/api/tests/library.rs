//! Which logs are converted again when the server starts, and what is left of old ones.
use serde_json::Value;
use shs_api::get;
use shs_api::library::Library;
use shs_format::container::{PART_NAME, Writer};
use shs_replay::events::parse;
use shs_replay::limits::Limits;
use shs_replay::state::State;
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

/// Writes what our Spark plugin does, for an application that has or has not ended.
fn written(dir: &Path, name: &str, events: &[&str], ended: bool) {
    let mut writer = Writer::create(&dir.join(name)).unwrap();
    let text = events.concat();
    let mut state = State::live(Limits::default());
    for line in text.lines() {
        state.apply(parse(line).unwrap().unwrap(), &mut writer).unwrap();
    }
    match ended {
        true => state.finish(writer).unwrap(),
        false => state.finish(writer.save().unwrap()).unwrap(),
    };
}

#[test]
fn files_of_the_plugin_are_shown_as_they_change() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, plugin) = (dir.path().join("logs"), dir.path().join("plugin"));
    fs::create_dir_all(&logs).unwrap();
    fs::create_dir_all(plugin.join("starting")).unwrap();
    fs::write(plugin.join("a file"), "").unwrap();
    let store = dir.path().join("store");
    let library = Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}"));
    let mut library = library.unwrap().with_written(&plugin);
    let mut problems = Vec::new();
    let mut states = |library: &mut Library| {
        library.refresh(|text| problems.push(text.to_owned())).unwrap();
        let apps: Value = serde_json::from_slice(
            &get(library, "/api/v1/applications", "minDate=1960-01-01&minEndDate=1960-01-01").body,
        )
        .unwrap();
        let apps = apps.as_array().unwrap().iter();
        let state = |app: &Value| app["attempts"][0]["completed"].as_bool().unwrap();
        (apps.map(state).collect::<Vec<_>>(), std::mem::take(&mut problems))
    };
    assert_eq!(states(&mut library), (vec![], vec![]));
    written(&plugin, "app", &[START, ENVIRONMENT], false);
    assert_eq!(states(&mut library), (vec![false], vec![]));
    assert_eq!(get(&library, "/api/v1/applications/app/jobs", "").status, 200);
    assert_eq!(get(&library, "/api/v1/applications/app/logs", "").status, 404);

    // It stays as it was when the new file is bad, and the problem is told once.
    fs::write(plugin.join("app/app.shs"), "text").unwrap();
    let (apps, problems) = states(&mut library);
    assert_eq!((apps, problems.len()), (vec![false], 1));
    assert_eq!(states(&mut library), (vec![false], vec![]));

    let dropped = "{\"Event\":\"SparkFastHistoryEnd\",\"Dropped Events\":3}\n";
    written(&plugin, "app", &[START, ENVIRONMENT, END, dropped], true);
    let lacks = "app lacks 3 events that Spark dropped".to_owned();
    assert_eq!(states(&mut library), (vec![true], vec![lacks]));
    fs::remove_dir_all(plugin.join("app")).unwrap();
    assert_eq!(states(&mut library), (vec![], vec![]));
}

#[test]
fn an_application_with_both_files_is_shown_once() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, plugin) = (dir.path().join("logs"), dir.path().join("plugin"));
    fs::create_dir_all(&logs).unwrap();
    fs::write(logs.join("app"), [START, ENVIRONMENT, END].concat()).unwrap();
    let store = dir.path().join("store");
    for ended in [false, true] {
        written(&plugin, "app", if ended { &[START, END] } else { &[START] }, ended);
        let library = Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}"));
        let mut library = library.unwrap().with_written(&plugin);
        library.refresh(|text| panic!("{text}")).unwrap();
        assert_eq!(library.len(), 1);
        assert!(library.has_any(true) && !library.has_any(false));
        assert_eq!(get(&library, "/api/v1/applications/app/logs", "").status, 200);
    }
}

/// Such as when the storage was away for a moment.
#[test]
fn a_file_of_the_plugin_is_tried_again_after_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, plugin) = (dir.path().join("logs"), dir.path().join("plugin"));
    fs::create_dir_all(&logs).unwrap();
    written(&plugin, "app", &[START], false);
    let (part, away) = (plugin.join("app").join(PART_NAME), dir.path().join("away"));
    fs::rename(&part, &away).unwrap();
    let library = Library::open(&logs, &dir.path().join("store"), &Limits::default(), |_| {});
    let mut library = library.unwrap().with_written(&plugin);
    let mut problems = Vec::new();
    for _ in 0..2 {
        library.refresh(|text| problems.push(text.to_owned())).unwrap();
        assert!(library.is_empty());
    }
    assert_eq!(problems.len(), 1, "{problems:?}");
    fs::rename(&away, &part).unwrap();
    library.refresh(|text| panic!("{text}")).unwrap();
    assert_eq!(library.len(), 1);
}

/// A folder that can't be looked into, here because its name leads back to itself.
#[test]
fn a_folder_of_the_plugin_that_cannot_be_opened_is_told() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, plugin) = (dir.path().join("logs"), dir.path().join("plugin"));
    fs::create_dir_all(&logs).unwrap();
    fs::create_dir_all(&plugin).unwrap();
    std::os::unix::fs::symlink("app", plugin.join("app")).unwrap();
    let library = Library::open(&logs, &dir.path().join("store"), &Limits::default(), |_| {});
    let mut library = library.unwrap().with_written(&plugin);
    let mut problems = Vec::new();
    library.refresh(|text| problems.push(text.to_owned())).unwrap();
    assert!(problems.len() == 1 && problems[0].starts_with("skipped app: open "), "{problems:?}");
}
