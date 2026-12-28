//! Which logs are converted again when the server starts, and what is left of old ones.
#[path = "../../format/tests/common/mod.rs"]
mod common;

use common::Fake;
use serde_json::Value;
use shs_api::get;
use shs_api::library::{Library, keep_apart};
use shs_format::container::{BlockKind, PART_NAME, Writer};
use shs_format::place::Place;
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
        false => state.finish(writer.save([]).unwrap()).unwrap(),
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

    let mut writer = Writer::create(&plugin.join("app")).unwrap();
    let mut state = State::live(Limits::default());
    state.apply(parse(START).unwrap().unwrap(), &mut writer).unwrap();
    state.stopped = "no memory".into();
    state.finish(writer).unwrap();
    let lacks = "app lacks its last events: no memory".to_owned();
    assert_eq!(states(&mut library), (vec![false], vec![lacks]));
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

#[test]
fn an_odd_folder_of_the_plugin_does_not_stop_the_others() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, plugin) = (dir.path().join("logs"), dir.path().join("plugin"));
    fs::create_dir_all(&logs).unwrap();
    for name in ["fifo", "zeros", "folder/app.shs"] {
        fs::create_dir_all(plugin.join(name)).unwrap();
    }
    let fifo = plugin.join("fifo/app.shs");
    assert!(std::process::Command::new("mkfifo").arg(fifo).status().unwrap().success());
    std::os::unix::fs::symlink("/dev/zero", plugin.join("zeros/index.shs")).unwrap();
    written(&plugin, "zz", &[START], false);
    let library = Library::open(&logs, &dir.path().join("store"), &Limits::default(), |_| {});
    let mut library = library.unwrap().with_written(&plugin);
    let mut problems = Vec::new();
    for _ in 0..2 {
        library.refresh(|text| problems.push(text.to_owned())).unwrap();
        assert_eq!(library.len(), 1);
    }
    assert_eq!(problems.len(), 3, "{problems:?}");
    assert!(problems.iter().all(|problem| problem.ends_with("not a file")), "{problems:?}");
}

/// Only a converted log can be converted again.
#[test]
fn only_a_damaged_file_of_a_log_may_be_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, plugin) = (dir.path().join("logs"), dir.path().join("plugin"));
    let store = dir.path().join("store");
    fs::create_dir_all(&logs).unwrap();
    fs::write(logs.join("app"), [START, ENVIRONMENT, END].concat()).unwrap();
    written(&plugin, "other", &[&START.replace("\"app\"", "\"other\""), ENVIRONMENT, END], true);
    // The second time it is not converted.
    for _ in 0..2 {
        let library = Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}"));
        let mut library = library.unwrap().with_written(&plugin);
        library.refresh(|text| panic!("{text}")).unwrap();
        for (id, file) in [("app", store.join("app")), ("other", plugin.join("other"))] {
            let file = file.join("app.shs");
            let good = fs::read(&file).unwrap();
            let mut bad = good.clone();
            bad[6..good.len() - 12].fill(0);
            fs::write(&file, bad).unwrap();
            let answer = get(&library, &format!("/api/v1/applications/{id}/environment"), "");
            let text = String::from_utf8(answer.body).unwrap();
            assert!(answer.status == 500 && text.contains("is damaged"), "{text}");
            assert_eq!(text.contains("Delete this file"), id == "app", "{text}");
            fs::write(&file, good).unwrap();
        }
    }
}

#[test]
fn a_complete_log_stays_when_the_file_of_the_plugin_lacks_events() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, plugin) = (dir.path().join("logs"), dir.path().join("plugin"));
    fs::create_dir_all(&logs).unwrap();
    let dropped = "{\"Event\":\"SparkFastHistoryEnd\",\"Dropped Events\":3}\n";
    written(&plugin, "app", &[START, END, dropped], true);
    for (log, name, status) in [
        ([START, ENVIRONMENT, END].concat(), "app", 200),
        // The file of the plugin has more than this one, but no environment.
        ([START, ENVIRONMENT].concat(), "app.inprogress", 404),
    ] {
        fs::write(logs.join(name), log).unwrap();
        let store = dir.path().join("store");
        let library = Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}"));
        let mut library = library.unwrap().with_written(&plugin);
        library.refresh(|_| {}).unwrap();
        assert!(library.len() == 1 && library.has_any(true));
        let answer = get(&library, "/api/v1/applications/app/environment", "");
        assert_eq!(answer.status, status, "{name}");
        fs::remove_file(logs.join(name)).unwrap();
    }
}

/// Converting a log would write over the plugin's file with the same name.
#[test]
fn the_plugin_and_the_converted_logs_have_their_own_folders() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path();
    fs::create_dir(base.join("one")).unwrap();
    std::os::unix::fs::symlink("one", base.join("link")).unwrap();
    for (store, written, fine) in [
        ("one", "one", false),
        ("one", "two/../one/", false),
        ("link", "one", false),
        ("new", "./new", false),
        ("link/new", "one/new", false),
        ("one", "two", true),
        // One in the other is no problem, as both only touch what is in folders of theirs.
        ("one", "one/plugin", true),
        ("one/store", "one", true),
    ] {
        let found = keep_apart(&(&base.join(store)).into(), &(&base.join(written)).into());
        assert_eq!(found.is_ok(), fine, "{store} {written}");
    }
    let (_, remote) = Fake::new();
    assert!(keep_apart(&remote.join("a"), &remote.join("a")).is_err());
    assert!(keep_apart(&remote.join("a"), &remote.join("b")).is_ok());
    assert!(keep_apart(&remote.join("a"), &"/a".into()).is_ok());
}

#[test]
fn logs_and_history_files_can_be_on_other_storage() {
    let (fake, base) = Fake::new();
    let (logs, store, plugin) = (base.join("logs"), base.join("store"), base.join("plugin"));
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("file");
    let open =
        || Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}")).unwrap();

    fs::write(&file, [START, ENVIRONMENT].concat()).unwrap();
    logs.join("app.inprogress").put(&file).unwrap();
    assert!(open().has_any(false));
    logs.join("app.inprogress").remove().unwrap();
    fs::write(&file, [START, ENVIRONMENT, END].concat()).unwrap();
    logs.join("app").put(&file).unwrap();
    let library = open();
    assert!(library.has_any(true) && !library.has_any(false));
    assert_eq!(library.log_dir, "fake://host/logs");
    assert_eq!(get(&library, "/api/v1/applications/app/jobs", "").status, 200);
    let download = get(&library, "/api/v1/applications/app/logs", "").download.unwrap();
    assert!(download.parts().all(|part| part.is_ok()));
    let stored = store.list().unwrap();
    assert_eq!(stored.iter().map(|entry| &entry.name).collect::<Vec<_>>(), ["app"]);

    // The next time, the log is not read, and a folder of the plugin is not looked at twice.
    fake.asked.lock().unwrap().clear();
    written(dir.path(), "other", &[&START.replace("\"app\"", "\"other\""), END], true);
    plugin.join("other/app.shs").put(&dir.path().join("other/app.shs")).unwrap();
    let mut library = open().with_written(&plugin);
    library.refresh(|text| panic!("{text}")).unwrap();
    assert_eq!(library.len(), 2);
    let asked = std::mem::take(&mut *fake.asked.lock().unwrap());
    assert!(!asked.iter().any(|asked| asked.starts_with("open ")), "{asked:?}");
    library.refresh(|text| panic!("{text}")).unwrap();
    assert_eq!(library.len(), 2);
    assert_eq!(*fake.asked.lock().unwrap(), ["folders /plugin"]);
}

/// Writes what our Spark plugin does on other storage, for an application with this ID.
fn put(plugin: &Place, id: &str, ended: bool) {
    let dir = tempfile::tempdir().unwrap();
    let start = START.replace("\"app\"", &format!("\"{id}\""));
    let mut writer = Writer::create(dir.path()).unwrap();
    writer.add(BlockKind::Tasks, 99, 0, b"as if a stage had ended").unwrap();
    let mut state = State::live(Limits::default());
    let mut apply = |state: &mut State, line: &str| {
        state.apply(parse(line).unwrap().unwrap(), &mut writer).unwrap();
    };
    apply(&mut state, &start);
    let files = if ended {
        apply(&mut state, END);
        state.finish(writer).unwrap();
        vec![("app.shs", "app.shs".to_owned())]
    } else {
        state.finish(writer.save([]).unwrap()).unwrap();
        drop(writer);
        vec![(PART_NAME, format!("part-{:016}.shs", 0)), ("index.shs", "index.shs".to_owned())]
    };
    for (from, to) in files {
        plugin.join(id).join(to).put(&dir.path().join(from)).unwrap();
    }
}

fn library_of(plugin: &Place) -> Library {
    let dir = tempfile::tempdir().unwrap();
    let library = Library::open(dir.path(), &dir.path().join("store"), &Limits::default(), |_| {});
    library.unwrap().with_written(plugin)
}

#[test]
fn a_bad_folder_on_other_storage_is_tried_again_and_stops_no_other() {
    let (fake, plugin) = Fake::new();
    put(&plugin, "bad", false);
    put(&plugin, "good", false);
    let part = fake.dir.path().join("bad/part-0000000000000000.shs");
    let away = tempfile::tempdir().unwrap();
    fs::rename(&part, away.path().join("part")).unwrap();
    let mut library = library_of(&plugin);
    let mut problems = Vec::new();
    for _ in 0..3 {
        library.refresh(|text| problems.push(text.to_owned())).unwrap();
        assert_eq!(library.len(), 1);
    }
    assert!(problems.len() == 1 && problems[0].starts_with("skipped bad: "), "{problems:?}");
    // The time of the folder can stay the same, and then its files are not listed.
    fs::rename(away.path().join("part"), &part).unwrap();
    library.refresh(|text| panic!("{text}")).unwrap();
    assert_eq!(library.len(), 2);
}

/// A listing can be older than what it leads to, and can miss what changes meanwhile.
#[test]
fn an_application_that_ends_during_a_look_stays() {
    let (fake, plugin) = Fake::new();
    put(&plugin, "app", false);
    let mut library = library_of(&plugin);
    library.refresh(|text| panic!("{text}")).unwrap();
    assert!(library.has_any(false));
    let real = fake.dir.path().to_owned();
    let other = tempfile::tempdir().unwrap();
    let (app, away) = (real.join("app"), other.path().join("app"));
    fs::rename(&app, &away).unwrap();
    fake.before(move |_, asked| {
        let missed = asked == "entry /app/app.shs";
        if missed {
            fs::rename(&away, &app).unwrap();
        }
        missed
    });
    library.refresh(|text| panic!("{text}")).unwrap();
    assert_eq!(library.len(), 1);

    // It ends between the listing and the opening.
    put(&plugin, "app", true);
    let done = other.path().join("done");
    fs::rename(real.join("app/app.shs"), &done).unwrap();
    fs::OpenOptions::new()
        .append(true)
        .open(real.join("app/index.shs"))
        .unwrap()
        .set_len(1)
        .unwrap();
    fake.before(move |real, asked| {
        let now = asked == "list /app";
        if now {
            fs::rename(&done, real.join("app/app.shs")).unwrap();
            fs::remove_file(real.join("app/index.shs")).unwrap();
        }
        now
    });
    library.refresh(|text| panic!("{text}")).unwrap();
    assert!(library.has_any(true) && library.len() == 1);
    fs::remove_dir_all(real.join("app")).unwrap();
    library.refresh(|text| panic!("{text}")).unwrap();
    assert!(library.is_empty());
}

/// HDFS keeps the time of a log until it is closed.
#[test]
fn a_log_that_grew_is_converted_again_when_its_time_is_the_same() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    let write = |text: String| {
        fs::write(logs.join("app.inprogress"), text).unwrap();
        let file = fs::OpenOptions::new().append(true).open(logs.join("app.inprogress")).unwrap();
        file.set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(9)).unwrap();
        let library = Library::open(&logs, &store, &Limits::default(), |text| panic!("{text}"));
        get(&library.unwrap(), "/api/v1/applications/app/environment", "").status
    };
    assert_eq!(write(START.into()), 404);
    assert_eq!(write([START, ENVIRONMENT].concat()), 200);
}

fn no_answer(what: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::TimedOut, format!("no answer to {what}"))
}

/// The server would lack them until the next start otherwise.
#[test]
fn logs_and_files_are_tried_again_when_the_storage_answers() {
    let (fake, base) = Fake::new();
    let (logs, store, plugin) = (base.join("logs"), base.join("store"), base.join("plugin"));
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("file");
    for id in ["a", "b", "c"] {
        let start = START.replace("\"app\"", &format!("\"{id}\""));
        fs::write(&file, [&start, ENVIRONMENT, END].concat()).unwrap();
        logs.join(id).put(&file).unwrap();
    }
    fs::write(&file, "{").unwrap();
    logs.join("damaged").put(&file).unwrap();
    put(&plugin, "d", true);
    put(&plugin, "e", true);

    // Each fails in another way: when it is found, read, or its history file is written.
    let away = ["entry /logs/a", "open /logs/b", "put /store/c/app.shs", "list /plugin/d"];
    fake.fail(move |asked| away.contains(&asked).then(|| no_answer(asked)));
    let mut problems = Vec::new();
    let mut report = |text: &str| problems.push(text.to_owned());
    let library = Library::open(&logs, &store, &Limits::default(), &mut report).unwrap();
    let mut library = library.with_written(&plugin);
    assert!(library.is_empty());
    for _ in 0..3 {
        library.refresh(&mut report).unwrap();
        assert_eq!(library.len(), 1);
    }
    assert_eq!(problems.len(), 2, "{problems:?}");
    assert!(problems[0].starts_with("skipped damaged: "), "{problems:?}");
    let again = "This is tried again until the storage answers";
    assert!(problems[1].contains("no answer to ") && problems[1].ends_with(again), "{problems:?}");

    fake.fail(|asked| (asked == "folders /plugin").then(|| no_answer(asked)));
    library.refresh(|text| panic!("{text}")).unwrap();
    assert_eq!(library.len(), 4);
    fake.fail(|_| None);
    library.refresh(|text| panic!("{text}")).unwrap();
    assert_eq!(library.len(), 5);
    fake.fail(|asked| Some(no_answer(asked)));
    let mut problems = 0;
    library.refresh(|_| problems += 1).unwrap();
    assert_eq!((library.len(), problems), (5, 1));
}

/// Thirty logs, of which the newest three can't be read, as when HDFS lost their blocks.
fn logs_with_unreadable_ones(fake: &Fake, base: &Place) -> (Place, Place) {
    let (logs, store) = (base.join("logs"), base.join("store"));
    let real = fake.dir.path().join("logs");
    fs::create_dir(&real).unwrap();
    for id in 10..40 {
        let start = START.replace("\"app\"", &format!("\"{id}\""));
        fs::write(real.join(id.to_string()), start + END).unwrap();
        let file = fs::OpenOptions::new().append(true).open(real.join(id.to_string())).unwrap();
        file.set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(id)).unwrap();
    }
    (logs, store)
}

const UNREADABLE: [&str; 3] = ["open /logs/37", "open /logs/38", "open /logs/39"];

#[test]
fn logs_that_can_not_be_read_hide_no_others() {
    let (fake, base) = Fake::new();
    let (logs, store) = logs_with_unreadable_ones(&fake, &base);
    fake.fail(|asked| UNREADABLE.contains(&asked).then(|| no_answer(asked)));
    let mut problems = Vec::new();
    let mut report = |text: &str| problems.push(text.to_owned());
    let mut library = Library::open(&logs, &store, &Limits::default(), &mut report).unwrap();
    assert_eq!(library.len(), 27);
    for _ in 0..3 {
        library.refresh(&mut report).unwrap();
    }
    // Each is named once.
    problems.sort();
    assert_eq!(problems.len(), 3, "{problems:?}");
    for (problem, name) in problems.iter().zip(["37", "38", "39"]) {
        assert!(problem.starts_with(&format!("{name} can't be read")), "{problems:?}");
        assert!(problem.contains(&format!("no answer to open /logs/{name}")), "{problems:?}");
    }
    fake.fail(|_| None);
    library.refresh(|text| panic!("{text}")).unwrap();
    assert_eq!((library.len(), library.can_change()), (30, false));
}

/// Each look gives up after one that fails, as the storage seems to be away.
#[test]
fn logs_that_were_not_tried_come_before_those_that_failed() {
    let (fake, base) = Fake::new();
    let (logs, store) = logs_with_unreadable_ones(&fake, &base);
    fake.fail(|asked| {
        (asked == "entry /logs" || UNREADABLE.contains(&asked)).then(|| no_answer(asked))
    });
    let mut problems = 0;
    let mut library = Library::open(&logs, &store, &Limits::default(), |_| problems += 1).unwrap();
    let opened = |fake: &Fake| {
        let mut asked = fake.asked.lock().unwrap();
        asked.drain(..).filter(|asked| asked.starts_with("open /logs/")).count()
    };
    assert_eq!((library.len(), problems, opened(&fake)), (0, 1, 1));
    for _ in 0..8 {
        library.refresh(|_| {}).unwrap();
    }
    assert_eq!(library.len(), 27);
}

/// Each would hold a thread for half a minute.
#[test]
fn not_all_files_are_tried_while_the_storage_is_away() {
    let (fake, plugin) = Fake::new();
    for id in 0..100 {
        fs::create_dir(fake.dir.path().join(id.to_string())).unwrap();
        fs::write(fake.dir.path().join(format!("{id}/app.shs")), "").unwrap();
    }
    fake.fail(|asked| asked.starts_with("list ").then(|| no_answer(asked)));
    let mut library = library_of(&plugin);
    let mut problems = 0;
    library.refresh(|_| problems += 1).unwrap();
    assert_eq!(problems, 1);
    let asked = fake.asked.lock().unwrap().len();
    assert!(asked < 70, "{asked}");
}

/// The plugin makes it only on S3, which has no folders.
#[test]
fn the_folder_of_the_plugin_can_come_later() {
    let dir = tempfile::tempdir().unwrap();
    let ((fake, base), (s3, bucket)) = (Fake::new(), Fake::with_url("s3a://bucket"));
    let create = "is not there. Create it";
    for (plugin, real, expected) in [
        (Place::from(&dir.path().join("plugin")), dir.path().join("plugin"), create),
        (base.join("plugin"), fake.dir.path().join("plugin"), create),
        (
            bucket.join("plugin"),
            s3.dir.path().join("plugin"),
            "is not there yet. The first job with the plugin makes it",
        ),
    ] {
        let mut library = library_of(&plugin);
        let mut problems = Vec::new();
        for _ in 0..2 {
            library.refresh(|text| problems.push(text.to_owned())).unwrap();
        }
        assert_eq!(problems, [format!("{plugin} {expected}")]);
        written(&real, "app", &[START, END], true);
        library.refresh(|text| panic!("{text}")).unwrap();
        assert_eq!(library.len(), 1);
    }
}
