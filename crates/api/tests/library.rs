//! Which logs are converted again when the server starts, and what is left of old ones.
#[path = "../../format/tests/common/mod.rs"]
mod common;

use common::Fake;
use serde_json::Value;
use shs_api::folders::Folders;
use shs_api::get;
use shs_api::keeper::Keeper;
use shs_api::library::{Later, Library, keep_apart, keep_out};
use shs_api::settings::Settings;
use shs_format::container::{BlockKind, LEFT_OVER, PART_NAME, Writer};
use shs_format::place::Place;
use shs_replay::events::parse;
use shs_replay::limits::Limits;
use shs_replay::state::State;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};

const START: &str = r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"app","Timestamp":1,"User":"u"}
"#;
const ENVIRONMENT: &str = r#"{"Event":"SparkListenerEnvironmentUpdate"}
"#;
const END: &str = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":9}
"#;

/// A server whose looks and conversions happen when the test says so.
struct Server {
    keeper: Keeper,
    problems: Arc<Mutex<Vec<String>>>,
}

impl Server {
    fn new(logs: impl Into<Place>, store: impl Into<Place>, plugin: Option<Place>) -> Self {
        Self::with_folders(Folders::one(logs.into()).unwrap(), store, plugin)
    }

    fn with_folders(logs: Folders, store: impl Into<Place>, plugin: Option<Place>) -> Self {
        let problems: Arc<Mutex<Vec<String>>> = Arc::default();
        let told = problems.clone();
        let report = move |text: &str| told.lock().unwrap().push(text.to_owned());
        let (limits, settings) = (Limits::default(), Settings::default());
        let keeper = Keeper::new(logs, store.into(), plugin, &limits, settings, report).unwrap();
        Self { keeper, problems }
    }

    /// Looks for changes, converts what is new, and returns what there is then.
    fn refresh(&self) -> Arc<Library> {
        self.keeper.look().unwrap();
        self.keeper.convert_all();
        self.keeper.library()
    }

    /// Opens an application while another thread converts.
    fn ready(&self, id: &str, attempt: Option<&str>) -> Arc<Library> {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build();
        let ready = async {
            let wanted = self.keeper.ready(id, attempt, Duration::from_secs(20));
            let convert = async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                self.keeper.convert_all();
            };
            tokio::join!(wanted, convert).0
        };
        runtime.unwrap().block_on(ready)
    }

    fn problems(&self) -> Vec<String> {
        std::mem::take(&mut *self.problems.lock().unwrap())
    }

    /// The same, when nothing may go wrong.
    fn refresh_well(&self) -> Arc<Library> {
        let library = self.refresh();
        assert_eq!(self.problems(), Vec::<String>::new());
        library
    }
}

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

    // Also when the server ended before it could remove it.
    fs::create_dir(store.join("app.inprogress")).unwrap();
    fs::copy(store.join("app/app.shs"), store.join("app.inprogress/app.shs")).unwrap();
    assert!(completed(dir.path()));
    assert!(!store.join("app.inprogress").exists());
}

/// A client can use the same ID again.
#[test]
fn the_history_file_of_a_killed_run_stays_when_another_run_ends() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    fs::write(logs.join("app.inprogress"), START).unwrap();
    let server = Server::new(&logs, &store, None);
    server.refresh_well();
    fs::remove_file(logs.join("app.inprogress")).unwrap();
    let second = START.replace("\"Timestamp\":1", "\"Timestamp\":5");
    fs::write(logs.join("app"), [&second, END].concat()).unwrap();
    server.refresh_well();
    fs::remove_file(logs.join("app")).unwrap();
    for server in [&server, &Server::new(&logs, &store, None)] {
        let library = server.refresh_well();
        assert_eq!(library.find("app", None).unwrap().info.start_time, 5);
        assert!(store.join("app.inprogress/app.shs").exists());
    }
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

/// S3 can't rename, so the log is copied and then deleted, and a look can come in between.
#[test]
fn the_history_file_of_a_log_goes_when_the_log_was_copied_first() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    fs::write(logs.join("app.inprogress"), START).unwrap();
    let server = Server::new(&logs, &store, None);
    assert!(!server.refresh_well().find("app", None).unwrap().info.completed);
    fs::write(logs.join("app"), [START, END].concat()).unwrap();
    server.refresh_well();
    fs::remove_file(logs.join("app.inprogress")).unwrap();
    server.refresh_well();
    assert!(!store.join("app.inprogress").exists());
    fs::remove_file(logs.join("app")).unwrap();
    assert!(server.refresh_well().find("app", None).unwrap().info.completed);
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
    let server = Server::new(&logs, &store, Some(Place::from(&plugin)));
    let states = |server: &Server| {
        let library = server.refresh();
        let apps: Value = serde_json::from_slice(
            &get(&library, "/api/v1/applications", "minDate=1960-01-01&minEndDate=1960-01-01").body,
        )
        .unwrap();
        let apps = apps.as_array().unwrap().iter();
        let state = |app: &Value| app["attempts"][0]["completed"].as_bool().unwrap();
        (apps.map(state).collect::<Vec<_>>(), server.problems())
    };
    assert_eq!(states(&server), (vec![], vec![]));
    written(&plugin, "app", &[START, ENVIRONMENT], false);
    assert_eq!(states(&server), (vec![false], vec![]));
    let library = server.keeper.library();
    assert_eq!(get(&library, "/api/v1/applications/app/jobs", "").status, 200);
    assert_eq!(get(&library, "/api/v1/applications/app/logs", "").status, 404);

    // It stays as it was when the new file is bad, and the problem is told once.
    fs::write(plugin.join("app/app.shs"), "text").unwrap();
    let (apps, problems) = states(&server);
    assert_eq!((apps, problems.len()), (vec![false], 1));
    assert_eq!(states(&server), (vec![false], vec![]));

    let dropped = "{\"Event\":\"SparkFastHistoryEnd\",\"Dropped Events\":3}\n";
    written(&plugin, "app", &[START, ENVIRONMENT, END, dropped], true);
    let lacks = "app lacks 3 events that Spark dropped".to_owned();
    assert_eq!(states(&server), (vec![true], vec![lacks]));

    let mut writer = Writer::create(&plugin.join("app")).unwrap();
    let mut state = State::live(Limits::default());
    state.apply(parse(START).unwrap().unwrap(), &mut writer).unwrap();
    state.stopped = "no memory".into();
    state.finish(writer).unwrap();
    let lacks = "app lacks its last events: no memory".to_owned();
    assert_eq!(states(&server), (vec![false], vec![lacks]));
    fs::remove_dir_all(plugin.join("app")).unwrap();
    assert_eq!(states(&server), (vec![], vec![]));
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
        let server = Server::new(&logs, &store, Some(Place::from(&plugin)));
        let library = server.refresh_well();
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
    let server = Server::new(&logs, &dir.path().join("store"), Some(Place::from(&plugin)));
    for _ in 0..2 {
        let library = server.refresh();
        assert!(library.is_empty());
    }
    let problems = server.problems();
    assert_eq!(problems.len(), 1, "{problems:?}");
    fs::rename(&away, &part).unwrap();
    let library = server.refresh_well();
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
    let server = Server::new(&logs, &dir.path().join("store"), Some(Place::from(&plugin)));
    server.refresh();
    let problems = server.problems();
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
    let server = Server::new(&logs, &dir.path().join("store"), Some(Place::from(&plugin)));
    for _ in 0..2 {
        let library = server.refresh();
        assert_eq!(library.len(), 1);
    }
    let problems = server.problems();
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
        let server = Server::new(&logs, &store, Some(Place::from(&plugin)));
        let library = server.refresh_well();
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
        let server = Server::new(&logs, &store, Some(Place::from(&plugin)));
        let library = server.refresh();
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

/// A history file would go into the folder of its rolling log, and could not be made for a log in one
/// file. When a log is deleted, what is in its folder goes with it or stays alone.
#[test]
fn history_files_have_a_place_that_is_no_log() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path();
    fs::create_dir(base.join("logs")).unwrap();
    std::os::unix::fs::symlink("logs", base.join("link")).unwrap();
    let (_, remote) = Fake::new();
    let logs = [("logs", base.join("logs")), ("more", base.join("more"))];
    let mut logs: Vec<_> =
        logs.iter().map(|(name, path)| (path.into(), name.to_string())).collect();
    logs.push((remote.join("logs"), "remote".into()));
    let logs = Folders::new(logs, None).unwrap();
    for (store, fine) in [
        ("logs", false),
        ("more", false),
        ("link/../logs/", false),
        ("link", false),
        ("logs/eventlog_v2_app", false),
        ("link/eventlog_v2_app/store", false),
        // Spark and we look for logs only right in the folder, and leave out other folders.
        ("logs/store", true),
        ("logs/.store", true),
        ("logs/store/eventlog_v2_app", true),
        (".", true),
        ("store", true),
    ] {
        assert_eq!(keep_out(&(&base.join(store)).into(), &logs).is_ok(), fine, "{store}");
        if store != "." && !store.contains("link") {
            let store = remote.join(store.trim_end_matches('/'));
            let fine = fine || store == remote.join("more");
            assert_eq!(keep_out(&store, &logs).is_ok(), fine, "{store}");
        }
    }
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
    assert_eq!(library.folders.as_ref().unwrap().text(), "fake://host/logs");
    assert_eq!(get(&library, "/api/v1/applications/app/jobs", "").status, 200);
    let download = get(&library, "/api/v1/applications/app/logs", "").download.unwrap();
    assert!(download.parts().all(|part| part.is_ok()));
    let stored = store.list().unwrap();
    assert_eq!(stored.iter().map(|entry| &entry.name).collect::<Vec<_>>(), ["app"]);

    // The next time, the log is not read, and a folder of the plugin is not looked at twice.
    fake.asked.lock().unwrap().clear();
    written(dir.path(), "other", &[&START.replace("\"app\"", "\"other\""), END], true);
    plugin.join("other/app.shs").put(&dir.path().join("other/app.shs")).unwrap();
    let server = Server::new(&logs, &store, Some(plugin.clone()));
    let library = server.refresh_well();
    assert_eq!(library.len(), 2);
    let asked = std::mem::take(&mut *fake.asked.lock().unwrap());
    assert!(!asked.iter().any(|asked| asked.starts_with("open ")), "{asked:?}");
    let library = server.refresh_well();
    assert_eq!(library.len(), 2);
    assert_eq!(*fake.asked.lock().unwrap(), ["list /logs", "folders /plugin"]);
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

/// Without event logs. Their folder must live as long as the server.
fn server_of(plugin: &Place) -> (Server, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Server::new(dir.path(), &dir.path().join("store"), Some(plugin.clone())), dir)
}

#[test]
fn a_bad_folder_on_other_storage_is_tried_again_and_stops_no_other() {
    let (fake, plugin) = Fake::new();
    put(&plugin, "bad", false);
    put(&plugin, "good", false);
    let part = fake.dir.path().join("bad/part-0000000000000000.shs");
    let away = tempfile::tempdir().unwrap();
    fs::rename(&part, away.path().join("part")).unwrap();
    let (server, _logs) = server_of(&plugin);
    for _ in 0..3 {
        let library = server.refresh();
        assert_eq!(library.len(), 1);
    }
    let problems = server.problems();
    assert!(problems.len() == 1 && problems[0].starts_with("skipped bad: "), "{problems:?}");
    // The time of the folder can stay the same, and then its files are not listed.
    fs::rename(away.path().join("part"), &part).unwrap();
    let library = server.refresh_well();
    assert_eq!(library.len(), 2);
}

/// A listing can be older than what it leads to, and can miss what changes meanwhile.
#[test]
fn an_application_that_ends_during_a_look_stays() {
    let (fake, plugin) = Fake::new();
    put(&plugin, "app", false);
    let (server, _logs) = server_of(&plugin);
    let library = server.refresh_well();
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
    let library = server.refresh_well();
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
    let library = server.refresh_well();
    assert!(library.has_any(true) && library.len() == 1);
    fs::remove_dir_all(real.join("app")).unwrap();
    let library = server.refresh_well();
    assert!(library.is_empty());
}

/// HDFS keeps the time of a log until it is closed.
#[test]
fn a_log_that_grew_is_converted_again_when_someone_asks() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    let write = |text: String| {
        fs::write(logs.join("app.inprogress"), text).unwrap();
        let file = fs::OpenOptions::new().append(true).open(logs.join("app.inprogress")).unwrap();
        file.set_modified(UNIX_EPOCH + Duration::from_secs(9)).unwrap();
    };
    let environment =
        |library: &Library| get(library, "/api/v1/applications/app/environment", "").status;
    write(START.into());
    let server = Server::new(&logs, &store, None);
    assert_eq!(environment(&server.refresh_well()), 404);
    write([START, ENVIRONMENT].concat());
    // Also when the server starts again.
    for server in [server, Server::new(&logs, &store, None)] {
        let library = server.refresh_well();
        assert!(library.find("app", None).unwrap().stale);
        assert_eq!(environment(&library), 404);
        assert_eq!(library.in_work(), 0);
    }
    let server = Server::new(&logs, &store, None);
    server.refresh_well();
    let library = server.ready("app", None);
    assert_eq!(environment(&library), 200);
    assert!(!library.find("app", None).unwrap().stale);
}

/// Whether the application isn't there because its log can't be converted.
fn has_problem(library: &Library) -> bool {
    library.problems.contains_key(&("app".into(), None))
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

    // Each fails in another way: when its start or all is read, or its history file is written.
    let away =
        ["read /logs/a", "open /logs/a", "open /logs/b", "put /store/c/app.shs", "list /plugin/d"];
    fake.fail(move |asked| away.contains(&asked).then(|| no_answer(asked)));
    let server = Server::new(&logs, &store, Some(plugin.clone()));
    for _ in 0..4 {
        let library = server.refresh();
        // The start of three logs could be read, but nothing more.
        let ready = |id| library.attempt(id, None).is_some();
        assert_eq!(["a", "b", "c", "d", "e"].map(ready), [false, false, false, false, true]);
        assert!(library.find("b", None).is_some() && library.find("a", None).is_none());
    }
    let mut problems = server.problems();
    problems.sort();
    let expected = [
        "a can't be read, ",
        "b can't be read, ",
        "c can't be read, ",
        "open ",
        "skipped damaged: ",
    ];
    assert_eq!(problems.len(), expected.len(), "{problems:?}");
    for (problem, start) in problems.iter().zip(expected) {
        assert!(problem.starts_with(start), "{problems:?}");
    }
    let again = "This is tried again until the storage answers";
    assert!(problems[3].contains("no answer to ") && problems[3].ends_with(again), "{problems:?}");

    fake.fail(|asked| (asked == "folders /plugin").then(|| no_answer(asked)));
    server.refresh();
    assert_eq!(server.keeper.library().len(), 4);
    fake.fail(|_| None);
    server.problems();
    let library = server.refresh_well();
    assert_eq!(library.len(), 5);
    fake.fail(|asked| Some(no_answer(asked)));
    let library = server.refresh();
    assert_eq!((library.len(), server.problems().len()), (5, 1));
    assert!(library.away.is_some());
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
    let server = Server::new(&logs, &store, None);
    for _ in 0..4 {
        let library = server.refresh();
        assert_eq!(
            (10..40).filter(|id| library.attempt(&id.to_string(), None).is_some()).count(),
            27
        );
    }
    let mut problems = server.problems();
    // Each is named once.
    problems.sort();
    assert_eq!(problems.len(), 3, "{problems:?}");
    for (problem, name) in problems.iter().zip(["37", "38", "39"]) {
        assert!(problem.starts_with(&format!("{name} can't be read")), "{problems:?}");
        assert!(problem.contains(&format!("no answer to open /logs/{name}")), "{problems:?}");
    }
    fake.fail(|_| None);
    let library = server.refresh_well();
    assert!((10..40).all(|id| library.attempt(&id.to_string(), None).is_some()));
}

/// Each look gives up after one that fails, as the storage seems to be away.
#[test]
fn logs_that_were_not_tried_come_before_those_that_failed() {
    let (fake, base) = Fake::new();
    let (logs, store) = logs_with_unreadable_ones(&fake, &base);
    fake.fail(|asked| {
        (asked == "entry /logs" || UNREADABLE.contains(&asked)).then(|| no_answer(asked))
    });
    let server = Server::new(&logs, &store, None);
    let opened = |fake: &Fake| {
        let mut asked = fake.asked.lock().unwrap();
        asked.drain(..).filter(|asked| asked.starts_with("open /logs/")).count()
    };
    let ready = |library: &Library| {
        (10..40).filter(|id| library.attempt(&id.to_string(), None).is_some()).count()
    };
    assert_eq!((ready(&server.refresh()), server.problems().len(), opened(&fake)), (0, 1, 1));
    // Nothing is converted until the storage answers.
    assert_eq!((ready(&server.refresh()), server.problems().len(), opened(&fake)), (0, 0, 0));
    fake.fail(|asked| UNREADABLE.contains(&asked).then(|| no_answer(asked)));
    assert_eq!(ready(&server.refresh()), 27);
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
    let (server, _logs) = server_of(&plugin);
    server.refresh();
    assert_eq!(server.problems().len(), 1);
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
        let (server, _logs) = server_of(&plugin);
        for _ in 0..2 {
            server.refresh();
        }
        let problems = server.problems();
        assert_eq!(problems, [format!("{plugin} {expected}")]);
        written(&real, "app", &[START, END], true);
        let library = server.refresh_well();
        assert_eq!(library.len(), 1);
    }
}

/// What the server lists before it converts anything.
#[test]
fn new_logs_are_listed_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    fs::write(logs.join("app"), [START, ENVIRONMENT, END].concat()).unwrap();
    fs::write(
        logs.join("b.inprogress"),
        [&START.replace("\"app\"", "\"b\""), ENVIRONMENT].concat(),
    )
    .unwrap();
    fs::write(logs.join("c.inprogress"), "").unwrap();
    let server = Server::new(&logs, &store, None);
    assert!(server.keeper.library().scanned.is_none());
    server.keeper.look().unwrap();
    let library = server.keeper.library();
    assert!(library.scanned.is_some());
    assert_eq!((library.len(), library.in_work()), (2, 3));
    let app = library.find("app", None).unwrap();
    assert!(app.app.is_none() && app.info.completed && app.info.end_time > 1);
    let answer = get(&library, "/api/v1/applications/app/jobs", "");
    assert_eq!(answer.status, 503);
    assert_eq!(get(&library, "/api/v1/applications/app/logs", "").status, 200);

    server.keeper.convert_all();
    let library = server.keeper.library();
    assert_eq!((library.len(), library.in_work()), (2, 0));
    assert_eq!(library.find("app", None).unwrap().info.end_time, 9);
    assert!(!library.find("b", None).unwrap().info.completed);
    assert_eq!(server.problems(), Vec::<String>::new());

    // A running application is not converted each time that its log grows.
    let grow = |name: &str| {
        let mut log = fs::OpenOptions::new().append(true).open(logs.join(name)).unwrap();
        std::io::Write::write_all(&mut log, ENVIRONMENT.as_bytes()).unwrap();
    };
    grow("b.inprogress");
    fs::write(logs.join("c.inprogress"), START.replace("\"app\"", "\"c\"")).unwrap();
    server.keeper.look().unwrap();
    let library = server.keeper.library();
    assert_eq!((library.len(), library.in_work()), (3, 1));
    assert!(library.find("b", None).unwrap().stale);
    assert_eq!(server.refresh_well().len(), 3);
}

/// Then the history file is all there is. Spark's server forgets the application.
#[test]
fn an_application_stays_when_its_log_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    fs::write(logs.join("app"), [START, ENVIRONMENT, END].concat()).unwrap();
    fs::write(logs.join("new"), START.replace("\"app\"", "\"new\"")).unwrap();
    let server = Server::new(&logs, &store, None);
    server.refresh_well();
    fs::write(logs.join("gone"), START.replace("\"app\"", "\"gone\"")).unwrap();
    server.keeper.look().unwrap();
    assert_eq!(server.keeper.library().len(), 3);
    for name in ["app", "new", "gone"] {
        fs::remove_file(logs.join(name)).unwrap();
    }
    fs::create_dir(store.join("not ours")).unwrap();
    for server in [server, Server::new(&logs, &store, None)] {
        let library = server.refresh_well();
        assert_eq!(library.len(), 2);
        assert_eq!(get(&library, "/api/v1/applications/app/environment", "").status, 200);
        assert_eq!(get(&library, "/api/v1/applications/app/logs", "").status, 404);
    }
}

/// By another server, or after someone deleted it.
#[test]
fn a_history_file_that_was_replaced_is_opened_again() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    let write = |name: &str| {
        let start = START.replace("\"App Name\":\"a\"", &format!("\"App Name\":\"{name}\""));
        fs::write(logs.join("app"), [&start, ENVIRONMENT, END].concat()).unwrap();
    };
    write("a");
    let server = Server::new(&logs, &store, None);
    let used = server.refresh_well();
    assert!(!server.keeper.renew(&used, "app", None));
    write("other name");
    Server::new(&logs, &store, None).refresh_well();
    assert!(server.keeper.renew(&used, "app", None));
    let library = server.keeper.library();
    assert_eq!(library.newest("app").unwrap().1, "other name");
    // Whoever still has the old one only needs to ask again.
    assert!(server.keeper.renew(&used, "app", None));
    assert_eq!(server.refresh_well().in_work(), 0);
}

#[test]
fn threads_convert_all_logs_and_show_them() {
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    fs::create_dir_all(&logs).unwrap();
    for id in 10..40 {
        let start = START.replace("\"app\"", &format!("\"{id}\""));
        fs::write(logs.join(id.to_string()), start + ENVIRONMENT + END).unwrap();
    }
    let server = Server::new(&logs, &dir.path().join("store"), None);
    let keeper = Arc::new(server.keeper);
    for asked in [false, false, true] {
        let keeper = keeper.clone();
        std::thread::spawn(move || keeper.convert_forever(asked));
    }
    keeper.look().unwrap();
    let start = Instant::now();
    let done =
        |library: &Library| (10..40).all(|id| library.attempt(&id.to_string(), None).is_some());
    while !done(&keeper.library()) {
        assert!(start.elapsed() < Duration::from_secs(20));
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Opens an application that the threads of the server convert, and waits this long for it.
fn wait_for(keeper: &Keeper, id: &str, patience: Duration) -> (Arc<Library>, Duration) {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    let start = Instant::now();
    (runtime.block_on(keeper.ready(id, None, patience)), start.elapsed())
}

/// A log can be gone, or its storage can lack it, while someone waits for it.
#[test]
fn a_log_that_someone_waits_for_is_tried_once_for_each_look() {
    for kind in [ErrorKind::NotFound, ErrorKind::TimedOut] {
        let (fake, base) = Fake::new();
        let logs = base.join("logs");
        fs::create_dir_all(fake.dir.path().join("logs")).unwrap();
        fs::write(fake.dir.path().join("logs/app"), [START, END].concat()).unwrap();
        fake.fail(move |asked| (asked == "open /logs/app").then(|| kind.into()));
        let Server { keeper, .. } = Server::new(&logs, base.join("store"), None);
        let keeper = Arc::new(keeper);
        let converts = keeper.clone();
        std::thread::spawn(move || converts.convert_forever(false));
        keeper.look().unwrap();
        for looks in 1..3 {
            let (library, _) = wait_for(&keeper, "app", Duration::from_millis(300));
            assert!(library.attempt("app", None).is_none());
            let asked = fake.asked.lock().unwrap();
            let opened = asked.iter().filter(|asked| *asked == "open /logs/app").count();
            drop(asked);
            assert_eq!(opened, looks, "{kind}");
            keeper.look().unwrap();
        }
        fake.fail(|_| None);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(100));
                keeper.look().unwrap();
            });
            let (library, _) = wait_for(&keeper, "app", Duration::from_secs(20));
            assert!(library.attempt("app", None).is_some());
        });
    }
}

/// Then the older state is all there is.
#[test]
fn nobody_waits_for_a_log_that_grew_and_can_not_be_converted() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    let mut log = START.to_owned();
    fs::write(logs.join("app.inprogress"), &log).unwrap();
    let Server { keeper, problems } = Server::new(&logs, &store, None);
    let keeper = Arc::new(keeper);
    keeper.look().unwrap();
    keeper.convert_all();
    let converts = keeper.clone();
    std::thread::spawn(move || converts.convert_forever(true));
    for _ in 0..3 {
        log += "broken\n{}\n";
        fs::write(logs.join("app.inprogress"), &log).unwrap();
        keeper.look().unwrap();
        for _ in 0..2 {
            let (library, took) = wait_for(&keeper, "app", Duration::from_secs(20));
            assert!(library.attempt("app", None).is_some());
            assert!(took < Duration::from_secs(3), "{took:?}");
        }
    }
    // The first bad line stays the same.
    let problems = problems.lock().unwrap();
    assert_eq!(problems.len(), 1, "{problems:?}");
}

/// While many logs are converted, not each is shown at once.
#[test]
fn a_log_that_is_converted_but_not_shown_yet_is_not_converted_again() {
    let (fake, base) = Fake::new();
    let logs = base.join("logs");
    fs::create_dir_all(fake.dir.path().join("logs")).unwrap();
    for (id, time) in [("a", 9), ("b", 8)] {
        let path = fake.dir.path().join("logs").join(id);
        fs::write(&path, [&START.replace("\"app\"", &format!("\"{id}\"")), END].concat()).unwrap();
        let file = fs::OpenOptions::new().append(true).open(path).unwrap();
        file.set_modified(UNIX_EPOCH + Duration::from_secs(time)).unwrap();
    }
    let Server { keeper, .. } = Server::new(&logs, base.join("store"), None);
    let keeper = Arc::new(keeper);
    keeper.look().unwrap();
    // The storage takes long for the second one.
    let (started, starts) = std::sync::mpsc::channel();
    let (end, ends) = std::sync::mpsc::channel::<()>();
    fake.before(move |_, asked| {
        let is_second = asked == "open /logs/b";
        if is_second {
            started.send(()).unwrap();
            let _ = ends.recv();
        }
        is_second
    });
    let converts = keeper.clone();
    std::thread::spawn(move || converts.convert_forever(false));
    starts.recv().unwrap();
    let (library, _) = wait_for(&keeper, "a", Duration::from_secs(3));
    assert!(library.attempt("a", None).is_some());
    drop(end);
}

/// Spark can just be making the folder, so the first look doesn't say anything.
#[test]
fn a_new_folder_that_is_no_log_is_told_once() {
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    fs::create_dir_all(logs.join("eventlog_v2_old")).unwrap();
    let server = Server::new(&logs, &dir.path().join("store"), None);
    let told = |server: &Server| {
        server.refresh();
        server.problems().len()
    };
    assert_eq!([told(&server), told(&server)], [1, 0]);
    fs::create_dir_all(logs.join("eventlog_v2_new")).unwrap();
    assert_eq!([(); 4].map(|()| told(&server)), [0, 1, 0, 0]);
}

/// The time of the log stays the same when someone allows us to read it, or makes room.
#[test]
fn a_log_that_may_be_read_later_is_tried_again() {
    let (fake, base) = Fake::new();
    let logs = base.join("logs");
    fs::create_dir_all(fake.dir.path().join("logs")).unwrap();
    fs::write(fake.dir.path().join("logs/app"), [START, ENVIRONMENT, END].concat()).unwrap();
    fake.fail(|asked| (asked == "open /logs/app").then(|| ErrorKind::PermissionDenied.into()));
    let server = Server::new(&logs, base.join("store"), None);
    for _ in 0..3 {
        let library = server.refresh();
        // Whoever asks is told why.
        assert!(library.find("app", None).is_none() && has_problem(&library));
    }
    let problems = server.problems();
    assert!(problems.len() == 1 && problems[0].starts_with("skipped app: "), "{problems:?}");
    fake.fail(|_| None);
    let library = server.refresh_well();
    assert!(library.attempt("app", None).is_some() && library.problems.is_empty());
}

#[test]
fn a_log_that_can_not_be_converted_leaves_no_folder() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    fs::write(logs.join("app"), [START, "broken\n", END].concat()).unwrap();
    let server = Server::new(&logs, &store, None);
    server.refresh();
    assert!(server.problems().len() == 1 && !store.join("app").exists());
}

/// A server that was killed, or an older one that writes the same file, can leave such a file.
#[test]
fn a_new_history_file_that_can_not_be_opened_is_made_again() {
    let (fake, base) = Fake::new();
    let logs = base.join("logs");
    fs::create_dir_all(fake.dir.path().join("logs")).unwrap();
    fs::write(fake.dir.path().join("logs/app"), [START, ENVIRONMENT, END].concat()).unwrap();
    let damage = |times: usize| {
        let mut left = times;
        fake.before(move |dir, asked| {
            let file = dir.join("store/app/app.shs");
            if asked == "list /store/app" && file.exists() {
                fs::write(file, "half").unwrap();
                left -= 1;
            }
            left == 0
        });
    };
    damage(1);
    let server = Server::new(&logs, base.join("store"), None);
    assert!(server.refresh_well().attempt("app", None).is_none());
    assert!(server.refresh_well().attempt("app", None).is_some());

    // But not without end.
    fs::remove_dir_all(fake.dir.path().join("store")).unwrap();
    damage(100);
    let server = Server::new(&logs, base.join("store"), None);
    fake.asked.lock().unwrap().clear();
    (0..6).for_each(|_| drop(server.refresh()));
    let asked = fake.asked.lock().unwrap();
    assert_eq!(asked.iter().filter(|asked| *asked == "open /logs/app").count(), 3);
    assert_eq!(server.problems().len(), 1);
}

#[test]
fn what_a_killed_server_left_goes_at_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    fs::write(logs.join("app"), [START, END].concat()).unwrap();
    Server::new(&logs, &store, None).refresh_well();
    let left = "app.shs.0123456789abcdef.tmp";
    fs::create_dir(store.join("gone")).unwrap();
    for name in ["app", "gone"] {
        let left = store.join(name).join(left);
        fs::write(&left, "half").unwrap();
        let file = fs::OpenOptions::new().append(true).open(left).unwrap();
        file.set_modified(std::time::SystemTime::now() - 2 * LEFT_OVER).unwrap();
    }
    Server::new(&logs, &store, None).refresh_well();
    assert!(store.join("app/app.shs").exists() && !store.join("app").join(left).exists());
    assert!(!store.join("gone").exists());
}

/// Else all logs are converted again when the storage of the history files is away for a moment.
#[test]
fn history_files_that_could_not_be_opened_are_tried_again() {
    let (fake, base) = Fake::new();
    let (logs, store) = (base.join("logs"), base.join("store"));
    fs::create_dir_all(fake.dir.path().join("logs")).unwrap();
    for id in 0..40 {
        let start = START.replace("\"app\"", &format!("\"{id}\""));
        fs::write(fake.dir.path().join(format!("logs/{id}")), start + END).unwrap();
    }
    Server::new(&logs, &store, None).refresh_well();
    // One has no log any more.
    fs::remove_file(fake.dir.path().join("logs/0")).unwrap();
    let is_file = |asked: &str| asked.starts_with("list /store/");
    let is_away = move |asked: &str| is_file(asked) || asked == "entry /store";
    // Also when it is back at the end of the look, or for a request in between.
    type Away = Box<dyn Fn(&str) -> bool + Send>;
    let ways: [Away; 2] = [Box::new(is_away), Box::new(is_file)];
    for away in ways {
        // The folder itself could just be listed.
        let first = std::sync::atomic::AtomicBool::new(true);
        let server = Server::new(&logs, &store, None);
        fake.asked.lock().unwrap().clear();
        fake.fail(move |asked| {
            let skip =
                asked == "entry /store" && first.swap(false, std::sync::atomic::Ordering::Relaxed);
            (away(asked) && !skip).then(|| no_answer(asked))
        });
        server.refresh();
        server.refresh();
        fake.fail(|_| None);
        let library = server.refresh();
        assert!((0..40).all(|id| library.attempt(&id.to_string(), None).is_some()));
        assert_eq!(library.in_work(), 0);
        let asked = fake.asked.lock().unwrap();
        assert!(!asked.iter().any(|asked| asked.starts_with("open /logs/")), "{asked:?}");
    }
    // When only one file is lost, its log is converted again.
    let server = Server::new(&logs, &store, None);
    fake.fail(|asked| (asked == "list /store/7").then(|| no_answer(asked)));
    (0..3).for_each(|_| drop(server.refresh()));
    let opened =
        |fake: &Fake| fake.asked.lock().unwrap().iter().any(|asked| asked == "open /logs/7");
    assert!(opened(&fake));
}

/// As when S3 has too many requests: the folders still answer.
#[test]
fn logs_are_not_converted_again_while_their_history_files_give_no_answer() {
    const LOGS: u64 = 300;
    let (fake, base) = Fake::new();
    let (logs, store) = (base.join("logs"), base.join("store"));
    let real = fake.dir.path().join("logs");
    fs::create_dir_all(&real).unwrap();
    for id in 0..LOGS {
        let start = START.replace("\"app\"", &format!("\"{id}\""));
        fs::write(real.join(id.to_string()), start + END).unwrap();
        let file = fs::OpenOptions::new().append(true).open(real.join(id.to_string())).unwrap();
        file.set_modified(UNIX_EPOCH + Duration::from_secs(id)).unwrap();
    }
    Server::new(&logs, &store, None).refresh_well();
    let ready = |library: &Library| {
        (0..LOGS).filter(|id| library.attempt(&id.to_string(), None).is_some()).count()
    };
    let converted = || {
        let mut asked = fake.asked.lock().unwrap();
        asked.drain(..).filter(|asked| asked.starts_with("open /logs/")).count()
    };
    converted();
    // All of them, or the newest 40.
    for (first, others) in [(0, 0), (260, 260)] {
        fake.fail(move |asked| {
            let id = asked.strip_prefix("list /store/")?.parse::<u64>().ok()?;
            (id >= first).then(|| no_answer(asked))
        });
        let server = Server::new(&logs, &store, None);
        for look in 1..40 {
            let library = server.refresh();
            assert_eq!(library.len(), LOGS as usize, "look {look}");
            let newest = library.find("299", None).unwrap();
            assert!(newest.app.is_none() && newest.later == Some(Later::File));
        }
        // How many each look opens depends on the threads.
        assert_eq!(ready(&server.keeper.library()), others);
        assert_eq!(converted(), 0);
        let problems = server.problems();
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("history files can't be opened"), "{problems:?}");
        fake.fail(|_| None);
        assert_eq!((ready(&server.refresh_well()), converted()), (LOGS as usize, 0));
    }

    // A few can be lost. Then new ones are made once, and those may give no answer either.
    fake.fail(|asked| asked.starts_with("list /store/29").then(|| no_answer(asked)));
    let server = Server::new(&logs, &store, None);
    (0..12).for_each(|_| drop(server.refresh()));
    assert_eq!((ready(&server.keeper.library()), converted()), (289, 11));
    let (_, took) = wait_for(&server.keeper, "299", Duration::from_secs(20));
    assert!(took < Duration::from_secs(5), "{took:?}");
    fake.fail(|_| None);
    server.problems();
    assert_eq!((ready(&server.refresh_well()), converted()), (LOGS as usize, 0));
}

/// Another conversion would be work for nothing.
#[test]
fn a_new_history_file_without_an_answer_is_only_opened_again() {
    let (fake, base) = Fake::new();
    let logs = base.join("logs");
    let log = fake.dir.path().join("logs/app.inprogress");
    fs::create_dir_all(fake.dir.path().join("logs")).unwrap();
    fs::write(&log, [START, ENVIRONMENT].concat()).unwrap();
    let is_made = |dir: &Path| dir.join("store/app.inprogress/app.shs").exists();
    let dir = fake.dir.path().to_owned();
    fake.fail(move |asked| {
        (asked == "list /store/app.inprogress" && is_made(&dir)).then(|| no_answer(asked))
    });
    let server = Server::new(&logs, base.join("store"), None);
    let converted = || {
        let asked = fake.asked.lock().unwrap();
        asked.iter().filter(|asked| *asked == "open /logs/app.inprogress").count()
    };
    for look in 0..8 {
        // It grows all the time.
        let text = fs::read_to_string(&log).unwrap() + ENVIRONMENT;
        fs::write(&log, text).unwrap();
        let library = server.refresh();
        assert!(library.find("app", None).is_some_and(|app| app.app.is_none()), "look {look}");
    }
    assert_eq!(converted(), 1);
    // The log can go before its file gives an answer.
    fs::remove_file(&log).unwrap();
    server.refresh();
    fake.fail(|_| None);
    server.problems();
    assert!(server.refresh_well().attempt("app", None).is_some());
    assert_eq!(converted(), 1);
}

/// While others are converted, or when it could not be converted yet.
#[test]
fn a_log_that_is_not_converted_yet_is_listed_as_it_changes() {
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    let rolling = logs.join("eventlog_v2_b");
    fs::create_dir_all(&rolling).unwrap();
    fs::write(logs.join("app.inprogress"), "").unwrap();
    fs::write(rolling.join("events_1_b"), START.replace("\"app\"", "\"b\"")).unwrap();
    fs::write(rolling.join("appstatus_b.inprogress"), "").unwrap();
    let server = Server::new(&logs, &dir.path().join("store"), None);
    let look = || {
        server.keeper.look().unwrap();
        server.keeper.library()
    };
    let library = look();
    assert!(library.find("app", None).is_none());
    let info = &library.find("b", None).unwrap().info;
    assert_eq!((info.completed, info.end_time), (false, -1));

    fs::write(logs.join("app.inprogress"), START).unwrap();
    fs::rename(rolling.join("appstatus_b.inprogress"), rolling.join("appstatus_b")).unwrap();
    let library = look();
    let info = &library.find("app", None).unwrap().info;
    assert_eq!((info.completed, info.start_time, info.end_time), (false, 1, -1));
    let b = library.find("b", None).unwrap();
    let modified = b.log.as_ref().unwrap().modified;
    assert!(b.app.is_none() && b.info.completed);
    assert_eq!((b.info.end_time, b.info.last_updated), (modified, modified));
    assert_eq!(b.info.duration, modified - 1);
}

/// Someone has to make room first.
#[test]
fn a_job_whose_history_file_has_no_room_does_not_come_and_go() {
    let (fake, base) = Fake::new();
    let (logs, store) = (base.join("logs"), base.join("store"));
    fs::create_dir_all(fake.dir.path().join("logs")).unwrap();
    let log = fake.dir.path().join("logs/app.inprogress");
    fs::write(&log, START).unwrap();
    fake.fail(|asked| asked.starts_with("put ").then(|| ErrorKind::StorageFull.into()));
    let server = Server::new(&logs, &store, None);
    server.refresh();
    let look = || {
        server.keeper.look().unwrap();
        server.keeper.library()
    };
    let is_told = |library: Arc<Library>| library.is_empty() && has_problem(&library);
    for _ in 0..2 {
        assert!(is_told(look()));
        assert!(is_told(server.refresh()));
    }
    // Also when the log grows.
    fs::write(&log, [START, ENVIRONMENT].concat()).unwrap();
    assert!(is_told(look()));
    fake.fail(|_| None);
    let library = server.refresh();
    assert!(library.attempt("app", None).is_some() && library.problems.is_empty());
}

/// Thousands of small logs would keep the server busy while a disk is full.
#[test]
fn logs_that_fail_again_and_again_rest() {
    let (fake, base) = Fake::new();
    let (logs, store) = (base.join("logs"), base.join("store"));
    fs::create_dir_all(fake.dir.path().join("logs")).unwrap();
    fs::write(fake.dir.path().join("logs/app"), START).unwrap();
    fake.fail(|asked| asked.starts_with("put ").then(|| ErrorKind::StorageFull.into()));
    let server = Server::new(&logs, &store, None);
    for _ in 0..10 {
        server.refresh();
    }
    let puts =
        || fake.asked.lock().unwrap().iter().filter(|asked| asked.starts_with("put ")).count();
    assert_eq!(puts(), 4);
    // When another log can be converted, there is room again.
    fake.fail(|_| None);
    assert!(server.refresh().attempt("app", None).is_none());
    fs::write(fake.dir.path().join("logs/b"), START.replace("\"app\"", "\"b\"")).unwrap();
    assert!(server.refresh().attempt("b", None).is_some());
    assert!(server.refresh().attempt("app", None).is_some());
}

/// The answer for an application says why it isn't there yet.
#[test]
fn a_folder_that_may_not_be_listed_is_the_reason_at_the_start() {
    let (fake, base) = Fake::new();
    fs::create_dir_all(fake.dir.path().join("logs")).unwrap();
    fake.fail(|asked| asked.starts_with("list /logs").then(|| ErrorKind::PermissionDenied.into()));
    let server = Server::new(base.join("logs"), base.join("store"), None);
    let _ = server.keeper.look();
    let away = server.keeper.library().away.clone().unwrap();
    assert!(away.contains("logs"), "{away}");
    fake.fail(|_| None);
    assert_eq!(server.refresh().away, None);
}

/// A large log would keep a thread busy all the time.
#[test]
fn a_long_conversion_that_failed_is_not_repeated_at_once() {
    let (fake, base) = Fake::new();
    let logs = base.join("logs");
    fs::create_dir_all(fake.dir.path().join("logs")).unwrap();
    let log = fake.dir.path().join("logs/app.inprogress");
    let mut text = [START, ENVIRONMENT].concat();
    fs::write(&log, &text).unwrap();
    fake.delay(|asked| {
        if asked.starts_with("open /logs/") {
            std::thread::sleep(Duration::from_millis(1100));
        }
    });
    fake.fail(|asked| asked.starts_with("put ").then(|| no_answer(asked)));
    let server = Server::new(&logs, base.join("store"), None);
    let converted = || {
        let asked = fake.asked.lock().unwrap();
        asked.iter().filter(|asked| asked.starts_with("open /logs/")).count()
    };
    for look in 0..10 {
        let library = server.refresh();
        let app = library.find("app", None).unwrap();
        assert!(app.app.is_none() && app.later == Some(Later::Log), "look {look}");
        // Also when it grows.
        text += ENVIRONMENT;
        fs::write(&log, &text).unwrap();
    }
    assert_eq!(converted(), 1);
    fake.fail(|_| None);
    let start = Instant::now();
    while server.refresh().attempt("app", None).is_none() {
        assert!(start.elapsed() < Duration::from_secs(20));
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(converted(), 2);
}

/// Only a new file that gives no answer either shows that another one would not help.
#[test]
fn a_lost_history_file_is_made_again_after_a_failed_conversion() {
    let (fake, base) = Fake::new();
    let (logs, store) = (base.join("logs"), base.join("store"));
    fs::create_dir_all(fake.dir.path().join("logs")).unwrap();
    fs::write(fake.dir.path().join("logs/app"), [START, ENVIRONMENT, END].concat()).unwrap();
    Server::new(&logs, &store, None).refresh_well();
    let lost = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let is_lost = lost.clone();
    let fail = move |puts: bool| {
        let lost = is_lost.clone();
        move |asked: &str| {
            use std::sync::atomic::Ordering::Relaxed;
            if asked == "put /store/app/app.shs" && !puts {
                lost.store(false, Relaxed);
            }
            let fails = match puts {
                true => asked.starts_with("put ") || asked == "list /store/app",
                false => asked == "list /store/app" && lost.load(Relaxed),
            };
            fails.then(|| no_answer(asked))
        }
    };
    fake.fail(fail(true));
    let server = Server::new(&logs, &store, None);
    fake.asked.lock().unwrap().clear();
    (0..5).for_each(|_| drop(server.refresh()));
    assert!(fake.asked.lock().unwrap().iter().any(|asked| asked.starts_with("put ")));
    fake.fail(fail(false));
    (0..5).for_each(|_| drop(server.refresh()));
    assert!(server.keeper.library().attempt("app", None).is_some());
}

/// Another conversion would not help, and once we have the rights the file is there.
#[test]
fn a_history_file_that_we_may_not_read_is_only_opened_again() {
    let (fake, base) = Fake::new();
    let (logs, store) = (base.join("logs"), base.join("store"));
    fs::create_dir_all(fake.dir.path().join("logs")).unwrap();
    fs::write(fake.dir.path().join("logs/app"), [START, ENVIRONMENT, END].concat()).unwrap();
    let converted = || {
        let mut asked = fake.asked.lock().unwrap();
        asked.drain(..).filter(|asked| asked == "open /logs/app").count()
    };
    let made = fake.dir.path().join("store/app/app.shs");
    // It is new the first time, and there when the server starts the second time.
    for conversions in [1, 0] {
        let made = made.clone();
        fake.fail(move |asked| {
            (asked == "list /store/app" && made.exists())
                .then(|| ErrorKind::PermissionDenied.into())
        });
        let server = Server::new(&logs, &store, None);
        for _ in 0..6 {
            let library = server.refresh();
            assert!(library.find("app", None).is_some_and(|app| app.app.is_none()));
        }
        assert_eq!((converted(), server.problems().len()), (conversions, 1));
        fake.fail(|_| None);
        assert!(server.refresh_well().attempt("app", None).is_some());
        assert_eq!(converted(), 0);
    }
}

/// S3 can hold up some requests or all, each for half a minute.
#[test]
fn applications_are_listed_while_the_storage_holds_up_their_history_files() {
    let (fake, base) = Fake::new();
    let (logs, store) = (base.join("logs"), base.join("store"));
    let real = fake.dir.path().join("logs");
    fs::create_dir_all(&real).unwrap();
    for id in 0..100 {
        let start = START.replace("\"app\"", &format!("\"{id}\""));
        fs::write(real.join(id.to_string()), start + ENVIRONMENT + END).unwrap();
    }
    Server::new(&logs, &store, None).refresh_well();
    // One was deleted, and another one is new.
    fs::remove_file(real.join("0")).unwrap();
    fs::write(real.join("new"), START.replace("\"app\"", "\"new\"").to_owned() + END).unwrap();
    let count = |library: &Library| {
        let opened = (0..100).filter(|id| library.attempt(&id.to_string(), None).is_some());
        (library.len(), opened.count())
    };
    // Every fifth, or all.
    for (every, opened) in [(5, 80), (1, 0)] {
        let (end, ends) = std::sync::mpsc::channel::<()>();
        let ends = Mutex::new(ends);
        fake.delay(move |asked| {
            let id = asked.strip_prefix("list /store/").and_then(|id| id.parse::<u32>().ok());
            if id.is_some_and(|id| id % every == 0) {
                let _ = ends.lock().unwrap().recv();
            }
        });
        fake.asked.lock().unwrap().clear();
        let keeper = Arc::new(Server::new(&logs, &store, None).keeper);
        for asked in [true, false] {
            let keeper = keeper.clone();
            std::thread::spawn(move || keeper.convert_forever(asked));
        }
        let status = |library: &Library, path: &str| {
            get(library, &format!("/api/v1/applications/{path}"), "").status
        };
        std::thread::scope(|scope| {
            let look = scope.spawn(|| keeper.look().unwrap());
            let start = Instant::now();
            // All but the one without a log, and the new one is converted.
            let ready = |library: &Library| {
                count(library) == (100, opened) && library.attempt("new", None).is_some()
            };
            while !ready(&keeper.library()) {
                assert!(
                    start.elapsed() < Duration::from_secs(20),
                    "{:?}",
                    count(&keeper.library())
                );
                std::thread::sleep(Duration::from_millis(5));
            }
            let library = keeper.library();
            assert!(library.scanned.is_none());
            let paths = ["5", "5/jobs", "0", "0/jobs", "0/logs", "0/1"];
            assert_eq!(paths.map(|path| status(&library, path)), [200, 503, 503, 503, 503, 503]);
            // Its history file is most likely fine.
            let (_, took) = wait_for(&keeper, "5", Duration::from_secs(20));
            assert!(took < Duration::from_secs(5));
            drop(end);
            look.join().unwrap();
        });
        let library = keeper.library();
        assert_eq!(count(&library), (101, 100));
        assert_eq!(
            ["5/jobs", "0/jobs", "none"].map(|path| status(&library, path)),
            [200, 200, 404]
        );
        // Only the new one was converted.
        let asked = fake.asked.lock().unwrap();
        let converted: Vec<_> =
            asked.iter().filter(|asked| asked.starts_with("open /logs/")).collect();
        assert_eq!(converted.len(), usize::from(every == 5), "{converted:?}");
    }
}

#[test]
fn an_application_can_be_opened_after_its_log_was_renamed() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    fs::write(logs.join("app.inprogress"), [START, ENVIRONMENT].concat()).unwrap();
    let server = Server::new(&logs, &store, None);
    server.refresh_well();
    fs::write(logs.join("app.inprogress"), [START, ENVIRONMENT, END].concat()).unwrap();
    fs::rename(logs.join("app.inprogress"), logs.join("app")).unwrap();
    // Also when the server starts just then.
    let environment =
        |library: &Library| get(library, "/api/v1/applications/app/environment", "").status;
    for server in [&server, &Server::new(&logs, &store, None)] {
        server.keeper.look().unwrap();
        let library = server.keeper.library();
        assert_eq!(environment(&library), 200);
        let attempt = library.find("app", None).unwrap();
        assert!(attempt.stale && attempt.info.completed);
    }
    // Someone deletes the old history file.
    let used = server.keeper.library();
    fs::remove_dir_all(store.join("app.inprogress")).unwrap();
    assert!(server.keeper.renew(&used, "app", None));
    let library = server.keeper.library();
    assert!(library.find("app", None).unwrap().app.is_none());
    let library = server.ready("app", None);
    assert_eq!(environment(&library), 200);
    let attempt = library.find("app", None).unwrap();
    assert!(!attempt.stale && attempt.info.end_time == 9);
}

/// Our plugin's file is all there is then.
#[test]
fn a_file_of_the_plugin_is_shown_until_the_log_is_converted() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, plugin) = (dir.path().join("logs"), dir.path().join("plugin"));
    fs::create_dir_all(&logs).unwrap();
    written(&plugin, "app", &[START.trim()], false);
    fs::write(logs.join("app"), [START, ENVIRONMENT, END].concat()).unwrap();
    let server = Server::new(&logs, &dir.path().join("store"), Some((&plugin).into()));
    server.keeper.look().unwrap();
    let library = server.keeper.library();
    let attempt = library.find("app", None).unwrap();
    assert!(attempt.stale && attempt.app.is_some() && attempt.info.completed);
    assert!(!server.refresh_well().find("app", None).unwrap().stale);
}

#[test]
fn a_name_that_is_no_text_is_renamed_too() {
    use std::os::unix::ffi::OsStrExt;
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    let running = std::ffi::OsStr::from_bytes(b"app\xff.inprogress");
    let done = std::ffi::OsStr::from_bytes(b"app\xff");
    fs::write(logs.join(running), START).unwrap();
    let server = Server::new(&logs, &store, None);
    server.refresh_well();
    assert!(store.join(running).exists());
    fs::rename(logs.join(running), logs.join(done)).unwrap();
    server.refresh_well();
    assert!(store.join(done).exists() && !store.join(running).exists());
}

/// Each log is the only one that its client asked for.
#[test]
fn long_conversions_do_not_hold_up_others_that_someone_waits_for() {
    let (fake, base) = Fake::new();
    let logs = base.join("logs");
    fs::create_dir_all(fake.dir.path().join("logs")).unwrap();
    for id in ["long1", "long2", "long3", "long4", "app"] {
        let start = START.replace("\"app\"", &format!("\"{id}\""));
        let path = fake.dir.path().join("logs").join(id);
        fs::write(&path, start + END).unwrap();
        // The short one is the oldest, so it only comes first when someone asks.
        let file = fs::OpenOptions::new().append(true).open(path).unwrap();
        file.set_modified(UNIX_EPOCH + Duration::from_secs(if id == "app" { 1 } else { 9 }))
            .unwrap();
    }
    let Server { keeper, .. } = Server::new(&logs, base.join("store"), None);
    let keeper = Arc::new(keeper);
    keeper.look().unwrap();
    let (end, ends) = std::sync::mpsc::channel::<()>();
    let ends = Mutex::new(ends);
    fake.delay(move |asked| {
        if asked.starts_with("open /logs/long") {
            let _ = ends.lock().unwrap().recv();
        }
    });
    for asked in [true, false, false] {
        let keeper = keeper.clone();
        std::thread::spawn(move || keeper.convert_forever(asked));
    }
    for id in ["long1", "long2", "long3", "long4"] {
        wait_for(&keeper, id, Duration::from_millis(10));
    }
    let (library, _) = wait_for(&keeper, "app", Duration::from_secs(10));
    assert!(library.attempt("app", None).is_some());
    assert!(library.attempt("long4", None).is_none());
    drop(end);
}

/// While many logs are converted, not each is shown at once, but the old file goes.
#[test]
fn a_renamed_log_can_be_opened_before_it_is_shown() {
    let (fake, base) = Fake::new();
    let logs = base.join("logs");
    let real = fake.dir.path().join("logs");
    fs::create_dir_all(&real).unwrap();
    fs::write(real.join("app.inprogress"), START).unwrap();
    let server = Server::new(&logs, base.join("store"), None);
    server.refresh_well();
    fs::rename(real.join("app.inprogress"), real.join("app")).unwrap();
    fs::write(real.join("b"), START.replace("\"app\"", "\"b\"")).unwrap();
    let old = fs::OpenOptions::new().append(true).open(real.join("b")).unwrap();
    old.set_modified(UNIX_EPOCH + Duration::from_secs(9)).unwrap();
    let keeper = Arc::new(server.keeper);
    keeper.look().unwrap();
    let used = keeper.library();
    let (started, starts) = std::sync::mpsc::channel();
    let (end, ends) = std::sync::mpsc::channel::<()>();
    let ends = Mutex::new(ends);
    fake.delay(move |asked| {
        if asked == "open /logs/b" {
            started.send(()).unwrap();
            let _ = ends.lock().unwrap().recv();
        }
    });
    let converts = keeper.clone();
    std::thread::spawn(move || converts.convert_forever(false));
    starts.recv().unwrap();
    assert!(used.find("app", None).unwrap().stale);
    assert!(keeper.renew(&used, "app", None));
    assert!(!keeper.library().find("app", None).unwrap().stale);
    drop(end);
}

/// Two servers can have read a different part of a log that was growing.
#[test]
fn a_history_file_with_other_blocks_is_opened_again() {
    let dir = tempfile::tempdir().unwrap();
    let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
    fs::create_dir_all(&logs).unwrap();
    fs::write(logs.join("app"), [START, ENVIRONMENT, END].concat()).unwrap();
    let server = Server::new(&logs, &store, None);
    let used = server.refresh_well();
    let mut writer = Writer::create_own(&store.join("app")).unwrap();
    let app = &used.attempt("app", None).unwrap().reader;
    let app = app.read(BlockKind::App, 0, 0).unwrap().unwrap();
    writer.add(BlockKind::Tasks, 1, 0, b"more").unwrap();
    writer.add(BlockKind::App, 0, 0, &app).unwrap();
    writer.finish().unwrap();
    assert!(server.keeper.renew(&used, "app", None));
    assert!(!server.keeper.renew(&server.keeper.library(), "app", None));
}

/// Such as when too many clients are connected. The history file is fine then.
#[test]
fn a_moment_without_open_files_loses_nothing() {
    const TOO_MANY_OPEN_FILES: i32 = 24;
    let too_many = |_: &str| Some(std::io::Error::from_raw_os_error(TOO_MANY_OPEN_FILES));
    let (fake, base) = Fake::new();
    let (logs, store) = (base.join("logs"), base.join("store"));
    let real = fake.dir.path().join("logs");
    fs::create_dir_all(&real).unwrap();
    fs::write(real.join("app"), [START, ENVIRONMENT, END].concat()).unwrap();
    let server = Server::new(&logs, &store, None);

    // The log can be converted later, and stays in the list until then.
    fake.fail(move |asked| (asked == "open /logs/app").then(|| too_many(asked)).flatten());
    for _ in 0..3 {
        assert!(server.refresh().find("app", None).is_some_and(|app| app.app.is_none()));
    }
    let problems = server.problems();
    assert!(problems.len() == 1 && problems[0].contains("is tried again"), "{problems:?}");
    fake.fail(|_| None);
    let used = server.refresh_well();
    assert!(used.attempt("app", None).is_some());

    // The same for a page, with the log and without it.
    for _ in 0..2 {
        for kind in [None, Some(ErrorKind::PermissionDenied), Some(ErrorKind::Other)] {
            fake.fail(move |asked| kind.map_or_else(|| too_many(asked), |kind| Some(kind.into())));
            assert!(!server.keeper.renew(&used, "app", None));
            let library = server.keeper.library();
            assert!(library.attempt("app", None).is_some() && library.in_work() == 0, "{kind:?}");
        }
        fake.fail(|_| None);
        let _ = fs::remove_file(real.join("app"));
        server.refresh_well();
    }

    // Also when the server starts just then.
    let server = Server::new(&logs, &store, None);
    fake.fail(move |asked| (asked == "list /store/app").then(|| too_many(asked)).flatten());
    assert!(server.refresh().is_empty());
    fake.fail(|_| None);
    assert!(server.refresh_well().attempt("app", None).is_some());
}
