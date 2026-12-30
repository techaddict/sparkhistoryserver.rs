//! Event logs in several folders.
#[path = "../../format/tests/common/mod.rs"]
mod common;

use common::Fake;
use serde_json::Value;
use shs_api::folders::Folders;
use shs_api::keeper::Keeper;
use shs_api::library::Library;
use shs_format::place::Place;
use shs_replay::limits::Limits;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn log(id: &str, name: &str) -> String {
    let start = r#"{"Event":"SparkListenerApplicationStart","App Name":"NAME","App ID":"ID","Timestamp":1,"User":"u"}"#;
    let end = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":9}"#;
    format!(
        "{}\n{end}\n",
        start.replace("NAME", name).replace("ID\":\"ID", &format!("ID\":\"{id}"))
    )
}

fn refresh(keeper: &Keeper) -> Arc<Library> {
    keeper.look().unwrap();
    keeper.convert_all();
    keeper.library()
}

/// The ID, name and source of each job.
fn listed(library: &Library) -> Vec<[String; 4]> {
    let answer =
        shs_api::get(library, "/api/v1/applications", "minDate=1960-01-01&minEndDate=1960-01-01");
    let apps: Value = serde_json::from_slice(&answer.body).unwrap();
    let text = |value: &Value| value.as_str().unwrap().to_owned();
    let mut all: Vec<_> = apps
        .as_array()
        .unwrap()
        .iter()
        .map(|app| {
            let one = &app["attempts"][0];
            [&app["id"], &app["name"], &one["logSourceName"], &one["logSourceFullPath"]].map(text)
        })
        .collect();
    all.sort();
    all
}

fn keeper(folders: Folders, store: &Path, told: &Arc<Mutex<Vec<String>>>) -> Keeper {
    let told = told.clone();
    let report = move |text: &str| told.lock().unwrap().push(text.to_owned());
    Keeper::new(folders, store.into(), None, &Limits::default(), Default::default(), report)
        .unwrap()
}

#[test]
fn jobs_of_all_folders_are_listed_with_their_folder() {
    let dir = tempfile::tempdir().unwrap();
    let place = |name: &str| dir.path().join(name);
    for name in ["one", "two"] {
        fs::create_dir(place(name)).unwrap();
    }
    fs::write(place("one/a"), log("a", "first")).unwrap();
    fs::write(place("two/b"), log("b", "second")).unwrap();
    fs::create_dir(place("two/eventlog_v2_c")).unwrap();
    fs::write(place("two/eventlog_v2_c/appstatus_c"), "").unwrap();
    fs::write(place("two/eventlog_v2_c/events_1_c"), log("c", "third")).unwrap();
    let given = |name: &str| (Place::from(&place(name)), format!("file:{}", place(name).display()));
    let folders =
        Folders::new(vec![given("one"), given("two"), given("gone")], Some("Old, ,x")).unwrap();
    let [(_, one), (_, two)] = [given("one"), given("two")];
    assert_eq!(folders.text(), format!("Old ({one}), {two}, x ({})", given("gone").1));
    let told = Arc::default();
    let keeper = keeper(folders, &place("store"), &told);
    let source = |id: &str, name: &str, folder: &str, path: &str| {
        [id, name, folder, path].map(str::to_owned)
    };
    let all = [
        source("a", "first", "Old", &one),
        source("b", "second", &two, &two),
        source("c", "third", &two, &two),
    ];
    assert_eq!(listed(&refresh(&keeper)), all);
    // A folder that is not there is told once.
    assert_eq!(listed(&refresh(&keeper)), all);
    let problems = std::mem::take(&mut *told.lock().unwrap());
    assert!(matches!(&problems[..], [one] if one.contains("gone")), "{problems:?}");

    // The same log in two folders is one job, and the newer one counts.
    fs::write(place("one/b"), log("b", "newer")).unwrap();
    let later = std::time::SystemTime::now() + std::time::Duration::from_secs(9);
    fs::File::options().append(true).open(place("one/b")).unwrap().set_modified(later).unwrap();
    assert_eq!(listed(&refresh(&keeper))[1], source("b", "newer", "Old", &one));
}

#[test]
fn a_folder_that_can_not_be_listed_keeps_its_jobs_and_holds_up_no_other() {
    let (fake, base) = Fake::new();
    for name in ["one", "two"] {
        fs::create_dir(fake.dir.path().join(name)).unwrap();
        fs::write(fake.dir.path().join(name).join(name), log(name, name)).unwrap();
    }
    let store = tempfile::tempdir().unwrap();
    let given = |name: &str| (base.join(name), base.join(name).to_string());
    let told = Arc::default();
    let keeper =
        keeper(Folders::new(vec![given("one"), given("two")], None).unwrap(), store.path(), &told);
    assert_eq!(refresh(&keeper).len(), 2);
    fake.fail(|asked| asked.ends_with(" /one").then(|| ErrorKind::TimedOut.into()));
    fs::write(fake.dir.path().join("two/three"), log("three", "three")).unwrap();
    for _ in 0..3 {
        let library = refresh(&keeper);
        assert_eq!(library.len(), 3);
        assert!(library.find("one", None).unwrap().log.is_some());
    }
    assert_eq!(told.lock().unwrap().len(), 1);
    // Without any folder, nothing changes and the storage is away.
    fake.fail(|asked| asked.starts_with("list ").then(|| ErrorKind::TimedOut.into()));
    assert_eq!(refresh(&keeper).len(), 3);
}

#[test]
fn a_log_is_not_deleted_while_another_folder_has_one_of_the_same_name() {
    let dir = tempfile::tempdir().unwrap();
    let place = |name: &str| dir.path().join(name);
    for name in ["one", "two"] {
        fs::create_dir(place(name)).unwrap();
        fs::write(place(name).join("a"), log("a", name)).unwrap();
    }
    let given = |name: &str| (Place::from(&place(name)), name.to_owned());
    let folders = Folders::new(vec![given("one"), given("two")], None).unwrap();
    let told = Arc::default();
    let keeper = keeper(folders, &place("store"), &told);
    refresh(&keeper);
    keeper.delete_logs(std::time::Duration::ZERO);
    assert!(place("one/a").exists() && place("two/a").exists());
    let told = told.lock().unwrap();
    assert!(matches!(&told[..], [one] if one.ends_with("/a is there too")), "{told:?}");
}

#[test]
fn names_of_folders_are_as_in_spark() {
    let given = || ["/a", "/b"].map(|path| (Place::from(path), path.to_owned())).to_vec();
    let text = |names| Folders::new(given(), names).unwrap().text();
    assert_eq!(text(None), "/a, /b");
    assert_eq!(text(Some("x")), "/a, /b");
    assert_eq!(text(Some(" x ,y")), "x (/a), y (/b)");
    assert!(Folders::new(given(), Some("x,x")).is_err());
    let twice = given().into_iter().take(1).cycle().take(2).collect();
    assert_eq!(Folders::new(twice, Some("x,y")).unwrap().text(), "y (/a), y (/a)");
    assert!(Folders::new(Vec::new(), None).is_err());
}

#[test]
fn a_missing_folder_does_not_end_the_server_while_another_gives_no_answer() {
    let (fake, base) = Fake::new();
    fs::create_dir(fake.dir.path().join("two")).unwrap();
    fs::write(fake.dir.path().join("two/two"), log("two", "two")).unwrap();
    let store = tempfile::tempdir().unwrap();
    let given = |name: &str| (base.join(name), base.join(name).to_string());
    let folders = Folders::new(vec![given("gone"), given("two")], None).unwrap();
    let keeper = keeper(folders, store.path(), &Arc::default());
    fake.fail(|asked| asked.ends_with(" /two").then(|| ErrorKind::TimedOut.into()));
    assert!(refresh(&keeper).away.is_some());
    fake.fail(|_| None);
    let library = refresh(&keeper);
    assert!(library.away.is_none());
    assert_eq!(library.len(), 1);
    // The missing folder has nothing to convert, so all wait when the logs of the other can't be read.
    fs::write(fake.dir.path().join("two/three"), log("three", "three")).unwrap();
    fake.fail(|asked| {
        (asked.contains("/two") && !asked.starts_with("list ")).then(|| ErrorKind::TimedOut.into())
    });
    assert!(refresh(&keeper).away.is_some());
}

#[test]
fn an_older_log_does_not_replace_one_whose_folder_gives_no_answer() {
    let (fake, base) = Fake::new();
    let given = |name: &str| (base.join(name), base.join(name).to_string());
    for (name, seconds) in [("one", 9), ("two", 0)] {
        let path = fake.dir.path().join(name);
        fs::create_dir(&path).unwrap();
        fs::write(path.join("a"), log("a", name)).unwrap();
        let time = std::time::SystemTime::now() + std::time::Duration::from_secs(seconds);
        let file = fs::File::options().append(true).open(path.join("a")).unwrap();
        file.set_modified(time).unwrap();
    }
    let store = tempfile::tempdir().unwrap();
    let told = Arc::default();
    let folders = Folders::new(vec![given("one"), given("two")], None).unwrap();
    let keeper = keeper(folders, store.path(), &told);
    let name = |library: &Library| listed(library)[0][1].clone();
    assert_eq!(name(&refresh(&keeper)), "one");
    // Each try can fail in another way, and that is told once.
    let tries = std::sync::atomic::AtomicUsize::new(0);
    fake.fail(move |asked| {
        let count = tries.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let error = || std::io::Error::new(ErrorKind::TimedOut, format!("no answer {count}"));
        asked.contains("/one").then(error)
    });
    for _ in 0..4 {
        assert_eq!(name(&refresh(&keeper)), "one");
    }
    assert_eq!(told.lock().unwrap().len(), 1, "{told:?}");
}

/// Checked on a Spark server built from branch-4.4 at 972cdf7a.
#[test]
fn a_folder_in_another_shows_the_one_that_comes_first() {
    let dir = tempfile::tempdir().unwrap();
    let (outer, inner) = (dir.path().join("logs"), dir.path().join("logs/old"));
    fs::create_dir_all(&inner).unwrap();
    fs::write(outer.join("a"), log("a", "a")).unwrap();
    fs::write(inner.join("b"), log("b", "b")).unwrap();
    let given = |path: &Path, name: &str| (Place::from(path), name.to_owned());
    for (outer_first, expected) in [(true, ["outer", "outer"]), (false, ["outer", "inner"])] {
        let mut all = vec![given(&outer, "outer"), given(&inner, "inner")];
        if !outer_first {
            all.reverse();
        }
        let store = tempfile::tempdir().unwrap();
        let keeper = keeper(Folders::new(all, None).unwrap(), store.path(), &Arc::default());
        let sources: Vec<_> =
            listed(&refresh(&keeper)).into_iter().map(|job| job[2].clone()).collect();
        assert_eq!(sources, expected);
    }
}

/// Folders on a storage that can fail, each log with its time in seconds from now.
struct Site {
    fake: Arc<Fake>,
    base: Place,
    store: tempfile::TempDir,
    told: Arc<Mutex<Vec<String>>>,
}

impl Site {
    fn new(logs: &[(&str, &str, u64)]) -> Self {
        let (fake, base) = Fake::new();
        let site = Self { fake, base, store: tempfile::tempdir().unwrap(), told: Arc::default() };
        for (path, name, seconds) in logs {
            let is_status = path.contains("appstatus");
            let text = if is_status { String::new() } else { log("a", name) };
            site.write(path, &text, *seconds);
        }
        site
    }

    fn path(&self, path: &str) -> std::path::PathBuf {
        self.fake.dir.path().join(path)
    }

    fn write(&self, path: &str, text: &str, seconds: u64) {
        let path = self.path(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, text).unwrap();
        // One moment for all, so that two logs can have the same time.
        static NOW: std::sync::OnceLock<std::time::SystemTime> = std::sync::OnceLock::new();
        let now = *NOW.get_or_init(std::time::SystemTime::now);
        let time = now + Duration::from_secs(seconds);
        fs::File::options().append(true).open(&path).unwrap().set_modified(time).unwrap();
    }

    /// A server that starts now, with the folders `one` and `two`.
    fn start(&self) -> Keeper {
        self.start_with(self.store.path().into())
    }

    fn start_with(&self, store: Place) -> Keeper {
        let given = |name: &str| (self.base.join(name), name.to_owned());
        let folders = Folders::new(vec![given("one"), given("two")], None).unwrap();
        let told = self.told.clone();
        let report = move |text: &str| told.lock().unwrap().push(text.to_owned());
        Keeper::new(folders, store, None, &Limits::default(), Default::default(), report).unwrap()
    }

    fn fail(&self, part: &'static str) {
        let error = || std::io::Error::from(ErrorKind::TimedOut);
        self.fake.fail(move |asked| (!part.is_empty() && asked.contains(part)).then(error));
    }

    fn told(&self) -> Vec<String> {
        std::mem::take(&mut *self.told.lock().unwrap())
    }

    /// Which file it is, as each conversion makes a new one.
    fn file(&self, name: &str) -> u64 {
        let path = self.store.path().join(name).join("app.shs");
        std::os::unix::fs::MetadataExt::ino(&fs::metadata(path).unwrap())
    }
}

fn name(library: &Library) -> String {
    listed(library)[0][1].clone()
}

#[test]
fn an_older_log_replaces_no_history_file_while_the_folder_of_the_newer_one_is_away() {
    let site = Site::new(&[("one/a", "newer", 9), ("two/a", "older", 0)]);
    assert_eq!(name(&refresh(&site.start())), "newer");
    let file = site.file("a");
    site.fail("/one");
    let keeper = site.start();
    for _ in 0..3 {
        let library = refresh(&keeper);
        assert_eq!(name(&library), "newer");
        assert!(!library.find("a", None).unwrap().stale);
    }
    let told = site.told();
    let kept = told.iter().filter(|text| text.contains("kept the history file of a,")).count();
    assert_eq!((told.len(), kept), (2, 1), "{told:?}");
    // It was made from this log, so nothing is to do when it is back.
    site.fail("");
    for _ in 0..2 {
        assert_eq!(listed(&refresh(&keeper))[0][1..3], ["newer", "one"]);
    }
    assert_eq!((site.file("a"), site.told()), (file, Vec::new()));
}

#[test]
fn an_older_log_replaces_no_history_file_that_is_all_that_is_left() {
    let site = Site::new(&[("one/a", "newer", 9)]);
    fs::create_dir(site.path("two")).unwrap();
    let keeper = site.start();
    refresh(&keeper);
    fs::remove_file(site.path("one/a")).unwrap();
    refresh(&keeper);
    site.write("two/a", &log("a", "older"), 0);
    for keeper in [&keeper, &site.start()] {
        for _ in 0..3 {
            assert_eq!(name(&refresh(keeper)), "newer");
        }
        let told = site.told();
        assert!(matches!(&told[..], [one] if one.contains("kept the history file")), "{told:?}");
    }
    // Who deletes it wants the log that is there.
    let used = keeper.library();
    fs::remove_dir_all(site.store.path().join("a")).unwrap();
    assert!(keeper.renew(&used, "a", None));
    assert_eq!(name(&refresh(&keeper)), "older");
    // And a log that changed later is converted as ever.
    site.write("one/a", &log("a", "newest"), 20);
    assert_eq!(name(&refresh(&keeper)), "newest");
    assert_eq!(site.told(), [""; 0]);
}

#[test]
fn many_kept_history_files_are_told_at_once() {
    let site = Site::new(&[]);
    fs::create_dir(site.path("two")).unwrap();
    for id in ["a", "b", "c"] {
        site.write(&format!("one/{id}"), &log(id, "newer"), 9);
    }
    refresh(&site.start());
    for id in ["a", "b", "c"] {
        site.write(&format!("one/{id}"), &log(id, "older"), 0);
    }
    assert_eq!(refresh(&site.start()).len(), 3);
    let told = site.told();
    assert!(matches!(&told[..], [one] if one.ends_with("2 other logs")), "{told:?}");
}

/// Another server with the same folder for history files can have made it since the last look.
#[test]
fn a_history_file_is_looked_at_again_before_it_is_replaced() {
    let site = Site::new(&[("two/a", "older", 0)]);
    fs::create_dir(site.path("one")).unwrap();
    let store = site.base.join("store");
    let late = site.start_with(store.clone());
    late.look().unwrap();
    site.write("one/a", &log("a", "newer"), 9);
    refresh(&site.start_with(store.clone()));
    fs::remove_file(site.path("one/a")).unwrap();
    // Nobody knows what is in it while it can't be read.
    let before = fs::read(site.path("store/a/app.shs")).unwrap();
    site.fail("/store/a");
    late.convert_all();
    assert!(before == fs::read(site.path("store/a/app.shs")).unwrap());
    site.fail("");
    assert_eq!(name(&refresh(&late)), "newer");
    assert!(before == fs::read(site.path("store/a/app.shs")).unwrap());
    let told = site.told();
    assert_eq!(told.iter().filter(|text| text.contains("kept the history")).count(), 1, "{told:?}");
}

/// Such as a copy that was made while the application ran, or that is not all there.
#[test]
fn a_later_log_without_the_end_replaces_no_history_file_that_has_it() {
    let site = Site::new(&[("one/a", "whole", 0)]);
    fs::create_dir(site.path("two")).unwrap();
    let keeper = site.start();
    refresh(&keeper);
    let half = log("a", "half").lines().next().unwrap().to_owned() + "\n";
    site.write("one/a", &half, 9);
    for _ in 0..3 {
        assert_eq!(name(&refresh(&keeper)), "whole");
    }
    let told = site.told();
    assert!(matches!(&told[..], [one] if one.contains("lacks the end")), "{told:?}");
    // Another run of the application is not less of the same.
    site.write("one/a", &half.replace("\"Timestamp\":1", "\"Timestamp\":20"), 30);
    assert_eq!(name(&refresh(&keeper)), "half");
}

/// Compacting a log can leave it with an older time.
#[test]
fn a_log_that_ended_replaces_what_was_made_while_it_ran() {
    let site = Site::new(&[]);
    fs::create_dir_all(site.path("two")).unwrap();
    let start = log("a", "a").lines().next().unwrap().to_owned() + "\n";
    let folder = "one/eventlog_v2_a";
    site.write(&format!("{folder}/appstatus_a.inprogress"), "", 0);
    site.write(&format!("{folder}/events_1_a"), &start, 9);
    let keeper = site.start();
    assert!(!refresh(&keeper).find("a", None).unwrap().info.completed);
    fs::remove_dir_all(site.path(folder)).unwrap();
    site.write(&format!("{folder}/appstatus_a"), "", 0);
    site.write(&format!("{folder}/events_1_a.compact"), &log("a", "a"), 5);
    assert!(refresh(&keeper).find("a", None).unwrap().info.completed);
    assert_eq!(site.told(), [""; 0]);
}

#[test]
fn an_older_log_does_not_replace_a_rolling_one_that_can_not_be_read() {
    let site = Site::new(&[
        ("one/eventlog_v2_a/appstatus_a", "", 9),
        ("one/eventlog_v2_a/events_1_a", "newer", 9),
        ("two/eventlog_v2_a/appstatus_a", "", 0),
        ("two/eventlog_v2_a/events_1_a", "older", 0),
    ]);
    let keeper = site.start();
    let source = |keeper: &Keeper| listed(&refresh(keeper))[0][1..3].to_vec();
    assert_eq!(source(&keeper), ["newer", "one"]);
    let status = site.path("one/eventlog_v2_a/appstatus_a");
    fs::remove_file(&status).unwrap();
    for _ in 0..3 {
        assert_eq!(source(&keeper), ["newer", "one"]);
    }
    let told = site.told();
    let is_told = |text: &str| text.contains("one/eventlog_v2_a has no appstatus file");
    assert!(matches!(&told[..], [one] if is_told(one)), "{told:?}");
    // Without a history file the other log is better than none, and the error is told too.
    fs::remove_dir_all(site.store.path().join("eventlog_v2_a")).unwrap();
    assert_eq!(source(&site.start()), ["older", "two"]);
    let told = site.told();
    assert!(matches!(&told[..], [one] if is_told(one)), "{told:?}");
}

#[test]
fn a_copy_with_the_same_time_is_not_converted_again() {
    let site = Site::new(&[("one/a", "same", 0), ("two/a", "same", 0)]);
    let keeper = site.start();
    refresh(&keeper);
    let file = site.file("a");
    for part in ["/one", "", "/two", ""] {
        site.fail(part);
        for _ in 0..2 {
            assert_eq!(listed(&refresh(&keeper))[0][2], "one", "{part}");
        }
    }
    // Then the other one is all that is left.
    fs::remove_file(site.path("one/a")).unwrap();
    assert_eq!(listed(&refresh(&keeper))[0][2], "two");
    site.write("one/a", &log("a", "same"), 0);
    assert_eq!(listed(&refresh(&keeper))[0][2], "one");
    assert_eq!(site.file("a"), file);
}

#[test]
fn logs_of_a_folder_that_is_away_are_left_alone() {
    let site = Site::new(&[("two/a", "a", 0)]);
    for at in 0..40 {
        site.write(&format!("one/b{at}"), &log(&format!("b{at}"), "b"), 0);
    }
    let keeper = site.start();
    keeper.look().unwrap();
    // Also when it is away again later.
    for _ in 0..2 {
        site.fail("/one");
        keeper.convert_all();
        site.fake.asked.lock().unwrap().clear();
        for _ in 0..3 {
            assert_eq!(refresh(&keeper).len(), 41);
        }
        let asked = site.fake.asked.lock().unwrap();
        assert!(!asked.iter().any(|asked| asked.contains("/one/")), "{asked:?}");
        drop(asked);
        let told = site.told();
        assert!(matches!(&told[..], [one] if one.starts_with("skipped one: ")), "{told:?}");
        site.fail("");
        keeper.look().unwrap();
    }
    refresh(&keeper);
    assert!(site.store.path().join("b7/app.shs").exists());
}

#[test]
fn folders_are_listed_at_the_same_time() {
    let site = Site::new(&[("one/a", "a", 0), ("two/a", "a", 0)]);
    let (now, most) = <(Arc<AtomicUsize>, Arc<AtomicUsize>)>::default();
    let seen = most.clone();
    site.fake.delay(move |asked| {
        if asked.starts_with("list ") {
            seen.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(300));
            now.fetch_sub(1, Ordering::SeqCst);
        }
    });
    site.start().look().unwrap();
    assert_eq!(most.load(Ordering::SeqCst), 2);
}

#[test]
fn a_folder_that_is_away_hides_no_log_with_its_name() {
    let site = Site::new(&[("two/one", "a", 0)]);
    let keeper = site.start();
    for _ in 0..2 {
        assert_eq!(refresh(&keeper).len(), 1);
    }
    let told = site.told();
    assert!(matches!(&told[..], [one] if one.starts_with("skipped one: ")), "{told:?}");
}

/// A mirror can lack the last step of a log, which leaves the time as it is.
#[test]
fn of_two_logs_with_the_same_time_the_one_that_ended_counts() {
    let start = log("a", "a").lines().next().unwrap().to_owned() + "\n";
    let site = Site::new(&[("two/eventlog_v2_a/appstatus_a", "", 0)]);
    site.write("one/eventlog_v2_a/appstatus_a.inprogress", "", 0);
    for folder in ["one", "two"] {
        site.write(&format!("{folder}/eventlog_v2_a/events_1_a"), &start, 0);
    }
    let keeper = site.start();
    refresh(&keeper);
    let ended = |keeper: &Keeper| {
        let library = refresh(keeper);
        let one = library.find("a", None).unwrap();
        (one.app.as_ref().unwrap().info.log_completed, one.stale)
    };
    assert_eq!(ended(&keeper), (true, false));
    site.fail("/two");
    assert_eq!(ended(&keeper), (true, false));
    assert_eq!(ended(&site.start()), (true, false));
}

/// Copies in one folder, such as from an archive.
#[test]
fn of_a_finished_and_an_unfinished_log_with_the_same_time_the_finished_one_is_shown() {
    let whole = log("a", "a");
    let start = whole.lines().next().unwrap().to_owned() + "\n";
    let site = Site::new(&[]);
    site.write("one/a", &whole, 0);
    site.write("one/a.inprogress", &start, 0);
    fs::create_dir(site.path("two")).unwrap();
    let keeper = site.start();
    refresh(&keeper);
    let library = refresh(&keeper);
    let one = library.find("a", None).unwrap();
    assert!(one.app.as_ref().unwrap().info.log_completed);
}

#[test]
fn a_renamed_log_without_the_end_removes_no_history_file_that_has_it() {
    let site = Site::new(&[]);
    fs::create_dir(site.path("two")).unwrap();
    let whole = log("a", "a");
    let start = whole.lines().next().unwrap().to_owned() + "\n";
    let environment = "{\"Event\":\"SparkListenerEnvironmentUpdate\"}\n";
    site.write("one/a.inprogress", &whole.replace(&start, &(start.clone() + environment)), 0);
    let keeper = site.start();
    refresh(&keeper);
    fs::remove_file(site.path("one/a.inprogress")).unwrap();
    site.write("one/a", &start, 9);
    refresh(&keeper);
    assert!(site.store.path().join("a.inprogress/app.shs").exists());
    site.write("one/a", &whole, 20);
    refresh(&keeper);
    refresh(&site.start());
    assert!(!site.store.path().join("a.inprogress").exists());
}

#[test]
fn another_server_that_saw_a_log_grow_first_is_nothing_to_tell() {
    let site = Site::new(&[("one/a", "before", 0)]);
    fs::create_dir(site.path("two")).unwrap();
    let late = site.start();
    late.look().unwrap();
    site.write("one/a", &log("a", "after"), 9);
    refresh(&site.start());
    let file = site.file("a");
    late.convert_all();
    let library = refresh(&late);
    assert_eq!(name(&library), "after");
    assert!(!library.find("a", None).unwrap().stale);
    assert_eq!((site.file("a"), site.told()), (file, Vec::new()));
}
