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
use std::sync::{Arc, Mutex};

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
