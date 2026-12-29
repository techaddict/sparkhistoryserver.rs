//! Deleting event logs whose history files have all of them.
#[path = "../../format/tests/common/mod.rs"]
mod common;

use common::Fake;
use shs_api::folders::Folders;
use shs_api::keeper::Keeper;
use shs_format::container::{BlockKind, Reader};
use shs_format::place::Place;
use shs_replay::count;
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tempfile::TempDir;

const SAMPLES: &str = env!("CARGO_MANIFEST_DIR");
const DAY: Duration = Duration::from_secs(86_400);

struct Server {
    dir: TempDir,
    keeper: Keeper,
    told: Arc<Mutex<Vec<String>>>,
}

impl Server {
    /// With a log in one file, that was last changed two days ago.
    fn new(text: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("logs")).unwrap();
        write(&dir.path().join("logs/app"), text);
        let keeper = Self::keeper(dir.path(), Arc::default());
        Self { dir, told: keeper.1, keeper: keeper.0 }
    }

    fn keeper(dir: &Path, told: Arc<Mutex<Vec<String>>>) -> (Keeper, Arc<Mutex<Vec<String>>>) {
        let tell = told.clone();
        let report = move |text: &str| tell.lock().unwrap().push(text.to_owned());
        let logs = Folders::one((&dir.join("logs")).into()).unwrap();
        let store = (&dir.join("store")).into();
        let keeper = Keeper::new(logs, store, None, &Limits::default(), Default::default(), report);
        (keeper.unwrap(), told)
    }

    fn refresh(&self) {
        self.keeper.look().unwrap();
        self.keeper.convert_all();
    }

    fn delete(&self, after: Duration) -> Vec<String> {
        self.keeper.delete_logs(after);
        std::mem::take(&mut *self.told.lock().unwrap())
    }

    fn log(&self) -> PathBuf {
        self.dir.path().join("logs/app")
    }

    fn jobs(&self) -> (u16, Vec<u8>) {
        let answer = shs_api::get(&self.keeper.library(), "/api/v1/applications/app/jobs", "");
        (answer.status, answer.body)
    }
}

fn write(path: &Path, text: &str) {
    fs::write(path, text).unwrap();
    let file = fs::File::options().append(true).open(path).unwrap();
    file.set_modified(SystemTime::now() - 2 * DAY).unwrap();
}

fn log() -> String {
    let events = [
        r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"app","Timestamp":1,"User":"u"}"#,
        r#"{"Event":"SparkListenerJobStart","Job ID":0,"Submission Time":2,"Stage Infos":[],"Stage IDs":[],"Properties":{}}"#,
        r#"{"Event":"SparkListenerJobEnd","Job ID":0,"Completion Time":3,"Job Result":{"Result":"JobSucceeded"}}"#,
        r#"{"Event":"SparkListenerApplicationEnd","Timestamp":9}"#,
    ];
    events.map(|event| format!("{event}\n")).concat()
}

#[test]
fn a_converted_log_is_deleted_after_its_time_and_the_job_stays() {
    let server = Server::new(&log());
    // Not before it is converted.
    server.keeper.look().unwrap();
    assert_eq!(server.delete(DAY), [""; 0]);
    server.refresh();
    let jobs = server.jobs();
    assert_eq!(server.delete(3 * DAY), [""; 0]);
    assert!(server.log().exists());
    let told = server.delete(DAY);
    assert!(matches!(&told[..], [one] if one.starts_with("deleted app,")), "{told:?}");
    assert!(!server.log().exists());
    for _ in 0..2 {
        server.refresh();
        assert_eq!(server.jobs(), jobs);
    }
    // Also after a restart.
    let (keeper, _) = Server::keeper(server.dir.path(), Arc::default());
    keeper.look().unwrap();
    assert!(keeper.library().attempt("app", None).is_some());
}

#[test]
fn a_log_stays_when_its_history_file_is_not_sure_to_have_all_of_it() {
    let full = log();
    let job = full.lines().nth(1).unwrap();
    let more = |line: &str| full.replace(job, &format!("{job}\n{line}"));
    // The same job twice is one job in the file.
    let twice = Server::new(&more(job));
    // The rest is not read after an event that lacks a field.
    let stopped = Server::new(&more(r#"{"Event":"SparkListenerJobStart","Job ID":1}"#));
    // Nobody knows whether the application ended.
    let killed = Server::new(full.rsplit_once("{").unwrap().0);
    for (server, reason) in [(twice, "2 jobs"), (stopped, "the end"), (killed, "the end")] {
        server.refresh();
        server.told.lock().unwrap().clear();
        let told = server.delete(DAY);
        assert!(
            matches!(&told[..], [one] if one.starts_with("app is not deleted: ") && one.contains(reason)),
            "{told:?}"
        );
        // It is told once, and tried again when the log changes.
        assert_eq!(server.delete(DAY), [""; 0]);
        write(&server.log(), &full);
        server.refresh();
        assert_eq!(server.delete(DAY).len(), 1);
        assert!(!server.log().exists());
    }
}

#[test]
fn a_log_stays_when_its_history_file_is_damaged() {
    let server = Server::new(&log());
    server.refresh();
    let file = server.dir.path().join("store/app/app.shs");
    let mut bytes = fs::read(&file).unwrap();
    bytes[40] ^= 1;
    fs::write(&file, bytes).unwrap();
    let told = server.delete(DAY);
    assert!(matches!(&told[..], [one] if one.contains("damaged")), "{told:?}");
    assert!(server.log().exists());
}

#[test]
fn a_log_that_changed_since_the_last_look_stays() {
    let server = Server::new(&log());
    server.refresh();
    write(&server.log(), &(log() + "\n"));
    assert_eq!(server.delete(DAY), [""; 0]);
    assert!(server.log().exists());
}

/// Without the file `appstatus` the rest is no log, so a stop in between does no harm.
#[test]
fn all_files_of_a_rolling_log_are_deleted_and_the_rest_of_one_hides_no_job() {
    let server = Server::new(&log());
    fs::remove_file(server.log()).unwrap();
    let folder = server.dir.path().join("logs/eventlog_v2_app");
    fs::create_dir(&folder).unwrap();
    let text = log();
    let (first, second) = text.split_at(text.find("{\"Event\":\"SparkListenerJobEnd").unwrap());
    let fill = || {
        write(&folder.join("appstatus_app"), "");
        write(&folder.join("events_1_app"), first);
        write(&folder.join("events_2_app"), second);
        // Hadoop leaves it there on a disk.
        write(&folder.join(".appstatus_app.crc"), "");
    };
    fill();
    server.refresh();
    assert_eq!(server.delete(DAY).len(), 1);
    assert!(!folder.exists());
    server.refresh();
    let jobs = server.jobs();
    assert_eq!(jobs.0, 200);

    fs::create_dir(&folder).unwrap();
    fill();
    fs::remove_file(folder.join("appstatus_app")).unwrap();
    for keeper in [&server.keeper, &Server::keeper(server.dir.path(), Arc::default()).0] {
        keeper.look().unwrap();
        keeper.convert_all();
        assert!(keeper.library().attempt("app", None).is_some());
    }
}

/// Logs of many versions of Spark.
#[test]
fn the_counts_fit_for_all_samples() {
    let mut checked = 0;
    for logs in ["tests/spark/logs", "tests/rules/logs", "../web/tests/pages/logs"] {
        let logs = Path::new(SAMPLES).join(logs);
        let store = tempfile::tempdir().unwrap();
        let folders = Folders::one((&logs).into()).unwrap();
        let limits = Limits::default();
        let into = store.path().into();
        let keeper = Keeper::new(folders, into, None, &limits, Default::default(), |_| {}).unwrap();
        keeper.look().unwrap();
        keeper.convert_all();
        for entry in fs::read_dir(store.path()).unwrap() {
            let name = entry.unwrap().file_name();
            let log = EventLog::find(&logs.join(&name)).unwrap();
            let file = Reader::open(&store.path().join(&name)).unwrap();
            let app = file.message(BlockKind::App, 0, 0).unwrap().unwrap();
            let (ours, all) = (count::in_file(&file).unwrap(), count::in_log(&log, &app).unwrap());
            assert_eq!(ours, all, "{name:?}");
            checked += 1;
        }
    }
    assert!(checked > 20, "{checked}");
}

/// Servers that share folders on a storage that can fail or do something in between.
struct Site {
    fake: Arc<Fake>,
    base: Place,
    told: Arc<Mutex<Vec<String>>>,
}

impl Site {
    fn new() -> Self {
        Self::with(Fake::new())
    }

    /// With a log in the first folder.
    fn with((fake, base): (Arc<Fake>, Place)) -> Self {
        for folder in ["one", "two", "store"] {
            fs::create_dir(fake.dir.path().join(folder)).unwrap();
        }
        write(&fake.dir.path().join("one/app"), &log());
        Self { fake, base, told: Arc::default() }
    }

    fn path(&self, path: &str) -> PathBuf {
        self.fake.dir.path().join(path)
    }

    fn start(&self) -> Keeper {
        self.start_with(self.base.join("store"), &Limits::default())
    }

    fn start_and_refresh(&self) -> Keeper {
        let keeper = self.start();
        refresh(&keeper);
        keeper
    }

    fn start_with(&self, store: Place, limits: &Limits) -> Keeper {
        let given = |name: &str| (self.base.join(name), name.to_owned());
        let folders = Folders::new(vec![given("one"), given("two")], None).unwrap();
        let told = self.told.clone();
        let report = move |text: &str| told.lock().unwrap().push(text.to_owned());
        Keeper::new(folders, store, None, limits, Default::default(), report).unwrap()
    }

    fn fail(&self, part: &'static str, kind: ErrorKind) {
        let is_it = move |asked: &str| !part.is_empty() && asked.contains(part);
        self.fake.fail(move |asked| is_it(asked).then(|| kind.into()));
    }

    fn told(&self) -> Vec<String> {
        std::mem::take(&mut *self.told.lock().unwrap())
    }

    fn has_log(&self) -> bool {
        self.path("one/app").exists()
    }
}

fn refresh(keeper: &Keeper) {
    keeper.look().unwrap();
    keeper.convert_all();
}

fn has_job(keeper: &Keeper) -> bool {
    keeper.library().attempt("app", None).is_some()
}

/// It can have a log of the same name.
#[test]
fn no_log_is_deleted_while_a_folder_is_missing_or_gives_no_answer() {
    let site = Site::new();
    let keeper = site.start();
    refresh(&keeper);
    // Before the server has noticed it, after that, and with a new server.
    for keeper in [&keeper, &site.start()] {
        // The rest works, as with a disk on which we may not list this folder.
        site.fail("list /two", ErrorKind::PermissionDenied);
        keeper.look().unwrap();
        keeper.delete_logs(DAY);
        assert!(site.has_log());
        for kind in [ErrorKind::TimedOut, ErrorKind::PermissionDenied, ErrorKind::NotFound] {
            site.fail(" /two", kind);
            keeper.look().unwrap();
            keeper.delete_logs(DAY);
            assert!(site.has_log(), "{kind}");
        }
        site.fail("", ErrorKind::Other);
        fs::remove_dir(site.path("two")).unwrap();
        for look in [false, true] {
            if look {
                keeper.look().unwrap();
            }
            keeper.delete_logs(DAY);
            assert!(site.has_log());
        }
        fs::create_dir(site.path("two")).unwrap();
    }
    let keeper = site.start();
    refresh(&keeper);
    keeper.delete_logs(DAY);
    assert!(!site.has_log());
}

/// S3 can have both when Spark was stopped while it renamed the log.
#[test]
fn a_log_stays_while_the_one_in_progress_is_there_too() {
    for folder in ["one", "two"] {
        let site = Site::with(Fake::with_url("s3a://host"));
        let left = site.path(folder).join("app.inprogress");
        write(&left, log().lines().next().unwrap());
        for _ in 0..2 {
            let keeper = site.start();
            refresh(&keeper);
            keeper.delete_logs(DAY);
            assert!(site.has_log());
            let told = site.told();
            let is_told = |text: &str| text.ends_with("/app.inprogress is there too");
            assert!(matches!(&told[..], [one] if is_told(one)), "{told:?}");
        }
        fs::remove_file(left).unwrap();
        let keeper = site.start();
        refresh(&keeper);
        keeper.delete_logs(DAY);
        assert!(!site.has_log() && has_job(&keeper));
    }
}

#[test]
fn a_job_stays_on_a_server_that_did_not_see_its_log_or_not_convert_it() {
    for is_on_disk in [true, false] {
        let site = Site::new();
        let store =
            if is_on_disk { Place::from(&site.path("store")) } else { site.base.join("store") };
        let start = || site.start_with(store.clone(), &Limits::default());
        fs::rename(site.path("one/app"), site.path("later")).unwrap();
        let (early, late) = (start(), start());
        refresh(&early);
        refresh(&late);
        fs::rename(site.path("later"), site.path("one/app")).unwrap();
        late.look().unwrap();
        let first = start();
        refresh(&first);
        first.delete_logs(DAY);
        assert!(!site.has_log());
        refresh(&early);
        late.look().unwrap();
        // On other storage this takes a request, so it is done now and then.
        assert!(has_job(&late) && (has_job(&early) || !is_on_disk));
    }
}

/// A server with other limits can make a history file with less from the same log.
#[test]
fn a_slower_server_does_not_replace_a_history_file_whose_log_can_go() {
    for in_between in [false, true] {
        let site = Site::new();
        let store = Place::from(&site.path("store"));
        let less = Limits { jobs: 0, ..Limits::default() };
        let (slow, fast) =
            (site.start_with(store.clone(), &less), site.start_with(store, &Limits::default()));
        slow.look().unwrap();
        // The fast one reads the files from the disk, as the storage waits for it.
        let file = site.path("store/app/app.shs");
        let first = Arc::new(Mutex::new(Vec::new()));
        if in_between {
            let folders = Folders::new(
                ["one", "two"].map(|name| (Place::from(&site.path(name)), name.into())).into(),
                None,
            );
            let into = Place::from(&site.path("store"));
            let limits = Limits::default();
            let fast =
                Keeper::new(folders.unwrap(), into, None, &limits, Default::default(), |_| {});
            let (fast, file, first) = (fast.unwrap(), file.clone(), first.clone());
            site.fake.before(move |_, asked| {
                let is_it = asked == "open /one/app";
                if is_it {
                    refresh(&fast);
                    // Somebody writes there, so not even now.
                    fast.delete_logs(DAY);
                    *first.lock().unwrap() = fs::read(&file).unwrap();
                }
                is_it
            });
        } else {
            refresh(&fast);
            *first.lock().unwrap() = fs::read(&file).unwrap();
        }
        slow.convert_all();
        assert!(!first.lock().unwrap().is_empty() && site.has_log());
        assert!(*first.lock().unwrap() == fs::read(&file).unwrap(), "{in_between}");
        assert!(has_job(&slow));
        slow.delete_logs(DAY);
        assert!(!site.has_log());
    }
}

#[test]
fn a_log_stays_when_its_history_file_is_replaced_while_it_is_checked() {
    let site = Site::new();
    let keeper = site.start();
    refresh(&keeper);
    // As if it was made from the same log by a server that knows no jobs.
    let less = log().replace("JobStart", "JabStart").replace("JobEnd", "JabEnd");
    let time = fs::metadata(site.path("one/app")).unwrap().modified().unwrap();
    for (text, store) in [(&less, "other"), (&log(), "third")] {
        write(&site.path("one/app"), text);
        let file = fs::File::options().append(true).open(site.path("one/app")).unwrap();
        file.set_modified(time).unwrap();
        refresh(&site.start_with(site.base.join(store), &Limits::default()));
    }
    let (from, to) = (site.path("other/app/app.shs"), site.path("store/app/app.shs"));
    site.fake.before(move |_, asked| {
        let is_it = asked == "open /one/app";
        if is_it {
            fs::copy(&from, &to).unwrap();
        }
        is_it
    });
    keeper.delete_logs(DAY);
    assert!(site.has_log());
    let keeper = site.start();
    refresh(&keeper);
    keeper.delete_logs(DAY);
    assert!(site.has_log());
    let told = site.told();
    assert!(
        matches!(&told[..], [one] if one.contains("1 jobs") && one.contains("0 jobs")),
        "{told:?}"
    );
}

/// Another server that converts the log, one of an older version, and our Spark plugin.
#[test]
fn a_log_stays_while_someone_else_writes_a_history_file() {
    for name in ["app.shs.0123456789abcdef.tmp", "app.shs.tmp", "index.shs", "part-0.shs"] {
        let site = Site::new();
        let store = Place::from(&site.path("store"));
        let start = || site.start_with(store.clone(), &Limits::default());
        refresh(&start());
        let other = site.path("store/app").join(name);
        fs::write(&other, "half").unwrap();
        let keeper = start();
        refresh(&keeper);
        keeper.delete_logs(DAY);
        assert!(site.has_log(), "{name}");
        // Mostly that is over soon.
        assert_eq!(site.told(), [""; 0]);
        fs::remove_file(other).unwrap();
        let keeper = start();
        refresh(&keeper);
        keeper.delete_logs(DAY);
        assert!(!site.has_log(), "{name}");
    }
}

/// Other storage says that a file is written when it is in memory.
#[test]
fn a_new_history_file_on_hdfs_is_not_trusted_yet() {
    let site = Site::with(Fake::with_url("hdfs://host"));
    let keeper = site.start();
    refresh(&keeper);
    keeper.delete_logs(DAY);
    assert!(site.has_log());
    assert_eq!(site.told(), [""; 0]);
}

#[test]
fn a_log_that_nobody_may_delete_is_not_read_all_the_time() {
    let site = Site::new();
    let keeper = site.start();
    refresh(&keeper);
    site.fail("remove ", ErrorKind::PermissionDenied);
    keeper.delete_logs(DAY);
    assert!(site.has_log());
    site.fake.asked.lock().unwrap().clear();
    keeper.delete_logs(DAY);
    assert_eq!(*site.fake.asked.lock().unwrap(), [""; 0]);
}

#[test]
fn a_job_stays_when_only_a_part_of_its_log_could_be_deleted() {
    let site = Site::new();
    fs::remove_file(site.path("one/app")).unwrap();
    fs::create_dir(site.path("one/eventlog_v2_app")).unwrap();
    write(&site.path("one/eventlog_v2_app/appstatus_app"), "");
    write(&site.path("one/eventlog_v2_app/events_1_app"), &log());
    let keeper = site.start();
    refresh(&keeper);
    site.fail("remove /one/eventlog_v2_app/events_1", ErrorKind::PermissionDenied);
    keeper.delete_logs(DAY);
    let told = site.told();
    assert!(matches!(&told[..], [one] if one.contains("is no log any more, but")), "{told:?}");
    assert!(!site.path("one/eventlog_v2_app/appstatus_app").exists());
    for keeper in [&keeper, &site.start()] {
        for _ in 0..2 {
            refresh(keeper);
            assert!(has_job(keeper));
            keeper.delete_logs(DAY);
        }
    }
}

/// Such as after an unpacked archive.
#[test]
fn a_log_without_a_time_stays() {
    let site = Site::new();
    let file = fs::File::options().append(true).open(site.path("one/app")).unwrap();
    file.set_modified(SystemTime::UNIX_EPOCH).unwrap();
    let keeper = site.start();
    refresh(&keeper);
    keeper.delete_logs(DAY);
    assert!(site.has_log());
    let told = site.told();
    assert!(matches!(&told[..], [one] if one.contains("when it last changed")), "{told:?}");
}

#[test]
fn a_damaged_file_that_is_all_that_is_left_is_told_once() {
    let site = Site::new();
    let keeper = site.start();
    refresh(&keeper);
    keeper.delete_logs(DAY);
    assert_eq!(site.told().len(), 1);
    let file = fs::read_dir(site.path("store/app")).unwrap().next().unwrap().unwrap().path();
    let bytes = fs::read(&file).unwrap();
    fs::write(&file, &bytes[..bytes.len() - 1]).unwrap();
    let keeper = site.start();
    refresh(&keeper);
    refresh(&keeper);
    let told = site.told();
    assert!(matches!(&told[..], [one] if one.starts_with("skipped app: ")), "{told:?}");
}

/// With so many jobs, and a time for this run of the application.
fn log_of(start: i64, jobs: usize) -> String {
    let full = log().replacen("\"Timestamp\":1,", &format!("\"Timestamp\":{start},"), 1);
    let lines: Vec<_> = full.lines().collect();
    let all = (0..jobs).flat_map(|job| {
        lines[1..3]
            .iter()
            .map(move |line| line.replace("\"Job ID\":0", &format!("\"Job ID\":{job}")))
    });
    let start = std::iter::once(lines[0].to_owned());
    start.chain(all).chain([lines[3].to_owned()]).map(|line| line + "\n").collect()
}

fn jobs(keeper: &Keeper) -> usize {
    let answer = shs_api::get(&keeper.library(), "/api/v1/applications/app/jobs", "");
    assert_eq!(answer.status, 200);
    String::from_utf8(answer.body).unwrap().matches("\"jobId\"").count()
}

/// Such as of another cluster that started it in the same second, or of a client that uses an ID again.
#[test]
fn another_log_with_the_name_of_a_deleted_one_replaces_nothing_and_stays() {
    for store in ["fake", "disk"] {
        let site = Site::new();
        let store =
            if store == "disk" { (&site.path("store")).into() } else { site.base.join("store") };
        write(&site.path("one/app"), &log_of(1, 5));
        let keeper = site.start_with(store.clone(), &Limits::default());
        refresh(&keeper);
        keeper.delete_logs(DAY);
        assert!(!site.has_log());
        refresh(&keeper);
        site.told();
        let other = site.path("two/app");
        write(&other, &log_of(900, 3));
        for keeper in [&keeper, &site.start_with(store.clone(), &Limits::default())] {
            for _ in 0..2 {
                refresh(keeper);
                keeper.delete_logs(DAY);
                assert!(other.exists() && jobs(keeper) == 5);
            }
            let told = site.told();
            assert!(
                matches!(&told[..], [one] if one.contains("all that is left of a deleted log")),
                "{told:?}"
            );
            let kept = store.join("app").join(&*files(&site.path("store/app"))[0]);
            assert!(told[0].contains(&format!("Move {kept} to another place")), "{told:?}");
        }
    }
}

/// Spark can compact a log after its end, and someone can have a copy that is not whole.
#[test]
fn a_log_with_fewer_jobs_does_not_replace_a_file_with_more_and_stays() {
    let site = Site::new();
    write(&site.path("one/app"), &log_of(1, 5));
    let keeper = site.start();
    refresh(&keeper);
    fs::write(site.path("one/app"), log_of(1, 3)).unwrap();
    for keeper in [&keeper, &site.start()] {
        refresh(keeper);
        keeper.delete_logs(Duration::ZERO);
        assert!(site.has_log() && jobs(keeper) == 5);
        let told = site.told();
        assert!(matches!(&told[..], [one] if one.contains("lacks jobs")), "{told:?}");
    }
    // One with more is fine.
    fs::write(site.path("one/app"), log_of(1, 6)).unwrap();
    refresh(&keeper);
    keeper.delete_logs(Duration::ZERO);
    assert!(!site.has_log() && jobs(&keeper) == 6);
}

/// It can be paused for any time before it sends its file, and the storage can take long.
#[test]
fn a_file_that_a_slow_server_writes_after_the_log_is_gone_hides_no_job() {
    let site = Site::new();
    let slow = site.start();
    slow.look().unwrap();
    let (dir, late) = (site.path(""), Arc::new(Mutex::new(false)));
    let is_late = late.clone();
    site.fake.before(move |_, asked| {
        let is_it = asked == "put /store/app/app.shs";
        if is_it {
            write(&dir.join("one/app"), &log_of(1, 5));
            let logs = Folders::one((&dir.join("one")).into()).unwrap();
            let store = (&dir.join("store")).into();
            let limits = Limits::default();
            let fast = Keeper::new(logs, store, None, &limits, Default::default(), |_| {}).unwrap();
            refresh(&fast);
            fast.delete_logs(DAY);
            *is_late.lock().unwrap() = !dir.join("one/app").exists();
        }
        is_it
    });
    slow.convert_all();
    assert!(*late.lock().unwrap());
    assert!(site.path("store/app/app.shs").exists());
    for keeper in [&slow, &site.start()] {
        refresh(keeper);
        assert_eq!(jobs(keeper), 5);
    }
}

#[test]
fn a_log_is_converted_again_when_another_server_put_an_older_state_in_place() {
    let site = Site::new();
    let keeper = site.start();
    refresh(&keeper);
    let (file, older) = (site.path("store/app/app.shs"), site.path("older"));
    fs::copy(&file, &older).unwrap();
    fs::write(site.path("one/app"), log_of(1, 5)).unwrap();
    refresh(&keeper);
    fs::copy(&older, &file).unwrap();
    keeper.delete_logs(Duration::ZERO);
    assert!(site.has_log());
    refresh(&keeper);
    keeper.delete_logs(Duration::ZERO);
    assert!(!site.has_log() && jobs(&keeper) == 5);
}

#[test]
fn what_a_killed_server_left_long_ago_keeps_no_log() {
    let set_time = |path: &Path, time| {
        fs::File::options().append(true).open(path).unwrap().set_modified(time).unwrap();
    };
    let hour = Duration::from_secs(3600);
    let (now, name) = (SystemTime::now(), "app.shs.0123456789abcdef.tmp");
    // The clock of a disk can be wrong.
    for (is_on_disk, time) in [(false, now - 2 * DAY), (true, now + hour), (true, now - hour)] {
        let site = Site::new();
        let store =
            if is_on_disk { Place::from(&site.path("store")) } else { site.base.join("store") };
        let keeper = site.start_with(store, &Limits::default());
        refresh(&keeper);
        let left = site.path("store/app").join(name);
        fs::write(&left, "half").unwrap();
        set_time(&left, time);
        keeper.delete_logs(DAY);
        assert!(!site.has_log() && !left.exists());
    }
}

#[test]
fn the_rest_of_a_log_is_deleted_later_and_no_other_one() {
    let site = Site::new();
    fs::remove_file(site.path("one/app")).unwrap();
    let folder = site.path("one/eventlog_v2_app");
    fs::create_dir(&folder).unwrap();
    let text = log();
    let (first, second) = text.split_at(text.find("{\"Event\":\"SparkListenerJobEnd").unwrap());
    write(&folder.join("appstatus_app"), "");
    write(&folder.join("events_1_app"), first);
    write(&folder.join("events_2_app"), second);
    let time = SystemTime::now() - DAY;
    let last = fs::File::options().append(true).open(folder.join("events_2_app")).unwrap();
    last.set_modified(time).unwrap();
    let keeper = site.start();
    refresh(&keeper);
    site.fail("remove /one/eventlog_v2_app/events_2", ErrorKind::PermissionDenied);
    keeper.delete_logs(Duration::ZERO);
    assert!(folder.join("events_2_app").exists() && !folder.join("events_1_app").exists());
    site.fail("", ErrorKind::Other);
    // It could be the start of a new log.
    write(&folder.join("events_2_app"), second);
    let keeper = site.start();
    refresh(&keeper);
    keeper.delete_logs(Duration::ZERO);
    assert!(folder.join("events_2_app").exists());
    let last = fs::File::options().append(true).open(folder.join("events_2_app")).unwrap();
    last.set_modified(time).unwrap();
    let keeper = site.start();
    refresh(&keeper);
    keeper.delete_logs(Duration::ZERO);
    assert!(!folder.exists() && has_job(&keeper));
}

#[test]
fn it_is_told_once_that_a_missing_folder_keeps_all_logs() {
    let site = Site::new();
    fs::remove_dir(site.path("two")).unwrap();
    let keeper = site.start();
    refresh(&keeper);
    for _ in 0..2 {
        keeper.look().unwrap();
        keeper.delete_logs(DAY);
    }
    let told = site.told();
    let count =
        told.iter().filter(|text| text.starts_with("no event log is deleted until")).count();
    assert!(count == 1 && site.has_log(), "{told:?}");
}

/// On other storage, names that are no text can become the same.
#[test]
fn of_two_logs_with_the_same_name_there_one_stays() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    let site = Site::new();
    let logs = tempfile::tempdir().unwrap();
    let store = site.base.join("store");
    let start = || {
        let (folders, limits) = (Folders::one(logs.path().into()).unwrap(), Limits::default());
        Keeper::new(folders, store.clone(), None, &limits, Default::default(), |_| {}).unwrap()
    };
    let path = |name: &[u8]| logs.path().join(OsStr::from_bytes(name));
    write(&path(b"a\xff"), &log_of(1, 5));
    write(&path(b"a\xfe"), &log_of(900, 3).replace("\"App ID\":\"app\"", "\"App ID\":\"other\""));
    for _ in 0..3 {
        let keeper = start();
        refresh(&keeper);
        keeper.delete_logs(DAY);
    }
    assert_eq!(fs::read_dir(&logs).unwrap().count(), 1);
}

/// The names, in their order.
fn files(dir: &Path) -> Vec<String> {
    let names = fs::read_dir(dir).unwrap().map(|file| file.unwrap().file_name());
    let mut names: Vec<_> = names.map(|name| name.into_string().unwrap()).collect();
    names.sort();
    names
}

/// Such as a log of another user in a folder where only they can delete it.
#[test]
fn a_log_that_nobody_may_delete_can_still_change() {
    for on_disk in [false, true] {
        let site = Site::new();
        let store =
            if on_disk { Place::from(&site.path("store")) } else { site.base.join("store") };
        let keeper = site.start_with(store, &Limits::default());
        refresh(&keeper);
        site.fail("remove /one/app", ErrorKind::PermissionDenied);
        keeper.delete_logs(DAY);
        assert!(site.has_log() && has_job(&keeper));
        assert_eq!(files(&site.path("store/app")), ["app.shs"]);
        write(&site.path("one/app"), &log_of(900, 3));
        site.told();
        refresh(&keeper);
        assert_eq!(jobs(&keeper), 3);
        assert_eq!(site.told(), [""; 0]);
        site.fail("", ErrorKind::Other);
        keeper.delete_logs(Duration::ZERO);
        refresh(&keeper);
        assert!(!site.has_log() && jobs(&keeper) == 3);
        assert_eq!(files(&site.path("store/app")).len(), 1);
    }
}

#[test]
fn the_copy_stays_when_the_log_may_still_go_or_app_shs_is_not_sure() {
    let less = |site: &Site| {
        write(&site.path("one/app"), &log_of(1, 0));
        let log = fs::File::options().append(true).open(site.path("one/app")).unwrap();
        log.set_modified(SystemTime::now() - DAY).unwrap();
    };
    type Change = fn(&Path);
    let cases: [(&str, ErrorKind, Change); 6] = [
        ("no answer", ErrorKind::TimedOut, |_| {}),
        ("some error", ErrorKind::Other, |_| {}),
        ("gone", ErrorKind::PermissionDenied, |app| fs::remove_file(app).unwrap()),
        ("damaged", ErrorKind::PermissionDenied, |app| {
            let mut bytes = fs::read(app).unwrap();
            bytes[8] ^= 1;
            fs::write(app, bytes).unwrap();
        }),
        ("replaced", ErrorKind::PermissionDenied, |app| {
            fs::copy(app.ancestors().nth(3).unwrap().join("other/app/app.shs"), app).unwrap();
        }),
        ("another log", ErrorKind::PermissionDenied, |_| {}),
    ];
    for (name, kind, change) in cases {
        let site = Site::new();
        less(&site);
        refresh(&site.start_with((&site.path("other")).into(), &Limits::default()));
        write(&site.path("one/app"), &log());
        let keeper = site.start_with((&site.path("store")).into(), &Limits::default());
        refresh(&keeper);
        site.fail("remove /one/app", kind);
        let log = site.path("one/app");
        site.fake.before(move |dir, asked| {
            let is_it = asked == "remove /one/app";
            if is_it {
                change(&dir.join("store/app/app.shs"));
                if name == "another log" {
                    write(&log, "other");
                }
            }
            is_it
        });
        keeper.delete_logs(DAY);
        assert!(site.has_log() && has_job(&keeper), "{name}");
        let kept = files(&site.path("store/app"));
        assert_eq!(kept.iter().filter(|name| name.starts_with("kept-")).count(), 1, "{name}");
        // So the job stays when the log goes after all, whatever comes then.
        less(&site);
        refresh(&keeper);
        assert_eq!(jobs(&keeper), 1, "{name}");
    }
}

/// The other one takes it back when it can't delete the log.
#[test]
fn a_server_does_not_count_on_the_copy_of_another_one() {
    let site = Site::new();
    let (first, second) = (site.start(), site.start());
    refresh(&first);
    refresh(&second);
    site.fail("remove /one/app", ErrorKind::TimedOut);
    first.delete_logs(DAY);
    let copy = files(&site.path("store/app")).pop().unwrap();
    assert!(copy.starts_with("kept-"));
    site.fail("", ErrorKind::Other);
    site.fake.before(move |dir, asked| {
        let is_it = asked == "remove /one/app";
        if is_it {
            fs::remove_file(dir.join("store/app").join(&copy)).unwrap();
        }
        is_it
    });
    second.delete_logs(DAY);
    assert!(!site.has_log());
    assert_eq!(files(&site.path("store/app")).len(), 1);
    assert_eq!(jobs(&site.start_and_refresh()), 1);
}

/// It can be damaged in a part that is only read for some pages.
#[test]
fn another_file_counts_when_the_kept_one_is_damaged() {
    for on_disk in [false, true] {
        let site = Site::new();
        let store =
            if on_disk { Place::from(&site.path("store")) } else { site.base.join("store") };
        let start = || {
            let keeper = site.start_with(store.clone(), &Limits::default());
            refresh(&keeper);
            keeper
        };
        let keeper = start();
        let (app, spare) = (site.path("store/app/app.shs"), site.path("spare"));
        fs::copy(&app, &spare).unwrap();
        keeper.delete_logs(DAY);
        fs::copy(&spare, &app).unwrap();
        site.told();
        let kept = files(&site.path("store/app")).pop().unwrap();
        let path = site.path("store/app").join(&kept);
        let whole = fs::read(&path).unwrap();
        let file = Reader::open_file(path.clone()).unwrap();
        let block = file.read(BlockKind::Jobs, 0, 0).unwrap().unwrap();
        let at = whole.windows(block.len()).position(|part| part == block).unwrap();
        for at in [at, whole.len() - 13] {
            let mut bytes = whole.clone();
            bytes[at] ^= 1;
            fs::write(&path, bytes).unwrap();
            let keeper = start();
            let used = keeper.library();
            let is_ok =
                |library| shs_api::get(library, "/api/v1/applications/app/jobs", "").status == 200;
            assert!(is_ok(&used) || keeper.renew(&used, "app", None));
            assert!(is_ok(&keeper.library()));
            let told = site.told();
            let is_told =
                |text: &str| text.contains("app.shs counts now, as ") && text.contains(&kept);
            assert!(matches!(&told[..], [one] if is_told(one)), "{told:?}");
        }
        // It can still be all that is left of the first log.
        write(&site.path("one/app"), &log_of(900, 3));
        assert_eq!(jobs(&start()), 1);
        assert!(site.told().iter().any(|text| text.contains(&format!("{kept} to another place"))));
    }
}

/// A disk on the network can give this error for a moment.
#[test]
fn a_job_without_its_log_is_tried_again_after_an_error() {
    let site = Site::new();
    let keeper = site.start();
    refresh(&keeper);
    keeper.delete_logs(DAY);
    for code in [5, 24] {
        let is_it = |asked: &str| asked == "list /store/app";
        let error = move || std::io::Error::from_raw_os_error(code);
        site.fake.fail(move |asked| is_it(asked).then(error));
        let keeper = site.start();
        keeper.look().unwrap();
        assert!(!has_job(&keeper));
        site.fail("", ErrorKind::Other);
        keeper.look().unwrap();
        assert!(has_job(&keeper), "{code}");
    }
}
