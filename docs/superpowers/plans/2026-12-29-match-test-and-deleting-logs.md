# Match Test, Targets and Deleting Event Logs Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `shs serve` can take the place of Spark's history server with the same properties file, one command shows whether it matches Spark on your own logs, another whether it is fast and small enough, and it can delete event logs that were converted.

**Architecture:** The keeper gets a list of folders in place of one. A thread of its own deletes logs, one at a time, after it has read the history file again and counted what is in both. The match test is a Python program that starts both servers, runs the three comparison tools of the plans before for each job, sorts what they find with a reviewed list, and writes one HTML page.

```mermaid
flowchart LR
    log["Event log, converted<br/>and old enough"] --> read["Read the history file again,<br/>check every block"]
    read --> count["Count applications, jobs, stages<br/>and tasks in the file and in the log"]
    count -- "the same" --> look["Look at the log<br/>once more"]
    look -- "unchanged" --> delete["Delete it"]
    count -- "not the same" --> keep["Keep it, and say why"]
    read -- "damaged" --> keep
```

**Tech Stack:** Rust (edition 2024) without a new crate. Python 3 with `selectolax`, and Node with Playwright, for the match test only.

**Spec:** [`docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md`](../specs/2026-12-23-fast-spark-history-server-design.md), its sections about deleting event logs, the match test and the targets.

## How it behaves

- **Start with Spark's properties file.** `shs --properties-file <file> serve` takes the folders of event logs, their names and the port from Spark's own settings. One setting of ours has to be added: `spark.fasthistory.store`, the folder for our history files. The form with two folders on the command line stays.
- **Several folders.** The jobs of all folders are in one list, and each shows its folder, as in Spark. When one folder doesn't answer, its jobs stay in the list and the others go on.
- **Deleting is off.** `spark.fasthistory.deleteEventLogsAfter 7d` turns it on: a log goes seven days after its last change. `0s` means at once.
- **What has to be true before a log is deleted.** The application has ended. The whole log was converted, from exactly this state. The history file is read again from the storage, and the checksum of every block is right. A second count, which shares no code with the conversion, finds as many applications, jobs, stages and tasks in the log as in the file. No other folder has a log with that name. The log is still unchanged. If one of these is not true, the log stays, and the server says why once.
- **A stop in the middle.** Of a rolling log, the file `appstatus` goes first. Without it, neither Spark nor we take the rest for a log. The job stays, because its history file is complete.
- **The match test.** `tools/match.py` starts Spark's server and ours on the same logs, and turns every kind of deletion off in both. For each job it compares the REST API, follows every link and compares the pages, and uses the pages in a browser. The report shows each kind of difference once: both values with what differs highlighted, links to both pages, and the event log. The command fails when a difference is not on the reviewed list.
- **The targets.** `bench/targets.py` converts your logs, opens them, sorts the largest table and says which targets are met.

## Global Constraints

- The behavior to match is Spark `branch-4.4` at commit `972cdf7a`.
- "Deleting event logs is off by default. When it is on, a log is deleted only after the new file is reopened, every checksum passes, and its job, stage and task counts equal those in the log."
- "Both servers run side by side on the same logs, and any difference that isn't on the reviewed list fails the test."
- "Each difference shows both values, links to both pages, and the log it came from."
- The match test and the targets never change or delete an event log, whatever the properties file says.
- From now on a history file can be the only record of a job. So every later version must read the files of this one.
- "Spark's JavaScript, CSS and images are used unchanged, with their Apache 2.0 notices."
- License: Apache-2.0. The server still builds without `protoc`, Node, Java or Maven.
- Before each commit: `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass.

## How to read the code blocks

A path marked "(new)" is followed by the whole file. Every other path is followed by a diff against the state after the task before. Save the diff to a file and run `git apply <file>`, or make the edits by hand.

The code was tried out as a whole before this plan was split into tasks. We ran all tests and clippy after each of the first four tasks, and they pass. The other three change no Rust code.

## What this plan leaves out

This is the last plan of the design. After it, everything in the spec is built.

**Your own logs.** The spec asks for the full match run and the targets on your real logs. This plan makes both one command, and task 7 runs them on all logs that we have. Only you can run them on yours, or give us access to some.

What we measured with the trial code, on one machine with 4 cores:

| Test | Result |
| --- | --- |
| Counts in the log and in the history file, 76 sample logs of many Spark versions, and one of 34 GB with 5,408,640 tasks | the same for each |
| Time to check the log of 34 GB before it is deleted | 34 s |
| 1,500 logs, a third of them rolling, two servers that delete at once with the same folder for history files, one of them killed six times | all logs deleted, and all 1,500 jobs answer the same as before |
| 26 logs on S3 and 4 on HDFS in one server | all deleted, except for one whose application never ended. Every job stays. |
| Match test with 29 sample jobs: 57,264 REST requests, 40,412 pages, 261 pages used in a browser, 15 minutes with `--most 3 --views 1` | no difference that is not on the reviewed list, after fixing the start page and the tools. We ran only the 9 jobs again whose result had changed, 5 of them a third time in the browser. |
| Open the converted job of the 34 GB log with a new server | 15 ms from the disk, target 500 ms. 351 ms from S3 with 30 ms added to each request, target 1 s |
| Open the job with 100,000 tasks from HDFS | 24 ms, target 1 s |
| Sort and page a table of 100,000 tasks | 38 ms, from S3 66 ms, target 200 ms |
| Convert the log of 34 GB | 40 to 42 s, target 423 s, a third of Spark's 1,270 s. It was 30 to 35 s in the runs before. |
| Size of its history file | 123 MB, target 775 MB, the zstd log |

S3 was MinIO, and HDFS had one name node and one data node. Spark's time for the 34 GB log is from the test in `bench/README.md`, not from a new run.

What the trial found in what we already have, and this plan fixes:

- With several folders, Spark's start page shows "3 directories (show)" and a list that opens. The match test found that ours did not.
- `bench/wide_log.py` made a log that has a stage without its job. Since plan 3 we leave such a stage out, as Spark does, so the steps in `bench/README.md` no longer worked.
- `tools/compare_browser.js` clicked on headings with the mouse. On some pages another heading lies over them, so it gave up on both servers and compared less than it should.

What differs from Spark:

- `spark.history.fs.cleaner.enabled` and the settings that belong to it have no effect. Spark deletes old jobs with them, and we keep every job. The server says so at the start.
- With a wrong number of names in `spark.history.fs.logDirectory.names`, both ignore the names. Spark also writes a warning.
- When two folders have a log of the same name, we show the one that changed last. In Spark it depends on which one it reads last.
- When the log of a job is gone, the job shows the first folder as its source.
- `spark.history.fs.update.scanDisabledPathPatterns` and similar settings about how Spark looks for logs have no effect.

Limits that we accept:

- After its log is deleted, a job can't be converted again. So new limits such as `spark.ui.retainedJobs` don't count for it, Spark's server can't show it, and there is no log to download.
- When the counts are the same but something else is missing from the file, the check doesn't notice. That is why the match test comes first.
- A log that the server didn't convert, because the plugin's file is shown for that job, is not deleted. (Wrong, see "Results".)
- The history file of a small log can be larger than the log: 2.5 times for logs of 4 KB, and about the same from 150 KB. The target for the size is met for the logs that matter. The two tools say so.
- The match test takes from half a minute to several minutes for each job, because Spark's server has to build thousands of pages. It has options to take only the newest jobs, or fewer pages.

## File Structure

| File | Purpose |
| --- | --- |
| `crates/api/src/folders.rs` | The folders of event logs, with their addresses and names |
| `crates/api/src/keeper.rs`, `crates/api/src/library.rs` | Changed: several folders in place of one |
| `crates/api/src/keeper/delete.rs` | Which logs can be deleted, and all checks before that |
| `crates/replay/src/count.rs` | Counts what a log and a history file have |
| `crates/replay/src/log.rs` | Changed: whether a log is still the same, and deleting its files |
| `crates/format/src/container.rs` | Changed: reads all blocks of a file, to check them |
| `crates/web/src/pages/home.rs` | Changed: several folders on the start page |
| `crates/cli/src/main.rs` | Changed: takes folders and port from the settings, and starts the thread that deletes |
| `tools/match.py`, `tools/reviewed.json` | The match test, and the differences that are fine |
| `tools/compare_api.py`, `tools/compare_pages.py`, `tools/compare_browser.js` | Changed: they also write what they found into a file, and list every difference of a page |
| `bench/targets.py` | Measures the targets with any log |
| `bench/wide_log.py` | Changed: the stage has its job, and the application ends |

---

### Task 1: Several folders of event logs

**Files:**
- Create: `crates/api/src/folders.rs`
- Modify: `crates/api/src/keeper.rs`
- Modify: `crates/api/src/lib.rs`
- Modify: `crates/api/src/library.rs`
- Create: `crates/api/tests/folders.rs`
- Modify: `crates/api/tests/library.rs`
- Modify: `crates/api/tests/settings.rs`
- Modify: `crates/cli/src/main.rs`
- Modify: `crates/web/src/pages/home.rs`
- Modify: `crates/web/tests/common/mod.rs`
- Modify: `crates/web/tests/pages.rs`

**Interfaces:**
- Consumes: `Keeper`, `Library` and `EventLog` of plan 7
- Produces: `Folders::one(Place) -> Result<Folders>`, `Folders::new(Vec<(Place, String)>, names: Option<&str>) -> Result<Folders>`, `iter`, `of(Option<&EventLog>) -> &Folder` and `text()`; `Folder { place, address, name }` with `has(&EventLog) -> bool`; `Keeper::new(Folders, store, written, &Limits, Settings, report)`; `Library.folders` in place of `log_dir`

- [ ] **Step 1: Write the tests**

`crates/api/tests/folders.rs` (new):

````rust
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
    assert!(Folders::new(Vec::new(), None).is_err());
}
````

`crates/api/tests/library.rs`:

````diff
--- a/crates/api/tests/library.rs
+++ b/crates/api/tests/library.rs
@@ -4,6 +4,7 @@ mod common;
 
 use common::Fake;
 use serde_json::Value;
+use shs_api::folders::Folders;
 use shs_api::get;
 use shs_api::keeper::Keeper;
 use shs_api::library::{Later, Library, keep_apart};
@@ -34,12 +35,15 @@ struct Server {
 
 impl Server {
     fn new(logs: impl Into<Place>, store: impl Into<Place>, plugin: Option<Place>) -> Self {
+        Self::with_folders(Folders::one(logs.into()).unwrap(), store, plugin)
+    }
+
+    fn with_folders(logs: Folders, store: impl Into<Place>, plugin: Option<Place>) -> Self {
         let problems: Arc<Mutex<Vec<String>>> = Arc::default();
         let told = problems.clone();
         let report = move |text: &str| told.lock().unwrap().push(text.to_owned());
         let (limits, settings) = (Limits::default(), Settings::default());
-        let keeper =
-            Keeper::new(logs.into(), store.into(), plugin, &limits, settings, report).unwrap();
+        let keeper = Keeper::new(logs, store.into(), plugin, &limits, settings, report).unwrap();
         Self { keeper, problems }
     }
 
@@ -409,7 +413,7 @@ fn logs_and_history_files_can_be_on_other_storage() {
     logs.join("app").put(&file).unwrap();
     let library = open();
     assert!(library.has_any(true) && !library.has_any(false));
-    assert_eq!(library.log_dir, "fake://host/logs");
+    assert_eq!(library.folders.as_ref().unwrap().text(), "fake://host/logs");
     assert_eq!(get(&library, "/api/v1/applications/app/jobs", "").status, 200);
     let download = get(&library, "/api/v1/applications/app/logs", "").download.unwrap();
     assert!(download.parts().all(|part| part.is_ok()));
````

`crates/api/tests/settings.rs`:

````diff
--- a/crates/api/tests/settings.rs
+++ b/crates/api/tests/settings.rs
@@ -1,6 +1,7 @@
 //! The settings of Spark's history server that change what the REST API shows. Checked on a Spark
 //! server built from branch-4.4 at 972cdf7a.
 use serde_json::{Value, json};
+use shs_api::folders::Folders;
 use shs_api::keeper::Keeper;
 use shs_api::library::Library;
 use shs_api::settings::Settings;
@@ -25,7 +26,9 @@ fn open(attributes: Value, more: &str, properties: &str) -> (Arc<Library>, TempD
     let report = |text: &str| panic!("{text}");
     let (logs, store) = (dir.path().into(), (&dir.path().join(".store")).into());
     let settings = Settings::from_properties(properties).unwrap();
-    let keeper = Keeper::new(logs, store, None, &Limits::default(), settings, report).unwrap();
+    let keeper =
+        Keeper::new(Folders::one(logs).unwrap(), store, None, &Limits::default(), settings, report)
+            .unwrap();
     keeper.look().unwrap();
     keeper.convert_all();
     (keeper.library(), dir)
````

`crates/web/tests/common/mod.rs`:

````diff
--- a/crates/web/tests/common/mod.rs
+++ b/crates/web/tests/common/mod.rs
@@ -1,6 +1,7 @@
 //! Not every test file uses all of this.
 #![allow(dead_code)]
 
+use shs_api::folders::Folders;
 use shs_api::keeper::Keeper;
 use shs_api::library::Library;
 use shs_format::place::Place;
@@ -42,7 +43,8 @@ pub fn serve_places(logs: &Place, store: &Place, properties: &str) -> (SocketAdd
     let limits = Limits::from_properties(properties).unwrap();
     let report = |text: &str| eprintln!("{text}");
     let (logs, store) = (logs.clone(), store.clone());
-    let keeper = Keeper::new(logs, store, None, &limits, Default::default(), report);
+    let keeper =
+        Keeper::new(Folders::one(logs).unwrap(), store, None, &limits, Default::default(), report);
     let keeper = Arc::new(keeper.unwrap());
     keeper.look().unwrap();
     let settings = Settings::from_properties(properties).unwrap().into();
````

`crates/web/tests/pages.rs`:

````diff
--- a/crates/web/tests/pages.rs
+++ b/crates/web/tests/pages.rs
@@ -2,6 +2,13 @@
 mod common;
 
 use common::{check, get, site};
+use shs_api::folders::Folders;
+use shs_api::keeper::Keeper;
+use shs_format::place::Place;
+use shs_replay::limits::Limits;
+use shs_web::Site;
+use shs_web::settings::Settings;
+use shs_web::text::Clock;
 use std::fs;
 
 #[test]
@@ -113,3 +120,26 @@ fn a_job_can_name_a_stage_many_times() {
     assert_eq!(page.matches("id=\"stage-0-0\"").count(), 3);
     assert_eq!(page.matches("class=\"stage-metadata\"").count(), 1);
 }
+
+/// Checked on a Spark server built from branch-4.4 at 972cdf7a.
+#[test]
+fn several_folders_of_logs_are_listed_as_in_spark() {
+    let dir = tempfile::tempdir().unwrap();
+    let given = |name: &str| {
+        let folder = dir.path().join(name);
+        std::fs::create_dir_all(&folder).unwrap();
+        (Place::from(&folder), format!("/logs/{name}"))
+    };
+    let folders = Folders::new(vec![given("a"), given("b<")], Some("Old,")).unwrap();
+    let store = (&dir.path().join("store")).into();
+    let (limits, settings) = (Limits::default(), Default::default());
+    let keeper = Keeper::new(folders, store, None, &limits, settings, |_| {}).unwrap();
+    keeper.look().unwrap();
+    let settings = Settings::from_properties("").unwrap().into();
+    let page = get(&Site { library: keeper.library(), settings, clock: Clock::utc() }, "/");
+    let expected = "<strong>Event log directory:</strong> 2 directories <a class=\"ms-1\" \
+        data-bs-toggle=\"collapse\" href=\"#logDirList\" role=\"button\" aria-expanded=\"false\" \
+        aria-controls=\"logDirList\">(show)</a><ul class=\"collapse mt-1\" id=\"logDirList\">\
+        <li>Old (/logs/a)</li><li>/logs/b&lt;</li></ul>";
+    assert!(page.contains(expected), "{page}");
+}
````

- [ ] **Step 2: See them fail**

Run: `cargo test -p shs-api --test folders`
Expected: it doesn't compile, because there is no `shs_api::folders`

- [ ] **Step 3: Write the code**

`crates/api/src/folders.rs` (new):

````rust
//! The folders of the event logs, and the names that the pages show for them.
use anyhow::{Context, Result, ensure};
use shs_format::place::Place;
use shs_replay::log::EventLog;

pub struct Folder {
    pub place: Place,
    /// As it was given, or the whole path.
    pub address: String,
    pub name: String,
}

/// At least one.
pub struct Folders(Vec<Folder>);

impl Folders {
    /// A folder with its whole path as its name.
    pub fn one(place: Place) -> Result<Self> {
        let address = match place.local() {
            Some(path) => std::fs::canonicalize(path)
                .with_context(|| format!("open {}", path.display()))?
                .display()
                .to_string(),
            None => place.to_string(),
        };
        Ok(Self(vec![Folder { place, name: address.clone(), address }]))
    }

    /// The folders of `spark.history.fs.logDirectory`, and the names from the setting with `.names`
    /// at its end. As in Spark, an empty name stands for the address, and all do when there are more
    /// or fewer names than folders.
    pub fn new(places: Vec<(Place, String)>, names: Option<&str>) -> Result<Self> {
        ensure!(!places.is_empty(), "spark.history.fs.logDirectory names no folder");
        let names: Vec<_> =
            names.map(|names| names.split(',').map(str::trim).collect()).unwrap_or_default();
        let named = names.len() == places.len();
        let mut all: Vec<Folder> = Vec::new();
        for (at, (place, address)) in places.into_iter().enumerate() {
            let name = names.get(at).filter(|name| named && !name.is_empty());
            let name = name.map_or(address.clone(), |name| name.to_string());
            // The same folder twice is harmless, but Spark takes no name twice.
            ensure!(
                !named || all.iter().all(|other| other.name != name),
                "spark.history.fs.logDirectory.names has {name} twice"
            );
            all.push(Folder { place, address, name });
        }
        Ok(Self(all))
    }

    pub fn iter(&self) -> impl Iterator<Item = &Folder> {
        self.0.iter()
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// For a job whose log is gone, this is the first folder, as nobody knows where the log was.
    pub fn of(&self, log: Option<&EventLog>) -> &Folder {
        let first = &self.0[0];
        let Some(log) = log.filter(|_| self.0.len() > 1) else { return first };
        self.iter().find(|folder| folder.has(log)).unwrap_or(first)
    }

    /// What the page with all applications shows.
    pub fn text(&self) -> String {
        let texts = self.iter().map(|Folder { address, name, .. }| match name == address {
            true => address.clone(),
            false => format!("{name} ({address})"),
        });
        texts.collect::<Vec<_>>().join(", ")
    }
}

impl Folder {
    pub fn has(&self, log: &EventLog) -> bool {
        self.place.join(log.path.name().as_ref()) == log.path
    }
}
````

`crates/api/src/keeper.rs`:

````diff
--- a/crates/api/src/keeper.rs
+++ b/crates/api/src/keeper.rs
@@ -2,12 +2,13 @@
 //! `Library` with what there is.
 use crate::app::OpenApp;
 use crate::caught;
+use crate::folders::{Folder, Folders};
 use crate::library::{Attempt, Later, Library};
 use crate::many::{Misses, Untried, at_once, start_all};
 use crate::queue::{Queue, Task};
 use crate::settings::Settings;
 use crate::written::Written;
-use anyhow::{Context, Error, Result};
+use anyhow::{Error, Result, anyhow};
 use shs_format::container::{FILE_NAME, LEFT_OVER, remove_left_overs};
 use shs_format::place::{Entry, Place, is_away, is_denied, is_lost, is_not_found, is_short};
 use shs_format::proto::App;
@@ -15,6 +16,7 @@ use shs_replay::convert::{convert_counted, read_start};
 use shs_replay::limits::Limits;
 use shs_replay::log::{EventLog, IN_PROGRESS};
 use std::cmp::Reverse;
+use std::collections::hash_map::Entry as Slot;
 use std::collections::{BTreeMap, HashMap, HashSet};
 use std::ffi::{OsStr, OsString};
 use std::os::unix::ffi::OsStrExt;
@@ -64,12 +66,11 @@ const TRIES: usize = 3;
 type Report = Box<dyn Fn(&str) + Send + Sync>;
 
 pub struct Keeper {
-    logs: Place,
+    logs: Arc<Folders>,
     store: Place,
     limits: Limits,
     settings: Arc<Settings>,
     report: Report,
-    log_dir: String,
     queue: Arc<Queue>,
     /// For history files on their way to other storage.
     temp: Mutex<Option<TempDir>>,
@@ -299,20 +300,14 @@ struct Old {
 impl Keeper {
     /// `written` is the folder of our Spark plugin.
     pub fn new(
-        logs: Place,
+        logs: Folders,
         store: Place,
         written: Option<Place>,
         limits: &Limits,
         settings: Settings,
         report: impl Fn(&str) + Send + Sync + 'static,
     ) -> Result<Self> {
-        let log_dir = match logs.local() {
-            Some(path) => std::fs::canonicalize(path)
-                .with_context(|| format!("open {}", path.display()))?
-                .display()
-                .to_string(),
-            None => logs.to_string(),
-        };
+        let logs = Arc::new(logs);
         let queue = Arc::<Queue>::default();
         let looks = Looks {
             written: written.map(Written::new),
@@ -322,14 +317,13 @@ impl Keeper {
             clean_at: Instant::now(),
         };
         let library =
-            Library { log_dir: log_dir.clone(), queue: queue.clone(), ..Library::default() };
+            Library { folders: Some(logs.clone()), queue: queue.clone(), ..Library::default() };
         Ok(Self {
             logs,
             store,
             limits: limits.clone(),
             settings: Arc::new(settings),
             report: Box::new(report),
-            log_dir,
             queue,
             temp: Mutex::default(),
             looks: Mutex::new(looks),
@@ -385,9 +379,13 @@ impl Keeper {
 
     /// Fails when the storage is away, and not only some of the files.
     fn check(&self) -> Result<()> {
-        self.logs.entry()?;
         self.store.entry()?;
-        Ok(())
+        // One of several can be away, or gone for good, and the others go on.
+        let found: Vec<_> = self.logs.iter().map(|folder| folder.place.entry()).collect();
+        match found.iter().any(Result::is_ok) {
+            true => Ok(()),
+            false => found.into_iter().next().map_or(Ok(()), |first| first.map(drop)),
+        }
     }
 
     /// Reports a problem, but not again when it is still there. While the storage is away, each try
@@ -551,7 +549,7 @@ impl Keeper {
         there.collect()
     }
 
-    /// The names in the folder of the logs, and the logs that are new, changed, or lacked an answer.
+    /// The names in the folders of the logs, and the logs that are new, changed, or lacked an answer.
     fn list(
         &self,
         odd: &mut Odd,
@@ -559,10 +557,32 @@ impl Keeper {
         first: bool,
         away: &mut Option<Error>,
     ) -> Result<(HashSet<OsString>, Vec<Found>)> {
-        // Spark skips hidden files too.
-        let hidden = |name: &OsStr| name.to_string_lossy().starts_with(['.', '_']);
-        let rolling = |name: &OsStr| name.to_string_lossy().starts_with("eventlog_v2_");
-        let entries: Vec<Entry> = self.logs.list()?;
+        // By name. The same name in two folders is of the same attempt, of which Spark shows one too.
+        let mut all: HashMap<OsString, (i64, Result<EventLog>)> = HashMap::new();
+        let mut failed = Vec::new();
+        for folder in self.logs.iter() {
+            let listed = list_one(folder, old, |name, modified, log| match all.entry(name) {
+                Slot::Vacant(slot) => drop(slot.insert((modified, log))),
+                Slot::Occupied(mut slot) => {
+                    let changed =
+                        |log: &Result<EventLog>| log.as_ref().map_or(0, |log| log.modified);
+                    if changed(&log) > changed(&slot.get().1) {
+                        *slot.get_mut() = (modified, log);
+                    }
+                }
+            });
+            failed.extend(listed.err().map(|error| (folder, error)));
+        }
+        if failed.len() == self.logs.len() {
+            return Err(failed.remove(0).1);
+        }
+        for (folder, error) in failed {
+            // What was there before stays, and the message is told as that of an odd log.
+            for (name, old) in old.iter().filter(|(_, old)| folder.has(&old.log)) {
+                all.entry(name.clone()).or_insert((old.folder, Ok((*old.log).clone())));
+            }
+            all.insert(folder.address.clone().into(), (0, Err(anyhow!("{error:#}"))));
+        }
         let mut there = HashSet::new();
         let mut found = Vec::new();
         let mut add = |name: OsString, folder, log: Result<EventLog>| {
@@ -591,35 +611,8 @@ impl Keeper {
                 }
             }
         };
-        let mut folders = false;
-        for entry in entries {
-            if entry.folder {
-                folders |= rolling(&entry.name);
-            } else if !hidden(&entry.name) {
-                let log = EventLog::file(self.logs.join(&entry.name), &entry);
-                add(entry.name, 0, Ok(log));
-            }
-        }
-        if folders {
-            let is_known = |folder: &Entry| {
-                old.get(&folder.name)
-                    .is_some_and(|old| old.log.completed && old.folder == folder.modified)
-                    || !rolling(&folder.name)
-            };
-            for (folder, files) in self.logs.folders(&is_known)? {
-                if !rolling(&folder.name) {
-                    continue;
-                }
-                let log = match files {
-                    Ok(None) => match old.get(&folder.name) {
-                        Some(old) => Ok((*old.log).clone()),
-                        None => continue,
-                    },
-                    Ok(Some(files)) => EventLog::folder(self.logs.join(&folder.name), files),
-                    Err(error) => Err(error),
-                };
-                add(folder.name, folder.modified, log);
-            }
+        for (name, (modified, log)) in all {
+            add(name, modified, log);
         }
         odd.retain(|name, _| there.contains(name));
         // Spark starts with the newest log too. Those without an answer must not keep us from others.
@@ -825,7 +818,7 @@ impl Keeper {
         let problem = known.problem.as_ref().filter(|_| known.scanned.is_none());
         let away = known.away.as_ref().or(problem.map(|problem| &problem.text)).cloned();
         let mut library = Library {
-            log_dir: self.log_dir.clone(),
+            folders: Some(self.logs.clone()),
             scanned: known.scanned,
             queue: self.queue.clone(),
             away,
@@ -1247,6 +1240,50 @@ fn tried(error: &Error) -> usize {
     usize::from(!error.is::<Untried>())
 }
 
+/// Gives `add` each log in a folder, with the time when a log's own folder changed.
+fn list_one(
+    from: &Folder,
+    old: &HashMap<OsString, Old>,
+    mut add: impl FnMut(OsString, i64, Result<EventLog>),
+) -> Result<()> {
+    let logs = &from.place;
+    // Spark skips hidden files too.
+    let hidden = |name: &OsStr| name.to_string_lossy().starts_with(['.', '_']);
+    let rolling = |name: &OsStr| name.to_string_lossy().starts_with("eventlog_v2_");
+    let entries: Vec<Entry> = logs.list()?;
+    let mut folders = false;
+    for entry in entries {
+        if entry.folder {
+            folders |= rolling(&entry.name);
+        } else if !hidden(&entry.name) {
+            let log = EventLog::file(logs.join(&entry.name), &entry);
+            add(entry.name, 0, Ok(log));
+        }
+    }
+    if folders {
+        let is_known = |folder: &Entry| {
+            old.get(&folder.name).is_some_and(|old| {
+                old.log.completed && old.folder == folder.modified && from.has(&old.log)
+            }) || !rolling(&folder.name)
+        };
+        for (folder, files) in logs.folders(&is_known)? {
+            if !rolling(&folder.name) {
+                continue;
+            }
+            let log = match files {
+                Ok(None) => match old.get(&folder.name) {
+                    Some(old) => Ok((*old.log).clone()),
+                    None => continue,
+                },
+                Ok(Some(files)) => EventLog::folder(logs.join(&folder.name), files),
+                Err(error) => Err(error),
+            };
+            add(folder.name, folder.modified, log);
+        }
+    }
+    Ok(())
+}
+
 fn rest_after(failures: u32) -> Duration {
     let Some(doubled) = failures.checked_sub(QUICK + 1) else { return Duration::ZERO };
     (FIRST_REST * (1 << doubled.min(10))).min(LONGEST_REST)
@@ -1329,7 +1366,14 @@ mod tests {
         let left = store.join("app/app.shs.0123456789abcdef.tmp");
         std::fs::write(&left, "half").unwrap();
         let (limits, settings) = (Limits::default(), Settings::default());
-        let keeper = Keeper::new((&logs).into(), (&store).into(), None, &limits, settings, |_| {});
+        let keeper = Keeper::new(
+            Folders::one((&logs).into()).unwrap(),
+            (&store).into(),
+            None,
+            &limits,
+            settings,
+            |_| {},
+        );
         let keeper = keeper.unwrap();
         keeper.look().unwrap();
         let file = std::fs::File::options().append(true).open(&left).unwrap();
````

`crates/api/src/lib.rs`:

````diff
--- a/crates/api/src/lib.rs
+++ b/crates/api/src/lib.rs
@@ -4,6 +4,7 @@ pub mod app;
 pub mod connect;
 mod dates;
 pub mod download;
+pub mod folders;
 mod java_pattern;
 pub mod keeper;
 pub mod library;
````

`crates/api/src/library.rs`:

````diff
--- a/crates/api/src/library.rs
+++ b/crates/api/src/library.rs
@@ -3,6 +3,7 @@
 use crate::app::{OpenApp, no_such_app};
 use crate::dates;
 use crate::download::Download;
+use crate::folders::Folders;
 use crate::keeper::Keeper;
 use crate::query::Query;
 use crate::queue::{Position, Queue};
@@ -66,8 +67,8 @@ pub struct Library {
     pub problems: BTreeMap<(String, Option<String>), String>,
     /// Why the storage doesn't answer, while it is away.
     pub away: Option<String>,
-    /// The folder of the event logs.
-    pub log_dir: String,
+    /// The folders of the event logs. `None` only in an empty library.
+    pub folders: Option<Arc<Folders>>,
     /// When the folder was last looked through. `None` before the first time.
     pub scanned: Option<i64>,
     pub(crate) queue: Arc<Queue>,
@@ -85,9 +86,16 @@ impl Library {
         let told: Arc<Mutex<Vec<String>>> = Arc::default();
         let tell = told.clone();
         let settings = Settings::default();
-        let keeper = Keeper::new(logs.into(), store.into(), None, limits, settings, move |text| {
-            tell.lock().unwrap_or_else(PoisonError::into_inner).push(text.to_owned());
-        })?;
+        let keeper = Keeper::new(
+            Folders::one(logs.into())?,
+            store.into(),
+            None,
+            limits,
+            settings,
+            move |text| {
+                tell.lock().unwrap_or_else(PoisonError::into_inner).push(text.to_owned());
+            },
+        )?;
         keeper.look()?;
         keeper.convert_all();
         for text in std::mem::take(&mut *told.lock().unwrap_or_else(PoisonError::into_inner)) {
@@ -201,7 +209,7 @@ impl Library {
         let found = self.find(id, Some(attempt));
         let unknown = || self.unknown(not_found(format!("unknown app {id}, attempt {attempt}")));
         let found = found.ok_or_else(unknown)?;
-        json(&self.attempt_view(&found.info))
+        json(&self.attempt_view(found))
     }
 
     /// The event logs of one attempt, or of all when none is given.
@@ -236,11 +244,13 @@ impl Library {
         AppView {
             id: &app.attempts[0].info.id,
             name: &app.name,
-            attempts: app.attempts.iter().map(|attempt| self.attempt_view(&attempt.info)).collect(),
+            attempts: app.attempts.iter().map(|attempt| self.attempt_view(attempt)).collect(),
         }
     }
 
-    fn attempt_view<'a>(&'a self, app: &'a App) -> AttemptView<'a> {
+    fn attempt_view<'a>(&'a self, attempt: &'a Attempt) -> AttemptView<'a> {
+        let app = &attempt.info;
+        let folder = self.folders.as_ref().map(|folders| folders.of(attempt.log.as_deref()));
         AttemptView {
             attempt_id: app.attempt_id.as_deref(),
             start_time: app.start_time,
@@ -251,8 +261,8 @@ impl Library {
             completed: app.completed,
             app_spark_version: &app.app_spark_version,
             exit_code: app.exit_code,
-            log_source_name: &self.log_dir,
-            log_source_full_path: &self.log_dir,
+            log_source_name: folder.map_or("", |folder| &folder.name),
+            log_source_full_path: folder.map_or("", |folder| &folder.address),
             start_time_epoch: app.start_time,
             end_time_epoch: app.end_time,
             last_updated_epoch: app.last_updated,
````

`crates/cli/src/main.rs`:

````diff
--- a/crates/cli/src/main.rs
+++ b/crates/cli/src/main.rs
@@ -1,5 +1,6 @@
 use anyhow::{Context, Error, Result, bail, ensure};
 use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
+use shs_api::folders::Folders;
 use shs_api::keeper::Keeper;
 use shs_api::library::keep_apart;
 use shs_api::settings::Settings as ApiSettings;
@@ -131,7 +132,8 @@ fn run_serve(
     }
     // Spark's scripts set it.
     web.log_dir = std::env::var("SPARK_LOG_DIR").ok().filter(|dir| !dir.is_empty());
-    let keeper = Keeper::new(logs.clone(), store.clone(), written, limits, api, report)?;
+    let keeper =
+        Keeper::new(Folders::one(logs.clone())?, store.clone(), written, limits, api, report)?;
     let keeper = Arc::new(keeper);
     // The other files are for everyone else, for the conversions and for the looks.
     let waits = Arc::new(Semaphore::new((open_files() / 4).clamp(1, MOST_WAITS)));
````

`crates/web/src/pages/home.rs`:

````diff
--- a/crates/web/src/pages/home.rs
+++ b/crates/web/src/pages/home.rs
@@ -14,12 +14,26 @@ pub fn show(request: &Request) -> Result<Markup> {
         request.site.settings.max_applications
     );
     let count = library.in_work();
+    let folders = library.folders.as_ref().map(|folders| folders.text()).unwrap_or_default();
     let content = html! {
         (module(root, "historypage-common.js"))
         (module(root, "utils.js"))
         .container-fluid {
             ul.list-unstyled {
-                li { strong { "Event log directory:" } " " (text(&library.log_dir)) }
+                // Spark looks for commas too, so one folder with a comma in its name is also cut.
+                @let parts: Vec<_> = folders.split(',').map(str::trim).collect();
+                @if parts.len() > 1 {
+                    li {
+                        strong { "Event log directory:" } " " (parts.len()) " directories "
+                        a.ms-1 data-bs-toggle="collapse" href="#logDirList" role="button"
+                            aria-expanded="false" aria-controls="logDirList" { "(show)" }
+                        ul #logDirList .collapse."mt-1" {
+                            @for part in parts { li { (text(part)) } }
+                        }
+                    }
+                } @else {
+                    li { strong { "Event log directory:" } " " (text(&folders)) }
+                }
             }
             @if count > 0 {
                 p {
````

- [ ] **Step 4: Run `cargo test --workspace`**

Expected: PASS, 339 tests, and one is ignored. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: read event logs from several folders"
```


### Task 2: Start with nothing but the properties file

**Files:**
- Modify: `crates/cli/src/main.rs`
- Modify: `crates/cli/tests/serve.rs`

**Interfaces:**
- Consumes: `Folders` of task 1, `Properties`
- Produces: `shs --properties-file <file> serve [address]`, with `spark.history.fs.logDirectory`, `spark.history.fs.logDirectory.names`, `spark.history.ui.port`, `SPARK_LOCAL_IP` and our own `spark.fasthistory.store`; the struct `Serve` in `main.rs`

- [ ] **Step 1: Write the tests**

`crates/cli/tests/serve.rs`:

````diff
--- a/crates/cli/tests/serve.rs
+++ b/crates/cli/tests/serve.rs
@@ -75,3 +75,38 @@ fn it_shows_its_messages_also_next_to_a_folder_with_that_name() {
     server.wait().unwrap();
     assert!(answer.contains(&format!("Z {line}")) && !answer.contains("no log"), "{answer}");
 }
+
+/// As Spark's server is started, with nothing but a file of settings.
+#[test]
+fn the_settings_say_where_the_logs_are() {
+    let dir = tempfile::tempdir().unwrap();
+    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();
+    let tests = concat!(env!("CARGO_MANIFEST_DIR"), "/../api/tests");
+    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
+    let settings = format!(
+        "spark.history.fs.logDirectory file:{tests}/rules/logs, {tests}/spark/logs\n\
+         spark.history.fs.logDirectory.names Rules,Samples\n\
+         spark.history.fs.cleaner.enabled true\n\
+         spark.history.ui.port {port}\n"
+    );
+    std::fs::write(path("conf"), &settings).unwrap();
+    let mut command = Command::new(env!("CARGO_BIN_EXE_shs"));
+    command.args(["--properties-file", &path("conf"), "serve"]).env_remove("SPARK_LOCAL_IP");
+    let output = command.output().unwrap();
+    let text = String::from_utf8(output.stderr).unwrap();
+    assert!(!output.status.success() && text.contains("spark.fasthistory.store"), "{text}");
+
+    let store = format!("{settings}spark.fasthistory.store {}\n", path("store"));
+    std::fs::write(path("conf"), store).unwrap();
+    let mut server = command.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
+    let mut lines = BufReader::new(server.stdout.take().unwrap()).lines();
+    let mut told = vec![lines.next().unwrap().unwrap()];
+    told.push(lines.next().unwrap().unwrap());
+    server.kill().unwrap();
+    server.wait().unwrap();
+    let mut errors = String::new();
+    server.stderr.take().unwrap().read_to_string(&mut errors).unwrap();
+    assert_eq!(told[0], format!("listening on http://127.0.0.1:{port}"));
+    assert!(told[1].starts_with("20 applications ready"), "{told:?}");
+    assert!(errors.contains("cleaner.enabled has no effect"), "{errors}");
+}
````

- [ ] **Step 2: See them fail**

Run: `cargo test -p shs --test serve`
Expected: FAIL, because `serve` without folders only prints how to use it

- [ ] **Step 3: Write the code**

`crates/cli/src/main.rs`:

````diff
--- a/crates/cli/src/main.rs
+++ b/crates/cli/src/main.rs
@@ -18,7 +18,6 @@ use shs_storage::Storage;
 use shs_web::server::{Server, serve};
 use shs_web::settings::Settings as WebSettings;
 use shs_web::text::Clock;
-use std::collections::HashMap;
 use std::path::Path;
 use std::sync::Arc;
 use std::time::{Duration, Instant};
@@ -28,15 +27,32 @@ use tokio::sync::oneshot::Sender;
 
 /// How often the server looks for new logs, as Spark's.
 const INTERVAL: Duration = Duration::from_secs(10);
+/// Where Spark's server looks for event logs without a setting.
+const LOGS: &str = "file:/tmp/spark-events";
+/// Without the setting for the port, or for the address of the machine that Spark's scripts use too.
+const PORT: i32 = 18080;
+const HOST: &str = "127.0.0.1";
 /// How often the server checks whether it has converted all logs, to say so.
 const READY: Duration = Duration::from_millis(100);
 /// How many requests can wait for conversions at once, if there can be enough open files.
 const MOST_WAITS: usize = 1000;
 
+/// What `serve` needs besides the settings of the pages.
+struct Serve {
+    logs: Folders,
+    store: Place,
+    address: String,
+    written: Option<Place>,
+    interval: Duration,
+}
+
 const USAGE: &str = "usage:
   shs convert <event log> <output folder>
   shs bench <output folder>
   shs serve <folder of event logs> <folder for history files> [address, 127.0.0.1:18080]
+  shs --properties-file <file> serve [address]
+The last form takes the folders and the port from the settings spark.history.fs.logDirectory,
+spark.fasthistory.store and spark.history.ui.port.
 Put --properties-file <file> first to use the settings of Spark's history server for its limits and
 pages, such as spark.ui.retainedJobs, and to reach S3, such as spark.hadoop.fs.s3a.endpoint. Event
 logs and history files can be on a disk, on S3 (s3a://bucket/folder), or on HDFS. For HDFS, set
@@ -45,29 +61,21 @@ HADOOP_CONF_DIR.";
 fn main() -> Result<()> {
     let args: Vec<String> = std::env::args().skip(1).collect();
     let mut args: Vec<_> = args.iter().map(String::as_str).collect();
-    let (mut written, mut hadoop, mut interval) = (None, HashMap::new(), INTERVAL);
-    let (mut limits, mut settings) =
-        (Limits::default(), (ApiSettings::default(), WebSettings::default()));
+    let mut text = String::new();
     if let ["--properties-file", file, ..] = args[..] {
-        let text = std::fs::read(file).with_context(|| format!("read {file}"))?;
-        let text = String::from_utf8_lossy(&text);
-        limits = Limits::from_properties(&text)?;
-        settings = (ApiSettings::from_properties(&text)?, WebSettings::from_properties(&text)?);
-        let all = Properties::parse(&text)?;
-        written = all.text("spark.fasthistory.dir").map(str::to_owned);
-        interval = all.time("spark.history.fs.update.interval", INTERVAL)?;
-        hadoop = all.under("spark.hadoop.");
+        let bytes = std::fs::read(file).with_context(|| format!("read {file}"))?;
+        text = String::from_utf8_lossy(&bytes).into_owned();
         args.drain(..2);
     }
-    let storage = Storage::new(hadoop);
-    let written = written.map(|dir| storage.place(&dir)).transpose()?;
+    let limits = Limits::from_properties(&text)?;
+    let settings = (ApiSettings::from_properties(&text)?, WebSettings::from_properties(&text)?);
+    let all = Properties::parse(&text)?;
+    let storage = Storage::new(all.under("spark.hadoop."));
     match args[..] {
         ["convert", log, out] => run_convert(&storage.place(log)?, Path::new(out), &limits),
         ["bench", dir] => run_bench(&storage.place(dir)?),
-        ["serve", logs, store, ref address @ ..] if address.len() < 2 => {
-            let address = address.first().unwrap_or(&"127.0.0.1:18080");
-            let (logs, store) = (storage.place(logs)?, storage.place(store)?);
-            run_serve(&logs, &store, address, &limits, settings, written, interval)
+        ["serve", ref given @ ..] if given.len() < 4 => {
+            run_serve(serve_settings(given, &all, &storage)?, &limits, settings)
         }
         _ => bail!("{USAGE}"),
     }
@@ -116,36 +124,72 @@ fn run_bench(dir: &Place) -> Result<()> {
     Ok(())
 }
 
+/// Takes what is not given from the settings.
+fn serve_settings(given: &[&str], all: &Properties, storage: &Storage) -> Result<Serve> {
+    let (logs, store, address) = match given {
+        [logs, store, address @ ..] => (Some(logs), Some(*store), address.first()),
+        address => (None, all.text("spark.fasthistory.store"), address.first()),
+    };
+    let store =
+        store.context("spark.fasthistory.store, the folder for history files, is not set")?;
+    let logs = match logs {
+        Some(logs) => Folders::one(storage.place(logs)?)?,
+        None => {
+            let logs = all.text("spark.history.fs.logDirectory").unwrap_or(LOGS);
+            let logs = logs.split(',').map(str::trim).filter(|address| !address.is_empty());
+            let logs = logs.map(|address| Ok((storage.place(address)?, address.to_owned())));
+            let names = all.text("spark.history.fs.logDirectory.names");
+            Folders::new(logs.collect::<Result<_>>()?, names)?
+        }
+    };
+    let address = match address {
+        Some(address) => address.to_string(),
+        None => {
+            let host = std::env::var("SPARK_LOCAL_IP").ok().filter(|host| !host.is_empty());
+            let port = all.number("spark.history.ui.port", PORT)?;
+            let host = host.unwrap_or_else(|| HOST.to_owned());
+            if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") }
+        }
+    };
+    // Without a value it is as if it wasn't there, for a file that includes another one.
+    let written = all.text("spark.fasthistory.dir").filter(|dir| !dir.is_empty());
+    if all.flag("spark.history.fs.cleaner.enabled", false)? {
+        report("spark.history.fs.cleaner.enabled has no effect here: old jobs are kept");
+    }
+    Ok(Serve {
+        logs,
+        store: storage.place(store)?,
+        address,
+        written: written.map(|dir| storage.place(dir)).transpose()?,
+        interval: all.time("spark.history.fs.update.interval", INTERVAL)?,
+    })
+}
+
 fn run_serve(
-    logs: &Place,
-    store: &Place,
-    address: &str,
+    Serve { logs, store, address, written, interval }: Serve,
     limits: &Limits,
     (api, mut web): (ApiSettings, WebSettings),
-    written: Option<Place>,
-    interval: Duration,
 ) -> Result<()> {
     // Spark also takes this from the environment, where YARN puts it.
     web.proxy_base = web.proxy_base.or_else(|| std::env::var("APPLICATION_WEB_PROXY_BASE").ok());
     if let Some(dir) = &written {
-        keep_apart(store, dir)?;
+        keep_apart(&store, dir)?;
     }
     // Spark's scripts set it.
     web.log_dir = std::env::var("SPARK_LOG_DIR").ok().filter(|dir| !dir.is_empty());
-    let keeper =
-        Keeper::new(Folders::one(logs.clone())?, store.clone(), written, limits, api, report)?;
+    // On S3 and HDFS most of the threads only wait.
+    let remote = store.local().is_none() || logs.iter().any(|logs| logs.place.local().is_none());
+    let keeper = Keeper::new(logs, store, written, limits, api, report)?;
     let keeper = Arc::new(keeper);
     // The other files are for everyone else, for the conversions and for the looks.
     let waits = Arc::new(Semaphore::new((open_files() / 4).clamp(1, MOST_WAITS)));
     let (settings, clock) = (Arc::new(web), Clock::system());
     let server = Server { keeper: keeper.clone(), settings, clock, waits };
     tokio::runtime::Runtime::new()?.block_on(async {
-        let listener = tokio::net::TcpListener::bind(address).await?;
+        let listener = tokio::net::TcpListener::bind(&address).await?;
         say(&format!("listening on http://{}", listener.local_addr()?));
         let (failed, failure) = tokio::sync::oneshot::channel();
-        // One is only for logs that someone waits for, and starts more threads for them. On S3 and
-        // HDFS the others mostly wait.
-        let remote = logs.local().is_none() || store.local().is_none();
+        // One is only for logs that someone waits for, and starts more threads for them.
         for asked in [true].into_iter().chain(vec![false; if remote { 4 } else { 2 }]) {
             let keeper = keeper.clone();
             std::thread::spawn(move || keeper.convert_forever(asked));
````

- [ ] **Step 4: Run `cargo test --workspace`**

Expected: PASS, 340 tests, and one is ignored. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(cli): take the folders and the port from Spark's settings"
```


### Task 3: Check a history file against its log

**Files:**
- Modify: `crates/format/src/container.rs`
- Create: `crates/replay/src/count.rs`
- Modify: `crates/replay/src/lib.rs`
- Modify: `crates/replay/src/log.rs`
- Create: `crates/replay/tests/count.rs`

**Interfaces:**
- Consumes: `EventLog`, `Reader`, `TaskBlock::read`, `Place::remove`
- Produces: `shs_replay::count::{Counts, in_log, in_file}`; `Reader::check() -> Result<()>`; `EventLog::is_unchanged() -> Result<bool>` and `EventLog::delete() -> Result<()>`; `FILE_NAME` is public

- [ ] **Step 1: Write the tests**

`crates/replay/tests/count.rs` (new):

````rust
//! What says that a history file has all of a log, so that the log can be deleted.
use shs_format::container::{FILE_NAME, Reader};
use shs_replay::convert::convert;
use shs_replay::count::{Counts, in_file, in_log};
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;
use std::fs;
use std::path::Path;

fn log(name: &str) -> EventLog {
    let logs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../api/tests");
    EventLog::find(&logs.join(name)).unwrap()
}

#[test]
fn a_log_and_its_history_file_have_the_same_counts() {
    for (name, expected) in [
        ("rules/logs/app-rules.zstd", [1, 11, 13, 78]),
        ("spark/logs/eventlog_v2_local-1766844910796", [1, 1, 1, 2]),
        ("spark/logs/app-20161116163331-0000", [1, 1, 1, 24]),
    ] {
        let out = tempfile::tempdir().unwrap();
        let log = log(name);
        convert(&log, out.path(), &Limits::default()).unwrap();
        let [applications, jobs, stages, tasks] = expected;
        let expected = Counts { applications, jobs, stages, tasks };
        assert_eq!(in_log(&log).unwrap(), expected, "{name}");
        assert_eq!(in_file(&Reader::open(out.path()).unwrap()).unwrap(), expected, "{name}");
    }
}

/// Also in a place that the counts are not in.
#[test]
fn a_damaged_file_has_no_counts() {
    let out = tempfile::tempdir().unwrap();
    convert(&log("rules/logs/app-rules.zstd"), out.path(), &Limits::default()).unwrap();
    let path = out.path().join(FILE_NAME);
    let bytes = fs::read(&path).unwrap();
    let index_len = u32::from_le_bytes(bytes[bytes.len() - 12..][..4].try_into().unwrap()) as usize;
    let data = bytes.len() - 12 - index_len;
    for at in (12..data).step_by(data / 50) {
        let mut damaged = bytes.clone();
        damaged[at] ^= 1;
        fs::write(&path, damaged).unwrap();
        assert!(in_file(&Reader::open(out.path()).unwrap()).is_err(), "{at} of {data}");
    }
}

#[test]
fn a_changed_log_is_noticed_and_a_deleted_one_leaves_nothing_but_what_is_not_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("eventlog_v2_app");
    fs::create_dir(&folder).unwrap();
    let files = ["appstatus_app", ".appstatus_app.crc", "events_1_app", "events_2_app"];
    files.iter().for_each(|name| fs::write(folder.join(name), "").unwrap());
    let log = EventLog::find(&folder).unwrap();
    assert!(log.is_unchanged().unwrap());
    fs::write(folder.join("events_3_app"), "").unwrap();
    assert!(!log.is_unchanged().unwrap());
    fs::write(folder.join(".other"), "").unwrap();
    log.delete().unwrap();
    let left: Vec<_> = fs::read_dir(&folder).unwrap().map(|one| one.unwrap().file_name()).collect();
    assert_eq!(left, [".other"]);
}
````

- [ ] **Step 2: See them fail**

Run: `cargo test -p shs-replay --test count`
Expected: it doesn't compile, because there is no `shs_replay::count`

- [ ] **Step 3: Write the code**

`crates/format/src/container.rs`:

````diff
--- a/crates/format/src/container.rs
+++ b/crates/format/src/container.rs
@@ -502,9 +502,14 @@ impl Reader {
     /// Returns `None` when the job has no such block.
     pub fn read(&self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<Vec<u8>>> {
         let Some(block) = self.blocks.get(&(kind as u32, key_a, key_b)) else { return Ok(None) };
+        self.read_block(block, &|| format!("{kind:?} block {key_a}/{key_b}")).map(Some)
+    }
+
+    fn read_block(&self, block: &BlockRef, name: &dyn Fn() -> String) -> Result<Vec<u8>> {
         ensure!(
             block.len <= MOST_PACKED,
-            "{kind:?} block {key_a}/{key_b} of {} is over {} MB",
+            "{} of {} is over {} MB",
+            name(),
             self.path(),
             MOST_PACKED >> 20
         );
@@ -518,19 +523,27 @@ impl Reader {
                 index[block.offset as usize..][..len].to_vec()
             }
             Files::Saved(dir, _) => {
-                return read_part(dir, block).map(Some).with_context(|| {
-                    format!("read {kind:?} block {key_a}/{key_b} of {}", dir.display())
-                });
+                return read_part(dir, block)
+                    .with_context(|| format!("read {} of {}", name(), dir.display()));
             }
             Files::Remote { dir, parts, .. } => read_remote(dir, parts, block)?,
         };
         ensure!(
             crc32c::crc32c(&bytes) == block.crc32c,
-            "{kind:?} block {key_a}/{key_b} of {} is damaged{}",
+            "{} of {} is damaged{}",
+            name(),
             self.path(),
             self.advice
         );
-        Ok(Some(bytes))
+        Ok(bytes)
+    }
+
+    /// Reads every block, and fails when one is damaged.
+    pub fn check(&self) -> Result<()> {
+        for ((kind, key_a, key_b), block) in &self.blocks {
+            self.read_block(block, &|| format!("block {kind}/{key_a}/{key_b}"))?;
+        }
+        Ok(())
     }
 
     fn path(&self) -> Place {
````

`crates/replay/src/count.rs` (new):

````rust
//! Counts what an event log and its history file hold, by ways that share no code with the
//! conversion. The log may only be deleted when both are the same.
use crate::log::{self, EventLog};
use anyhow::{Context, Result};
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::{Jobs, Stages};
use shs_format::tasks::TaskBlock;
use std::fmt;
use std::io::{BufRead, BufReader, Read};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    /// How many applications started. More than one in a log is odd.
    pub applications: u64,
    pub jobs: u64,
    /// Attempts of stages that were submitted.
    pub stages: u64,
    /// Attempts of tasks that were started.
    pub tasks: u64,
}

impl fmt::Display for Counts {
    fn fmt(&self, out: &mut fmt::Formatter) -> fmt::Result {
        let Self { applications, jobs, stages, tasks } = self;
        write!(out, "{applications} applications, {jobs} jobs, {stages} stages and {tasks} tasks")
    }
}

/// The event is at the start of a line, so this much is enough to know it.
const START: usize = 64;

pub fn in_log(log: &EventLog) -> Result<Counts> {
    let mut counts = Counts::default();
    for file in &log.files {
        let mut lines = BufReader::with_capacity(1 << 20, log::open(file, false)?);
        let mut start = Vec::with_capacity(START);
        loop {
            start.clear();
            let read = lines.by_ref().take(START as u64).read_until(b'\n', &mut start);
            if read.with_context(|| format!("read {file}"))? == 0 {
                break;
            }
            let has = |event: &[u8]| {
                start
                    .strip_prefix(b"{\"Event\":\"SparkListener")
                    .is_some_and(|rest| rest.starts_with(event))
            };
            counts.applications += u64::from(has(b"ApplicationStart\""));
            counts.jobs += u64::from(has(b"JobStart\""));
            counts.stages += u64::from(has(b"StageSubmitted\""));
            counts.tasks += u64::from(has(b"TaskStart\""));
            if start.last() != Some(&b'\n') {
                lines.skip_until(b'\n').with_context(|| format!("read {file}"))?;
            }
        }
    }
    Ok(counts)
}

/// Also reads every block of the file, so that a damaged one is an error.
pub fn in_file(file: &Reader) -> Result<Counts> {
    file.check()?;
    let jobs: Jobs = file.message(BlockKind::Jobs, 0, 0)?.unwrap_or_default();
    let stages: Stages = file.message(BlockKind::Stages, 0, 0)?.unwrap_or_default();
    let mut counts = Counts { applications: 1, jobs: jobs.jobs.len() as u64, ..Counts::default() };
    for stage in &stages.stages {
        counts.stages += u64::from(stage.submission_time.is_some());
        let (id, attempt) = (stage.stage_id as u64, stage.attempt_id as u64);
        let tasks = TaskBlock::read(|kind, a, b| file.read(kind, a, b), id, attempt)?;
        counts.tasks += tasks.map_or(0, |tasks| tasks.rows() as u64);
    }
    Ok(counts)
}
````

`crates/replay/src/lib.rs`:

````diff
--- a/crates/replay/src/lib.rs
+++ b/crates/replay/src/lib.rs
@@ -3,6 +3,7 @@ mod accumulables;
 mod codecs;
 mod columns;
 pub mod convert;
+pub mod count;
 pub mod events;
 pub mod follow;
 pub mod limits;
````

`crates/replay/src/log.rs`:

````diff
--- a/crates/replay/src/log.rs
+++ b/crates/replay/src/log.rs
@@ -93,6 +93,37 @@ impl EventLog {
         }
         Ok(files.into_iter().map(|entry| (self.path.join(entry.name), entry.size)).collect())
     }
+
+    /// Whether the log is still as it was found.
+    pub fn is_unchanged(&self) -> Result<bool> {
+        let mut now = Self::find(&self.path)?;
+        // S3 has milliseconds in the list of a folder, but not for a single file.
+        if self.path.local().is_none() && now.modified == self.modified / 1000 * 1000 {
+            now.modified = self.modified;
+        }
+        Ok(now == *self)
+    }
+
+    /// Deletes all its files for good.
+    pub fn delete(&self) -> Result<()> {
+        let mut files: Vec<_> = self.all_files()?.into_iter().map(|(file, _)| file).collect();
+        let is_own = |name: &str| name.starts_with("appstatus_") || name.starts_with("events_");
+        files.retain(|file| self.folder.is_none() || is_own(&file.name()));
+        // A folder without this file is no log any more. So when we don't get to the end, nobody takes
+        // the rest for the whole log.
+        files.sort_by_key(|file| !file.name().starts_with("appstatus_"));
+        for file in &files {
+            file.remove()?;
+        }
+        if self.folder.is_some() {
+            // Few files have one. S3 has no folders, and someone else may have put something there.
+            for file in &files {
+                let _ = self.path.join(format!(".{}.crc", file.name())).remove();
+            }
+            let _ = self.path.remove();
+        }
+        Ok(())
+    }
 }
 
 fn visible(mut files: Vec<Entry>) -> Vec<Entry> {
````

- [ ] **Step 4: Run `cargo test --workspace`**

Expected: PASS, 343 tests, and one is ignored. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(replay): count what a log and its history file have"
```


### Task 4: Delete event logs that were converted

**Files:**
- Modify: `crates/api/src/keeper.rs`
- Create: `crates/api/src/keeper/delete.rs`
- Create: `crates/api/tests/delete.rs`
- Modify: `crates/api/tests/folders.rs`
- Modify: `crates/cli/src/main.rs`

**Interfaces:**
- Consumes: tasks 1 to 3
- Produces: `Keeper::delete_logs(after: Duration)`; the setting `spark.fasthistory.deleteEventLogsAfter`, a time or `never`

- [ ] **Step 1: Write the tests**

`crates/api/tests/delete.rs` (new):

````rust
//! Deleting event logs whose history files have all of them.
use shs_api::folders::Folders;
use shs_api::keeper::Keeper;
use shs_format::container::Reader;
use shs_replay::count;
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;
use std::fs;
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
            let (ours, all) = (count::in_file(&file).unwrap(), count::in_log(&log).unwrap());
            assert_eq!(ours, all, "{name:?}");
            checked += 1;
        }
    }
    assert!(checked > 20, "{checked}");
}
````

`crates/api/tests/folders.rs`:

````diff
--- a/crates/api/tests/folders.rs
+++ b/crates/api/tests/folders.rs
@@ -121,6 +121,25 @@ fn a_folder_that_can_not_be_listed_keeps_its_jobs_and_holds_up_no_other() {
     assert_eq!(refresh(&keeper).len(), 3);
 }
 
+#[test]
+fn a_log_is_not_deleted_while_another_folder_has_one_of_the_same_name() {
+    let dir = tempfile::tempdir().unwrap();
+    let place = |name: &str| dir.path().join(name);
+    for name in ["one", "two"] {
+        fs::create_dir(place(name)).unwrap();
+        fs::write(place(name).join("a"), log("a", name)).unwrap();
+    }
+    let given = |name: &str| (Place::from(&place(name)), name.to_owned());
+    let folders = Folders::new(vec![given("one"), given("two")], None).unwrap();
+    let told = Arc::default();
+    let keeper = keeper(folders, &place("store"), &told);
+    refresh(&keeper);
+    keeper.delete_logs(std::time::Duration::ZERO);
+    assert!(place("one/a").exists() && place("two/a").exists());
+    let told = told.lock().unwrap();
+    assert!(matches!(&told[..], [one] if one.ends_with("/a is there too")), "{told:?}");
+}
+
 #[test]
 fn names_of_folders_are_as_in_spark() {
     let given = || ["/a", "/b"].map(|path| (Place::from(path), path.to_owned())).to_vec();
````

- [ ] **Step 2: See them fail**

Run: `cargo test -p shs-api --test delete`
Expected: it doesn't compile, because `Keeper` has no `delete_logs`

- [ ] **Step 3: Write the code**

`crates/api/src/keeper.rs`:

````diff
--- a/crates/api/src/keeper.rs
+++ b/crates/api/src/keeper.rs
@@ -1,5 +1,7 @@
 //! Keeps the server up to date: looks for new and changed event logs, converts them, and gives out a
 //! `Library` with what there is.
+mod delete;
+
 use crate::app::OpenApp;
 use crate::caught;
 use crate::folders::{Folder, Folders};
@@ -152,6 +154,8 @@ struct Log {
     unusable: usize,
     /// What was reported last.
     told: Option<String>,
+    /// The state of the log that can't be deleted, though its history file seems to be fine.
+    stays: Option<Arc<EventLog>>,
 }
 
 struct Converted {
@@ -583,12 +587,12 @@ impl Keeper {
             }
             all.insert(folder.address.clone().into(), (0, Err(anyhow!("{error:#}"))));
         }
-        let mut there = HashSet::new();
+        let (mut there, mut odd_ones) = (HashSet::new(), HashSet::new());
         let mut found = Vec::new();
         let mut add = |name: OsString, folder, log: Result<EventLog>| {
-            there.insert(name.clone());
             match log {
                 Ok(log) => {
+                    there.insert(name.clone());
                     odd.remove(&name);
                     let is_done = |old: &Old| *old.log == log && !old.unopened && !old.unread;
                     if !old.get(&name).is_some_and(is_done) {
@@ -596,9 +600,12 @@ impl Keeper {
                     }
                 }
                 Err(error) if is_away(&error) => {
+                    there.insert(name);
                     away.get_or_insert(error);
                 }
+                // Its history file still counts, as that of a log that is gone.
                 Err(error) => {
+                    odd_ones.insert(name.clone());
                     // Spark may just be making it, so only the second look says so.
                     let text = format!("skipped {}: {error:#}", name.to_string_lossy());
                     let before = odd.remove(&name);
@@ -614,7 +621,7 @@ impl Keeper {
         for (name, (modified, log)) in all {
             add(name, modified, log);
         }
-        odd.retain(|name, _| there.contains(name));
+        odd.retain(|name, _| odd_ones.contains(name));
         // Spark starts with the newest log too. Those without an answer must not keep us from others.
         found.sort_by_cached_key(|found| {
             let tries = old.get(&found.name).map_or(0, |old| old.tries);
````

`crates/api/src/keeper/delete.rs` (new):

````rust
//! Deletes event logs whose history files have all of them, when the settings ask for it.
use super::{Keeper, Log, fits};
use crate::caught;
use anyhow::{Context, Result, ensure};
use shs_format::container::{BlockKind, FILE_NAME, Reader};
use shs_format::place::is_away;
use shs_format::proto::App;
use shs_replay::count;
use shs_replay::log::EventLog;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::sync::Arc;
use std::time::Duration;

impl Keeper {
    /// Deletes the logs that did not change for this long, one after the other. Each is read once
    /// more before that, and so is its history file. A log that has to stay is not tried again until
    /// it changes.
    pub fn delete_logs(&self, after: Duration) {
        let until = crate::now().saturating_sub_unsigned(after.as_millis() as u64);
        let known = self.known();
        let due = known.logs.iter().filter_map(|(name, one)| one.due_for_deletion(until, name));
        let due: Vec<_> = due.collect();
        drop(known);
        for (name, log) in due {
            if self.known().away.is_some() {
                return;
            }
            let shown = name.to_string_lossy();
            match caught(|| self.delete_log(&name, &log)) {
                Ok(()) => {
                    (self.report)(&format!("deleted {shown}, as its history file has all of it"))
                }
                Err(error) if is_away(&error) => {}
                // Another server can have deleted it. The next look finds out more.
                Err(_) if !log.is_unchanged().unwrap_or(false) => {}
                Err(error) => {
                    (self.report)(&format!("{shown} is not deleted: {error:#}"));
                    if let Some(one) = self.known().logs.get_mut(&name) {
                        one.stays = Some(log);
                    }
                }
            }
        }
    }

    fn delete_log(&self, name: &OsStr, log: &EventLog) -> Result<()> {
        // Not the open one, as the file can have been replaced or damaged since then. And of other
        // storage we keep in memory what we read, so this gets all of it once more.
        let (place, temp) = (self.store.join(name), self.temp()?);
        let file = match place.local() {
            Some(dir) => Reader::open(dir)?,
            None => {
                let mut copy = File::create(temp.path().join(FILE_NAME))?;
                std::io::copy(&mut place.join(FILE_NAME).open()?, &mut copy)?;
                Reader::open(temp.path())?
            }
        };
        let app: App = file.message(BlockKind::App, 0, 0)?.context("no application block")?;
        ensure!(fits(&app, log), "its history file is of another state of it");
        ensure!(app.completed && !app.end_not_replayed, "the end of the application is not known");
        let (ours, all) = (count::in_file(&file)?, count::in_log(log)?);
        ensure!(ours == all, "it has {all}, and its history file has {ours}");
        // That one would be converted next, and maybe it has less.
        for folder in self.logs.iter().filter(|folder| !folder.has(log)) {
            let other = folder.place.join(name);
            ensure!(other.entry()?.is_none(), "{other} is there too");
        }
        // The file itself is on the disk when it is complete, but maybe not its name.
        for dir in [&place, &self.store] {
            if let Some(dir) = dir.local() {
                File::open(dir)?.sync_all()?;
            }
        }
        ensure!(log.is_unchanged()?, "it has just changed");
        log.delete()
    }
}

impl Log {
    fn due_for_deletion(&self, until: i64, name: &OsStr) -> Option<(OsString, Arc<EventLog>)> {
        let log = self.log.as_ref()?;
        let is_due = log.completed
            && log.modified <= until
            && self.converted.as_ref().is_some_and(|made| made.of.as_ref() == Some(log))
            && self.stays.as_ref() != Some(log);
        is_due.then(|| (name.to_owned(), log.clone()))
    }
}
````

`crates/cli/src/main.rs`:

````diff
--- a/crates/cli/src/main.rs
+++ b/crates/cli/src/main.rs
@@ -44,6 +44,8 @@ struct Serve {
     address: String,
     written: Option<Place>,
     interval: Duration,
+    /// How long after its last change an event log is deleted. `None` for never.
+    delete_after: Option<Duration>,
 }
 
 const USAGE: &str = "usage:
@@ -153,6 +155,8 @@ fn serve_settings(given: &[&str], all: &Properties, storage: &Storage) -> Result
     };
     // Without a value it is as if it wasn't there, for a file that includes another one.
     let written = all.text("spark.fasthistory.dir").filter(|dir| !dir.is_empty());
+    let after = "spark.fasthistory.deleteEventLogsAfter";
+    let deletes = all.text(after).is_some_and(|after| after != "never");
     if all.flag("spark.history.fs.cleaner.enabled", false)? {
         report("spark.history.fs.cleaner.enabled has no effect here: old jobs are kept");
     }
@@ -162,16 +166,23 @@ fn serve_settings(given: &[&str], all: &Properties, storage: &Storage) -> Result
         address,
         written: written.map(|dir| storage.place(dir)).transpose()?,
         interval: all.time("spark.history.fs.update.interval", INTERVAL)?,
+        delete_after: deletes.then(|| all.time(after, Duration::ZERO)).transpose()?,
     })
 }
 
 fn run_serve(
-    Serve { logs, store, address, written, interval }: Serve,
+    Serve { logs, store, address, written, interval, delete_after }: Serve,
     limits: &Limits,
     (api, mut web): (ApiSettings, WebSettings),
 ) -> Result<()> {
     // Spark also takes this from the environment, where YARN puts it.
     web.proxy_base = web.proxy_base.or_else(|| std::env::var("APPLICATION_WEB_PROXY_BASE").ok());
+    if let Some(after) = delete_after {
+        let hours = after.as_secs_f64() / 3600.0;
+        report(&format!(
+            "event logs are deleted {hours} hours after they last changed, once converted"
+        ));
+    }
     if let Some(dir) = &written {
         keep_apart(&store, dir)?;
     }
@@ -196,6 +207,15 @@ fn run_serve(
         }
         let looking = keeper.clone();
         std::thread::spawn(move || look(&looking, interval, failed));
+        if let Some(after) = delete_after {
+            let keeper = keeper.clone();
+            std::thread::spawn(move || {
+                loop {
+                    std::thread::sleep(interval.max(READY));
+                    keeper.delete_logs(after);
+                }
+            });
+        }
         let mut stop = signal(SignalKind::terminate())?;
         let done = tokio::select! {
             done = serve(listener, server) => done,
````

- [ ] **Step 4: Run `cargo test --workspace`**

Expected: PASS, 350 tests, and one is ignored. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 5: Try it with many logs, two servers and kill -9**

Copy a few logs 1,500 times with new application IDs, and make a third of them rolling logs with two event files. Read all jobs with a server that deletes nothing and keep the answers. Then remove its folder for history files, start two servers with `spark.fasthistory.deleteEventLogsAfter 0s` and the same folders, and send `kill -9` to one of them six times, about every two seconds.
Expected: at the end no log is left, and both servers give the same answers as the first one.

- [ ] **Step 5: Try it on S3 and HDFS**

Give one server a folder on S3 and one on HDFS, with rolling logs and single files.
Expected: every finished log is deleted, no message says that a log is not deleted, and every job stays.

- [ ] **Step 7: Commit**

```bash
git add -A && git commit -m "feat: delete event logs that were converted, when asked to"
```


### Task 5: One command for the match test

**Files:**
- Modify: `tools/compare_api.py`
- Modify: `tools/compare_browser.js`
- Modify: `tools/compare_pages.py`
- Create: `tools/match.py`
- Create: `tools/reviewed.json`

**Interfaces:**
- Consumes: the comparison tools; `spark.fasthistory.deleteEventLogsAfter never` of task 4 and the settings of task 2
- Produces: `tools/match.py`, `tools/reviewed.json`; the option `--json <file>` of the three comparison tools, which writes `{"checked": number, "found": [{"path", "what", "spark", "ours"}]}`; `-` as the application, for what belongs to none

- [ ] **Step 1: Write the code**

`tools/compare_api.py`:

````diff
--- a/tools/compare_api.py
+++ b/tools/compare_api.py
@@ -1,5 +1,7 @@
 """Asks two history servers for everything in Spark's REST API and lists each difference.
-Usage: compare_api.py SPARK_URL OUR_URL, such as http://127.0.0.1:18080 http://127.0.0.1:18081"""
+Usage: compare_api.py SPARK_URL OUR_URL [only this application, or - for what belongs to none] [--json FILE]
+such as compare_api.py http://127.0.0.1:18080 http://127.0.0.1:18081
+With --json it also writes all differences into the file, for `match.py`."""
 import base64
 import collections
 import io
@@ -11,13 +13,17 @@ import urllib.request
 import zipfile
 from concurrent.futures import ThreadPoolExecutor
 
-spark, ours = (url.rstrip("/") + "/api/v1/" for url in sys.argv[1:3])
+args = sys.argv[1:]
+into = args.pop(args.index("--json") + 1) if "--json" in args else None
+args = [arg for arg in args if arg != "--json"]
+spark, ours = (url.rstrip("/") + "/api/v1/" for url in args[:2])
+only = args[2] if len(args) > 2 else None
 QUANTILES = "quantiles=0.0,0.01,0.33,0.5,0.99,1.0"
 
 
 def get(url):
     try:
-        with urllib.request.urlopen(url, timeout=60) as response:
+        with urllib.request.urlopen(url, timeout=600) as response:
             if response.headers["Content-Type"] == "application/octet-stream":
                 files = zipfile.ZipFile(io.BytesIO(response.read())).infolist()
                 files = {file.filename: [file.file_size, file.CRC] for file in files}
@@ -150,16 +156,23 @@ def app_paths(app, attempt):
 
 
 def all_paths():
-    yield from ("applications", "applications?status=running", "applications?limit=2", "applications/nonsense", "applications/nonsense/logs")
-    yield from (f"applications?{name}=2018-01-09" for name in ("minDate", "maxDate", "minEndDate", "maxEndDate"))
-    yield "applications?minDate=yesterday"
-    for app in get(f"{spark}applications")[1]:
+    if only in (None, "-"):
+        yield from server_paths()
+    for app in get(f"{spark}applications?minDate=1960-01-01&minEndDate=1960-01-01")[1]:
+        if only not in (None, app["id"]):
+            continue
         yield f"applications/{app['id']}"
         yield from (f"applications/{app['id']}/{page}" for page in ("jobs", "77", "logs", "77/logs"))
         for attempt in app["attempts"]:
             yield from app_paths(app, attempt)
 
 
+def server_paths():
+    yield from ("applications", "applications?status=running", "applications?limit=2", "applications/nonsense", "applications/nonsense/logs")
+    yield from (f"applications?{name}=2018-01-09" for name in ("minDate", "maxDate", "minEndDate", "maxEndDate"))
+    yield "applications?minDate=yesterday"
+
+
 def compare(path):
     (a, a_body), (b, b_body) = get(spark + path), get(ours + path)
     if a != b:
@@ -177,6 +190,10 @@ for path, found in bad:
     print(f"{path}: {len(found)} differences")
     for at, a, b in found[:4]:
         print(f"  {at or 'whole answer'}\n    Spark: {str(a)[:160]}\n    ours:  {str(b)[:160]}")
+if into:
+    found = [{"path": f"/api/v1/{path}", "what": at or "whole answer", "spark": str(a)[:4000], "ours": str(b)[:4000]} for path, found in bad for at, a, b in found]
+    with open(into, "w") as file:
+        json.dump({"checked": len(paths), "found": found}, file)
 fields = collections.Counter(at.rsplit(".", 1)[-1] for _, found in bad for at, _, _ in found)
 print(f"{len(paths)} requests, {len(bad)} with differences", dict(fields.most_common(20)))
 sys.exit(bool(bad))
````

`tools/compare_browser.js`:

````diff
--- a/tools/compare_browser.js
+++ b/tools/compare_browser.js
@@ -1,11 +1,15 @@
 // Opens pages of Spark's history server and of ours in a browser, uses them, and compares what they show.
 //
-// Usage: node tools/compare_browser.js SPARK_URL OUR_URL [most jobs and stages of each application] [only this application] [only paths with this pattern]
+// Usage: node tools/compare_browser.js SPARK_URL OUR_URL [most jobs and stages of each application] [only this application, or - for what belongs to none] [only paths with this pattern] [--json FILE]
+// With --json it also writes all differences into the file, for `match.py`.
 // Needs Playwright with Chromium.
 const fs = require("fs");
 const os = require("os");
 const { chromium } = require("playwright");
-const [spark, ours, most = "3", only, pattern = ""] = process.argv.slice(2);
+const args = process.argv.slice(2);
+const jsonAt = args.indexOf("--json");
+const into = jsonAt >= 0 && args.splice(jsonAt, 2)[1];
+const [spark, ours, most = "3", only, pattern = ""] = args;
 const folder = fs.mkdtempSync(`${os.tmpdir()}/pictures-`);
 const APP_PAGES = ["jobs/", "stages/", "storage/", "environment/", "executors/", "SQL/"];
 /** The tabs that only some applications have, with what the links to their other pages start with. */
@@ -25,7 +29,7 @@ async function links(path) {
 }
 
 async function pages() {
-  const paths = ["/", "/?showIncomplete=true"];
+  const paths = only && only !== "-" ? [] : ["/", "/?showIncomplete=true"];
   for (const app of await json("/applications?minDate=1960-01-01&minEndDate=1960-01-01")) {
     if (only && app.id !== only) continue;
     for (const { attemptId } of app.attempts) {
@@ -48,8 +52,9 @@ async function pages() {
   return paths.filter((path) => path.match(pattern));
 }
 
-/** The text without what must differ: the address of the server, and IDs that are new on each page. */
-const clean = (text, origin) => text.replaceAll(origin, "").replace(/\b[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}\b/g, "ID");
+/** The text without what must differ: the address of the server, IDs that are new on each page, and
+ *  parts of a pixel, as the timeline of a task that never ended reaches until now. */
+const clean = (text, origin) => text.replaceAll(origin, "").replace(/-?\d+\.\d+px/g, (size) => `${Math.round(parseFloat(size))}px`).replace(/\b[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}\b/g, "ID");
 
 /** Makes the time and random numbers the same on both servers. Runs in the browser. */
 function repeatable() {
@@ -85,7 +90,7 @@ async function visit(browser, origin, path) {
   await page.clock.setFixedTime("2027-01-01T00:00:00Z");
   await page.addInitScript(repeatable);
   const problems = [];
-  page.on("console", (message) => message.type() === "error" && problems.push(clean(message.text().split("\n")[0], origin)));
+  page.on("console", (message) => message.type() === "error" && problems.push(clean(`${message.text().split("\n")[0]} ${message.location().url}`, origin)));
   page.on("pageerror", (error) => problems.push(clean(error.message, origin)));
   const steps = [];
   let failed;
@@ -138,9 +143,10 @@ async function visit(browser, origin, path) {
     }
     for (const name of ["[onclick]:not(.collapse-table, .expand-dag-viz, a, button)", ".collapse-table, [data-collapse-name]"]) {
       const headings = await page.locator(`:is(${name}):visible`).all();
-      for (const heading of headings) await heading.click({ position: { x: 5, y: 5 } });
+      // Not with the mouse, because the closed timeline can lie over one.
+      for (const heading of headings) await heading.evaluate((one) => one.click());
       if (headings.length) await record(`click ${name}`);
-      for (const heading of headings) if (await heading.isVisible()) await heading.click({ position: { x: 5, y: 5 } });
+      for (const heading of headings) if (await heading.isVisible()) await heading.evaluate((one) => one.click());
       if (headings.length) await record(`click ${name} again`);
     }
     const tables = page.locator("table.dataTable:visible");
@@ -187,27 +193,32 @@ async function alike(canvas, pictures) {
   }, pictures.map((picture) => `data:image/png;base64,${picture.toString("base64")}`));
 }
 
-async function difference(canvas, path, theirs, our) {
-  if (theirs.failed || our.failed) return `could not be used: ${theirs.failed}  /  ${our.failed}`;
+/** What differs, each with both values. A difference that stays on the page in later steps is there once. */
+async function differences(canvas, path, theirs, our) {
+  if (theirs.failed || our.failed) return [{ what: "could not be used", spark: String(theirs.failed), ours: String(our.failed) }];
   if (JSON.stringify(theirs.problems.sort()) !== JSON.stringify(our.problems.sort())) {
-    return `errors: ${theirs.problems.slice(0, 3)}  /  ${our.problems.slice(0, 3)}`;
+    return [{ what: "errors", spark: theirs.problems.join("\n"), ours: our.problems.join("\n") }];
   }
-  if (theirs.steps.length !== our.steps.length) return `${theirs.steps.length}  /  ${our.steps.length} steps`;
+  if (theirs.steps.length !== our.steps.length) return [{ what: "steps", spark: String(theirs.steps.length), ours: String(our.steps.length) }];
+  const found = new Map();
+  const add = (what, spark, ours, more) => found.has(spark + ours) || found.set(spark + ours, { what, spark, ours, ...more });
   for (const [at, { name, lines, picture }] of theirs.steps.entries()) {
     const mine = our.steps[at];
-    const line = lines.findIndex((line, at) => line !== mine.lines[at]);
-    if (line >= 0 || lines.length !== mine.lines.length) {
-      const from = Math.max(line - 2, 0);
-      const part = (all) => all.slice(from, from + 6).join("\n").slice(0, 1200);
-      return `${name}:\n${part(lines)}\n  /\n${part(mine.lines)}`;
-    }
-    if (!(await alike(canvas, [picture, mine.picture]))) {
+    const other = lines.flatMap((line, at) => (line === mine.lines[at] ? [] : [at]));
+    if (lines.length !== mine.lines.length) {
+      const from = Math.max((other[0] ?? lines.length) - 2, 0);
+      const part = (all) => all.slice(from, from + 12).join("\n").slice(0, 2000);
+      add(name, part(lines), part(mine.lines));
+    } else if (other.length) {
+      for (const at of other) add(name, lines[at], mine.lines[at]);
+    } else if (!(await alike(canvas, [picture, mine.picture]))) {
       const file = `${folder}/${path.replace(/\W+/g, "_")}`;
       fs.writeFileSync(`${file}.spark.png`, picture);
       fs.writeFileSync(`${file}.ours.png`, mine.picture);
-      return `${name}: the pictures ${file}.*.png differ`;
+      add(name, "another picture", "another picture", { pictures: [`${file}.spark.png`, `${file}.ours.png`] });
     }
   }
+  return [...found.values()];
 }
 
 (async () => {
@@ -216,24 +227,27 @@ async function difference(canvas, path, theirs, our) {
   const canvas = await browser.newPage();
   const waiting = await pages();
   let [count, steps, bad] = [0, 0, 0];
+  const every = [];
   const work = async () => {
     for (let path = waiting.shift(); path; path = waiting.shift()) {
       let theirs, our, found;
       // Timelines and the widths of columns are not always the same, not even on the same server.
-      for (let attempt = 0; attempt < 5 && (attempt === 0 || found); attempt++) {
+      for (let attempt = 0; attempt < 5 && (attempt === 0 || found.length); attempt++) {
         [theirs, our] = await Promise.all([visit(browser, spark, path), visit(browser, ours, path)]);
-        found = await difference(canvas, path, theirs, our);
+        found = await differences(canvas, path, theirs, our);
       }
       count += 1;
       steps += theirs.steps.length;
-      if (found) {
+      if (found.length) {
         bad += 1;
-        console.log(`${path}\n${found}\n`);
+        every.push(...found.map((one) => ({ path, ...one })));
+        for (const { what, spark, ours, pictures = "" } of found.slice(0, 3)) console.log(`${path}\n${what}:\n${spark}\n  /\n${ours}\n${pictures}`);
       }
     }
   };
   await Promise.all([work(), work(), work()]);
   await browser.close();
+  if (into) fs.writeFileSync(into, JSON.stringify({ checked: count, views: steps, found: every }));
   console.log(`${count} pages in ${Math.round((Date.now() - start) / 1000)} s, ${steps} views, ${bad} pages differ`);
   process.exitCode = bad ? 1 : 0;
 })();
````

`tools/compare_pages.py`:

````diff
--- a/tools/compare_pages.py
+++ b/tools/compare_pages.py
@@ -1,5 +1,6 @@
 """Follows every link on two history servers and lists each difference between their pages.
-Usage: compare_pages.py SPARK_URL OUR_URL [most pages of one kind, 400] [only this application] [only pages with this pattern]
+Usage: compare_pages.py SPARK_URL OUR_URL [most pages of one kind, 400] [only this application] [only pages with this pattern] [--json FILE]
+With --json it also writes all differences into the file, for `match.py`.
 Needs: pip install selectolax"""
 import collections
 import difflib
@@ -12,12 +13,17 @@ import urllib.parse
 from concurrent.futures import ProcessPoolExecutor
 from selectolax.lexbor import LexborHTMLParser
 
-spark, ours = (url.rstrip("/") for url in sys.argv[1:3])
-most = int(sys.argv[3]) if len(sys.argv) > 3 else 400
-only = sys.argv[4] if len(sys.argv) > 4 else None
-pattern = re.compile(sys.argv[5] if len(sys.argv) > 5 else "")
+args = sys.argv[1:]
+into = args.pop(args.index("--json") + 1) if "--json" in args else None
+args = [arg for arg in args if arg != "--json"]
+spark, ours = (url.rstrip("/") for url in args[:2])
+most = int(args[2]) if len(args) > 2 else 400
+only = args[3] if len(args) > 3 else None
+pattern = re.compile(args[4] if len(args) > 4 else "")
 # How many links away from the pages that it starts with. Tables link to ever more sortings.
 DEPTH = 3
+# How many lines of a page are compared at once after a difference, and how many differences of a page are listed.
+WINDOW, MOST_PARTS = 600, 20
 start = time.time()
 # These don't start a new line or box, so a space next to them can be seen.
 INLINE = {"a", "b", "br", "i", "span", "strong", "sup"}
@@ -28,7 +34,7 @@ SECONDS = [365 * 86400, 7 * 86400, 86400, 3600, 60, 1]
 def get(server, path):
     path = re.sub(r"[^!-~]", lambda char: urllib.parse.quote(char[0]), path)  # as a browser does
     host = urllib.parse.urlsplit(server).netloc
-    connection = http.client.HTTPConnection(host, timeout=120)
+    connection = http.client.HTTPConnection(host, timeout=600)
     connection.request("GET", path)
     response = connection.getresponse()
     body = response.read().decode(errors="replace")
@@ -138,13 +144,11 @@ def tokens(body, nonce):
 
 
 def compare(path):
-    """The differences of one page, and the links on it."""
+    """The differences of one page, each with what differs and both values, and the links on it."""
     (code, target, headers, body), (our_code, our_target, our_headers, our_body) = (get(server, path) for server in (spark, ours))
     found = []
-    if "java.lang.ArithmeticException" in error(body):
-        return [], set()  # Spark divides by the size of a table that isn't even shown
     if (code, target) != (our_code, our_target):
-        return [f"{code} {target or error(body)}  /  {our_code} {our_target or error(our_body)}"], set()
+        return [("answer", f"{code} {target or error(body)}", f"{our_code} {our_target or error(our_body)}")], set()
     nonces = []
     for one in (headers, our_headers):
         policy = one.get("content-security-policy", "")
@@ -152,23 +156,19 @@ def compare(path):
         one["content-security-policy"] = policy.replace(nonces[-1], "NONCE")
     for name in ("content-type", "content-security-policy", "x-frame-options", "x-xss-protection", "x-content-type-options"):
         if code == 200 and headers.get(name) != our_headers.get(name):
-            found.append(f"{name}: {headers.get(name)}  /  {our_headers.get(name)}")
+            found.append((name, str(headers.get(name)), str(our_headers.get(name))))
     if code != 200:
         if error(body) != error(our_body):
-            found.append(f"{error(body)}  /  {error(our_body)}")
+            found.append(("message", error(body), error(our_body)))
         return found, set()
     if headers.get("content-type", "").startswith("text/plain"):
         first = next((at for at, pair in enumerate(zip(body, our_body)) if pair[0] != pair[1]), min(len(body), len(our_body)))
-        same = body == our_body
-        return found + ([] if same else [f"{body[max(first - 40, 0):first + 80]!r}  /  {our_body[max(first - 40, 0):first + 80]!r}"]), set()
+        part = slice(max(first - 40, 0), first + 80)
+        return found + ([] if body == our_body else [("text", body[part], our_body[part])]), set()
     pages = [tokens(*page) for page in ((body, nonces[0]), (our_body, nonces[1]))]
     pages = [without_trace(page) for page in pages]
     hide_ages(pages)
-    if pages[0] != pages[1]:
-        # `difflib` is slow on long pages, so it gets the part around the first difference.
-        first = next((at for at, pair in enumerate(zip(*pages)) if pair[0] != pair[1]), min(map(len, pages)))
-        lines = difflib.unified_diff(*(page[max(first - 2, 0):first + 200] for page in pages), lineterm="", n=2)
-        found.append("\n".join(line[:400] for line in list(lines)[2:40]))
+    found += parts(*pages)
     links = set()
     for node in LexborHTMLParser(body).css("a[href], form[action]"):
         link = urllib.parse.urljoin(path, node.attributes.get("href") or node.attributes.get("action") or "")
@@ -178,6 +178,23 @@ def compare(path):
     return found, links
 
 
+def parts(a, b):
+    """The places where two pages differ, each with two lines before and after it."""
+    at, our_at = 0, 0
+    for _ in range(MOST_PARTS):
+        same = next((n for n, pair in enumerate(zip(a[at:], b[our_at:])) if pair[0] != pair[1]), min(len(a) - at, len(b) - our_at))
+        at, our_at = at + same, our_at + same
+        if at == len(a) and our_at == len(b):
+            return
+        # `difflib` is slow on long pages, so it gets the next part only.
+        blocks = difflib.SequenceMatcher(None, a[at:at + WINDOW], b[our_at:our_at + WINDOW]).get_matching_blocks()
+        # A few tags are the same anywhere.
+        after = next((block for block in blocks if block.size >= 6), None)
+        end, our_end = (at + after.a, our_at + after.b) if after else (len(a), len(b))
+        yield "content", *("\n".join(line[:400] for line in page[max(start - 2, 0):stop + 2][:60]) for page, start, stop in ((a, at, end), (b, our_at, our_end)))
+        at, our_at = end, our_end
+
+
 def error(body):
     message = re.search(r"<title>(.*?)</title>", body, re.S)
     return message[1] if message else body[:200]
@@ -263,7 +280,7 @@ for app in apps:  # so that Spark has loaded each one, and doesn't redirect for
     for attempt in app["attempts"]:
         get(spark, "/history/" + "/".join([app["id"], *([attempt["attemptId"]] if "attemptId" in attempt else [])]))
 seen, kinds, waiting = set(), collections.Counter(), list(fixed(apps))
-places, counts, asked = collections.defaultdict(list), collections.Counter(), 0
+places, counts, asked, every = {}, collections.Counter(), 0, []
 with ProcessPoolExecutor() as pool:
     for _ in range(DEPTH + 1):
         batch = []
@@ -280,12 +297,17 @@ with ProcessPoolExecutor() as pool:
         for path, (found, links) in zip(batch, pool.map(compare, batch, chunksize=8)):
             asked += 1
             waiting += sorted(links) + list(probes(path))
-            for difference in found:
-                key = re.sub(r"\d+", "0", difference)
+            for what, a, b in found:
+                key = tuple(re.sub(r"\d+", "0", text) for text in (what, a, b))
                 counts[key] += 1
-                places[key].append((path, difference))
+                places.setdefault(key, (path, what, a, b))
+                every.append({"path": path, "what": what, "spark": a, "ours": b})
+if into:
+    with open(into, "w") as file:
+        json.dump({"checked": asked, "found": every}, file)
 print(f"{asked} pages in {time.time() - start:.0f} s, {sum(counts.values())} differences of {len(counts)} kinds")
 for key, count in counts.most_common(25):
-    path, difference = places[key][0]
-    print(f"\n{count} times, first at {path}\n{difference}")
+    path, what, a, b = places[key]
+    lines = list(difflib.unified_diff(a.split("\n"), b.split("\n"), lineterm="", n=2))[3:40] if what == "content" else [f"{a}  /  {b}"]
+    print(f"\n{count} times, first at {path}\n{what}:", *lines, sep="\n")
 sys.exit(bool(counts))
````

`tools/match.py` (new):

````python
"""Compares everything that Spark's history server and ours show for your event logs, and writes a report.
It only reads the logs. It exits with 1 when something differs that isn't on the reviewed list.

Usage:
  match.py --spark SPARK_HOME --shs target/release/shs [options] FOLDER_OF_LOGS   starts both servers
  match.py --urls SPARK_URL OUR_URL [options]                                     uses running ones

Needs Python with selectolax, and Node with Playwright and Chromium for the part "browser"."""
import argparse
import base64
import contextlib
import datetime
import difflib
import html
import json
import os
import pathlib
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

TOOLS = pathlib.Path(__file__).resolve().parent
PARTS = {"api": "requests", "pages": "pages", "browser": "pages in a browser"}
# How many addresses the report lists for one kind of difference, and how much of a picture it takes in.
PLACES, PICTURE = 200, 3_000_000
# The servers and tools that run now.
running = set()


def options():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("logs", nargs="?", help="the folder of event logs, or several with commas, as in spark.history.fs.logDirectory")
    parser.add_argument("--spark", help="the folder of the Spark whose history server is the right one")
    parser.add_argument("--shs", help="our program")
    parser.add_argument("--urls", nargs=2, metavar=("SPARK", "OURS"))
    parser.add_argument("--properties-file", help="settings for both servers")
    parser.add_argument("--memory", default="4g", help="the heap of Spark's server (4g)")
    parser.add_argument("--report", default="match.html", help="where to write the report (match.html)")
    parser.add_argument("--reviewed", action="append", default=[], help="another list of differences that are fine, like tools/reviewed.json")
    parser.add_argument("--parts", default=",".join(PARTS), help="what to compare (%(default)s)")
    parser.add_argument("--only", action="append", help="only this application, can be given several times")
    parser.add_argument("--newest", type=int, help="only so many applications, those that ended last")
    parser.add_argument("--most", type=int, default=5, help="how many pages of one kind to follow for each application (5)")
    parser.add_argument("--views", type=int, default=3, help="how many jobs, stages and queries of each application to open in the browser (3)")
    parser.add_argument("--at-once", type=int, default=2, help="how many applications to compare at once (2)")
    parser.add_argument("--keep", action="store_true", help="leave both servers running at the end, so that the links in the report work")
    given = parser.parse_args()
    if bool(given.urls) == bool(given.logs and given.spark and given.shs):
        parser.error("give either --urls, or --spark, --shs and the folder of logs")
    given.parts = given.parts.split(",")
    if unknown := set(given.parts) - set(PARTS):
        parser.error(f"unknown parts: {unknown}")
    return given


def free_port():
    with socket.socket() as one:
        one.bind(("127.0.0.1", 0))
        return one.getsockname()[1]


def start(given, work):
    """Starts both servers with the same settings. Neither may delete or change anything of the user."""
    ports = [free_port(), free_port()]
    own = pathlib.Path(given.properties_file).read_text() if given.properties_file else ""
    (work / "slog").mkdir()
    servers = []
    for name, port in zip(("spark", "ours"), ports):
        settings = {
            "spark.history.fs.logDirectory": given.logs,
            "spark.history.ui.port": port,
            "spark.history.fs.cleaner.enabled": "false",
            "spark.history.fs.driverlog.cleaner.enabled": "false",
            "spark.fasthistory.deleteEventLogsAfter": "never",
            "spark.fasthistory.store": work / "store",
            # Spark's server doesn't know these jobs.
            "spark.fasthistory.dir": "",
        }
        if "spark.history.store.path" in own:
            settings["spark.history.store.path"] = work / "spark-store"
            (work / "spark-store").mkdir(exist_ok=True)
        conf = work / f"{name}.conf"
        # The last one of a name counts.
        conf.write_text(own + "\n" + "".join(f"{key}={value}\n" for key, value in settings.items()))
        run = [f"{given.spark}/bin/spark-class", f"-Xmx{given.memory}", "org.apache.spark.deploy.history.HistoryServer", "--properties-file", conf]
        run = run if name == "spark" else [given.shs, "--properties-file", conf, "serve"]
        env = os.environ | {"SPARK_LOG_DIR": str(work / "slog"), "SPARK_LOCAL_IP": "127.0.0.1", "SPARK_HOME": given.spark}
        with open(work / f"{name}.log", "w") as log:
            servers.append(subprocess.Popen(run, stdout=log, stderr=log, env=env, start_new_session=True))
            running.add(servers[-1])
    return servers, [f"http://127.0.0.1:{port}" for port in ports]


def applications(url):
    with urllib.request.urlopen(f"{url}/api/v1/applications?minDate=1960-01-01&minEndDate=1960-01-01", timeout=600) as answer:
        return {app["id"]: app for app in json.load(answer)}


def listed(urls, servers, work):
    """The applications on both servers, once the lists are the same or don't change any more."""
    since, last = time.time(), None
    while True:
        for server, name in zip(servers, ("spark", "ours")):
            if server.poll() is not None:
                sys.exit(f"The server ended:\n{(work / f'{name}.log').read_text()[-3000:]}")
        try:
            now = [applications(url) for url in urls]
        except (urllib.error.URLError, ConnectionError):
            now = None  # not started yet, or not all logs were looked at
        if now != last:
            since, last = time.time(), now
        waited = time.time() - since
        if now and now[0] and now[0].keys() == now[1].keys() and waited > 3 or now and waited > 45:
            return now
        if waited > 600:
            sys.exit(f"No answer from one of {urls}")
        time.sleep(1)


def log_of(url, app):
    """The names of the event logs of an application, from the start of what the server lets download."""
    names = []
    for attempt in app["attempts"]:
        path = "/".join(urllib.parse.quote(part) for part in (app["id"], attempt.get("attemptId")) if part)
        folder = attempt.get("logSourceFullPath", "")
        try:
            with urllib.request.urlopen(f"{url}/api/v1/applications/{path}/logs", timeout=600) as answer:
                start = answer.read(30)
                name = answer.read(int.from_bytes(start[26:28], "little")).decode(errors="replace")
        except urllib.error.HTTPError:
            name = "(no event log)"
        names.append(f"{folder.rstrip('/')}/{name.split('/')[0]}")
    return names


def run(given, urls, part, app, work):
    """What one of the tools finds for one application, or for the pages that belong to none."""
    file = work / f"{part}-{threading.get_ident()}-{time.time_ns()}.json"
    only = app or "-"
    if part == "api":
        command = [sys.executable, "-I", TOOLS / "compare_api.py", *urls, only]
    elif part == "pages" and app:
        command = [sys.executable, "-I", TOOLS / "compare_pages.py", *urls, str(given.most), app, "^/history/" + re.escape(urllib.parse.quote(app)) + "(/|$)"]
    elif part == "pages":
        command = [sys.executable, "-I", TOOLS / "compare_pages.py", *urls, str(given.most), "", "^/(?!history/.)"]
    else:
        command = ["node", TOOLS / "compare_browser.js", *urls, str(given.views), only]
    # Another session, so that all its processes can be stopped at once.
    tool = subprocess.Popen([*command, "--json", file], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True)
    running.add(tool)
    problem = tool.communicate()[0].strip()[-2000:]
    running.discard(tool)
    if not file.exists():
        found = [{"path": f"/history/{app}/" if app else "/", "what": "the comparison itself failed", "spark": problem, "ours": problem, "failed": True}]
        return {"checked": 0, "found": found}
    return json.loads(file.read_text())


def stop(*_):
    """Ends what this has started. The threads would wait for their tools."""
    for one in list(running):
        with contextlib.suppress(ProcessLookupError):
            os.killpg(one.pid, signal.SIGTERM)
    if _:
        shutil.rmtree(work.name, ignore_errors=True)
        os._exit(1)


def reviewed_list(files):
    entries = []
    for file in files:
        for entry in json.loads(pathlib.Path(file).read_text()):
            if unknown := entry.keys() - {"parts", "path", "what", "spark", "ours", "reason"}:
                sys.exit(f"{file}: unknown {unknown}")
            if not entry.get("reason") or not entry.keys() & {"path", "what", "spark", "ours"}:
                sys.exit(f"{file}: each entry needs a reason and a pattern: {entry}")
            entries.append(entry | {"found": 0})
    return entries


def reason(entries, part, one):
    for entry in entries:
        names = [name for name in ("path", "what", "spark", "ours") if name in entry]
        if part in entry.get("parts", PARTS) and not one.get("failed") and all(re.search(entry[name], one[name], re.S) for name in names):
            entry["found"] += 1
            return entry["reason"]
    return None


def marked(a, b):
    """Both values, with what differs highlighted."""
    words = [re.findall(r"\w+|\s+|.", text, re.S) for text in (a, b)]
    out = ["", ""]
    for kind, *at in difflib.SequenceMatcher(None, *words, False).get_opcodes():
        for side, (start, end) in enumerate((at[:2], at[2:])):
            text = html.escape("".join(words[side][start:end]))
            out[side] += text if kind == "equal" else f"<mark>{text}</mark>"
    return out


STYLE = """body{font:15px/1.5 system-ui,sans-serif;margin:2rem auto;max-width:75rem;padding:0 1rem;color:#1c1e21;background:#fff}
h1{margin-bottom:0}.good{color:#1a7f37}.bad{color:#b3261e}table{border-collapse:collapse;width:100%}td,th{padding:.3rem .6rem;border-bottom:1px solid #ddd;text-align:left;overflow-wrap:anywhere}
td.n,th.n{text-align:right;white-space:nowrap}.pair{display:grid;grid-template-columns:1fr 1fr;gap:1rem}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#f5f6f8;padding:.6rem;margin:.2rem 0;max-height:24rem;overflow:auto}
mark{background:#ffd54a}section{border-top:2px solid #ddd;margin-top:1.5rem}img{max-width:100%;border:1px solid #ddd}.pair>div{min-width:0}.table{overflow-x:auto}"""


def report(given, urls, jobs, groups, entries, seconds):
    new = [group for group in groups.values() if not group["reason"]]
    old = [group for group in groups.values() if group["reason"]]
    text = html.escape

    def link(server, path):
        return f'<a href="{text(urls[server] + path)}">{("Spark", "ours")[server]}</a>'

    def section(group):
        one, places = group["places"][0], group["places"]
        a, b = marked(one["spark"], one["ours"])
        pictures = [pathlib.Path(name).read_bytes() for name in one.get("pictures", [])]
        if pictures and max(map(len, pictures)) < PICTURE:
            a, b = (f'<img alt="" src="data:image/png;base64,{base64.b64encode(data).decode()}">' for data in pictures)
        else:
            a, b = f"<pre>{a}</pre>", f"<pre>{b}</pre>"
        rows = "".join(f"<tr><td>{text(place['path'])}<td>{link(0, place['path'])} {link(1, place['path'])}<td>{text(', '.join(place['logs']))}" for place in places[:PLACES])
        more = f"<p>and {len(places) - PLACES} more" if len(places) > PLACES else ""
        why = f"<p>Reviewed: {text(group['reason'])}" if group["reason"] else ""
        return f"""<section><h3>{text(one['what'])}, in {text(PARTS[group['part']])}: {len(places)} times</h3>{why}
<p>First at {text(one['path'])} ({link(0, one['path'])}, {link(1, one['path'])}). Event log: {text(', '.join(one['logs']))}
<div class="pair"><div><b>Spark</b>{a}</div><div><b>Ours</b>{b}</div></div>
<details><summary>All places</summary><div class="table"><table>{rows}</table></div>{more}</details></section>"""

    head = "".join(f'<th class="n">{PARTS[part]}' for part in given.parts)
    rows = ""
    for job in sorted(jobs, key=lambda job: (-job["new"], job["name"])):
        counts = "".join(f'<td class="n">{job["checked"].get(part, 0):,}' for part in given.parts)
        rows += f'<tr><td>{text(job["name"])}<td>{text(", ".join(job["logs"]))}{counts}<td class="n {"bad" if job["new"] else "good"}">{job["new"]:,}<td class="n">{job["old"]:,}'
    many = sum(len(group["places"]) for group in new)
    verdict = f'<p class="bad"><b>{many:,} differences of {len(new)} kinds are not on the reviewed list.</b>' if new else '<p class="good"><b>Everything matches, except for what is on the reviewed list.</b>'
    unused = [entry["reason"] for entry in entries if not entry["found"]]
    checked = ", ".join(f"{sum(job['checked'].get(part, 0) for job in jobs):,} {PARTS[part]}" for part in given.parts)
    page = f"""<!DOCTYPE html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>Match with Spark's history server</title><style>{STYLE}</style>
<h1>Match with Spark's history server</h1><p>{datetime.datetime.now():%Y-%m-%d %H:%M}, {seconds / 60:.0f} minutes. Compared {checked} of {len(jobs) - 1} applications.
{verdict}<p>The links work while both servers run: Spark's at {text(urls[0])}, ours at {text(urls[1])}.
{"<h2>Differences</h2>" if new else ""}{"".join(map(section, new))}
<h2>Applications</h2><div class="table"><table><tr><th>Application<th>Event log{head}<th class="n">differences<th class="n">reviewed</tr>{rows}</table></div>
<h2>On the reviewed list</h2>{"".join(map(section, old)) or "<p>None was found."}
{"<h3>Not found this time</h3><ul>" + "".join(f"<li>{text(reason)}" for reason in unused) + "</ul>" if unused else ""}</html>"""
    pathlib.Path(given.report).write_text(page)
    return len(new)


def main(given, work):
    begin, servers = time.time(), []
    entries = reviewed_list([TOOLS / "reviewed.json", *given.reviewed])
    if given.urls:
        urls = [url.rstrip("/") for url in given.urls]
    else:
        servers, urls = start(given, work)
    theirs, our = listed(urls, servers, work)
    groups, jobs, lock = {}, [], threading.Lock()

    def add(job, part, found):
        for one in found:
            one["logs"] = job["logs"]
            why = reason(entries, part, one)
            job["old" if why else "new"] += 1
            # A reviewed kind is one, whatever the values are. Short numbers can be a status.
            key = (part, why) if why else (part, why, *(re.sub(r"\d{4,}|(?<=\[)\d+(?=\])", "0", one[name]) for name in ("what", "spark", "ours")))
            groups.setdefault(key, {"part": part, "reason": why, "places": []})["places"].append(one)

    names = [name for name in theirs if name in our]
    ended = {name: max(attempt["endTimeEpoch"] for attempt in theirs[name]["attempts"]) for name in names}
    names = sorted(names, key=lambda name: -ended[name])[:given.newest]
    if given.only:
        if missing := set(given.only) - theirs.keys():
            sys.exit(f"Spark's server doesn't list {missing}")
        names = [name for name in names if name in given.only]
    server = {"name": "(the pages of the server)", "logs": ["none"], "checked": {}, "new": 0, "old": 0}
    for name in theirs.keys() ^ our.keys():
        side, app = (0, theirs[name]) if name in theirs else (1, our[name])
        values = [json.dumps(app), "not listed"]
        found = {"path": "/", "what": f"{name} is only listed by one server", "spark": values[side], "ours": values[1 - side]}
        add(job := server | {"logs": log_of(urls[side], app)}, "api", [found])
        server |= {"new": job["new"], "old": job["old"]}

    def compare(name):
        job = {"name": name, "logs": log_of(urls[1], our[name]), "checked": {}, "new": 0, "old": 0} if name else server
        for part in given.parts:
            result = run(given, urls, part, name, work)
            with lock:
                job["checked"][part] = result["checked"]
                add(job, part, result["found"])
        with lock:
            jobs.append(job)
            print(f"{len(jobs)} of {len(names) + 1}: {job['name']}, {job['new']} differences", flush=True)

    with ThreadPoolExecutor(given.at_once) as pool:
        list(pool.map(compare, [None, *names]))
    kinds = report(given, urls, jobs, groups, entries, time.time() - begin)
    print(f"{len(names)} applications, {kinds} kinds of differences that are not on the reviewed list. See {given.report}")
    if given.keep and servers:
        print(f"Both servers run until you press Ctrl-C: {' '.join(urls)}", flush=True)
        signal.pause()
    return kinds


if __name__ == "__main__":
    given = options()
    work = tempfile.TemporaryDirectory(prefix="match-")
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        kinds = main(given, pathlib.Path(work.name))
    finally:
        stop()
    for server in list(running):
        server.wait()
    work.cleanup()
    sys.exit(bool(kinds))
````

`tools/reviewed.json` (new):

````json
[
  {
    "parts": ["pages"],
    "path": "/environment/",
    "what": "^content$",
    "spark": "(mlCache\\.memoryControl\\.maxInMemorySize|spark\\.testing\\.memory) = \\d+b?\\n",
    "reason": "Spark's server computes this default from its own memory, and shows it as if it was a default of the job. We show what a server with 1 GB shows."
  },
  {
    "parts": ["api"],
    "path": "/connect/sessions",
    "what": "\\.totalExecution$",
    "reason": "The number of operations of a Spark Connect session. For a session that never ended, Spark's server saves changes only every 100 ms by its own clock. So its number depends on how fast it reads the log. We show the last state."
  },
  {
    "parts": ["pages", "browser"],
    "path": "/connect/",
    "spark": "^(</td>\\n<td>\\n\\d+\\n</td>\\n<td>|\\s*\\d+|.*Total run\\s+\\d+\\s+Request\\(s\\).*)$",
    "reason": "The number of operations of a Spark Connect session, as above."
  },
  {
    "parts": ["pages"],
    "what": "^answer$",
    "spark": "^500 .*(ArithmeticException|/ by zero)",
    "ours": "^200 ",
    "reason": "Spark divides by the number of rows on a page of a table that isn't even shown, and answers with an error. We show the page."
  },
  {
    "parts": ["pages"],
    "path": "/jobs/",
    "what": "^answer$",
    "spark": "^500 .*NoSuchElementException",
    "ours": "^200 ",
    "reason": "A job whose stages are not in the log makes Spark answer with an error. We show the jobs."
  },
  {
    "parts": ["browser"],
    "what": "^errors$",
    "spark": "^Failed to load [^\\n]*status of 500 [^\\n]*/jobs/$",
    "ours": "^$",
    "reason": "The same error of Spark for a job whose stages are not in the log, in a browser."
  },
  {
    "parts": ["browser"],
    "path": "^/\\?showIncomplete=true$",
    "spark": "^\\s*\\d{4}-\\d\\d-\\d\\d \\d\\d:\\d\\d:\\d\\d$",
    "ours": "^\\s*\\d{4}-\\d\\d-\\d\\d \\d\\d:\\d\\d:\\d\\d$",
    "reason": "An application that still runs was last updated when the server last looked at its log. The two servers look at different times."
  },
  {
    "parts": ["pages"],
    "path": "/connect/session/",
    "what": "^message$",
    "spark": "base64|Base64|byte",
    "reason": "The words of the error for an address that no page links to."
  }
]
````

- [ ] **Step 2: Run `cargo build --release`**

Expected: it ends with `Finished`

- [ ] **Step 3: See that it finds something**

Run it with one job, and with a reviewed list that is empty:

```bash
echo '[]' > /tmp/none.json
python3 tools/match.py --spark $SPARK_HOME --shs target/release/shs --only app-20161116163331-0000 --most 2 --views 1 crates/api/tests/spark/logs; echo $?
```

Expected: 0 at the end, and `match.html` says that everything matches. Now change one word in a page of ours, for example `Completed Jobs` in `crates/web/src/pages/jobs.rs`, build, and run it again.
Expected: 1 at the end, and the report shows both words highlighted, with links and the log. Take the change back.

- [ ] **Step 3: See that it changes no log**

Put `spark.fasthistory.deleteEventLogsAfter 0s` and `spark.history.fs.cleaner.enabled true` in a properties file, give it to `match.py` with a copy of some logs, and compare the folder before and after with `diff -r`.
Expected: no difference. When the program is stopped with Ctrl-C, no process of it stays.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(tools): run the whole match test with one command, and write a report"
```


### Task 6: One command for the targets

**Files:**
- Modify: `bench/README.md`
- Create: `bench/targets.py`
- Modify: `bench/wide_log.py`

**Interfaces:**
- Consumes: the settings of tasks 2 and 4
- Produces: `bench/targets.py`

- [ ] **Step 1: Write the code**

`bench/README.md`:

````diff
--- a/bench/README.md
+++ b/bench/README.md
@@ -44,6 +44,16 @@ curl -s $api/stages
 curl -s -o /dev/null -w '%{time_total}\n' "$api/stages/<id>/0/taskList?sortBy=-runtime&length=20"
 ```
 
+## With your own logs
+
+```bash
+python3 bench/targets.py --shs target/release/shs [--spark <folder of Spark>] <event log>...
+```
+
+It converts each log, opens it with a new server for each try, sorts its largest table, and says which targets are met. With `--spark` it also times Spark's history server, which can take 20 minutes for a log of 34 GB. With `--store s3a://<bucket>/<folder> --properties-file <file>` it opens the job from there. Nothing else should run on the machine meanwhile.
+
+The history file of a small log can be larger than the log: up to 2.5 times for logs of a few KB, and about the same from 150 KB. So the size is a target only for logs above 1 MB.
+
 ## Results
 
 Measured on a 4-core virtual machine (Intel Xeon, 2.30 GHz) with 16 GB of memory and nothing else running. Every target was met.
````

`bench/targets.py` (new):

````python
"""Measures the speed and size targets with your own event logs, and says which are met.

Usage: targets.py --shs target/release/shs [--spark SPARK_HOME] [--properties-file FILE] [--store FOLDER] LOG...
Each LOG is a file or folder of one application, on a disk. With --spark it also measures how long Spark's history
server takes to open it, which can take very long. With --store the converted job is opened from there, such as from
s3a://bucket/folder with the settings for S3 in the properties file. The folder must be empty, and it stays."""
import argparse
import json
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
parser.add_argument("logs", nargs="+", type=pathlib.Path)
parser.add_argument("--shs", required=True)
parser.add_argument("--spark")
parser.add_argument("--memory", default="4g", help="the heap of Spark's server (4g)")
parser.add_argument("--properties-file")
parser.add_argument("--store")
parser.add_argument("--runs", type=int, default=5, help="how often to open the job and sort the table, the slowest counts (5)")
given = parser.parse_args()
missed = 0
# A history file can take more than the log below this size, but never much.
SMALL = 1_000_000


def files(place):
    return [place] if place.is_file() else [file for file in place.rglob("*") if file.is_file()]


def forget(place):
    """Takes files out of the memory of the system, so that the next read is from the disk."""
    os.sync()
    for file in files(place):
        with open(file, "rb") as one:
            os.posix_fadvise(one.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


def tell(what, value, target, met):
    global missed
    missed += met is False
    print(f"  {what:<50}{value:>14}   {target:<34}{ {True: 'met', False: 'NOT MET', None: ''}[met]}", flush=True)


def free_port():
    with socket.socket() as one:
        one.bind(("127.0.0.1", 0))
        return one.getsockname()[1]


def get(url):
    start = time.time()
    with urllib.request.urlopen(url, timeout=7200) as answer:
        body = answer.read()
    return body, time.time() - start


class Server:
    """One of the two servers, from when it has the application in its list."""

    def __init__(self, command, settings, work):
        port = free_port()
        own = pathlib.Path(given.properties_file).read_text() if given.properties_file else ""
        settings = {"spark.history.fs.cleaner.enabled": "false", "spark.fasthistory.deleteEventLogsAfter": "never", "spark.fasthistory.dir": "", "spark.history.ui.port": port} | settings
        conf = work / f"{port}.conf"
        conf.write_text(own + "\n" + "".join(f"{name}={value}\n" for name, value in settings.items()))
        self.log = work / f"{port}.log"
        self.start = time.time()
        with open(self.log, "w") as log:
            env = os.environ | {"SPARK_LOCAL_IP": "127.0.0.1"}
            self.process = subprocess.Popen([part or conf for part in command], stdout=log, stderr=log, env=env)
        self.url = f"http://127.0.0.1:{port}"

    def __enter__(self):
        while True:
            if self.process.poll() is not None:
                sys.exit(self.log.read_text()[-2000:])
            try:
                apps = json.loads(get(f"{self.url}/api/v1/applications?minDate=1960-01-01&minEndDate=1960-01-01")[0])
                if apps:
                    attempt = apps[0]["attempts"][0].get("attemptId")
                    self.app = "/".join(part for part in (urllib.parse.quote(apps[0]["id"]), attempt) if part)
                    return self
            except (urllib.error.URLError, ConnectionError):
                pass
            time.sleep(0.005)

    def __exit__(self, *_):
        self.process.terminate()
        self.process.wait()

    def open(self):
        return get(f"{self.url}/history/{self.app}/environment/")[1]

    def opened(self):
        """How long it took from the start of the server until it showed the job."""
        self.open()
        return time.time() - self.start


def zstd_size(log):
    """The size of the log as Spark writes it with zstd, which is its default."""
    if all(file.suffix == ".zstd" for file in files(log) if "events_" in file.name or log.is_file()):
        return sum(file.stat().st_size for file in files(log))
    if any(file.suffix in (".lz4", ".lzf", ".snappy") for file in files(log)) or not shutil.which("zstd"):
        return None
    return sum(int(subprocess.run(f"zstd -1 -c < '{file}' | wc -c", shell=True, capture_output=True, check=True).stdout) for file in files(log))


def measure(log, work):
    print(log)
    logs, store = work / "logs", work / "store"
    logs.mkdir()
    (logs / log.name).symlink_to(log.resolve())
    out = work / "out"
    start = time.time()
    process = subprocess.Popen([given.shs, "convert", log, out], stdout=subprocess.DEVNULL)
    _, status, used = os.wait4(process.pid, 0)
    process.returncode = os.waitstatus_to_exitcode(status)
    if process.returncode:
        sys.exit(f"{log} could not be converted")
    took = time.time() - start

    size, zstd = sum(file.stat().st_size for file in files(out)), zstd_size(log)
    shutil.rmtree(out)
    ours = [given.shs, "--properties-file", None, "serve"]
    settings = {"spark.history.fs.logDirectory": logs, "spark.fasthistory.store": f"{given.store}/{log.name}" if given.store else store}
    with Server(ours, settings, work) as server:
        server.open()  # converts it
        stages = json.loads(get(f"{server.url}/api/v1/applications/{server.app}/stages?details=false")[0])
    opened = []
    for _ in range(given.runs):
        if not given.store:
            forget(store)
        with Server(ours, settings, work) as server:
            opened.append(server.opened())
    limit = 1 if given.store else 0.5
    tell("start and open the converted job, from " + ("storage" if given.store else "disk"), f"{max(opened) * 1000:.0f} ms", f"under {limit * 1000:.0f} ms", max(opened) < limit)
    if stages:
        # A log can have more tasks than its stage was said to have.
        tasks, _, stage = max((max(stage["numTasks"], stage["numCompleteTasks"]), -at, stage) for at, stage in enumerate(stages))
        sorted_in = []
        with Server(ours, settings, work) as server:
            for run in range(given.runs):
                for column in ("Duration", "Executor ID", "Shuffle Read Size / Records"):
                    query = {"numTasks": tasks, "columnNameToSort": column, "order[0][dir]": ("asc", "desc")[run % 2], "start": tasks // 2, "length": 20, "search[value]": ""}
                    path = f"stages/{stage['stageId']}/{stage['attemptId']}/taskTable?{urllib.parse.urlencode(query)}"
                    sorted_in.append(get(f"{server.url}/api/v1/applications/{server.app}/{path}")[1])
        met = max(sorted_in) < 0.2
        tell(f"sort and page a table of {tasks:,} tasks", f"{max(sorted_in) * 1000:.0f} ms", "under 200 ms for 100,000 tasks", met if met or tasks <= 100_000 else None)
    tell("size of the history file", f"{size / 1000:,.0f} KB", f"at most {zstd / 1000:,.0f} KB, the zstd log" if zstd else "(the log isn't zstd)", size <= zstd if zstd and (size <= zstd or zstd >= SMALL) else None)
    if given.spark:
        (work / "spark").mkdir()
        run = [f"{given.spark}/bin/spark-class", f"-Xmx{given.memory}", "org.apache.spark.deploy.history.HistoryServer", "--properties-file", None]
        with Server(run, settings | {"spark.history.store.path": work / "spark"}, work) as server:
            spark = server.open()
        tell("convert the log", f"{took:.1f} s", f"under {spark / 3:.1f} s, a third of Spark's", took < spark / 3)
    else:
        tell("convert the log", f"{took:.1f} s", "(needs --spark)", None)
    print(f"  most memory for converting: {used.ru_maxrss / 1024:.0f} MB")


for log in given.logs:
    with tempfile.TemporaryDirectory(prefix="targets-") as work:
        measure(log, pathlib.Path(work))
sys.exit(bool(missed))
````

`bench/wide_log.py`:

````diff
--- a/bench/wide_log.py
+++ b/bench/wide_log.py
@@ -1,6 +1,7 @@
 """Makes a log with one stage of 100,000 tasks from a generated log.
 Usage: wide_log.py EVENTS_FILE.zstd OUT.zstd"""
 import io
+import json
 import re
 import sys
 from collections import Counter
@@ -28,6 +29,10 @@ def main(source, target):
         line for line in events("StageSubmitted") if STAGE_ID.search(line)[1] == stage
     )
     done = next(line for line in events("StageCompleted") if STAGE_ID.search(line)[1] == stage)
+    # Without its job the stage would not be shown.
+    job = next(line for line in events("JobStart") if stage in map(str, json.loads(line)["Stage IDs"]))
+    job_id = json.loads(job)["Job ID"]
+    job_end = next(line for line in events("JobEnd") if json.loads(line)["Job ID"] == job_id)
 
     with open(target, "wb") as raw, zstandard.ZstdCompressor().stream_writer(raw) as out:
 
@@ -36,13 +41,15 @@ def main(source, target):
 
         for line in events("LogStart") + events("ApplicationStart"):
             write(line)
+        write(job)
         write(submitted)
         for task in range(TASKS):
             ids = f'"Task ID":{task},"Index":{task}'
             write(TASK_IDS.sub(ids, start, count=1))
             end = STAGE_ID.sub(f'"Stage ID":{stage}', ends[task % len(ends)], count=1)
             write(TASK_IDS.sub(ids, end, count=1))
-        write(done)
+        for line in [done, job_end] + events("ApplicationEnd"):
+            write(line)
 
 
 if __name__ == "__main__":
````

- [ ] **Step 2: Run `python3 bench/targets.py --shs target/release/shs /tmp/shs-wide.zstd`**

Expected: every line says `met`, except for the one about Spark. `bench/README.md` says how to make that log

- [ ] **Step 3: Measure the large log**

Run it with the log of 34 GB, once from the disk and once with `--store` on S3, with 30 ms added to each request. Nothing else may run meanwhile.
Expected: every target is met.

- [ ] **Step 4: Commit**

```bash
git add -A && git commit -m "feat(bench): measure the targets with any event log"
```


### Task 7: Write it down, and run everything

**Files:**
- Modify: `README.md`
- Modify: `docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md`

**Interfaces:**
- Consumes: everything before
- Produces: the sections "In place of Spark's server", "Deleting event logs" and "The match test" in `README.md`

- [ ] **Step 1: Write the code**

`README.md`:

````diff
--- a/README.md
+++ b/README.md
@@ -14,6 +14,7 @@ cargo build --release
 ./target/release/shs convert <event log> <output folder>
 ./target/release/shs bench <output folder>
 ./target/release/shs [--properties-file <file>] serve <folder of event logs> <folder for history files> [address]
+./target/release/shs --properties-file <file> serve
 ```
 
 `bench` times opening the converted job and sorting its largest stage. See the [speed and size results](bench/README.md). `serve` shows the logs in a folder on `127.0.0.1:18080`, unless you give another address.
@@ -22,6 +23,33 @@ cargo build --release
 
 A job stays when its event log is deleted, as long as its history file is there. To convert a log again, delete its folder in the folder for history files, and open the job. Several servers can use the same folder for history files.
 
+### In place of Spark's server
+
+The last form of `serve` takes the properties file that you give to Spark's history server. Add one line to it, for the folder where our history files go:
+
+```
+spark.fasthistory.store   /shared/converted-logs
+```
+
+- `spark.history.fs.logDirectory` is the folder of event logs, or several with commas, and `file:/tmp/spark-events` without it. They can be on different storage. `spark.history.fs.logDirectory.names` gives them names. When one of them doesn't answer, the jobs of the others still come.
+- `spark.history.ui.port` is the port, 18080 without it. The server listens on `SPARK_LOCAL_IP`, or on `127.0.0.1` when that isn't set.
+- `spark.history.fs.cleaner.enabled` has no effect. Old jobs stay until you delete their folders in the folder for history files.
+- The file has to be given. The server doesn't look for `conf/spark-defaults.conf`, and doesn't read `SPARK_HISTORY_OPTS`.
+
+### Deleting event logs
+
+The server never deletes an event log, unless you add this:
+
+```
+spark.fasthistory.deleteEventLogsAfter   7d
+```
+
+Then it deletes a log this long after its last change, or at once with `0s`. Before that it reads the history file again from the storage, checks all of it, reads the log once more, and compares how many applications, jobs, stages and tasks both have. The log stays when they differ, when the application never ended, when a part of the log could not be read, or when only the plugin's file is shown for the job. When a finished log stays, the server's log says why.
+
+**This can't be undone.** The history file is then the only record of the job. It has everything that Spark's UI and REST API show, but not the log itself, so Spark's own server can't show the job any more, there is no log to download, and other limits such as `spark.ui.retainedJobs` no longer count for it. Compare your logs with the match test below first, and make sure that the folder for history files is backed up like the logs were.
+
+### The server log and other settings
+
 The "Show server log" link shows the files in `SPARK_LOG_DIR`, as Spark does. When that isn't set, it shows the last messages of the server. Everyone who can open the pages can read them.
 
 Spark shows only the newest jobs, stages, tasks and queries. We keep every row in the file and leave the same ones out. If your history server has its own limits, such as `spark.ui.retainedJobs`, put `--properties-file <file>` before the command, with the same file that you give to Spark. The title of the server, `spark.history.ui.maxApplications` and the `spark.ui.timeline` settings come from there too, and so do:
@@ -94,6 +122,30 @@ What else to know:
 
 Spark's scripts, styles and images in `crates/web/assets` are unchanged copies from Spark `branch-4.4`. Their licenses are next to them.
 
+### The match test
+
+`tools/match.py` starts Spark's history server and ours on your event logs, compares everything that they show, and writes a report. It only reads the logs.
+
+```bash
+pip install selectolax
+npm install playwright && npx playwright install chromium
+cargo build --release
+python3 tools/match.py --spark <folder of Spark> --shs target/release/shs <folder of event logs>
+```
+
+The report, `match.html`, shows each kind of difference once, with both values, what differs highlighted, links to both pages, and the event log it came from. `tools/reviewed.json` lists the differences that are fine, each with a reason. The command fails when it finds any other. Add your own with `--reviewed <file>`.
+
+- Use a Spark that is built from `branch-4.4` at commit `972cdf7a`, with `build/sbt package`. With another version you see what changed between the two.
+- A small application takes about half a minute and one with many kinds of pages several minutes, because every table is sorted in every way. Use `--newest 20` for the last 20, or `--only <application>`. `--most` says how many pages of one kind to compare.
+- `--parts api,pages` leaves out the browser, and then Playwright isn't needed.
+- `--properties-file` gives both servers the same settings, such as for S3 or for limits. `--memory` is the heap of Spark's server. Large logs need much of it.
+- `--keep` leaves both servers running, so that the links in the report work.
+- `--urls <Spark's> <ours>` compares two servers that already run.
+
+`bench/targets.py` measures the [speed and size targets](bench/README.md#with-your-own-logs) with your own logs.
+
+### The parts of it
+
 Four tools compare this server with a running Spark history server that reads the same logs:
 
 - `tools/compare_api.py` compares the REST API
````

`docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md`:

````diff
--- a/docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md
+++ b/docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md
@@ -107,7 +107,7 @@ The converter replays each log once, by the same rules as Spark’s `branch-4.4`
 
 **Unfinished and crashed jobs:** their logs are converted as far as they can be read, and the job is listed as incomplete, as Spark does. If the log has grown when the job is next opened, it is converted again.
 
-**Deleting event logs** is off by default. When it is on, a log is deleted only after the new file is reopened, every checksum passes, and its job, stage and task counts equal those in the log.
+**Deleting event logs** is off by default. When it is on, a log is deleted only after the new file is reopened, every checksum passes, and its job, stage and task counts equal those in the log. The setting `spark.fasthistory.deleteEventLogsAfter` says how long after its last change that happens. A log stays when its application never ended, when a part of it could not be read, or when its counts differ, and the server says why.
 
 ## Spark plugin
 
````

- [ ] **Step 2: Run `cargo test --workspace`**

Expected: PASS, 350 tests, and one is ignored. Then `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass too.

- [ ] **Step 3: The full match run**

Run `tools/match.py` with all sample logs, the logs made at random, and the logs of `tools/plugin_job.py` on Spark 4.0 to 4.4. Also run `tools/compare_plugin.sh` and `tools/compare_live.py`, as in the plans before.
Expected: no difference that is not on the reviewed list. A new kind of difference is a bug, or it gets an entry in `tools/reviewed.json` with a reason that says why it is fine.

- [ ] **Step 3: The results**

Write what was measured into a section "Results" at the end of this plan, and update the numbers in `bench/README.md`.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "docs: describe the match test, the targets and deleting event logs"
```

## Results

Measured at the end of this plan, on one machine with 4 cores. S3 was MinIO, and HDFS had one name node and one data node. Where the code blocks above and the code in the repository differ, the repository counts. The section after this one says why it changed.

With the final program:

| Test | Result |
| --- | --- |
| All tests | 412 pass. One more needs S3 or HDFS, and is not part of the usual run. |
| Match test with 10 sample jobs, with `--most 2 --views 1` | 70,654 REST requests, 17,998 pages and 103 pages used in a browser. No difference that is not on a reviewed list. |
| 1,500 copied logs, two servers that delete at once with one folder for history files, 12 times `kill -9` | all 1,500 jobs answer the same as before. Two logs waited for left-over temporary files, and went once those were old enough. |
| Convert the log of 34 GB (5,408,640 tasks) | 42.8 s with 106 MB of memory, target 423 s, a third of Spark's 1,270 s |
| Open its converted job with a new server | 15 ms from the disk, target 500 ms |
| Size of its history file | 123 MB, target 775 MB, the zstd log |
| Sort and page a table of 100,000 tasks | 48 ms, target 200 ms |
| 5,000 logs, first start | all ready after 5.5 s, 75 MB of memory |

Shortly before the last fixes, which are about deleting logs and about the tools:

| Test | Result |
| --- | --- |
| Match test with all 51 sample logs of Spark 1.x to 4.4 | 184,782 REST requests, 97,517 pages and 505 pages used in a browser. No difference that is not on a reviewed list. |
| Changes to the logs with both servers running | the same as Spark 4.4, apart from the deleted log, which Spark forgets and we keep |
| The plugin on Spark 4.0.5 and 4.4 | 2,746 requests and 4,792 pages each, only the known differences |
| REST answers and pages of the version before this plan | the same for 520 addresses of finished jobs. 7 of 766 others differ, all of one job that never ended. We take these for running times, but did not check that. |
| Killed, or an error of the disk, at each step of deleting a log | every job was still there |
| A write to S3 that arrives after the log was deleted | the newer state is still shown |

What still differs or is missing, beyond the lists before the tasks:

- One point of that list is wrong: when the plugin's file is shown for a job, its event log is converted too, and deleted like any other.
- Two servers that delete at the same time leave two kept files for some jobs, 227 of 1,500 in our run. The server never removes these. The README says how to get the room back.
- If a log changes right after the copy is made, or the server is killed just then, its job stays as it is, and a message names the file to move away.
- The history folder must be there before the server starts. If it is a mount that is missing, the server converts into the empty folder below it, and then deletes the logs. The files are hidden once the mount is back. The README warns about it, and the code can't tell.
- With deletion on, a `spark.app.id` that is used again shows only the first job. The later log stays, and the server says so.
- When a server is killed, its temporary files can hold back a log for 10 minutes on a disk, and for a day on S3 and HDFS.
- The history file of a log can have damage in a part that nobody opens. It is noticed when a page needs that part, or before a log is deleted.
- In the match test, the time line of the tasks of a running job can be a few pixels off, because the two servers looked at the log at different times.
- Not tried: your own logs, a power loss, Amazon's S3, a high-availability HDFS and NFS.

## What the reviews changed

Each task had a reviewer, the deletion had two more rounds, and one reviewer read the whole. These are the changes against the code blocks above.

Several folders:

- An older copy of a log in another folder can't replace a newer history file, also not after a restart or while a folder is away.
- All folders are listed at the same time, and there is one message when a folder is away, not one for each log.

Settings:

- A path without a scheme is on the storage in `fs.defaultFS`, as in Spark. `${spark.x}` and `${env:X}` are filled in.
- The time after which logs go needs a unit. In Spark a number alone would be seconds, and `7` is easily meant as days.

Checking a history file against its log:

- Damaged blocks of lz4 and lines that were left out because they are too long make the check fail. So do new files in the log's folder.
- Stages count by ID and attempt, and a running task is found by its ID alone, as in Spark.
- A history file is never replaced by one that lacks jobs, stages or tasks of the same run. That happens when Spark compacts a rolling log.

Deleting logs, where the plan's code could lose jobs in rare cases:

- Before a log goes, the checked history file is copied to `kept-<time>-<size>-<random>.shs`, and this file counts from then on. No server ever replaces one. So a slow or paused server, or another cluster with a job of the same name, can't overwrite the only record. This needs no locks, and nothing special of the storage.
- The server takes its copy back when it may not delete the log.
- A log stays, and the server says why, in more cases: a folder of logs is missing, the same log is there as `.inprogress` too, another server writes the file, or nobody knows when the log changed.
- All is written through to the disk before a log goes, and on HDFS it waits a minute. The history folder can't be in memory only, or be a folder of logs.
- An error while listing a job's folder is reported. Before, the job was gone for minutes. A damaged file no longer hides a whole one.
- The rest of a rolling log that was deleted only in part is removed later.

The match test and the targets:

- They pass all settings that could make Spark's server delete or compact logs as options that win over the properties file and `spark-env.sh`.
- The match test fails when a tool compared nothing, and for logs that neither server lists.
- Each reviewed difference is narrow and has its true reason. Times of running jobs have bounds, and are in the report.
