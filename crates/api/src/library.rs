//! The applications in a folder of event logs, and the history files made from them.
use crate::app::{OpenApp, no_such_app};
use crate::caught;
use crate::dates;
use crate::download::Download;
use crate::query::Query;
use crate::response::{Failure, Reply, Response, bad_request, json, not_found};
use crate::settings::Settings;
use anyhow::{Context, Result, bail, ensure};
use serde::Serialize;
use shs_format::container::{FILE_NAME, INDEX_NAME};
use shs_format::json::date;
use shs_format::proto::App;
use shs_replay::convert::convert;
use shs_replay::limits::Limits;
use shs_replay::log::{EventLog, IN_PROGRESS};
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

/// For the files of logs only. What our Spark plugin wrote is the only copy.
const ADVICE: &str = ". Delete this file and restart the server to convert the event log again";

#[derive(Default, Clone)]
struct Application {
    name: String,
    /// The newest is first.
    attempts: Vec<Attempt>,
}

#[derive(Clone)]
struct Attempt {
    app: Arc<OpenApp>,
    /// `None` when our Spark plugin wrote the history file.
    log: Option<EventLog>,
}

/// The folder in which our Spark plugin writes, with a folder for each application attempt.
#[derive(Clone)]
struct Written {
    dir: PathBuf,
    /// By the name of the folder.
    found: BTreeMap<OsString, Found>,
}

#[derive(Clone, Default)]
struct Found {
    version: Option<Version>,
    /// The last one that could be read.
    app: Option<Arc<OpenApp>>,
    /// Why it could not be read the last time.
    problem: Option<String>,
}

/// Which file a folder has, with its size and when it last changed.
#[derive(Clone, PartialEq)]
struct Version(&'static str, u64, SystemTime);

#[derive(Clone)]
pub struct Library {
    /// By application ID.
    apps: BTreeMap<String, Application>,
    /// The part of `apps` that comes from event logs.
    converted: BTreeMap<String, Application>,
    written: Option<Written>,
    settings: Arc<Settings>,
    /// The folder of the event logs.
    pub log_dir: String,
    /// When the folder was last looked through.
    pub scanned: i64,
}

impl Library {
    /// Converts the logs that are new or changed since the last time, then opens all of them.
    /// A log that can't be read is skipped, and `report` is told why.
    pub fn open(
        logs: &Path,
        store: &Path,
        limits: &Limits,
        mut report: impl FnMut(&str),
    ) -> Result<Self> {
        let scanned = crate::now();
        let mut apps: BTreeMap<String, Application> = BTreeMap::new();
        let entries =
            std::fs::read_dir(logs).with_context(|| format!("open {}", logs.display()))?;
        let mut found = Vec::new();
        for entry in entries {
            let name = entry?.file_name();
            if name.to_string_lossy().starts_with(['.', '_']) {
                continue; // Spark skips hidden files too
            }
            let path = logs.join(&name);
            if path.is_dir() && !name.to_string_lossy().starts_with("eventlog_v2_") {
                continue;
            }
            match EventLog::find(&path) {
                Ok(log) => found.push((Reverse(log.modified), name, log)),
                Err(error) => report(&format!("skipped {}: {error:#}", name.to_string_lossy())),
            }
        }
        // Spark starts with the newest log. When two have the same attempt, the last one stays, and
        // the last one also gives the application its name.
        found.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        for (_, name, log) in found {
            match open_one(&log, &store.join(&name), limits) {
                Ok((app, stopped)) => {
                    let mut old = name.clone();
                    old.push(IN_PROGRESS);
                    if matches!(logs.join(&old).try_exists(), Ok(false)) {
                        remove_old(&store.join(&old), &app);
                    }
                    if let Some(stopped) = stopped {
                        report(&format!("the rest was not read: {stopped}"));
                    }
                    add(&mut apps, Attempt { app: Arc::new(app), log: Some(log) });
                }
                Err(error) => report(&format!("skipped {}: {error:#}", name.to_string_lossy())),
            }
        }
        let log_dir = std::fs::canonicalize(logs)?.display().to_string();
        let settings = Arc::default();
        Ok(Self { converted: apps.clone(), apps, written: None, settings, log_dir, scanned })
    }

    /// Without this, the settings are Spark's defaults.
    pub fn with_settings(mut self, settings: Settings) -> Self {
        self.settings = Arc::new(settings);
        self.apps.clear(); // so that `converted` has the only references
        for attempt in self.converted.values_mut().flat_map(|app| &mut app.attempts) {
            if let Some(app) = Arc::get_mut(&mut attempt.app) {
                app.settings = self.settings.clone();
            }
        }
        self.apps = self.converted.clone();
        self
    }

    /// Also shows what our Spark plugin writes in `dir`, from the next `refresh` on.
    pub fn with_written(mut self, dir: &Path) -> Self {
        self.written = Some(Written { dir: dir.to_owned(), found: BTreeMap::new() });
        self
    }

    /// Looks for new and changed files of our Spark plugin. For one that can't be read, `report` is
    /// told why, but not again when the next try fails in the same way.
    pub fn refresh(&mut self, mut report: impl FnMut(&str)) -> Result<()> {
        let Some(written) = &mut self.written else { return Ok(()) };
        self.scanned = crate::now();
        let context = || format!("open {}", written.dir.display());
        let mut found = BTreeMap::new();
        for entry in std::fs::read_dir(&written.dir).with_context(context)? {
            let name = entry?.file_name();
            let dir = written.dir.join(&name);
            let version = version(&dir);
            if matches!(version, Ok(None)) {
                continue; // another file, or an application that has not started yet
            }
            let old = written.found.remove(&name).unwrap_or_default();
            // After an error it is tried again, as the storage can have been away.
            if old.problem.is_none() && version.as_ref().is_ok_and(|new| *new == old.version) {
                found.insert(name, old);
                continue;
            }
            let opened = version.and_then(|version| Ok((version, caught(|| OpenApp::open(&dir))?)));
            let new = match opened {
                Ok((version, mut app)) => {
                    app.settings = self.settings.clone();
                    if app.info.completed && app.info.dropped_events > 0 {
                        let (id, dropped) = (&app.info.id, app.info.dropped_events);
                        report(&format!("{id} lacks {dropped} events that Spark dropped"));
                    }
                    Found { version, app: Some(Arc::new(app)), problem: None }
                }
                Err(error) => {
                    let problem = Some(format!("skipped {}: {error:#}", name.to_string_lossy()));
                    if let Some(problem) = problem.as_ref().filter(|_| problem != old.problem) {
                        report(problem);
                    }
                    Found { problem, ..old }
                }
            };
            found.insert(name, new);
        }
        written.found = found;

        self.apps = self.converted.clone();
        for app in written.found.values().filter_map(|found| found.app.as_ref()) {
            let mut log = None;
            if let Some(other) = self.apps.get(&app.info.id).and_then(|known| {
                known.attempts.iter().find(|other| other.app.info.attempt_id == app.info.attempt_id)
            }) {
                let lacks = !app.info.completed || app.info.dropped_events > 0;
                if other.app.info.completed && lacks {
                    continue;
                }
                log = other.log.clone();
            }
            add(&mut self.apps, Attempt { app: app.clone(), log });
        }
        Ok(())
    }

    /// Spark finds an attempt only by its exact ID, and one without an ID only without one.
    pub fn attempt(&self, id: &str, attempt: Option<&str>) -> Option<&OpenApp> {
        let mut attempts = self.apps.get(id)?.attempts.iter().map(|attempt| &*attempt.app);
        attempts.find(|app| app.attempt() == attempt)
    }

    /// The ID of the newest attempt, and the name of the application.
    pub fn newest(&self, id: &str) -> Option<(Option<&str>, &str)> {
        let app = self.apps.get(id)?;
        Some((app.attempts[0].app.attempt(), &app.name))
    }

    /// Whether there is an application that has ended, or one that has not.
    pub fn has_any(&self, completed: bool) -> bool {
        self.apps.values().any(|app| app.attempts[0].app.info.completed == completed)
    }

    pub fn len(&self) -> usize {
        self.apps.len()
    }

    pub fn is_empty(&self) -> bool {
        self.apps.is_empty()
    }

    pub fn list(&self, query: &Query) -> Reply {
        let statuses = query.choices("status", &["COMPLETED", "RUNNING"])?;
        let started = (day(query, "minDate", "2010-01-01")?, day(query, "maxDate", "3000-01-01")?);
        let ended =
            (day(query, "minEndDate", "2010-01-01")?, day(query, "maxEndDate", "3000-01-01")?);
        let limit: Option<i32> = query.number("limit")?;
        let mut apps: Vec<_> = self.apps.iter().collect();
        apps.sort_by_key(|(id, app)| Reverse((app.attempts[0].app.info.end_time, *id)));
        let shown = apps.into_iter().filter(|(_, app)| {
            let attempts = &app.attempts;
            let running = !attempts[0].app.info.completed;
            let status = if running { "RUNNING" } else { "COMPLETED" };
            (statuses.is_empty() || statuses.contains(&status))
                && attempts.iter().any(|Attempt { app, .. }| {
                    let end_fits = match running {
                        true => ended.1 > crate::now(),
                        false => (ended.0..=ended.1).contains(&app.info.end_time),
                    };
                    (started.0..=started.1).contains(&app.info.start_time) && end_fits
                })
        });
        let limit = limit.map_or(usize::MAX, |limit| limit.max(0) as usize);
        json(&shown.take(limit).map(|(_, app)| self.view(app)).collect::<Vec<_>>())
    }

    pub fn one(&self, id: &str) -> Reply {
        let app = self.apps.get(id);
        json(&self.view(app.ok_or_else(|| not_found(format!("unknown app: {id}")))?))
    }

    pub fn one_attempt(&self, id: &str, attempt: &str) -> Reply {
        let app = self.attempt(id, Some(attempt));
        let app = app.ok_or_else(|| not_found(format!("unknown app {id}, attempt {attempt}")))?;
        json(&self.attempt_view(&app.info))
    }

    /// The event logs of one attempt, or of all when none is given.
    pub fn logs(&self, id: &str, attempt: Option<&str>) -> Reply {
        // Spark takes an application without a plain attempt when it has one with the ID 1.
        let known = self.attempt(id, attempt).is_some()
            || (attempt.is_none() && self.attempt(id, Some("1")).is_some());
        let app = self.apps.get(id).filter(|_| known);
        let app = app.ok_or_else(|| no_such_app(id, attempt.or(Some("1"))))?;
        let wanted =
            app.attempts.iter().filter(|one| attempt.is_none() || one.app.attempt() == attempt);
        let suffix = attempt.map(|attempt| format!("-{attempt}")).unwrap_or_default();
        let download = Download {
            file_name: format!("eventLogs-{id}{suffix}.zip"),
            logs: wanted.filter_map(|attempt| attempt.log.clone()).collect(),
        };
        if download.logs.is_empty() || download.check().is_err() {
            return Err(not_found(format!("Event logs are not available for app: {id}.")));
        }
        Ok(Response {
            status: 200,
            content_type: "application/octet-stream",
            body: Vec::new(),
            download: Some(download),
        })
    }

    fn view<'a>(&'a self, app: &'a Application) -> AppView<'a> {
        AppView {
            id: &app.attempts[0].app.info.id,
            name: &app.name,
            attempts: app
                .attempts
                .iter()
                .map(|attempt| self.attempt_view(&attempt.app.info))
                .collect(),
        }
    }

    fn attempt_view<'a>(&'a self, app: &'a App) -> AttemptView<'a> {
        AttemptView {
            attempt_id: app.attempt_id.as_deref(),
            start_time: app.start_time,
            end_time: app.end_time,
            last_updated: app.last_updated,
            duration: app.duration,
            spark_user: &app.spark_user,
            completed: app.completed,
            app_spark_version: &app.app_spark_version,
            exit_code: app.exit_code,
            log_source_name: &self.log_dir,
            log_source_full_path: &self.log_dir,
            start_time_epoch: app.start_time,
            end_time_epoch: app.end_time,
            last_updated_epoch: app.last_updated,
        }
    }
}

/// Fails when the history files of logs would go into the folder of our Spark plugin, where they
/// would replace files with the same name. One folder in the other is fine: we only write
/// `<store>/<log>/app.shs`, and the plugin `<written>/<application>/app.shs`.
pub fn keep_apart(store: &Path, written: &Path) -> Result<()> {
    ensure!(
        real(store)? != real(written)?,
        "{} is both the folder for the history files of event logs and spark.fasthistory.dir. Use \
         another folder for one of them",
        store.display()
    );
    Ok(())
}

/// The path without links, also when its end is not there yet.
fn real(path: &Path) -> Result<PathBuf> {
    let path = std::path::absolute(path)?;
    let mut real = PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir => drop(real.pop()),
            part => real.push(part),
        }
        real = std::fs::canonicalize(&real).unwrap_or(real);
    }
    Ok(real)
}

/// Adds an attempt, or puts it in place of the one with the same ID.
fn add(apps: &mut BTreeMap<String, Application>, attempt: Attempt) {
    let info = &attempt.app.info;
    let entry = apps.entry(info.id.clone()).or_default();
    entry.name = info.name.clone();
    entry.attempts.retain(|other| other.app.info.attempt_id != info.attempt_id);
    entry.attempts.push(attempt);
    entry.attempts.sort_by_key(|attempt| Reverse(attempt.app.info.start_time));
}

/// `None` when there is no history file.
fn version(dir: &Path) -> Result<Option<Version>> {
    // The first one again, for an application that ends between the two looks.
    for name in [FILE_NAME, INDEX_NAME, FILE_NAME] {
        let path = dir.join(name);
        match std::fs::metadata(&path) {
            Ok(meta) if !meta.is_file() => bail!("open {}: not a file", path.display()),
            Ok(meta) => return Ok(Some(Version(name, meta.len(), meta.modified()?))),
            Err(error)
                if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {}
            Err(error) => return Err(error).with_context(|| format!("open {}", path.display())),
        }
    }
    Ok(None)
}

/// Also returns why the conversion stopped early, if it did.
fn open_one(log: &EventLog, dir: &Path, limits: &Limits) -> Result<(OpenApp, Option<String>)> {
    let open = || -> Result<OpenApp> {
        let mut app = OpenApp::open(dir)?;
        app.reader.advice = ADVICE;
        Ok(app)
    };
    if let Ok(app) = open()
        && (app.info.log_modified, app.info.log_completed) == (log.modified, log.completed)
    {
        return Ok((app, None));
    }
    let stats = convert(log, dir, limits)?;
    Ok((open()?, stats.stopped))
}

/// Spark takes the end off a log's name when the application ends. Removes the history file that
/// was made before that, if there is one. A file that is not of the same application attempt is not
/// ours, so it stays, and so does a folder with other files.
fn remove_old(dir: &Path, app: &OpenApp) {
    if let Ok(old) = OpenApp::open(dir)
        && (&old.info.id, old.attempt()) == (&app.info.id, app.attempt())
        && std::fs::remove_file(dir.join(FILE_NAME)).is_ok()
    {
        let _ = std::fs::remove_dir(dir);
    }
}

fn day(query: &Query, name: &str, default: &str) -> Result<i64, Failure> {
    let text = query.given(name).unwrap_or(default);
    dates::parse(text).ok_or_else(|| bad_request(format!("Couldn't parse date: {text}")))
}

#[derive(Serialize)]
struct AppView<'a> {
    id: &'a str,
    name: &'a str,
    attempts: Vec<AttemptView<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AttemptView<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt_id: Option<&'a str>,
    #[serde(serialize_with = "date")]
    start_time: i64,
    #[serde(serialize_with = "date")]
    end_time: i64,
    #[serde(serialize_with = "date")]
    last_updated: i64,
    duration: i64,
    spark_user: &'a str,
    completed: bool,
    app_spark_version: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    exit_code: Option<i32>,
    log_source_name: &'a str,
    log_source_full_path: &'a str,
    start_time_epoch: i64,
    end_time_epoch: i64,
    last_updated_epoch: i64,
}
