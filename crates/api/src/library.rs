//! The applications in a folder of event logs, and the history files made from them.
use crate::app::{OpenApp, no_such_app};
use crate::caught;
use crate::dates;
use crate::download::Download;
use crate::query::Query;
use crate::response::{Failure, Reply, Response, bad_request, json, not_found};
use crate::settings::Settings;
use anyhow::{Error, Result, bail, ensure};
use serde::Serialize;
use shs_format::container::{FILE_NAME, INDEX_NAME};
use shs_format::json::date;
use shs_format::place::{Entry, Place, is_away, is_not_found};
use shs_format::proto::App;
use shs_replay::convert::convert;
use shs_replay::limits::Limits;
use shs_replay::log::{EventLog, IN_PROGRESS};
use std::cmp::Reverse;
use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::fmt;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// How many files are opened at once. On S3 and HDFS this is mostly waiting.
const AT_ONCE: usize = 32;
/// How many logs are converted for a refresh, when the storage was away before. The files of our
/// Spark plugin wait meanwhile.
const LOGS_AGAIN: usize = 8;
/// When conversions have waited this long for storage that gave no answer, the others wait for the
/// next look. Some of its servers can hang while others answer.
const MOST_WAITED: Duration = Duration::from_secs(60);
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
    dir: Place,
    /// By the name of the folder.
    found: BTreeMap<OsString, Found>,
}

#[derive(Clone, Default)]
struct Found {
    /// When the folder last changed.
    modified: i64,
    /// The one that `app` was opened from.
    file: Option<Entry>,
    /// The last one that could be read.
    app: Option<Arc<OpenApp>>,
    /// Why it could not be read the last time.
    problem: Option<String>,
}

/// The event logs, and where their history files go.
struct Source {
    logs: Place,
    store: Place,
    limits: Limits,
    /// The names of the logs when the server started.
    there: HashSet<OsString>,
}

impl Source {
    /// Fails when the storage is away, and not only some of the files.
    fn check(&self) -> Result<()> {
        self.logs.entry()?;
        self.store.entry()?;
        Ok(())
    }
}

/// A log for which the storage didn't answer.
#[derive(Clone)]
struct Later {
    name: OsString,
    /// Whether the last look tried it. If so, it may be one that can never be read.
    tried: bool,
    /// Whether it was named to the user.
    told: bool,
}

/// What keeps us from the files, and whether the storage didn't answer.
#[derive(Clone, PartialEq)]
struct Problem {
    text: String,
    away: bool,
}

#[derive(Clone)]
pub struct Library {
    /// By application ID.
    apps: BTreeMap<String, Application>,
    /// The part of `apps` that comes from event logs.
    converted: BTreeMap<String, Application>,
    written: Option<Written>,
    source: Arc<Source>,
    /// Those that were not tried are first.
    later: Vec<Later>,
    /// The one of the last look.
    problem: Option<Problem>,
    settings: Arc<Settings>,
    /// The folder of the event logs.
    pub log_dir: String,
    /// When the folder was last looked through.
    pub scanned: i64,
}

impl Library {
    /// Converts the logs that are new or changed since the last time, then opens all of them.
    /// A log that can't be read is skipped, and `report` is told why. When that is only because the
    /// storage doesn't answer, `refresh` tries it again.
    pub fn open(
        logs: impl Into<Place>,
        store: impl Into<Place>,
        limits: &Limits,
        mut report: impl FnMut(&str),
    ) -> Result<Self> {
        let (logs, store) = (logs.into(), store.into());
        let scanned = crate::now();
        let mut there: HashSet<OsString> = HashSet::new();
        for entry in logs.list()? {
            let name = entry.name.to_string_lossy();
            // Spark skips hidden files too.
            if !name.starts_with(['.', '_']) && (!entry.folder || name.starts_with("eventlog_v2_"))
            {
                there.insert(entry.name);
            }
        }
        let log_dir = match logs.local() {
            Some(path) => std::fs::canonicalize(path)?.display().to_string(),
            None => logs.to_string(),
        };
        let new = |name: &OsString| Later { name: name.clone(), tried: false, told: false };
        let names = there.iter().map(new).collect();
        let mut library = Self {
            apps: BTreeMap::new(),
            converted: BTreeMap::new(),
            written: None,
            source: Arc::new(Source { logs, store, limits: limits.clone(), there }),
            later: Vec::new(),
            problem: None,
            settings: Arc::default(),
            log_dir,
            scanned,
        };
        let problem = library.load(names, &mut report)?.err();
        library.tell(problem, &mut report);
        library.apps = library.converted.clone();
        Ok(library)
    }

    /// Adds these logs to `converted`. The inner error is why the storage seems to be away, and the
    /// outer one why nothing was done.
    fn load(&mut self, names: Vec<Later>, report: &mut impl FnMut(&str)) -> Result<Result<()>> {
        let source = self.source.clone();
        let Source { logs, store, limits, there } = &*source;
        let stored = store.entry()?.map(|_| store.list()).transpose()?.unwrap_or_default();
        let stored: HashSet<_> = stored.into_iter().map(|entry| entry.name).collect();
        let mut failed = Vec::new();
        let mut skip = |log: Later, error: Error, report: &mut dyn FnMut(&str)| {
            if is_away(&error) {
                failed.push((log, error));
            } else {
                report(&format!("skipped {}: {error:#}", log.name.to_string_lossy()));
            }
        };
        let mut found = Vec::new();
        let misses = Misses::new(AT_ONCE);
        let logs = at_once(names, |old| misses.count(|| EventLog::find(logs.join(&old.name))));
        for (old, log) in logs {
            match log {
                Ok(log) => found.push((old, log)),
                Err(error) => skip(old, error, report),
            }
        }
        // Spark starts with the newest log. When two have the same attempt, the last one stays, and
        // the last one also gives the application its name. Those that failed before must not keep us
        // from the others.
        found.sort_by(|(a, a_log), (b, b_log)| {
            let modified = b_log.modified.cmp(&a_log.modified);
            a.tried.cmp(&b.tried).then(modified).then_with(|| a.name.cmp(&b.name))
        });
        let misses = Misses::new(AT_ONCE);
        let found = at_once(found, |(old, log)| match stored.contains(&old.name) {
            true => misses.count(|| open_stored(log, &store.join(&old.name))),
            false => Ok(None),
        });
        let (mut away, mut waited) = (None, Duration::ZERO);
        for ((old, log), app) in found {
            let opened = app.and_then(|app| match app {
                Some(app) => Ok((app, None)),
                None if away.is_some() || waited > MOST_WAITED => Err(not_tried()),
                None => {
                    let start = Instant::now();
                    let converted = convert_one(&log, &store.join(&old.name), limits);
                    if converted.as_ref().is_err_and(is_away) {
                        waited += start.elapsed();
                        away = source.check().err();
                    }
                    converted
                }
            });
            match opened {
                Ok((mut app, stopped)) => {
                    app.settings = self.settings.clone();
                    let mut old = old.name;
                    old.push(IN_PROGRESS);
                    if stored.contains(&old) && !there.contains(&old) {
                        remove_old(&store.join(&old), &app);
                    }
                    if let Some(stopped) = stopped {
                        report(&format!("the rest was not read: {stopped}"));
                    }
                    add(&mut self.converted, Attempt { app: Arc::new(app), log: Some(log) });
                }
                Err(error) => skip(old, error, report),
            }
        }
        if away.is_none() && !failed.is_empty() {
            away = source.check().err();
        }
        let others_work = away.is_none() && !self.converted.is_empty();
        for (mut log, error) in failed {
            log.tried = !error.is::<NotTried>();
            if !log.tried || !others_work {
                away.get_or_insert(error);
            } else if !log.told {
                let name = log.name.to_string_lossy();
                report(&format!("{name} can't be read, and is tried again: {error:#}"));
                log.told = true;
            }
            self.later.push(log);
        }
        self.later.sort_by_key(|log| log.tried);
        Ok(away.map_or(Ok(()), Err))
    }

    /// Reports a problem, but not again when it is still there. While the storage is away, each try
    /// can fail in another way.
    fn tell(&mut self, error: Option<Error>, report: &mut impl FnMut(&str)) {
        let problem = error.map(|error| {
            let away = is_away(&error);
            let again = if away { ". This is tried again until the storage answers" } else { "" };
            Problem { text: format!("{error:#}{again}"), away }
        });
        if let Some(new) = &problem
            && !self.problem.as_ref().is_some_and(|old| old == new || (old.away && new.away))
        {
            report(&new.text);
        }
        self.problem = problem;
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
    pub fn with_written(mut self, dir: impl Into<Place>) -> Self {
        self.written = Some(Written { dir: dir.into(), found: BTreeMap::new() });
        self
    }

    /// Whether `refresh` can find something new.
    pub fn can_change(&self) -> bool {
        self.written.is_some() || !self.later.is_empty()
    }

    /// Looks for new and changed files of our Spark plugin, and for logs that the storage didn't give
    /// before. What can't be read stays as it was, and `report` is told why, but not again when the
    /// next try fails in the same way.
    pub fn refresh(&mut self, mut report: impl FnMut(&str)) -> Result<()> {
        let mut problem = None;
        if !self.later.is_empty() {
            let logs: Vec<_> = self.later.drain(..self.later.len().min(LOGS_AGAIN)).collect();
            let loaded = self.load(logs.clone(), &mut report);
            if loaded.is_err() {
                self.later.splice(..0, logs);
            }
            problem = loaded.and_then(|loaded| loaded).err();
        }
        let written = self.look_at_written(&mut report);
        self.show();
        self.tell(problem.or(written.err()), &mut report);
        Ok(())
    }

    /// The error is why some files or all could not be read, and what could be is there.
    fn look_at_written(&mut self, report: &mut impl FnMut(&str)) -> Result<()> {
        let Some(written) = &mut self.written else { return Ok(()) };
        let scanned = crate::now();
        let folders = written.dir.folders(&|folder| {
            let old = written.found.get(&folder.name);
            old.is_some_and(|old| old.file.is_some() && old.modified == folder.modified)
        });
        // S3 has no folders, so there it looks like an empty one.
        let not_there = match &folders {
            Ok(folders) if folders.is_empty() && written.found.is_empty() => {
                written.dir.entry()?.is_none()
            }
            Ok(_) => false,
            Err(error) => is_not_found(error),
        };
        if not_there {
            let dir = &written.dir;
            // The plugin doesn't make the folder where it could be on the wrong disk.
            ensure!(dir.to_string().starts_with("s3a://"), "{dir} is not there. Create it");
            bail!("{dir} is not there yet. The first job with the plugin makes it");
        }
        let folders = folders?;
        self.scanned = scanned;
        let mut left = std::mem::take(&mut written.found);
        let mut looks = Vec::new();
        for (folder, files) in folders {
            let old = left.remove(&folder.name).unwrap_or_default();
            let file = files.map(|files| match files {
                Some(files) => history_file(files),
                None => old.file.clone(),
            });
            looks.push((folder.name, folder.modified, file, old));
        }
        // They are gone, or were missed as below.
        looks.extend(left.into_iter().map(|(name, old)| (name, 0, Ok(None), old)));

        let (mut found, mut changed) = (BTreeMap::new(), Vec::new());
        for (name, modified, file, old) in looks {
            match &file {
                // Another folder, or an application that has not started yet.
                Ok(None) if old.app.is_none() => {}
                // After an error it is tried again, as the storage can have been away.
                Ok(Some(_)) if old.problem.is_none() && file.as_ref().ok() == Some(&old.file) => {
                    found.insert(name, Found { modified, ..old });
                }
                _ => changed.push((name, modified, file, old)),
            }
        }
        let (mut away, misses) = (None, Misses::new(AT_ONCE));
        let opened = at_once(changed, |(name, _, file, _)| {
            let open = || {
                let dir = written.dir.join(name);
                let file = match file {
                    Ok(Some(file)) => Some(file.clone()),
                    Ok(None) => look_again(&dir)?,
                    Err(error) => bail!("{error:#}"),
                };
                let app = file.is_some().then(|| OpenApp::open(&dir)).transpose()?;
                Ok(file.zip(app))
            };
            misses.count(|| caught(open))
        });
        for ((name, modified, _, old), opened) in opened {
            let new = match opened {
                Ok(None) => continue,
                Ok(Some((file, mut app))) => {
                    app.settings = self.settings.clone();
                    if app.info.completed && app.info.dropped_events > 0 {
                        let (id, dropped) = (&app.info.id, app.info.dropped_events);
                        report(&format!("{id} lacks {dropped} events that Spark dropped"));
                    }
                    if !app.info.stopped.is_empty() {
                        let (id, reason) = (&app.info.id, &app.info.stopped);
                        report(&format!("{id} lacks its last events: {reason}"));
                    }
                    let app = Some(Arc::new(app));
                    Found { modified, file: Some(file), app, problem: None }
                }
                Err(error) if is_away(&error) => {
                    away.get_or_insert(error);
                    // So that it is tried again.
                    Found { problem: Some("no answer".into()), ..old }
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
        away.map_or(Ok(()), Err)
    }

    /// Puts the applications of the logs and of our Spark plugin together.
    fn show(&mut self) {
        self.apps = self.converted.clone();
        let written = self.written.iter().flat_map(|written| written.found.values());
        for app in written.filter_map(|found| found.app.as_ref()) {
            let mut log = None;
            if let Some(other) = self.apps.get(&app.info.id).and_then(|known| {
                known.attempts.iter().find(|other| other.app.info.attempt_id == app.info.attempt_id)
            }) {
                let info = &app.info;
                let lacks = !info.completed || info.dropped_events > 0 || !info.stopped.is_empty();
                if other.app.info.completed && lacks {
                    continue;
                }
                log = other.log.clone();
            }
            add(&mut self.apps, Attempt { app: app.clone(), log });
        }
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
pub fn keep_apart(store: &Place, written: &Place) -> Result<()> {
    let same = match (store.local(), written.local()) {
        (Some(store), Some(written)) => real(store)? == real(written)?,
        _ => store == written,
    };
    ensure!(
        !same,
        "{store} is both the folder for the history files of event logs and spark.fasthistory.dir. Use \
         another folder for one of them"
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

/// The file that tells when the history of an application changed.
fn history_file(files: Vec<Entry>) -> Option<Entry> {
    let find = |name| files.iter().find(|file: &&Entry| file.name == name);
    find(FILE_NAME).or_else(|| find(INDEX_NAME)).cloned()
}

/// For an application that was there the last time. One that ended during the look can have been
/// missed: what it had before was gone, and `app.shs` was not there yet.
fn look_again(dir: &Place) -> Result<Option<Entry>> {
    for name in [FILE_NAME, INDEX_NAME, FILE_NAME] {
        if let Some(file) = dir.join(name).entry()? {
            return Ok(Some(file));
        }
    }
    Ok(None)
}

/// Does the same with each item, for many of them at once, and gives them back in their order.
fn at_once<T: Send, R: Send>(items: Vec<T>, work: impl Fn(&T) -> R + Sync) -> Vec<(T, R)> {
    let workers = items.len().min(AT_ONCE);
    let (left, done) = (Mutex::new(items.into_iter().enumerate()), Mutex::new(Vec::new()));
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let next = left.lock().unwrap_or_else(PoisonError::into_inner).next();
                    let Some((at, item)) = next else { return };
                    let result = work(&item);
                    let mut done = done.lock().unwrap_or_else(PoisonError::into_inner);
                    done.push((at, (item, result)));
                }
            });
        }
    });
    let mut done = done.into_inner().unwrap_or_else(PoisonError::into_inner);
    done.sort_unstable_by_key(|(at, _)| *at);
    done.into_iter().map(|(_, both)| both).collect()
}

/// What is in the error for a file that was left out, as the storage gave no answer for others.
#[derive(Debug)]
struct NotTried;

impl fmt::Display for NotTried {
    fn fmt(&self, out: &mut fmt::Formatter) -> fmt::Result {
        write!(out, "the storage gave no answer for several files, so others wait")
    }
}

fn not_tried() -> Error {
    Error::from(std::io::Error::from(ErrorKind::TimedOut)).context(NotTried)
}

/// Counts tries in a row to which the storage gave no answer. Each can take half a minute, so after
/// `most` of them the others fail at once.
struct Misses {
    most: usize,
    missed: AtomicUsize,
}

impl Misses {
    fn new(most: usize) -> Self {
        Self { most, missed: AtomicUsize::new(0) }
    }

    fn count<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        if self.missed.load(Ordering::Relaxed) >= self.most {
            return Err(not_tried());
        }
        let result = work();
        if result.as_ref().is_err_and(is_away) {
            self.missed.fetch_add(1, Ordering::Relaxed);
        } else {
            self.missed.store(0, Ordering::Relaxed);
        }
        result
    }
}

/// `None` when the log has to be converted again.
fn open_stored(log: &EventLog, dir: &Place) -> Result<Option<OpenApp>> {
    let app = match open_converted(dir) {
        Err(error) if is_away(&error) => return Err(error),
        Err(_) => return Ok(None),
        Ok(app) => app,
    };
    let same = (app.info.log_modified, app.info.log_completed) == (log.modified, log.completed);
    // Older files don't have the size.
    let same = same && [0, log.size as i64].contains(&app.info.log_size);
    Ok(same.then_some(app))
}

fn open_converted(dir: &Place) -> Result<OpenApp> {
    let mut app = caught(|| OpenApp::open(dir))?;
    app.reader.advice = ADVICE;
    Ok(app)
}

/// Also returns why the conversion stopped early, if it did.
fn convert_one(log: &EventLog, dir: &Place, limits: &Limits) -> Result<(OpenApp, Option<String>)> {
    let stats = match dir.local() {
        Some(dir) => convert(log, dir, limits)?,
        None => {
            let temp = tempfile::tempdir()?;
            let stats = convert(log, temp.path(), limits)?;
            dir.join(FILE_NAME).put(&temp.path().join(FILE_NAME))?;
            stats
        }
    };
    Ok((open_converted(dir)?, stats.stopped))
}

/// Spark takes the end off a log's name when the application ends. Removes the history file that
/// was made before that, if there is one. A file that is not of the same application attempt is not
/// ours, so it stays, and so does a folder with other files.
fn remove_old(dir: &Place, app: &OpenApp) {
    if let Ok(old) = OpenApp::open(dir)
        && (&old.info.id, old.attempt()) == (&app.info.id, app.attempt())
        && dir.join(FILE_NAME).remove().is_ok()
    {
        let _ = dir.remove();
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
