//! What the server knows at one time: the applications of the event logs and of our Spark plugin.
//! `Keeper` makes a new one when something changes.
use crate::app::{OpenApp, no_such_app};
use crate::dates;
use crate::download::Download;
use crate::folders::Folders;
use crate::keeper::Keeper;
use crate::query::Query;
use crate::queue::{Position, Queue};
use crate::response::{Failure, Reply, Response, bad_request, json, not_found, unavailable};
use crate::settings::Settings;
use anyhow::{Result, ensure};
use serde::Serialize;
use shs_format::json::date;
use shs_format::place::Place;
use shs_format::proto::App;
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

/// What someone is told who asks for an application that isn't found while the server starts.
pub const NOT_YET: &str = "The server has not looked through all event logs yet.";

#[derive(Default)]
pub(crate) struct Application {
    name: String,
    /// The newest is first.
    attempts: Vec<Attempt>,
}

#[derive(Clone)]
pub struct Attempt {
    /// For the list of applications.
    pub info: Arc<App>,
    /// `None` until the event log is converted.
    pub app: Option<Arc<OpenApp>>,
    /// `None` when our Spark plugin wrote the history file and Spark no log, or the log is gone.
    pub log: Option<Arc<EventLog>>,
    /// The name of the event log that the history file is made from. `None` for one of our plugin.
    pub name: Option<OsString>,
    /// The folder of the history file. This is another one while the log was renamed and not converted
    /// again since then.
    pub file: Option<OsString>,
    /// Whether the log changed since then.
    pub stale: bool,
    /// What the next look tries again. Until then the log is not converted.
    pub later: Option<Later>,
}

/// What the storage did not give.
#[derive(Clone, Copy, PartialEq)]
pub enum Later {
    Log,
    /// The history file. It may well be fine.
    File,
}

#[derive(Default)]
pub struct Library {
    /// By application ID.
    pub(crate) apps: BTreeMap<String, Application>,
    /// Why event logs can't be converted, by the IDs of their application and attempt.
    pub problems: BTreeMap<(String, Option<String>), String>,
    /// Why the storage doesn't answer, while it is away.
    pub away: Option<String>,
    /// The folders of the event logs. `None` only in an empty library.
    pub folders: Option<Arc<Folders>>,
    /// When the folder was last looked through. `None` before the first time.
    pub scanned: Option<i64>,
    pub(crate) queue: Arc<Queue>,
}

impl Library {
    /// Converts all logs that are new or changed since the last time, and `report` is told which can't
    /// be read. For tests, as `Keeper` can also do this while the server answers.
    pub fn open(
        logs: impl Into<Place>,
        store: impl Into<Place>,
        limits: &Limits,
        mut report: impl FnMut(&str),
    ) -> Result<Arc<Self>> {
        let told: Arc<Mutex<Vec<String>>> = Arc::default();
        let tell = told.clone();
        let settings = Settings::default();
        let keeper = Keeper::new(
            Folders::one(logs.into())?,
            store.into(),
            None,
            limits,
            settings,
            move |text| {
                tell.lock().unwrap_or_else(PoisonError::into_inner).push(text.to_owned());
            },
        )?;
        keeper.look()?;
        keeper.convert_all();
        for text in std::mem::take(&mut *told.lock().unwrap_or_else(PoisonError::into_inner)) {
            report(&text);
        }
        Ok(keeper.library())
    }

    /// Adds an attempt, or puts it in place of the one with the same ID.
    pub(crate) fn add(&mut self, attempt: Attempt) {
        let info = &attempt.info;
        let entry = self.apps.entry(info.id.clone()).or_default();
        entry.name = info.name.clone();
        entry.attempts.retain(|other| other.info.attempt_id != info.attempt_id);
        entry.attempts.push(attempt);
        entry.attempts.sort_by_key(|attempt| Reverse(attempt.info.start_time));
    }

    /// How many event logs wait for their conversion or are converted now.
    pub fn in_work(&self) -> usize {
        self.queue.len()
    }

    /// How far the conversion of an attempt's log is. `None` when it is done.
    pub fn position(&self, attempt: &Attempt) -> Option<Position> {
        self.queue.position(attempt.name.as_ref()?)
    }

    /// Spark finds an attempt only by its exact ID, and one without an ID only without one.
    pub fn attempt(&self, id: &str, attempt: Option<&str>) -> Option<&OpenApp> {
        self.find(id, attempt)?.app.as_deref()
    }

    /// The same, also when it has no history file yet.
    pub fn find(&self, id: &str, attempt: Option<&str>) -> Option<&Attempt> {
        let mut attempts = self.apps.get(id)?.attempts.iter();
        attempts.find(|one| one.info.attempt_id.as_deref() == attempt)
    }

    /// The error for an attempt that `find` doesn't know. The message is Spark's, and when its log
    /// can't be converted, also says why.
    pub(crate) fn missing(&self, id: &str, attempt: Option<&str>) -> Failure {
        let Failure(status, mut message) = no_such_app(id, attempt);
        let key = (id.to_owned(), attempt.map(str::to_owned));
        if let Some(problem) = self.problems.get(&key) {
            message += &format!(". Its event log can't be converted: {problem}");
            return Failure(status, message);
        }
        self.unknown(Failure(status, message))
    }

    /// Until the first look is done, nobody knows whether an application is there.
    fn unknown(&self, failure: Failure) -> Failure {
        match self.scanned {
            Some(_) => failure,
            None => unavailable(self.away.as_deref().unwrap_or(NOT_YET)),
        }
    }

    /// The ID of the newest attempt, and the name of the application.
    pub fn newest(&self, id: &str) -> Option<(Option<&str>, &str)> {
        let app = self.apps.get(id)?;
        Some((app.attempts[0].info.attempt_id.as_deref(), &app.name))
    }

    /// Whether there is an application that has ended, or one that has not.
    pub fn has_any(&self, completed: bool) -> bool {
        self.apps.values().any(|app| app.attempts[0].info.completed == completed)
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
        apps.sort_by_key(|(id, app)| Reverse((app.attempts[0].info.end_time, *id)));
        let shown = apps.into_iter().filter(|(_, app)| {
            let attempts = &app.attempts;
            let running = !attempts[0].info.completed;
            let status = if running { "RUNNING" } else { "COMPLETED" };
            (statuses.is_empty() || statuses.contains(&status))
                && attempts.iter().any(|Attempt { info, .. }| {
                    let end_fits = match running {
                        true => ended.1 > crate::now(),
                        false => (ended.0..=ended.1).contains(&info.end_time),
                    };
                    (started.0..=started.1).contains(&info.start_time) && end_fits
                })
        });
        let limit = limit.map_or(usize::MAX, |limit| limit.max(0) as usize);
        json(&shown.take(limit).map(|(_, app)| self.view(app)).collect::<Vec<_>>())
    }

    pub fn one(&self, id: &str) -> Reply {
        let app = self.apps.get(id);
        let app = app.ok_or_else(|| self.unknown(not_found(format!("unknown app: {id}"))))?;
        json(&self.view(app))
    }

    pub fn one_attempt(&self, id: &str, attempt: &str) -> Reply {
        let found = self.find(id, Some(attempt));
        let unknown = || self.unknown(not_found(format!("unknown app {id}, attempt {attempt}")));
        let found = found.ok_or_else(unknown)?;
        json(&self.attempt_view(found))
    }

    /// The event logs of one attempt, or of all when none is given.
    pub fn logs(&self, id: &str, attempt: Option<&str>) -> Reply {
        // Spark takes an application without a plain attempt when it has one with the ID 1.
        let known = self.find(id, attempt).is_some()
            || (attempt.is_none() && self.find(id, Some("1")).is_some());
        let app = self.apps.get(id).filter(|_| known);
        let unknown = || self.unknown(no_such_app(id, attempt.or(Some("1"))));
        let app = app.ok_or_else(unknown)?;
        let wanted = app
            .attempts
            .iter()
            .filter(|one| attempt.is_none() || one.info.attempt_id.as_deref() == attempt);
        let suffix = attempt.map(|attempt| format!("-{attempt}")).unwrap_or_default();
        let download = Download {
            file_name: format!("eventLogs-{id}{suffix}.zip"),
            logs: wanted.filter_map(|attempt| attempt.log.as_deref().cloned()).collect(),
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
            id: &app.attempts[0].info.id,
            name: &app.name,
            attempts: app.attempts.iter().map(|attempt| self.attempt_view(attempt)).collect(),
        }
    }

    fn attempt_view<'a>(&'a self, attempt: &'a Attempt) -> AttemptView<'a> {
        let app = &attempt.info;
        let folder = self.folders.as_ref().map(|folders| folders.of(attempt.log.as_deref()));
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
            log_source_name: folder.map_or("", |folder| &folder.name),
            log_source_full_path: folder.map_or("", |folder| &folder.address),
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

/// Fails when history files would go into a folder of event logs or into a rolling log. Another folder
/// among the logs is fine, as neither Spark nor we look for logs there.
pub fn keep_out(store: &Place, logs: &Folders) -> Result<()> {
    for folder in logs.iter() {
        let (store, logs) = match (store.local(), folder.place.local()) {
            (Some(store), Some(logs)) => ((&real(store)?).into(), (&real(logs)?).into()),
            _ => (store.clone(), folder.place.clone()),
        };
        // The one right in the folder of the logs.
        let above = std::iter::successors(Some(store.clone()), Place::parent);
        let mut above = above.take_while(|place| place.is_in(&logs));
        let is_in_log = above.any(|place| {
            place.parent().as_ref() == Some(&logs) && place.name().starts_with("eventlog_v2_")
        });
        ensure!(
            store != logs && !is_in_log,
            "the folder for history files, {store}, is among the event logs in {}. Use one of its own",
            folder.address
        );
    }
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
