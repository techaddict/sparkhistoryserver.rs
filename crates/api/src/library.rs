//! The applications in a folder of event logs, and the history files made from them.
use crate::app::{OpenApp, no_such_app};
use crate::dates;
use crate::download::Download;
use crate::query::Query;
use crate::response::{Failure, Reply, Response, bad_request, json, not_found};
use crate::settings::Settings;
use anyhow::{Context, Result};
use serde::Serialize;
use shs_format::container::FILE_NAME;
use shs_format::json::date;
use shs_format::proto::App;
use shs_replay::convert::convert;
use shs_replay::limits::Limits;
use shs_replay::log::{EventLog, IN_PROGRESS};
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

#[derive(Default)]
struct Application {
    name: String,
    /// The newest is first.
    attempts: Vec<Attempt>,
}

struct Attempt {
    app: OpenApp,
    log: EventLog,
}

pub struct Library {
    /// By application ID.
    apps: BTreeMap<String, Application>,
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
                    let entry = apps.entry(app.info.id.clone()).or_default();
                    entry.name = app.info.name.clone();
                    entry.attempts.retain(|other| other.app.info.attempt_id != app.info.attempt_id);
                    entry.attempts.push(Attempt { app, log });
                    entry.attempts.sort_by_key(|attempt| Reverse(attempt.app.info.start_time));
                }
                Err(error) => report(&format!("skipped {}: {error:#}", name.to_string_lossy())),
            }
        }
        let log_dir = std::fs::canonicalize(logs)?.display().to_string();
        Ok(Self { apps, log_dir, scanned })
    }

    /// Without this, the settings are Spark's defaults.
    pub fn with_settings(mut self, settings: Settings) -> Self {
        let settings = Arc::new(settings);
        for attempt in self.apps.values_mut().flat_map(|app| &mut app.attempts) {
            attempt.app.settings = settings.clone();
        }
        self
    }

    /// Spark finds an attempt only by its exact ID, and one without an ID only without one.
    pub fn attempt(&self, id: &str, attempt: Option<&str>) -> Option<&OpenApp> {
        let mut attempts = self.apps.get(id)?.attempts.iter().map(|attempt| &attempt.app);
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
            logs: wanted.map(|attempt| attempt.log.clone()).collect(),
        };
        if download.check().is_err() {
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

/// Also returns why the conversion stopped early, if it did.
fn open_one(log: &EventLog, dir: &Path, limits: &Limits) -> Result<(OpenApp, Option<String>)> {
    if let Ok(app) = OpenApp::open(dir)
        && (app.info.log_modified, app.info.log_completed) == (log.modified, log.completed)
    {
        return Ok((app, None));
    }
    let stats = convert(log, dir, limits)?;
    Ok((OpenApp::open(dir)?, stats.stopped))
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
