//! One application's pages: everything under `/applications/<id>`, or `<id>/<attempt>`.
use crate::query::Query;
use crate::response::{Failure, Reply, bad_request, json, not_found, unavailable};
use crate::tasks::Logs;
use crate::{connect, sql, stages};
use anyhow::{Context, Result};
use regex::Regex;
use serde::Serialize;
use shs_format::container::{BlockKind, Reader};
use shs_format::peaks;
use shs_format::proto::{
    App, Environment, ExecutorSummary, Executors, Jobs, Rdds, ResourceProfileInfo,
    ResourceProfiles, RuntimeInfo, StageData, StageDetail, Stages,
};
use shs_format::tasks::TaskBlock;
use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::LazyLock;

const JOB_STATUSES: [&str; 4] = ["RUNNING", "SUCCEEDED", "FAILED", "UNKNOWN"];
const DRIVER: &str = "driver";

/// An open history file.
pub struct OpenApp {
    pub info: App,
    pub reader: Reader,
    /// Stages whose tasks Spark dropped. It can still save such a stage once more.
    dropped_tasks: HashSet<(i32, i32)>,
}

impl OpenApp {
    pub fn open(dir: &Path) -> Result<Self> {
        let reader = Reader::open(dir)?;
        let info = reader.message(BlockKind::App, 0, 0)?.context("no application block")?;
        let stages: Stages = reader.message(BlockKind::Stages, 0, 0)?.unwrap_or_default();
        let dropped = stages.dropped_tasks.iter().map(|stage| (stage.stage_id, stage.attempt_id));
        Ok(Self { info, reader, dropped_tasks: dropped.collect() })
    }

    pub fn stages(&self) -> Result<Vec<StageData>> {
        let all: Stages = self.reader.message(BlockKind::Stages, 0, 0)?.unwrap_or_default();
        let mut stages = all.stages;
        stages.retain(|stage| !stage.dropped);
        Ok(stages)
    }

    pub fn stage_detail(&self, stage: i32, attempt: i32) -> Result<StageDetail> {
        let detail = self.reader.message(BlockKind::StageDetail, stage as u64, attempt as u64)?;
        Ok(detail.unwrap_or_default())
    }

    pub fn task_block(&self, stage: i32, attempt: i32) -> Result<Option<TaskBlock>> {
        if self.dropped_tasks.contains(&(stage, attempt)) {
            return Ok(None);
        }
        let bytes = self.reader.read(BlockKind::Tasks, stage as u64, attempt as u64)?;
        bytes.map(TaskBlock::parse).transpose()
    }

    fn executors(&self) -> Result<Executors> {
        let mut all: Executors =
            self.reader.message(BlockKind::Executors, 0, 0)?.unwrap_or_default();
        all.executors.retain(|executor| !executor.dropped);
        Ok(all)
    }

    pub fn executor_logs(&self) -> Result<Logs> {
        let executors = self.executors()?.executors.into_iter();
        Ok(executors.map(|executor| (executor.id, executor.executor_logs)).collect())
    }
}

/// `page` is the part of `path` that follows the application ID and attempt.
pub fn handle(app: &OpenApp, page: &[&str], path: &str, query: &Query) -> Reply {
    // Spark repeats a path that it doesn't know, but not below "stages".
    let unknown = || not_found(path);
    match page {
        ["jobs"] => jobs(app, query),
        ["jobs", id] => job(app, number(id).map_err(|_| unknown())?),
        ["stages"] => stages::list(app, query),
        ["stages", id] => stages::attempts(app, number(id)?, query),
        ["stages", id, attempt] => stages::attempt(app, number(id)?, number(attempt)?, query),
        ["stages", id, attempt, "taskSummary"] => {
            stages::task_summary(app, number(id)?, number(attempt)?, query)
        }
        ["stages", id, attempt, "taskList"] => {
            stages::task_list(app, number(id)?, number(attempt)?, query)
        }
        ["stages", id, attempt, "taskTable"] => {
            stages::task_table(app, number(id)?, number(attempt)?, query)
        }
        ["executors"] => executors(app, true),
        ["allexecutors"] => executors(app, false),
        ["allmiscellaneousprocess"] => json(&app.executors()?.processes),
        ["storage", "rdd"] => rdds(app),
        ["storage", "rdd", id] => rdd(app, number(id).map_err(|_| unknown())?),
        ["environment"] => environment(app),
        ["sql"] => sql::list(app, query),
        ["sql", "sqlTable"] => sql::table(app, query),
        ["sql", id] => sql::one(app, id, query),
        ["connect", "sessions"] => connect::sessions(app, query),
        ["connect", "sessions", id] => connect::session(app, id, query),
        ["connect", "operations"] => connect::operations(app, query),
        ["connect", "operations", "detail"] => connect::operation(app, query),
        ["holdstatus"] => Err(unavailable("Hold status not available through the history server.")),
        ["executors", id, "threads"] => threads(id),
        ["threads"] => threads(query.first("executorId").unwrap_or_default()),
        ["stages", ..] => Err(not_found("")),
        _ => Err(unknown()),
    }
}

/// An ID in a path. Spark's web framework answers 404 when it is not a number.
fn number(text: &str) -> Result<i32, Failure> {
    let digits = text.bytes().all(|byte| byte.is_ascii_digit());
    text.parse().ok().filter(|_| digits).ok_or_else(|| not_found(""))
}

fn threads(executor: &str) -> Reply {
    if executor != DRIVER && !executor.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(bad_request("Invalid executorId: neither 'driver' nor number."));
    }
    Err(unavailable("Thread dumps not available through the history server."))
}

fn read_jobs(app: &OpenApp) -> Result<Jobs> {
    let mut all: Jobs = app.reader.message(BlockKind::Jobs, 0, 0)?.unwrap_or_default();
    all.jobs.retain(|job| !job.dropped);
    Ok(all)
}

/// Newest first.
fn jobs(app: &OpenApp, query: &Query) -> Reply {
    let statuses = query.choices("status", &JOB_STATUSES)?;
    let mut jobs = read_jobs(app)?.jobs;
    jobs.reverse();
    jobs.retain(|job| statuses.is_empty() || statuses.contains(&job.status.as_str()));
    json(&jobs)
}

fn job(app: &OpenApp, id: i32) -> Reply {
    let job = read_jobs(app)?.jobs.into_iter().find(|job| job.job_id == id);
    json(&job.ok_or_else(|| not_found(format!("unknown job: {id}")))?)
}

/// Spark still writes the names from before 3.1 too.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ExecutorView {
    is_blacklisted: bool,
    blacklisted_in_stages: Vec<i32>,
    #[serde(flatten)]
    executor: ExecutorSummary,
}

fn executors(app: &OpenApp, active_only: bool) -> Reply {
    let mut executors = app.executors()?.executors;
    if active_only {
        // Spark reads its index of active executors backwards.
        executors.retain(|executor| executor.is_active);
        executors.reverse();
    }
    let view = |mut executor: ExecutorSummary| {
        if executor.id == DRIVER {
            show_app_as_driver(&app.info, &mut executor);
        }
        ExecutorView {
            is_blacklisted: executor.is_excluded,
            blacklisted_in_stages: executor.excluded_in_stages.clone(),
            executor,
        }
    };
    json(&executors.into_iter().map(view).collect::<Vec<_>>())
}

/// The driver's time is the application's, and its garbage collection comes from its peaks.
fn show_app_as_driver(app: &App, driver: &mut ExecutorSummary) {
    driver.total_duration = match app.unlisted_end_time.unwrap_or(app.end_time) {
        0 => driver.total_duration,
        end if end < 0 || app.end_not_replayed => crate::now() - app.start_time,
        end => end - app.start_time,
    };
    if let Some(peaks) = &driver.peak_memory_metrics
        && let Some(position) = peaks::position(peaks::TOTAL_GC_TIME)
    {
        driver.total_gc_time = peaks.values[position];
    }
}

fn read_rdds(app: &OpenApp) -> Result<Rdds> {
    Ok(app.reader.message(BlockKind::Rdds, 0, 0)?.unwrap_or_default())
}

fn rdds(app: &OpenApp) -> Reply {
    let mut rdds = read_rdds(app)?.rdds;
    rdds.retain(|rdd| rdd.num_cached_partitions > 0);
    json(&rdds)
}

fn rdd(app: &OpenApp, id: i32) -> Reply {
    let rdd = read_rdds(app)?.rdds.into_iter().find(|rdd| rdd.id == id);
    json(&rdd.ok_or_else(|| not_found(format!("no rdd found w/ id {id}")))?)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EnvironmentView {
    runtime: RuntimeInfo,
    spark_properties: Vec<(String, String)>,
    hadoop_properties: Vec<(String, String)>,
    system_properties: Vec<(String, String)>,
    metrics_properties: Vec<(String, String)>,
    classpath_entries: Vec<(String, String)>,
    resource_profiles: Vec<ResourceProfileInfo>,
}

fn environment(app: &OpenApp) -> Reply {
    let environment: Option<Environment> = app.reader.message(BlockKind::Environment, 0, 0)?;
    // Spark gives the same answer as for an application it does not know.
    let environment = environment.ok_or_else(|| no_such_app(&app.info.id, app.attempt()))?;
    let profiles: Option<ResourceProfiles> =
        app.reader.message(BlockKind::ResourceProfiles, 0, 0)?;
    json(&EnvironmentView {
        runtime: environment.runtime.unwrap_or_default(),
        spark_properties: redact(environment.spark_properties),
        hadoop_properties: redact(environment.hadoop_properties),
        system_properties: redact(environment.system_properties),
        metrics_properties: redact(environment.metrics_properties),
        classpath_entries: environment.classpath_entries.into_iter().collect(),
        resource_profiles: profiles.unwrap_or_default().profiles,
    })
}

impl OpenApp {
    pub fn attempt(&self) -> Option<&str> {
        self.info.attempt_id.as_deref()
    }
}

pub fn no_such_app(id: &str, attempt: Option<&str>) -> Failure {
    let attempt = attempt.map(|attempt| format!("/{attempt}"));
    not_found(format!("no such app: {id}{}", attempt.unwrap_or_default()))
}

/// Hides values that look secret, by Spark's default for `spark.redaction.regex`.
fn redact(properties: BTreeMap<String, String>) -> Vec<(String, String)> {
    static SECRET: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new("(?i)secret|password|token|access[.]?key|credential").expect("a valid pattern")
    });
    let hide = |(key, value): (String, String)| {
        let secret = SECRET.is_match(&key) || SECRET.is_match(&value);
        (key, if secret { "*********(redacted)".into() } else { value })
    };
    properties.into_iter().map(hide).collect()
}
