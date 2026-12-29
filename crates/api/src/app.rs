//! One application's pages: everything under `/applications/<id>`, or `<id>/<attempt>`.
use crate::query::Query;
use crate::response::{Failure, Reply, bad_request, json, json_text, not_found, unavailable};
use crate::settings::Settings;
use crate::tasks::Logs;
use crate::{connect, sql, stages};
use anyhow::{Context, Result};
use serde::Serialize;
use shs_format::container::{BlockKind, Reader};
use shs_format::peaks;
use shs_format::place::Place;
use shs_format::proto::{
    App, Clients, Environment, ExecutorSummary, Executors, JobData, Jobs, RddGraph, RddStorageInfo,
    Rdds, ResourceProfileInfo, ResourceProfiles, RuntimeInfo, SqlExecutions, StageData,
    StageDetail, Stages, StreamingQueries,
};
use shs_format::tasks::TaskBlock;
use std::collections::HashSet;
use std::sync::{Arc, LazyLock, OnceLock};

const JOB_STATUSES: [&str; 4] = ["RUNNING", "SUCCEEDED", "FAILED", "UNKNOWN"];
const DRIVER: &str = "driver";
/// Until an application gets the settings of the server. One for all, as each takes some memory.
static DEFAULT: LazyLock<Arc<Settings>> = LazyLock::new(Arc::default);

/// An open history file.
pub struct OpenApp {
    pub info: App,
    pub reader: Reader,
    /// Stages whose tasks Spark dropped. It can still save such a stage once more.
    dropped_tasks: HashSet<(i32, i32)>,
    dropped_graphs: HashSet<i32>,
    sections: OnceLock<Sections>,
    pub(crate) settings: Arc<Settings>,
}

/// What an application has besides jobs, which decides the tabs of its pages.
#[derive(Debug, Clone, Copy, Default)]
pub struct Sections {
    pub sql: bool,
    pub thrift: bool,
    pub streaming: bool,
    pub connect: bool,
}

impl OpenApp {
    pub fn open(dir: impl Into<Place>) -> Result<Self> {
        Self::new(Reader::open(dir)?)
    }

    /// Reads all of the file when there is another one that can count in its place.
    pub fn open_checked(dir: impl Into<Place>) -> Result<Self> {
        Self::new(Reader::open_checked(dir)?)
    }

    fn new(reader: Reader) -> Result<Self> {
        let info = reader.message(BlockKind::App, 0, 0)?.context("no application block")?;
        // Only `dropped_tasks` and `dropped_graphs`, as the stages can take much memory.
        let stages: Stages = reader.fields(BlockKind::Stages, &[2, 4])?.unwrap_or_default();
        let dropped = stages.dropped_tasks.iter().map(|stage| (stage.stage_id, stage.attempt_id));
        let dropped_tasks = dropped.collect();
        let dropped_graphs = stages.dropped_graphs.into_iter().collect();
        Ok(Self {
            info,
            reader,
            dropped_tasks,
            dropped_graphs,
            sections: OnceLock::new(),
            settings: DEFAULT.clone(),
        })
    }

    pub fn sections(&self) -> Result<Sections> {
        if let Some(sections) = self.sections.get() {
            return Ok(*sections);
        }
        let queries: SqlExecutions =
            self.reader.message(BlockKind::SqlExecutions, 0, 0)?.unwrap_or_default();
        let streaming: StreamingQueries =
            self.reader.message(BlockKind::StreamingQueries, 0, 0)?.unwrap_or_default();
        let has_sessions = |kind| -> Result<bool> {
            let clients: Clients =
                self.reader.message(BlockKind::Clients, kind, 0)?.unwrap_or_default();
            Ok(clients.sessions.iter().any(|session| !session.dropped))
        };
        let sections = Sections {
            sql: queries.executions.iter().any(|query| !query.dropped),
            thrift: has_sessions(1)?,
            // Spark looks for queries that started in 1970 or later.
            streaming: (streaming.queries.iter())
                .any(|query| !query.dropped && query.start_time >= 0),
            connect: has_sessions(0)?,
        };
        Ok(*self.sections.get_or_init(|| sections))
    }

    pub fn jobs(&self) -> Result<Vec<JobData>> {
        let all: Jobs = self.reader.message(BlockKind::Jobs, 0, 0)?.unwrap_or_default();
        Ok(all.jobs.into_iter().filter(|job| !job.dropped).collect())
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
        let read = |kind, a, b| self.reader.read(kind, a, b);
        TaskBlock::read(read, stage as u64, attempt as u64)
    }

    pub fn executors(&self) -> Result<Executors> {
        let mut all: Executors =
            self.reader.message(BlockKind::Executors, 0, 0)?.unwrap_or_default();
        all.executors.retain(|executor| !executor.dropped);
        // Spark asks the replayed events here, not its list of applications.
        let completed = self.info.unlisted_end_time.is_some()
            || (self.info.completed && !self.info.end_not_replayed);
        for executor in &mut all.executors {
            if let Some(links) = self.settings.log_links(completed, &executor.attributes) {
                executor.executor_logs = links;
            }
        }
        Ok(all)
    }

    /// The RDDs without their partitions and shares.
    pub fn rdds(&self) -> Result<Rdds> {
        Ok(self.reader.message(BlockKind::Rdds, 0, 0)?.unwrap_or_default())
    }

    /// The whole RDD.
    pub fn rdd(&self, id: i32) -> Result<Option<RddStorageInfo>> {
        let mut found = None;
        self.reader.shared(BlockKind::Rdd, &[id.into()], |_, rdd| {
            found = Some(rdd);
            Ok(())
        })?;
        Ok(found)
    }

    pub fn environment(&self) -> Result<Option<Environment>> {
        self.reader.message(BlockKind::Environment, 0, 0)
    }

    /// The graphs of these stages. `None` for one that Spark doesn't have.
    pub fn graphs(&self, stages: &[i32]) -> Result<Vec<Option<RddGraph>>> {
        let ids: Vec<_> = stages.iter().map(|id| i64::from(*id)).collect();
        let mut graphs = vec![None; stages.len()];
        self.reader.shared(BlockKind::RddGraph, &ids, |at, graph: RddGraph| {
            graphs[at] = (!self.dropped_graphs.contains(&stages[at])).then_some(graph);
            Ok(())
        })?;
        Ok(graphs)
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

/// Newest first.
fn jobs(app: &OpenApp, query: &Query) -> Reply {
    let statuses = query.choices("status", &JOB_STATUSES)?;
    let mut jobs = app.jobs()?;
    jobs.reverse();
    jobs.retain(|job| statuses.is_empty() || statuses.contains(&job.status.as_str()));
    json(&jobs)
}

fn job(app: &OpenApp, id: i32) -> Reply {
    let job = app.jobs()?.into_iter().find(|job| job.job_id == id);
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

fn rdds(app: &OpenApp) -> Reply {
    let rdds = app.rdds()?.rdds.into_iter();
    let cached = rdds.filter(|rdd| rdd.num_cached_partitions > 0);
    let ids: Vec<_> = cached.map(|rdd| i64::from(rdd.id)).collect();
    // Together they can have millions of partitions, so only one is in memory at a time.
    let mut body = vec![b'['];
    app.reader.shared(BlockKind::Rdd, &ids, |_, rdd: RddStorageInfo| {
        if body.len() > 1 {
            body.push(b',');
        }
        Ok(serde_json::to_writer(&mut body, &rdd)?)
    })?;
    body.push(b']');
    Ok(json_text(body))
}

fn rdd(app: &OpenApp, id: i32) -> Reply {
    json(&app.rdd(id)?.ok_or_else(|| not_found(format!("no rdd found w/ id {id}")))?)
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
    let environment = app.environment()?;
    // Spark gives the same answer as for an application it does not know.
    let environment = environment.ok_or_else(|| no_such_app(&app.info.id, app.attempt()))?;
    let profiles: Option<ResourceProfiles> =
        app.reader.message(BlockKind::ResourceProfiles, 0, 0)?;
    let settings = &app.settings;
    json(&EnvironmentView {
        runtime: environment.runtime.unwrap_or_default(),
        spark_properties: settings.redact(environment.spark_properties),
        hadoop_properties: settings.redact(environment.hadoop_properties),
        system_properties: settings.redact(environment.system_properties),
        metrics_properties: settings.redact(environment.metrics_properties),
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
