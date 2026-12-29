//! What the log's events add up to, after Spark's `AppStatusListener`. When Spark replays a log,
//! it saves most things only when they end, and those still open once more at the end of the log.
mod clients;
mod ended;
mod executors;
mod kept;
mod lazy;
pub(crate) mod plan;
mod rdd_graph;
mod shared;
mod sql;
mod stages;
mod storage;
mod streaming;
mod tasks;

use crate::events::*;
use crate::limits::{Limits, number_to_remove};
use crate::log::EventLog;
use crate::metrics::ExecutorMetrics;
use crate::scala_order::ConcurrentKeys;
use anyhow::{Context, Result, ensure};
use clients::ServerState;
use ended::Ended;
use executors::{DRIVER, Executor, is_usable, parse_cpus, task_slots};
use kept::Kept;
use lazy::Lazy;
use prost::Message;
use rdd_graph::Graphs;
use shared::Shared;
use shs_format::container::{BlockKind, Writer, pack, unpack};
use shs_format::proto::{
    App, Environment, ExecutorResourceRequest, ExecutorSummary, Executors, JobData, Jobs, Pool,
    ProcessSummary, RddStorageInfo, Rdds, ResourceProfileInfo, ResourceProfiles, RuntimeInfo,
    StageData, StageDetail, StageId, Stages, StreamBlock, TaskResourceRequest,
};
use sql::Sql;
use stages::{ACTIVE, COMPLETE, Job, PENDING, RUNNING, SKIPPED, Stage};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};
use storage::Rdd;
use streaming::Streaming;
pub use tasks::TaskRow;
use tasks::Tasks;

/// Stage ID and attempt.
type StageKey = (i32, i32);

#[derive(Clone)]
pub struct State {
    app: Option<App>,
    spark_version: String,
    /// `None` when the events come from the application itself.
    log_modified: Option<i64>,
    log_completed: bool,
    log_size: u64,
    pub dropped_events: i64,
    /// See `App`.
    pub stopped: String,
    environment: Option<Environment>,
    profiles: BTreeMap<i32, ResourceProfileInfo>,
    cpus_per_task: f64,
    /// Jobs that have not ended, or whose stages have not.
    jobs: BTreeMap<i32, Job>,
    ended_jobs: Ended<i32, JobData>,
    /// So that a new stage needn't look at every job there ever was.
    running_jobs: BTreeSet<i32>,
    /// Stages that have not ended, or still have tasks running.
    stages: BTreeMap<StageKey, Lazy<Stage>>,
    /// The keys of `stages`, in the order in which Spark goes through them.
    stage_order: ConcurrentKeys,
    ended_stages: Ended<StageKey, StageData>,
    executors: BTreeMap<String, Lazy<Executor>>,
    /// Removed executors that can still get metrics from a stage.
    dead_executors: BTreeMap<String, Lazy<Executor>>,
    removed_executors: BTreeMap<String, Lazy<ExecutorSummary>>,
    processes: BTreeMap<String, ProcessSummary>,
    rdds: BTreeMap<i32, Lazy<Rdd>>,
    tasks: Tasks,
    sql: Sql,
    streaming: Streaming,
    connect: ServerState,
    thrift: ServerState,
    /// The stages in each scheduler pool.
    pools: BTreeMap<String, BTreeSet<i32>>,
    /// By block and executor.
    stream_blocks: BTreeMap<(String, String), StreamBlock>,
    graphs: Graphs,
    succeeded_jobs: i32,
    completed_stages: i32,
    limits: Limits,
    /// What Spark would still have of the jobs, stages and executors it saved.
    kept_jobs: Kept<i32>,
    kept_stages: Kept<StageKey>,
    kept_executors: Kept<String>,
    /// Stages dropped after a detail block was written for them.
    dropped_details: HashSet<StageKey>,
}

impl State {
    pub fn new(log: &EventLog, limits: Limits) -> Self {
        Self {
            log_modified: Some(log.modified),
            log_completed: log.completed,
            log_size: log.size,
            ..Self::with(limits, false)
        }
    }

    /// For an application whose events come in while it runs.
    pub fn live(limits: Limits) -> Self {
        Self::with(limits, true)
    }

    /// With `running`, what ended takes as little memory as possible.
    fn with(limits: Limits, running: bool) -> Self {
        Self {
            app: None,
            spark_version: String::new(),
            log_modified: None,
            log_completed: true,
            log_size: 0,
            dropped_events: 0,
            stopped: String::new(),
            environment: None,
            profiles: BTreeMap::new(),
            cpus_per_task: 1.0,
            jobs: BTreeMap::new(),
            ended_jobs: Ended::new(running),
            running_jobs: BTreeSet::new(),
            stages: BTreeMap::new(),
            stage_order: ConcurrentKeys::default(),
            ended_stages: Ended::new(running),
            executors: BTreeMap::new(),
            dead_executors: BTreeMap::new(),
            removed_executors: BTreeMap::new(),
            processes: BTreeMap::new(),
            rdds: BTreeMap::new(),
            tasks: Tasks::new(running),
            sql: Sql::new(limits.sql_executions, running),
            streaming: Streaming::new(limits.streaming_queries),
            connect: ServerState::new(
                Server::Connect,
                limits.connect_sessions,
                limits.connect_operations,
            ),
            thrift: ServerState::new(
                Server::Thrift,
                limits.thrift_sessions,
                limits.thrift_operations,
            ),
            pools: BTreeMap::new(),
            stream_blocks: BTreeMap::new(),
            graphs: Graphs::default(),
            succeeded_jobs: 0,
            completed_stages: 0,
            limits,
            kept_jobs: Kept::default(),
            kept_stages: Kept::default(),
            kept_executors: Kept::default(),
            dropped_details: HashSet::new(),
        }
    }

    pub fn apply(&mut self, event: Event, writer: &mut Writer) -> Result<()> {
        match event {
            Event::TaskStart(e) => {
                self.sql.task_started(&e);
                self.task_start(*e);
            }
            Event::TaskEnd(e) => {
                self.sql.task_ended(&e)?;
                self.task_end(*e, writer)?;
            }
            Event::WriterEnd(e) => self.dropped_events = e.dropped,
            Event::LogStart(e) => self.spark_version = e.version,
            Event::AppStart(e) => self.app_start(e)?,
            Event::AppEnd(e) => self.app_end(e),
            Event::Environment(e) => self.environment(*e),
            Event::ResourceProfile(e) => self.resource_profile(e),
            Event::ExecutorAdded(e) => self.executor_added(e),
            Event::ExecutorRemoved(e) => self.executor_removed(e),
            Event::Excluded(e, excluded) => self.excluded(&e, excluded),
            Event::ExcludedForStage(e) => self.excluded_for_stage(&e),
            Event::BlockManagerAdded(e) => self.block_manager_added(e),
            Event::BlockUpdated(e) => self.block_updated(&e.info),
            Event::Unpersist(e) => {
                if let Some(rdd) = self.rdds.remove(&e.rdd) {
                    rdd.take().release(&mut self.executors);
                }
            }
            Event::ProcessAdded(e) => self.process_added(e),
            Event::MetricsUpdate(e) => {
                e.tasks.iter().try_for_each(|task| self.sql.task_updated(task))?;
                for update in e.updates.unwrap_or_default() {
                    let stage = (update.stage, update.attempt);
                    self.executor_metrics(stage, &e.executor, &update.metrics, false);
                }
            }
            Event::StageMetrics(e) => {
                self.executor_metrics((e.stage, e.attempt), &e.executor, &e.metrics, true);
            }
            Event::JobStart(mut e) => {
                let stages = e.take_stages();
                self.sql.job_started(&e, &stages, writer)?;
                if let Some(properties) = &e.properties {
                    let (tags, group) = (properties.tags.as_deref(), properties.group.as_deref());
                    self.connect.job_started(e.id, tags, group);
                    self.thrift.job_started(e.id, tags, group);
                }
                self.job_start(&e, stages, writer)?;
            }
            Event::JobEnd(e) => {
                self.sql.job_ended(&e, writer)?;
                self.job_end(&e, writer)?;
            }
            Event::StageSubmitted(e) => {
                self.sql.stage_submitted(&e.info);
                self.stage_submitted(e);
            }
            Event::StageCompleted(e) => self.stage_completed(e, writer)?,
            Event::SqlStart(e) => {
                self.connect.query_started(e.id, &e.tags);
                self.sql.started(*e, writer)?;
            }
            Event::SqlPlanUpdate(e) => self.sql.plan_changed(*e, writer)?,
            Event::SqlMetrics(e) => self.sql.metrics_added(e, writer)?,
            Event::SqlEnd(e) => self.sql.ended(e, writer)?,
            Event::DriverUpdates(e) => self.sql.driver_updates(e),
            Event::QueryStarted(e) => self.streaming.started(e),
            Event::QueryProgress(e) => self.streaming.progress(e, writer)?,
            Event::QueryTerminated(e) => self.streaming.terminated(e, writer)?,
            Event::Client(Server::Connect, step, e) => {
                self.connect.apply(step, *e, writer)?;
            }
            Event::Client(Server::Thrift, step, e) => {
                self.thrift.apply(step, *e, writer)?;
            }
        }
        Ok(())
    }

    pub fn has_app(&self) -> bool {
        self.app.is_some()
    }

    fn app_start(&mut self, e: AppStart) -> Result<()> {
        let id = e.id.context("the application has no ID")?;
        self.app = Some(App {
            id,
            name: e.name,
            attempt_id: e.attempt,
            start_time: e.time,
            end_time: -1,
            spark_user: e.user,
            ..Default::default()
        });
        if let (Some(logs), Some(driver)) = (e.driver_logs, self.executors.get_mut(DRIVER)) {
            driver.info.executor_logs = logs.in_protocol_order();
            driver.info.attributes = e.driver_attributes.unwrap_or_default().in_protocol_order();
            self.executor_saved(DRIVER, true);
        }
        Ok(())
    }

    fn app_end(&mut self, e: AppEnd) {
        let Some(app) = &mut self.app else { return };
        // For its list, Spark reads a log in progress only up to the start and the environment.
        if !self.log_completed && self.environment.is_some() {
            app.unlisted_end_time = Some(e.time);
            return;
        }
        app.end_time = e.time;
        app.duration = e.time - app.start_time;
        app.completed = true;
        app.exit_code = e.exit_code;
    }

    /// The end that Spark's application list shows although the replay stopped before it.
    pub fn listed_end(&mut self, e: AppEnd) {
        if let Some(app) = self.app.as_mut().filter(|app| !app.completed) {
            app.end_not_replayed = true;
            self.app_end(e);
        }
    }

    fn environment(&mut self, mut e: EnvironmentUpdate) {
        if let Some(cpus) = e.spark.get("spark.task.cpus").and_then(|cpus| parse_cpus(cpus)) {
            self.cpus_per_task = cpus;
        }
        self.environment = Some(Environment {
            runtime: Some(RuntimeInfo {
                java_version: e.jvm.remove("Java Version"),
                java_home: e.jvm.remove("Java Home"),
                scala_version: e.jvm.remove("Scala Version"),
            }),
            spark_properties: e.spark,
            hadoop_properties: e.hadoop.unwrap_or_default(),
            system_properties: e.system,
            metrics_properties: e.metrics.unwrap_or_default(),
            classpath_entries: e.classpath,
        });
    }

    fn resource_profile(&mut self, e: ResourceProfile) {
        let executor = e.executor.into_iter().map(|(key, r)| {
            let request = ExecutorResourceRequest {
                resource_name: r.name,
                amount: r.amount,
                discovery_script: r.discovery_script,
                vendor: r.vendor,
            };
            (key, request)
        });
        let task = e
            .task
            .into_iter()
            .map(|(key, r)| (key, TaskResourceRequest { resource_name: r.name, amount: r.amount }));
        let profile = ResourceProfileInfo {
            id: e.id,
            executor_resources: executor.collect(),
            task_resources: task.collect(),
        };
        self.profiles.insert(e.id, profile);
    }

    fn process_added(&mut self, e: ProcessAdded) {
        let process = self.processes.entry(e.process_id.clone()).or_insert_with(|| {
            ProcessSummary { id: e.process_id, add_time: e.time, ..Default::default() }
        });
        process.host_port = e.info.host_port;
        process.is_active = true;
        process.total_cores = e.info.cores;
        process.process_logs = e.info.log_url_info.into_text();
    }

    // ---- Executors and storage ----

    fn executor(&mut self, id: &str, time: i64) -> &mut Executor {
        self.executors.entry(id.to_owned()).or_insert_with(|| {
            self.kept_executors.start_over(&id.to_owned());
            Executor::new(id, time).into()
        })
    }

    fn executor_added(&mut self, e: ExecutorAdded) {
        let profile = self.profiles.get(&e.info.profile.unwrap_or(0));
        let cpus = profile.and_then(|p| p.task_resources.get("cpus")).map(|r| r.amount);
        let cpus = cpus.filter(|cpus| is_usable(*cpus));
        let max_tasks = task_slots(e.info.cores, cpus.unwrap_or(self.cpus_per_task));
        self.executor(&e.id, e.time).added(e, max_tasks);
    }

    fn executor_removed(&mut self, e: ExecutorRemoved) {
        let Some(mut executor) = self.executors.remove(&e.id) else { return };
        executor.info.is_active = false;
        executor.info.remove_time = Some(e.time);
        executor.info.remove_reason = e.reason;
        self.removed_executors.insert(e.id.clone(), executor.summary().into());
        self.executor_saved(&e.id, false);
        self.limit_executors();
        self.drop_from_rdds(&e.id, false);
        if self.has_stage_before(e.time) {
            self.dead_executors.insert(e.id, executor);
        }
    }

    /// Call when Spark saves the executor.
    fn executor_saved(&mut self, id: &str, active: bool) {
        // Of the removed ones, those with the lowest ID go first.
        if self.kept_executors.save(&id.to_owned(), (!active).then_some(0)) {
            self.limit_executors();
        }
    }

    fn limit_executors(&mut self) {
        let removed = self.kept_executors.len() as i64 - self.executors.len() as i64;
        self.kept_executors.drop_oldest(number_to_remove(removed, self.limits.dead_executors));
    }

    fn has_stage_before(&self, time: i64) -> bool {
        self.stages.values().any(|stage| stage.info.submitted.unwrap_or(0) < time)
    }

    fn drop_from_rdds(&mut self, executor: &str, keep_sizes: bool) {
        for rdd in self.rdds.values_mut() {
            rdd.remove_share(executor);
            rdd.remove_executor(executor, keep_sizes);
        }
    }

    fn excluded(&mut self, e: &Exclusion, excluded: bool) {
        if let Some(executor) = e.executor_id.as_ref().and_then(|id| self.executors.get_mut(id)) {
            executor.info.is_excluded = excluded;
        }
        if let Some(host) = &e.host_id {
            for (id, executor) in &mut self.executors {
                if id != DRIVER && executor.host_name() == host {
                    executor.info.is_excluded = excluded;
                }
            }
        }
    }

    fn excluded_for_stage(&mut self, e: &Exclusion) {
        let mut stage = self.stages.get_mut(&(e.stage_id, e.stage_attempt_id));
        if let Some(id) = &e.executor_id {
            if let Some(stage) = &mut stage {
                stage.exclude(id);
            }
            if let Some(executor) = self.executors.get_mut(id) {
                executor.excluded_in.insert(e.stage_id);
            }
        }
        let Some(host) = &e.host_id else { return };
        for (id, executor) in self.executors.iter_mut().filter(|(id, _)| *id != DRIVER) {
            // Spark compares the stage's executors by host only, and the others also by address.
            if let Some(stage) = stage.as_mut().filter(|_| executor.host.as_ref() == Some(host)) {
                stage.exclude(id);
            }
            if executor.host_name() == host {
                executor.excluded_in.insert(e.stage_id);
            }
        }
    }

    fn block_manager_added(&mut self, e: BlockManagerAdded) {
        let id = &e.manager.executor;
        if self.executor(id, e.time.unwrap_or(-1)).info.host_port.is_some() {
            // The block manager registered again, so its blocks are gone.
            self.drop_from_rdds(id, true);
            let executor = self.executor(id, -1);
            executor.info.rdd_blocks = 0;
            executor.info.memory_used = 0;
            executor.info.disk_used = 0;
        }
        self.executor(id, -1).block_manager_added(&e);
    }

    fn block_updated(&mut self, info: &BlockInfo) {
        let id = &info.manager.executor;
        let rdd = info.block.strip_prefix("rdd_").and_then(|rest| rest.split('_').next());
        let rdd: Option<i32> = rdd.and_then(|id| id.parse().ok());
        if is_stream_block(&info.block) {
            self.stream_block(info);
        }
        if rdd.is_none() && !info.block.starts_with("broadcast_") {
            return;
        }
        let sign = |used: bool| if info.level.is_valid() && used { 1 } else { -1 };
        let memory = info.memory * sign(info.level.memory);
        let disk = info.disk * sign(info.level.disk);
        if let Some(executor) = self.executors.get_mut(id) {
            executor.use_storage(&info.level, memory, disk);
        }
        let Some(rdd_id) = rdd else { return };
        let Some(rdd) = self.rdds.get_mut(&rdd_id) else { return };
        if !info.level.is_valid() && !rdd.has_block(&info.block, id) {
            return;
        }
        let gained = rdd.update_block(info, memory, disk);
        if let Some(executor) = self.executors.get_mut(id) {
            executor.refresh_share();
            if executor.info.rdd_blocks + gained > 0 {
                rdd.update_share(executor, &info.level, memory, disk);
            } else {
                rdd.remove_share(id);
            }
            executor.info.rdd_blocks += gained;
        }
    }

    fn stream_block(&mut self, info: &BlockInfo) {
        let key = (info.block.clone(), info.manager.executor.clone());
        if !info.level.is_valid() {
            self.stream_blocks.remove(&key);
            return;
        }
        let block = StreamBlock {
            name: info.block.clone(),
            executor_id: info.manager.executor.clone(),
            host_port: format!("{}:{}", info.manager.host, info.manager.port),
            storage_level: info.level.description(),
            use_memory: info.level.memory,
            use_disk: info.level.disk,
            deserialized: info.level.deserialized,
            memory_size: info.memory,
            disk_size: info.disk,
        };
        self.stream_blocks.insert(key, block);
    }

    fn executor_metrics(
        &mut self,
        stage: StageKey,
        id: &str,
        reading: &ExecutorMetrics,
        for_stage: bool,
    ) {
        if let Some(executor) = self.executors.get_mut(id) {
            if executor.peaks.raise(reading) {
                self.executor_saved(id, true);
            }
        } else if let Some(executor) = self.dead_executors.get_mut(id).filter(|_| for_stage)
            && executor.peaks.raise(reading)
        {
            self.removed_executors.insert(id.to_owned(), executor.summary().into());
            self.executor_saved(id, false);
        }
        if let Some(state) = self.stages.get_mut(&stage)
            && state.raise_peaks(id, reading)
        {
            self.stage_saved(stage, false);
        }
    }

    // ---- Jobs, stages and tasks ----

    fn job_start(
        &mut self,
        e: &JobStart,
        stages: Vec<StageInfo>,
        writer: &mut Writer,
    ) -> Result<()> {
        self.ended_jobs.remove(&e.id)?;
        self.jobs.insert(e.id, Job::new(e, &stages));
        self.running_jobs.insert(e.id);
        for info in stages {
            self.graphs.add(&info, self.limits.root_rdds, writer)?;
            self.stage(info).add_job(e.id);
        }
        Ok(())
    }

    /// Finds or starts the stage, and gives it the newer description.
    fn stage(&mut self, info: StageInfo) -> &mut Stage {
        let key = (info.id, info.attempt);
        match self.stages.entry(key) {
            std::collections::btree_map::Entry::Occupied(entry) => {
                let stage = entry.into_mut();
                stage.info = info;
                stage
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                self.kept_stages.start_over(&key);
                self.stage_order.insert(key);
                entry.insert(Stage::new(info).into())
            }
        }
    }

    /// Call when Spark saves the job.
    fn job_saved(&mut self, id: i32, ended: bool) {
        let job = self.jobs.get(&id).and_then(|job| job.saved.as_ref());
        let age = job.filter(|job| job.status != RUNNING).and_then(|job| job.completion_time);
        if self.kept_jobs.save(&id, age) || ended {
            let count = number_to_remove(self.kept_jobs.len() as i64, self.limits.jobs);
            self.kept_jobs.drop_oldest(count);
        }
    }

    /// Call when Spark saves the stage. `last` says whether it does so for the last time.
    fn stage_saved(&mut self, key: StageKey, last: bool) {
        let Some(stage) = self.stages.get(&key) else { return };
        // Skipped stages have no completion time, so they go first.
        let age =
            (!matches!(stage.status, ACTIVE | PENDING)).then(|| stage.info.completed.unwrap_or(-1));
        if self.kept_stages.save(&key, age) || last {
            let count = number_to_remove(self.kept_stages.len() as i64, self.limits.stages);
            let dropped = self.kept_stages.drop_oldest(count);
            if !dropped.is_empty() {
                // Spark deletes a graph with the last attempt of its stage, and does not bring it
                // back when a later attempt is saved.
                let left: HashSet<i32> = self.kept_stages.keys().map(|key| key.0).collect();
                let gone = dropped.iter().map(|key| key.0).filter(|id| !left.contains(id));
                self.graphs.dropped.extend(gone);
            }
            for dropped in dropped {
                self.tasks.drop_all(dropped);
                if let Some(stage) = self.stages.get_mut(&dropped) {
                    stage.drop_executors();
                }
                if self.ended_stages.contains(&dropped) {
                    self.dropped_details.insert(dropped);
                }
            }
        }
    }

    fn job_end(&mut self, e: &JobEnd, writer: &mut Writer) -> Result<()> {
        let Some(job) = self.jobs.get_mut(&e.id).filter(|job| job.running) else { return Ok(()) };
        self.running_jobs.remove(&e.id);
        let mut skipped = Vec::new();
        for (key, stage) in &mut self.stages {
            if stage.status == PENDING && job.has_stage(key.0) {
                stage.status = SKIPPED;
                job.stage_skipped(&stage.info);
                if let Some(pool) = self.pools.get_mut(&stage.pool) {
                    pool.remove(&key.0);
                }
                skipped.push(*key);
            }
        }
        // Each save can drop stages, so the order decides which are left.
        self.stage_order.sort(&mut skipped);
        job.ended(e.result.result == "JobSucceeded", e.time);
        self.job_saved(e.id, true);
        for key in skipped {
            self.stage_saved(key, true);
            self.end_stage(key, writer)?;
        }
        if e.result.result == "JobSucceeded" {
            self.succeeded_jobs += 1;
        }
        self.end_job(e.id)
    }

    /// Moves a job to the ended ones, unless one of its stages can still change it.
    fn end_job(&mut self, id: i32) -> Result<()> {
        let ended = self.jobs.get(&id).is_some_and(|job| !job.running);
        if ended && !self.stages.values().any(|stage| stage.jobs.contains(&id)) {
            let job = self.jobs.remove(&id).and_then(|job| job.saved);
            if let Some(job) = job {
                self.ended_jobs.insert(id, job, |id| self.kept_jobs.contains(id))?;
            }
        }
        Ok(())
    }

    fn stage_submitted(&mut self, e: StageSubmitted) {
        let id = e.info.id;
        for rdd in &e.info.rdds {
            if rdd.level.is_valid() {
                self.rdds.entry(rdd.id).or_insert_with(|| Rdd::new(rdd).into());
            }
        }
        let mut jobs = Vec::new();
        for job_id in &self.running_jobs {
            if let Some(job) = self.jobs.get_mut(job_id).filter(|job| job.has_stage(id)) {
                job.stage_submitted(id);
                jobs.push(*job_id);
            }
        }
        let properties = e.properties.unwrap_or_default();
        let stage = self.stage(e.info);
        stage.submitted(jobs, properties.description, properties.pool);
        let pool = stage.pool.clone();
        self.pools.entry(pool).or_default().insert(id);
    }

    fn stage_completed(&mut self, e: StageCompleted, writer: &mut Writer) -> Result<()> {
        let key = (e.info.id, e.info.attempt);
        if let Some(stage) = self.stages.get_mut(&key) {
            stage.completed(e.info);
            for id in &stage.jobs {
                if let Some(job) = self.jobs.get_mut(id) {
                    job.stage_completed(&stage.info, stage.status);
                }
            }
            for id in &stage.excluded_executors {
                if let Some(executor) = self.executors.get_mut(id) {
                    executor.excluded_in.remove(&key.0);
                }
            }
            if let Some(pool) = self.pools.get_mut(&stage.pool) {
                pool.remove(&key.0);
            }
            if stage.status == COMPLETE {
                self.completed_stages += 1;
            }
            let over = stage.has_no_active_tasks();
            self.stage_saved(key, over);
            if over {
                self.end_stage(key, writer)?;
            }
        }
        if !self.dead_executors.is_empty() {
            let mut dead = std::mem::take(&mut self.dead_executors);
            dead.retain(|_, e| self.has_stage_before(e.info.remove_time.unwrap_or(0)));
            self.dead_executors = dead;
        }
        Ok(())
    }

    fn task_start(&mut self, e: TaskStart) {
        let key = (e.stage, e.attempt);
        if let Some(stage) = self.stages.get_mut(&key) {
            stage.task_started(&e.info);
            for id in &stage.jobs {
                if let Some(job) = self.jobs.get_mut(id) {
                    job.task_started();
                }
            }
        }
        if let Some(executor) = self.executors.get_mut(&e.info.executor) {
            executor.task_started();
        }
        self.tasks.start(e);
        self.limit_tasks(key);
    }

    fn task_end(&mut self, e: TaskEnd, writer: &mut Writer) -> Result<()> {
        let key = (e.stage, e.attempt);
        let counts = e.reason.counts();
        let killed_as = e.reason.killed_as();
        let started_in = self.tasks.stage_of(e.info.id, key);
        let had_start = started_in.is_some();
        let mut over = false;
        let mut saved_jobs = Vec::new();
        if let Some(stage) = self.stages.get_mut(&key) {
            stage.task_ended(&e, had_start, counts, killed_as.as_deref());
            over = stage.is_over();
            for id in &stage.jobs {
                if let Some(job) = self.jobs.get_mut(id) {
                    job.task_ended(&e, counts, killed_as.as_deref());
                    if over {
                        job.save();
                        saved_jobs.push(*id);
                    }
                }
            }
        }
        let mut idle = None;
        if let Some(executor) = self.executors.get_mut(&e.info.executor) {
            executor.task_ended(&e);
            idle = (executor.info.active_tasks == 0).then(|| e.info.executor.clone());
        }
        let last_executor = over.then(|| e.info.executor.clone());
        if let Some(stage) = started_in {
            self.tasks.end(stage, e, writer)?;
        }
        if let Some(id) = last_executor {
            self.stage_saved(key, true);
            // Spark saves the executor's part after the stage, so it is there even if the stage was
            // just dropped.
            if let Some(stage) = self.stages.get_mut(&key) {
                stage.save_idle_executor(&id);
            }
            saved_jobs.into_iter().for_each(|id| self.job_saved(id, false));
        }
        self.limit_tasks(key);
        if let Some(id) = idle {
            self.executor_saved(&id, true);
        }
        match over {
            true => self.end_stage(key, writer),
            false => Ok(()),
        }
    }

    fn limit_tasks(&mut self, key: StageKey) {
        let Some(stage) = self.stages.get_mut(&key) else { return };
        let count = number_to_remove(stage.saved_tasks, self.limits.tasks_per_stage);
        if count > 0 {
            stage.saved_tasks -= count as i64;
            self.tasks.drop_oldest(key, count);
        }
    }

    /// Moves a stage to the ended ones and writes the parts that only its own page needs.
    fn end_stage(&mut self, key: StageKey, writer: &mut Writer) -> Result<()> {
        self.write_stage(key, false, writer)
    }

    /// See `Stage::finish` for `open`.
    fn write_stage(&mut self, key: StageKey, open: bool, writer: &mut Writer) -> Result<()> {
        let Some(stage) = self.stages.remove(&key) else { return Ok(()) };
        self.stage_order.remove(key);
        for job in &stage.jobs {
            self.end_job(*job)?;
        }
        let (data, mut detail) = stage.take().finish(open);
        self.ended_stages.insert(key, data, |key| self.kept_stages.contains(key))?;
        let (a, b) = block_key(key);
        // When two jobs share a stage, Spark can start the stage over after it ended. It then
        // shows the new stage, with the executors of both. Dropping a stage removes its executors,
        // but not its speculation summary.
        let dropped = self.dropped_details.remove(&key);
        if let Some(old) = writer.read(BlockKind::StageDetail, a, b)? {
            let mut old: StageDetail = unpack(&old)?;
            if dropped {
                old.executors.clear();
            }
            old.executors.append(&mut detail.executors);
            old.speculation = detail.speculation.or(old.speculation);
            detail = old;
        }
        writer.replace(BlockKind::StageDetail, a, b, &pack(&detail)?)?;
        self.tasks.write(key, writer)
    }

    /// A copy, and a writer for it, that save what the application has now. See `Writer::save`.
    pub fn save(&mut self, writer: &mut Writer) -> Result<(Self, Writer)> {
        self.streaming.write_reports(writer)?;
        let stages = self.stages.keys().copied().chain(self.tasks.stages());
        let kinds = [BlockKind::StageDetail, BlockKind::Tasks];
        let blocks = stages.flat_map(|key| {
            let (a, b) = block_key(key);
            kinds.map(|kind| (kind, a, b))
        });
        let writer = writer.save(blocks)?;
        Ok((self.clone(), writer))
    }

    /// Forgets the oldest of what Spark would have dropped, with all that belongs to it, until there
    /// is `enough` memory. The pages don't show any of it. Returns whether there was something.
    pub fn forget_dropped(
        &mut self,
        writer: &mut Writer,
        enough: impl Fn() -> bool,
    ) -> Result<bool> {
        let mut found = false;
        while !enough() {
            let jobs = self.ended_jobs.drop_oldest(|id| self.jobs.contains_key(id));
            jobs.iter().flatten().for_each(|id| self.kept_jobs.forget(id));
            let with_tasks: HashSet<StageKey> = self.tasks.stages().collect();
            let is_live =
                |key: &StageKey| self.stages.contains_key(key) || with_tasks.contains(key);
            let stages = self.ended_stages.drop_oldest(is_live);
            for &key in stages.iter().flatten() {
                let (a, b) = block_key(key);
                writer.forget(BlockKind::StageDetail, a, b..=b);
                self.tasks.forget(key, writer);
                self.graphs.forget(key.0, writer);
                self.dropped_details.remove(&key);
                self.kept_stages.forget(&key);
            }
            let queries = self.sql.forget_dropped(writer);
            if jobs.is_none() && stages.is_none() && !queries {
                let before = self.removed_executors.len();
                self.removed_executors.retain(|id, _| {
                    let keep =
                        self.kept_executors.contains(id) || self.dead_executors.contains_key(id);
                    if !keep && !self.executors.contains_key(id) {
                        self.kept_executors.forget(id);
                    }
                    keep
                });
                found |= self.removed_executors.len() < before;
                found |= self.connect.forget_dropped(writer);
                found |= self.thrift.forget_dropped(writer);
                return Ok(self.streaming.forget_dropped(writer)? || found);
            }
            found = true;
        }
        Ok(found)
    }

    /// What the events so far say about the application.
    pub fn app(&self) -> Option<&App> {
        self.app.as_ref()
    }

    /// Writes what is left. Returns the number of tasks.
    pub fn finish(self, writer: Writer) -> Result<u64> {
        let (tasks, writer) = self.write(writer)?;
        writer.finish()?;
        Ok(tasks)
    }

    /// `finish` without its last step, which is the only one that waits for the disk.
    pub fn write(mut self, mut writer: Writer) -> Result<(u64, Writer)> {
        for key in self.stages.keys().copied().collect::<Vec<_>>() {
            self.kept_stages.save(&key, None);
            self.write_stage(key, true, &mut writer)?;
        }
        let tasks = self.tasks.finish(&mut writer)?;

        let mut app = self.app.context("the log has no application start")?;
        ensure!(!app.id.is_empty(), "the application has no ID");
        app.app_spark_version = self.spark_version;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
        app.log_modified = self.log_modified.unwrap_or(now);
        app.dropped_events = self.dropped_events;
        (app.stopped, app.stopped_known) = (self.stopped, true);
        app.log_completed = self.log_completed;
        app.log_size = self.log_size as i64;
        app.limits = self.limits.by_name();
        app.succeeded_jobs = self.succeeded_jobs;
        app.completed_stages = self.completed_stages;
        app.last_updated = match app.completed {
            true => app.log_modified,
            false => now,
        };

        for mut job in self.jobs.into_values() {
            if job.running {
                job.save();
                self.kept_jobs.save(&job.id(), None);
            }
            if let Some(saved) = job.saved {
                self.ended_jobs.insert(saved.job_id, saved, |id| self.kept_jobs.contains(id))?;
            }
        }
        let mut rdds =
            Rdds { rdds: Vec::new(), stream_blocks: self.stream_blocks.into_values().collect() };
        let mut whole_rdds = Shared::new(BlockKind::Rdd);
        for (id, rdd) in self.rdds {
            let info = rdd.info(id, &self.executors);
            let mut whole = info.encode_to_vec();
            rdd.encode_partitions(&mut whole);
            rdds.rdds.push(RddStorageInfo { data_distribution: Vec::new(), ..info });
            whole_rdds.add(id.into(), whole, &mut writer)?;
        }
        whole_rdds.write(&mut writer)?;
        let mut executors = self.removed_executors;
        for (id, executor) in &mut executors {
            executor.dropped = !self.kept_executors.contains(id);
        }
        executors.extend(self.executors.into_iter().map(|(id, e)| (id, e.summary().into())));
        let executors = Executors {
            executors: executors.into_values().map(Lazy::take).collect(),
            processes: self.processes.into_values().collect(),
        };
        let mut stages = Stages {
            stages: Vec::new(),
            dropped_tasks: (self.tasks.dropped_stages().iter())
                .map(|&(stage_id, attempt_id)| StageId { stage_id, attempt_id })
                .collect(),
            pools: (self.pools.into_iter())
                .map(|(name, stages)| Pool { name, stage_ids: stages.into_iter().collect() })
                .collect(),
            dropped_graphs: self.graphs.dropped.iter().copied().collect(),
        };
        let profiles = ResourceProfiles { profiles: self.profiles.into_values().collect() };

        self.sql.finish(&mut writer)?;
        self.streaming.finish(&mut writer)?;
        self.connect.finish(&mut writer)?;
        self.thrift.finish(&mut writer)?;
        self.graphs.write(&mut writer)?;
        writer.add(BlockKind::App, 0, 0, &pack(&app)?)?;
        let is_kept = |id: &i32| self.kept_jobs.contains(id);
        self.ended_jobs.write(BlockKind::Jobs, is_kept, |jobs| Jobs { jobs }, &mut writer)?;
        let is_kept = |key: &StageKey| self.kept_stages.contains(key);
        let all = |rows| {
            stages.stages = rows;
            stages
        };
        self.ended_stages.write(BlockKind::Stages, is_kept, all, &mut writer)?;
        writer.add(BlockKind::Executors, 0, 0, &pack(&executors)?)?;
        writer.add(BlockKind::Rdds, 0, 0, &pack(&rdds)?)?;
        writer.add(BlockKind::ResourceProfiles, 0, 0, &pack(&profiles)?)?;
        if let Some(environment) = self.environment {
            writer.add(BlockKind::Environment, 0, 0, &pack(&environment)?)?;
        }
        Ok((tasks, writer))
    }
}

/// A block that a DStreams receiver stored, such as `input-0-1430917381535`.
fn is_stream_block(name: &str) -> bool {
    let is_number = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    let ids = name.strip_prefix("input-").and_then(|ids| ids.split_once('-'));
    ids.is_some_and(|(stream, id)| is_number(stream) && is_number(id))
}

fn block_key(stage: StageKey) -> (u64, u64) {
    (stage.0 as u64, stage.1 as u64)
}
