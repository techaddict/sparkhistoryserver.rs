//! Jobs and stages, after `LiveJob` and `LiveStage` in Spark.
use super::lazy::Lazy;
use crate::events::{JobStart, StageInfo, TaskEnd, TaskInfo};
use crate::metrics::{Metrics, Peaks};
use crate::reason::Counts;
use crate::scala_order::{Table, hash_long};
use shs_format::columns::metric as m;
use shs_format::proto::{
    ExecutorStageSummary, JobData, SpeculationStageSummary, StageData, StageDetail,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};

pub const RUNNING: &str = "RUNNING";
pub const PENDING: &str = "PENDING";
pub const ACTIVE: &str = "ACTIVE";
pub const COMPLETE: &str = "COMPLETE";
pub const FAILED: &str = "FAILED";
pub const SKIPPED: &str = "SKIPPED";

/// Counts distinct task indexes with one bit each.
#[derive(Default, Clone)]
pub struct IndexSet {
    /// By a 64th of the index. Not a list, as a log can have any index.
    bits: BTreeMap<u32, u64>,
    len: i32,
}

impl IndexSet {
    pub fn contains(&self, index: u32) -> bool {
        self.bits.get(&(index / 64)).is_some_and(|bits| bits & (1 << (index % 64)) != 0)
    }

    pub fn insert(&mut self, index: u32) {
        let (bits, bit) = (self.bits.entry(index / 64).or_default(), 1 << (index % 64));
        if *bits & bit == 0 {
            *bits |= bit;
            self.len += 1;
        }
    }
}

/// Spark keeps two views of a job: the one it updates with each event, and the one it last saved.
/// The history server shows the saved one, so a job can miss changes from after its last save.
#[derive(Clone)]
pub struct Job {
    data: JobData,
    completed_stages: BTreeSet<i32>,
    skipped_stages: BTreeSet<i32>,
    /// By stage ID.
    completed_indexes: BTreeMap<i32, IndexSet>,
    pub running: bool,
    pub saved: Option<JobData>,
}

impl Job {
    pub fn new(event: &JobStart, stages: &[StageInfo]) -> Self {
        // As in Spark, the job is named after its last stage.
        let last = stages.iter().max_by_key(|stage| stage.id);
        let properties = event.properties.as_ref();
        let tags = properties.and_then(|p| p.tags.as_deref()).unwrap_or_default();
        let tags: BTreeSet<_> = tags.split(',').filter(|tag| !tag.is_empty()).collect();
        let sql = properties.and_then(|p| p.sql_execution.as_deref());
        let data = JobData {
            job_id: event.id,
            name: last.map(|stage| stage.name.clone()).unwrap_or_default(),
            description: properties.and_then(|p| p.description.clone()),
            submission_time: event.time.filter(|time| *time > 0),
            stage_ids: stages.iter().map(|stage| stage.id).collect(),
            job_group: properties.and_then(|p| p.group.clone()),
            job_tags: tags.into_iter().map(str::to_owned).collect(),
            status: RUNNING.into(),
            num_tasks: stages.iter().filter(|s| s.completed.is_none()).map(|s| s.tasks).sum(),
            sql_execution_id: sql.and_then(|id| id.parse().ok()),
            ..Default::default()
        };
        Self {
            data,
            completed_stages: BTreeSet::new(),
            skipped_stages: BTreeSet::new(),
            completed_indexes: BTreeMap::new(),
            running: true,
            saved: None,
        }
    }

    pub fn id(&self) -> i32 {
        self.data.job_id
    }

    pub fn has_stage(&self, stage: i32) -> bool {
        self.data.stage_ids.contains(&stage)
    }

    pub fn save(&mut self) {
        let indices = self.completed_indexes.values().map(|set| set.len).sum();
        self.saved = Some(JobData {
            num_completed_indices: indices,
            num_completed_stages: self.completed_stages.len() as i32,
            num_skipped_stages: self.skipped_stages.len() as i32,
            skipped_stages: self.skipped_stages.iter().copied().collect(),
            ..self.data.clone()
        });
    }

    pub fn ended(&mut self, succeeded: bool, time: Option<i64>) {
        self.data.status = if succeeded { "SUCCEEDED" } else { "FAILED" }.into();
        self.data.completion_time = time.filter(|time| *time > 0);
        self.running = false;
        self.save();
    }

    pub fn stage_submitted(&mut self, stage: i32) {
        self.completed_stages.remove(&stage);
        self.data.num_active_stages += 1;
    }

    pub fn stage_completed(&mut self, info: &StageInfo, status: &str) {
        match status {
            COMPLETE => drop(self.completed_stages.insert(info.id)),
            SKIPPED => self.stage_skipped(info),
            _ => self.data.num_failed_stages += 1,
        }
        self.data.num_active_stages -= 1;
    }

    pub fn stage_skipped(&mut self, info: &StageInfo) {
        self.skipped_stages.insert(info.id);
        self.data.num_skipped_tasks += info.tasks;
    }

    pub fn task_started(&mut self) {
        self.data.num_active_tasks += 1;
    }

    pub fn task_ended(&mut self, event: &TaskEnd, counts: Counts, killed_as: Option<&str>) {
        self.data.num_active_tasks -= counts.active;
        self.data.num_completed_tasks += counts.completed;
        self.data.num_failed_tasks += counts.failed;
        self.data.num_killed_tasks += counts.killed;
        if counts.completed > 0 {
            self.completed_indexes.entry(event.stage).or_default().insert(event.info.index);
        }
        count_killed(&mut self.data.killed_tasks_summary, killed_as);
    }
}

fn count_killed(summary: &mut BTreeMap<String, i32>, reason: Option<&str>) {
    if let Some(reason) = reason {
        *summary.entry(reason.to_owned()).or_default() += 1;
    }
}

/// One executor's part of a stage, after `LiveExecutorStageSummary`.
#[derive(Default, Clone)]
struct StageExecutor {
    info: ExecutorStageSummary,
    metrics: Metrics,
    peaks: Peaks,
    saved: Option<ExecutorStageSummary>,
}

impl StageExecutor {
    fn save(&mut self) {
        self.saved = Some(self.summary());
    }

    fn summary(&self) -> ExecutorStageSummary {
        let metrics = &self.metrics.0;
        ExecutorStageSummary {
            input_bytes: metrics[m::INPUT_BYTES],
            input_records: metrics[m::INPUT_RECORDS],
            output_bytes: metrics[m::OUTPUT_BYTES],
            output_records: metrics[m::OUTPUT_RECORDS],
            shuffle_read: metrics[m::REMOTE_BYTES] + metrics[m::LOCAL_BYTES],
            shuffle_read_records: metrics[m::READ_RECORDS],
            shuffle_write: metrics[m::WRITE_BYTES],
            shuffle_write_records: metrics[m::WRITE_RECORDS],
            memory_bytes_spilled: metrics[m::MEMORY_SPILLED],
            disk_bytes_spilled: metrics[m::DISK_SPILLED],
            peak_memory_metrics: self.peaks.message(),
            ..self.info.clone()
        }
    }
}

#[derive(Clone)]
pub struct Stage {
    pub info: StageInfo,
    /// Jobs that count this stage's tasks.
    pub jobs: Vec<i32>,
    pub status: &'static str,
    pub excluded_executors: BTreeSet<String>,
    /// How many tasks Spark thinks it has saved.
    pub saved_tasks: i64,
    job_ids: BTreeSet<i32>,
    description: Option<String>,
    pub pool: String,
    active: i32,
    completed: i32,
    failed: i32,
    killed: i32,
    completed_indexes: IndexSet,
    killed_summary: BTreeMap<String, i32>,
    first_launch: Option<i64>,
    locality: BTreeMap<String, i64>,
    metrics: Metrics,
    peaks: Peaks,
    executors: BTreeMap<String, Lazy<StageExecutor>>,
    active_by_executor: HashMap<String, i32>,
    speculation: Option<SpeculationStageSummary>,
}

impl Stage {
    pub fn new(info: StageInfo) -> Self {
        Self {
            info,
            jobs: Vec::new(),
            status: PENDING,
            excluded_executors: BTreeSet::new(),
            saved_tasks: 0,
            job_ids: BTreeSet::new(),
            description: None,
            pool: "default".into(),
            active: 0,
            completed: 0,
            failed: 0,
            killed: 0,
            completed_indexes: IndexSet::default(),
            killed_summary: BTreeMap::new(),
            first_launch: None,
            locality: BTreeMap::new(),
            metrics: Metrics::default(),
            peaks: Peaks::default(),
            executors: BTreeMap::new(),
            active_by_executor: HashMap::new(),
            speculation: None,
        }
    }

    pub fn add_job(&mut self, job: i32) {
        self.jobs.push(job);
        self.job_ids.insert(job);
    }

    pub fn submitted(&mut self, jobs: Vec<i32>, description: Option<String>, pool: Option<String>) {
        self.status = ACTIVE;
        self.job_ids = jobs.iter().copied().collect();
        self.jobs = jobs;
        self.description = description;
        self.pool = pool.unwrap_or_else(|| "default".into());
    }

    pub fn completed(&mut self, info: StageInfo) {
        self.status = match (&info.failure, info.submitted) {
            (Some(_), _) => FAILED,
            (None, Some(_)) => COMPLETE,
            (None, None) => SKIPPED,
        };
        self.info = info;
        self.executors.values_mut().for_each(|executor| executor.save());
    }

    /// Whether the stage ended and so did its tasks, which can happen in either order.
    pub fn is_over(&self) -> bool {
        self.active == 0 && matches!(self.status, COMPLETE | FAILED)
    }

    pub fn has_no_active_tasks(&self) -> bool {
        self.active == 0
    }

    pub fn exclude(&mut self, executor: &str) {
        self.executor(executor).info.is_excluded_for_stage = true;
        self.excluded_executors.insert(executor.to_owned());
    }

    fn executor(&mut self, id: &str) -> &mut StageExecutor {
        if !self.executors.contains_key(id) {
            self.executors.insert(id.to_owned(), Lazy::default());
        }
        self.executors.get_mut(id).expect("just added")
    }

    /// Returns whether the stage itself has a new peak.
    pub fn raise_peaks(
        &mut self,
        executor: &str,
        reading: &crate::metrics::ExecutorMetrics,
    ) -> bool {
        let raised = self.peaks.raise(reading);
        let executor = self.executor(executor);
        if executor.peaks.raise(reading) {
            executor.save();
        }
        raised
    }

    pub fn task_started(&mut self, task: &TaskInfo) {
        if task.speculative {
            let speculation = self.speculation.get_or_insert_default();
            speculation.num_active_tasks += 1;
            speculation.num_tasks += 1;
        }
        self.active += 1;
        self.saved_tasks += 1;
        self.first_launch = Some(self.first_launch.map_or(task.launch, |t| t.min(task.launch)));
        *entry(&mut self.locality, &task.locality) += 1;
        match self.active_by_executor.get_mut(&task.executor) {
            Some(active) => *active += 1,
            None => drop(self.active_by_executor.insert(task.executor.clone(), 1)),
        }
    }

    /// `had_start` is false when the log has no start for this task. Then its metrics don't count.
    pub fn task_ended(
        &mut self,
        event: &TaskEnd,
        had_start: bool,
        counts: Counts,
        killed_as: Option<&str>,
    ) {
        if had_start {
            self.metrics.add(&event.metrics);
        }
        self.active -= counts.active;
        self.completed += counts.completed;
        self.failed += counts.failed;
        self.killed += counts.killed;
        if counts.completed > 0 {
            self.completed_indexes.insert(event.info.index);
        }
        count_killed(&mut self.killed_summary, killed_as);
        self.peaks.raise(&event.peaks);

        let id = &event.info.executor;
        let active = self.active_by_executor.entry(id.clone()).or_default();
        *active -= counts.active;
        let last_task = *active == 0;
        let executor = self.executor(id);
        executor.peaks.raise(&event.peaks);
        if !event.reason.is_resubmitted() {
            executor.info.task_time += event.info.finish - event.info.launch;
        }
        executor.info.succeeded_tasks += counts.completed;
        executor.info.failed_tasks += counts.failed;
        executor.info.killed_tasks += counts.killed;
        if had_start {
            executor.metrics.add(&event.metrics);
        }
        if last_task {
            executor.save();
        }
        if event.info.speculative {
            let speculation = self.speculation.get_or_insert_default();
            speculation.num_active_tasks -= counts.active;
            speculation.num_completed_tasks += counts.completed;
            speculation.num_failed_tasks += counts.failed;
            speculation.num_killed_tasks += counts.killed;
        }
    }

    /// Forgets what was saved for each executor.
    pub fn drop_executors(&mut self) {
        self.executors.values_mut().for_each(|executor| executor.saved = None);
    }

    pub fn save_idle_executor(&mut self, id: &str) {
        if self.active_by_executor.get(id) == Some(&0) {
            self.executor(id).save();
        }
    }

    /// `open` is for stages still open at the end of the log. Their executors are saved now.
    pub fn finish(self, open: bool) -> (StageData, StageDetail) {
        let metrics = &self.metrics.0;
        let info = self.info;
        let mut accumulators = info.accumulables.user;
        let table = Table::with_len(info.accumulables.total);
        accumulators.sort_by_key(|acc| table.key(hash_long(acc.id)));
        let data = StageData {
            status: self.status.into(),
            stage_id: info.id,
            attempt_id: info.attempt,
            num_tasks: info.tasks,
            num_active_tasks: self.active,
            num_complete_tasks: self.completed,
            num_failed_tasks: self.failed,
            num_killed_tasks: self.killed,
            num_completed_indices: self.completed_indexes.len,
            submission_time: info.submitted,
            first_task_launched_time: self.first_launch,
            completion_time: info.completed,
            failure_reason: info.failure,
            executor_deserialize_time: metrics[m::DESERIALIZE_TIME],
            executor_deserialize_cpu_time: metrics[m::DESERIALIZE_CPU_TIME],
            executor_run_time: metrics[m::RUN_TIME],
            executor_cpu_time: metrics[m::CPU_TIME],
            result_size: metrics[m::RESULT_SIZE],
            jvm_gc_time: metrics[m::GC_TIME],
            result_serialization_time: metrics[m::SERIALIZATION_TIME],
            memory_bytes_spilled: metrics[m::MEMORY_SPILLED],
            disk_bytes_spilled: metrics[m::DISK_SPILLED],
            peak_execution_memory: metrics[m::PEAK_MEMORY],
            input_bytes: metrics[m::INPUT_BYTES],
            input_records: metrics[m::INPUT_RECORDS],
            output_bytes: metrics[m::OUTPUT_BYTES],
            output_records: metrics[m::OUTPUT_RECORDS],
            shuffle_remote_blocks_fetched: metrics[m::REMOTE_BLOCKS],
            shuffle_local_blocks_fetched: metrics[m::LOCAL_BLOCKS],
            shuffle_fetch_wait_time: metrics[m::FETCH_WAIT],
            shuffle_remote_bytes_read: metrics[m::REMOTE_BYTES],
            shuffle_remote_bytes_read_to_disk: metrics[m::REMOTE_BYTES_TO_DISK],
            shuffle_local_bytes_read: metrics[m::LOCAL_BYTES],
            shuffle_read_bytes: metrics[m::LOCAL_BYTES] + metrics[m::REMOTE_BYTES],
            shuffle_read_records: metrics[m::READ_RECORDS],
            shuffle_corrupt_merged_block_chunks: metrics[m::CORRUPT_CHUNKS],
            shuffle_merged_fetch_fallback_count: metrics[m::FETCH_FALLBACKS],
            shuffle_merged_remote_blocks_fetched: metrics[m::MERGED_REMOTE_BLOCKS],
            shuffle_merged_local_blocks_fetched: metrics[m::MERGED_LOCAL_BLOCKS],
            shuffle_merged_remote_chunks_fetched: metrics[m::MERGED_REMOTE_CHUNKS],
            shuffle_merged_local_chunks_fetched: metrics[m::MERGED_LOCAL_CHUNKS],
            shuffle_merged_remote_bytes_read: metrics[m::MERGED_REMOTE_BYTES],
            shuffle_merged_local_bytes_read: metrics[m::MERGED_LOCAL_BYTES],
            shuffle_remote_reqs_duration: metrics[m::REMOTE_REQUESTS],
            shuffle_merged_remote_reqs_duration: metrics[m::MERGED_REMOTE_REQUESTS],
            shuffle_write_bytes: metrics[m::WRITE_BYTES],
            shuffle_write_time: metrics[m::WRITE_TIME],
            shuffle_write_records: metrics[m::WRITE_RECORDS],
            name: info.name,
            description: self.description,
            details: info.details.unwrap_or_default(),
            scheduling_pool: self.pool,
            rdd_ids: info.rdds.iter().map(|rdd| rdd.id).collect(),
            accumulator_updates: accumulators,
            killed_tasks_summary: self.killed_summary,
            resource_profile_id: info.profile.unwrap_or(0),
            peak_executor_metrics: self.peaks.message(),
            is_shuffle_push_enabled: info.push_enabled.unwrap_or(false),
            shuffle_mergers_count: info.push_mergers.unwrap_or(0),
            job_ids: self.job_ids.into_iter().collect(),
            locality: self.locality,
            dropped: false,
        };
        let summary =
            |e: Lazy<StageExecutor>| if open { Some(e.summary()) } else { e.take().saved };
        let executors = self.executors.into_iter();
        let executors = executors.filter_map(|(id, e)| Some((id, summary(e)?))).collect();
        (data, StageDetail { executors, speculation: self.speculation })
    }
}

/// The entry for `key`, without copying the key when it is already there.
fn entry<'a>(map: &'a mut BTreeMap<String, i64>, key: &str) -> &'a mut i64 {
    if !map.contains_key(key) {
        map.insert(key.to_owned(), 0);
    }
    map.get_mut(key).expect("just added")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_high_index_takes_no_more_memory_than_a_low_one() {
        let mut set = IndexSet::default();
        for index in [0, 1, 63, 64, 1, u32::MAX, u32::MAX] {
            set.insert(index);
        }
        assert_eq!((set.len, set.bits.len()), (5, 3));
    }
}
