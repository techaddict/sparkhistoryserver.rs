//! SQL queries, after `SQLAppStatusListener` in Spark. A query's metrics come from accumulators,
//! which are matched with the query's plan by their ID.
use super::kept::Kept;
use super::plan::Graph;
use crate::events::*;
use crate::scala_order::small_set_order;
use anyhow::Result;
use shs_format::container::{BlockKind, Writer, pack, unpack};
use shs_format::proto::{SqlDetail, SqlExecution, SqlExecutions, SqlJob};
use shs_format::text;
use std::collections::{BTreeMap, HashMap, HashSet};

const RUNNING: &str = "RUNNING";
const SUCCEEDED: &str = "SUCCEEDED";
const FAILED: &str = "FAILED";

#[derive(Default)]
pub struct Sql {
    /// Queries that have not ended, or still have jobs running.
    live: BTreeMap<i64, Execution>,
    /// By stage ID, for stages of live queries whose plan has metrics.
    stages: HashMap<i32, StageMetrics>,
    ended: BTreeMap<i64, SqlExecution>,
    kept: Kept<i64>,
    limit: usize,
}

#[derive(Default)]
struct Execution {
    data: SqlExecution,
    detail: SqlDetail,
    /// The plan as it is now. Before the query's first event, there is none.
    graph: Option<Graph>,
    /// The type of each metric in the plan, by accumulator ID.
    types: BTreeMap<i64, String>,
    driver_updates: Vec<(i64, i64)>,
    has_metrics: bool,
    saved: bool,
    /// Ended jobs, plus one when the query itself ended.
    ends: usize,
}

impl Execution {
    fn new(id: i64) -> Self {
        // Spark's values for a query whose start it did not see.
        let data = SqlExecution { id, submission_time: -1, ..Default::default() };
        Self { data, ..Default::default() }
    }

    fn set_plan(&mut self, plan: &PlanInfo) -> bool {
        let Some(graph) = Graph::new(plan) else { return false };
        for metric in graph.all_nodes().flat_map(|node| &node.metrics) {
            self.types.insert(metric.accumulator_id, metric.metric_type.clone());
        }
        self.graph = Some(graph);
        true
    }

    fn is_over(&self) -> bool {
        self.ends > self.data.jobs.len()
    }
}

/// What the tasks of one stage attempt reported.
struct StageMetrics {
    attempt: i32,
    tasks: usize,
    execution: i64,
    /// Task index by task ID.
    indexes: HashMap<i64, usize>,
    done: HashSet<usize>,
    /// One value per task for each accumulator. Tasks without a value count as 0.
    values: HashMap<i64, Vec<i64>>,
    /// The highest value of each accumulator, and the task that had it.
    highest: HashMap<i64, (i64, i64)>,
}

impl StageMetrics {
    fn new(attempt: i32, tasks: usize, execution: i64) -> Self {
        Self {
            attempt,
            tasks,
            execution,
            indexes: HashMap::new(),
            done: HashSet::new(),
            values: HashMap::new(),
            highest: HashMap::new(),
        }
    }

    /// Stops at the first value that is not a number, as Spark does.
    fn update(
        &mut self,
        task: i64,
        index: usize,
        ended_well: bool,
        updates: &[(i64, Option<i64>)],
        types: &BTreeMap<i64, String>,
    ) -> Option<()> {
        if self.done.contains(&index) {
            return Some(());
        }
        for (id, value) in updates {
            let Some(kind) = types.get(id) else { continue };
            let value = (*value)?;
            let values = self.values.entry(*id).or_insert_with(|| vec![0; self.tasks]);
            *values.get_mut(index)? = value;
            if kind != "sum" {
                let highest = self.highest.entry(*id).or_insert((value, task));
                if value > highest.0 {
                    *highest = (value, task);
                }
            }
        }
        if ended_well {
            self.done.insert(index);
        }
        Some(())
    }
}

impl Sql {
    pub fn new(limit: usize) -> Self {
        Self { limit, ..Default::default() }
    }

    /// Finds or starts a query. An event that comes after the query ended starts it over, and then
    /// only its plan is still there.
    fn execution(&mut self, id: i64, writer: &mut Writer) -> Result<&mut Execution> {
        if !self.live.contains_key(&id) {
            let mut execution = Execution::new(id);
            if self.kept.contains(&id) {
                execution.graph = Graph::of(&read_detail(id, writer)?);
            }
            self.live.insert(id, execution);
        }
        Ok(self.live.entry(id).or_default())
    }

    pub fn started(&mut self, e: SqlStart, writer: &mut Writer) -> Result<()> {
        let mut plan = Execution::new(e.id);
        if !plan.set_plan(&e.plan) {
            return Ok(()); // Spark's listener fails here, before it notes anything
        }
        let execution = self.execution(e.id, writer)?;
        execution.graph = plan.graph;
        execution.types.append(&mut plan.types);
        execution.data.root_execution_id = e.root.unwrap_or(e.id);
        execution.data.query_id = e.query;
        execution.data.description = e.description;
        execution.data.submission_time = e.time;
        execution.detail.details = e.details;
        execution.detail.physical_plan_description = e.plan_description;
        execution.detail.modified_configs = e.configs;
        Ok(())
    }

    pub fn plan_changed(&mut self, e: SqlPlanUpdate, writer: &mut Writer) -> Result<()> {
        let mut plan = Execution::new(e.id);
        if plan.set_plan(&e.plan) {
            let execution = self.execution(e.id, writer)?;
            execution.graph = plan.graph;
            execution.types.append(&mut plan.types);
            execution.detail.physical_plan_description = e.plan_description;
        }
        Ok(())
    }

    pub fn metrics_added(&mut self, e: SqlMetrics, writer: &mut Writer) -> Result<()> {
        let execution = self.execution(e.id, writer)?;
        execution.types.extend(e.metrics.into_iter().map(|metric| (metric.id, metric.kind)));
        Ok(())
    }

    pub fn driver_updates(&mut self, e: DriverUpdates) {
        if let Some(execution) = self.live.get_mut(&e.id) {
            execution.driver_updates.extend(e.updates);
        }
    }

    pub fn ended(&mut self, e: SqlEnd, writer: &mut Writer) -> Result<()> {
        let Some(execution) = self.live.get_mut(&e.id) else { return Ok(()) };
        execution.data.completion_time = Some(e.time);
        execution.data.error_message = e.error;
        self.remove_if_over(e.id, writer)?;
        self.set_metrics(e.id);
        self.forget_stages(Some(e.id));
        if let Some(execution) = self.live.get_mut(&e.id) {
            execution.ends += 1;
        }
        self.save(e.id);
        self.remove_if_over(e.id, writer)
    }

    pub fn job_started(&mut self, e: &JobStart, writer: &mut Writer) -> Result<()> {
        let id = e.properties.as_ref().and_then(|properties| properties.sql_execution.as_ref());
        let Some(id) = id.and_then(|id| id.parse().ok()) else { return Ok(()) };
        if !self.live.contains_key(&id) && self.kept.contains(&id) {
            self.reopen(id, writer)?;
        }
        let execution = self.execution(id, writer)?;
        if !execution.types.is_empty() {
            for stage in e.stages.iter().flatten() {
                let metrics = StageMetrics::new(0, stage.tasks.max(0) as usize, id);
                self.stages.insert(stage.id, metrics);
            }
        }
        let execution = self.execution(id, writer)?;
        set_job(&mut execution.data.jobs, e.id, RUNNING);
        let mut new = small_set_order(&e.stage_ids);
        new.retain(|stage| !execution.data.stages.contains(stage));
        execution.data.stages.append(&mut new);
        execution.data.stages = small_set_order(&execution.data.stages);
        self.save(id);
        self.remove_if_over(id, writer)
    }

    /// A job can start after its query ended. Spark then reads back what it saved, but not all.
    fn reopen(&mut self, id: i64, writer: &mut Writer) -> Result<()> {
        let Some(data) = self.ended.get(&id).cloned() else { return Ok(()) };
        let detail = read_detail(id, writer)?;
        // Its metrics were added up already, so their types are not needed again.
        let execution = Execution {
            graph: Graph::of(&detail),
            has_metrics: detail.has_metrics,
            ends: data.jobs.len() + 1,
            data: SqlExecution { error_message: None, ..data },
            detail,
            ..Default::default()
        };
        self.live.insert(id, execution);
        Ok(())
    }

    pub fn job_ended(&mut self, e: &JobEnd, writer: &mut Writer) -> Result<()> {
        let status = if e.result.result == "JobSucceeded" { SUCCEEDED } else { FAILED };
        let mut changed = Vec::new();
        for (id, execution) in &mut self.live {
            if execution.data.jobs.iter().any(|job| job.id == e.id) {
                set_job(&mut execution.data.jobs, e.id, status);
                execution.ends += 1;
                changed.push(*id);
            }
        }
        changed.into_iter().try_for_each(|id| self.remove_if_over(id, writer))
    }

    pub fn stage_submitted(&mut self, stage: &StageInfo) {
        if let Some(metrics) = self.stages.get_mut(&stage.id)
            && metrics.attempt != stage.attempt
        {
            *metrics = StageMetrics::new(stage.attempt, metrics.tasks, metrics.execution);
        }
    }

    pub fn task_started(&mut self, e: &TaskStart) {
        if let Some(stage) = self.stages.get_mut(&e.stage).filter(|s| s.attempt == e.attempt) {
            stage.indexes.insert(e.info.id, e.info.index as usize);
        }
    }

    pub fn task_ended(&mut self, e: &TaskEnd) {
        let (info, updates) = (&e.info, &e.info.accumulables.updates);
        let ended_well = info.status() == "SUCCESS";
        self.update(e.stage, e.attempt, info.id, Some(info.index as usize), ended_well, updates);
    }

    /// Values of a task that is still running. Only a driver that runs tasks itself logs them.
    pub fn task_updated(&mut self, e: &TaskUpdate) {
        self.update(e.stage, e.attempt, e.task, None, false, &e.accumulables.updates);
    }

    fn update(
        &mut self,
        stage: i32,
        attempt: i32,
        task: i64,
        index: Option<usize>,
        ended_well: bool,
        updates: &[(i64, Option<i64>)],
    ) {
        let Some(stage) = self.stages.get_mut(&stage).filter(|s| s.attempt == attempt) else {
            return;
        };
        if let Some(index) = index {
            stage.indexes.insert(task, index);
        }
        if let (Some(index), Some(execution)) =
            (stage.indexes.get(&task).copied(), self.live.get(&stage.execution))
        {
            stage.update(task, index, ended_well, updates, &execution.types);
        }
    }

    /// Adds up the metrics of a query, unless that was done before.
    fn set_metrics(&mut self, id: i64) {
        let Some(execution) = self.live.get_mut(&id).filter(|e| !e.has_metrics) else { return };
        let mut values: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
        // The highest value of each metric, then its stage, attempt and task.
        let mut highest: HashMap<i64, [i64; 4]> = HashMap::new();
        for stage_id in &execution.data.stages {
            let Some(stage) = self.stages.get(stage_id) else { continue };
            for (metric, tasks) in &stage.values {
                values.entry(*metric).or_default().extend(tasks);
            }
            for (metric, (value, task)) in &stage.highest {
                let new = [*value, i64::from(*stage_id), i64::from(stage.attempt), *task];
                let old = highest.entry(*metric).or_insert(new);
                if *value > old[0] {
                    *old = new;
                }
            }
        }
        for (metric, value) in &execution.driver_updates {
            if !execution.types.contains_key(metric) {
                continue;
            }
            if let Some(values) = values.get_mut(metric) {
                // The text then names the driver, not a task.
                if highest.get(metric).is_some_and(|highest| *value > highest[0]) {
                    highest.remove(metric);
                }
                values.push(*value);
            } else {
                values.insert(*metric, vec![*value]);
            }
        }
        let values = values.into_iter().filter_map(|(metric, values)| {
            let kind = execution.types.get(&metric)?;
            Some((metric, metric_text(kind, values, highest.get(&metric))))
        });
        execution.detail.metric_values = values.collect();
        execution.has_metrics = true;
    }

    /// Spark saves the query with its current state.
    fn save(&mut self, id: i64) {
        let Some(execution) = self.live.get_mut(&id) else { return };
        let first = !std::mem::replace(&mut execution.saved, true);
        self.kept.save(&id, execution.data.completion_time.filter(|time| *time >= 0));
        if first {
            let count = self.kept.len().saturating_sub(self.limit);
            for dropped in self.kept.drop_oldest(count) {
                // Spark drops the plan too, and only a new event brings it back.
                if let Some(execution) = self.live.get_mut(&dropped) {
                    execution.graph = None;
                }
            }
        }
    }

    fn remove_if_over(&mut self, id: i64, writer: &mut Writer) -> Result<()> {
        if self.live.get(&id).is_none_or(|execution| !execution.is_over()) {
            return Ok(());
        }
        self.save(id);
        self.forget_stages(Some(id));
        self.write(id, writer)
    }

    /// Drops the metrics of stages that no live query has, apart from the query `except`.
    fn forget_stages(&mut self, except: Option<i64>) {
        if self.stages.is_empty() {
            return;
        }
        let live = self.live.iter().filter(|(id, _)| Some(**id) != except);
        let active: HashSet<_> = live.flat_map(|(_, execution)| &execution.data.stages).collect();
        self.stages.retain(|id, _| active.contains(id));
    }

    fn write(&mut self, id: i64, writer: &mut Writer) -> Result<()> {
        let Some(execution) = self.live.remove(&id) else { return Ok(()) };
        let mut detail = SqlDetail {
            has_metrics: execution.has_metrics,
            has_graph: execution.graph.is_some(),
            ..execution.detail
        };
        let Graph { nodes, edges } = execution.graph.unwrap_or_default();
        (detail.nodes, detail.edges) = (nodes, edges);
        writer.replace(BlockKind::SqlDetail, id as u64, 0, &pack(&detail)?)?;
        self.ended.insert(id, execution.data);
        Ok(())
    }

    pub fn finish(mut self, writer: &mut Writer) -> Result<()> {
        for id in self.live.keys().copied().collect::<Vec<_>>() {
            self.set_metrics(id);
            let completed = self.live[&id].data.completion_time;
            self.kept.save(&id, completed);
            self.write(id, writer)?;
        }
        let kept = &self.kept;
        let executions = self.ended.into_values();
        let executions = executions.map(|e| SqlExecution { dropped: !kept.contains(&e.id), ..e });
        let executions = SqlExecutions { executions: executions.collect() };
        writer.add(BlockKind::SqlExecutions, 0, 0, &pack(&executions)?)
    }
}

fn read_detail(id: i64, writer: &mut Writer) -> Result<SqlDetail> {
    let detail = writer.read(BlockKind::SqlDetail, id as u64, 0)?;
    Ok(detail.map(|bytes| unpack(&bytes)).transpose()?.unwrap_or_default())
}

/// Changes a job's status or adds the job, and keeps the jobs in the order of Scala's map.
fn set_job(jobs: &mut Vec<SqlJob>, id: i32, status: &str) {
    if let Some(job) = jobs.iter_mut().find(|job| job.id == id) {
        job.status = status.into();
        return;
    }
    jobs.push(SqlJob { id, status: status.into() });
    let order = small_set_order(&jobs.iter().map(|job| job.id).collect::<Vec<_>>());
    let place: HashMap<i32, usize> = order.into_iter().zip(0..).collect();
    jobs.sort_by_key(|job| place[&job.id]);
}

/// `MetricUtils.stringValue` in Spark. `highest` is a value, its stage, attempt and task.
fn metric_text(kind: &str, mut values: Vec<i64>, highest: Option<&[i64; 4]>) -> String {
    const NAMES: &str = "(min, med, max (stageId: taskId))";
    let task = match highest {
        Some([_, stage, attempt, task]) => format!("(stage {stage}.{attempt}: task {task})"),
        None => "(driver)".into(),
    };
    let sum = |values: &[i64]| values.iter().fold(0_i64, |sum, value| sum.wrapping_add(*value));
    if kind.starts_with("v2Custom_") {
        return match kind {
            // The classes that Spark itself has.
            "v2Custom_org.apache.spark.sql.execution.datasources.v2.python.PythonCustomMetric" => {
                metric_text("size", values, highest)
            }
            _ => "N/A".into(),
        };
    }
    let average = kind == "average";
    let show: fn(i64) -> String = match kind {
        "sum" => return text::grouped(sum(&values)),
        "average" => tenths,
        "size" => text::bytes,
        "timing" => text::duration,
        "nsTiming" => |ns| text::duration(ns / 1_000_000),
        _ => |value| format!("[unknown] {}", text::grouped(value)),
    };
    values.retain(|value| *value > 0 || (*value == 0 && !average));
    if values.len() <= 1 {
        return show(values.first().copied().unwrap_or(0));
    }
    values.sort_unstable();
    let [min, med, max] = [0, values.len() / 2, values.len() - 1].map(|at| show(values[at]));
    match average {
        true => format!("{NAMES}:\n({min}, {med}, {max} {task})"),
        false => format!("total {NAMES}\n{} ({min}, {med}, {max} {task})", show(sum(&values))),
    }
}

/// A tenth of the value, without a `.0`. Spark keeps averages as ten times their value.
fn tenths(value: i64) -> String {
    let whole = text::grouped(value / 10);
    if value % 10 == 0 { whole } else { format!("{whole}.{}", value % 10) }
}
