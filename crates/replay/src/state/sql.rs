//! SQL queries, after `SQLAppStatusListener` in Spark. A query's metrics come from accumulators,
//! which are matched with the query's plan by their ID.
use super::kept::Kept;
use super::plan::Graph;
use super::shared::Shared;
use crate::events::*;
use crate::scala_order::small_set_order;
use anyhow::Result;
use prost::Message;
use shs_format::container::{BlockKind, Writer, pack};
use shs_format::proto::{MetricIds, SqlDetail, SqlExecution, SqlExecutions, SqlJob};
use shs_format::text;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::rc::Rc;

const RUNNING: &str = "RUNNING";
const SUCCEEDED: &str = "SUCCEEDED";
const FAILED: &str = "FAILED";

#[derive(Clone)]
pub struct Sql {
    /// Queries that have not ended, or still have jobs running.
    live: BTreeMap<i64, Execution>,
    /// The live queries that have each job. There is more than one only in odd logs.
    jobs: HashMap<i32, Vec<i64>>,
    /// The stages of live queries.
    stages: HashMap<i32, Stage>,
    ended: BTreeMap<i64, SqlExecution>,
    details: Shared,
    kept: Kept<i64>,
    limit: i32,
}

/// The type of each metric, by accumulator ID.
type Types = BTreeMap<i64, String>;

/// A Scala map with number keys, or a set if the values are `()`.
#[derive(Default, Clone)]
struct Numbered<V> {
    /// In the order in which they were added.
    entries: Vec<(i32, V)>,
    places: HashMap<i32, usize>,
}

impl<V: Copy> Numbered<V> {
    /// Returns whether the key is new.
    fn insert(&mut self, key: i32, value: V) -> bool {
        let place = *self.places.entry(key).or_insert(self.entries.len());
        let new = place == self.entries.len();
        match new {
            true => self.entries.push((key, value)),
            false => self.entries[place].1 = value,
        }
        new
    }

    fn keys(&self) -> impl Iterator<Item = i32> {
        self.entries.iter().map(|(key, _)| *key)
    }

    /// The entries in Scala's order. This looks at all of them, so call it once.
    fn in_order(&self) -> impl Iterator<Item = (i32, V)> {
        let keys = small_set_order(&self.keys().collect::<Vec<_>>());
        keys.into_iter().map(|key| self.entries[self.places[&key]])
    }
}

#[derive(Default, Clone)]
struct Execution {
    /// Its jobs and stages are only set when it is written.
    data: SqlExecution,
    /// The status of each job.
    jobs: Numbered<&'static str>,
    stages: Numbered<()>,
    detail: SqlDetail,
    /// The plan as it is now. Before the query's first event, there is none.
    graph: Option<Graph>,
    /// Of all metrics that the query ever had. Its stages use them even after it ended.
    types: Rc<RefCell<Types>>,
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

    fn set_plan(&mut self, graph: Graph) {
        for (id, kind) in graph.types() {
            let mut types = self.types.borrow_mut();
            if types.get(&id).is_none_or(|known| known != kind) {
                types.insert(id, kind.to_owned());
            }
        }
        self.graph = Some(graph);
    }

    fn is_over(&self) -> bool {
        self.ends > self.jobs.entries.len()
    }
}

#[derive(Default, Clone)]
struct Stage {
    /// How many live queries have it.
    queries: usize,
    /// None if the plan has no metrics, or if they were added up already.
    metrics: Option<StageMetrics>,
}

/// What the tasks of one stage attempt reported.
#[derive(Clone)]
struct StageMetrics {
    attempt: i32,
    tasks: usize,
    /// Those of the query that started the stage last.
    types: Rc<RefCell<Types>>,
    /// Task index by task ID.
    indexes: HashMap<i64, usize>,
    done: HashSet<usize>,
    /// The value of each task index that has one, for each accumulator. The others count as 0, but
    /// there is no list of all: a log can name any number of tasks.
    values: HashMap<i64, HashMap<usize, i64>>,
    /// The highest value of each accumulator, and the task that had it.
    highest: HashMap<i64, (i64, i64)>,
}

impl StageMetrics {
    fn new(attempt: i32, tasks: usize, types: Rc<RefCell<Types>>) -> Self {
        Self {
            attempt,
            tasks,
            types,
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
    ) -> Option<()> {
        if self.done.contains(&index) {
            return Some(());
        }
        let types = self.types.borrow();
        for (id, value) in updates {
            let Some(kind) = types.get(id) else { continue };
            let value = (*value)?;
            let values = self.values.entry(*id).or_default();
            if index >= self.tasks {
                return None;
            }
            values.insert(index, value);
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
    pub fn new(limit: i32) -> Self {
        Self {
            live: BTreeMap::new(),
            jobs: HashMap::new(),
            stages: HashMap::new(),
            ended: BTreeMap::new(),
            details: Shared::new(BlockKind::SqlDetail),
            kept: Kept::default(),
            limit,
        }
    }

    /// Finds or starts a query. An event that comes after the query ended starts it over, and then
    /// only its plan is still there.
    fn execution(&mut self, id: i64, writer: &mut Writer) -> Result<&mut Execution> {
        if !self.live.contains_key(&id) {
            let mut execution = Execution::new(id);
            if self.kept.contains(&id) {
                execution.graph = Graph::of(&self.read_detail(id, writer)?);
            }
            self.live.insert(id, execution);
        }
        Ok(self.live.entry(id).or_default())
    }

    pub fn started(&mut self, e: SqlStart, writer: &mut Writer) -> Result<()> {
        // Without a graph, Spark's listener fails before it notes anything.
        let Some(graph) = e.graph else { return Ok(()) };
        let execution = self.execution(e.id, writer)?;
        execution.set_plan(graph);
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
        if let Some(graph) = e.graph {
            let execution = self.execution(e.id, writer)?;
            execution.set_plan(graph);
            execution.detail.physical_plan_description = e.plan_description;
        }
        Ok(())
    }

    pub fn metrics_added(&mut self, e: SqlMetrics, writer: &mut Writer) -> Result<()> {
        let execution = self.execution(e.id, writer)?;
        let types = e.metrics.into_iter().map(|metric| (metric.id, metric.kind));
        execution.types.borrow_mut().extend(types);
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
        self.forget_metrics(e.id);
        if let Some(execution) = self.live.get_mut(&e.id) {
            execution.ends += 1;
        }
        self.save_or_remove(e.id, writer)
    }

    pub fn job_started(
        &mut self,
        e: &JobStart,
        stages: &[StageInfo],
        writer: &mut Writer,
    ) -> Result<()> {
        let id = e.properties.as_ref().and_then(|properties| properties.sql_execution.as_ref());
        let Some(id) = id.and_then(|id| id.parse().ok()) else { return Ok(()) };
        if !self.live.contains_key(&id) && self.kept.contains(&id) {
            self.reopen(id, writer)?;
        }
        let execution = self.execution(id, writer)?;
        let types = execution.types.clone();
        let is_new = execution.jobs.insert(e.id, RUNNING);
        let mut ids = small_set_order(&stages.iter().map(|stage| stage.id).collect::<Vec<_>>());
        ids.retain(|stage| execution.stages.insert(*stage, ()));
        self.link(id, is_new.then_some(e.id), ids);
        if !types.borrow().is_empty() {
            for info in stages {
                let metrics = StageMetrics::new(0, info.tasks.max(0) as usize, types.clone());
                self.stages.entry(info.id).or_default().metrics = Some(metrics);
            }
        }
        self.save_or_remove(id, writer)
    }

    /// Notes new jobs and stages of a live query.
    fn link(
        &mut self,
        id: i64,
        jobs: impl IntoIterator<Item = i32>,
        stages: impl IntoIterator<Item = i32>,
    ) {
        for job in jobs {
            self.jobs.entry(job).or_default().push(id);
        }
        for stage in stages {
            self.stages.entry(stage).or_default().queries += 1;
        }
    }

    /// A job can start after its query ended. Spark then reads back what it saved, but not all.
    fn reopen(&mut self, id: i64, writer: &mut Writer) -> Result<()> {
        let Some(mut data) = self.ended.remove(&id) else { return Ok(()) };
        let mut detail = self.read_detail(id, writer)?;
        let graph = Graph::of(&detail);
        let types = graph.iter().flat_map(Graph::types);
        let mut types: Types = types.map(|(id, kind)| (id, kind.to_owned())).collect();
        for (kind, metrics) in std::mem::take(&mut detail.other_metrics) {
            types.extend(metrics.accumulator_ids.into_iter().map(|id| (id, kind.clone())));
        }
        data.error_message = None;
        let mut execution = Execution {
            graph,
            types: Rc::new(RefCell::new(types)),
            has_metrics: detail.has_metrics,
            ends: data.jobs.len() + 1,
            detail,
            ..Default::default()
        };
        for job in std::mem::take(&mut data.jobs) {
            let known = [RUNNING, SUCCEEDED, FAILED].into_iter().find(|s| *s == job.status);
            execution.jobs.insert(job.id, known.unwrap_or(RUNNING));
        }
        for stage in std::mem::take(&mut data.stages) {
            execution.stages.insert(stage, ());
        }
        execution.data = data;
        self.link(id, execution.jobs.keys(), execution.stages.keys());
        self.live.insert(id, execution);
        Ok(())
    }

    pub fn job_ended(&mut self, e: &JobEnd, writer: &mut Writer) -> Result<()> {
        let status = if e.result.result == "JobSucceeded" { SUCCEEDED } else { FAILED };
        let mut changed = self.jobs.get(&e.id).cloned().unwrap_or_default();
        changed.sort_unstable();
        for id in changed {
            if let Some(execution) = self.live.get_mut(&id) {
                execution.jobs.insert(e.id, status);
                execution.ends += 1;
            }
            self.remove_if_over(id, writer)?;
        }
        Ok(())
    }

    pub fn stage_submitted(&mut self, stage: &StageInfo) {
        if let Some(metrics) = self.stages.get_mut(&stage.id).and_then(|s| s.metrics.as_mut())
            && metrics.attempt != stage.attempt
        {
            *metrics = StageMetrics::new(stage.attempt, metrics.tasks, metrics.types.clone());
        }
    }

    fn stage(&mut self, id: i32, attempt: i32) -> Option<&mut StageMetrics> {
        self.stages.get_mut(&id)?.metrics.as_mut().filter(|metrics| metrics.attempt == attempt)
    }

    pub fn task_started(&mut self, e: &TaskStart) {
        if let Some(stage) = self.stage(e.stage, e.attempt) {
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
        let Some(stage) = self.stage(stage, attempt) else { return };
        if let Some(index) = index {
            stage.indexes.insert(task, index);
        }
        if let Some(index) = stage.indexes.get(&task).copied() {
            stage.update(task, index, ended_well, updates);
        }
    }

    /// Adds up the metrics of a query, unless that was done before.
    fn set_metrics(&mut self, id: i64) {
        let Some(execution) = self.live.get_mut(&id).filter(|e| !e.has_metrics) else { return };
        // The values that tasks reported, and how many tasks reported none.
        let mut values: BTreeMap<i64, (Vec<i64>, usize)> = BTreeMap::new();
        // The highest value of each metric, then its stage, attempt and task.
        let mut highest: HashMap<i64, [i64; 4]> = HashMap::new();
        for (stage_id, ()) in execution.stages.in_order() {
            let stage = self.stages.get(&stage_id).and_then(|stage| stage.metrics.as_ref());
            let Some(stage) = stage else { continue };
            for (metric, tasks) in &stage.values {
                let (reported, missing) = values.entry(*metric).or_default();
                reported.extend(tasks.values());
                *missing += stage.tasks - tasks.len();
            }
            for (metric, (value, task)) in &stage.highest {
                let new = [*value, i64::from(stage_id), i64::from(stage.attempt), *task];
                let old = highest.entry(*metric).or_insert(new);
                if *value > old[0] {
                    *old = new;
                }
            }
        }
        let types = execution.types.borrow();
        for (metric, value) in &execution.driver_updates {
            if !types.contains_key(metric) {
                continue;
            }
            if let Some((values, _)) = values.get_mut(metric) {
                // The text then names the driver, not a task.
                if highest.get(metric).is_some_and(|highest| *value > highest[0]) {
                    highest.remove(metric);
                }
                values.push(*value);
            } else {
                values.insert(*metric, (vec![*value], 0));
            }
        }
        let values = values.into_iter().filter_map(|(metric, (values, missing))| {
            let kind = types.get(&metric)?;
            Some((metric, metric_text(kind, values, missing, highest.get(&metric))))
        });
        execution.detail.metric_values = values.collect();
        execution.has_metrics = true;
    }

    /// Spark saves the query with its current state, for the last time if it is over.
    fn save_or_remove(&mut self, id: i64, writer: &mut Writer) -> Result<()> {
        if self.live.get(&id).is_some_and(|execution| !execution.is_over()) {
            self.save(id);
        }
        self.remove_if_over(id, writer)
    }

    fn save(&mut self, id: i64) {
        let Some(execution) = self.live.get_mut(&id) else { return };
        let first = !std::mem::replace(&mut execution.saved, true);
        self.kept.save(&id, execution.data.completion_time.filter(|time| *time >= 0));
        if first {
            let count = self.kept.len() as i64 - i64::from(self.limit);
            for dropped in self.kept.drop_oldest(count.max(0) as usize) {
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
        self.write(id, writer)
    }

    /// Drops the metrics of stages that no other live query has.
    fn forget_metrics(&mut self, id: i64) {
        let Some(execution) = self.live.get(&id) else { return };
        for stage in execution.stages.keys() {
            if let Some(stage) = self.stages.get_mut(&stage).filter(|stage| stage.queries == 1) {
                stage.metrics = None;
            }
        }
    }

    /// Notes that a query with these jobs and stages is no longer live.
    fn unlink(&mut self, id: i64, execution: &Execution) {
        for job in execution.jobs.keys() {
            if let Some(queries) = self.jobs.get_mut(&job) {
                queries.retain(|query| *query != id);
                if queries.is_empty() {
                    self.jobs.remove(&job);
                }
            }
        }
        for id in execution.stages.keys() {
            if let Some(stage) = self.stages.get_mut(&id) {
                stage.queries -= 1;
                if stage.queries == 0 {
                    self.stages.remove(&id);
                }
            }
        }
    }

    fn write(&mut self, id: i64, writer: &mut Writer) -> Result<()> {
        let Some(mut execution) = self.live.remove(&id) else { return Ok(()) };
        self.unlink(id, &execution);
        let jobs = execution.jobs.in_order();
        execution.data.jobs =
            jobs.map(|(id, status)| SqlJob { id, status: status.into() }).collect();
        execution.data.stages = execution.stages.in_order().map(|(id, ())| id).collect();
        let mut other_metrics: BTreeMap<String, MetricIds> = BTreeMap::new();
        let in_graph: HashMap<_, _> = execution.graph.iter().flat_map(Graph::types).collect();
        for (id, kind) in execution.types.borrow().iter() {
            if in_graph.get(id) != Some(&kind.as_str()) {
                other_metrics.entry(kind.clone()).or_default().accumulator_ids.push(*id);
            }
        }
        let mut detail = SqlDetail {
            has_metrics: execution.has_metrics,
            has_graph: execution.graph.is_some(),
            other_metrics,
            ..execution.detail
        };
        let Graph { nodes, edges } = execution.graph.unwrap_or_default();
        (detail.nodes, detail.edges) = (nodes, edges);
        self.details.add(id, detail.encode_to_vec(), writer)?;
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
        self.details.write(writer)?;
        let kept = &self.kept;
        let executions = self.ended.into_values();
        let executions = executions.map(|e| SqlExecution { dropped: !kept.contains(&e.id), ..e });
        let executions = SqlExecutions { executions: executions.collect() };
        writer.add(BlockKind::SqlExecutions, 0, 0, &pack(&executions)?)
    }

    fn read_detail(&self, id: i64, writer: &mut Writer) -> Result<SqlDetail> {
        Ok(self.details.read(id, writer)?.unwrap_or_default())
    }
}

/// `MetricUtils.stringValue` in Spark. `zeros` is how many zeros there are besides `values`.
/// `highest` is a value, its stage, attempt and task.
fn metric_text(
    kind: &str,
    mut values: Vec<i64>,
    zeros: usize,
    highest: Option<&[i64; 4]>,
) -> String {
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
                metric_text("size", values, zeros, highest)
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
    let zeros = if average { 0 } else { zeros };
    let count = values.len() + zeros;
    if count <= 1 {
        return show(values.first().copied().unwrap_or(0));
    }
    values.sort_unstable();
    // None is below 0, so all zeros come first.
    let value = |at: usize| at.checked_sub(zeros).map_or(0, |at| values[at]);
    let [min, med, max] = [0, count / 2, count - 1].map(|at| show(value(at)));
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
