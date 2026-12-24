//! `/stages` and everything below it, after Spark's `StagesResource`.
use crate::app::OpenApp;
use crate::quantiles::{self, Double, Doubles, doubles, pick};
use crate::query::Query;
use crate::response::{Failure, Reply, json, not_found};
use crate::tasks::{Logs, STATUSES, Sort, TaskSummary, Tasks, TasksById};
use serde::Serialize;
use shs_format::peaks;
use shs_format::proto::{ExecutorStageSummary, SpeculationStageSummary, StageData, StageDetail};
use std::collections::BTreeMap;

const STAGE_STATUSES: [&str; 5] = ["ACTIVE", "COMPLETE", "FAILED", "PENDING", "SKIPPED"];

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StageView<'a> {
    #[serde(flatten)]
    stage: &'a StageData,
    #[serde(skip_serializing_if = "Option::is_none")]
    tasks: Option<TasksById<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    executor_summary: Option<BTreeMap<String, ExecutorView>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    speculation_summary: Option<SpeculationStageSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    task_metrics_distributions: Option<TaskSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    executor_metrics_distributions: Option<ExecutorDistributions>,
}

/// Spark still writes the names from before 3.1 too.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ExecutorView {
    is_blacklisted_for_stage: bool,
    #[serde(flatten)]
    summary: ExecutorStageSummary,
}

/// What a request wants to see of each stage.
struct Options {
    details: bool,
    summaries: bool,
    quantiles: Vec<f64>,
    task_statuses: Vec<&'static str>,
}

impl Options {
    fn parse(query: &Query, details: bool) -> Result<Self, Failure> {
        Ok(Self {
            details: query.flag("details", details),
            summaries: query.flag("withSummaries", false),
            quantiles: quantiles::parse(
                query.first("quantiles").unwrap_or("0.0,0.25,0.5,0.75,1.0"),
            )?,
            task_statuses: query.choices("taskStatus", &STATUSES)?,
        })
    }
}

pub fn list(app: &OpenApp, query: &Query) -> Reply {
    let options = Options::parse(query, false)?;
    let statuses = query.choices("status", &STAGE_STATUSES)?;
    let mut stages = app.stages()?;
    stages.reverse();
    stages.retain(|stage| statuses.is_empty() || statuses.contains(&stage.status.as_str()));
    if options.details && !options.task_statuses.is_empty() {
        stages.retain(|stage| options.task_statuses.iter().any(|status| has_task(stage, status)));
    }
    let logs = app.executor_logs()?;
    let blocks = read_blocks(app, &stages, &options)?;
    json(&views(app, &stages, &blocks, &options, &logs)?)
}

fn has_task(stage: &StageData, status: &str) -> bool {
    let known = stage.num_failed_tasks
        + stage.num_killed_tasks
        + stage.num_active_tasks
        + stage.num_complete_tasks;
    let count = match status {
        "FAILED" => stage.num_failed_tasks,
        "KILLED" => stage.num_killed_tasks,
        "RUNNING" => stage.num_active_tasks,
        "SUCCESS" => stage.num_complete_tasks,
        _ => stage.num_tasks - known,
    };
    count > 0
}

pub fn attempts(app: &OpenApp, id: i32, query: &Query) -> Reply {
    let options = Options::parse(query, true)?;
    let mut stages = app.stages()?;
    stages.retain(|stage| stage.stage_id == id);
    if stages.is_empty() {
        return Err(not_found(format!("unknown stage: {id}")));
    }
    let logs = app.executor_logs()?;
    let blocks = read_blocks(app, &stages, &options)?;
    json(&views(app, &stages, &blocks, &options, &logs)?)
}

pub fn attempt(app: &OpenApp, id: i32, attempt: i32, query: &Query) -> Reply {
    let options = Options::parse(query, true)?;
    let mut stages = app.stages()?;
    stages.retain(|stage| stage.stage_id == id);
    let found: Vec<_> = stages.iter().map(|stage| stage.attempt_id.to_string()).collect();
    stages.retain(|stage| stage.attempt_id == attempt);
    if stages.is_empty() {
        return Err(not_found(match found.is_empty() {
            true => format!("unknown stage: {id}"),
            false => {
                format!("unknown attempt for stage {id}.  Found attempts: [{}]", found.join(","))
            }
        }));
    }
    let logs = app.executor_logs()?;
    let blocks = read_blocks(app, &stages, &options)?;
    json(&views(app, &stages, &blocks, &options, &logs)?[0])
}

type Blocks = Vec<(StageDetail, Option<shs_format::tasks::TaskBlock>)>;

fn read_blocks(app: &OpenApp, stages: &[StageData], options: &Options) -> Result<Blocks, Failure> {
    let read = |stage: &StageData| {
        if !options.details && !options.summaries {
            return Ok((StageDetail::default(), None));
        }
        let (id, attempt) = (stage.stage_id, stage.attempt_id);
        Ok((app.stage_detail(id, attempt)?, app.task_block(id, attempt)?))
    };
    stages.iter().map(read).collect()
}

fn views<'a>(
    app: &OpenApp,
    stages: &'a [StageData],
    blocks: &'a Blocks,
    options: &Options,
    logs: &'a Logs,
) -> Result<Vec<StageView<'a>>, Failure> {
    let mut views = Vec::with_capacity(stages.len());
    for (stage, (detail, block)) in stages.iter().zip(blocks) {
        let tasks = Tasks::new(block.as_ref(), app.info.last_updated);
        let mut view = StageView {
            stage,
            tasks: None,
            executor_summary: None,
            speculation_summary: None,
            task_metrics_distributions: None,
            executor_metrics_distributions: None,
        };
        if options.details {
            let rows = tasks.page(Sort::Id, &options.task_statuses, 0, usize::MAX)?;
            view.tasks = Some(TasksById(tasks.view(rows, logs)?));
            let executors = detail.executors.iter().map(|(id, summary)| {
                let is_blacklisted_for_stage = summary.is_excluded_for_stage;
                (id.clone(), ExecutorView { is_blacklisted_for_stage, summary: summary.clone() })
            });
            view.executor_summary = Some(executors.collect());
            view.speculation_summary = detail.speculation;
        }
        if options.summaries {
            view.task_metrics_distributions = tasks.summary(&options.quantiles)?;
            view.executor_metrics_distributions =
                ExecutorDistributions::new(detail, &options.quantiles);
        }
        views.push(view);
    }
    Ok(views)
}

pub fn task_summary(app: &OpenApp, id: i32, attempt: i32, query: &Query) -> Reply {
    let quantiles =
        quantiles::parse(query.first("quantiles").unwrap_or("0.05,0.25,0.5,0.75,0.95"))?;
    let block = app.task_block(id, attempt)?;
    let summary = Tasks::new(block.as_ref(), app.info.last_updated).summary(&quantiles)?;
    match summary {
        Some(summary) => json(&summary),
        None => Err(not_found(format!("No tasks reported metrics for {id} / {attempt} yet."))),
    }
}

pub fn task_list(app: &OpenApp, id: i32, attempt: i32, query: &Query) -> Reply {
    let offset: i32 = query.number("offset")?.unwrap_or(0);
    let length: i32 = query.number("length")?.unwrap_or(20);
    let sort = match query.first("sortBy") {
        Some(name) => Sort::parse(name).ok_or_else(|| not_found(""))?,
        None => Sort::Id,
    };
    let statuses = query.choices("status", &STATUSES)?;
    let block = app.task_block(id, attempt)?;
    let logs = app.executor_logs()?;
    let tasks = Tasks::new(block.as_ref(), app.info.last_updated);
    let rows = tasks.page(sort, &statuses, offset.max(0) as usize, length.max(0) as usize)?;
    json(&tasks.view(rows, &logs)?)
}

/// Spark's `ExecutorMetricsDistributions`: each number's quantiles over the stage's executors.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ExecutorDistributions {
    quantiles: Doubles,
    task_time: Doubles,
    failed_tasks: Doubles,
    succeeded_tasks: Doubles,
    killed_tasks: Doubles,
    input_bytes: Doubles,
    input_records: Doubles,
    output_bytes: Doubles,
    output_records: Doubles,
    shuffle_read: Doubles,
    shuffle_read_records: Doubles,
    shuffle_write: Doubles,
    shuffle_write_records: Doubles,
    memory_bytes_spilled: Doubles,
    disk_bytes_spilled: Doubles,
    peak_memory_metrics: BTreeMap<&'static str, Doubles>,
}

impl ExecutorDistributions {
    fn new(detail: &StageDetail, quantiles: &[f64]) -> Option<Self> {
        if detail.executors.is_empty() {
            return None;
        }
        let choose = |values: Vec<i64>| match values.len() {
            0 => vec![Double(0.0); quantiles.len()],
            count => pick(values, &quantiles::positions(quantiles, count)),
        };
        let each = |value: fn(&ExecutorStageSummary) -> i64| {
            choose(detail.executors.values().map(value).collect())
        };
        let peaks = detail.executors.values().filter_map(|e| e.peak_memory_metrics.as_ref());
        let peak = |position: usize| choose(peaks.clone().map(|p| p.values[position]).collect());
        let names = peaks::NAMES.iter().enumerate();
        Some(Self {
            quantiles: doubles(quantiles),
            task_time: each(|e| e.task_time),
            failed_tasks: each(|e| e.failed_tasks.into()),
            succeeded_tasks: each(|e| e.succeeded_tasks.into()),
            killed_tasks: each(|e| e.killed_tasks.into()),
            input_bytes: each(|e| e.input_bytes),
            input_records: each(|e| e.input_records),
            output_bytes: each(|e| e.output_bytes),
            output_records: each(|e| e.output_records),
            shuffle_read: each(|e| e.shuffle_read),
            shuffle_read_records: each(|e| e.shuffle_read_records),
            shuffle_write: each(|e| e.shuffle_write),
            shuffle_write_records: each(|e| e.shuffle_write_records),
            memory_bytes_spilled: each(|e| e.memory_bytes_spilled),
            disk_bytes_spilled: each(|e| e.disk_bytes_spilled),
            peak_memory_metrics: names.map(|(position, name)| (*name, peak(position))).collect(),
        })
    }
}
