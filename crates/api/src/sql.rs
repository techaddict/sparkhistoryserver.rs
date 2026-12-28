//! SQL queries.
use crate::app::{OpenApp, no_such_app};
use crate::query::Query;
use crate::response::{Failure, Reply, json, not_found};
use anyhow::Result;
use serde::Serialize;
use shs_format::container::BlockKind;
use shs_format::json::date;
use shs_format::proto::{GraphEdge, PlanNode, SqlDetail, SqlExecution, SqlExecutions};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};

const RUNNING: &str = "RUNNING";
const COMPLETED: &str = "COMPLETED";
const FAILED: &str = "FAILED";

/// By stage ID.
type TaskTimes = HashMap<i32, i64>;

pub fn list(app: &OpenApp, query: &Query) -> Reply {
    let offset = query.number::<i32>("offset")?.unwrap_or(0).max(0) as usize;
    let length = query.number::<i32>("length")?.unwrap_or(-1);
    let executions = executions(app)?.into_iter();
    let executions: Vec<_> = match length > 0 {
        true => executions.skip(offset).take(length as usize).collect(),
        false => executions.collect(),
    };
    let times = task_times(app)?;
    // Spark answers 404 for the whole list when one query has no plan. We show it without one.
    let mut views: Vec<_> = executions.iter().map(|_| None).collect();
    let ids: Vec<_> = executions.iter().map(|execution| execution.id).collect();
    app.reader.shared(BlockKind::SqlDetail, &ids, |at, detail| {
        views[at] = Some(View::new(&executions[at], detail, &times, query));
        Ok(())
    })?;
    json(&views.into_iter().flatten().collect::<Vec<_>>())
}

pub fn one(app: &OpenApp, id: &str, query: &Query) -> Reply {
    let id: i64 = id.parse().map_err(|_| not_found(""))?;
    let execution = executions(app)?.into_iter().find(|execution| execution.id == id);
    let unknown = || not_found(format!("unknown query execution id: {id}"));
    let execution = execution.ok_or_else(unknown)?;
    // Spark takes any missing entry for a missing application.
    let detail = detail(app, id)?.filter(|detail| detail.has_graph);
    let detail = detail.ok_or_else(|| no_such_app(&app.info.id, app.attempt()))?;
    json(&View::new(&execution, detail, &task_times(app)?, query))
}

/// By ID.
pub fn executions(app: &OpenApp) -> Result<Vec<SqlExecution>> {
    let all: Option<SqlExecutions> = app.reader.message(BlockKind::SqlExecutions, 0, 0)?;
    let mut executions = all.unwrap_or_default().executions;
    executions.retain(|execution| !execution.dropped);
    Ok(executions)
}

/// The parts of a query that only its own page needs.
pub fn detail(app: &OpenApp, id: i64) -> Result<Option<SqlDetail>> {
    let mut found = None;
    app.reader.shared(BlockKind::SqlDetail, &[id], |_, detail: SqlDetail| {
        found = Some(detail);
        Ok(())
    })?;
    Ok(found)
}

/// Of all attempts together.
fn task_times(app: &OpenApp) -> Result<TaskTimes> {
    let mut times = TaskTimes::new();
    for stage in app.stages()? {
        *times.entry(stage.stage_id).or_default() += stage.executor_run_time;
    }
    Ok(times)
}

fn task_time(execution: &SqlExecution, times: &TaskTimes) -> i64 {
    match execution.stages.is_empty() {
        true => -1,
        false => execution.stages.iter().filter_map(|stage| times.get(stage)).sum(),
    }
}

pub fn status(execution: &SqlExecution) -> &'static str {
    match &execution.error_message {
        Some(error) if error.is_empty() => COMPLETED,
        Some(_) => FAILED,
        None if execution.completion_time.is_none() => RUNNING,
        // Before Spark 3.4, the log did not say how the query ended.
        None if execution.jobs.iter().any(|job| job.status == FAILED) => FAILED,
        None => COMPLETED,
    }
}

fn duration(execution: &SqlExecution) -> i64 {
    execution.completion_time.unwrap_or_else(crate::now) - execution.submission_time
}

fn jobs(execution: &SqlExecution, status: &str) -> Vec<i32> {
    let jobs = execution.jobs.iter().filter(|job| job.status == status);
    jobs.map(|job| job.id).collect()
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct View {
    id: i64,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    plan_description: Option<String>,
    #[serde(serialize_with = "date")]
    submission_time: i64,
    duration: i64,
    running_job_ids: Vec<i32>,
    success_job_ids: Vec<i32>,
    failed_job_ids: Vec<i32>,
    nodes: Vec<Node>,
    edges: Vec<GraphEdge>,
    #[serde(skip_serializing_if = "Option::is_none")]
    query_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_message: Option<String>,
    root_execution_id: i64,
    modified_configs: BTreeMap<String, String>,
    total_task_time: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Node {
    node_id: i64,
    node_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    whole_stage_codegen_id: Option<i64>,
    metrics: Vec<Metric>,
    #[serde(skip_serializing_if = "Option::is_none")]
    desc: Option<String>,
}

#[derive(Serialize)]
struct Metric {
    name: String,
    value: String,
}

impl View {
    fn new(execution: &SqlExecution, detail: SqlDetail, times: &TaskTimes, query: &Query) -> Self {
        let (mut nodes, mut edges) = (Vec::new(), Vec::new());
        if query.flag("details", true) {
            nodes = plan_nodes(detail.nodes, &detail.metric_values);
            edges = detail.edges;
        }
        Self {
            id: execution.id,
            status: status(execution),
            plan_description: match query.flag("planDescription", true) {
                true => detail.physical_plan_description,
                false => Some(String::new()),
            },
            submission_time: execution.submission_time,
            duration: duration(execution),
            running_job_ids: jobs(execution, RUNNING),
            success_job_ids: jobs(execution, "SUCCEEDED"),
            failed_job_ids: jobs(execution, FAILED),
            nodes,
            edges,
            root_execution_id: execution.root_execution_id,
            modified_configs: detail.modified_configs,
            total_task_time: task_time(execution, times),
            description: execution.description.clone(),
            query_id: execution.query_id.clone(),
            error_message: execution.error_message.clone(),
        }
    }
}

/// The last node first.
fn plan_nodes(nodes: Vec<PlanNode>, values: &BTreeMap<i64, String>) -> Vec<Node> {
    let mut all = Vec::new();
    for mut node in nodes {
        let codegen = node.name.trim().strip_prefix("WholeStageCodegen (");
        let codegen = codegen.and_then(|rest| rest.strip_suffix(')')?.parse().ok());
        let children = std::mem::take(&mut node.children).into_iter();
        all.extend(children.map(|child| plan_node(child, codegen, values)));
        all.push(plan_node(node, None, values));
    }
    all.sort_by_key(|node| -node.node_id);
    all
}

fn plan_node(node: PlanNode, codegen: Option<i64>, values: &BTreeMap<i64, String>) -> Node {
    let metrics = node.metrics.iter().filter_map(|metric| {
        let value = values.get(&metric.accumulator_id)?;
        let value = value.strip_prefix('\n').unwrap_or(value).to_owned();
        Some(Metric { name: metric.name.trim().to_owned(), value })
    });
    Node {
        node_id: node.id,
        node_name: node.name.trim().to_owned(),
        whole_stage_codegen_id: codegen,
        metrics: metrics.collect(),
        desc: node.desc,
    }
}

// ---- The table on the SQL page ----

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Table<'a> {
    draw: i32,
    #[serde(rename = "aaData")]
    rows: Vec<Row<'a>>,
    records_total: usize,
    records_filtered: usize,
    summary: Summary,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Summary {
    total_queries: usize,
    average_duration: i64,
    running_queries: usize,
    failed_queries: usize,
    failure_rate: f64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Row<'a> {
    id: i64,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<&'a str>,
    #[serde(serialize_with = "date")]
    submission_time: i64,
    duration: i64,
    total_task_time: i64,
    job_ids: Vec<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    query_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_message: Option<&'a str>,
    root_execution_id: i64,
    /// Only when the table groups them.
    #[serde(skip_serializing_if = "Option::is_none")]
    sub_executions: Option<Vec<Row<'a>>>,
}

/// One page of the queries. By default, a query that another one started is listed with that one.
pub fn table(app: &OpenApp, query: &Query) -> Reply {
    let grouped =
        !query.first("groupSubExecution").is_some_and(|text| text.eq_ignore_ascii_case("false"));
    let all = executions(app)?;
    let times = task_times(app)?;
    let shown: Vec<_> = all.iter().filter(|execution| matches(execution, query)).collect();
    let count = shown.len();
    let (mut roots, others) = match grouped {
        true => split(shown),
        false => (shown, Vec::new()),
    };
    let records_total = if grouped { split(all.iter().collect()).0.len() } else { all.len() };
    let summary = summary(&roots);

    let column = query.first("order[0][column]");
    let column = column.and_then(|column| query.first(&format!("columns[{column}][name]")));
    let order: fn(&SqlExecution, &SqlExecution, &TaskTimes) -> Ordering = match column {
        Some("status") => |a, b, _| status(a).cmp(status(b)),
        Some("description") => |a, b, _| a.description.cmp(&b.description),
        Some("submissionTime") => |a, b, _| a.submission_time.cmp(&b.submission_time),
        Some("duration") => |a, b, _| duration(a).cmp(&duration(b)),
        Some("totalTaskTime") => |a, b, times| task_time(a, times).cmp(&task_time(b, times)),
        _ => |a, b, _| a.id.cmp(&b.id),
    };
    roots.sort_by(|a, b| order(a, b, &times));
    if query.first("order[0][dir]").is_none_or(|direction| direction != "asc") {
        roots.reverse();
    }
    let start = number(query, "start", 0)?.max(0) as usize;
    let length = number(query, "length", 20)?;
    let length = if length > 0 { length as usize } else { usize::MAX };
    let start = if length == usize::MAX { 0 } else { start };
    let rows = roots.iter().skip(start).take(length).map(|root| {
        let mut row = row(root, &times);
        let subs = others.iter().filter(|other| other.root_execution_id == root.id);
        row.sub_executions = grouped.then(|| subs.map(|sub| self::row(sub, &times)).collect());
        row
    });
    json(&Table {
        draw: number(query, "draw", 0)?,
        rows: rows.collect(),
        records_total,
        records_filtered: if grouped { roots.len() } else { count },
        summary,
    })
}

/// A setting of the table. Spark fails when it is not a number.
fn number(query: &Query, name: &str, default: i32) -> Result<i32, Failure> {
    let value = query.first(name).map(str::parse).transpose();
    Ok(value.map_err(|error| Failure(500, format!("{name}: {error}")))?.unwrap_or(default))
}

fn matches(execution: &SqlExecution, query: &Query) -> bool {
    let status = status(execution);
    query.given("status").is_none_or(|wanted| status.eq_ignore_ascii_case(wanted))
        && query.given("search[value]").is_none_or(|text| {
            let text = text.to_lowercase();
            let description = execution.description.as_deref().unwrap_or_default();
            description.to_lowercase().contains(&text)
                || status.to_lowercase().contains(&text)
                || execution.id.to_string().contains(&text)
        })
}

/// The queries that nothing else in the list started, and the others.
fn split(executions: Vec<&SqlExecution>) -> (Vec<&SqlExecution>, Vec<&SqlExecution>) {
    let ids: HashSet<i64> = executions.iter().map(|execution| execution.id).collect();
    let is_root =
        |e: &&SqlExecution| e.root_execution_id == e.id || !ids.contains(&e.root_execution_id);
    executions.into_iter().partition(is_root)
}

fn summary(executions: &[&SqlExecution]) -> Summary {
    let count = |wanted| executions.iter().filter(|e| status(e) == wanted).count();
    let (total, failed) = (executions.len(), count(FAILED));
    let time: i64 = executions.iter().map(|execution| duration(execution)).sum();
    Summary {
        total_queries: total,
        average_duration: if total > 0 { time / total as i64 } else { 0 },
        running_queries: count(RUNNING),
        failed_queries: failed,
        failure_rate: if total > 0 { failed as f64 / total as f64 } else { 0.0 },
    }
}

fn row<'a>(execution: &'a SqlExecution, times: &TaskTimes) -> Row<'a> {
    let mut job_ids = jobs(execution, "SUCCEEDED");
    job_ids.sort_unstable();
    Row {
        id: execution.id,
        status: status(execution),
        description: execution.description.as_deref(),
        submission_time: execution.submission_time,
        duration: duration(execution),
        total_task_time: task_time(execution, times),
        job_ids,
        query_id: execution.query_id.as_deref(),
        error_message: execution.error_message.as_deref(),
        root_execution_id: execution.root_execution_id,
        sub_executions: None,
    }
}
