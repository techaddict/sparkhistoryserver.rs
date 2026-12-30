//! SQL queries. The expected values are those of Spark's `SQLAppStatusListener` for the same logs.
mod common;
use common::*;
use shs_format::container::{BlockKind, HIDDEN, Reader};
use shs_format::proto::{SqlDetail, SqlExecutions};
use shs_replay::convert::convert;
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;

const UI: &str = "org.apache.spark.sql.execution.ui.SparkListener";

/// Its plan is one node with a metric of each kind: the accumulator and its type.
fn start(id: i64, metrics: &[(i64, &str)]) -> String {
    let plan = plan(metrics);
    format!(
        r#"{{"Event":"{UI}SQLExecutionStart","executionId":{id},"rootExecutionId":{id},"description":"d","details":"","physicalPlanDescription":"p","sparkPlanInfo":{plan},"time":5,"modifiedConfigs":{{}}}}"#
    )
}

fn plan(metrics: &[(i64, &str)]) -> String {
    let metrics = metrics
        .iter()
        .map(|(id, kind)| format!(r#"{{"name":"m","accumulatorId":{id},"metricType":"{kind}"}}"#));
    let metrics = metrics.collect::<Vec<_>>().join(",");
    format!(
        r#"{{"nodeName":"Scan","simpleString":"s","children":[],"metadata":{{}},"metrics":[{metrics}]}}"#
    )
}

fn new_plan(id: i64, metrics: &[(i64, &str)]) -> String {
    let plan = plan(metrics);
    format!(
        r#"{{"Event":"{UI}SQLAdaptiveExecutionUpdate","executionId":{id},"physicalPlanDescription":"p","sparkPlanInfo":{plan}}}"#
    )
}

fn end(id: i64) -> String {
    format!(
        r#"{{"Event":"{UI}SQLExecutionEnd","executionId":{id},"time":{},"errorMessage":""}}"#,
        id + 10
    )
}

fn driver_updates(id: i64, updates: &[(i64, i64)]) -> String {
    let updates: Vec<_> = updates.iter().map(|(id, value)| [id, value]).collect();
    format!(r#"{{"Event":"{UI}DriverAccumUpdates","executionId":{id},"accumUpdates":{updates:?}}}"#)
}

/// Each stage has three tasks.
fn job(id: u32, query: i64, stages: &[u32]) -> String {
    let properties = format!(r#","Properties":{{"spark.sql.execution.id":"{query}"}}}}"#);
    let job = job_start(id, stages);
    job.strip_suffix('}').unwrap().replace(
        r#""Number of Tasks":3"#,
        r#""Number of Tasks":3,"RDD Info":[],"Parent IDs":[],"Details":"","Accumulables":[]"#,
    ) + &properties
}

fn task(stage: u32, attempt: u32, id: u32, metric: i64, value: i64) -> String {
    let update = format!(
        r#""Accumulables":[{{"ID":{metric},"Name":"m","Update":"{value}","Value":"1","Internal":true,"Count Failed Values":true,"Metadata":"sql"}}]"#
    );
    let end = task_end(stage, id);
    let (end, _) = end.split_once(r#","Task Metrics""#).unwrap();
    format!("{end}}}")
        .replace(r#""Accumulables":[]"#, &update)
        .replace(r#""Stage Attempt ID":0"#, &format!(r#""Stage Attempt ID":{attempt}"#))
}

fn retry(stage: u32) -> String {
    let more = r#","RDD Info":[],"Parent IDs":[],"Details":"","Accumulables":[]"#;
    stage_start(stage, more).replace(r#""Stage Attempt ID":0"#, r#""Stage Attempt ID":1"#)
}

struct Query {
    dropped: bool,
    jobs: Vec<(i32, String)>,
    stages: Vec<i32>,
    detail: SqlDetail,
}

impl Query {
    fn value(&self, metric: i64) -> &str {
        self.detail.metric_values.get(&metric).map_or("none", String::as_str)
    }
}

fn queries(lines: &[String], limit: i32) -> Vec<Query> {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    std::fs::write(&log, [&[app_start()], lines].concat().join("\n")).unwrap();
    let out = dir.path().join("out");
    let limits = Limits { sql_executions: limit, ..Limits::default() };
    let stats = convert(&EventLog::find(&log).unwrap(), &out, &limits).unwrap();
    assert_eq!(stats.stopped, None);
    let reader = Reader::open(&out).unwrap();
    let rows = |key| -> SqlExecutions {
        reader.message(BlockKind::SqlExecutions, key, 0).unwrap().unwrap_or_default()
    };
    let mut all = [rows(0).executions, rows(HIDDEN).executions].concat();
    all.sort_by_key(|query| query.id);
    let query = |e: shs_format::proto::SqlExecution| {
        let mut found = None;
        reader
            .shared(BlockKind::SqlDetail, &[e.id], |_, detail| {
                found = Some(detail);
                Ok(())
            })
            .unwrap();
        Query {
            dropped: e.dropped,
            jobs: e.jobs.into_iter().map(|job| (job.id, job.status)).collect(),
            stages: e.stages,
            detail: found.unwrap(),
        }
    };
    all.into_iter().map(query).collect()
}

#[test]
fn a_query_can_drop_itself() {
    let metrics = [(7, "sum")];
    let running = [start(0, &metrics), job(0, 0, &[0]), start(1, &metrics), job(1, 1, &[1])];
    // Those that run can't be dropped, so the one that ended is.
    let ended = [start(2, &metrics), end(2)];
    let queries = queries(&[&running[..], &ended].concat(), 1);
    let dropped: Vec<_> = queries.iter().map(|query| query.dropped).collect();
    assert_eq!(dropped, [false, false, true]);
}

#[test]
fn a_job_can_start_after_its_query_ended() {
    // The second plan lacks metric 8, but Spark still knows it.
    let mut lines = vec![start(0, &[(7, "size"), (8, "sum")]), new_plan(0, &[(7, "size")])];
    lines.extend([job(0, 0, &[0]), task(0, 0, 0, 7, 5), end(0), job_end(0)]);
    lines.extend([start(1, &[(8, "sum")]), job(1, 1, &[1]), task(1, 0, 0, 8, 100)]);
    // This starts stage 1 over, which query 1 has too, and its metrics are those of query 0.
    lines.extend([job(2, 0, &[1, 2]), task(1, 0, 1, 8, 7), job_end(2)]);
    // Query 0 is over again, and the stage still knows the metrics.
    lines.extend([task(1, 0, 2, 8, 20), end(1), job_end(1)]);
    let queries = queries(&lines, 10);
    assert_eq!(
        queries[0].value(7),
        "total (min, med, max (stageId: taskId))\n5.0 B (0.0 B, 0.0 B, 5.0 B (stage 0.0: task 0))"
    );
    assert_eq!(queries[0].jobs, [(0, "SUCCEEDED".into()), (2, "SUCCEEDED".into())]);
    assert_eq!(queries[0].stages, [0, 1, 2]);
    assert!(queries[0].detail.has_graph);
    assert_eq!(queries[1].value(8), "27");
}

#[test]
fn a_stage_that_is_tried_again_starts_from_zero() {
    let mut lines = vec![start(0, &[(7, "sum"), (8, "timing")]), job(0, 0, &[4])];
    lines.extend([task(4, 0, 0, 7, 10), task(4, 0, 1, 8, 3000), retry(4)]);
    lines.push(task(4, 0, 2, 7, 100)); // of the first attempt, so it no longer counts
    lines.extend([task(4, 1, 1, 7, 1), task(4, 1, 2, 7, 2), task(4, 1, 0, 8, 2000)]);
    lines.extend([task(4, 1, 0, 8, 9000)]); // this task ended before
    lines.extend([job_end(0), end(0)]);
    let queries = queries(&lines, 10);
    assert_eq!(queries[0].value(7), "3");
    let time =
        "total (min, med, max (stageId: taskId))\n2.0 s (0 ms, 0 ms, 2.0 s (stage 4.1: task 0))";
    assert_eq!(queries[0].value(8), time);
}

#[test]
fn the_driver_updates_metrics_too() {
    let metrics = [(1, "sum"), (2, "size"), (3, "size"), (4, "timing")];
    let mut lines = vec![start(0, &metrics), job(0, 0, &[0])];
    lines.extend([task(0, 0, 0, 1, 5), task(0, 0, 1, 2, 2048), task(0, 0, 2, 3, 2048)]);
    // Metric 9 is not in the plan.
    lines.push(driver_updates(0, &[(1, 6), (2, 1024), (3, 4096), (4, 70), (9, 1)]));
    lines.extend([
        driver_updates(1, &[(1, 100)]),
        job_end(0),
        end(0),
        driver_updates(0, &[(1, 100)]),
    ]);
    let queries = queries(&lines, 10);
    let query = &queries[0];
    assert_eq!(query.value(1), "11");
    let sizes = |total, med, max, task| {
        format!(
            "total (min, med, max (stageId: taskId))\n{total} KiB (0.0 B, {med}, {max} KiB ({task}))"
        )
    };
    assert_eq!(query.value(2), sizes("3.0", "1024.0 B", "2.0", "stage 0.0: task 1"));
    assert_eq!(query.value(3), sizes("6.0", "2.0 KiB", "4.0", "driver"));
    assert_eq!(query.value(4), "70 ms");
    assert_eq!(query.value(9), "none");
}

/// A list with a place for each task would need more memory than there is.
#[test]
fn a_stage_can_claim_any_number_of_tasks() {
    let metrics = [(1, "sum"), (2, "size"), (3, "average"), (4, "timing")];
    let job = job(0, 0, &[0]).replace(r#""Number of Tasks":3"#, r#""Number of Tasks":2147483647"#);
    let mut lines = vec![start(0, &metrics), job];
    lines.extend([task(0, 0, 0, 1, 5), task(0, 0, 1, 2, 2048), task(0, 0, 2, 3, 70)]);
    lines.push(task(0, 0, 3, 3, 90));
    // The highest index there is.
    lines.push(task(0, 0, 4, 4, 9).replace(r#""Index":4"#, r#""Index":2147483646"#));
    lines.extend([job_end(0), end(0)]);
    let queries = queries(&lines, 10);
    let query = &queries[0];
    assert_eq!(query.value(1), "5");
    let names = "(min, med, max (stageId: taskId))";
    let size = "2.0 KiB (0.0 B, 0.0 B, 2.0 KiB (stage 0.0: task 1))";
    assert_eq!(query.value(2), format!("total {names}\n{size}"));
    assert_eq!(query.value(3), format!("{names}:\n(7, 9, 9 (stage 0.0: task 3))"));
    let time = "9 ms (0 ms, 0 ms, 9 ms (stage 0.0: task 4))";
    assert_eq!(query.value(4), format!("total {names}\n{time}"));
}

#[test]
fn stage_ids_come_from_the_stages_of_a_job() {
    let start = start(0, &[(7, "sum")]);
    let other = job(0, 0, &[3, 4]).replace(r#""Stage IDs":[3, 4]"#, r#""Stage IDs":[3, 4, 5]"#);
    assert_eq!(queries(&[start.clone(), other], 10)[0].stages, [3, 4]);
    // Old logs have only the IDs.
    let old = r#"{"Event":"SparkListenerJobStart","Job ID":0,"Stage IDs":[5,6],"Properties":{"spark.sql.execution.id":"0"}}"#;
    assert_eq!(queries(&[start, old.into()], 10)[0].stages, [5, 6]);
}
