//! What happens to the history of an application that needs too much memory. The memory of the whole
//! program counts, so the tests run after another.
mod common;
use common::*;
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::{App, Jobs, RddGraph, SqlDetail, SqlExecutions, StageData, Stages};
use shs_replay::follow::follow;
use shs_replay::limits::Limits;
use shs_replay::memory::Counted;
use std::alloc::System;
use std::fs::File;
use std::sync::Mutex;
use std::time::Duration;

#[global_allocator]
static ALLOCATOR: Counted<System> = Counted(System);
static ALONE: Mutex<()> = Mutex::new(());

const JOBS: u32 = 6000;

fn events() -> Vec<String> {
    let mut lines = vec![app_start()];
    for id in 0..JOBS {
        let query = i64::from(id);
        lines.push(format!(
            r#"{{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart","executionId":{query},"description":"q","details":"d","physicalPlanDescription":"p","sparkPlanInfo":{{"nodeName":"Scan","simpleString":"s{id}","children":[],"metadata":{{}},"metrics":[]}},"time":5}}"#
        ));
        let start = job_start(id, &[id]);
        let properties = format!(r#","Properties":{{"spark.sql.execution.id":"{id}"}}}}"#);
        lines.push(start.strip_suffix('}').unwrap().to_owned() + &properties);
        lines.extend([stage_start(id, ""), task_start(id, id), task_end(id, id)]);
        // Some end only at the end of all.
        if id % 1000 != 7 {
            lines.extend([stage_end(id), job_end(id)]);
        }
        lines.push(format!(
            r#"{{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd","executionId":{query},"time":9}}"#
        ));
    }
    for id in (7..JOBS).step_by(1000) {
        lines.extend([stage_end(id), job_end(id)]);
    }
    lines.push(app_end());
    lines
}

fn run(limits: &Limits, memory: usize) -> (History, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let mut problems = Vec::new();
    // In a file, as it would count too.
    std::fs::write(dir.path().join("events"), events().join("\n") + "\n").unwrap();
    let input = File::open(dir.path().join("events")).unwrap();
    let report = |problem: &str| problems.push(problem.to_owned());
    follow(input, dir.path(), limits, Duration::from_millis(100), memory, report).unwrap();
    let reader = Reader::open(dir.path()).unwrap();
    (History::new(dir, reader), problems)
}

/// What the pages show must be the same.
#[test]
fn leaves_out_only_what_spark_drops() {
    let _alone = ALONE.lock();
    let limits = Limits { jobs: 100, stages: 90, sql_executions: 80, ..Limits::default() };
    let (all, problems) = run(&limits, usize::MAX);
    assert_eq!(problems, [""; 0]);
    let (less, problems) = run(&limits, 15 << 20);
    assert!(problems.len() == 1 && problems[0].contains("left out from now on"), "{problems:?}");

    let (a, b): (Jobs, Jobs) = (all.message(BlockKind::Jobs), less.message(BlockKind::Jobs));
    assert_eq!(a.jobs.len(), JOBS as usize);
    assert!(b.jobs.len() < a.jobs.len() * 3 / 4, "{}", b.jobs.len());
    let kept = |all: Jobs| all.jobs.into_iter().filter(|job| !job.dropped).collect::<Vec<_>>();
    assert_eq!(kept(a), kept(b));

    let (a, b): (Stages, Stages) =
        (all.message(BlockKind::Stages), less.message(BlockKind::Stages));
    let gone = |stage: &StageData| !b.stages.iter().any(|other| other.stage_id == stage.stage_id);
    let gone: Vec<i32> = a.stages.iter().filter(|s| gone(s)).map(|s| s.stage_id).collect();
    assert!(gone.len() > JOBS as usize / 4 && b.dropped_graphs.iter().all(|id| !gone.contains(id)));
    for &id in &gone {
        for kind in [BlockKind::StageDetail, BlockKind::Tasks, BlockKind::RddGraph] {
            assert!(all.reader.read(kind, id as u64, 0).unwrap().is_some());
            assert!(less.reader.read(kind, id as u64, 0).unwrap().is_none(), "{kind:?} {id}");
        }
    }
    let kept = |all: Stages| all.stages.into_iter().filter(|s| !s.dropped).collect::<Vec<_>>();
    let (a, b) = (kept(a), kept(b));
    assert_eq!(a, b);
    for stage in a {
        let id = stage.stage_id;
        for kind in [BlockKind::StageDetail, BlockKind::Tasks] {
            let read =
                |history: &History| history.reader.read(kind, id as u64, 0).unwrap().unwrap();
            assert_eq!(read(&all), read(&less));
        }
        let graph = |history: &History| {
            let mut found = Vec::new();
            let add = |_, graph: RddGraph| {
                found.push(graph);
                Ok(())
            };
            history.reader.shared(BlockKind::RddGraph, &[id.into()], add).unwrap();
            found
        };
        assert!(graph(&all).len() == 1 && graph(&all) == graph(&less));
    }

    let read = |history: &History| {
        let all: SqlExecutions = history.message(BlockKind::SqlExecutions);
        let (dropped, kept): (Vec<_>, Vec<_>) = all.executions.into_iter().partition(|e| e.dropped);
        let ids: Vec<i64> = kept.iter().map(|query| query.id).collect();
        let mut details = vec![None; ids.len()];
        let add = |at: usize, detail: SqlDetail| {
            details[at] = Some(detail);
            Ok(())
        };
        history.reader.shared(BlockKind::SqlDetail, &ids, add).unwrap();
        assert!(details.iter().all(Option::is_some));
        (dropped.len(), kept, details)
    };
    let (a, b) = (read(&all), read(&less));
    assert!(b.0 < a.0 && (a.1, a.2) == (b.1, b.2));

    let counts = |history: &History| {
        let app: App = history.message(BlockKind::App);
        (app.succeeded_jobs, app.completed_stages, app.completed)
    };
    assert_eq!(counts(&all), (JOBS as i32, JOBS as i32, true));
    assert_eq!(counts(&less), counts(&all));
}

#[test]
fn ends_the_file_early_when_that_is_not_enough() {
    let _alone = ALONE.lock();
    let (history, problems) = run(&Limits::default(), 6 << 20);
    assert!(problems.last().unwrap().contains("so it ends here"), "{problems:?}");
    let jobs: Jobs = history.message(BlockKind::Jobs);
    assert!(!jobs.jobs.is_empty() && jobs.jobs.len() < JOBS as usize);
    assert!(!history.message::<App>(BlockKind::App).completed);
}
