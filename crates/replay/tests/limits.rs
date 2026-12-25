mod common;
use common::*;
use shs_format::columns::{DROPPED, TASK_ID};
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::{App, Executors, Jobs, Stages};
use shs_replay::convert::convert;
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;

fn limited(lines: &[String], limits: Limits) -> History {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    std::fs::write(&log, lines.join("\n")).unwrap();
    convert(&EventLog::find(&log).unwrap(), &dir.path().join("out"), &limits).unwrap();
    let reader = Reader::open(&dir.path().join("out")).unwrap();
    History::new(dir, reader)
}

#[test]
fn reads_the_limits_from_sparks_settings() {
    let text = "# spark.ui.retainedJobs 1\n spark.ui.retainedJobs = 7\nspark.ui.retainedTasks\t8\n\n\
                spark.sql.ui.retainedExecutions:9\nspark.master yarn\n";
    let expected = Limits { jobs: 7, tasks_per_stage: 8, sql_executions: 9, ..Limits::default() };
    assert_eq!(Limits::from_properties(text).unwrap(), expected);
    assert_eq!(expected.by_name()["spark.ui.retainedJobs"], 7);
    let error = Limits::from_properties("spark.ui.retainedJobs many").unwrap_err().to_string();
    assert!(error.contains("spark.ui.retainedJobs"), "{error}");
}

#[test]
fn drops_the_oldest_jobs_and_stages_and_all_their_tasks() {
    let mut lines = vec![app_start()];
    for id in 0..5 {
        // Stage 10 of the first job is skipped. Without a completion time, it goes first.
        let stages = if id == 0 { vec![0, 10] } else { vec![id] };
        lines.extend([job_start(id, &stages), stage_start(id, ""), task_start(id, id)]);
        lines.extend([task_end(id, id), stage_end(id), job_end(id)]);
    }
    let history = limited(&lines, Limits { jobs: 3, stages: 3, ..Limits::default() });
    let jobs: Jobs = history.message(BlockKind::Jobs);
    let dropped: Vec<_> = jobs.jobs.iter().map(|job| job.dropped).collect();
    assert_eq!(dropped, [true, true, false, false, false]);
    let stages: Stages = history.message(BlockKind::Stages);
    let kept = stages.stages.iter().filter(|stage| !stage.dropped).map(|stage| stage.stage_id);
    assert_eq!(kept.collect::<Vec<_>>(), [2, 3, 4]);
    let tasks: Vec<_> = stages.dropped_tasks.iter().map(|stage| stage.stage_id).collect();
    assert_eq!(tasks, [0, 1]);
    let app: App = history.message(BlockKind::App);
    assert_eq!(app.limits["spark.ui.retainedJobs"], 3);
}

#[test]
fn drops_the_tasks_that_ended_first() {
    let mut lines = vec![app_start(), stage_start(0, "")];
    for id in 0..25 {
        lines.extend([task_start(0, id), task_end(0, id)]);
    }
    let history = limited(&lines, Limits { tasks_per_stage: 20, ..Limits::default() });
    let block = history.tasks(0, 0);
    let dropped = block.ints(DROPPED).unwrap().into_iter().zip(block.ints(TASK_ID).unwrap());
    let dropped: Vec<_> = dropped.filter(|(mark, _)| *mark == 1).map(|(_, id)| id).collect();
    // Two at a time, a tenth of the limit: when tasks 20, 22 and 24 start.
    assert_eq!(dropped, [0, 1, 2, 3, 4, 5]);
}

#[test]
fn drops_removed_executors_by_id() {
    let mut lines = vec![app_start()];
    for id in ["1", "2", "10"] {
        lines.push(executor_added(id));
    }
    for id in ["2", "10", "1"] {
        lines.push(format!(
            r#"{{"Event":"SparkListenerExecutorRemoved","Timestamp":9,"Executor ID":"{id}","Removed Reason":"idle"}}"#
        ));
    }
    let history = limited(&lines, Limits { dead_executors: 1, ..Limits::default() });
    let executors: Executors = history.message(BlockKind::Executors);
    let kept = executors.executors.iter().filter(|executor| !executor.dropped);
    // Two are too many: "1" and "10" come first as text.
    assert_eq!(kept.map(|executor| executor.id.as_str()).collect::<Vec<_>>(), ["2"]);
}

#[test]
fn saving_a_dropped_entry_again_drops_nothing() {
    let mut lines = vec![app_start(), executor_added("1"), executor_added("2")];
    lines.push(stage_start(0, ""));
    for id in ["1", "2"] {
        lines.push(format!(
            r#"{{"Event":"SparkListenerExecutorRemoved","Timestamp":2000000000000,"Executor ID":"{id}","Removed Reason":"idle"}}"#
        ));
    }
    // "1" was dropped. A new peak brings it back, and Spark only checks its limits when it
    // saves an entry for the first time.
    lines.push(
        r#"{"Event":"SparkListenerStageExecutorMetrics","Executor ID":"1","Stage ID":0,"Stage Attempt ID":0,"Executor Metrics":{"JVMHeapMemory":5}}"#
            .to_owned(),
    );
    let history = limited(&lines, Limits { dead_executors: 1, ..Limits::default() });
    let executors: Executors = history.message(BlockKind::Executors);
    assert!(executors.executors.iter().all(|executor| !executor.dropped));
}
