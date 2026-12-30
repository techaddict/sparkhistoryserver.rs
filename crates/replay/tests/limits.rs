mod common;
use common::*;
use shs_format::columns::{DROPPED, TASK_ID};
use shs_format::container::BlockKind;
use shs_format::proto::{App, Executors, Jobs, StageDetail, Stages};
use shs_replay::count::in_file;
use shs_replay::limits::Limits;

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

/// As Spark, which has a limit also when the setting asks for none.
#[test]
fn reads_how_long_a_line_can_be() {
    let limit = |value: &str| {
        let text = format!("spark.history.fs.eventLog.maxLineLength {value}");
        Limits::from_properties(&text).map(|limits| limits.max_line)
    };
    let most = 512 << 20;
    assert_eq!(Limits::from_properties("").unwrap().max_line, 256 << 20);
    for (value, expected) in
        [("300m", 300 << 20), ("100", 100), ("512m", most), ("2g", most), ("0", most), ("-1", most)]
    {
        assert_eq!(limit(value).unwrap(), expected, "{value}");
    }
    assert!(limit("long").unwrap_err().to_string().contains("maxLineLength"));
}

#[test]
fn a_longer_line_is_left_out() {
    let long = job_start(7, &(0..100).collect::<Vec<_>>());
    let lines = [app_start(), job_start(0, &[]), long.clone(), format!("{long}\r"), app_end()];
    for (max_line, jobs) in [(long.len(), 2), (long.len() - 1, 1)] {
        let history = limited(&lines, Limits { max_line, ..Limits::default() });
        assert_eq!(history.all::<Jobs>(BlockKind::Jobs).jobs.len(), jobs);
        let app: App = history.message(BlockKind::App);
        let limit = app.limits["spark.history.fs.eventLog.maxLineLength"];
        assert_eq!((limit as usize, app.end_time), (max_line, 40));
    }
}

/// Spark takes any whole number. It then keeps no more than with 0.
#[test]
fn a_negative_limit_keeps_nothing_that_ended() {
    let names = ["ui.retainedJobs", "ui.retainedStages", "ui.retainedTasks"];
    let names = names.iter().chain(&["ui.retainedDeadExecutors", "ui.dagGraph.retainedRootRDDs"]);
    let text: String = names.map(|name| format!("spark.{name} -5\n")).collect();
    let limits = Limits::from_properties(&text).unwrap();
    assert_eq!(limits.by_name()["spark.ui.retainedJobs"], -5);
    let mut lines = vec![app_start(), executor_added("1"), job_start(0, &[0]), stage_start(0, "")];
    lines.extend([task_start(0, 0), task_end(0, 0), task_start(0, 1), task_end(0, 1)]);
    let before_the_end = limited(&lines, limits.clone()).tasks(0, 0);
    // A task counts from its start, and is saved at its end.
    assert_eq!(before_the_end.ints(DROPPED).unwrap(), [1, 0]);
    lines.extend([stage_end(0), job_end(0)]);
    lines.push(
        r#"{"Event":"SparkListenerExecutorRemoved","Timestamp":9,"Executor ID":"1","Removed Reason":"idle"}"#
            .to_owned(),
    );
    let history = limited(&lines, limits);
    let jobs: Jobs = history.all(BlockKind::Jobs);
    let stages: Stages = history.all(BlockKind::Stages);
    let executors: Executors = history.message(BlockKind::Executors);
    assert!(jobs.jobs[0].dropped && stages.stages[0].dropped && executors.executors[0].dropped);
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
    let jobs: Jobs = history.all(BlockKind::Jobs);
    let dropped: Vec<_> = jobs.jobs.iter().map(|job| job.dropped).collect();
    assert_eq!(dropped, [true, true, false, false, false]);
    let stages: Stages = history.all(BlockKind::Stages);
    let kept = stages.stages.iter().filter(|stage| !stage.dropped).map(|stage| stage.stage_id);
    assert_eq!(kept.collect::<Vec<_>>(), [2, 3, 4]);
    let tasks: Vec<_> = stages.dropped_tasks.iter().map(|stage| stage.stage_id).collect();
    assert_eq!(tasks, [0, 1]);
    let app: App = history.message(BlockKind::App);
    assert_eq!(app.limits["spark.ui.retainedJobs"], 3);

    // What a page reads has only those that it shows.
    let (jobs, stages): (Jobs, Stages) =
        (history.message(BlockKind::Jobs), history.message(BlockKind::Stages));
    assert_eq!(jobs.jobs.iter().map(|job| job.job_id).collect::<Vec<_>>(), [2, 3, 4]);
    let shown: Vec<_> = stages.stages.iter().map(|stage| stage.stage_id).collect();
    assert_eq!((shown, stages.dropped_tasks.len()), (vec![2, 3, 4], 2));
    // The check before a log is deleted counts all of them.
    let counts = in_file(&history.reader).unwrap();
    assert_eq!((counts.jobs, counts.stages, counts.tasks), (5, 6, 5));
}

#[test]
fn a_later_attempt_does_not_bring_the_graph_back() {
    let dropped = |lines: &[String]| {
        let history = limited(lines, Limits { stages: 2, ..Limits::default() });
        let stages: Stages = history.all(BlockKind::Stages);
        let kept = stages.stages.iter().any(|stage| stage.stage_id == 0 && !stage.dropped);
        (kept, stages.dropped_graphs)
    };
    let mut lines = vec![app_start()];
    for id in 0..3 {
        lines.extend([job_start(id, &[id]), stage_start(id, ""), stage_end(id)]);
    }
    assert_eq!(dropped(&lines), (false, vec![0]));
    lines.push(stage_start(0, "").replace(r#""Stage Attempt ID":0"#, r#""Stage Attempt ID":1"#));
    assert_eq!(dropped(&lines), (true, vec![0]));
    // A job writes the graphs of all its stages.
    lines.push(job_start(3, &[0]));
    assert_eq!(dropped(&lines), (true, vec![]));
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

/// Spark saves the driver when the application starts with links to its logs. It is then one of the
/// saved executors, but still active, so that one removed executor is not over the limit.
#[test]
fn a_driver_with_logs_is_a_saved_executor() {
    let start = |more: &str| app_start().replace(r#""User":"u""#, &format!(r#""User":"u"{more}"#));
    let kept = |start: String| {
        let mut lines = vec![block_manager_added("driver", 0), start];
        for id in ["1", "2"] {
            lines.push(executor_added(id));
            lines.push(format!(
                r#"{{"Event":"SparkListenerExecutorRemoved","Timestamp":9,"Executor ID":"{id}","Removed Reason":"idle"}}"#
            ));
        }
        let history = limited(&lines, Limits { dead_executors: 1, ..Limits::default() });
        let executors: Executors = history.message(BlockKind::Executors);
        let kept = executors.executors.into_iter().filter(|executor| !executor.dropped);
        kept.map(|executor| executor.id).collect::<Vec<_>>()
    };
    assert_eq!(kept(start("")), ["1", "2", "driver"]);
    assert_eq!(kept(start(r#","Driver Logs":{"stdout":"http://x"}"#)), ["2", "driver"]);
}

/// Two of the 22 stages are dropped when the 21st is saved: those with the lowest IDs among the
/// saved ones. Stage 51 is saved last. Spark's listener drops the same two.
#[test]
fn skipped_stages_are_saved_in_the_order_of_sparks_map() {
    let ids: Vec<u32> = (50..72).collect();
    let lines = [app_start(), job_start(0, &ids), job_end(0)];
    let history = limited(&lines, Limits { stages: 20, ..Limits::default() });
    let stages: Stages = history.all(BlockKind::Stages);
    let dropped = stages.stages.iter().filter(|stage| stage.dropped).map(|stage| stage.stage_id);
    assert_eq!(dropped.collect::<Vec<_>>(), [50, 52]);
}

/// The executors and the number of speculative tasks of stage 0, which a later job shares.
fn shared_stage(lines: &[String]) -> (Vec<String>, i32) {
    let history = limited(lines, Limits { stages: 1, ..Limits::default() });
    let detail: StageDetail =
        history.reader.message(BlockKind::StageDetail, 0, 0).unwrap().unwrap();
    let tasks = detail.speculation.map_or(0, |speculation| speculation.num_tasks);
    (detail.executors.into_keys().collect(), tasks)
}

/// Spark deletes a dropped stage's executors, but not its speculation summary. The stage can be
/// dropped before or after another job starts it over.
#[test]
fn a_dropped_stage_comes_back_without_its_old_executors() {
    let speculative =
        |line: String| line.replace(r#""Speculative":false"#, r#""Speculative":true"#);
    let mut lines = vec![app_start(), job_start(0, &[0]), stage_start(0, "")];
    lines.extend([speculative(task_start(0, 0)), speculative(task_end(0, 0)), stage_end(0)]);
    let other = [stage_start(1, ""), stage_end(1)]; // one stage too many, so stage 0 goes
    let again = [job_start(1, &[0])];
    assert_eq!(shared_stage(&[&lines[..], &again].concat()), (vec!["1".to_owned()], 1));
    assert_eq!(shared_stage(&[&lines[..], &other, &again].concat()), (vec![], 1));
    assert_eq!(shared_stage(&[&lines[..], &again, &other].concat()), (vec![], 1));
}

/// Spark saves the executor of the last task after the stage, and so after it dropped the stage.
#[test]
fn the_last_executor_of_a_dropped_stage_stays() {
    let mut lines = vec![app_start(), stage_start(0, ""), task_start(0, 0), stage_end(0)];
    lines.extend([stage_start(1, ""), stage_end(1), task_end(0, 0), job_start(1, &[0])]);
    assert_eq!(shared_stage(&lines).0, ["1"]);
}
