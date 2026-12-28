//! Replay rules that neither Spark's saved answers nor its 4.3 server can show, or show only in
//! large logs.
mod common;
use common::*;
use shs_format::columns::{STATUS, TASK_ID};
use shs_format::container::BlockKind;
use shs_format::proto::{
    App, ExecutorSummary, Executors, Jobs, RddStorageInfo, Rdds, StageData, Stages,
};

fn executor(history: &History, id: &str) -> ExecutorSummary {
    let all: Executors = history.message(BlockKind::Executors);
    all.executors.into_iter().find(|executor| executor.id == id).unwrap()
}

fn stage(history: &History, id: i32) -> StageData {
    let all: Stages = history.message(BlockKind::Stages);
    all.stages.into_iter().find(|stage| stage.stage_id == id).unwrap()
}

fn rdd(history: &History, id: i32) -> RddStorageInfo {
    let mut found = Vec::new();
    let add = |_, rdd| {
        found.push(rdd);
        Ok(())
    };
    history.reader.shared(BlockKind::Rdd, &[id.into()], add).unwrap();
    found.remove(0)
}

#[test]
fn tasks_still_running_at_the_end_are_kept() {
    let lines = [app_start(), stage_start(0, ""), task_start(0, 5), task_start(0, 4)];
    let history = history(&lines);
    assert_eq!(stage(&history, 0).num_active_tasks, 2);
    assert_eq!(stage(&history, 0).status, "ACTIVE");
    let block = history.tasks(0, 0);
    assert_eq!(block.ints(TASK_ID).unwrap(), [4, 5]);
    assert_eq!(text(&block, STATUS), ["RUNNING", "RUNNING"]);
}

#[test]
fn tasks_that_start_after_their_stage_ended_are_merged_in() {
    let lines = [
        app_start(),
        stage_start(0, ""),
        task_start(0, 3),
        task_end(0, 3),
        stage_end(0),
        task_start(0, 1),
        task_end(0, 1),
    ];
    assert_eq!(history(&lines).tasks(0, 0).ints(TASK_ID).unwrap(), [1, 3]);
}

#[test]
fn an_end_without_a_start_counts_but_has_no_row() {
    let lines = [
        app_start(),
        stage_start(0, ""),
        task_start(0, 1),
        task_end(0, 1),
        task_end(0, 2),
        stage_end(0),
    ];
    let history = history(&lines);
    assert_eq!(history.tasks(0, 0).ints(TASK_ID).unwrap(), [1]);
    let stage = stage(&history, 0);
    assert_eq!((stage.num_complete_tasks, stage.jvm_gc_time), (2, 8));
}

#[test]
fn a_resubmitted_task_fails_once_and_ends_once() {
    let lines = [
        app_start(),
        executor_added("1"),
        stage_start(0, ""),
        task_start(0, 1),
        task_end(0, 1),
        task_end_with(0, 1, r#"{"Reason":"Resubmitted"}"#),
        stage_end(0),
    ];
    let history = history(&lines);
    let stage = stage(&history, 0);
    let counts = (stage.num_active_tasks, stage.num_complete_tasks, stage.num_failed_tasks);
    assert_eq!(counts, (0, 1, 1));
    assert_eq!(executor(&history, "1").total_duration, 10);
}

#[test]
fn stages_that_never_ran_are_skipped_when_the_job_ends() {
    let lines = [app_start(), job_start(0, &[0, 1]), stage_start(1, ""), stage_end(1), job_end(0)];
    let history = history(&lines);
    assert_eq!(stage(&history, 0).status, "SKIPPED");
    let jobs: Jobs = history.message(BlockKind::Jobs);
    let job = &jobs.jobs[0];
    assert_eq!((job.num_skipped_stages, job.num_skipped_tasks), (1, 3));
    assert_eq!(job.skipped_stages, [0]);
}

/// Spark 4.4 changed this: before, a removed block with its memory flag set was added once more.
#[test]
fn a_removed_block_gives_its_memory_back() {
    let lines = [
        app_start(),
        executor_added("1"),
        block_manager_added("1", 0),
        block_updated("1", "broadcast_0_piece0", 1, 70),
        block_updated("1", "broadcast_1_piece0", 1, 30),
        block_updated("1", "broadcast_0_piece0", 0, 70),
        block_updated("1", "test_block", 1, 5), // neither an RDD nor a broadcast
    ];
    let executor = executor(&history(&lines), "1");
    assert_eq!(executor.memory_used, 30);
    assert_eq!(executor.memory_metrics.unwrap().used_on_heap_storage_memory, 30);
}

/// Spark 4.4 also ignores the removal of a block that the executor never had.
#[test]
fn removing_an_unknown_rdd_block_changes_no_rdd() {
    let lines = [
        app_start(),
        executor_added("1"),
        executor_added("2"),
        block_manager_added("1", 0),
        block_manager_added("2", 0),
        caching_stage(0),
        block_updated("1", "rdd_0_0", 1, 50),
        block_updated("2", "rdd_0_0", 0, 50),
    ];
    let history = history(&lines);
    let rdds: Rdds = history.message(BlockKind::Rdds);
    let rdd = &rdds.rdds[0];
    assert_eq!((rdd.num_cached_partitions, rdd.memory_used), (1, 50));
    assert_eq!(executor(&history, "2").rdd_blocks, 0);
}

/// Another 4.4 change: the executor reports its blocks again, so they must not count twice.
#[test]
fn blocks_are_counted_anew_when_a_block_manager_registers_again() {
    let lines = [
        app_start(),
        executor_added("1"),
        block_manager_added("1", 0),
        caching_stage(0),
        block_updated("1", "rdd_0_0", 1, 50),
        block_updated("1", "rdd_0_1", 1, 20),
        block_manager_added("1", 0),
        block_updated("1", "rdd_0_0", 1, 50),
    ];
    let history = history(&lines);
    let executor = executor(&history, "1");
    assert_eq!((executor.rdd_blocks, executor.memory_used), (1, 50));
    let rdds: Rdds = history.message(BlockKind::Rdds);
    assert_eq!((rdds.rdds[0].num_cached_partitions, rdds.rdds[0].memory_used), (1, 50));
}

/// A block on two executors, and one of them is removed.
#[test]
fn a_removed_executor_takes_its_share_of_a_copied_block() {
    let removed = r#"{"Event":"SparkListenerExecutorRemoved","Timestamp":9,"Executor ID":"2","Removed Reason":"idle"}"#;
    let lines = [
        app_start(),
        executor_added("1"),
        executor_added("2"),
        block_manager_added("1", 0),
        block_manager_added("2", 0),
        caching_stage(0),
        block_updated("1", "rdd_0_0", 1, 50),
        block_updated("2", "rdd_0_0", 1, 50),
        removed.into(),
    ];
    let history = history(&lines);
    let rdd = rdd(&history, 0);
    assert_eq!((rdd.memory_used, rdd.partitions[0].executors.as_slice()), (50, &["1".into()][..]));
    let executor = executor(&history, "2");
    assert_eq!((executor.is_active, executor.remove_reason.as_deref()), (false, Some("idle")));
}

/// A block of one RDD shows the executor's free memory anew for all of them, but a broadcast block
/// does not.
#[test]
fn rdds_share_the_free_memory_of_an_executor() {
    let other = caching_stage(1).replace(r#""RDD ID":0"#, r#""RDD ID":1"#);
    let lines = [
        app_start(),
        executor_added("1"),
        block_manager_added("1", 9),
        caching_stage(0),
        other,
        block_updated("1", "rdd_0_0", 1, 50),
        block_updated("1", "broadcast_0_piece0", 1, 100),
        block_updated("1", "rdd_1_0", 1, 20),
        block_updated("1", "broadcast_1_piece0", 1, 300),
    ];
    let history = history(&lines);
    for (id, used) in [(0, 50), (1, 20)] {
        let share = &rdd(&history, id).data_distribution[0];
        assert_eq!((share.memory_used, share.memory_remaining), (used, 830));
        assert_eq!(share.on_heap_memory_used, Some(used));
        assert_eq!(share.on_heap_memory_remaining, Some(830));
        assert_eq!(share.off_heap_memory_remaining, Some(9));
    }
    let list: Rdds = history.message(BlockKind::Rdds);
    assert!(list.rdds.iter().all(|rdd| rdd.num_cached_partitions == 1));
    assert!(list.rdds.iter().all(|rdd| rdd.partitions.is_empty()));
    assert!(list.rdds.iter().all(|rdd| rdd.data_distribution.is_empty()));
}

#[test]
fn negative_memory_is_unknown_memory() {
    let added = |memory: &str| {
        let known = r#""Maximum Onheap Memory":1000"#;
        block_manager_added("1", 9).replace(known, &format!(r#""Maximum Onheap Memory":{memory}"#))
    };
    let known = |lines: &[String]| {
        let metrics = executor(&history(lines), "1").memory_metrics;
        metrics.map(|metrics| metrics.total_on_heap_storage_memory)
    };
    assert_eq!(known(&[app_start(), added("0")]), Some(0));
    assert_eq!(known(&[app_start(), added("-1")]), None);
    assert_eq!(known(&[app_start(), added("5"), added("-1")]), None);
    assert_eq!(known(&[app_start(), added("-1"), added("5")]), Some(5));
}

/// Spark 4.4: a driver has off-heap memory only in local mode, where it also has cores.
#[test]
fn only_a_driver_that_runs_tasks_has_off_heap_memory() {
    let off_heap = |lines: &[String]| {
        executor(&history(lines), "driver").memory_metrics.unwrap().total_off_heap_storage_memory
    };
    assert_eq!(off_heap(&[app_start(), block_manager_added("driver", 9)]), 0);
    let local = [app_start(), executor_added("driver"), block_manager_added("driver", 9)];
    assert_eq!(off_heap(&local), 9);
}

/// PySpark writes `null` for a vendor that was not given, and Spark ignores a profile's `cpus` that
/// makes no sense.
#[test]
fn an_odd_resource_profile_is_read_as_in_spark() {
    let environment = r#"{"Event":"SparkListenerEnvironmentUpdate","JVM Information":{},"Spark Properties":{"spark.task.cpus":"2"},"System Properties":{},"Classpath Entries":{}}"#;
    let profile = r#"{"Event":"SparkListenerResourceProfileAdded","Resource Profile Id":0,"Executor Resource Requests":{"gpu":{"Resource Name":"gpu","Amount":1,"Discovery Script":null,"Vendor":null}},"Task Resource Requests":{"cpus":{"Resource Name":"cpus","Amount":0}}}"#;
    let lines = [app_start(), environment.into(), profile.into(), executor_added("1")];
    assert_eq!(executor(&history(&lines), "1").max_tasks, 2);
}

/// A job that ended must not take part in a stage that starts later.
#[test]
fn only_running_jobs_count_a_new_stage() {
    let lines = [
        app_start(),
        job_start(0, &[0]),
        job_end(0),
        job_start(1, &[0]),
        stage_start(0, ""),
        task_start(0, 0),
        task_end(0, 0),
    ];
    let jobs: Jobs = history(&lines).message(BlockKind::Jobs);
    let tasks: Vec<_> = jobs.jobs.iter().map(|job| job.num_completed_tasks).collect();
    assert_eq!(tasks, [0, 1]);
}

#[test]
fn an_unfinished_application_was_updated_when_it_was_read() {
    let ended: App = history(&[app_start(), app_end()]).message(BlockKind::App);
    assert_eq!(ended.last_updated, ended.log_modified);
    let running: App = history(&[app_start()]).message(BlockKind::App);
    assert!(running.last_updated >= running.log_modified && !running.completed);
}

#[test]
fn rows_with_the_same_task_id_stay_in_their_order() {
    let mut lines = vec![app_start(), job_start(0, &[0]), stage_start(0, "")];
    for index in 0..100 {
        for line in [task_start(0, index), task_end(0, index)] {
            lines.push(line.replace(&format!(r#""Task ID":{index}"#), r#""Task ID":5"#));
        }
    }
    let indexes = history(&lines).tasks(0, 0).ints(shs_format::columns::INDEX).unwrap();
    assert_eq!(indexes, (0..100).collect::<Vec<_>>());
}
