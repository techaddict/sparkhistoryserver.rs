mod common;
use common::*;
use shs_format::columns::{ERROR, METRICS, STATUS, TASK_ID, metric};
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::{App, Jobs, Stages};
use shs_replay::convert::convert;
use std::fs;

const GC_TIME: u32 = METRICS + metric::GC_TIME as u32;

fn lines() -> Vec<String> {
    vec![
        r#"{"Event":"SparkListenerLogStart","Spark Version":"4.3.0"}"#.into(),
        app_start(),
        job_start(0, &[0]),
        stage_start(0, ""),
        task_start(0, 0),
        task_start(0, 1),
        task_start(0, 2),
        task_end(0, 2),
        task_end_with(0, 0, r#"{"Reason":"TaskResultLost"}"#),
        stage_end(0),
        r#"{"Event":"org.example.SomethingNew","x":1}"#.into(),
        task_end(0, 1), // ends after its stage
        job_end(0),
        app_end(),
    ]
}

fn check(history: &History) {
    let app: App = history.message(BlockKind::App);
    assert_eq!((app.id.as_str(), app.end_time, app.completed), ("app-1", 40, true));
    let jobs: Jobs = history.message(BlockKind::Jobs);
    let job = &jobs.jobs[0];
    assert_eq!((job.status.as_str(), job.stage_ids.as_slice()), ("SUCCEEDED", &[0][..]));
    assert_eq!((job.num_completed_tasks, job.num_failed_tasks), (2, 1));
    let stages: Stages = history.message(BlockKind::Stages);
    let stage = &stages.stages[0];
    assert_eq!((stage.num_complete_tasks, stage.num_failed_tasks), (2, 1));
    assert_eq!((stage.submission_time, stage.completion_time), (Some(5), Some(30)));

    let block = history.tasks(0, 0);
    assert_eq!(block.ints(TASK_ID).unwrap(), [0, 1, 2]);
    assert_eq!(block.ints(GC_TIME).unwrap(), [7, 8, 9]);
    assert_eq!(block.ints(METRICS + metric::READ_RECORDS as u32).unwrap(), [3; 3]);
    assert_eq!(text(&block, STATUS), ["FAILED", "SUCCESS", "SUCCESS"]);
    assert_eq!(text(&block, ERROR)[0], "TaskResultLost (result lost from block manager)");
}

#[test]
fn converts_a_single_plain_file() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    fs::write(&log, lines().join("\n")).unwrap(); // no newline at the end
    let stats = convert(&log, &dir.path().join("out")).unwrap();
    assert_eq!((stats.events, stats.tasks), (13, 3));
    check(&history(&lines()));
}

#[test]
fn converts_a_rolling_zstd_log_in_number_order() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("eventlog_v2_app-1");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("appstatus_app-1"), "").unwrap();
    let lines = lines();
    for (number, part) in [(9, &lines[..5]), (10, &lines[5..])] {
        let text = part.join("\n") + "\n";
        let packed = zstd::encode_all(text.as_bytes(), 1).unwrap();
        fs::write(log.join(format!("events_{number}_app-1.zstd")), packed).unwrap();
    }
    convert(&log, &dir.path().join("out")).unwrap();
    let reader = Reader::open(&dir.path().join("out")).unwrap();
    check(&History::new(dir, reader));
}

#[test]
fn bad_input_is_an_error_and_leaves_no_file() {
    let cut_off = "{\"Event\":\"SparkListenerTaskEnd\",\"Stage ID\":";
    for bad in [cut_off.as_bytes(), b"not an event", b"{\"Event\":\"\xff\"}"] {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("app-1");
        let text = [app_start().as_bytes(), bad, app_end().as_bytes()].join(&b'\n');
        fs::write(&log, text).unwrap();
        let error = format!("{:#}", convert(&log, &dir.path().join("out")).unwrap_err());
        assert!(error.contains("app-1, line 2:"), "{error}");
        assert!(Reader::open(&dir.path().join("out")).is_err());
    }
}

#[test]
fn events_with_other_spacing_are_read() {
    let spaced: Vec<_> =
        lines().iter().map(|l| l.replacen("{\"Event\":", "{ \"Event\" : ", 1)).collect();
    check(&history(&spaced));
}

#[test]
fn a_bad_line_is_named_by_file_and_number() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("eventlog_v2_app");
    fs::create_dir(&log).unwrap();
    let good = app_end();
    fs::write(log.join("events_1_app"), format!("{good}\n")).unwrap();
    // The bad lines are over 4 MB into the file, so the count must carry over between chunks.
    let bad = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":"x"}"#;
    let text = format!("{}\n{bad}\n{bad}\n", format!("{good}\n").repeat(100_000));
    fs::write(log.join("events_2_app"), text).unwrap();
    let error = format!("{:#}", convert(&log, &dir.path().join("out")).unwrap_err());
    assert!(error.contains("events_2_app, line 100002:"), "{error}");
}

#[test]
fn a_log_without_an_application_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    fs::write(&log, app_end()).unwrap();
    let error = convert(&log, &dir.path().join("out")).unwrap_err().to_string();
    assert!(error.contains("no application start"), "{error}");
}
