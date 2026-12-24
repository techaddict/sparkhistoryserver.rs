use prost::Message;
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::Summary;
use shs_format::tasks::{Column, TaskBlock};
use shs_replay::{columns, convert::convert};
use std::fs;
use std::path::Path;

fn task_end(id: u64, gc: u64, failed: bool) -> String {
    format!(
        r#"{{"Event":"SparkListenerTaskEnd","Stage ID":0,"Stage Attempt ID":0,"Task Type":"ResultTask","Task Info":{{"Task ID":{id},"Index":{id},"Attempt":0,"Launch Time":10,"Executor ID":"1","Host":"h","Locality":"ANY","Speculative":false,"Getting Result Time":0,"Finish Time":20,"Failed":{failed},"Killed":false,"Accumulables":[]}},"Task Metrics":{{"JVM GC Time":{gc},"Shuffle Read Metrics":{{"Total Records Read":3}}}}}}"#
    )
}

fn lines() -> Vec<String> {
    let stage = |event: &str, end: &str| {
        format!(
            r#"{{"Event":"{event}","Stage Info":{{"Stage ID":0,"Stage Attempt ID":0,"Stage Name":"count","Number of Tasks":3,"Submission Time":5{end}}}}}"#
        )
    };
    let start = |id: u64| {
        format!(
            r#"{{"Event":"SparkListenerTaskStart","Stage ID":0,"Stage Attempt ID":0,"Task Info":{{"Task ID":{id}}}}}"#
        )
    };
    vec![
        r#"{"Event":"SparkListenerLogStart","Spark Version":"4.3.0"}"#.into(),
        r#"{"Event":"SparkListenerApplicationStart","App Name":"demo","App ID":"app-1","Timestamp":1,"User":"u"}"#.into(),
        r#"{"Event":"SparkListenerJobStart","Job ID":0,"Submission Time":4,"Stage Infos":[],"Stage IDs":[0]}"#.into(),
        stage("SparkListenerStageSubmitted", ""),
        start(0),
        start(1),
        start(2),
        task_end(2, 7, false),
        task_end(0, 9, true),
        stage("SparkListenerStageCompleted", r#","Completion Time":30"#),
        r#"{"Event":"org.example.SomethingNew","x":1}"#.into(),
        task_end(1, 7, false), // ends after its stage
        r#"{"Event":"SparkListenerJobEnd","Job ID":0,"Completion Time":31,"Job Result":{"Result":"JobSucceeded"}}"#.into(),
        r#"{"Event":"SparkListenerApplicationEnd","Timestamp":40}"#.into(),
    ]
}

fn check(out: &Path) {
    let reader = Reader::open(out).unwrap();
    let summary = reader.read(BlockKind::Summary, 0, 0).unwrap().unwrap();
    let summary = Summary::decode(summary.as_slice()).unwrap();
    assert_eq!((summary.app_id.as_str(), summary.ended_ms), ("app-1", Some(40)));
    assert_eq!(summary.jobs[0].stage_ids, [0]);
    assert_eq!(summary.jobs.len(), 1);
    let job = &summary.jobs[0];
    assert_eq!((job.submitted_ms, job.completed_ms, job.succeeded), (Some(4), Some(31), true));
    let stage = &summary.stages[0];
    assert_eq!(stage.submitted_ms, Some(5));
    assert_eq!((stage.completed_tasks, stage.failed_tasks, stage.completed_ms), (2, 1, Some(30)));

    let block = TaskBlock::parse(reader.read(BlockKind::Tasks, 0, 0).unwrap().unwrap()).unwrap();
    assert_eq!(block.column(columns::TASK_ID).unwrap(), Column::Int(vec![0, 1, 2]));
    assert_eq!(block.column(columns::GC_TIME).unwrap(), Column::Int(vec![9, 7, 7]));
    assert_eq!(block.column(4).unwrap(), Column::Int(vec![-1; 3])); // no Partition ID in the log
    assert_eq!(block.column(40).unwrap(), Column::Int(vec![3; 3]));
    assert_eq!(block.page(columns::GC_TIME, columns::TASK_ID, false, 0, 2).unwrap(), [1, 2]);
}

#[test]
fn converts_a_single_plain_file() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    fs::write(&log, lines().join("\n")).unwrap(); // no newline at the end
    let stats = convert(&log, &dir.path().join("out")).unwrap();
    assert_eq!((stats.events, stats.tasks), (13, 3));
    check(&dir.path().join("out"));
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
    check(&dir.path().join("out"));
}

#[test]
fn bad_input_is_an_error_and_leaves_no_file() {
    let good = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":40}"#;
    for bad in ["{\"Event\":\"SparkListenerTaskEnd\",\"Stage ID\":", "not an event"] {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("app-1");
        fs::write(&log, format!("{bad}\n{good}\n")).unwrap();
        assert!(convert(&log, &dir.path().join("out")).is_err(), "{bad}");
        assert!(Reader::open(&dir.path().join("out")).is_err());
    }
}

#[test]
fn events_with_other_spacing_are_read() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    let spaced: Vec<_> =
        lines().iter().map(|l| l.replacen("{\"Event\":", "{ \"Event\" : ", 1)).collect();
    fs::write(&log, spaced.join("\n")).unwrap();
    convert(&log, &dir.path().join("out")).unwrap();
    check(&dir.path().join("out"));
}

#[test]
fn ends_without_a_start_are_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    let mut lines = lines();
    lines.insert(7, task_end(8, 1, false)); // while the stage is open
    let after_stage = lines.len() - 2;
    lines.insert(after_stage, task_end(9, 1, false)); // after the stage was written
    lines.push(r#"{"Event":"SparkListenerJobEnd","Job ID":7,"Completion Time":9,"Job Result":{"Result":"JobSucceeded"}}"#.into());
    fs::write(&log, lines.join("\n")).unwrap();
    let stats = convert(&log, &dir.path().join("out")).unwrap();
    assert_eq!(stats.tasks, 3);
    check(&dir.path().join("out"));
}

#[test]
fn a_bad_line_is_named_by_file_and_number() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("eventlog_v2_app");
    fs::create_dir(&log).unwrap();
    let good = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":40}"#;
    fs::write(log.join("events_1_app"), format!("{good}\n")).unwrap();
    // The bad lines are over 4 MB into the file, so the count must carry over between chunks.
    let bad = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":"x"}"#;
    let text = format!("{}\n{bad}\n{bad}\n", format!("{good}\n").repeat(100_000));
    fs::write(log.join("events_2_app"), text).unwrap();
    let error = format!("{:#}", convert(&log, &dir.path().join("out")).unwrap_err());
    assert!(error.contains("events_2_app, line 100002:"), "{error}");
}
