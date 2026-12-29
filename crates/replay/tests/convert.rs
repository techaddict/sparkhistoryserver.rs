mod common;
use common::*;
use prost::Message;
use shs_format::columns::{ERROR, METRICS, STATUS, TASK_ID, metric};
use shs_format::container::{BlockKind, Reader, progress_id};
use shs_format::proto::{
    App, Executors, Jobs, RddGraph, SharedBlock, Stages, StreamingProgress, StreamingQueries,
    StreamingQuery,
};
use shs_replay::convert::{Stats, convert};
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;
use std::fs;
use std::time::{Duration, SystemTime};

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
    let stats =
        convert(&EventLog::find(&log).unwrap(), &dir.path().join("out"), &Limits::default())
            .unwrap();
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
    convert(&EventLog::find(&log).unwrap(), &dir.path().join("out"), &Limits::default()).unwrap();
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
        let error = format!(
            "{:#}",
            convert(&EventLog::find(&log).unwrap(), &dir.path().join("out"), &Limits::default())
                .unwrap_err()
        );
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

fn rolling(status: &str, files: &[&str]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("eventlog_v2_app");
    fs::create_dir(&log).unwrap();
    fs::write(log.join(status), "").unwrap();
    for (position, text) in files.iter().enumerate() {
        fs::write(log.join(format!("events_{}_app", position + 1)), text).unwrap();
    }
    dir
}

fn convert_rolling(dir: &tempfile::TempDir) -> anyhow::Result<Stats> {
    let log = EventLog::find(&dir.path().join("eventlog_v2_app")).unwrap();
    convert(&log, &dir.path().join("out"), &Limits::default())
}

#[test]
fn a_bad_line_is_named_by_file_and_number() {
    // The bad lines are over 4 MB into the file, so the count must carry over between chunks.
    let good = app_end() + "\n";
    let text = format!("{}no event\n{good}", good.repeat(100_000));
    let error = convert_rolling(&rolling("appstatus_app", &[&good, &text])).unwrap_err();
    assert!(format!("{error:#}").contains("events_2_app, line 100001:"), "{error:#}");
}

#[test]
fn stops_at_an_event_that_lacks_a_field() {
    let start = app_start() + "\n";
    let bad = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":"x"}"#;
    let files = [&start, &format!("{start}{bad}\n{}", app_end()), &app_end()];
    let dir = rolling("appstatus_app", &files.map(|text| text.as_str()));
    let stats = convert_rolling(&dir).unwrap();
    let stopped = stats.stopped.unwrap();
    assert!(stopped.contains("events_2_app, line 2:"), "{stopped}");
    assert_eq!(stats.events, 2);
}

/// Spark's list of applications comes from a pass of its own, which such an event does not stop.
#[test]
fn a_stopped_replay_still_gives_the_end_of_the_application() {
    let start = app_start() + "\n";
    let no_field = r#"{"Event":"SparkListenerUnpersistRDD"}"#;
    let bad_end = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":"x"}"#;
    let (end, long) = (app_end(), format!("{}\n", job_end(0)).repeat(20_000));
    let stopped = format!("{start}{no_field}\nnot an event\n{end}\n");
    let bad = format!("{start}{bad_end}\n");
    let running = format!("{{\"Event\":\"SparkListenerEnvironmentUpdate\"}}\n{stopped}");
    for (status, files, ended) in [
        ("appstatus_app", vec![&stopped[..]], true),
        ("appstatus_app", vec![&stopped, "\n"], true), // not in the last file
        ("appstatus_app", vec![&bad, &end], true),
        ("appstatus_app", vec![&format!("{bad}{end}")], false),
        ("appstatus_app", vec![&format!("{bad}{long}{end}")], true), // far behind the bad event
        ("appstatus_app", vec![&format!("{start}{no_field}\n")], false),
        // Of a log in progress, Spark reads only the environment and the start.
        ("appstatus_app.inprogress", vec![&running], false),
    ] {
        let dir = rolling(status, &files);
        assert!(convert_rolling(&dir).unwrap().stopped.is_some());
        let reader = Reader::open(&dir.path().join("out")).unwrap();
        let app: App = reader.message(BlockKind::App, 0, 0).unwrap().unwrap();
        let expected = if ended { (true, 40, 39, true) } else { (false, -1, 0, false) };
        let found = (app.completed, app.end_time, app.duration, app.end_not_replayed);
        assert_eq!(found, expected, "{status} {}", &files[0][..files[0].len().min(300)]);
    }
}

/// For its list, Spark stops reading a log in progress once it has the start and the environment.
#[test]
fn a_log_in_progress_is_listed_as_running_although_the_application_ended() {
    let environment = r#"{"Event":"SparkListenerEnvironmentUpdate","JVM Information":{},"Spark Properties":{},"System Properties":{},"Classpath Entries":{}}"#;
    let (start, end) = (app_start(), app_end().replace('}', r#","ExitCode":3}"#));
    let usual = [&start[..], environment, &end].join("\n");
    let late = [&start[..], &end, environment].join("\n");
    for (status, text, listed) in [
        ("appstatus_app", &usual, true),
        ("appstatus_app.inprogress", &usual, false),
        ("appstatus_app.inprogress", &late, true),
    ] {
        let dir = rolling(status, &[text]);
        // An hour old, so that its time can't be taken for the time of the conversion.
        let written = SystemTime::now() - Duration::from_secs(3600);
        let file = dir.path().join("eventlog_v2_app/events_1_app");
        fs::File::options().append(true).open(file).unwrap().set_modified(written).unwrap();
        convert_rolling(&dir).unwrap();
        let reader = Reader::open(&dir.path().join("out")).unwrap();
        let app: App = reader.message(BlockKind::App, 0, 0).unwrap().unwrap();
        let found = (app.completed, app.end_time, app.duration, app.exit_code);
        let expected = if listed { (true, 40, 39, Some(3)) } else { (false, -1, 0, None) };
        assert_eq!(found, expected, "{status} {text}");
        assert_eq!(app.unlisted_end_time, (!listed).then_some(40));
        assert_eq!(app.last_updated == app.log_modified, listed);
    }
}

#[test]
fn an_ignored_event_must_be_json_too() {
    for name in ["SparkListenerTaskGettingResult", "org.example.New"] {
        let good = format!("{}\n{{\"Event\":\"{name}\",\"x\":[1]}}", app_start());
        let cut = &good[..good.len() - 2];
        for (status, text, fits) in [
            ("appstatus_app", good.clone(), true),
            ("appstatus_app", format!("{good} more"), true), // Spark's parser stops at the end too
            ("appstatus_app", cut.to_owned(), false),
            ("appstatus_app.inprogress", cut.to_owned(), true),
            ("appstatus_app.inprogress", format!("{cut}\n{}", app_end()), false),
        ] {
            let result = convert_rolling(&rolling(status, &[&text]));
            assert_eq!(result.is_ok(), fits, "{status} {text}: {result:?}");
        }
    }
}

#[test]
fn half_a_line_may_end_a_file_of_an_application_that_did_not_end() {
    let (start, end) = (app_start() + "\n", app_end());
    // Both the first and the last file are cut off, the last one inside a character.
    let files = [format!("{start}{{\"Event\":"), format!("{end}\n{{\"Event\":\"é")];
    let files = [files[0].as_bytes(), &files[1].as_bytes()[..files[1].len() - 1]];
    for (status, fits) in [("appstatus_app.inprogress", true), ("appstatus_app", false)] {
        let dir = rolling(status, &["", ""]);
        for (position, text) in files.iter().enumerate() {
            let name = format!("eventlog_v2_app/events_{}_app", position + 1);
            fs::write(dir.path().join(name), text).unwrap();
        }
        assert_eq!(convert_rolling(&dir).ok().map(|stats| stats.events), fits.then_some(2));
    }
    // The same line is an error when more follows.
    let text = format!("{start}{{\"Event\":\n{end}");
    assert!(convert_rolling(&rolling("appstatus_app.inprogress", &[&text])).is_err());
}

#[test]
fn a_log_without_an_application_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    fs::write(&log, app_end()).unwrap();
    let error =
        convert(&EventLog::find(&log).unwrap(), &dir.path().join("out"), &Limits::default())
            .unwrap_err()
            .to_string();
    assert!(error.contains("no application start"), "{error}");
}

/// A job whose only stage has one RDD for each of `scopes`. Each scope is a list of IDs, the
/// outermost first.
fn job_with_scopes(id: u32, scopes: impl Iterator<Item = std::ops::Range<u32>>) -> String {
    let rdds = scopes.enumerate().map(|(rdd, ids)| {
        let scope = ids.fold("null".to_string(), |around, id| {
            format!(r#"{{"id":"{id}","name":"map","parent":{around}}}"#)
        });
        format!(
            r#"{{"RDD ID":{rdd},"Name":"numbers","Number of Partitions":3,"Scope":{scope:?},"Storage Level":{{"Use Disk":false,"Use Memory":false,"Deserialized":false,"Replication":1}}}}"#
        )
    });
    let rdds = format!(r#""Stage ID":{id},"RDD Info":[{}],"#, rdds.collect::<Vec<_>>().join(","));
    job_start(id, &[id]).replacen(&format!(r#""Stage ID":{id},"#), &rdds, 1)
}

/// How deep the RDDs of the stage's graph are.
fn depths(history: &History, stage: i32) -> Vec<usize> {
    let block = history.reader.message(BlockKind::RddGraph, stage as u64, 0).unwrap();
    let block: SharedBlock = block.unwrap();
    let graph = RddGraph::decode(&block.messages[&stage.into()][..]).unwrap();
    let mut depths: Vec<usize> = Vec::new();
    for cluster in &graph.clusters {
        depths.push(depths.get(cluster.parent as usize).map_or(0, |parent| parent + 1));
    }
    let nodes = graph.clusters.iter().zip(depths);
    nodes.flat_map(|(cluster, depth)| cluster.nodes.iter().map(move |_| depth)).collect()
}

#[test]
fn keeps_graphs_with_many_levels() {
    let chain = (0..30_000).map(|id| id..id + 2);
    let history = history(&[
        app_start(),
        job_with_scopes(0, std::iter::once(0..1000)),
        // Large enough to end a block.
        job_with_scopes(1, chain),
        job_with_scopes(2, std::iter::once(0..2)),
    ]);
    assert_eq!(depths(&history, 0), [1000]);
    assert_eq!(depths(&history, 1), (2..30_002).collect::<Vec<_>>());
    assert_eq!(depths(&history, 2), [2]);
}

#[test]
fn ignores_text_after_a_scope() {
    let job =
        job_with_scopes(0, std::iter::once(0..2)).replace(r#"","Storage"#, r#" more","Storage"#);
    assert!(job.contains("} more"));
    assert_eq!(depths(&history(&[app_start(), job]), 0), [2]);
}

/// Why the log was not read to its end.
fn stopped(line: String) -> Option<String> {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app-1");
    fs::write(&log, [app_start(), line, app_end()].join("\n")).unwrap();
    convert(&EventLog::find(&log).unwrap(), dir.path(), &Limits::default()).unwrap().stopped
}

#[test]
fn stops_at_more_scopes_than_spark_can_read() {
    let stopped = stopped(job_with_scopes(0, std::iter::once(0..1001))).unwrap();
    assert!(stopped.contains("line 2: too many levels"), "{stopped}");
}

#[test]
fn stops_at_a_deeper_plan_than_spark_can_read() {
    // Brackets in a text don't count, also after an escaped quote.
    let text = r#"\"[{"#.repeat(1000);
    let start = |nodes: usize| {
        let around = r#"{"nodeName":"Exchange","simpleString":"x","children":["#.repeat(nodes - 1);
        let plan = format!(
            r#"{around}{{"nodeName":"Scan","simpleString":"{text}"}}{}"#,
            "]}".repeat(nodes - 1)
        );
        format!(
            r#"{{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart","executionId":0,"sparkPlanInfo":{plan},"time":5}}"#
        )
    };
    // Each node is a list and an object, and the innermost has no list here.
    assert_eq!(stopped(start(500)), None);
    for nodes in [501, 20_000] {
        let stopped = stopped(start(nodes)).unwrap();
        assert!(stopped.contains("line 2: too many levels"), "{stopped}");
    }
}

fn streaming(event: &str, fields: &str) -> String {
    let class = "org.apache.spark.sql.streaming.StreamingQueryListener$";
    format!(r#"{{"Event":"{class}{event}",{fields}}}"#)
}

fn report_counts(history: &History, query: &StreamingQuery) -> Vec<usize> {
    let ids: Vec<_> =
        (0..query.report_blocks).map(|block| progress_id(query.number, block)).collect();
    let mut counts = vec![0; ids.len()];
    let count = |at: usize, block: StreamingProgress| {
        counts[at] = block.reports.len();
        Ok(())
    };
    history.reader.shared(BlockKind::StreamingProgress, &ids, count).unwrap();
    counts
}

#[test]
fn keeps_every_report_of_a_streaming_query() {
    let started = r#""id":"q","runId":"r","name":null,"timestamp":"2026-12-24T19:56:34.683Z""#;
    let mut lines = vec![app_start(), streaming("QueryStartedEvent", started)];
    let report = r#""progress":{"runId":"r","batchId":1}"#;
    lines.extend((0..201).map(|_| streaming("QueryProgressEvent", report)));
    lines.push(app_end());
    let history = history(&lines);
    let queries: StreamingQueries = history.message(BlockKind::StreamingQueries);
    let query = &queries.queries[0];
    assert_eq!((query.start_time, query.reports), (1_798_142_194_683, 201));
    assert_eq!(report_counts(&history, query), [200, 1]);
}

#[test]
fn a_streaming_query_can_start_again_with_the_same_run_id() {
    let started = |id: &str, run: &str, second: u32| {
        let fields = format!(
            r#""id":"{id}","runId":"{run}","name":"{id}","timestamp":"2026-12-24T19:56:{second}.683Z""#
        );
        streaming("QueryStartedEvent", &fields)
    };
    let report = streaming("QueryProgressEvent", r#""progress":{"runId":"r","batchId":1}"#);
    let ended = |run: &str| {
        streaming("QueryTerminatedEvent", &format!(r#""runId":"{run}","exception":"failed""#))
    };
    let lines = [
        app_start(),
        started("a", "r", 34),
        report.clone(),
        ended("r"),
        started("other", "s", 34),
        ended("s"), // drops the first
        started("b", "r", 35),
        report,
        app_end(),
    ];
    let history = limited(&lines, Limits { streaming_queries: 1, ..Limits::default() });
    let queries: StreamingQueries = history.message(BlockKind::StreamingQueries);
    let query = &queries.queries[0];
    assert_eq!((query.id.as_str(), query.name.as_deref()), ("b", Some("b")));
    assert_eq!((query.start_time, query.number), (1_798_142_195_683, 0));
    assert_eq!((query.active, &query.exception, query.dropped), (true, &None, false));
    assert_eq!(report_counts(&history, query), [1, 1]);
    assert!(!queries.queries[1].dropped);
}

/// Spark 4.4 does not show such a query, but reads on.
#[test]
fn reads_past_a_streaming_query_of_spark_2() {
    let lines = [
        streaming("QueryStartedEvent", r#""id":"q","runId":"r","name":"old""#),
        streaming("QueryProgressEvent", r#""progress":{"runId":"r","batchId":0}"#),
        streaming("QueryTerminatedEvent", r#""id":"q","runId":"r","exception":null"#),
    ];
    assert_eq!(stopped(lines.join("\n")), None);
}

/// Events of Spark 2.0 have a `queryStatus` and no IDs. Spark 4.4 does not show such a query either.
#[test]
fn reads_past_a_streaming_query_of_spark_2_0() {
    let status =
        r#""queryStatus":{"name":"q","id":0,"timestamp":1480000000000,"sourceStatuses":[]}"#;
    let lines = [
        app_start(),
        streaming("QueryStartedEvent", status),
        streaming("QueryProgressEvent", status),
        streaming("QueryTerminatedEvent", &format!(r#"{status},"exception":null"#)),
        job_start(0, &[]),
        job_end(0),
        app_end(),
    ];
    assert_eq!(stopped(lines.join("\n")), None);
    let jobs: Jobs = history(&lines).message(BlockKind::Jobs);
    assert_eq!(jobs.jobs[0].status, "SUCCEEDED");
}

#[test]
fn a_streaming_query_needs_no_id_but_a_run_id() {
    let time = r#""timestamp":"2026-12-24T19:56:34.683Z""#;
    let lines = [
        app_start(),
        streaming("QueryStartedEvent", &format!(r#""runId":"r",{time}"#)),
        streaming("QueryStartedEvent", &format!(r#""id":"q",{time}"#)),
        streaming("QueryProgressEvent", r#""progress":{"batchId":1}"#),
        streaming("QueryProgressEvent", r#""progress":null"#),
        app_end(),
    ];
    assert_eq!(stopped(lines.join("\n")), None);
    let queries: StreamingQueries = history(&lines).message(BlockKind::StreamingQueries);
    let queries: Vec<_> = queries.queries.iter().map(|q| (&*q.id, &*q.run_id, q.reports)).collect();
    assert_eq!(queries, [("", "r", 0)]);
}

/// Spark reads one JSON value from a line, and nothing after it.
#[test]
fn ignores_text_after_an_event() {
    let plan = r#"{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart","executionId":1,"sparkPlanInfo":{"nodeName":"n"},"time":1}"#;
    let name_last =
        r#"{"Job ID":1,"Stage IDs":[],"Stage Infos":[],"Event":"SparkListenerJobStart"}"#;
    let mut lines = vec![app_start(), job_start(0, &[]), job_end(0)];
    lines.extend([plan.into(), name_last.into(), app_end()]);
    for text in ["}", " garbage", "\0\0", r#"{"Event":"SparkListenerJobEnd"}"#] {
        let lines: Vec<_> = lines.iter().map(|line| format!("{line}{text}")).collect();
        assert_eq!(stopped(lines.join("\n")), None, "{text}");
        let jobs: Jobs = history(&lines).message(BlockKind::Jobs);
        assert_eq!(jobs.jobs.len(), 2);
        assert_eq!(jobs.jobs[0].status, "SUCCEEDED");
    }
}

/// The time grew with the square of their number.
#[test]
fn reads_many_attributes_quickly() {
    let attributes: Vec<String> = (0..200_000).map(|id| format!(r#""{id}":"a""#)).collect();
    let attributes = format!(r#"{{{},"7":"b"}}"#, attributes.join(","));
    let executor =
        executor_added("1").replace(r#""Log Urls":{}"#, &format!(r#""Attributes":{attributes}"#));
    let start = std::time::Instant::now();
    let executors: Executors = history(&[app_start(), executor]).message(BlockKind::Executors);
    assert!(start.elapsed().as_secs() < 10, "{:?}", start.elapsed());
    let attributes = &executors.executors[0].attributes;
    assert_eq!(attributes.len(), 200_000);
    assert_eq!(attributes.iter().find(|entry| entry.key == "7").unwrap().value, "b");
}

/// Spark finds a running task by its ID alone.
#[test]
fn a_task_can_end_in_another_stage_than_it_started_in() {
    let mut lines =
        vec![app_start(), job_start(0, &[0, 1]), stage_start(0, ""), stage_start(1, "")];
    lines.extend([task_start(0, 0), task_start(1, 1), task_end(1, 0), task_end(1, 1)]);
    lines.extend([stage_end(0), stage_end(1), job_end(0), app_end()]);
    let history = history(&lines);
    for (stage, task) in [(0, 0), (1, 1)] {
        let block = history.tasks(stage, 0);
        assert_eq!(block.ints(TASK_ID).unwrap(), [task]);
        assert_eq!(text(&block, STATUS), ["SUCCESS"]);
        assert_eq!(block.ints(GC_TIME).unwrap(), [task + 7]);
    }
    // The stage counts by the event.
    let stages: Stages = history.message(BlockKind::Stages);
    let counts = stages.stages.iter().map(|one| (one.num_active_tasks, one.num_complete_tasks));
    assert_eq!(counts.collect::<Vec<_>>(), [(1, 0), (-1, 2)]);
}
