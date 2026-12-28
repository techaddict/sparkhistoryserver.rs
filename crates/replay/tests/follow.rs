//! Events that come in while the application runs. The end result must be that of its event log.
mod common;
use common::*;
use shs_format::columns::DROPPED;
use shs_format::container::{BlockKind, Reader, task_part};
use shs_format::proto::{App, Jobs, Stages};
use shs_replay::follow::follow;
use shs_replay::limits::Limits;
use std::io::{PipeWriter, Write, pipe};
use std::path::{Path, PathBuf};
use std::thread::{JoinHandle, sleep};
use std::time::{Duration, Instant};

/// Follows what is written to the pipe. Returns the problems at the end.
fn start(dir: &Path, interval: Duration) -> (PipeWriter, JoinHandle<Vec<String>>) {
    start_with(dir, interval, Limits::default(), usize::MAX)
}

fn start_with(
    dir: &Path,
    interval: Duration,
    limits: Limits,
    memory: usize,
) -> (PipeWriter, JoinHandle<Vec<String>>) {
    let (input, output) = pipe().unwrap();
    let dir: PathBuf = dir.to_owned();
    let work = move || {
        let mut problems = Vec::new();
        let report = |problem: &str| problems.push(problem.to_owned());
        follow(input, &dir, &limits, interval, memory, report).unwrap();
        problems
    };
    (output, std::thread::spawn(work))
}

fn app(dir: &Path) -> Option<App> {
    Reader::open(dir).ok()?.message(BlockKind::App, 0, 0).unwrap()
}

fn events() -> Vec<String> {
    vec![
        app_start(),
        job_start(0, &[0]),
        stage_start(0, ""),
        task_start(0, 0),
        task_start(0, 1),
        task_end(0, 0),
        task_end(0, 1),
        stage_end(0),
        job_end(0),
        app_end(),
    ]
}

#[test]
fn the_file_has_the_same_as_that_of_the_event_log() {
    let dir = tempfile::tempdir().unwrap();
    let (mut output, work) = start(dir.path(), Duration::from_millis(1));
    let events = events();
    for part in (events.join("\n") + "\n").as_bytes().chunks(150) {
        output.write_all(part).unwrap(); // lines come in pieces
        sleep(Duration::from_millis(3));
    }
    writeln!(output, r#"{{"Event":"SparkFastHistoryEnd","Dropped Events":3}}"#).unwrap();
    drop(output);
    assert_eq!(work.join().unwrap(), [""; 0]);

    let (log, ours) = (history(&events), Reader::open(dir.path()).unwrap());
    let info = app(dir.path()).unwrap();
    assert_eq!((info.completed, info.duration, info.dropped_events), (true, 39, 3));
    assert_eq!(info.stopped, "");
    assert_eq!(info.last_updated, info.log_modified);
    let jobs: Jobs = ours.message(BlockKind::Jobs, 0, 0).unwrap().unwrap();
    assert_eq!(jobs, log.message(BlockKind::Jobs));
    let stages: Stages = ours.message(BlockKind::Stages, 0, 0).unwrap().unwrap();
    assert_eq!(stages, log.message(BlockKind::Stages));
    for kind in [BlockKind::Tasks, BlockKind::StageDetail] {
        assert_eq!(ours.read(kind, 0, 0).unwrap(), log.reader.read(kind, 0, 0).unwrap());
    }
}

#[test]
fn a_running_application_is_saved_also_when_nothing_more_comes() {
    let dir = tempfile::tempdir().unwrap();
    let (mut output, work) = start(dir.path(), Duration::from_millis(50));
    writeln!(output, "{}", events()[..5].join("\n")).unwrap();
    let start = Instant::now();
    while app(dir.path()).is_none() {
        assert!(start.elapsed() < Duration::from_secs(20), "nothing was saved");
        sleep(Duration::from_millis(5));
    }
    let reader = Reader::open(dir.path()).unwrap();
    assert!(!app(dir.path()).unwrap().completed);
    let stages: Stages = reader.message(BlockKind::Stages, 0, 0).unwrap().unwrap();
    assert_eq!(stages.stages[0].num_active_tasks, 2);

    // Spark was killed in the middle of a line.
    write!(output, "{}\n{{\"Event\":\"Spark", events()[5]).unwrap();
    drop(output);
    assert_eq!(work.join().unwrap(), [""; 0]);
    assert!(!app(dir.path()).unwrap().completed);
    assert!(dir.path().join("app.shs").exists() && !dir.path().join("index.shs").exists());
}

#[test]
fn nothing_after_a_bad_event_counts_but_the_end() {
    let dir = tempfile::tempdir().unwrap();
    let (mut output, work) = start(dir.path(), Duration::from_secs(60));
    let bad = r#"{"Event":"SparkListenerJobStart","Job ID":"x"}"#;
    writeln!(output, "{}\n{bad}\n{}", app_start(), job_start(1, &[1])).unwrap();
    sleep(Duration::from_millis(20));
    writeln!(output, "{}", app_end()).unwrap();
    drop(output);
    let problems = work.join().unwrap();
    assert!(problems.len() == 1 && problems[0].contains("ignored"), "{problems:?}");
    let info = app(dir.path()).unwrap();
    assert!(problems[0].ends_with(&info.stopped) && !info.stopped.is_empty(), "{info:?}");
    assert_eq!((info.completed, info.end_not_replayed, info.end_time), (true, true, 40));
}

#[test]
fn the_end_can_come_together_with_a_bad_event() {
    let dir = tempfile::tempdir().unwrap();
    let (mut output, work) = start(dir.path(), Duration::from_secs(60));
    let bad = r#"{"Event":"SparkListenerJobStart","Job ID":"x"}"#;
    let end = r#"{"Event":"SparkFastHistoryEnd","Dropped Events":3}"#;
    output
        .write_all([app_start().as_str(), bad, &app_end(), end, ""].join("\n").as_bytes())
        .unwrap();
    drop(output);
    assert_eq!(work.join().unwrap().len(), 1);
    let info = app(dir.path()).unwrap();
    assert_eq!((info.completed, info.end_not_replayed, info.dropped_events), (true, true, 3));
}

#[test]
fn a_save_that_fails_is_tried_again_also_when_nothing_more_comes() {
    let dir = tempfile::tempdir().unwrap();
    let in_the_way = dir.path().join("index.shs.tmp");
    std::fs::create_dir(&in_the_way).unwrap();
    let (mut output, work) = start(dir.path(), Duration::from_millis(50));
    writeln!(output, "{}", app_start()).unwrap();
    sleep(Duration::from_millis(300));
    std::fs::remove_dir(&in_the_way).unwrap();
    let start = Instant::now();
    while app(dir.path()).is_none() {
        assert!(start.elapsed() < Duration::from_secs(20), "it was not tried again");
        sleep(Duration::from_millis(5));
    }
    drop(output);
    let problems = work.join().unwrap();
    assert!(!problems.is_empty() && problems[0].contains("will try again"), "{problems:?}");
}

#[test]
fn the_tasks_of_a_large_stage_are_the_same_in_parts() {
    let dir = tempfile::tempdir().unwrap();
    let limits = Limits { tasks_per_stage: 1500, ..Limits::default() };
    let interval = Duration::from_millis(20);
    let (mut output, work) = start_with(dir.path(), interval, limits.clone(), usize::MAX);
    let mut events = events()[..3].to_vec();
    for id in 0..20_000 {
        events.push(task_start(0, id));
        // Every fifth one ends after the four that follow it.
        if id % 5 != 0 {
            events.push(task_end(0, id));
        }
        if id % 5 == 4 {
            events.push(task_end(0, id - 4));
        }
    }
    let (start, end) = events.split_at(30_000);
    writeln!(output, "{}", start.join("\n")).unwrap();
    let time = Instant::now();
    while Reader::open(dir.path()).is_err() {
        assert!(time.elapsed() < Duration::from_secs(20), "nothing was saved");
        sleep(Duration::from_millis(5));
    }
    tasks(&Reader::open(dir.path()).unwrap(), 0, 0);
    writeln!(output, "{}\n{}\n{}\n{}", end.join("\n"), stage_end(0), job_end(0), app_end())
        .unwrap();
    drop(output);
    assert_eq!(work.join().unwrap(), [""; 0]);

    events.extend([stage_end(0), job_end(0), app_end()]);
    let reader = Reader::open(dir.path()).unwrap();
    assert!(reader.read(BlockKind::TaskPart, 0, task_part(0, 1)).unwrap().is_some());
    let (ours, log) = (tasks(&reader, 0, 0), limited(&events, limits).tasks(0, 0));
    assert_eq!((ours.rows(), log.rows()), (20_000, 20_000));
    assert_eq!(ours.ints(DROPPED).unwrap().iter().sum::<i64>(), 18_600);
    for column in log.column_ids() {
        use shs_format::tasks::Column::{Int, Str};
        match (ours.column(column).unwrap(), log.column(column).unwrap()) {
            (Int(ours), Int(log)) => assert_eq!(ours, log, "column {column}"),
            (Str { .. }, Str { .. }) => assert_eq!(text(&ours, column), text(&log, column)),
            _ => panic!("column {column}"),
        }
    }
}

#[test]
fn a_line_that_is_too_long_is_left_out() {
    let dir = tempfile::tempdir().unwrap();
    let interval = Duration::from_secs(60);
    let (mut output, work) = start_with(dir.path(), interval, Limits::default(), 16 << 20);
    let long = r#"{"Event":"SparkListenerJobStart","Job ID":7,"#.to_owned() + &" ".repeat(5 << 20);
    write!(output, "{}\n{long}", app_start()).unwrap();
    writeln!(output, "\n{}\n{}", job_start(1, &[1]), app_end()).unwrap();
    drop(output);
    assert_eq!(work.join().unwrap(), ["left out an event that is too long"]);
    let jobs: Jobs =
        Reader::open(dir.path()).unwrap().message(BlockKind::Jobs, 0, 0).unwrap().unwrap();
    assert_eq!(jobs.jobs.iter().map(|job| job.job_id).collect::<Vec<_>>(), [1]);
    assert!(app(dir.path()).unwrap().completed);
}
