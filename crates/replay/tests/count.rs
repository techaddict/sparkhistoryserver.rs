//! What says that a history file has all of a log, so that the log can be deleted.
mod common;
use common::*;
use shs_format::container::{BlockKind, FILE_NAME, Reader, Writer, pack};
use shs_format::proto::App;
use shs_replay::convert::convert;
use shs_replay::count::{Counts, Has, in_file, in_log};
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;
use std::fs;
use std::path::Path;

fn log(name: &str) -> EventLog {
    let logs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../api/tests");
    EventLog::find(&logs.join(name)).unwrap()
}

#[test]
fn a_log_and_its_history_file_have_the_same_counts() {
    for (name, expected) in [
        ("rules/logs/app-rules.zstd", [1, 11, 14, 78]), // one stage was never submitted
        ("spark/logs/eventlog_v2_local-1766844910796", [1, 1, 1, 2]),
        ("spark/logs/app-20161116163331-0000", [1, 1, 1, 24]),
    ] {
        let out = tempfile::tempdir().unwrap();
        let log = log(name);
        convert(&log, out.path(), &Limits::default()).unwrap();
        let [applications, jobs, stages, tasks] = expected;
        let expected = Counts { applications, jobs, stages, tasks };
        assert_eq!(in_log(&log, &App::default()).unwrap(), expected, "{name}");
        assert_eq!(in_file(&Reader::open(out.path()).unwrap()).unwrap(), expected, "{name}");
    }
}

/// What the log and its history file have.
fn both(lines: &[String]) -> [anyhow::Result<Counts>; 2] {
    both_with(lines, &Limits::default())
}

fn both_with(lines: &[String], limits: &Limits) -> [anyhow::Result<Counts>; 2] {
    let dir = tempfile::tempdir().unwrap();
    let (log, out) = (dir.path().join("app-1"), dir.path().join("out"));
    fs::write(&log, lines.join("\n")).unwrap();
    let log = EventLog::find(&log).unwrap();
    convert(&log, &out, limits).unwrap();
    let file = Reader::open(&out).unwrap();
    let app = file.message(BlockKind::App, 0, 0).unwrap().unwrap();
    [in_log(&log, &app), in_file(&file)]
}

fn fits(lines: &[String]) -> bool {
    let [log, file] = both(lines);
    file.is_ok_and(|file| log.unwrap() == file)
}

/// Spark writes such logs, and each has a history file with all of it.
#[test]
fn an_odd_log_can_be_complete() {
    let (start, end) = (app_start(), app_end());
    let no_time = |line: String| line.replace(r#","Submission Time":5"#, "");
    let attempt = |line: String| line.replace(r#""Stage Attempt ID":0"#, r#""Stage Attempt ID":1"#);
    let stage = |id| [stage_start(id, ""), task_start(id, id), task_end(id, id), stage_end(id)];
    let cases: [(&str, Vec<String>); 10] = [
        // When there is nothing to compute, or the stage can't be sent.
        ("submitted without a time", vec![no_time(stage_start(0, "")), no_time(stage_end(0))]),
        ("never submitted", vec![job_start(0, &[0, 1]), stage_start(1, ""), job_end(0)]),
        ("tried again", [stage(0).to_vec(), stage(0).map(attempt).to_vec()].concat()),
        ("two jobs share a stage", {
            let first = [vec![job_start(0, &[0])], stage(0).to_vec(), vec![job_end(0)]].concat();
            [first, vec![job_start(1, &[0, 1]), job_end(1)]].concat()
        }),
        // Spark's queue had no room for its events, or Spark left them out of a compacted log.
        ("tasks without a stage", vec![task_start(7, 1), task_start(7, 2), task_end(7, 1)]),
        ("a task without a start", vec![stage_start(0, ""), task_end(0, 1), stage_end(0)]),
        ("a task without an end", vec![stage_start(0, ""), task_start(0, 1), stage_end(0)]),
        ("a task that ends in another stage", {
            vec![stage_start(0, ""), stage_start(1, ""), task_start(0, 1), task_end(1, 1)]
        }),
        ("in another order", {
            vec![stage_end(0), task_end(0, 1), task_start(0, 1), stage_start(0, ""), job_end(0)]
                .into_iter()
                .chain([job_start(0, &[0])])
                .collect()
        }),
        ("before Spark 1.2", {
            let job = r#"{"Event":"SparkListenerJobStart","Job ID":0,"Stage IDs":[0,1]}"#;
            let old = |line: String| line.replace(r#""Stage Attempt ID":0,"#, "");
            [vec![job.to_owned()], stage(0).map(old).to_vec()].concat()
        }),
    ];
    for (name, lines) in cases {
        let lines = [vec![start.clone()], lines, vec![end.clone()]].concat();
        let [log, file] = both(&lines);
        assert_eq!(log.unwrap(), file.unwrap(), "{name}");
    }
}

#[test]
fn a_log_with_more_than_its_history_file_is_noticed() {
    let (start, end) = (app_start(), app_end());
    // The second one takes the place of the first in the file.
    let twice = |lines: &[String]| [lines, std::slice::from_ref(&end), lines].concat();
    assert!(!fits(&twice(std::slice::from_ref(&start))), "two applications");
    assert!(!fits(&[start.clone(), job_start(0, &[]), job_start(0, &[]), end.clone()]), "job");
    let stage = [stage_start(0, ""), stage_end(0)];
    let lines = [vec![start.clone()], twice(&stage), vec![end.clone()]].concat();
    assert!(!fits(&lines), "a stage tried again, before Spark had numbers for that");
    let task = task_start(0, 0);
    assert!(!fits(&[start.clone(), stage_start(0, ""), task.clone(), task, end.clone()]), "task");

    // The conversion reads nothing after an event that lacks a field.
    let bad = r#"{"Event":"SparkListenerUnpersistRDD"}"#.to_owned();
    let lines = [start, stage_start(0, ""), end, bad, stage_end(0)];
    let [log, file] = both(&lines);
    assert_eq!(log.unwrap().stages, 1);
    let error = format!("{:#}", file.unwrap_err());
    assert!(error.contains("line 4: missing field"), "{error}");
}

/// The conversion leaves such a line out, whatever it is. So the counts can be the same.
#[test]
fn a_line_that_is_too_long_is_noticed() {
    let long = format!(r#"{{"Event":"SparkListenerEnvironmentUpdate","x":"{}"}}"#, "x".repeat(900));
    let job = job_start(1, &(0..20).collect::<Vec<_>>());
    for line in [long, job] {
        let lines = [app_start(), line.clone(), app_end()];
        let with = |max_line| both_with(&lines, &Limits { max_line, ..Limits::default() });
        let [log, file] = with(line.len());
        assert_eq!(log.unwrap(), file.unwrap());
        let [log, _] = with(line.len() - 1);
        let error = log.unwrap_err().to_string();
        assert!(error.contains("app-1 has a line of more than"), "{error}");
        // Also at the end of the file.
        let max_line = line.len() - 1;
        let [log, _] = both_with(&lines[..2], &Limits { max_line, ..Limits::default() });
        assert!(log.is_err());
    }
}

/// Earlier versions did not write down that they stopped before the end of a log.
#[test]
fn a_file_of_an_earlier_version_is_not_taken_for_complete() {
    let out = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(out.path()).unwrap();
    let app = App { id: "app-1".into(), completed: true, ..App::default() };
    writer.replace(BlockKind::App, 0, 0, &pack(&app).unwrap()).unwrap();
    writer.finish().unwrap();
    let error = in_file(&Reader::open(out.path()).unwrap()).unwrap_err().to_string();
    assert!(error.contains("an earlier version made it"), "{error}");
}

/// Spark deletes these files after it made a compacted one, but it can be stopped before that.
#[test]
fn files_that_are_not_read_are_noticed() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("eventlog_v2_app");
    fs::create_dir(&folder).unwrap();
    let write = |name: &str, lines: &[String]| fs::write(folder.join(name), lines.join("\n"));
    write("appstatus_app", &[]).unwrap();
    write("events_1_app", &[app_start(), job_start(0, &[]), job_end(0)]).unwrap();
    write("events_1_app.compact", &[app_start()]).unwrap();
    write("events_2_app", &[app_end()]).unwrap();
    let count = || in_log(&EventLog::find(&folder).unwrap(), &App::default());
    let error = count().unwrap_err().to_string();
    assert!(error.ends_with("has files that are not read, as another replaces them"), "{error}");
    fs::remove_file(folder.join("events_1_app")).unwrap();
    let counts = count().unwrap();
    assert_eq!((counts.applications, counts.jobs), (1, 0));
}

/// Also in a place that the counts are not in.
#[test]
fn a_damaged_file_has_no_counts() {
    let out = tempfile::tempdir().unwrap();
    convert(&log("rules/logs/app-rules.zstd"), out.path(), &Limits::default()).unwrap();
    let path = out.path().join(FILE_NAME);
    let bytes = fs::read(&path).unwrap();
    let index_len = u32::from_le_bytes(bytes[bytes.len() - 12..][..4].try_into().unwrap()) as usize;
    let data = bytes.len() - 12 - index_len;
    for at in (12..data).step_by(data / 50) {
        let mut damaged = bytes.clone();
        damaged[at] ^= 1;
        fs::write(&path, damaged).unwrap();
        assert!(in_file(&Reader::open(out.path()).unwrap()).is_err(), "{at} of {data}");
    }
}

#[test]
fn a_changed_log_is_noticed_and_a_deleted_one_leaves_nothing_but_what_is_not_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("eventlog_v2_app");
    fs::create_dir(&folder).unwrap();
    let files = ["appstatus_app", ".appstatus_app.crc", "events_1_app", "events_2_app"];
    files.iter().for_each(|name| fs::write(folder.join(name), "").unwrap());
    let log = EventLog::find(&folder).unwrap();
    assert!(log.is_unchanged().unwrap());
    fs::write(folder.join("events_3_app"), "").unwrap();
    assert!(!log.is_unchanged().unwrap());
    fs::write(folder.join(".other"), "").unwrap();
    let left = || fs::read_dir(&folder).unwrap().map(|one| one.unwrap().file_name());
    // Nobody has checked the new file, so all of the log stays.
    let error = log.delete().unwrap_err().to_string();
    assert!(error.ends_with("has files that were not there when it was checked"), "{error}");
    assert_eq!(left().count(), files.len() + 2);
    EventLog::find(&folder).unwrap().delete().unwrap();
    assert_eq!(left().collect::<Vec<_>>(), [".other"]);
}

/// A stop can come after each file. What is left is then all of the log, or no log.
#[test]
fn a_log_that_is_deleted_in_part_is_no_log() {
    for (stuck, is_log) in [("events_1_app", false), ("appstatus_app", true)] {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("eventlog_v2_app");
        // This one can't be deleted, as it is a folder with something in it.
        fs::create_dir_all(folder.join(stuck).join("more")).unwrap();
        for name in ["appstatus_app", "appstatus_app.inprogress", "events_1_app", "events_2_app"] {
            if name != stuck {
                fs::write(folder.join(name), "").unwrap();
            }
        }
        EventLog::find(&folder).unwrap().delete().unwrap_err();
        assert!(!folder.join("appstatus_app.inprogress").exists());
        assert!(folder.join("events_2_app").exists());
        let left = EventLog::find(&folder);
        assert_eq!(left.is_ok_and(|log| log.completed && log.files.len() == 2), is_log, "{stuck}");
    }
}

/// Such as when Spark's queue had no room for some events.
#[test]
fn a_file_with_the_same_stages_and_fewer_tasks_lacks_some() {
    let has = |tasks: u32| {
        let mut lines = vec![app_start(), job_start(0, &[0]), stage_start(0, "")];
        lines.extend((0..tasks).flat_map(|task| [task_start(0, task), task_end(0, task)]));
        lines.extend([stage_end(0), job_end(0), app_end()]);
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("app-1");
        fs::write(&log, lines.join("\n")).unwrap();
        convert(&EventLog::find(&log).unwrap(), dir.path(), &Limits::default()).unwrap();
        Has::of(&Reader::open(dir.path()).unwrap()).unwrap()
    };
    let (few, more) = (has(2), has(3));
    assert!(few.lacks_some_of(&more) && !more.lacks_some_of(&few) && !few.lacks_some_of(&few));
}
