//! What happens to the history of an application that needs too much memory. The memory of the whole
//! program counts, so the tests run after another.
mod common;
use common::*;
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::{App, Jobs, RddGraph, SqlDetail, SqlExecutions, StageData, Stages};
use shs_replay::follow::follow;
use shs_replay::limits::Limits;
use shs_replay::memory::Counted;
use std::alloc::{GlobalAlloc, Layout, System};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

#[global_allocator]
static ALLOCATOR: Highest = Highest(Counted(System));
static PEAK: AtomicUsize = AtomicUsize::new(0);

/// Notes the most memory that was in use.
struct Highest(Counted<System>);

// SAFETY: the other one does the work.
unsafe impl GlobalAlloc for Highest {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let new = unsafe { self.0.alloc(layout) };
        PEAK.fetch_max(shs_replay::memory::used(), Relaxed);
        new
    }

    unsafe fn dealloc(&self, memory: *mut u8, layout: Layout) {
        unsafe { self.0.dealloc(memory, layout) }
    }
}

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
    let app: App = history.message(BlockKind::App);
    assert_eq!((app.completed, app.end_not_replayed, app.end_time), (true, true, 40));
    assert!(app.stopped.contains("6 MB of memory"), "{}", app.stopped);
}

/// Saves a state that takes more than half of the memory, so that there is no room for a second.
fn is_saved_in(memory: usize, events: impl Iterator<Item = String>) {
    let _alone = ALONE.lock();
    let dir = tempfile::tempdir().unwrap();
    let (input, output) = std::io::pipe().unwrap();
    let path = dir.path().to_owned();
    let work = std::thread::spawn(move || {
        let mut problems = Vec::new();
        let report = |problem: &str| problems.push(problem.to_owned());
        let interval = Duration::from_millis(20);
        follow(input, &path, &Limits::default(), interval, memory, report).unwrap();
        problems
    });
    let before = shs_replay::memory::used();
    PEAK.store(0, Relaxed);
    let mut output = BufWriter::new(output);
    for event in events {
        writeln!(output, "{event}").unwrap();
    }
    writeln!(output, "{}", job_start(77, &[77])).unwrap();
    output.flush().unwrap();
    let start = Instant::now();
    let is_saved = || {
        let jobs = Reader::open(dir.path()).ok()?.message::<Jobs>(BlockKind::Jobs, 0, 0).unwrap();
        Some(jobs?.jobs.iter().any(|job| job.job_id == 77))
    };
    while is_saved() != Some(true) {
        assert!(start.elapsed() < Duration::from_secs(20), "it was not saved");
        std::thread::sleep(Duration::from_millis(5));
    }
    let used = shs_replay::memory::used() - before;
    let peak = PEAK.load(Relaxed) - before;
    drop(output);
    assert_eq!(work.join().unwrap(), [""; 0]);
    assert!(used > memory / 2 && peak < memory, "{} KB, then {} KB", used >> 10, peak >> 10);
}

#[test]
fn saves_many_cached_blocks_within_its_memory() {
    let of_rdd = |rdd| {
        let stage = caching_stage(rdd);
        let stage = stage.replace(r#""RDD ID":0"#, &format!(r#""RDD ID":{rdd}"#));
        let block = move |id| block_updated("1", &format!("rdd_{rdd}_{id}"), 1, 10);
        std::iter::once(stage).chain((0..10_000).map(block))
    };
    let start = [app_start(), block_manager_added("1", 0)];
    is_saved_in(24 << 20, start.into_iter().chain((0..4).flat_map(of_rdd)));
}

#[test]
fn saves_many_executors_within_its_memory() {
    let of_executor = |id: u32| {
        let executor = id.to_string();
        let its = format!(r#""Executor ID":"{executor}""#);
        let tasks = [task_start(0, id), task_end(0, id)];
        let [start, end] = tasks.map(|task| task.replace(r#""Executor ID":"1""#, &its));
        [executor_added(&executor), block_manager_added(&executor, 0), start, end]
    };
    let start = [app_start(), job_start(0, &[0]), stage_start(0, "")];
    is_saved_in(24 << 20, start.into_iter().chain((0..5000).flat_map(of_executor)));
}
