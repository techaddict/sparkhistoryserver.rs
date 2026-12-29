//! What the pages ask for and the REST API does not show.
use shs_api::app::Sections;
use shs_api::library::Library;
use shs_api::tasks::table::column_sort;
use shs_api::tasks::{Logs, Order, Tasks};
use shs_format::columns as c;
use shs_format::tasks::{Column, TaskBlock, encode};
use shs_replay::limits::Limits;
use std::path::Path;
use std::sync::Arc;

fn open(logs: &str) -> (tempfile::TempDir, Arc<Library>) {
    let store = tempfile::tempdir().unwrap();
    let logs = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests").join(logs);
    let report = |text: &str| panic!("{text}");
    let library = Library::open(&logs, store.path(), &Limits::default(), report).unwrap();
    (store, library)
}

#[test]
fn an_application_knows_which_tabs_it_has() {
    let (_store, library) = open("live/logs");
    let sections = |id| library.attempt(id, None).unwrap().sections().unwrap();
    let shown = |s: Sections| [s.sql, s.thrift, s.streaming, s.connect];
    assert_eq!(shown(sections("local-1798141814918")), [true, false, false, false]);
    assert_eq!(shown(sections("local-1798142190548")), [true, false, true, false]);
    assert_eq!(shown(sections("local-1798142229696")), [true, false, false, true]);
}

#[test]
fn a_stage_has_its_graph_and_the_times_of_its_tasks() {
    let (_store, library) = open("rules/logs");
    let app = library.attempt("app-rules", None).unwrap();
    let graphs = app.graphs(&[1, 99_999]).unwrap();
    assert_eq!(graphs[0].as_ref().unwrap().clusters[0].name, "Stage 1");
    assert!(graphs[1].is_none());

    let block = app.task_block(1, 0).unwrap();
    let tasks = Tasks::new(block.as_ref(), app.info.last_updated);
    let logs = app.executor_logs().unwrap();
    let rows = tasks.view(tasks.page(Order::ID, &[], 0, 2).unwrap(), &logs).unwrap();
    let times: Vec<_> = rows.times().collect();
    assert_eq!((times.len(), tasks.count().unwrap()), (2, 6));
    for task in times {
        assert_eq!(task.status, "SUCCESS");
        assert!(task.launch > 0 && task.run_time.unwrap() <= task.duration.unwrap());
    }
}

#[test]
fn the_list_of_rdds_has_no_partitions() {
    let (_store, library) = open("rules/logs");
    let app = library.attempt("app-rules", None).unwrap();
    let list = app.rdds().unwrap().rdds;
    assert!(!list.is_empty());
    for listed in list {
        let mut whole = app.rdd(listed.id).unwrap().unwrap();
        assert_eq!(whole.partitions.len(), listed.num_cached_partitions as usize);
        whole.partitions.clear();
        whole.data_distribution.clear();
        assert_eq!(whole, listed);
    }
    assert!(app.rdd(99_999).unwrap().is_none());
}

#[test]
fn a_library_knows_the_newest_attempt() {
    let (_store, library) = open("spark/logs");
    assert_eq!(library.newest("local-1426533911241"), Some((Some("2"), "Spark shell")));
    assert_eq!(library.newest("local-1422981780767"), Some((None, "Spark shell")));
    assert_eq!(library.newest("nope"), None);
    assert!(library.has_any(true) && !library.has_any(false));
}

/// A stage with one user accumulator per task: `[]` for task 0 and broken JSON for task 1.
fn block_with_broken_accumulators() -> TaskBlock {
    let texts = [c::EXECUTOR, c::HOST, c::LOCALITY, c::STATUS, c::ERROR];
    let column = |id| match id {
        c::TASK_ID => Column::Int(vec![0, 1]),
        c::ACCUMULATORS => Column::Str { dict: vec!["[]".into(), "[{".into()], codes: vec![0, 1] },
        id if texts.contains(&id) => {
            Column::Str { dict: vec!["SUCCESS".into()], codes: vec![0, 0] }
        }
        _ => Column::Int(vec![0, 0]),
    };
    let ids = (c::TASK_ID..=c::DROPPED).chain(c::METRICS..c::METRICS + c::METRIC_COUNT as u32);
    let columns: Vec<_> = ids.map(|id| (id, column(id))).collect();
    TaskBlock::parse(encode(2, &columns).unwrap()).unwrap()
}

/// A stage can have a lot of text there, so what a page does not show is not read.
#[test]
fn only_the_accumulators_of_the_shown_tasks_are_read() {
    let block = block_with_broken_accumulators();
    let (tasks, logs) = (Tasks::new(Some(&block), 5), Logs::new());
    assert_eq!(tasks.view(vec![0, 1], &logs).unwrap().times().count(), 2);
    let json = |rows| serde_json::to_string(&tasks.view(rows, &logs).unwrap());
    assert!(json(vec![0]).unwrap().contains(r#""accumulatorUpdates":[],"#));
    assert!(json(vec![1]).is_err());
}

#[test]
fn the_timeline_can_not_be_sorted_by_logs() {
    assert!(column_sort("Index").is_some() && column_sort("Logs").is_none());
}

/// Spark looks for streaming queries from 1970 on, and shows no tab for older ones only.
#[test]
fn a_query_from_before_1970_does_not_count() {
    let streaming = |year| {
        let lines = [
            r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"app-1","Timestamp":1,"User":"u"}"#.to_owned(),
            format!(r#"{{"Event":"org.apache.spark.sql.streaming.StreamingQueryListener$QueryStartedEvent","id":"q","runId":"r","name":"n","timestamp":"{year}-01-01T00:00:00.000Z"}}"#),
        ];
        let (logs, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        std::fs::write(logs.path().join("app-1"), lines.join("\n")).unwrap();
        let report = |text: &str| panic!("{text}");
        let library = Library::open(logs.path(), store.path(), &Limits::default(), report).unwrap();
        library.attempt("app-1", None).unwrap().sections().unwrap().streaming
    };
    assert!(streaming(1970) && !streaming(1969));
}
