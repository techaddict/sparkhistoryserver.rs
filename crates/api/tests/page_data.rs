//! What the pages ask for and the REST API does not show.
use shs_api::app::Sections;
use shs_api::library::Library;
use shs_api::tasks::{Order, Tasks};
use shs_replay::limits::Limits;
use std::path::Path;

fn open(logs: &str) -> (tempfile::TempDir, Library) {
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
fn a_library_knows_the_newest_attempt() {
    let (_store, library) = open("spark/logs");
    assert_eq!(library.newest("local-1426533911241"), Some((Some("2"), "Spark shell")));
    assert_eq!(library.newest("local-1422981780767"), Some((None, "Spark shell")));
    assert_eq!(library.newest("nope"), None);
    assert!(library.has_any(true) && !library.has_any(false));
}
