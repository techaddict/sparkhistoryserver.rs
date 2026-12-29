//! Which event log is converted next.
use shs_api::queue::{Position, Queue};
use shs_format::place::{Entry, Place};
use shs_replay::log::EventLog;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

fn log(name: &str, modified: i64) -> Arc<EventLog> {
    let entry = Entry { name: name.into(), folder: false, size: 100, modified };
    Arc::new(EventLog::file(Place::from(Path::new("/logs")).join(name), &entry))
}

fn add(queue: &Queue, name: &str, modified: i64, tried: bool) {
    queue.add(vec![(name.into(), log(name, modified), tried)]);
}

fn next(queue: &Queue) -> String {
    let name = queue.try_next(false).unwrap().name.into_string().unwrap();
    queue.finish(name.as_ref());
    name
}

#[test]
fn logs_that_someone_waits_for_come_first() {
    let queue = Queue::default();
    add(&queue, "old", 1, false);
    add(&queue, "new", 3, false);
    add(&queue, "failed", 9, true);
    add(&queue, "runs.inprogress", 8, false);
    add(&queue, "asked", 2, false);
    queue.ask("asked".as_ref(), &log("asked", 2));
    queue.ask("later".as_ref(), &log("later", 0));
    assert_eq!(queue.position("later".as_ref()), Some(Position::Waits(1)));
    let order: Vec<_> = (0..6).map(|_| next(&queue)).collect();
    assert_eq!(order, ["asked", "later", "new", "old", "runs.inprogress", "failed"]);
    assert!(queue.try_next(false).is_none() && queue.is_empty());
}

#[test]
fn a_log_that_changes_while_it_is_converted_is_converted_once_more() {
    let queue = Queue::default();
    add(&queue, "log", 1, false);
    let task = queue.try_next(false).unwrap();
    task.read.store(40, Ordering::Relaxed);
    assert_eq!(queue.position("log".as_ref()), Some(Position::Runs(40, 100)));
    add(&queue, "log", 1, false);
    assert_eq!(queue.len(), 1);
    add(&queue, "log", 2, false);
    add(&queue, "log", 3, false);
    // Two at once would write the same history file.
    assert_eq!(queue.len(), 2);
    assert!(queue.try_next(false).is_none());
    queue.ask("log".as_ref(), &log("log", 3));
    assert!(queue.finish("log".as_ref()));
    assert_eq!(queue.try_next(false).unwrap().log.modified, 3);
}

#[test]
fn nothing_is_converted_while_the_storage_is_away() {
    let queue = Queue::default();
    add(&queue, "log", 1, false);
    queue.pause(true);
    assert!(queue.try_next(false).is_none());
    queue.pause(false);
    assert!(queue.try_next(false).is_some());
    add(&queue, "gone", 1, false);
    queue.keep(|name| name != "gone");
    assert_eq!(queue.position("gone".as_ref()), None);
}

#[test]
fn many_logs_are_added_again_fast() {
    // Each look adds all that still wait, and requests wait for the queue meanwhile.
    let logs: Vec<_> = (0..50_000)
        .map(|number| {
            let name = format!("application_1700000000000_{number}");
            (name.clone().into(), log(&name, number), false)
        })
        .collect();
    let queue = Queue::default();
    queue.add(logs.clone());
    let start = Instant::now();
    queue.add(logs);
    // Comparing each with each takes far longer.
    assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
    assert_eq!(queue.len(), 50_000);

    // Nor may taking them out and asking for them take longer when there are many.
    let start = Instant::now();
    for number in 0..1000 {
        let name = format!("application_1700000000000_{number}");
        let log = log(&name, number);
        queue.ask(name.as_ref(), &log);
        queue.ask(name.as_ref(), &log);
        assert_eq!(queue.position(name.as_ref()), Some(Position::Waits(number as usize)));
    }
    for number in 0..50_000 {
        let expected = if number < 1000 { number } else { 50_999 - number };
        assert_eq!(next(&queue), format!("application_1700000000000_{expected}"));
    }
    assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
}

/// Each large one takes memory and several cores.
#[test]
fn only_some_logs_are_converted_at_once() {
    let queue = Queue::default();
    (0..9).for_each(|number| add(&queue, &number.to_string(), number, false));
    queue.ask("0".as_ref(), &log("0", 0));
    let taken: Vec<_> = (0..8).map(|_| queue.try_next(false).unwrap().name).collect();
    assert!(taken[0] == "0" && queue.try_next(false).is_none());
    queue.finish(&taken[3]);
    assert!(queue.try_next(false).is_some());
}
