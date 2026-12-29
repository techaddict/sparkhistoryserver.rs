//! What is known of a log before it is converted, and how far a conversion is.
#[path = "../../format/tests/common/mod.rs"]
mod common;

use common::Fake;
use shs_format::place::Place;
use shs_replay::convert::{convert_counted, read_start};
use shs_replay::limits::Limits;
use shs_replay::log::EventLog;
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const VERSION: &str = r#"{"Event":"SparkListenerLogStart","Spark Version":"3.5.1"}
"#;
const START: &str = r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"app","Timestamp":7,"User":"u","App Attempt ID":"2"}
"#;

fn environment(size: usize) -> String {
    let value = "x".repeat(size);
    let event = r#"{"Event":"SparkListenerEnvironmentUpdate","Spark Properties":{"a":"VALUE"}}"#;
    event.replace("VALUE", &value) + "\n"
}

#[test]
fn the_start_of_a_log_names_its_application() {
    let dir = tempfile::tempdir().unwrap();
    let start = |name: &str, text: &[u8]| {
        fs::write(dir.path().join(name), text).unwrap();
        let app = read_start(&EventLog::find(&dir.path().join(name)).unwrap()).unwrap();
        app.map(|app| (app.id, app.attempt_id, app.start_time, app.app_spark_version))
    };
    let app = Some(("app".to_owned(), Some("2".to_owned()), 7, "3.5.1".to_owned()));
    let text = [VERSION, &environment(100_000), START, &environment(9)].concat();
    assert_eq!(start("whole", text.as_bytes()), app);
    // The conversion skips empty lines too.
    assert_eq!(start("empty line", [VERSION, "\n", START].concat().as_bytes()), app);
    // It is a small part of a compressed log, which can also be cut off anywhere.
    let long = [&*text, &environment(300_000)].concat();
    let packed = zstd::encode_all(long.as_bytes(), 1).unwrap();
    assert_eq!(start("packed.zstd", &packed), app);
    // What follows the start is not unpacked, so it doesn't matter that it is damaged.
    let damaged =
        |text: &str| [&zstd::encode_all(text.as_bytes(), 1).unwrap(), &b"junk"[..]].concat();
    assert_eq!(start("damaged later.zstd", &damaged(&long)), app);
    assert_eq!(start("damaged.zstd", &damaged(VERSION)), None);
    let half = VERSION.len() + 100_000 + 150;
    for text in ["", "{", VERSION, &text[..half], "not a log\n"] {
        assert_eq!(start("none", text.as_bytes()), None);
    }
    let long = [VERSION, &environment(300_000), START].concat();
    assert_eq!(start("too far", long.as_bytes()), None);
}

#[test]
fn the_start_is_one_small_read_on_other_storage() {
    let (fake, base) = Fake::new();
    fs::write(fake.dir.path().join("app"), [VERSION, START, &environment(900_000)].concat())
        .unwrap();
    let log = EventLog::find(base.join("app")).unwrap();
    fake.asked.lock().unwrap().clear();
    assert_eq!(read_start(&log).unwrap().unwrap().id, "app");
    assert_eq!(*fake.asked.lock().unwrap(), ["read /app"]);
    fs::write(fake.dir.path().join("empty"), "").unwrap();
    assert!(read_start(&EventLog::find(base.join("empty")).unwrap()).unwrap().is_none());
}

/// Of the files as they are stored, as only their size is known before.
#[test]
fn a_conversion_counts_what_it_reads() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("eventlog_v2_app");
    fs::create_dir(&folder).unwrap();
    fs::write(folder.join("appstatus_app"), "").unwrap();
    fs::write(folder.join("events_1_app"), [VERSION, START].concat()).unwrap();
    let packed = zstd::encode_all(environment(9_000_000).as_bytes(), 1).unwrap();
    fs::write(folder.join("events_2_app.zstd"), packed).unwrap();
    let log = EventLog::find(Place::from(&folder)).unwrap();
    let read = Arc::new(AtomicU64::new(0));
    convert_counted(&log, &dir.path().join("out"), &Limits::default(), &read).unwrap();
    assert_eq!(read.load(Ordering::Relaxed), log.size);
}
