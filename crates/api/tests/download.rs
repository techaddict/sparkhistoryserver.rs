//! The zip file with an application's event logs.
use shs_api::download::Download;
use shs_api::library::Library;
use shs_api::{Response, get};
use shs_replay::limits::Limits;
use std::collections::BTreeMap;
use std::fs;
use std::io::{Cursor, Read, Write};
use std::net::TcpStream;
use std::path::Path;

fn write_log(path: &Path, id: &str, attempt: Option<&str>) {
    let attempt = attempt.map(|attempt| format!(r#","App Attempt ID":"{attempt}""#));
    let attempt = attempt.unwrap_or_default();
    let line = format!(
        r#"{{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"{id}","Timestamp":1,"User":"u"{attempt}}}"#
    );
    fs::write(path, line).unwrap();
}

fn library(dir: &Path) -> Library {
    let logs = dir.join("logs");
    Library::open(&logs, &dir.join("store"), &Limits::default(), |text| panic!("{text}")).unwrap()
}

fn ask(library: &Library, page: &str) -> Response {
    get(library, &format!("/api/v1/applications/{page}/logs"), "")
}

fn pack(download: Download) -> Vec<u8> {
    download.parts().map(Result::unwrap).collect::<Vec<_>>().concat()
}

/// The zip file's name, and the size of each entry.
fn unpack(response: Response) -> (String, BTreeMap<String, usize>) {
    assert_eq!((response.status, response.content_type), (200, "application/octet-stream"));
    let download = response.download.unwrap();
    let file_name = download.file_name.clone();
    let mut zip = zip::ZipArchive::new(Cursor::new(pack(download))).unwrap();
    let mut entries = BTreeMap::new();
    for index in 0..zip.len() {
        let mut entry = zip.by_index(index).unwrap();
        let mut text = Vec::new();
        entry.read_to_end(&mut text).unwrap();
        entries.insert(entry.name().to_owned(), text.len());
    }
    (file_name, entries)
}

fn names(entries: &BTreeMap<String, usize>) -> Vec<&str> {
    entries.keys().map(String::as_str).collect()
}

#[test]
fn a_folder_comes_with_all_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("logs/eventlog_v2_app");
    fs::create_dir_all(&log).unwrap();
    write_log(&log.join("events_2_app"), "app", None);
    for name in ["events_1_app", "appstatus_app", ".appstatus_app.crc"] {
        fs::write(log.join(name), "").unwrap();
    }
    let (name, entries) = unpack(ask(&library(dir.path()), "app"));
    assert_eq!(name, "eventLogs-app.zip");
    let expected = ["", "appstatus_app", "events_1_app", "events_2_app"];
    assert_eq!(names(&entries), expected.map(|name| format!("eventlog_v2_app/{name}")));
    let size = fs::metadata(log.join("events_2_app")).unwrap().len();
    assert_eq!(entries["eventlog_v2_app/events_2_app"] as u64, size);
}

#[test]
fn without_an_attempt_all_attempts_come_if_there_is_a_first_one() {
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    fs::create_dir(&logs).unwrap();
    for (file, id, attempt) in [("x_1", "x", "1"), ("x_2", "x", "2"), ("y_2", "y", "2")] {
        write_log(&logs.join(file), id, Some(attempt));
    }
    let library = library(dir.path());
    let (name, entries) = unpack(ask(&library, "x"));
    assert_eq!((name.as_str(), names(&entries)), ("eventLogs-x.zip", vec!["x_1", "x_2"]));
    let (name, entries) = unpack(ask(&library, "x/2"));
    assert_eq!((name.as_str(), names(&entries)), ("eventLogs-x-2.zip", vec!["x_2"]));
    for unknown in ["y", "x/3", "z"] {
        assert_eq!(ask(&library, unknown).status, 404, "{unknown}");
    }
    fs::remove_file(logs.join("x_1")).unwrap();
    assert_eq!(ask(&library, "x/1").status, 404);
    assert_eq!(ask(&library, "x/2").status, 200);
}

/// Java's `ZipInputStream`, which reads a zip file from its start, takes a data descriptor only
/// after a deflated entry, and only with 32-bit sizes for an entry below 4 GiB.
#[test]
fn a_zip_file_can_be_read_from_its_start() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("logs/eventlog_v2_app");
    fs::create_dir_all(&log).unwrap();
    write_log(&log.join("events_1_app"), "app", None);
    fs::write(log.join("appstatus_app"), "").unwrap();
    let packed = pack(ask(&library(dir.path()), "app").download.unwrap());
    let mut zip = zip::ZipArchive::new(Cursor::new(&packed)).unwrap();
    for index in 0..zip.len() {
        let entry = zip.by_index_raw(index).unwrap();
        assert_eq!(entry.compression(), zip::CompressionMethod::Deflated, "{}", entry.name());
        let end = (entry.data_start().unwrap() + entry.compressed_size()) as usize;
        let sizes = [entry.crc32(), entry.compressed_size() as u32, entry.size() as u32];
        let mut descriptor = b"PK\x07\x08".to_vec();
        descriptor.extend(sizes.iter().flat_map(|value| value.to_le_bytes()));
        assert_eq!(packed[end..end + 16], descriptor, "{}", entry.name());
        assert_eq!(&packed[end + 16..end + 18], b"PK", "{}", entry.name());
    }
}

#[test]
fn a_folder_is_listed_at_each_request() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("logs/eventlog_v2_app");
    fs::create_dir_all(&log).unwrap();
    write_log(&log.join("events_1_app"), "app", None);
    fs::write(log.join("appstatus_app.inprogress"), "").unwrap();
    let library = library(dir.path());
    fs::rename(log.join("appstatus_app.inprogress"), log.join("appstatus_app")).unwrap();
    fs::write(log.join("events_2_app"), "").unwrap();
    let (_, entries) = unpack(ask(&library, "app"));
    let expected = ["", "appstatus_app", "events_1_app", "events_2_app"];
    assert_eq!(names(&entries), expected.map(|name| format!("eventlog_v2_app/{name}")));
    fs::remove_file(log.join("events_1_app")).unwrap();
    fs::remove_file(log.join("events_2_app")).unwrap();
    assert_eq!(ask(&library, "app").status, 404);
}

#[test]
fn entries_have_the_current_time() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("logs")).unwrap();
    write_log(&dir.path().join("logs/x"), "x", None);
    let packed = pack(ask(&library(dir.path()), "x").download.unwrap());
    let mut zip = zip::ZipArchive::new(Cursor::new(&packed)).unwrap();
    let year = zip.by_index_raw(0).unwrap().last_modified().unwrap().year();
    assert!(year >= 2026, "{year}");
}

/// Without this, a client could take the zip file for a complete one.
#[test]
fn a_zip_file_has_no_end_when_a_log_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    fs::create_dir(&logs).unwrap();
    write_log(&logs.join("x_1"), "x", Some("1"));
    write_log(&logs.join("x_2"), "x", Some("2"));
    let download = ask(&library(dir.path()), "x").download.unwrap();
    fs::remove_file(logs.join("x_2")).unwrap();
    let parts: Vec<_> = download.parts().collect();
    let [Err(error)] = &parts[..] else { panic!("{parts:?}") };
    assert!(format!("{error:#}").contains("x_2"), "{error:#}");
}

/// Like Spark's server, which sends Latin-1.
#[test]
fn an_id_can_have_any_letters() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("logs")).unwrap();
    write_log(&dir.path().join("logs/x"), "\u{ef}\u{65e5}\u{1f600}\\n", None);
    let library = library(dir.path());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let listener = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0")).unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    runtime.spawn(shs_api::server::serve(listener, library));
    let path = "/api/v1/applications/%C3%AF%E6%97%A5%F0%9F%98%80%0A/logs";
    write!(client, "GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
    let mut answer = Vec::new();
    client.read_to_end(&mut answer).unwrap();
    assert!(answer.starts_with(b"HTTP/1.1 200 "), "{}", answer.escape_ascii());
    let name = b"filename=eventLogs-\xef    .zip\r\n";
    let found = answer.windows(name.len()).any(|bytes| bytes == name);
    assert!(found, "{}", answer.escape_ascii());
}
