//! The server's own log. `tools/compare_pages.py` compared these answers with those of Spark's history
//! server for the same folder.
mod common;

use common::{get, site};
use flate2::Compression;
use flate2::write::GzEncoder;
use shs_web::Site;
use std::fs;
use std::io::Write;
use std::path::Path;
use tempfile::TempDir;

fn server(dir: &Path) -> (Site, TempDir) {
    let (mut site, store) = site("api/tests/rules/logs", "");
    let mut settings = (*site.settings).clone();
    settings.log_dir = Some(dir.to_str().unwrap().into());
    site.settings = settings.into();
    (site, store)
}

fn packed(text: &str) -> Vec<u8> {
    let mut packed = GzEncoder::new(Vec::new(), Compression::fast());
    packed.write_all(text.as_bytes()).unwrap();
    packed.finish().unwrap()
}

#[test]
fn a_part_of_the_log_can_span_files() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("stdout--1.gz"), packed("0123")).unwrap();
    fs::write(dir.path().join("stdout--2"), "4567").unwrap();
    fs::write(dir.path().join("stdout"), "89<b>").unwrap();
    fs::write(dir.path().join("history.out"), "a\nb\n").unwrap();
    let (site, _store) = server(dir.path());
    let ask = |more: &str| {
        let text = get(&site, &format!("/log/?self&logType={more}"));
        text.replace(dir.path().to_str().unwrap(), "DIR")
    };
    let part =
        |range: &str, text: &str| format!("==== Bytes {range} of 13 of DIRstdout ====\n{text}");
    assert_eq!(ask("stdout"), part("0-13", "0123456789<b>"));
    assert_eq!(ask("stdout&byteLength=6"), part("7-13", "789<b>"));
    assert_eq!(ask("stdout&offset=2&byteLength=4"), part("2-6", "2345"));
    assert_eq!(ask("stdout&offset=6&byteLength=99"), part("6-13", "6789<b>"));
    assert_eq!(ask("stdout&offset=99"), part("13-13", ""));
    assert_eq!(ask("stdout&offset=-9&byteLength=1"), part("0-1", "0"));
    assert_eq!(ask("stdout&byteLength=x"), "400 For input string: \"x\"");
    let error = "Error getting logs due to exception: -1";
    assert!(ask("stdout&byteLength=-1").ends_with(error));
    assert_eq!(ask("out"), "==== Bytes 0-4 of 4 of DIRout ====\na\nb\n");
    assert!(ask("stderr").contains("Bytes 0-0 of 0"));
    let kinds = "Error: Log type must be one of stderr, stdout, out";
    assert!(ask("nope").ends_with(kinds) && get(&site, "/log/").ends_with(kinds));

    let page = get(&site, "/logPage/?self&logType=stdout&byteLength=6");
    for text in [
        "<title>stdout log page for history server</title>",
        "Showing 6 Bytes: 7 - 13 of 13",
        "<pre>789&lt;b&gt;</pre>",
        "initLogPage('?self&logType=stdout', 6, 7, 13, 13, 6);",
    ] {
        assert!(page.contains(text), "{text}: {page}");
    }
}

#[test]
fn only_files_of_the_folder_are_read() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("secret"), "secret").unwrap();
    let logs = dir.path().join("logs");
    fs::create_dir_all(logs.join("stdout-folder")).unwrap();
    fs::write(logs.join("stdout"), "text").unwrap();
    // Nobody writes to it, so reading it would never end.
    let pipe = std::process::Command::new("mkfifo").arg(logs.join("stdout-pipe.gz")).status();
    assert!(pipe.unwrap().success());
    let (site, _store) = server(&logs);
    assert!(get(&site, "/log/?logType=stdout").ends_with("====\ntext"));
    for kind in ["../secret", "..%2Fsecret", "%252e%252e/secret", "stdout/../../secret", "secret"] {
        for page in ["log", "logPage"] {
            let text = get(&site, &format!("/{page}/?logType={kind}"));
            assert!(text.contains("Error: Log type must be one of"), "{text}");
        }
    }
    let path = dir.path().join("secret");
    let text = get(&site, &format!("/log/?logType={}", path.display()));
    assert!(text.contains("Error: Log type must be one of"), "{text}");
}

/// `gzip` can append to a file, and Java reads all of it.
#[test]
fn a_packed_file_can_have_several_parts() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("stdout-1.gz"), [packed("one "), packed("two")].concat()).unwrap();
    // The one that is not packed comes first, whatever the order in the folder is.
    fs::write(dir.path().join("stdout-1"), "zero ").unwrap();
    let (site, _store) = server(dir.path());
    assert!(get(&site, "/log/?logType=stdout").ends_with("====\nzero one two"));
}

/// The page's script asks for the text before `start`, so a shorter answer must end there.
#[test]
fn a_huge_length_gives_the_end_of_the_log() {
    const MOST: u64 = 16 << 20;
    const MOST_OF_PAGE: u64 = 1 << 20;
    let dir = tempfile::tempdir().unwrap();
    let mut file = fs::File::create(dir.path().join("stdout")).unwrap();
    file.set_len(3 * MOST).unwrap();
    std::io::Seek::seek(&mut file, std::io::SeekFrom::End(0)).unwrap();
    file.write_all(b"end").unwrap();
    let (site, _store) = server(dir.path());
    let text = get(&site, "/log/?logType=stdout&byteLength=2147483647");
    let (start, end) = (2 * MOST + 3, 3 * MOST + 3);
    assert!(text.starts_with(&format!("==== Bytes {start}-{end} of {end} of")));
    assert!(text.ends_with("end"));
    let page = get(&site, "/logPage/?logType=stdout&byteLength=2147483647");
    let start = end - MOST_OF_PAGE;
    let script = format!(
        "initLogPage('?self&logType=stdout', {MOST_OF_PAGE}, {start}, {end}, {end}, {MOST});"
    );
    assert!(page.contains(&script) && page.contains("end</pre>"));
    // What "Load More" asks for then ends where the page starts.
    let offset = start - MOST;
    let text = get(&site, &format!("/log/?logType=stdout&offset={offset}&byteLength={MOST}"));
    assert!(text.starts_with(&format!("==== Bytes {offset}-{start} of {end} of")));
}

/// Java ignores what follows the packed text, such as zeros.
#[test]
fn a_packed_file_can_have_more_after_its_end() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("stdout-1.gz");
    let (site, _store) = server(dir.path());
    for more in [&[0][..], &[0; 100_000], b"text that is not packed", &[0x1f, 0x8b, 8]] {
        fs::write(&file, [&packed("one "), &packed("two"), more].concat()).unwrap();
        assert!(get(&site, "/log/?logType=stdout").ends_with("====\none two"));
        assert!(get(&site, "/log/?logType=stdout&offset=5&byteLength=1").ends_with("====\nw"));
    }
    for broken in [b"zeros".to_vec(), Vec::new(), packed("one")[..15].to_vec()] {
        fs::write(&file, broken).unwrap();
        assert!(get(&site, "/log/?logType=stdout").contains("Error getting logs due to"));
    }
}

#[test]
fn a_packed_file_can_be_replaced_by_one_of_the_same_size() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("stdout-1.gz");
    let (site, _store) = server(dir.path());
    let (short, long) = (packed(&"a".repeat(1000)), packed(&"a".repeat(1010)));
    assert_eq!(short.len(), long.len());
    fs::write(&file, short).unwrap();
    assert!(get(&site, "/log/?logType=stdout").contains(" 0-1000 of 1000 "));
    // The clock of the file system has steps of some milliseconds.
    std::thread::sleep(std::time::Duration::from_millis(50));
    fs::write(&file, long).unwrap();
    assert!(get(&site, "/log/?logType=stdout").contains(" 0-1010 of 1010 "));
}

/// Nobody has to keep the output of the server in a file.
#[test]
fn without_a_folder_the_last_messages_are_shown() {
    let (site, _store) = site("api/tests/rules/logs", "");
    shs_api::report("a problem with <a log>");
    let text = get(&site, "/log/?self&logType=out");
    assert!(
        text.contains(" of out ====\n") && text.contains("Z a problem with <a log>\n"),
        "{text}"
    );
    assert!(get(&site, "/logPage/?self&logType=out").contains("a problem with &lt;a log&gt;"));
    assert!(get(&site, "/log/?self&logType=out&byteLength=3").ends_with("====\ng>\n"));
}
