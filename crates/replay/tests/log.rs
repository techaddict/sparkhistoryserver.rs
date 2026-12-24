use shs_replay::log;
use std::fs;
use std::io::Read;

#[test]
fn rolling_files_come_in_number_order() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["events_10_app", "events_9_app", "appstatus_app", "events_1_app.zstd"] {
        fs::write(dir.path().join(name), "").unwrap();
    }
    let names: Vec<_> =
        log::files(dir.path()).unwrap().iter().map(|p| p.file_name().unwrap().to_owned()).collect();
    assert_eq!(names, ["events_1_app.zstd", "events_9_app", "events_10_app"]);
}

#[test]
fn opens_plain_and_zstd_and_names_other_codecs() {
    let dir = tempfile::tempdir().unwrap();
    let packed = zstd::encode_all(&b"hello"[..], 1).unwrap();
    for (name, bytes) in [("app", &b"hello"[..]), ("app.zstd.inprogress", &packed)] {
        fs::write(dir.path().join(name), bytes).unwrap();
        let mut text = String::new();
        log::open(&dir.path().join(name)).unwrap().read_to_string(&mut text).unwrap();
        assert_eq!(text, "hello", "{name}");
    }
    fs::write(dir.path().join("app.lz4"), "").unwrap();
    let error = log::open(&dir.path().join("app.lz4")).err().unwrap().to_string();
    assert!(error.contains("lz4"), "{error}");
}

#[test]
fn chunks_never_split_a_line() {
    let text = b"aaaa\nbb\ncccccccc\nd";
    let (mut input, mut carry, mut chunk) = (&text[..], Vec::new(), Vec::new());
    let mut chunks = Vec::new();
    while log::next_chunk(&mut input, &mut carry, &mut chunk, 6).unwrap() {
        chunks.push(String::from_utf8(chunk.clone()).unwrap());
    }
    assert_eq!(chunks.concat().as_bytes(), text);
    assert!(chunks[..chunks.len() - 1].iter().all(|c| c.ends_with('\n')), "{chunks:?}");
}
