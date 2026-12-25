use lz4_flex::block::compress;
use shs_replay::log::{self, EventLog};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

fn folder(names: &[&str]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for name in names {
        fs::write(dir.path().join(name), "").unwrap();
    }
    dir
}

fn names(files: &[PathBuf]) -> Vec<&str> {
    files.iter().map(|path| path.file_name().unwrap().to_str().unwrap()).collect()
}

#[test]
fn rolling_files_come_in_number_order() {
    let dir = folder(&["events_10_app", "events_9_app", "appstatus_app", "events_8_app.zstd"]);
    let log = EventLog::find(dir.path()).unwrap();
    assert_eq!(names(&log.files), ["events_8_app.zstd", "events_9_app", "events_10_app"]);
    assert_eq!(log.all_files.len(), 4);
    assert!(log.completed);
}

#[test]
fn a_compacted_file_replaces_the_ones_before_it() {
    let dir = folder(&[
        "appstatus_app.inprogress",
        "events_1_app.lz4.compact",
        "events_2_app.lz4",
        "events_3_app.lz4",
        "events_3_app.lz4.compact",
        "events_4_app.lz4",
    ]);
    let log = EventLog::find(dir.path()).unwrap();
    assert_eq!(names(&log.files), ["events_3_app.lz4.compact", "events_4_app.lz4"]);
    assert!(!log.completed);
}

#[test]
fn a_single_file_tells_by_its_name_whether_it_is_complete() {
    let dir = folder(&["app.zstd", "app.zstd.inprogress"]);
    assert!(EventLog::find(&dir.path().join("app.zstd")).unwrap().completed);
    assert!(!EventLog::find(&dir.path().join("app.zstd.inprogress")).unwrap().completed);
}

#[test]
fn rejects_folders_with_missing_files() {
    for (names, message) in [
        (&["events_1_app", "events_3_app", "appstatus_app"][..], "events_3 follows events_1"),
        (&["events_1_app", "events_1_app.zstd", "appstatus_app"], "events_1 follows events_1"),
        (&["events_1_app"], "no appstatus file"),
        (&["appstatus_app"], "no event files"),
    ] {
        let error = EventLog::find(folder(names).path()).unwrap_err().to_string();
        assert!(error.contains(message), "{error}");
    }
}

fn read(path: &Path, cut_off_is_end: bool) -> std::io::Result<Vec<u8>> {
    let mut text = Vec::new();
    log::open(path, cut_off_is_end).unwrap().read_to_end(&mut text)?;
    Ok(text)
}

fn lz4_block(method: u8, packed: &[u8], len: usize) -> Vec<u8> {
    let sizes = [packed.len() as u32, len as u32, 0].map(u32::to_le_bytes).concat();
    [b"LZ4Block", &[method][..], &sizes, packed].concat()
}

/// "hello hello hello " twice, in two streams, as each codec writes it.
fn packed(codec: &str) -> Vec<u8> {
    let text = b"hello hello hello ";
    let one = match codec {
        "zstd" => zstd::encode_all(&text[..], 1).unwrap(),
        "lz4" => [
            lz4_block(0x26, &compress(&text[..12]), 12),
            lz4_block(0x16, &text[12..], 6),
            lz4_block(0x16, b"", 0),
        ]
        .concat(),
        "snappy" => {
            let block = snap::raw::Encoder::new().compress_vec(text).unwrap();
            let len = (block.len() as u32).to_be_bytes();
            [b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01", &len[..], &block].concat()
        }
        // "hello " as new bytes, then a copy of 10 bytes from 6 back, then the last two.
        "lzf" => b"ZV\x01\0\x0d\0\x12\x05hello \xe0\x01\x05\x01o ".to_vec(),
        _ => unreachable!(),
    };
    [one.clone(), one].concat()
}

#[test]
fn unpacks_every_codec_of_spark() {
    let dir = tempfile::tempdir().unwrap();
    let text = b"hello hello hello ".repeat(2);
    for codec in ["zstd", "lz4", "snappy", "lzf"] {
        let packed = packed(codec);
        for name in [format!("app.{codec}"), format!("app.{codec}.inprogress.compact")] {
            let path = dir.path().join(name);
            fs::write(&path, &packed).unwrap();
            assert_eq!(read(&path, false).unwrap(), text, "{codec}");
        }
        // Without its end, the file is an error or gives what comes before the cut.
        let path = dir.path().join(format!("app.{codec}"));
        fs::write(&path, &packed[..packed.len() - 1]).unwrap();
        assert!(read(&path, false).is_err(), "{codec}");
        let start = read(&path, true).unwrap();
        assert!(start.len() >= 18 && text.starts_with(&start), "{codec}: {start:?}");
    }
    fs::write(dir.path().join("app.br"), "").unwrap();
    let error = log::open(&dir.path().join("app.br"), false).err().unwrap().to_string();
    assert!(error.contains("unknown event log codec br"), "{error}");
}

#[test]
fn damaged_blocks_are_errors() {
    let dir = tempfile::tempdir().unwrap();
    for codec in ["lz4", "snappy", "lzf"] {
        let good = packed(codec);
        let path = dir.path().join(format!("app.{codec}"));
        for position in 0..good.len() {
            for value in [0, 0x7f, 0xff] {
                let mut bad = good.clone();
                bad[position] = value;
                fs::write(&path, bad).unwrap();
                let _ = read(&path, false); // must not panic
            }
        }
        fs::write(&path, "no such block, but long enough").unwrap();
        assert!(read(&path, false).is_err(), "{codec}");
    }
}

#[test]
fn chunks_never_split_a_line() {
    let text = b"aaaa\nbb\ncccccccccccccccccccc\nd";
    let (mut input, mut carry, mut chunk) = (&text[..], Vec::new(), Vec::new());
    let mut chunks = Vec::new();
    while log::next_chunk(&mut input, &mut carry, &mut chunk, 6).unwrap() {
        chunks.push(String::from_utf8(chunk.clone()).unwrap());
    }
    assert_eq!(chunks.concat().as_bytes(), text);
    assert!(chunks[..chunks.len() - 1].iter().all(|c| c.ends_with('\n')), "{chunks:?}");
}
