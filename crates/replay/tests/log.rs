use lz4_flex::block::compress;
use shs_format::place::Place;
use shs_replay::log::{self, EventLog};
use std::fs;
use std::io::{ErrorKind, Read};
use std::path::Path;

fn folder(names: &[&str]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for name in names {
        fs::write(dir.path().join(name), "").unwrap();
    }
    dir
}

fn names(files: &[Place]) -> Vec<String> {
    files.iter().map(|path| path.name().into_owned()).collect()
}

#[test]
fn rolling_files_come_in_number_order() {
    let dir = folder(&["events_10_app", "events_9_app", "appstatus_app", "events_8_app.zstd"]);
    let log = EventLog::find(dir.path()).unwrap();
    assert_eq!(names(&log.files), ["events_8_app.zstd", "events_9_app", "events_10_app"]);
    assert_eq!(log.all_files().unwrap().len(), 4);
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
    log::open(&path.into(), cut_off_is_end).unwrap().read_to_end(&mut text)?;
    Ok(text)
}

fn lz4_block(method: u8, packed: &[u8], len: usize, checksum: u32) -> Vec<u8> {
    let sizes = [packed.len() as u32, len as u32, checksum].map(u32::to_le_bytes).concat();
    [b"LZ4Block", &[method][..], &sizes, packed].concat()
}

/// "hello hello hello " twice, in two streams, as each codec writes it.
fn packed(codec: &str) -> Vec<u8> {
    let text = b"hello hello hello ";
    let one = match codec {
        "zstd" => zstd::encode_all(&text[..], 1).unwrap(),
        "lz4" => [
            // The checksums are from lz4-java.
            lz4_block(0x26, &compress(&text[..12]), 12, 0xf13799d),
            lz4_block(0x16, &text[12..], 6, 0xce00981),
            lz4_block(0x16, b"", 0, 0),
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
        // For lz4 only the end mark is cut, which Spark does not need.
        assert_eq!(read(&path, false).ok(), (codec == "lz4").then(|| text.clone()), "{codec}");
        let start = read(&path, true).unwrap();
        assert!(start.len() >= 18 && text.starts_with(&start), "{codec}: {start:?}");
    }
    fs::write(dir.path().join("app.br"), "").unwrap();
    let error =
        log::open(&Place::from(&dir.path().join("app.br")), false).err().unwrap().to_string();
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

/// Spark can't read such a file either.
#[test]
fn a_changed_byte_in_an_lz4_block_is_noticed() {
    let dir = tempfile::tempdir().unwrap();
    let (path, good) = (dir.path().join("app.lz4.inprogress"), packed("lz4"));
    // The text of 100 bytes also needs the part of the checksum for 16 bytes at a time.
    let long = [good, lz4_block(0x10, &[b'x'; 100], 100, 0x1d674fd)].concat();
    fs::write(&path, &long).unwrap();
    let text = read(&path, false).unwrap();
    assert_eq!(text.len(), 136);
    for position in 0..long.len() {
        // The level in the lower half of the method only says how large a block may be.
        let is_method = long[..position].ends_with(b"LZ4Block");
        let mut bad = long.clone();
        // And that of the first byte of a block that copies nothing has no meaning.
        bad[position] ^= if is_method || [21, 103].contains(&position) { 0x40 } else { 1 };
        fs::write(&path, bad).unwrap();
        assert!(read(&path, false).is_err(), "{position}");
        // A wrong size can be past the end, as when the application was killed.
        match read(&path, true) {
            Ok(start) => assert!(text.starts_with(&start), "{position}"),
            Err(error) => assert_eq!(error.kind(), ErrorKind::InvalidData, "{position}"),
        }
    }
    // A block larger than its level allows, bytes for an empty one, and sizes that differ.
    for bad in [
        lz4_block(0x10, &[b'x'; 1025], 1025, 0),
        lz4_block(0x10, b"x", 0, 0),
        lz4_block(0x20, b"", 9, 0),
        lz4_block(0x10, b"hello x", 6, 0xce00981),
        lz4_block(0x10, b"", 0, 1),
    ] {
        fs::write(&path, bad).unwrap();
        assert_eq!(read(&path, true).unwrap_err().kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn a_part_of_a_block_header_ends_lz4_and_snappy() {
    let dir = tempfile::tempdir().unwrap();
    for (codec, header) in [("lz4", 21), ("snappy", 4)] {
        let (path, packed) = (dir.path().join(format!("app.{codec}")), packed(codec));
        for more in 0..header {
            fs::write(&path, [&packed[..], &packed[..more]].concat()).unwrap();
            assert_eq!(read(&path, false).unwrap(), b"hello hello hello ".repeat(2), "{codec}");
        }
    }
}

#[test]
fn a_block_cannot_claim_a_huge_size() {
    let dir = tempfile::tempdir().unwrap();
    let huge = 0xffff_fff0_u32;
    let snappy_block = |block: &[u8]| [&(block.len() as u32).to_be_bytes(), block].concat();
    for (codec, bad) in [
        (
            "lz4",
            [&lz4_block(0x26, b"", 9, 0)[..9], &huge.to_le_bytes(), &[9, 0, 0, 0], &[0; 4]]
                .concat(),
        ),
        ("snappy", huge.to_be_bytes().to_vec()),
        ("snappy", snappy_block(b"\xff\xff\xff\xff\x0f\0a")), // unpacked size
    ] {
        let path = dir.path().join(format!("app.{codec}"));
        fs::write(&path, [bad, vec![0; 100]].concat()).unwrap();
        // It would be `UnexpectedEof` if the block had been read.
        assert_eq!(read(&path, true).unwrap_err().kind(), ErrorKind::InvalidData, "{codec}");
    }
}

#[test]
fn lines_over_the_limit_are_not_kept() {
    let long = "x".repeat(1000);
    let text = format!("a\n{long}\nb\r\n{long}{long}\n\nc\n{long}");
    let (mut input, mut carry, mut chunk) = (text.as_bytes(), Vec::new(), Vec::new());
    let mut chunks = Vec::new();
    while log::next_chunk(&mut input, &mut carry, &mut chunk, 7, 20).unwrap() {
        assert!(chunk.len() < 40, "{}", chunk.len());
        chunks.extend_from_slice(&chunk);
    }
    // They still count as lines.
    assert_eq!(String::from_utf8(chunks).unwrap(), "a\n\nb\r\n\n\nc\n");
}

#[test]
fn chunks_never_split_a_line() {
    let text = b"aaaa\nbb\ncccccccccccccccccccc\nd";
    let (mut input, mut carry, mut chunk) = (&text[..], Vec::new(), Vec::new());
    let mut chunks = Vec::new();
    while log::next_chunk(&mut input, &mut carry, &mut chunk, 6, 100).unwrap() {
        chunks.push(String::from_utf8(chunk.clone()).unwrap());
    }
    assert_eq!(chunks.concat().as_bytes(), text);
    assert!(chunks[..chunks.len() - 1].iter().all(|c| c.ends_with('\n')), "{chunks:?}");
}
