use shs_format::container::{BlockKind, Reader, Writer};
use std::fs;

fn write_sample(dir: &std::path::Path) {
    let mut writer = Writer::create(dir).unwrap();
    writer.add(BlockKind::App, 0, 0, b"app").unwrap();
    writer.add(BlockKind::Tasks, 7, 1, b"tasks of stage 7").unwrap();
    writer.finish().unwrap();
}

#[test]
fn reads_back_each_block_by_key() {
    let dir = tempfile::tempdir().unwrap();
    write_sample(dir.path());
    let reader = Reader::open(dir.path()).unwrap();
    assert_eq!(reader.read(BlockKind::App, 0, 0).unwrap().unwrap(), b"app");
    assert_eq!(reader.read(BlockKind::Tasks, 7, 1).unwrap().unwrap(), b"tasks of stage 7");
    assert!(reader.read(BlockKind::Tasks, 8, 0).unwrap().is_none());
}

#[test]
fn a_block_can_only_be_added_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(dir.path()).unwrap();
    writer.add(BlockKind::Tasks, 1, 0, b"first").unwrap();
    let error = writer.add(BlockKind::Tasks, 1, 0, b"second").unwrap_err().to_string();
    assert!(error.contains("already added"), "{error}");
}

#[test]
fn unfinished_file_is_not_visible() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(dir.path()).unwrap();
    writer.add(BlockKind::App, 0, 0, b"app").unwrap();
    assert!(!dir.path().join("app.shs").exists());
    drop(writer);
    assert!(Reader::open(dir.path()).is_err());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn damage_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    write_sample(dir.path());
    let path = dir.path().join("app.shs");
    let good = fs::read(&path).unwrap();

    let mut bad_block = good.clone();
    bad_block[8] ^= 1;
    fs::write(&path, &bad_block).unwrap();
    let reader = Reader::open(dir.path()).unwrap();
    assert!(reader.read(BlockKind::App, 0, 0).unwrap_err().to_string().contains("damaged"));

    let mut bad_index = good.clone();
    bad_index[good.len() - 13] ^= 1; // the last byte before the 12-byte trailer
    fs::write(&path, &bad_index).unwrap();
    let error = Reader::open(dir.path()).err().unwrap().to_string();
    assert!(error.contains("damaged index"), "{error}");

    fs::write(&path, &good[..good.len() - 1]).unwrap();
    assert!(Reader::open(dir.path()).is_err());

    let mut newer = good;
    newer[4] = 9;
    fs::write(&path, &newer).unwrap();
    let error = Reader::open(dir.path()).err().unwrap().to_string();
    assert!(error.contains("format version 9"), "{error}");
}

#[test]
fn a_block_can_be_read_back_and_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(dir.path()).unwrap();
    assert!(writer.read(BlockKind::Tasks, 1, 0).unwrap().is_none());
    writer.add(BlockKind::Tasks, 1, 0, b"first").unwrap();
    writer.add(BlockKind::Tasks, 2, 0, b"other").unwrap();
    assert_eq!(writer.read(BlockKind::Tasks, 1, 0).unwrap().unwrap(), b"first");
    writer.replace(BlockKind::Tasks, 1, 0, b"second").unwrap();
    writer.finish().unwrap();
    let reader = Reader::open(dir.path()).unwrap();
    assert_eq!(reader.read(BlockKind::Tasks, 1, 0).unwrap().unwrap(), b"second");
    assert_eq!(reader.read(BlockKind::Tasks, 2, 0).unwrap().unwrap(), b"other");
}

/// A server has a reader for each application, and there can be more than it may open files.
#[test]
#[cfg(target_os = "linux")]
fn a_reader_keeps_no_file_open() {
    let dir = tempfile::tempdir().unwrap();
    write_sample(dir.path());
    let reader = Reader::open(dir.path()).unwrap();
    reader.read(BlockKind::App, 0, 0).unwrap();
    let open = fs::read_dir("/proc/self/fd").unwrap().filter_map(|file| {
        let path = fs::read_link(file.unwrap().path()).ok()?;
        path.starts_with(dir.path()).then_some(path)
    });
    assert_eq!(open.collect::<Vec<_>>(), Vec::<std::path::PathBuf>::new());
}
