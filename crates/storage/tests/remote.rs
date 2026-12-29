//! Needs an empty folder on real storage, and the settings to reach it:
//! `SHS_TEST_FOLDER=s3a://bucket/test SHS_TEST_SETTINGS='fs.s3a.endpoint=http://127.0.0.1:9000 ...'
//! cargo test -p shs-storage -- --ignored`
use shs_format::container::Reader;
use shs_format::place::{Entry, Place};
use shs_storage::Storage;
use std::ffi::OsStr;
use std::io::Read;

fn folder() -> Place {
    let settings = std::env::var("SHS_TEST_SETTINGS").unwrap_or_default();
    let settings = settings.split_whitespace().filter_map(|setting| setting.split_once('='));
    let settings = settings.map(|(name, value)| (name.to_owned(), value.to_owned())).collect();
    let folder = std::env::var("SHS_TEST_FOLDER").expect("SHS_TEST_FOLDER is set");
    Storage::new(settings).place(&folder).unwrap()
}

fn names(found: &[Entry]) -> Vec<&OsStr> {
    let mut names: Vec<_> = found.iter().map(|entry| &*entry.name).collect();
    names.sort();
    names
}

#[test]
#[ignore = "needs S3 or HDFS"]
fn files_come_back_as_they_were() {
    let (dir, base) = (tempfile::tempdir().unwrap(), folder().join("files"));
    let from = dir.path().join("file");
    for (name, size) in [("empty", 0), ("a b=c%20é+", 5), ("large", (40 << 20) + 3)] {
        let bytes: Vec<u8> = (0..size).map(|at: usize| (at / 251 + at) as u8).collect();
        std::fs::write(&from, &bytes).unwrap();
        let place = base.join("one").join(name);
        assert!(place.entry().unwrap().is_none(), "{place} is there from another run");
        place.put(&from).unwrap();
        place.put(&from).unwrap(); // in place of the other
        let entry = place.entry().unwrap().unwrap();
        assert_eq!(
            (entry.name.to_str(), entry.folder, entry.size),
            (Some(name), false, size as u64)
        );
        let mut read = Vec::new();
        place.open().unwrap().read_to_end(&mut read).unwrap();
        assert!(read == bytes, "{name}");
        assert!(place.start(1000).unwrap() == bytes[..size.min(1000)], "{name}");
    }
    let one = base.join("one").list().unwrap();
    assert_eq!(names(&one), ["a b=c%20é+", "empty", "large"]);
    assert!(base.join("one").entry().unwrap().unwrap().folder);
    let folders = base.folders(&|_| false).unwrap();
    assert_eq!(folders.len(), 1);
    assert_eq!(folders[0].0.name, "one");
    assert_eq!(names(folders[0].1.as_ref().unwrap().as_ref().unwrap()), names(&one));
    // A reader of history files looks again when a file is gone.
    let error = base.join("none").open().err().unwrap();
    let error = error.downcast_ref::<std::io::Error>().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    assert!(Reader::open(base.join("none")).is_err());
    for entry in one {
        base.join("one").join(entry.name).remove().unwrap();
    }
    assert!(base.join("one").list().is_ok_and(|left| left.is_empty()));
}
