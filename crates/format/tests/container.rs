use shs_format::container::{BlockKind, Reader, Writer, pack};
use shs_format::proto::{App, JobData, Jobs};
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
    // What the plugin wrote is the only copy, so this must not say to delete it.
    assert!(reader.read(BlockKind::App, 0, 0).unwrap_err().to_string().ends_with("is damaged"));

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
    let (done, running) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_sample(done.path());
    let mut writer = Writer::create(running.path()).unwrap();
    writer.add(BlockKind::Tasks, 1, 0, b"stage 1").unwrap();
    let mut save = writer.save().unwrap();
    save.add(BlockKind::App, 0, 0, b"running").unwrap();
    save.finish().unwrap();
    drop(writer);
    for dir in [done.path(), running.path()] {
        let reader = Reader::open(dir).unwrap();
        reader.read(BlockKind::App, 0, 0).unwrap().unwrap();
        reader.read(BlockKind::Tasks, 1, 0).unwrap();
        let open = fs::read_dir("/proc/self/fd").unwrap().filter_map(|file| {
            let path = fs::read_link(file.unwrap().path()).ok()?;
            path.starts_with(dir).then_some(path)
        });
        assert_eq!(open.collect::<Vec<_>>(), Vec::<std::path::PathBuf>::new());
    }
}

#[test]
fn a_new_writer_does_not_mix_with_what_an_old_one_saved() {
    let dir = tempfile::tempdir().unwrap();
    let start = |text: &[u8]| {
        let mut writer = Writer::create(dir.path()).unwrap();
        writer.add(BlockKind::Tasks, 1, 0, text).unwrap();
        writer
    };
    let mut old = start(b"old");
    old.save().unwrap().finish().unwrap();
    drop(old);
    let reader = Reader::open(dir.path()).unwrap();
    let read = |reader: &Reader| reader.read(BlockKind::Tasks, 1, 0);
    let replaced = || {
        let error = format!("{:#}", read(&reader).unwrap_err());
        assert!(error.contains("damaged, or was written again"), "{error}");
    };

    let mut new = start(b"new");
    replaced(); // the new file is still too short
    let mut save = new.save().unwrap();
    replaced();
    assert!(Reader::open(dir.path()).is_err());
    save.add(BlockKind::App, 0, 0, b"running").unwrap();
    save.finish().unwrap();
    replaced();
    assert_eq!(read(&Reader::open(dir.path()).unwrap()).unwrap().unwrap(), b"new");
    new.finish().unwrap();
    replaced();
}

#[test]
fn what_was_saved_can_be_read_until_another_writer_ends() {
    let dir = tempfile::tempdir().unwrap();
    let mut first = Writer::create(dir.path()).unwrap();
    first.add(BlockKind::Tasks, 1, 0, b"first").unwrap();
    first.save().unwrap().finish().unwrap();
    let reader = Reader::open(dir.path()).unwrap();
    first.finish().unwrap();
    let mut second = Writer::create(dir.path()).unwrap();
    second.add(BlockKind::Tasks, 1, 0, b"other").unwrap();
    second.save().unwrap().finish().unwrap();
    assert_eq!(reader.read(BlockKind::Tasks, 1, 0).unwrap().unwrap(), b"first");
    second.finish().unwrap();
    assert!(reader.read(BlockKind::Tasks, 1, 0).is_err());
}

#[test]
fn an_application_can_be_opened_and_read_while_it_ends() {
    use std::sync::atomic::{AtomicBool, Ordering};
    for _ in 0..300 {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = Writer::create(dir.path()).unwrap();
        writer.add(BlockKind::Tasks, 1, 0, b"stage 1").unwrap();
        writer.save().unwrap().finish().unwrap();
        let ended = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..3 {
                scope.spawn(|| {
                    while !ended.load(Ordering::Relaxed) {
                        let reader = Reader::open(dir.path()).unwrap();
                        let stage = reader.read(BlockKind::Tasks, 1, 0).unwrap().unwrap();
                        assert_eq!(stage, b"stage 1");
                    }
                });
            }
            writer.add(BlockKind::Tasks, 2, 0, b"stage 2").unwrap();
            writer.save().unwrap().finish().unwrap();
            writer.finish().unwrap();
            ended.store(true, Ordering::Relaxed);
        });
    }
}

#[test]
fn only_the_owner_and_group_can_read_the_files() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let mode = |name| fs::metadata(dir.path().join(name)).unwrap().permissions().mode() & 0o777;
    let mut writer = Writer::create(dir.path()).unwrap();
    writer.save().unwrap().finish().unwrap();
    assert_eq!((mode("app.shs.tmp"), mode("index.shs")), (0o660, 0o660));
    writer.finish().unwrap();
    assert_eq!(mode("app.shs"), 0o660);
}

/// Also not for the moment between creating a file and setting its mode.
#[test]
fn others_can_never_read_the_files() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let ended = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let look = scope.spawn(|| {
            let mut modes = 0;
            while !ended.load(Ordering::Relaxed) {
                if let Ok(meta) = fs::metadata(dir.path().join("app.shs.tmp")) {
                    modes |= meta.permissions().mode();
                }
            }
            modes
        });
        for _ in 0..3000 {
            drop(Writer::create(dir.path()).unwrap());
        }
        ended.store(true, Ordering::Relaxed);
        assert_eq!(look.join().unwrap() & 0o007, 0);
    });
}

#[test]
fn what_was_saved_can_be_read_while_the_writer_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let read = |reader: &Reader, stage| reader.read(BlockKind::Tasks, stage, 0).unwrap();
    let app = |reader: &Reader| reader.read(BlockKind::App, 0, 0).unwrap().unwrap();
    let save = |writer: &mut Writer, text: &[u8]| {
        let mut save = writer.save().unwrap();
        assert_eq!(save.read(BlockKind::Tasks, 1, 0).unwrap().unwrap(), b"stage 1");
        save.add(BlockKind::App, 0, 0, text).unwrap();
        assert_eq!(save.read(BlockKind::App, 0, 0).unwrap().unwrap(), text);
        save.finish().unwrap();
        Reader::open(dir.path()).unwrap()
    };
    let mut writer = Writer::create(dir.path()).unwrap();
    writer.add(BlockKind::Tasks, 1, 0, b"stage 1").unwrap();
    let first = save(&mut writer, b"running");
    writer.add(BlockKind::Tasks, 2, 0, b"stage 2").unwrap();
    let second = save(&mut writer, b"still running");
    writer.add(BlockKind::App, 0, 0, b"done").unwrap();
    writer.finish().unwrap();

    // Those who opened it before still see the same.
    assert_eq!((app(&first), read(&first, 2)), (b"running".to_vec(), None));
    assert_eq!(app(&second), b"still running");
    for reader in [&first, &second, &Reader::open(dir.path()).unwrap()] {
        assert_eq!(read(reader, 1).unwrap(), b"stage 1");
    }
    assert_eq!(app(&Reader::open(dir.path()).unwrap()), b"done");
    let names = fs::read_dir(dir.path()).unwrap().map(|entry| entry.unwrap().file_name());
    assert_eq!(names.collect::<Vec<_>>(), ["app.shs"]);
}

#[test]
fn what_was_saved_stays_when_the_writer_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(dir.path()).unwrap();
    writer.add(BlockKind::Tasks, 1, 0, b"stage 1").unwrap();
    writer.save().unwrap().finish().unwrap();
    drop(writer.save().unwrap()); // one that failed
    drop(writer);
    let reader = Reader::open(dir.path()).unwrap();
    assert_eq!(reader.read(BlockKind::Tasks, 1, 0).unwrap().unwrap(), b"stage 1");

    let part = fs::OpenOptions::new().write(true).open(dir.path().join("app.shs.tmp")).unwrap();
    part.set_len(8).unwrap();
    let error = Reader::open(dir.path()).err().unwrap().to_string();
    assert!(error.contains("damaged index"), "{error}");
}

#[test]
fn a_new_writer_removes_the_rest_of_a_killed_save() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("index.shs.tmp"), "half").unwrap();
    Writer::create(dir.path()).unwrap().finish().unwrap();
    let names = fs::read_dir(dir.path()).unwrap().map(|entry| entry.unwrap().file_name());
    assert_eq!(names.collect::<Vec<_>>(), ["app.shs"]);
}

#[test]
fn nothing_is_left_when_the_first_save_fails() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(dir.path()).unwrap();
    drop(writer.save().unwrap());
    drop(writer);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);

    // It also can't be created.
    let mut writer = Writer::create(dir.path()).unwrap();
    fs::create_dir(dir.path().join("index.shs.tmp")).unwrap();
    assert!(writer.save().is_err());
    drop(writer);
    assert!(!dir.path().join("app.shs.tmp").exists());
}

/// Everyone who runs jobs can put such things there, and reading them would never end.
#[test]
fn only_files_are_read() {
    let dir = tempfile::tempdir().unwrap();
    let running = |name: &str| {
        let dir = dir.path().join(name);
        let mut writer = Writer::create(&dir).unwrap();
        writer.add(BlockKind::Tasks, 1, 0, b"stage 1").unwrap();
        writer.save().unwrap().finish().unwrap();
        std::mem::forget(writer);
        dir
    };
    let fifo = |path: &std::path::Path| {
        let _ = fs::remove_file(path);
        assert!(std::process::Command::new("mkfifo").arg(path).status().unwrap().success());
    };
    for name in ["app.shs", "app.shs.tmp", "index.shs"] {
        let dir = running(name);
        let reader = Reader::open(&dir).unwrap();
        fifo(&dir.join(name));
        let error = format!("{:#}", Reader::open(&dir).err().unwrap());
        assert!(error.contains(name) && error.ends_with("not a file"), "{error}");
        assert_eq!(reader.read(BlockKind::Tasks, 1, 0).is_ok(), name != "app.shs.tmp");
    }
    let endless = running("endless");
    fs::remove_file(endless.join("index.shs")).unwrap();
    std::os::unix::fs::symlink("/dev/zero", endless.join("index.shs")).unwrap();
    assert!(Reader::open(&endless).is_err());
}

/// A small file could take all memory of the server otherwise.
#[test]
fn a_block_that_unpacks_to_far_too_much_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(dir.path()).unwrap();
    let job = |size: usize| JobData { name: "x".repeat(size), ..Default::default() };
    let app = App { name: "x".repeat(20 << 20), ..Default::default() };
    writer.add(BlockKind::App, 0, 0, &pack(&app).unwrap()).unwrap();
    // As for many jobs with the same long description.
    let jobs = Jobs { jobs: vec![job(200 << 10); 1000] };
    writer.add(BlockKind::Jobs, 0, 0, &pack(&jobs).unwrap()).unwrap();
    let stages = Jobs { jobs: vec![job(300 << 20)] };
    writer.add(BlockKind::Stages, 0, 0, &pack(&stages).unwrap()).unwrap();
    writer.finish().unwrap();
    let reader = Reader::open(dir.path()).unwrap();
    for error in [
        reader.message::<App>(BlockKind::App, 0, 0).err(),
        reader.message::<Jobs>(BlockKind::Stages, 0, 0).err(),
    ] {
        let error = error.unwrap().to_string();
        assert!(error.contains("app.shs would take over"), "{error}");
    }
    let jobs: Jobs = reader.message(BlockKind::Jobs, 0, 0).unwrap().unwrap();
    assert_eq!(jobs.jobs.len(), 1000);
}
