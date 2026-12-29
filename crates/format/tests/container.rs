mod common;

use common::Fake;
use shs_format::container::{
    BlockKind, LEFT_OVER, Reader, Writer, kept_name, pack, remove_left_overs,
};
use shs_format::place::{Place, is_denied};
use shs_format::proto::{App, JobData, Jobs, RddGraph, SharedBlock, SqlDetail, StageId, Stages};
use std::fs::{self, Permissions};
use std::os::unix::fs::PermissionsExt;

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

/// A server that doesn't know them would show too few tasks, and must refuse the file instead.
#[test]
fn only_a_file_with_task_parts_has_the_newer_version() {
    let dir = tempfile::tempdir().unwrap();
    let version = |name| fs::read(dir.path().join(name)).unwrap()[4];
    write_sample(dir.path());
    assert_eq!(version("app.shs"), 4);

    let mut writer = Writer::create(dir.path()).unwrap();
    writer.add(BlockKind::App, 0, 0, b"app").unwrap();
    writer.save([]).unwrap().finish().unwrap();
    assert_eq!(version("index.shs"), 4);
    writer.add(BlockKind::TaskPart, 7, 0, b"tasks").unwrap();
    writer.save([]).unwrap().finish().unwrap();
    assert_eq!(version("index.shs"), 5);
    fs::remove_file(dir.path().join("app.shs")).unwrap();
    let read = || Reader::open(dir.path()).unwrap().read(BlockKind::TaskPart, 7, 0).unwrap();
    assert_eq!(read().unwrap(), b"tasks");
    writer.finish().unwrap();
    assert_eq!((version("app.shs"), read().unwrap()), (5, b"tasks".to_vec()));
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
    let mut save = writer.save([]).unwrap();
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
    old.save([]).unwrap().finish().unwrap();
    drop(old);
    let reader = Reader::open(dir.path()).unwrap();
    let read = |reader: &Reader| reader.read(BlockKind::Tasks, 1, 0);
    let replaced = || {
        let error = format!("{:#}", read(&reader).unwrap_err());
        assert!(error.contains("damaged, or was written again"), "{error}");
    };

    let mut new = start(b"new");
    replaced(); // the new file is still too short
    let mut save = new.save([]).unwrap();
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
    first.save([]).unwrap().finish().unwrap();
    let reader = Reader::open(dir.path()).unwrap();
    first.finish().unwrap();
    let mut second = Writer::create(dir.path()).unwrap();
    second.add(BlockKind::Tasks, 1, 0, b"other").unwrap();
    second.save([]).unwrap().finish().unwrap();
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
        writer.save([]).unwrap().finish().unwrap();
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
            writer.save([]).unwrap().finish().unwrap();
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
    writer.save([]).unwrap().finish().unwrap();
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
        let mut save = writer.save([(BlockKind::Tasks, 1, 0)]).unwrap();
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
    writer.save([]).unwrap().finish().unwrap();
    drop(writer.save([]).unwrap()); // one that failed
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
    drop(writer.save([]).unwrap());
    drop(writer);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);

    // It also can't be created.
    let mut writer = Writer::create(dir.path()).unwrap();
    fs::create_dir(dir.path().join("index.shs.tmp")).unwrap();
    assert!(writer.save([]).is_err());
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
        writer.save([]).unwrap().finish().unwrap();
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

/// Empty entries have two bytes in the file, and up to hundreds in memory.
#[test]
fn a_block_with_far_too_many_entries_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(dir.path()).unwrap();
    // Entries of a list with this field number, with this inside.
    let many = |number: u8, inside: &[u8], count: usize| {
        let mut entry = vec![number << 3 | 2];
        prost::encoding::encode_varint(inside.len() as u64, &mut entry);
        [&entry, inside].concat().repeat(count)
    };
    let packed = |bytes: &[u8]| zstd::encode_all(bytes, 3).unwrap();
    let dropped = Stages {
        dropped_tasks: vec![StageId { stage_id: 3, attempt_id: 1 }],
        dropped_graphs: vec![7, 8],
        ..Default::default()
    };
    let dropped = prost::Message::encode_to_vec(&dropped);
    let stages = [many(1, &[], 2_000_000), dropped].concat();
    writer.add(BlockKind::Stages, 0, 0, &packed(&stages)).unwrap();
    // One stage with many accumulators, and a plan with nodes in nodes.
    let accumulators = [0xb2, 0x03, 0x00].repeat(4_000_000);
    writer.add(BlockKind::Jobs, 0, 0, &packed(&many(1, &accumulators, 1))).unwrap();
    writer.add(BlockKind::Rdds, 0, 0, &packed(&many(4, &many(6, &[], 3_000_000), 1))).unwrap();
    let edges = SharedBlock { messages: (0..4).map(|id| (id, many(1, &[], 5_000_000))).collect() };
    let ids: Vec<_> = (0..4).map(|id| (id, 0)).collect();
    writer.replace_all(BlockKind::RddGraph, &ids, &pack(&edges).unwrap()).unwrap();
    writer.finish().unwrap();
    assert!(fs::metadata(dir.path().join("app.shs")).unwrap().len() < 100_000);

    let reader = Reader::open(dir.path()).unwrap();
    let mut graphs = 0;
    let shared = reader.shared(BlockKind::RddGraph, &[0, 1, 2, 3], |_, _: RddGraph| {
        graphs += 1;
        Ok(())
    });
    assert_eq!(graphs, 3);
    for error in [
        reader.message::<Stages>(BlockKind::Stages, 0, 0).err(),
        reader.message::<Stages>(BlockKind::Jobs, 0, 0).err(),
        reader.message::<SqlDetail>(BlockKind::Rdds, 0, 0).err(),
        shared.err(),
    ] {
        let error = format!("{:#}", error.unwrap());
        assert!(error.contains("app.shs: its lists would take over"), "{error}");
    }
    // This is all that a server reads of them when it starts.
    let stages: Stages = reader.fields(BlockKind::Stages, &[2, 4]).unwrap().unwrap();
    assert_eq!((stages.dropped_tasks[0].stage_id, &stages.dropped_graphs[..]), (3, &[7, 8][..]));
    assert!(stages.stages.is_empty());
}

/// The limits on the memory must not hide what a real application has.
#[test]
fn many_numbers_and_dropped_stages_can_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(dir.path()).unwrap();
    // Jobs that share many cached stages.
    let ids: Vec<_> = (1_000_000..1_000_300).collect();
    let job = JobData { stage_ids: ids.clone(), skipped_stages: ids, ..Default::default() };
    let jobs = Jobs { jobs: vec![job; 30_000] };
    writer.add(BlockKind::Jobs, 0, 0, &pack(&jobs).unwrap()).unwrap();
    let dropped = (0..3_000_000).map(|stage_id| StageId { stage_id, attempt_id: 1 });
    let stages = Stages { dropped_tasks: dropped.collect(), ..Default::default() };
    writer.add(BlockKind::Stages, 0, 0, &pack(&stages).unwrap()).unwrap();
    // These take a byte in the file, and four in memory.
    let many = Jobs { jobs: vec![JobData { stage_ids: vec![1; 80 << 20], ..Default::default() }] };
    writer.add(BlockKind::Rdds, 0, 0, &pack(&many).unwrap()).unwrap();
    writer.finish().unwrap();
    let reader = Reader::open(dir.path()).unwrap();
    assert!(reader.message::<Jobs>(BlockKind::Jobs, 0, 0).unwrap().unwrap() == jobs);
    assert!(reader.fields::<Stages>(BlockKind::Stages, &[2, 4]).unwrap().unwrap() == stages);
    let error = format!("{:#}", reader.message::<Jobs>(BlockKind::Rdds, 0, 0).unwrap_err());
    assert!(error.contains("its lists would take over"), "{error}");
}

/// As our plugin does it: new parts, a longer first part, and then the whole file.
#[test]
fn a_history_file_on_other_storage_can_be_read_while_it_grows() {
    let (dir, (_, base)) = (tempfile::tempdir().unwrap(), Fake::new());
    let base = base.join("app");
    let part = |start: usize, end: usize| {
        let bytes = std::fs::read(dir.path().join("app.shs.tmp")).unwrap();
        let end = if end == 0 { bytes.len() } else { end };
        std::fs::write(dir.path().join("part"), &bytes[start..end]).unwrap();
        base.join(format!("part-{start:016}.shs")).put(&dir.path().join("part")).unwrap();
        end
    };
    let index = || base.join("index.shs").put(&dir.path().join("index.shs")).unwrap();
    let check = |reader: &Reader, tasks: u64, app: &[u8]| {
        for stage in 0..tasks {
            let bytes = reader.read(BlockKind::Tasks, stage, 0).unwrap().unwrap();
            assert_eq!(bytes, vec![stage as u8; 1000]);
        }
        assert_eq!(reader.read(BlockKind::App, 0, 0).unwrap().unwrap(), app);
    };
    let mut writer = Writer::create(dir.path()).unwrap();
    let (mut start, mut readers) = (0, Vec::new());
    for stage in 0..4 {
        writer.add(BlockKind::Tasks, stage, 0, &[stage as u8; 1000]).unwrap();
        let mut save = writer.save([]).unwrap();
        save.add(BlockKind::App, 0, 0, format!("save {stage}").as_bytes()).unwrap();
        save.finish().unwrap();
        // The end of a part can be anywhere, except in the last one.
        start = if stage == 3 {
            part(start, 0)
        } else {
            part(start, 1100 * (stage as usize + 1) - 700)
        };
        if stage < 3 {
            start = part(start, 0);
        }
        index();
        readers.push(Reader::open(&base).unwrap());
    }
    for (at, reader) in readers.iter().enumerate() {
        check(reader, at as u64 + 1, format!("save {at}").as_bytes());
    }
    let unused = Reader::open(&base).unwrap();
    part(0, 0);
    for entry in base.list().unwrap() {
        if entry
            .name
            .to_str()
            .is_some_and(|name| name.starts_with("part-") && !name.contains("00000000."))
        {
            base.join(entry.name).remove().unwrap();
        }
    }
    assert_eq!(base.list().unwrap().len(), 2);
    check(&readers[3], 4, b"save 3");
    check(&Reader::open(&base).unwrap(), 4, b"save 3");

    writer.add(BlockKind::App, 0, 0, b"done").unwrap();
    writer.finish().unwrap();
    base.join("app.shs").put(&dir.path().join("app.shs")).unwrap();
    check(&Reader::open(&base).unwrap(), 4, b"done");
    for entry in base.list().unwrap() {
        if entry.name != "app.shs" {
            base.join(entry.name).remove().unwrap();
        }
    }
    for reader in [&unused, &readers[3]] {
        check(reader, 4, b"save 3");
    }
    base.join("app.shs").remove().unwrap();
    assert!(Reader::open(&base).is_err());
}

/// Puts what a running application has on other storage.
fn put_running(dir: &std::path::Path, base: &Place) {
    base.join(format!("part-{:016}.shs", 0)).put(&dir.join("app.shs.tmp")).unwrap();
    base.join("index.shs").put(&dir.join("index.shs")).unwrap();
}

/// The files change right after the reader asked for the ones that there were.
#[test]
fn an_application_on_other_storage_can_end_at_any_moment() {
    for asked in ["", "list /app", "open /app/index.shs", "read /app/part-0000000000000000.shs"] {
        for nth in 0..2 {
            let (dir, (fake, base)) = (tempfile::tempdir().unwrap(), Fake::new());
            let base = base.join("app");
            let mut writer = Writer::create(dir.path()).unwrap();
            writer.add(BlockKind::Tasks, 1, 0, b"stage 1").unwrap();
            let mut save = writer.save([]).unwrap();
            save.add(BlockKind::App, 0, 0, b"running").unwrap();
            save.finish().unwrap();
            put_running(dir.path(), &base);
            writer.finish().unwrap();
            let (from, mut left) = (dir.path().join("app.shs"), nth);
            fake.before(move |real, what| {
                if what != asked || left > 0 {
                    left -= i32::from(what == asked);
                    return false;
                }
                fs::rename(&from, real.join("app/app.shs")).unwrap();
                fs::remove_file(real.join("app/index.shs")).unwrap();
                fs::remove_file(real.join("app/part-0000000000000000.shs")).unwrap();
                true
            });
            let reader = Reader::open(&base).unwrap();
            let stage = reader.read(BlockKind::Tasks, 1, 0).unwrap().unwrap();
            assert_eq!(stage, b"stage 1", "{asked:?} {nth}");
        }
    }
}

#[test]
fn odd_files_on_other_storage_are_errors() {
    let (dir, (fake, base)) = (tempfile::tempdir().unwrap(), Fake::new());
    let base = base.join("app");
    let mut writer = Writer::create(dir.path()).unwrap();
    writer.add(BlockKind::Tasks, 1, 0, &[1; 100]).unwrap();
    writer.save([]).unwrap().finish().unwrap();
    put_running(dir.path(), &base);
    let reader = Reader::open(&base).unwrap();
    let real = fake.dir.path().join("app");
    let part = |start: u64| real.join(format!("part-{start:016}.shs"));
    // The other part may look as if nothing were missing, or as if it had more than there can be.
    for start in [50, 1 << 40, u64::MAX] {
        fs::write(part(0), "short").unwrap();
        fs::write(part(start), [0; 100]).unwrap();
        assert!(reader.read(BlockKind::Tasks, 1, 0).is_err());
        let error = Reader::open(&base).err().unwrap().to_string();
        assert!(error.contains("damaged index"), "{error}");
        fs::remove_file(part(start)).unwrap();
    }
    // It is not read, because that could take all memory.
    fs::File::create(real.join("index.shs")).unwrap().set_len(1 << 40).unwrap();
    let error = Reader::open(&base).err().unwrap().to_string();
    assert!(error.contains("index.shs is over 1024 MB"), "{error}");
}

/// Two servers can convert the same event log at the same time.
#[test]
fn several_writers_can_use_a_folder() {
    let dir = tempfile::tempdir().unwrap();
    let write = |text: &[u8]| {
        let mut writer = Writer::create_own(dir.path()).unwrap();
        writer.add(BlockKind::Tasks, 1, 0, text).unwrap();
        writer
    };
    let read = || Reader::open(dir.path()).unwrap().read(BlockKind::Tasks, 1, 0).unwrap().unwrap();
    let (first, second, third) = (write(b"first"), write(b"second"), write(b"third"));
    first.finish().unwrap();
    assert_eq!(read(), b"first");
    second.finish().unwrap();
    assert_eq!(read(), b"second");
    // One that fails takes nothing from the others.
    drop(third);
    assert_eq!(read(), b"second");
    let mut own = write(b"own");
    assert!(own.save([]).is_err());
    drop(own);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn what_is_left_of_a_killed_writer_goes() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path().join("app");
    let names = || {
        let names = fs::read_dir(&dir).unwrap().map(|entry| entry.unwrap().file_name());
        let mut names: Vec<_> = names.map(|name| name.into_string().unwrap()).collect();
        names.sort();
        names
    };
    let make_old = |name: &str| {
        let file = fs::OpenOptions::new().append(true).open(dir.join(name)).unwrap();
        file.set_modified(std::time::SystemTime::now() - 2 * LEFT_OVER).unwrap();
    };
    let living = Writer::create_own(&dir).unwrap();
    let mut expected = names();
    make_old(&expected[0]);
    let killed = "app.shs.0123456789abcdef.tmp";
    fs::write(dir.join(killed), "half").unwrap();
    fs::write(dir.join("app.shs.my.tmp"), "not ours").unwrap();
    // An older server can still write this one.
    fs::write(dir.join("app.shs.tmp"), "half").unwrap();
    make_old("app.shs.my.tmp");
    // A writer on another host can have it, and its lock may not be seen here.
    expected.extend([killed, "app.shs.my.tmp", "app.shs.tmp"].map(String::from));
    expected.sort();
    remove_left_overs(&dir);
    assert_eq!(names(), expected);
    make_old(killed);
    expected.retain(|name| name != killed);
    remove_left_overs(&dir);
    assert_eq!(names(), expected);
    make_old("app.shs.tmp");
    // What our plugin saved is all there is of a killed application.
    fs::write(dir.join("index.shs"), "").unwrap();
    remove_left_overs(&dir);
    assert!(dir.join("app.shs.tmp").exists());
    fs::remove_file(dir.join("index.shs")).unwrap();
    remove_left_overs(&dir);
    assert!(!dir.join("app.shs.tmp").exists());

    drop(living);
    fs::remove_file(dir.join("app.shs.my.tmp")).unwrap();
    fs::write(dir.join(killed), "half").unwrap();
    make_old(killed);
    remove_left_overs(&dir);
    assert!(!dir.exists());
}

/// Each removes what looks like a left-over, and the folder when it is empty.
#[test]
fn writers_that_start_and_fail_at_once_do_not_disturb_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path().join("app");
    std::thread::scope(|scope| {
        for number in 0..4 {
            let dir = &dir;
            scope.spawn(move || {
                for _ in 0..500 {
                    let mut writer = Writer::create_own(dir).unwrap();
                    writer.add(BlockKind::Tasks, 1, 0, b"text").unwrap();
                    if number == 0 {
                        writer.finish().unwrap();
                        fs::remove_file(dir.join("app.shs")).unwrap();
                    } else {
                        drop(writer);
                    }
                    let _ = fs::remove_dir(dir);
                }
            });
        }
    });
    assert!(!dir.exists());
}

/// Writes this whole file with one block of each kind.
fn write_whole(dir: &std::path::Path, name: &str, tasks: &[u8]) {
    let temp = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(temp.path()).unwrap();
    writer.add(BlockKind::App, 0, 0, name.as_bytes()).unwrap();
    writer.add(BlockKind::Tasks, 1, 0, tasks).unwrap();
    writer.finish().unwrap();
    fs::copy(temp.path().join("app.shs"), dir.join(name)).unwrap();
}

/// Bytes 6 and on have the name, and the index is at the end.
fn damage(path: &std::path::Path, at: impl Fn(usize) -> usize) {
    let mut bytes = fs::read(path).unwrap();
    let at = at(bytes.len());
    bytes[at] ^= 1;
    fs::write(path, bytes).unwrap();
}

#[test]
fn the_newest_kept_file_counts_unless_it_is_damaged() {
    let (fake, base) = Fake::new();
    let disk = tempfile::tempdir().unwrap();
    for (dir, place) in [(disk.path(), Place::from(disk.path())), (fake.dir.path(), base)] {
        let names = [kept_name(2, 1), kept_name(1, 9), "app.shs".into()];
        names.iter().for_each(|name| write_whole(dir, name, b"tasks"));
        let opened = |reader: anyhow::Result<Reader>| {
            let reader = reader.unwrap();
            let app = reader.read(BlockKind::App, 0, 0).unwrap().unwrap();
            assert_eq!(reader.path(), place.join(String::from_utf8(app.clone()).unwrap()));
            let instead_of = reader.instead_of.map(|(damaged, _)| damaged);
            (String::from_utf8(app).unwrap(), instead_of)
        };
        let newest = Some(place.join(&names[0]));
        assert_eq!(opened(Reader::open(&place)), (names[0].clone(), None));
        // The tasks are only read when someone asks for them.
        damage(&dir.join(&names[0]), |_| 6 + names[0].len());
        assert_eq!(opened(Reader::open(&place)), (names[0].clone(), None));
        assert_eq!(opened(Reader::open_checked(&place)), (names[1].clone(), newest.clone()));
        damage(&dir.join(&names[0]), |_| 6);
        assert_eq!(opened(Reader::open(&place)), (names[1].clone(), newest.clone()));
        damage(&dir.join(&names[1]), |len| len - 13);
        assert_eq!(opened(Reader::open(&place)), (names[2].clone(), newest.clone()));
        damage(&dir.join("app.shs"), |len| len - 13);
        let error = Reader::open(&place).err().unwrap().to_string();
        assert!(error.contains(&names[0]) && error.contains("damaged"), "{error}");
    }
}

/// Else a job would seem to be gone, or an older file of it would be shown.
#[test]
fn a_folder_that_cannot_be_listed_is_an_error_of_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let job = dir.path().join("job");
    fs::create_dir(&job).unwrap();
    write_whole(&job, &kept_name(1, 1), b"tasks");
    fs::set_permissions(dir.path(), Permissions::from_mode(0o711)).unwrap();
    fs::set_permissions(&job, Permissions::from_mode(0o311)).unwrap();
    // Nobody else is asked for rights here but this thread, also when the test runs as root.
    unsafe { libc::setfsuid(65534) };
    let error = Reader::open(&job).err().unwrap();
    unsafe { libc::setfsuid(libc::geteuid()) };
    assert!(is_denied(&error), "{error:#}");
}
