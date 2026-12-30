//! File layout: MAGIC, version, blocks, index, index length, index checksum, MAGIC.
//!
//! `Upload.scala` of the plugin makes an `index.shs` from the first `HEADER_LEN` bytes of an `app.shs`
//! and everything from its index on, and reads the length of the index for that. A change here must
//! be made there too.
use crate::place::{Entry, Place, is_away, is_lost, is_not_found, open_file, open_file_with};
use crate::proto::{BlockRef, Index, SharedBlock};
use crate::sizes::{Known, decode};
use anyhow::{Context, Error, Result, bail, ensure};
use prost::Message;
use std::borrow::Cow;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashMap};
use std::ffi::OsStr;
use std::fmt::Display;
use std::fs::{File, Permissions, TryLockError};
use std::hash::BuildHasher;
use std::io::{BufRead, BufReader, BufWriter, ErrorKind, Read, Write};
use std::ops::RangeInclusive;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{PoisonError, RwLock};
use std::time::{Duration, SystemTime};
use zstd::bulk::{Compressor, Decompressor};

const MAGIC: &[u8; 4] = b"SHSF";
const VERSION: u16 = 4;
/// Of a file with `TaskPart` blocks, which older servers don't know.
const VERSION_WITH_PARTS: u16 = 5;
const HEADER_LEN: u64 = 6;
const TRAILER_LEN: u64 = 12;
pub const FILE_NAME: &str = "app.shs";
/// `app.shs` while it is written.
pub const PART_NAME: &str = "app.shs.tmp";
/// What `app.shs.tmp` lacks to be read while the application runs, or after it was killed.
pub const INDEX_NAME: &str = "index.shs";
/// Other storage than a disk has `app.shs.tmp` in parts, as most of it can't add to a file. The name
/// of a part has the position at which it starts. It can grow, and then replaces those after it.
const PART_START: &str = "part-";
/// `index.shs` while it is written.
pub const INDEX_TEMP_NAME: &str = "index.shs.tmp";
/// `app.shs` while a server makes it from an event log, with a number between these. Several servers
/// can do that in the same folder at the same time.
const OWN_START: &str = "app.shs.";
pub const TEMP_END: &str = ".tmp";
/// A checked copy of `app.shs`, made before its event log is deleted. It counts in place of `app.shs`.
/// Each has a name of its own that no writer uses again. So a server that still writes `app.shs`, however
/// slow it is, can't replace the only record of a job. That needs no lock and nothing that only some
/// storage has.
pub const KEPT_START: &str = "kept-";
const KEPT_END: &str = ".shs";
/// A temporary file that did not change for so long, and that nobody has locked, is left from a writer
/// that was killed. The lock alone doesn't tell, as on some network disks another host doesn't see it.
pub const LEFT_OVER: Duration = Duration::from_mins(10);
const ZSTD_LEVEL: i32 = 3;
/// The most that a message may take unpacked: this much, or so many times its packed size. The
/// jobs and stages of an application with the same long description pack very well.
const MOST_UNPACKED: u64 = 256 << 20;
const MOST_RATIO: u64 = 1000;
/// The most that lists and maps may take in memory, without their texts: `MOST_UNPACKED`, and so
/// many times the packed size. Real entries have times and IDs, which don't pack as well.
const MOST_IN_LISTS: u64 = 64;
/// Protobuf messages can't be larger, and packed ones are far smaller.
const MOST_PACKED: u64 = 2 << 30;
/// For an index, and for `index.shs` on other storage, which has to be read as a whole.
const MOST_INDEX: u64 = 1 << 30;
/// `App` has little more than names, and a server keeps those of all applications.
const MOST_APP: u64 = 16 << 20;
/// For some fields of a message. A stage without tasks takes about 10 bytes, and there can be
/// millions.
const MOST_FIELDS: u64 = 128 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum BlockKind {
    App = 1,
    /// Keys: stage ID and attempt.
    Tasks = 2,
    Jobs = 3,
    Stages = 4,
    /// Keys: stage ID and attempt.
    StageDetail = 5,
    Executors = 6,
    Environment = 7,
    ResourceProfiles = 8,
    Rdds = 9,
    SqlExecutions = 10,
    /// Key: execution ID. Several share a block, which is a `SharedBlock`.
    SqlDetail = 11,
    /// Key: stage ID. Several share a block, which is a `SharedBlock`.
    RddGraph = 12,
    StreamingQueries = 13,
    /// Key: `progress_id`. Several share a block, which is a `SharedBlock`.
    StreamingProgress = 14,
    /// Key: 0 for Spark Connect, 1 for the Thrift server.
    Clients = 15,
    /// Key: `ClientOperation::texts`. Several share a block, which is a `SharedBlock`.
    ClientTexts = 16,
    /// Key: RDD ID. Several share a block, which is a `SharedBlock`.
    Rdd = 17,
    /// The first tasks of a large stage. Keys: stage ID, and `task_part`.
    TaskPart = 18,
}

/// The first key of a second block of jobs, stages or queries, with those that Spark dropped. A long
/// application has hundreds of thousands of them, and no page shows them. Files of earlier versions have
/// them among the others.
pub const HIDDEN: u64 = 1;

/// The second key of a part of the stage's tasks.
pub fn task_part(attempt: u64, part: u32) -> u64 {
    attempt << 32 | u64::from(part)
}

/// The key of one `StreamingProgress` of a streaming query.
pub fn progress_id(query: u32, block: u32) -> i64 {
    i64::from(query) << 32 | i64::from(block)
}

/// Writes one `app.shs`. The file only appears under its real name after `finish`. Without that,
/// nothing is left of it, unless `save` was used.
/// Only one writer of `create` may use a folder at a time, but any number of `create_own`.
pub struct Writer {
    out: BufWriter<File>,
    /// Where `out` is among the files of the index.
    file: u32,
    name: Cow<'static, str>,
    dir: PathBuf,
    offset: u64,
    /// A long application has millions, and this grows without copying all of them.
    blocks: BTreeMap<(u32, u64, u64), Position>,
    /// For a save: the index of the blocks before those in `out`, and what they are read from.
    before: Vec<u8>,
    part: Option<File>,
    has_task_parts: bool,
    finished: bool,
}

#[derive(Clone, Copy)]
struct Position {
    file: u32,
    crc32c: u32,
    offset: u64,
    len: u64,
}

/// Several of these after another are one index.
fn add_to_index(index: &mut Vec<u8>, (kind, key_a, key_b): (u32, u64, u64), place: &Position) {
    let Position { file, crc32c, offset, len } = *place;
    let block = BlockRef { kind, key_a, key_b, file, offset, len, crc32c };
    let one = Index { files: Vec::new(), blocks: vec![block] };
    one.encode(index).expect("a vector grows");
}

impl Drop for Writer {
    fn drop(&mut self) {
        // What was saved needs `app.shs.tmp`. `create` removed the index of any other writer.
        let saved =
            self.name == PART_NAME && !matches!(self.dir.join(INDEX_NAME).try_exists(), Ok(false));
        if !self.finished && !saved {
            // There may be an error to report already, and the next writer starts the file over.
            let _ = std::fs::remove_file(self.dir.join(&*self.name));
        }
    }
}

impl Writer {
    pub fn create(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        // What a killed writer saved. The index first, as it doesn't fit to the new part. The part is
        // removed and not only emptied, so that those who are reading it now get the old one.
        for name in [INDEX_NAME, PART_NAME] {
            let path = dir.join(name);
            match std::fs::remove_file(&path) {
                Err(error) if error.kind() != ErrorKind::NotFound => {
                    return Err(error).with_context(|| format!("remove {}", path.display()));
                }
                _ => {}
            }
        }
        // What a save left that was killed. Nobody reads it, so this may fail.
        let _ = std::fs::remove_file(dir.join(INDEX_TEMP_NAME));
        Self::start(dir, PART_NAME)
    }

    /// Like `create`, but the file has a name that no other writer uses until it is complete. This
    /// can't `save`, and leaves alone what others did in the folder, but for what is left of killed
    /// ones.
    pub fn create_own(dir: &Path) -> Result<Self> {
        remove_left_overs(dir);
        // Another server can remove the folder while it is empty, and then either step fails.
        let is_race = |error: &std::io::Error| {
            matches!(error.kind(), ErrorKind::NotFound | ErrorKind::AlreadyExists)
        };
        let mut tries = 0;
        loop {
            tries += 1;
            match std::fs::create_dir_all(dir) {
                Err(error) if is_race(&error) && tries < 100 => continue,
                made => made.with_context(|| format!("create {}", dir.display()))?,
            }
            let name = format!("{OWN_START}{:016x}{TEMP_END}", RandomState::new().hash_one(0));
            let path = dir.join(&name);
            let file = match options().create_new(true).open(&path) {
                Ok(file) => file,
                Err(error) if is_race(&error) && tries < 100 => continue,
                Err(error) => {
                    return Err(error).with_context(|| format!("create {}", path.display()));
                }
            };
            // Tells the others that the file is in use, until we end or are killed. One of them can
            // have taken it for a left-over before that.
            let locked = !matches!(file.try_lock(), Err(TryLockError::WouldBlock));
            if (locked && file.metadata()?.nlink() > 0) || tries == 100 {
                return Self::with_file(file, dir, name.into());
            }
        }
    }

    fn start(dir: &Path, name: &'static str) -> Result<Self> {
        let path = dir.join(name);
        let file = options().create(true).truncate(true).open(&path);
        let file = file.with_context(|| format!("create {}", path.display()))?;
        Self::with_file(file, dir, name.into())
    }

    fn with_file(file: File, dir: &Path, name: Cow<'static, str>) -> Result<Self> {
        // Again, whatever the umask is. Not every disk can do it.
        let _ = file.set_permissions(Permissions::from_mode(0o660));
        let mut out = BufWriter::new(file);
        out.write_all(MAGIC)?;
        out.write_all(&VERSION.to_le_bytes())?;
        Ok(Self {
            out,
            file: 0,
            name,
            dir: dir.to_owned(),
            offset: HEADER_LEN,
            blocks: BTreeMap::new(),
            before: Vec::new(),
            part: None,
            has_task_parts: false,
            finished: false,
        })
    }

    /// A writer for what the application has at this moment. Its `finish` makes the folder readable
    /// while this writer goes on. The blocks written so far stay where they are, and the new ones go
    /// into `index.shs`, which replaces the one from the last time. It only waits for the disk in its
    /// `finish`, which another thread can call. Of the blocks so far it can only read back those in
    /// `readable`, as a long application has too many to copy.
    pub fn save(
        &mut self,
        readable: impl IntoIterator<Item = (BlockKind, u64, u64)>,
    ) -> Result<Self> {
        ensure!(self.name == PART_NAME, "readers would not find {}", self.name);
        self.out.flush()?;
        let mut save = Self::start(&self.dir, INDEX_TEMP_NAME)?;
        save.file = 1;
        save.has_task_parts = self.has_task_parts;
        save.before.reserve(32 * self.blocks.len());
        self.blocks.iter().for_each(|(key, place)| add_to_index(&mut save.before, *key, place));
        let readable = readable.into_iter().map(|(kind, a, b)| (kind as u32, a, b));
        save.blocks = readable.filter_map(|key| Some((key, *self.blocks.get(&key)?))).collect();
        save.part = Some(self.out.get_ref().try_clone()?);
        Ok(save)
    }

    pub fn add(&mut self, kind: BlockKind, key_a: u64, key_b: u64, bytes: &[u8]) -> Result<()> {
        ensure!(
            !self.blocks.contains_key(&(kind as u32, key_a, key_b)),
            "{kind:?} block {key_a}/{key_b} was already added"
        );
        self.replace(kind, key_a, key_b, bytes)
    }

    /// Adds a block, or puts it in place of the one with the same key. The old bytes stay in the
    /// file as unused space, so this is for rare cases.
    pub fn replace(&mut self, kind: BlockKind, key_a: u64, key_b: u64, bytes: &[u8]) -> Result<()> {
        self.replace_all(kind, &[(key_a, key_b)], bytes)
    }

    /// Like `replace`, but the block can be found by each of the keys.
    pub fn replace_all(
        &mut self,
        kind: BlockKind,
        keys: &[(u64, u64)],
        bytes: &[u8],
    ) -> Result<()> {
        self.write(kind, keys, &[bytes])
    }

    /// Adds a block in pieces.
    pub fn add_pieces(&mut self, kind: BlockKind, key_a: u64, pieces: &[&[u8]]) -> Result<()> {
        self.write(kind, &[(key_a, 0)], pieces)
    }

    fn write(&mut self, kind: BlockKind, keys: &[(u64, u64)], pieces: &[&[u8]]) -> Result<()> {
        let mut place = Position { file: self.file, crc32c: 0, offset: self.offset, len: 0 };
        for bytes in pieces {
            self.out.write_all(bytes)?;
            place.crc32c = crc32c::crc32c_append(place.crc32c, bytes);
            place.len += bytes.len() as u64;
        }
        self.has_task_parts |= kind == BlockKind::TaskPart;
        self.blocks.extend(keys.iter().map(|&(a, b)| ((kind as u32, a, b), place)));
        self.offset += place.len;
        Ok(())
    }

    /// Leaves blocks out of the index. Their bytes stay in the file as unused space.
    pub fn forget(&mut self, kind: BlockKind, key_a: u64, keys_b: RangeInclusive<u64>) {
        let (kind, first, last) = (kind as u32, *keys_b.start(), *keys_b.end());
        let found = self.blocks.range((kind, key_a, first)..=(kind, key_a, last));
        for key in found.map(|(key, _)| *key).collect::<Vec<_>>() {
            self.blocks.remove(&key);
        }
    }

    /// Reads back a block added earlier.
    pub fn read(&mut self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<Vec<u8>>> {
        let Some(block) = self.blocks.get(&(kind as u32, key_a, key_b)) else { return Ok(None) };
        let file = match &self.part {
            Some(part) if block.file != self.file => part,
            _ => {
                self.out.flush()?;
                self.out.get_ref()
            }
        };
        let mut bytes = vec![0; block.len as usize];
        file.read_exact_at(&mut bytes, block.offset)?;
        Ok(Some(bytes))
    }

    pub fn finish(mut self) -> Result<()> {
        if let Some(part) = &self.part {
            part.sync_data()?;
        }
        let mut blocks: Vec<_> = std::mem::take(&mut self.blocks).into_iter().collect();
        blocks.sort_by_key(|(_, place)| (place.file, place.offset));
        let saved = self.file == 1;
        let files = match saved {
            true => vec![PART_NAME.into(), INDEX_NAME.into()],
            false => vec![FILE_NAME.into()],
        };
        // Where a block is there twice, the later one counts.
        let mut index = std::mem::take(&mut self.before);
        Index { files, blocks: Vec::new() }.encode(&mut index)?;
        blocks.iter().for_each(|(key, place)| add_to_index(&mut index, *key, place));
        let index_len = u32::try_from(index.len()).context("the index is over 4 GiB")?;
        self.out.write_all(&index)?;
        self.out.write_all(&index_len.to_le_bytes())?;
        self.out.write_all(&crc32c::crc32c(&index).to_le_bytes())?;
        self.out.write_all(MAGIC)?;
        self.out.flush()?;
        if self.has_task_parts {
            let version = VERSION_WITH_PARTS.to_le_bytes();
            self.out.get_ref().write_all_at(&version, MAGIC.len() as u64)?;
        }
        self.out.get_ref().sync_all()?;
        let target = self.dir.join(if saved { INDEX_NAME } else { FILE_NAME });
        std::fs::rename(self.dir.join(&*self.name), target)?;
        self.finished = true;
        if self.name == PART_NAME {
            // From when the application was running, if it was saved then.
            let _ = std::fs::remove_file(self.dir.join(INDEX_NAME));
        }
        Ok(())
    }
}

/// As Spark does for event logs. From the start, so that nobody else can open the file before.
fn options() -> std::fs::OpenOptions {
    let mut options = File::options();
    options.read(true).write(true).mode(0o660);
    options
}

/// The start of the names of all kept files of this state of an event log. The one of the latest state
/// comes last by its name.
pub fn kept_start(modified: i64, size: i64) -> String {
    format!("{KEPT_START}{modified:016}-{size:016}-")
}

/// A name for a new one.
pub fn kept_name(modified: i64, size: i64) -> String {
    format!("{}{:016x}{KEPT_END}", kept_start(modified, size), RandomState::new().hash_one(0))
}

pub fn is_kept(name: &OsStr) -> bool {
    name.to_str().is_some_and(|name| name.starts_with(KEPT_START) && name.ends_with(KEPT_END))
}

/// Removes what is left in a folder of killed writers, but nothing that a reader needs or that a
/// living writer uses, also one of another server. Then removes the folder if it is empty.
pub fn remove_left_overs(dir: &Path) {
    // Nobody reads these files, so all of this may fail.
    let Ok(files) = std::fs::read_dir(dir) else { return };
    let mut removed = false;
    for file in files.flatten() {
        let (name, path) = (file.file_name(), file.path());
        let is_own = name.to_str().is_some_and(|name| {
            let number = name.strip_prefix(OWN_START).or_else(|| name.strip_prefix(KEPT_START));
            let number = number.and_then(|name| name.strip_suffix(TEMP_END));
            number.is_some_and(|number| number.len() == 16)
        });
        // Older servers use `app.shs.tmp` without a lock. With an index, it is what was saved.
        let is_part = name == PART_NAME && matches!(dir.join(INDEX_NAME).try_exists(), Ok(false));
        if !is_own && !is_part {
            continue;
        }
        let Ok(file) = open_to_lock(&path) else { continue };
        let modified = file.metadata().and_then(|meta| meta.modified());
        // A time in the future can be because the clocks differ, but not by this much.
        let age = |time: SystemTime| time.elapsed().unwrap_or_else(|ahead| ahead.duration());
        let is_old = modified.is_ok_and(|time| age(time) > LEFT_OVER);
        let is_left = is_old && !matches!(file.try_lock(), Err(TryLockError::WouldBlock));
        removed |= is_left && std::fs::remove_file(&path).is_ok();
    }
    if removed {
        let _ = std::fs::remove_dir(dir);
    }
}

/// NFS only locks a file that is open for writing.
fn open_to_lock(path: &Path) -> std::io::Result<File> {
    open_file_with(File::options().read(true).write(true), path)
}

/// Reads single blocks by key. Opening reads only the index.
pub struct Reader {
    files: Files,
    blocks: HashMap<(u32, u64, u64), BlockRef>,
    /// What to do about a damaged file. An error has it at its end.
    pub advice: &'static str,
    /// The file that would count before this one, but is damaged.
    pub instead_of: Option<(Place, Error)>,
}

/// None of the files stay open, because a server can have more readers than it may have open files.
enum Files {
    /// `app.shs`.
    Done(PathBuf),
    /// The folder of an application that was saved while it ran. The blocks of `index.shs` are in
    /// memory, because the writer replaces that file.
    Saved(PathBuf, Vec<u8>),
    /// A folder on other storage. `index` is as in `Saved`, or empty when there was an `app.shs`.
    Remote { dir: Place, parts: RwLock<Vec<Part>>, index: Vec<u8> },
}

/// A file on other storage that has a part of `app.shs` or all of it.
#[derive(Clone, PartialEq)]
struct Part {
    start: u64,
    entry: Entry,
}

impl Reader {
    /// Opens the kept file or `app.shs`, or what was saved while the application ran.
    pub fn open(dir: impl Into<Place>) -> Result<Self> {
        // Only this block, as a server reads it for each application anyway.
        Self::open_with(dir.into(), &|file| file.read(BlockKind::App, 0, 0).map(drop))
    }

    /// The same, but when there are several whole files, this takes one without any damage.
    pub fn open_checked(dir: impl Into<Place>) -> Result<Self> {
        Self::open_with(dir.into(), &Self::check)
    }

    fn open_with(dir: Place, check: &dyn Fn(&Self) -> Result<()>) -> Result<Self> {
        let first = match Self::open_once(&dir, check) {
            Err(error) if is_not_found(&error) => error,
            found => return found,
        };
        // If the application ended just now, there is an `app.shs` this time, and it stays.
        match Self::open_once(&dir, check) {
            Err(error) if is_not_found(&error) => Err(first),
            found => found,
        }
    }

    /// Any error but that nothing is there says nothing about the job. `check` is only for when there
    /// is another file to take.
    fn open_once(dir: &Place, check: &dyn Fn(&Self) -> Result<()>) -> Result<Self> {
        let mut whole = dir.list()?;
        whole.retain(is_whole);
        whole.sort_by(newest_first);
        let mut damaged = None;
        for entry in &whole {
            let path = dir.join(&entry.name);
            let opened = Self::open_entry(dir, entry);
            let opened = opened.and_then(|file| match whole.len() {
                1 => Ok(file),
                _ => check(&file).map(|()| file),
            });
            match opened {
                Ok(file) => return Ok(Self { instead_of: damaged, ..file }),
                Err(error) if is_lost(&error) && !is_not_found(&error) => {
                    damaged.get_or_insert((path, error));
                }
                Err(error) => return Err(error),
            }
        }
        match damaged {
            Some((_, error)) => Err(error),
            None => match dir.local() {
                Some(dir) => Self::open_saved(dir),
                None => Self::open_remote(dir),
            },
        }
    }

    /// Opens this whole file, and no other one of its folder.
    pub fn open_one(path: &Place) -> Result<Self> {
        let dir = path.parent().context("not a file")?;
        let entry = dir.list()?.into_iter().find(|entry| dir.join(&entry.name) == *path);
        let entry = entry.ok_or_else(|| std::io::Error::from(ErrorKind::NotFound));
        Self::open_entry(&dir, &entry.with_context(|| format!("open {path}"))?)
    }

    fn open_entry(dir: &Place, entry: &Entry) -> Result<Self> {
        let path = dir.join(&entry.name);
        if let Some(path) = path.local() {
            return Self::open_file(path.to_owned());
        }
        let blocks = read_index(&path, &[entry.size], |at, len| path.read(entry, at, len))?;
        let parts = RwLock::new(vec![Part { start: 0, entry: entry.clone() }]);
        let files = Files::Remote { dir: dir.clone(), parts, index: Vec::new() };
        Ok(Self { files, blocks, advice: "", instead_of: None })
    }

    /// Opens a whole file on a disk, whatever its name is.
    pub fn open_file(path: PathBuf) -> Result<Self> {
        let file = open_file(&path).with_context(|| format!("open {}", path.display()))?;
        let sizes = [file.metadata()?.len()];
        let blocks = read_index(&path.display(), &sizes, |at, len| read(&file, at, len))?;
        Ok(Self { files: Files::Done(path), blocks, advice: "", instead_of: None })
    }

    fn open_saved(dir: &Path) -> Result<Self> {
        let path = dir.join(INDEX_NAME);
        let index = open_file(&path).with_context(|| format!("open {}", path.display()))?;
        // After the index, as the blocks that an index needs are there before it.
        let part = dir.join(PART_NAME);
        let part = open_file(&part).with_context(|| format!("open {}", part.display()))?;
        let sizes = [part.metadata()?.len(), index.metadata()?.len()];
        let blocks = read_index(&path.display(), &sizes, |at, len| read(&index, at, len))?;
        let index = read(&index, 0, end_in_index(&blocks))?;
        Ok(Self {
            files: Files::Saved(dir.to_owned(), index),
            blocks,
            advice: "",
            instead_of: None,
        })
    }

    /// The same on other storage.
    fn open_remote(dir: &Place) -> Result<Self> {
        let path = dir.join(INDEX_NAME);
        let mut index = read_whole(&path)?;
        // After the index, as the blocks that an index needs are there before it.
        let parts = parts(dir)?;
        let sizes = [end(&parts), index.len() as u64];
        let blocks = read_index(&path, &sizes, |at, len| Ok(index[at as usize..][..len].to_vec()))?;
        index.truncate(end_in_index(&blocks));
        index.shrink_to_fit();
        let files = Files::Remote { dir: dir.clone(), parts: RwLock::new(parts), index };
        Ok(Self { files, blocks, advice: "", instead_of: None })
    }

    /// Whether both are of the same file, or of two with the same blocks.
    pub fn is_same(&self, other: &Self) -> bool {
        self.blocks == other.blocks
    }

    /// Returns `None` when the job has no such block.
    pub fn read(&self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<Vec<u8>>> {
        let Some(block) = self.blocks.get(&(kind as u32, key_a, key_b)) else { return Ok(None) };
        self.read_block(block, &|| format!("{kind:?} block {key_a}/{key_b}")).map(Some)
    }

    fn read_block(&self, block: &BlockRef, name: &dyn Fn() -> String) -> Result<Vec<u8>> {
        ensure!(
            block.len <= MOST_PACKED,
            "{} of {} is over {} MB",
            name(),
            self.path(),
            MOST_PACKED >> 20
        );
        let len = block.len as usize;
        let bytes = match &self.files {
            Files::Done(path) => {
                let file = open_file(path).with_context(|| format!("open {}", path.display()))?;
                read(&file, block.offset, len)?
            }
            Files::Saved(_, index) | Files::Remote { index, .. } if block.file == 1 => {
                index[block.offset as usize..][..len].to_vec()
            }
            Files::Saved(dir, _) => {
                return read_part(dir, block)
                    .with_context(|| format!("read {} of {}", name(), dir.display()));
            }
            Files::Remote { dir, parts, .. } => read_remote(dir, parts, block)?,
        };
        ensure!(
            crc32c::crc32c(&bytes) == block.crc32c,
            "{} of {} is damaged{}",
            name(),
            self.path(),
            self.advice
        );
        Ok(bytes)
    }

    /// The keys of all blocks of this kind.
    pub fn keys(&self, kind: BlockKind) -> impl Iterator<Item = (u64, u64)> {
        let of_kind = self.blocks.keys().filter(move |(other, _, _)| *other == kind as u32);
        of_kind.map(|(_, key_a, key_b)| (*key_a, *key_b))
    }

    /// Reads every block, and fails when one is damaged.
    pub fn check(&self) -> Result<()> {
        for ((kind, key_a, key_b), block) in &self.blocks {
            self.read_block(block, &|| format!("block {kind}/{key_a}/{key_b}"))?;
        }
        Ok(())
    }

    /// Whether its event log was deleted, or may be at any time.
    pub fn is_kept(&self) -> bool {
        is_kept(OsStr::new(&*self.path().name()))
    }

    pub fn path(&self) -> Place {
        match &self.files {
            Files::Done(path) => path.into(),
            Files::Saved(dir, _) => (&dir.join(INDEX_NAME)).into(),
            Files::Remote { dir, parts, index } if index.is_empty() => {
                let parts = parts.read().unwrap_or_else(PoisonError::into_inner);
                dir.join(done(&parts).map_or(OsStr::new(FILE_NAME), |entry| &entry.name))
            }
            Files::Remote { dir, .. } => dir.join(INDEX_NAME),
        }
    }

    pub fn message<M: Known>(&self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<M>> {
        self.unpacked(kind, key_a, key_b, |input, _| {
            let mut unpacked = Vec::new();
            input.read_to_end(&mut unpacked)?;
            Ok(unpacked)
        })
    }

    /// Reads only these fields of a message. The others take no memory, so this can be done for many
    /// applications at once.
    pub fn fields<M: Known>(&self, kind: BlockKind, fields: &[u64]) -> Result<Option<M>> {
        self.unpacked(kind, 0, 0, |input, path| {
            let kept = keep_fields(input, fields)?;
            let megabytes = MOST_FIELDS >> 20;
            let what = fields.iter().map(u64::to_string).collect::<Vec<_>>().join(" and ");
            ensure!(
                kept.len() as u64 <= MOST_FIELDS,
                "fields {what} of the {kind:?} block of {path} would take over {megabytes} MB"
            );
            Ok(kept)
        })
    }

    fn unpacked<M: Known>(
        &self,
        kind: BlockKind,
        key_a: u64,
        key_b: u64,
        unpack: impl FnOnce(&mut dyn BufRead, &Place) -> Result<Vec<u8>>,
    ) -> Result<Option<M>> {
        let Some(block) = self.blocks.get(&(kind as u32, key_a, key_b)) else { return Ok(None) };
        let (most, mut in_lists) = match kind {
            BlockKind::App => (MOST_APP, MOST_APP),
            _ => (most_unpacked(block.len), MOST_UNPACKED + MOST_IN_LISTS * block.len),
        };
        let path = self.path();
        let fits = |fits| {
            let megabytes = most >> 20;
            ensure!(
                fits,
                "{kind:?} block {key_a}/{key_b} of {path} would take over {megabytes} MB"
            );
            Ok(())
        };
        fits(block.len <= MOST_PACKED.min(most))?;
        let Some(bytes) = self.read(kind, key_a, key_b)? else { return Ok(None) };
        let input = BufReader::new(zstd::Decoder::with_buffer(&bytes[..])?);
        let mut input = input.take(most + 1);
        let unpacked = unpack(&mut input, &path);
        fits(input.limit() > 0)?;
        let what = || format!("{kind:?} block {key_a}/{key_b} of {path}");
        let unpacked = unpacked.with_context(what)?;
        drop(bytes);
        Ok(Some(decode(&unpacked, &mut in_lists).with_context(what)?))
    }

    /// Reads messages that are in shared blocks, and each block only once. Calls `each` with the
    /// position of the ID and its message, in the order of the file.
    pub fn shared<M: Known>(
        &self,
        kind: BlockKind,
        ids: &[i64],
        mut each: impl FnMut(usize, M) -> Result<()>,
    ) -> Result<()> {
        let mut places: Vec<_> = (ids.iter().enumerate())
            .filter_map(|(at, id)| Some((self.blocks.get(&(kind as u32, *id as u64, 0))?, at)))
            .collect();
        places.sort_unstable_by_key(|(block, at)| (block.file, block.offset, *at));
        // For all of them together, as some callers keep them.
        let mut in_lists = MOST_UNPACKED;
        for places in places.chunk_by(|a, b| (a.0.file, a.0.offset) == (b.0.file, b.0.offset)) {
            in_lists += MOST_IN_LISTS * places[0].0.len;
            let block: SharedBlock =
                self.message(kind, ids[places[0].1] as u64, 0)?.unwrap_or_default();
            for (_, at) in places {
                let bytes = block.messages.get(&ids[*at]).context("a shared block lacks an ID")?;
                let message = decode(bytes, &mut in_lists);
                let what = || format!("{kind:?} block {} of {}", ids[*at], self.path());
                each(*at, message.with_context(what)?)?;
            }
        }
        Ok(())
    }
}

/// Reads a block of what was `app.shs.tmp` when the reader was opened. At its end, the writer only adds
/// to that file and gives it its real name. Another writer in this folder starts its own, so only the
/// checksum tells whose file it is.
fn read_part(dir: &Path, block: &BlockRef) -> Result<Vec<u8>> {
    for name in [PART_NAME, FILE_NAME] {
        let path = dir.join(name);
        let bytes = open_file(&path).and_then(|file| {
            let mut bytes = vec![0; block.len as usize];
            file.read_exact_at(&mut bytes, block.offset).map(|()| bytes)
        });
        match bytes {
            Ok(bytes) if crc32c::crc32c(&bytes) == block.crc32c => return Ok(bytes),
            Ok(_) => {}
            // The file of another writer can be shorter.
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::UnexpectedEof) => {}
            Err(error) => return Err(error).with_context(|| format!("read {}", path.display())),
        }
    }
    bail!("the file is gone or damaged, or was written again")
}

/// The kept file, or those that have what the writer has in `app.shs.tmp` or `app.shs`, in their order.
fn parts(dir: &Place) -> Result<Vec<Part>> {
    let found = dir.list()?;
    if let Some(entry) =
        found.iter().filter(|entry| is_whole(entry)).min_by(|a, b| newest_first(a, b))
    {
        return Ok(vec![Part { start: 0, entry: entry.clone() }]);
    }
    let start = |name: &OsStr| {
        name.to_str()?.strip_prefix(PART_START)?.strip_suffix(".shs")?.parse::<u64>().ok()
    };
    let part = |entry: Entry| Some(Part { start: start(&entry.name)?, entry });
    let mut parts: Vec<_> = found.into_iter().filter_map(part).collect();
    parts.sort_by_key(|part| part.start);
    Ok(parts)
}

/// The kept file or `app.shs`, if there is one.
fn done(parts: &[Part]) -> Option<&Entry> {
    parts.first().map(|part| &part.entry).filter(|entry| is_whole(entry))
}

pub fn is_whole(entry: &Entry) -> bool {
    entry.name == FILE_NAME || is_kept(&entry.name)
}

/// The order in which whole files count: kept ones of the latest state first, and `app.shs` last.
fn newest_first(a: &Entry, b: &Entry) -> Ordering {
    (is_kept(&b.name), &b.name).cmp(&(is_kept(&a.name), &a.name))
}

/// Up to where there is no gap between the parts.
fn end(parts: &[Part]) -> u64 {
    parts.iter().fold(0, |end, part| match part.start <= end {
        true => end.max(part.start.saturating_add(part.entry.size)),
        false => end,
    })
}

/// Reads all of `index.shs`. Another one can take its place at any time, so it can't be read in
/// pieces.
fn read_whole(path: &Place) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let read = path.open()?.take(MOST_INDEX + 1).read_to_end(&mut bytes);
    read.with_context(|| format!("read {path}"))?;
    ensure!(bytes.len() as u64 <= MOST_INDEX, "{path} is over {} MB", MOST_INDEX >> 20);
    Ok(bytes)
}

/// Reads a block of what was `app.shs.tmp` or `app.shs` when the reader was opened. The parts can have
/// been replaced since by a longer one, or by `app.shs`. Another writer in this folder starts its
/// own, so only the checksum tells whose files they are.
fn read_remote(dir: &Place, parts: &RwLock<Vec<Part>>, block: &BlockRef) -> Result<Vec<u8>> {
    let mut known = parts.read().unwrap_or_else(PoisonError::into_inner).clone();
    let mut tries = 0;
    loop {
        let bytes = read_parts(dir, &known, block.offset, block.len as usize);
        if bytes.as_ref().is_ok_and(|bytes| crc32c::crc32c(bytes) == block.crc32c) {
            if tries > 0 {
                *parts.write().unwrap_or_else(PoisonError::into_inner) = known;
            }
            return bytes;
        }
        if bytes.as_ref().is_err_and(is_away) {
            return bytes; // so that nobody waits twice
        }
        let now = self::parts(dir)?;
        if now == known || tries == 3 {
            return bytes;
        }
        (known, tries) = (now, tries + 1);
    }
}

/// A block can be in several parts, and several parts can have it.
fn read_parts(dir: &Place, parts: &[Part], offset: u64, len: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    while bytes.len() < len {
        let at = offset + bytes.len() as u64;
        let has = |part: &&Part| at.checked_sub(part.start).is_some_and(|at| at < part.entry.size);
        let part = parts.iter().find(has).with_context(|| format!("{dir} lacks a part"))?;
        let at = at - part.start;
        let most = (part.entry.size - at).min((len - bytes.len()) as u64);
        bytes.extend(dir.join(&part.entry.name).read(&part.entry, at, most as usize)?);
    }
    Ok(bytes)
}

fn read(file: &File, offset: u64, len: usize) -> Result<Vec<u8>> {
    let mut bytes = vec![0; len];
    file.read_exact_at(&mut bytes, offset)?;
    Ok(bytes)
}

/// How much of `index.shs` has blocks. What comes after them is in `blocks` too.
fn end_in_index(blocks: &HashMap<(u32, u64, u64), BlockRef>) -> usize {
    let ends = blocks.values().filter(|block| block.file == 1);
    ends.map(|block| block.offset + block.len).max().unwrap_or(0) as usize
}

/// Reads the index at the end of the last of the files that it is for.
fn read_index(
    path: &dyn Display,
    sizes: &[u64],
    read: impl Fn(u64, usize) -> Result<Vec<u8>>,
) -> Result<HashMap<(u32, u64, u64), BlockRef>> {
    let size = sizes[sizes.len() - 1];
    ensure!(size >= HEADER_LEN + TRAILER_LEN, "{path} is too short");

    // The end first, because other storage reads some more before it, and keeps that.
    let trailer = read(size - TRAILER_LEN, TRAILER_LEN as usize)?;
    let header = read(0, HEADER_LEN as usize)?;
    ensure!(&header[..4] == MAGIC, "{path} is not a history file");
    let version = u16::from_le_bytes([header[4], header[5]]);
    ensure!(
        (VERSION..=VERSION_WITH_PARTS).contains(&version),
        "{path} has format version {version}, this server reads {VERSION} and {VERSION_WITH_PARTS}"
    );

    ensure!(&trailer[8..] == MAGIC, "{path} is incomplete");
    let len = u32::from_le_bytes(trailer[..4].try_into()?) as u64;
    let crc = u32::from_le_bytes(trailer[4..8].try_into()?);
    ensure!(len <= size - HEADER_LEN - TRAILER_LEN, "{path} has a damaged index");
    ensure!(len <= MOST_INDEX, "the index of {path} is over {} MB", MOST_INDEX >> 20);
    let index = read(size - TRAILER_LEN - len, len as usize)?;
    ensure!(crc32c::crc32c(&index) == crc, "{path} has a damaged index");

    // An entry has no text, and needs about 20 bytes in the file.
    let most = &mut (MOST_UNPACKED + 8 * len);
    let index: Index = decode(&index, most).with_context(|| format!("read the index of {path}"))?;
    let fits = |block: &BlockRef| {
        let end = block.offset.checked_add(block.len);
        sizes.get(block.file as usize).zip(end).is_some_and(|(size, end)| end <= *size)
    };
    ensure!(index.blocks.iter().all(fits), "{path} has a damaged index");
    Ok(index.blocks.into_iter().map(|b| ((b.kind, b.key_a, b.key_b), b)).collect())
}

thread_local! {
    // Kept, as setting one up takes longer than its work on a column of a small stage.
    static COMPRESSOR: RefCell<Compressor<'static>> =
        RefCell::new(Compressor::new(ZSTD_LEVEL).expect("the level is valid"));
    static DECOMPRESSOR: RefCell<Decompressor<'static>> =
        RefCell::new(Decompressor::new().expect("no dictionary to load"));
}

pub(crate) fn compress(bytes: &[u8]) -> Result<Vec<u8>> {
    Ok(COMPRESSOR.with_borrow_mut(|zstd| zstd.compress(bytes))?)
}

/// `capacity` is the most bytes that can come out.
pub(crate) fn decompress(bytes: &[u8], capacity: usize) -> Result<Vec<u8>> {
    Ok(DECOMPRESSOR.with_borrow_mut(|zstd| zstd.decompress(bytes, capacity))?)
}

/// How every block except the tasks is stored: a compressed Protobuf message.
pub fn pack(message: &impl Message) -> Result<Vec<u8>> {
    compress(&message.encode_to_vec())
}

fn most_unpacked(packed: u64) -> u64 {
    MOST_UNPACKED.max(packed.saturating_mul(MOST_RATIO))
}

/// Unpacks a message of a file that anyone can have written.
pub(crate) fn unpack_foreign<M: Known>(packed: &[u8]) -> Result<M> {
    let len = packed.len() as u64;
    let (most, mut unpacked) = (most_unpacked(len), Vec::new());
    zstd::Decoder::with_buffer(packed)?.take(most + 1).read_to_end(&mut unpacked)?;
    ensure!(unpacked.len() as u64 <= most, "it would take over {} MB", most >> 20);
    decode(&unpacked, &mut (MOST_UNPACKED + MOST_IN_LISTS * len))
}

/// Copies these fields of a message, up to about `MOST_FIELDS` bytes.
fn keep_fields(input: &mut dyn BufRead, fields: &[u64]) -> Result<Vec<u8>> {
    let mut kept = Vec::new();
    while !input.fill_buf()?.is_empty() && kept.len() as u64 <= MOST_FIELDS {
        let start = kept.len();
        let key = copy_number(input, &mut kept)?;
        let len = match key & 7 {
            0 => copy_number(input, &mut kept).map(|_| 0)?,
            1 => 8,
            2 => copy_number(input, &mut kept)?,
            5 => 4,
            _ => bail!("a field has an unknown type"),
        };
        let mut rest = input.take(len);
        if fields.contains(&(key >> 3)) {
            (&mut rest).take(MOST_FIELDS + 1).read_to_end(&mut kept)?;
        } else {
            kept.truncate(start);
            std::io::copy(&mut rest, &mut std::io::sink())?;
        }
    }
    Ok(kept)
}

/// Copies a number of Protobuf's encoding, and returns it.
fn copy_number(input: &mut dyn BufRead, to: &mut Vec<u8>) -> Result<u64> {
    let start = to.len();
    while to.len() == start || (to[to.len() - 1] >= 0x80 && to.len() - start < 10) {
        let mut byte = [0];
        input.read_exact(&mut byte)?;
        to.push(byte[0]);
    }
    Ok(prost::encoding::decode_varint(&mut &to[start..])?)
}

pub fn unpack<M: Message + Default>(bytes: &[u8]) -> Result<M> {
    Ok(M::decode(&zstd::decode_all(bytes)?[..])?)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// NFS refuses the lock otherwise, which no disk here does.
    #[test]
    fn a_left_over_is_open_for_writing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.shs.tmp");
        std::fs::write(&path, "half").unwrap();
        let file = open_to_lock(&path).unwrap();
        assert!(file.write_all_at(b"h", 0).is_ok());
    }
}
