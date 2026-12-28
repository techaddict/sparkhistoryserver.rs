//! File layout: MAGIC, version, blocks, index, index length, index checksum, MAGIC.
use crate::proto::{BlockRef, Index, SharedBlock};
use anyhow::{Context, Result, bail, ensure};
use prost::Message;
use std::cell::RefCell;
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use zstd::bulk::{Compressor, Decompressor};

const MAGIC: &[u8; 4] = b"SHSF";
pub const VERSION: u16 = 4;
const HEADER_LEN: u64 = 6;
const TRAILER_LEN: u64 = 12;
pub const FILE_NAME: &str = "app.shs";
const ZSTD_LEVEL: i32 = 3;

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
}

/// The key of one `StreamingProgress` of a streaming query.
pub fn progress_id(query: u32, block: u32) -> i64 {
    i64::from(query) << 32 | i64::from(block)
}

/// Writes one `app.shs`. The file only appears under its real name after `finish`. Without that,
/// nothing is left of it.
/// Only one writer may use a folder at a time.
pub struct Writer {
    out: BufWriter<File>,
    temp: PathBuf,
    target: PathBuf,
    offset: u64,
    blocks: HashMap<(u32, u64, u64), BlockRef>,
    finished: bool,
}

impl Drop for Writer {
    fn drop(&mut self) {
        if !self.finished {
            // There may be an error to report already, and the next writer starts the file over.
            let _ = std::fs::remove_file(&self.temp);
        }
    }
}

impl Writer {
    pub fn create(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        let temp = dir.join(format!("{FILE_NAME}.tmp"));
        let mut out = BufWriter::new(
            File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&temp)
                .with_context(|| format!("create {}", temp.display()))?,
        );
        out.write_all(MAGIC)?;
        out.write_all(&VERSION.to_le_bytes())?;
        Ok(Self {
            out,
            temp,
            target: dir.join(FILE_NAME),
            offset: HEADER_LEN,
            blocks: HashMap::new(),
            finished: false,
        })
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
        self.out.write_all(bytes)?;
        let crc32c = crc32c::crc32c(bytes);
        for &(key_a, key_b) in keys {
            let block = BlockRef {
                kind: kind as u32,
                key_a,
                key_b,
                file: 0,
                offset: self.offset,
                len: bytes.len() as u64,
                crc32c,
            };
            self.blocks.insert((kind as u32, key_a, key_b), block);
        }
        self.offset += bytes.len() as u64;
        Ok(())
    }

    /// Reads back a block added earlier.
    pub fn read(&mut self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<Vec<u8>>> {
        let Some(block) = self.blocks.get(&(kind as u32, key_a, key_b)) else { return Ok(None) };
        self.out.flush()?;
        let mut bytes = vec![0; block.len as usize];
        self.out.get_ref().read_exact_at(&mut bytes, block.offset)?;
        Ok(Some(bytes))
    }

    pub fn finish(mut self) -> Result<()> {
        let mut blocks: Vec<_> = std::mem::take(&mut self.blocks).into_values().collect();
        blocks.sort_unstable_by_key(|block| block.offset);
        let index = Index { files: vec![FILE_NAME.into()], blocks }.encode_to_vec();
        let index_len = u32::try_from(index.len()).context("the index is over 4 GiB")?;
        self.out.write_all(&index)?;
        self.out.write_all(&index_len.to_le_bytes())?;
        self.out.write_all(&crc32c::crc32c(&index).to_le_bytes())?;
        self.out.write_all(MAGIC)?;
        self.out.flush()?;
        self.out.get_ref().sync_all()?;
        std::fs::rename(&self.temp, &self.target)?;
        self.finished = true;
        Ok(())
    }
}

/// Reads single blocks by key. Opening reads only the index. The file is opened again for each
/// read, because a server can have more readers than it may have open files.
pub struct Reader {
    path: PathBuf,
    blocks: HashMap<(u32, u64, u64), BlockRef>,
}

impl Reader {
    pub fn open(dir: &Path) -> Result<Self> {
        let path = dir.join(FILE_NAME);
        let file = File::open(&path).with_context(|| format!("open {}", path.display()))?;
        let size = file.metadata()?.len();
        ensure!(size >= HEADER_LEN + TRAILER_LEN, "{} is too short", path.display());

        let mut header = [0; HEADER_LEN as usize];
        file.read_exact_at(&mut header, 0)?;
        ensure!(&header[..4] == MAGIC, "{} is not a history file", path.display());
        let version = u16::from_le_bytes([header[4], header[5]]);
        if version != VERSION {
            bail!("{} has format version {version}, this server reads {VERSION}", path.display());
        }

        let mut trailer = [0; TRAILER_LEN as usize];
        file.read_exact_at(&mut trailer, size - TRAILER_LEN)?;
        ensure!(&trailer[8..] == MAGIC, "{} is incomplete", path.display());
        let len = u32::from_le_bytes(trailer[..4].try_into()?) as u64;
        let crc = u32::from_le_bytes(trailer[4..8].try_into()?);
        ensure!(len <= size - HEADER_LEN - TRAILER_LEN, "{} has a damaged index", path.display());
        let mut index = vec![0; len as usize];
        file.read_exact_at(&mut index, size - TRAILER_LEN - len)?;
        ensure!(crc32c::crc32c(&index) == crc, "{} has a damaged index", path.display());

        let index = Index::decode(index.as_slice())?;
        let fits = |b: &BlockRef| b.offset.checked_add(b.len).is_some_and(|end| end <= size);
        ensure!(index.blocks.iter().all(fits), "{} has a damaged index", path.display());
        let blocks = index.blocks.into_iter().map(|b| ((b.kind, b.key_a, b.key_b), b)).collect();
        Ok(Self { path, blocks })
    }

    /// Returns `None` when the job has no such block.
    pub fn read(&self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<Vec<u8>>> {
        let Some(block) = self.blocks.get(&(kind as u32, key_a, key_b)) else { return Ok(None) };
        let file =
            File::open(&self.path).with_context(|| format!("open {}", self.path.display()))?;
        let mut bytes = vec![0; block.len as usize];
        file.read_exact_at(&mut bytes, block.offset)?;
        ensure!(
            crc32c::crc32c(&bytes) == block.crc32c,
            "{kind:?} block {key_a}/{key_b} of {} is damaged. Delete this file and restart the server to convert the event log again",
            self.path.display()
        );
        Ok(Some(bytes))
    }

    pub fn message<M: Message + Default>(
        &self,
        kind: BlockKind,
        key_a: u64,
        key_b: u64,
    ) -> Result<Option<M>> {
        self.read(kind, key_a, key_b)?.map(|bytes| unpack(&bytes)).transpose()
    }

    /// Reads messages that are in shared blocks, and each block only once. Calls `each` with the
    /// position of the ID and its message, in the order of the file.
    pub fn shared<M: Message + Default>(
        &self,
        kind: BlockKind,
        ids: &[i64],
        mut each: impl FnMut(usize, M) -> Result<()>,
    ) -> Result<()> {
        let mut places: Vec<_> = (ids.iter().enumerate())
            .filter_map(|(at, id)| Some((self.blocks.get(&(kind as u32, *id as u64, 0))?, at)))
            .collect();
        places.sort_unstable_by_key(|(block, at)| (block.offset, *at));
        for places in places.chunk_by(|a, b| a.0.offset == b.0.offset) {
            let block: SharedBlock =
                self.message(kind, ids[places[0].1] as u64, 0)?.unwrap_or_default();
            for (_, at) in places {
                let bytes = block.messages.get(&ids[*at]).context("a shared block lacks an ID")?;
                each(*at, M::decode(&bytes[..])?)?;
            }
        }
        Ok(())
    }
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

pub fn unpack<M: Message + Default>(bytes: &[u8]) -> Result<M> {
    Ok(M::decode(&zstd::decode_all(bytes)?[..])?)
}
