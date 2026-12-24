//! File layout: MAGIC, version, blocks, index, index length, index checksum, MAGIC.
use crate::proto::{BlockRef, Index};
use anyhow::{Context, Result, bail, ensure};
use prost::Message;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 4] = b"SHSF";
pub const VERSION: u16 = 1;
const HEADER_LEN: u64 = 6;
const TRAILER_LEN: u64 = 12;
const FILE_NAME: &str = "app.shs";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum BlockKind {
    Summary = 1,
    Tasks = 2,
}

/// Writes one `app.shs`. The file only appears under its real name after `finish`.
/// Only one writer may use a folder at a time.
pub struct Writer {
    out: BufWriter<File>,
    temp: PathBuf,
    target: PathBuf,
    offset: u64,
    blocks: Vec<BlockRef>,
    keys: HashSet<(u32, u64, u64)>,
}

impl Writer {
    pub fn create(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        let temp = dir.join(format!("{FILE_NAME}.tmp"));
        let mut out = BufWriter::new(
            File::create(&temp).with_context(|| format!("create {}", temp.display()))?,
        );
        out.write_all(MAGIC)?;
        out.write_all(&VERSION.to_le_bytes())?;
        Ok(Self {
            out,
            temp,
            target: dir.join(FILE_NAME),
            offset: HEADER_LEN,
            blocks: Vec::new(),
            keys: HashSet::new(),
        })
    }

    pub fn add(&mut self, kind: BlockKind, key_a: u64, key_b: u64, bytes: &[u8]) -> Result<()> {
        ensure!(
            self.keys.insert((kind as u32, key_a, key_b)),
            "{kind:?} block {key_a}/{key_b} was already added"
        );
        self.out.write_all(bytes)?;
        self.blocks.push(BlockRef {
            kind: kind as u32,
            key_a,
            key_b,
            file: 0,
            offset: self.offset,
            len: bytes.len() as u64,
            crc32c: crc32c::crc32c(bytes),
        });
        self.offset += bytes.len() as u64;
        Ok(())
    }

    pub fn finish(mut self) -> Result<()> {
        let index = Index { files: vec![FILE_NAME.into()], blocks: self.blocks }.encode_to_vec();
        let index_len = u32::try_from(index.len()).context("the index is over 4 GiB")?;
        self.out.write_all(&index)?;
        self.out.write_all(&index_len.to_le_bytes())?;
        self.out.write_all(&crc32c::crc32c(&index).to_le_bytes())?;
        self.out.write_all(MAGIC)?;
        self.out.into_inner()?.sync_all()?;
        std::fs::rename(&self.temp, &self.target)?;
        Ok(())
    }
}

/// Reads single blocks by key. Opening reads only the index.
pub struct Reader {
    file: File,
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
        let blocks = index.blocks.into_iter().map(|b| ((b.kind, b.key_a, b.key_b), b)).collect();
        Ok(Self { file, blocks })
    }

    /// Returns `None` when the job has no such block.
    pub fn read(&self, kind: BlockKind, key_a: u64, key_b: u64) -> Result<Option<Vec<u8>>> {
        let Some(block) = self.blocks.get(&(kind as u32, key_a, key_b)) else { return Ok(None) };
        let mut bytes = vec![0; block.len as usize];
        self.file.read_exact_at(&mut bytes, block.offset)?;
        ensure!(
            crc32c::crc32c(&bytes) == block.crc32c,
            "{kind:?} block {key_a}/{key_b} is damaged"
        );
        Ok(Some(bytes))
    }
}
