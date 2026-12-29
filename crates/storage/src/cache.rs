//! Keeps parts of files in memory. A page makes several small reads of a history file, and each
//! would be a request.
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use shs_format::place::{Entry, Listed, Remote};
use std::collections::{BTreeMap, HashMap};
use std::io::Read;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

/// Files are read and kept in pieces of this size, so that most history files are one piece.
const PIECE: u64 = 1 << 20;

/// The address of a file, its size, when it changed, and which piece of it.
type Key = (Arc<str>, u64, i64, u64);

pub struct Cache {
    limit: usize,
    kept: Mutex<Kept>,
}

#[derive(Default)]
struct Kept {
    pieces: HashMap<Key, (Bytes, u64)>,
    /// By when they were last used.
    order: BTreeMap<u64, Key>,
    size: usize,
    clock: u64,
}

impl Cache {
    pub fn new(limit: usize) -> Self {
        Self { limit, kept: Mutex::default() }
    }

    fn get(&self, key: &Key) -> Option<Bytes> {
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        let Kept { pieces, order, clock, .. } = &mut *kept;
        let (bytes, used) = pieces.get_mut(key)?;
        *clock += 1;
        order.remove(used);
        order.insert(*clock, key.clone());
        *used = *clock;
        Some(bytes.clone())
    }

    fn put(&self, key: Key, bytes: Bytes) {
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        kept.clock += 1;
        let clock = kept.clock;
        kept.size += bytes.len();
        if let Some((old, used)) = kept.pieces.insert(key.clone(), (bytes, clock)) {
            kept.size -= old.len();
            kept.order.remove(&used);
        }
        kept.order.insert(clock, key);
        while kept.size > self.limit
            && let Some((_, oldest)) = kept.order.pop_first()
            && let Some((old, _)) = kept.pieces.remove(&oldest)
        {
            kept.size -= old.len();
        }
    }
}

/// Storage whose reads go through a cache.
pub struct Cached<R> {
    remote: R,
    cache: Arc<Cache>,
}

impl<R: Remote> Cached<R> {
    pub fn new(remote: R, cache: Arc<Cache>) -> Self {
        Self { remote, cache }
    }
}

impl<R: Remote> Remote for Cached<R> {
    fn url(&self) -> &str {
        self.remote.url()
    }

    fn entry(&self, path: &str) -> Result<Option<Entry>> {
        self.remote.entry(path)
    }

    fn list(&self, path: &str) -> Result<Vec<Entry>> {
        self.remote.list(path)
    }

    fn folders(&self, path: &str, known: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>> {
        self.remote.folders(path, known)
    }

    fn read(&self, path: &str, entry: &Entry, offset: u64, len: usize) -> Result<Vec<u8>> {
        let end = offset.checked_add(len as u64).filter(|end| *end <= entry.size);
        let end = end.context("this is past the end of the file")?;
        if len == 0 {
            return Ok(Vec::new());
        }
        let address: Arc<str> = format!("{}{path}", self.url()).into();
        let key = |piece| (address.clone(), entry.size, entry.modified, piece);
        let numbers = offset / PIECE..(end - 1) / PIECE + 1;
        let mut pieces: Vec<_> = numbers.clone().map(|piece| self.cache.get(&key(piece))).collect();
        // One request for everything from the first to the last piece that is missing.
        if let Some(first) = pieces.iter().position(Option::is_none) {
            let last = pieces.iter().rposition(Option::is_none).unwrap_or(first);
            let from = (numbers.start + first as u64) * PIECE;
            let until = ((numbers.start + last as u64 + 1) * PIECE).min(entry.size);
            let read = self.remote.read(path, entry, from, (until - from) as usize)?;
            ensure!(read.len() as u64 == until - from, "the file has become shorter");
            for (at, bytes) in read.chunks(PIECE as usize).enumerate() {
                // A copy, so that dropping a piece frees its memory.
                let bytes = Bytes::copy_from_slice(bytes);
                self.cache.put(key(numbers.start + (first + at) as u64), bytes.clone());
                pieces[first + at] = Some(bytes);
            }
        }
        let mut found = Vec::with_capacity(len);
        for (number, piece) in numbers.zip(pieces) {
            let piece = piece.context("a piece is missing")?;
            let start = number * PIECE;
            let from = offset.saturating_sub(start) as usize;
            let until = ((end - start) as usize).min(piece.len());
            found.extend_from_slice(&piece[from..until]);
        }
        Ok(found)
    }

    fn start(&self, path: &str, most: usize) -> Result<Vec<u8>> {
        self.remote.start(path, most)
    }

    fn open(&self, path: &str) -> Result<Box<dyn Read + Send>> {
        self.remote.open(path)
    }

    fn put(&self, path: &str, from: &Path) -> Result<()> {
        self.remote.put(path, from)
    }

    fn remove(&self, path: &str) -> Result<()> {
        self.remote.remove(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shs_format::place::Place;

    /// A file of 5 MiB and a bit, which counts the requests.
    struct Numbers(Mutex<Vec<(u64, usize)>>);

    const SIZE: usize = (5 << 20) + 10;

    fn byte(at: usize) -> u8 {
        (at / 1000 + at) as u8
    }

    impl Remote for Numbers {
        fn url(&self) -> &str {
            "test://"
        }
        fn entry(&self, _: &str) -> Result<Option<Entry>> {
            unreachable!()
        }
        fn list(&self, _: &str) -> Result<Vec<Entry>> {
            unreachable!()
        }
        fn folders(&self, _: &str, _: &dyn Fn(&Entry) -> bool) -> Result<Vec<Listed>> {
            unreachable!()
        }
        fn read(&self, _: &str, _: &Entry, offset: u64, len: usize) -> Result<Vec<u8>> {
            self.0.lock().unwrap().push((offset, len));
            Ok((offset as usize..offset as usize + len).map(byte).collect())
        }
        fn start(&self, _: &str, most: usize) -> Result<Vec<u8>> {
            self.0.lock().unwrap().push((0, most));
            Ok((0..most.min(SIZE)).map(byte).collect())
        }
        fn open(&self, _: &str) -> Result<Box<dyn Read + Send>> {
            unreachable!()
        }
        fn put(&self, _: &str, _: &Path) -> Result<()> {
            unreachable!()
        }
        fn remove(&self, _: &str) -> Result<()> {
            unreachable!()
        }
    }

    #[test]
    fn reads_whole_pieces_once_and_forgets_the_oldest() {
        const MB: usize = PIECE as usize;
        let cache = Arc::new(Cache::new(3 * MB));
        let file = Cached::new(Numbers(Mutex::default()), cache.clone());
        let entry = Entry { name: "a".into(), folder: false, size: SIZE as u64, modified: 1 };
        let read = |offset: usize, len: usize| {
            let bytes = file.read("/a", &entry, offset as u64, len).unwrap();
            assert!(bytes.iter().copied().eq((offset..offset + len).map(byte)), "{offset} {len}");
            std::mem::take(&mut *file.remote.0.lock().unwrap())
        };
        assert_eq!(read(SIZE - 12, 12), [(4 << 20, MB + 10)]);
        assert_eq!(read(SIZE - 100, 50), []);
        assert_eq!(read(10, 0), []);
        assert_eq!(read(MB - 1, 2), [(0, 2 * MB)]);
        assert_eq!(read(5, 10), []);
        // The last piece was used the longest ago, so it had to go.
        assert_eq!(read(SIZE - 100, 1), []);
        assert_eq!(read(SIZE - 1, 1), [(5 << 20, 10)]);
        // Now it is there again in place of the second one.
        assert_eq!(read(0, SIZE), [(1 << 20, 3 * MB)]);
        assert!(cache.kept.lock().unwrap().size <= 3 * MB);
        assert!(file.read("/a", &entry, SIZE as u64 - 1, 2).is_err());
        let newer = Entry { modified: 2, ..entry.clone() };
        file.read("/a", &newer, 0, 1).unwrap();
        assert_eq!(file.remote.0.lock().unwrap().len(), 1);
    }

    /// Else the starts of many logs would push out the history files.
    #[test]
    fn the_start_of_a_file_is_not_kept() {
        let cache = Arc::new(Cache::new(PIECE as usize));
        let remote = Arc::new(Cached::new(Numbers(Mutex::default()), cache.clone()));
        let entry = Entry { name: "a".into(), folder: false, size: SIZE as u64, modified: 1 };
        remote.read("/a", &entry, 0, 9).unwrap();
        let asked = || std::mem::take(&mut *remote.remote.0.lock().unwrap());
        asked();
        let start = Place::remote(remote.clone(), "b").start(1000).unwrap();
        assert!(start.into_iter().eq((0..1000).map(byte)));
        assert_eq!(asked(), [(0, 1000)]);
        assert_eq!(cache.kept.lock().unwrap().size, PIECE as usize);
        remote.read("/a", &entry, 0, 9).unwrap();
        assert_eq!(asked(), []);
    }
}
