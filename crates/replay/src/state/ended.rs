//! Jobs, stages or queries that ended. Only the newest are kept as they are. The others are compressed,
//! already as pieces of the block that they end up in.
use anyhow::{Context, Result};
use prost::Message;
use shs_format::container::{BlockKind, HIDDEN, Writer, pack, unpack};
use shs_format::proto::{JobData, Jobs, SqlExecution, SqlExecutions, StageData, Stages};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

/// In a piece. At most twice as many.
const ROWS: usize = 256;

pub trait Row: Clone + 'static {
    /// The message with all rows of the application.
    type All: Message + Default;
    fn all(rows: Vec<Self>) -> Self::All;
    fn rows(all: Self::All) -> Vec<Self>;
    fn set_dropped(&mut self, dropped: bool);
}

macro_rules! row {
    ($row:ident, $all:ident, $rows:ident) => {
        impl Row for $row {
            type All = $all;

            fn all($rows: Vec<Self>) -> $all {
                #[allow(clippy::needless_update)] // some have more fields
                $all { $rows, ..Default::default() }
            }

            fn rows(all: $all) -> Vec<Self> {
                all.$rows
            }

            fn set_dropped(&mut self, dropped: bool) {
                self.dropped = dropped;
            }
        }
    };
}

row!(JobData, Jobs, jobs);
row!(StageData, Stages, stages);
row!(SqlExecution, SqlExecutions, executions);

#[derive(Clone)]
pub struct Ended<K, R> {
    rows: BTreeMap<K, R>,
    /// By their first key. No two overlap. A copy of this shares them.
    pieces: BTreeMap<K, Arc<Piece<K>>>,
    compress: bool,
}

struct Piece<K> {
    keys: Vec<K>,
    /// Whether Spark dropped all of its rows. They are marked then.
    dropped: bool,
    bytes: Vec<u8>,
}

impl<K: Ord + Copy, R: Row> Ended<K, R> {
    pub fn new(compress: bool) -> Self {
        Self { rows: BTreeMap::new(), pieces: BTreeMap::new(), compress }
    }

    /// The first key of the piece that has the key.
    fn piece(&self, key: &K) -> Option<K> {
        let (first, piece) = self.pieces.range(..=key).next_back()?;
        piece.keys.binary_search(key).ok().map(|_| *first)
    }

    pub fn contains(&self, key: &K) -> bool {
        self.rows.contains_key(key) || self.piece(key).is_some()
    }

    /// Adds a row, or puts it in place of the one with the same key. `is_kept` says whether Spark
    /// still has a row.
    pub fn insert(&mut self, key: K, row: R, is_kept: impl Fn(&K) -> bool) -> Result<()> {
        self.remove(&key)?;
        self.rows.insert(key, row);
        if !self.compress || self.rows.len() < 2 * ROWS {
            return Ok(());
        }
        let rest = self.rows.keys().nth(ROWS).copied().context("there are more")?;
        let rest = self.rows.split_off(&rest);
        let rows = std::mem::replace(&mut self.rows, rest);
        self.add(rows)?;
        let is_dropped = |piece: &Piece<K>| !piece.dropped && !piece.keys.iter().any(&is_kept);
        let dropped = self.pieces.iter().filter(|(_, piece)| is_dropped(piece));
        for first in dropped.map(|(first, _)| *first).collect::<Vec<_>>() {
            let mut rows = self.take(&first)?;
            rows.values_mut().for_each(|row| row.set_dropped(true));
            self.add_piece(rows, true)?;
        }
        Ok(())
    }

    pub fn remove(&mut self, key: &K) -> Result<Option<R>> {
        if let Some(row) = self.rows.remove(key) {
            return Ok(Some(row));
        }
        let Some(first) = self.piece(key) else { return Ok(None) };
        let mut rows = self.take(&first)?;
        let row = rows.remove(key);
        self.add_piece(rows, false)?;
        Ok(row)
    }

    /// Takes out a piece.
    fn take(&mut self, first: &K) -> Result<BTreeMap<K, R>> {
        let piece = self.pieces.remove(first).context("no such piece")?;
        Ok(piece.keys.iter().copied().zip(R::rows(unpack(&piece.bytes)?)).collect())
    }

    fn add_piece(&mut self, rows: BTreeMap<K, R>, dropped: bool) -> Result<()> {
        let (keys, rows): (Vec<K>, Vec<R>) = rows.into_iter().unzip();
        if let Some(first) = keys.first().copied() {
            let mut bytes = pack(&R::all(rows))?;
            bytes.shrink_to_fit(); // it has room for incompressible ones
            self.pieces.insert(first, Arc::new(Piece { keys, dropped, bytes }));
        }
        Ok(())
    }

    /// Compresses rows. One that ended late belongs to a piece that is there already.
    fn add(&mut self, mut rows: BTreeMap<K, R>) -> Result<()> {
        while let Some(first) = rows.keys().next().copied() {
            let (mut piece, next) = {
                let before = self.pieces.range(..=first).next_back();
                let before = before.filter(|(_, piece)| piece.keys.last() > Some(&first));
                let next = self.pieces.range(first..).next().map(|(next, _)| *next);
                (before.map(|(first, _)| *first), next)
            };
            let rest = next.map(|next| rows.split_off(&next)).unwrap_or_default();
            let mut rows_here = std::mem::replace(&mut rows, rest);
            // Not a piece of its own for a few rows.
            if rows_here.len() < ROWS && piece.is_none() {
                piece = next;
            }
            if let Some(piece) = piece {
                rows_here.append(&mut self.take(&piece)?);
            }
            while rows_here.len() > 2 * ROWS {
                let half = rows_here.keys().nth(ROWS).copied().context("there are more")?;
                let rest = rows_here.split_off(&half);
                self.add_piece(std::mem::replace(&mut rows_here, rest), false)?;
            }
            self.add_piece(rows_here, false)?;
        }
        Ok(())
    }

    /// Forgets the oldest piece of which Spark has nothing any more, and returns its keys.
    pub fn drop_oldest(&mut self, is_live: impl Fn(&K) -> bool) -> Option<Vec<K>> {
        let can_go = |piece: &Piece<K>| piece.dropped && !piece.keys.iter().any(&is_live);
        let first = *self.pieces.iter().find(|(_, piece)| can_go(piece))?.0;
        self.pieces.remove(&first).map(|piece| piece.keys.clone())
    }

    /// Writes a block with the rows that Spark still has, and another one with the others if there are any.
    /// `last` makes the message with the newest rows, which can have more than them.
    pub fn write(
        mut self,
        kind: BlockKind,
        is_kept: impl Fn(&K) -> bool,
        last: impl FnOnce(Vec<R>) -> R::All,
        writer: &mut Writer,
    ) -> Result<()> {
        if let Some(end) = self.pieces.values().next_back().and_then(|p| p.keys.last()).copied() {
            let newest = self.rows.split_off(&end);
            let late = std::mem::replace(&mut self.rows, newest);
            self.add(late)?;
        }
        // Compressed parts of a message, one after another, are the compressed message.
        let (mut shown, mut hidden) = (Vec::new(), Vec::new());
        let mut hide = |mut rows: Vec<R>| -> Result<()> {
            if !rows.is_empty() {
                rows.iter_mut().for_each(|row| row.set_dropped(true));
                hidden.push(Cow::Owned(pack(&R::all(rows))?));
            }
            Ok(())
        };
        let split = |keys: &[K], rows: Vec<R>| {
            let (kept, dropped): (Vec<_>, Vec<_>) =
                keys.iter().zip(rows).partition(|(key, _)| is_kept(key));
            let rows = |found: Vec<(&K, R)>| found.into_iter().map(|(_, row)| row).collect();
            (rows(kept), rows(dropped))
        };
        for piece in self.pieces.values().filter(|piece| !piece.dropped) {
            let (kept, dropped): (Vec<R>, _) = split(&piece.keys, R::rows(unpack(&piece.bytes)?));
            hide(dropped)?;
            if !kept.is_empty() {
                shown.push(pack(&R::all(kept))?);
            }
        }
        let (keys, rows): (Vec<K>, Vec<R>) = self.rows.into_iter().unzip();
        let (kept, dropped) = split(&keys, rows);
        hide(dropped)?;
        shown.push(pack(&last(kept))?);
        hidden.extend(
            self.pieces.values().filter(|piece| piece.dropped).map(|p| Cow::Borrowed(&p.bytes[..])),
        );
        if !hidden.is_empty() {
            writer.add_pieces(
                kind,
                HIDDEN,
                &hidden.iter().map(|part| &**part).collect::<Vec<_>>(),
            )?;
        }
        writer.add_pieces(kind, 0, &shown.iter().map(|part| &part[..]).collect::<Vec<_>>())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shs_format::container::Reader;

    fn insert(ended: &mut Ended<i32, JobData>, id: i32, name: &str, first_kept: i32) {
        let row = JobData { job_id: id, name: name.into(), ..Default::default() };
        ended.insert(id, row, |id| *id >= first_kept).unwrap();
    }

    fn written(ended: &Ended<i32, JobData>, first_kept: i32) -> Vec<(i32, String, bool)> {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = Writer::create(dir.path()).unwrap();
        let all = |jobs| Jobs { jobs };
        let kept = |id: &i32| *id >= first_kept;
        ended.clone().write(BlockKind::Jobs, kept, all, &mut writer).unwrap();
        writer.finish().unwrap();
        let reader = Reader::open(dir.path()).unwrap();
        let shown: Jobs = reader.message(BlockKind::Jobs, 0, 0).unwrap().unwrap();
        let hidden: Jobs = reader.message(BlockKind::Jobs, HIDDEN, 0).unwrap().unwrap_or_default();
        assert!(
            shown.jobs.is_sorted_by_key(|job| job.job_id)
                && shown.jobs.iter().all(|job| !job.dropped)
        );
        assert!(hidden.jobs.iter().all(|job| job.dropped));
        let mut all = [hidden.jobs, shown.jobs].concat();
        all.sort_by_key(|job| job.job_id);
        all.into_iter().map(|job| (job.job_id, job.name, job.dropped)).collect()
    }

    #[test]
    fn compressed_rows_are_the_same_as_others() {
        let mut both = [Ended::new(true), Ended::new(false)];
        let late = [0, 5, 300, 301, 1500, 2999];
        for ended in &mut both {
            for id in (0..3000).filter(|id| !late.contains(id)) {
                insert(ended, id, "job", id - 100);
            }
            for id in late.into_iter().chain([700, 2990]) {
                insert(ended, id, "late", 2900);
            }
            assert_eq!(ended.remove(&800).unwrap().unwrap().job_id, 800);
            assert!(ended.remove(&800).unwrap().is_none());
            assert!(ended.contains(&801) && !ended.contains(&800));
            for id in 3000..4500 {
                insert(ended, id, "job", 2900);
            }
        }
        assert!(both[0].rows.len() < 2 * ROWS && both[0].pieces.len() > 8);
        assert!(both[0].pieces.values().all(|piece| piece.keys.len() <= 2 * ROWS));
        let rows = written(&both[0], 2900);
        assert_eq!(rows.len(), 4499);
        assert_eq!(rows, written(&both[1], 2900));

        // What Spark dropped can go, but not a piece with something that is started over.
        let mut left = rows.len();
        let gone = both[0].drop_oldest(|id| *id == 3).unwrap();
        assert!(!gone.contains(&3));
        while let Some(gone) = both[0].drop_oldest(|_| false) {
            left -= gone.len();
        }
        left -= gone.len();
        let rest = written(&both[0], 2900);
        assert_eq!(rest.len(), left);
        assert!(left < 1600 + 2 * ROWS + 1 && rest.iter().filter(|row| !row.2).count() == 1600);
    }
}
