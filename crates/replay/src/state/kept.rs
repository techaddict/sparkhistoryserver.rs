//! Which entries of one kind Spark would still have. It drops the oldest when there are too many.
use std::collections::{BTreeSet, HashMap, HashSet};
use std::hash::Hash;

#[derive(Clone)]
pub struct Kept<K> {
    /// The age by which an entry is dropped, or `None` while it may not be.
    entries: HashMap<K, Option<i64>>,
    droppable: BTreeSet<(i64, K)>,
    dropped: HashSet<K>,
    /// Those that started over and were not saved since. They can have an entry from before.
    started_over: HashSet<K>,
}

impl<K> Default for Kept<K> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            droppable: BTreeSet::new(),
            dropped: HashSet::new(),
            started_over: HashSet::new(),
        }
    }
}

impl<K: Clone + Eq + Hash + Ord> Kept<K> {
    /// Adds or updates an entry. Returns whether it is saved for the first time, which is when
    /// Spark checks its limits. An entry that was dropped and comes back is not.
    pub fn save(&mut self, key: &K, age: Option<i64>) -> bool {
        let old = self.entries.insert(key.clone(), age);
        if let Some(Some(old)) = old {
            self.droppable.remove(&(old, key.clone()));
        }
        if let Some(age) = age {
            self.droppable.insert((age, key.clone()));
        }
        self.started_over.remove(key) || (old.is_none() && !self.dropped.contains(key))
    }

    /// Call when Spark starts over with an entry. Its next save is a first one again.
    pub fn start_over(&mut self, key: &K) {
        self.started_over.insert(key.clone());
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// How many entries may be dropped.
    pub fn droppable(&self) -> usize {
        self.droppable.len()
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.entries.keys()
    }

    pub fn contains(&self, key: &K) -> bool {
        self.entries.contains_key(key)
    }

    /// Call when nothing is left of an entry.
    pub fn forget(&mut self, key: &K) {
        self.dropped.remove(key);
        self.started_over.remove(key);
    }

    /// Drops up to `count` entries, the lowest age first, then the lowest key.
    pub fn drop_oldest(&mut self, count: usize) -> Vec<K> {
        let oldest = std::iter::from_fn(|| self.droppable.pop_first()).take(count);
        let dropped: Vec<K> = oldest.map(|(_, key)| key).collect();
        for key in &dropped {
            self.entries.remove(key);
            self.dropped.insert(key.clone());
        }
        dropped
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_save_after_starting_over_counts_as_first() {
        let mut kept = Kept::default();
        assert!(kept.save(&1, Some(5)));
        assert!(!kept.save(&1, Some(5)));
        kept.start_over(&1);
        assert_eq!(kept.drop_oldest(1), [1]);
        // It was dropped after it started over, but before it was saved again.
        assert!(kept.save(&1, Some(7)));
        assert!(!kept.save(&1, Some(7)));
        kept.start_over(&1);
        assert!(kept.save(&1, Some(7)));
        assert_eq!(kept.drop_oldest(1), [1]);
        assert!(!kept.save(&1, Some(7)));
    }
}
