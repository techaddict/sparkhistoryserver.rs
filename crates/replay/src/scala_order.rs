//! The order in which Scala's `mutable.HashMap` and Java's `ConcurrentHashMap` list their entries.
//! Spark's API returns some lists in this order, so ours must too. Follows Scala 2.13. Neither map
//! ever shrinks.

/// Tracks how large the table of one map has grown.
#[derive(Debug, Clone, Copy)]
pub struct Table {
    buckets: usize,
}

impl Default for Table {
    fn default() -> Self {
        Self { buckets: 16 }
    }
}

impl Table {
    /// Call before adding a new key to a map that has `len` entries. Scala can also grow a map when
    /// `update` changes a key it already has, which this does not cover.
    pub fn grow(&mut self, len: usize) {
        if len + 1 >= self.buckets * 3 / 4 {
            self.buckets *= 2;
        }
    }

    /// The table after adding `len` keys to an empty map.
    pub fn with_len(len: usize) -> Self {
        let mut table = Self::default();
        (0..len).for_each(|len| table.grow(len));
        table
    }

    /// Entries sorted by this key are in the map's order, if equal keys keep the order of adding.
    pub fn key(&self, hash: i32) -> (usize, i32) {
        let hash = hash ^ (hash as u32 >> 16) as i32;
        (hash as u32 as usize & (self.buckets - 1), hash)
    }
}

pub fn hash_long(value: i64) -> i32 {
    match i32::try_from(value) {
        Ok(value) => value,
        Err(_) => (value ^ (value as u64 >> 32) as i64) as i32,
    }
}

/// Java's `String.hashCode`.
pub fn hash_str(value: &str) -> i32 {
    value.encode_utf16().fold(0, |hash, unit| hash.wrapping_mul(31).wrapping_add(unit as i32))
}

/// `hashCode` of Scala's `(Int, Int)`, which is `MurmurHash3.productHash`.
pub fn hash_pair(pair: (i32, i32)) -> i32 {
    let mix = |hash: u32, value: i32| {
        let value = (value as u32).wrapping_mul(0xcc9e_2d51).rotate_left(15);
        let hash = hash ^ value.wrapping_mul(0x1b87_3593);
        hash.rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64)
    };
    let mut hash = [hash_str("Tuple2"), pair.0, pair.1].into_iter().fold(0xcafe_babe, mix) ^ 2;
    hash = (hash ^ (hash >> 16)).wrapping_mul(0x85eb_ca6b);
    hash = (hash ^ (hash >> 13)).wrapping_mul(0xc2b2_ae35);
    (hash ^ (hash >> 16)) as i32
}

/// The keys of a `ConcurrentHashMap[(Int, Int), _]`, without its values.
pub struct ConcurrentKeys {
    buckets: Vec<Vec<(i32, i32)>>,
    len: usize,
}

impl Default for ConcurrentKeys {
    fn default() -> Self {
        Self { buckets: vec![Vec::new(); 16], len: 0 }
    }
}

impl ConcurrentKeys {
    fn spread(key: (i32, i32)) -> usize {
        let hash = hash_pair(key) as u32;
        (hash ^ (hash >> 16)) as usize
    }

    fn bucket(&self, key: (i32, i32)) -> usize {
        Self::spread(key) & (self.buckets.len() - 1)
    }

    /// Adds a key that is not there yet.
    pub fn insert(&mut self, key: (i32, i32)) {
        let bucket = self.bucket(key);
        self.buckets[bucket].push(key);
        self.len += 1;
        if self.len >= self.buckets.len() * 3 / 4 {
            self.grow();
        }
    }

    /// Splits each bucket in two. Java keeps the last keys that stay together as they are, and
    /// puts each of the others in front.
    fn grow(&mut self) {
        let size = self.buckets.len();
        let mut upper = vec![Vec::new(); size];
        for (lower, upper) in self.buckets.iter_mut().zip(&mut upper) {
            let keys = std::mem::take(lower);
            let goes_up = |key: &(i32, i32)| Self::spread(*key) & size != 0;
            let Some(last) = keys.last().map(goes_up) else { continue };
            let start = keys.iter().rposition(|key| goes_up(key) != last).map_or(0, |at| at + 1);
            for &key in keys[..start].iter().rev().chain(&keys[start..]) {
                if goes_up(&key) { upper.push(key) } else { lower.push(key) }
            }
        }
        self.buckets.append(&mut upper);
    }

    pub fn remove(&mut self, key: (i32, i32)) {
        let bucket = self.bucket(key);
        if let Some(position) = self.buckets[bucket].iter().position(|other| *other == key) {
            self.buckets[bucket].remove(position);
            self.len -= 1;
        }
    }

    /// Sorts keys of this map in the order in which Java lists them.
    pub fn sort(&self, keys: &mut [(i32, i32)]) {
        keys.sort_by_cached_key(|key| {
            let bucket = self.bucket(*key);
            (bucket, self.buckets[bucket].iter().position(|other| other == key))
        });
    }
}
