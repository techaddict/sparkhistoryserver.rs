//! The order in which Scala's `mutable.HashMap` lists its entries. Spark's API returns some lists
//! in this order, so ours must too. Follows Scala 2.13, where a map never shrinks.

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
