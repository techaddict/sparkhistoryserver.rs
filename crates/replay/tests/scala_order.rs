use shs_replay::scala_order::{
    ConcurrentKeys, Table, hash_long, hash_pair, hash_str, small_set_order,
};

#[test]
fn hashes_follow_java_and_scala() {
    assert_eq!(hash_str("driver"), -1_323_526_104); // "driver".hashCode in Java
    assert_eq!(hash_str(""), 0);
    assert_eq!(hash_long(7), 7);
    assert_eq!(hash_long(-1), -1);
    assert_eq!(hash_long(1 << 32), 1);
}

#[test]
fn entries_are_listed_by_bucket() {
    let order = |values: &[i64]| {
        let table = Table::with_len(values.len());
        let mut values = values.to_vec();
        values.sort_by_key(|&value| table.key(hash_long(value)));
        values
    };
    assert_eq!(order(&[17, 3, 16, 2]), [16, 17, 2, 3]); // 16 buckets
    let mut many: Vec<i64> = (0..12).rev().collect();
    many.push(40);
    let sorted: Vec<i64> = (0..9).chain([40]).chain(9..12).collect();
    assert_eq!(order(&many), sorted); // 32 buckets, and 40 goes to the ninth
}

/// The expected values come from Scala 2.13.18 and Java 17.
#[test]
fn pairs_hash_as_in_scala() {
    let pairs = [(0, 0), (1, 0), (7, 3), (123_456, 1), (-1, 0)];
    let hashes = [-737_015_216, -818_150_187, 30_008_238, -744_734_154, 1_340_403_638];
    assert_eq!(pairs.map(hash_pair), hashes);
}

/// As a `ConcurrentHashMap[(Int, Int), Int]` listed them after the same calls.
#[test]
fn keys_are_listed_as_in_a_concurrent_map() {
    let mut map = ConcurrentKeys::default();
    (0..30).for_each(|id| map.insert((id, 0)));
    let mut keys: Vec<_> = (0..30).map(|id| (id, 0)).collect();
    map.sort(&mut keys);
    let ids: Vec<_> = keys.iter().map(|key| key.0).collect();
    let expected = [
        26, 0, 27, 12, 24, 8, 20, 16, 14, 22, 23, 5, 28, 11, 3, 13, 1, 9, 19, 21, 15, 7, 29, 17, 6,
        4, 2, 18, 10, 25,
    ];
    assert_eq!(ids, expected);

    // The table stays as large as it was.
    (0..30).step_by(2).for_each(|id| map.remove((id, 0)));
    (0..8).for_each(|id| map.insert((id, 1)));
    let mut keys: Vec<_> = (0..8).map(|id| (id, 1)).collect();
    keys.extend((1..30).step_by(2).map(|id| (id, 0)));
    map.sort(&mut keys);
    let expected = [
        (27, 0),
        (1, 1),
        (5, 1),
        (4, 1),
        (2, 1),
        (6, 1),
        (23, 0),
        (3, 1),
        (5, 0),
        (11, 0),
        (3, 0),
        (13, 0),
        (1, 0),
        (9, 0),
        (19, 0),
        (21, 0),
        (15, 0),
        (7, 0),
        (0, 1),
        (7, 1),
        (29, 0),
        (17, 0),
        (25, 0),
    ];
    assert_eq!(keys, expected);
}

#[test]
fn small_sets_are_listed_as_a_tree() {
    // What Scala 2.13 prints for these sets.
    assert_eq!(small_set_order(&[9, 7, 9, 8, 1]), [9, 7, 8, 1]);
    let order = [110, 106, 109, 113, 108, 112, 107, 111];
    assert_eq!(small_set_order(&[106, 107, 108, 109, 110, 112, 113, 111]), order);
    let order = [5, 1, 2047, 33, 65, 64, 3, 1_000_000, 31, 2, 70_000, 1025, -1];
    let mut values = order;
    values.sort_unstable();
    assert_eq!(small_set_order(&values), order);
}
