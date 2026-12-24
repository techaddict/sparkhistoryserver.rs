use shs_replay::scala_order::{Table, hash_long, hash_str};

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
