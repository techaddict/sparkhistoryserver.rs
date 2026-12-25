use shs_format::tasks::{Column, StrBuilder, TaskBlock, encode, merge};

#[test]
fn columns_round_trip_at_every_width() {
    let mut hosts = StrBuilder::default();
    ["a", "b", "a"].iter().for_each(|h| hosts.push(h));
    let hosts = hosts.finish();
    assert_eq!(hosts, Column::Str { dict: vec!["a".into(), "b".into()], codes: vec![0, 1, 0] });
    let columns = vec![
        (1, Column::Int(vec![5, 5, 5])),
        (2, Column::Int(vec![-1, 0, 254])),
        (3, Column::Int(vec![0, 65_535, 1])),
        (4, Column::Int(vec![0, 4_294_967_295, 1])),
        (5, Column::Int(vec![i64::MIN, 0, i64::MAX])),
        (6, hosts),
        (7, Column::Int(vec![0, 256, 1])),
        (8, Column::Int(vec![0, 65_536, 1])),
        (9, Column::Int(vec![0, 4_294_967_296, 1])),
        (10, Column::Str { dict: vec!["x".into()], codes: vec![0, 0, 0] }),
    ];
    let block = TaskBlock::parse(encode(3, &columns).unwrap()).unwrap();
    assert_eq!(block.rows(), 3);
    for (id, column) in &columns {
        assert_eq!(&block.column(*id).unwrap(), column, "column {id}");
    }
}

#[test]
fn a_text_column_without_rows_stays_text() {
    let columns = vec![(1, StrBuilder::default().finish())];
    let block = TaskBlock::parse(encode(0, &columns).unwrap()).unwrap();
    assert_eq!(block.column(1).unwrap(), columns[0].1);
}

#[test]
fn pages_sort_both_ways_with_task_id_ties() {
    let columns = vec![(1, Column::Int(vec![13, 11, 12, 10])), (2, Column::Int(vec![7, 9, 7, 1]))];
    let block = TaskBlock::parse(encode(4, &columns).unwrap()).unwrap();
    assert_eq!(block.page(2, 1, false, 0, 4).unwrap(), [3, 2, 0, 1]);
    assert_eq!(block.page(2, 1, true, 0, 4).unwrap(), [1, 0, 2, 3]);
    assert_eq!(block.page(2, 1, false, 2, 1).unwrap(), [0]);
    assert_eq!(block.page(2, 1, true, 0, 1).unwrap(), [1]);
}

#[test]
fn rejects_uneven_and_cut_off_data() {
    assert!(encode(2, &[(1, Column::Int(vec![1]))]).is_err());
    let bytes = encode(2, &[(1, Column::Int(vec![1, 2]))]).unwrap();
    let block = TaskBlock::parse(bytes[..bytes.len() - 1].to_vec()).unwrap();
    assert!(block.column(1).is_err());
    assert!(TaskBlock::parse(vec![1, 2]).is_err());
}

#[test]
fn merged_rows_are_sorted_together() {
    let text = |values: &[&str]| {
        let mut text = StrBuilder::default();
        values.iter().for_each(|value| text.push(value));
        text.finish()
    };
    let old = vec![(1, Column::Int(vec![1, 4])), (2, text(&["a", "b"]))];
    let old = TaskBlock::parse(encode(2, &old).unwrap()).unwrap();
    let new = vec![(1, Column::Int(vec![3, 2])), (2, text(&["b", "c"]))];
    let block = TaskBlock::parse(merge(&old, new, 1, None).unwrap()).unwrap();
    assert_eq!(block.ints(1).unwrap(), [1, 2, 3, 4]);
    let Column::Str { dict, codes } = block.column(2).unwrap() else { panic!("not text") };
    let values: Vec<_> = codes.iter().map(|&code| dict[code as usize].as_str()).collect();
    assert_eq!(values, ["a", "c", "b", "b"]);
}

#[test]
fn merging_uneven_or_missing_columns_is_an_error() {
    let ints = |id, values: &[i64]| (id, Column::Int(values.to_vec()));
    let old = encode(2, &[ints(1, &[1, 4]), ints(2, &[10, 40])]).unwrap();
    let old = TaskBlock::parse(old).unwrap();
    assert!(merge(&old, vec![ints(1, &[3, 2]), ints(2, &[5])], 1, None).is_err());
    assert!(merge(&old, vec![ints(1, &[3, 2]), ints(2, &[5, 6, 7])], 1, None).is_err());
    assert!(merge(&old, vec![ints(1, &[3, 2])], 1, None).is_err());
}
