use shs_format::columns::{DROPPED, HOST, TASK_ID};
use shs_format::container::{BlockKind, Writer, task_part};
use shs_format::tasks::{Column, StrBuilder, TaskBlock, encode, encode_last, merge};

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

#[test]
fn the_tasks_of_all_parts_are_read_as_one_block() {
    let columns = |ids: &[i64], dropped: Option<&[i64]>| {
        let mut hosts = StrBuilder::default();
        ids.iter().for_each(|id| hosts.push(&format!("host {}", id % 3)));
        let mut columns = vec![(TASK_ID, Column::Int(ids.to_vec())), (HOST, hosts.finish())];
        columns.extend(dropped.map(|dropped| (DROPPED, Column::Int(dropped.to_vec()))));
        columns
    };
    let dir = tempfile::tempdir().unwrap();
    let mut writer = Writer::create(dir.path()).unwrap();
    for (part, ids) in [[0, 5], [3, 1]].iter().enumerate() {
        let part = task_part(1, part as u32);
        let block = encode(2, &columns(ids, None)).unwrap();
        writer.add(BlockKind::TaskPart, 7, part, &block).unwrap();
    }
    let last = encode_last(1, &columns(&[2], Some(&[1, 0, 0, 1, 0])), 2, 4).unwrap();
    writer.add(BlockKind::Tasks, 7, 1, &last).unwrap();
    let check = |writer: &mut Writer, ids: &[i64], dropped: &[i64]| {
        let block = TaskBlock::read(|kind, a, b| writer.read(kind, a, b), 7, 1).unwrap().unwrap();
        assert_eq!(block.rows(), ids.len());
        assert_eq!(block.ints(TASK_ID).unwrap(), ids);
        assert_eq!(block.ints(DROPPED).unwrap(), dropped);
        let Column::Str { dict, codes } = block.column(HOST).unwrap() else { panic!("not text") };
        let hosts: Vec<_> = codes.iter().map(|&code| dict[code as usize].clone()).collect();
        assert_eq!(hosts, ids.iter().map(|id| format!("host {}", id % 3)).collect::<Vec<_>>());
    };
    check(&mut writer, &[0, 1, 2, 3, 5], &[1, 1, 0, 0, 0]);

    // The stage started over. Its old tasks are dropped.
    let old = TaskBlock::parse(last).unwrap();
    let new = columns(&[6, 4], Some(&[0, 1]));
    let merged = merge(&old, new, TASK_ID, Some((DROPPED, 1))).unwrap();
    writer.replace(BlockKind::Tasks, 7, 1, &merged).unwrap();
    check(&mut writer, &[0, 1, 2, 3, 4, 5, 6], &[1, 1, 1, 1, 1, 1, 0]);

    writer.forget(BlockKind::TaskPart, 7, task_part(1, 1)..=task_part(1, u32::MAX));
    let read = TaskBlock::read(|kind, a, b| writer.read(kind, a, b), 7, 1);
    assert!(format!("{:#}", read.err().unwrap()).contains("missing"));
}

/// Rows that are all the same take no space in the file.
#[test]
fn a_small_block_with_far_too_many_tasks_is_an_error() {
    let rows = 3_000_000;
    let block = encode(rows, &[(TASK_ID, Column::Int(vec![1; rows]))]).unwrap();
    let error = TaskBlock::parse(block).err().unwrap().to_string();
    assert!(error.starts_with("3000000 tasks don't fit into "), "{error}");
    let ids = (0..rows as i64).collect();
    assert!(TaskBlock::parse(encode(rows, &[(TASK_ID, Column::Int(ids))]).unwrap()).is_ok());
}
