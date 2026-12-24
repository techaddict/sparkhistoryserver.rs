use shs_format::container::{BlockKind, Reader};
use shs_format::tasks::{Column, TaskBlock};
use shs_replay::{columns, convert::convert};

/// Every field has its own value, so a wrong JSON name or a swapped column shows up.
#[test]
fn every_field_lands_in_its_column() {
    let dir = tempfile::tempdir().unwrap();
    let start = |id: u64| {
        format!(
            r#"{{"Event":"SparkListenerTaskStart","Stage ID":3,"Stage Attempt ID":1,"Task Info":{{"Task ID":{id}}}}}"#
        )
    };
    let stage = r#"{"Event":"SparkListenerStageCompleted","Stage Info":{"Stage ID":3,"Stage Attempt ID":1,"Stage Name":"s","Number of Tasks":3}}"#;
    let end = r#"{"Event":"SparkListenerTaskEnd","Stage ID":3,"Stage Attempt ID":1,"Task Info":{"Task ID":1,"Index":2,"Attempt":3,"Partition ID":4,"Launch Time":5,"Executor ID":"e","Host":"h","Locality":"ANY","Speculative":true,"Getting Result Time":7,"Finish Time":6,"Failed":true,"Killed":false},"Task Metrics":{"Executor Deserialize Time":20,"Executor Deserialize CPU Time":21,"Executor Run Time":22,"Executor CPU Time":23,"Peak Execution Memory":24,"Result Size":25,"JVM GC Time":26,"Result Serialization Time":27,"Memory Bytes Spilled":28,"Disk Bytes Spilled":29,"Shuffle Read Metrics":{"Remote Blocks Fetched":34,"Local Blocks Fetched":35,"Fetch Wait Time":36,"Remote Bytes Read":37,"Remote Bytes Read To Disk":38,"Local Bytes Read":39,"Total Records Read":40,"Remote Requests Duration":41},"Shuffle Write Metrics":{"Shuffle Bytes Written":42,"Shuffle Write Time":43,"Shuffle Records Written":44},"Input Metrics":{"Bytes Read":30,"Records Read":31},"Output Metrics":{"Bytes Written":32,"Records Written":33}}}"#;
    let old = r#"{"Event":"SparkListenerTaskEnd","Stage ID":3,"Stage Attempt ID":1,"Task Info":{"Task ID":2,"Index":0,"Launch Time":5,"Executor ID":"e","Host":"h","Locality":"ANY","Getting Result Time":0,"Finish Time":6,"Failed":false,"Killed":true}}"#;
    // The last start comes after the stage was written, so it is ignored.
    let log = [&start(1), &start(2), end, old, stage, &start(9)].map(|s| s.to_string()).join("\n");
    std::fs::write(dir.path().join("log"), log).unwrap();
    convert(&dir.path().join("log"), &dir.path().join("out")).unwrap();

    let reader = Reader::open(&dir.path().join("out")).unwrap();
    let block = TaskBlock::parse(reader.read(BlockKind::Tasks, 3, 1).unwrap().unwrap()).unwrap();
    let text = |id| match block.column(id).unwrap() {
        Column::Str { dict, codes } => {
            codes.iter().map(|&c| dict[c as usize].clone()).collect::<Vec<_>>()
        }
        other => panic!("{other:?}"),
    };
    assert_eq!([10, 11, 12].map(|id| text(id)[0].clone()), ["e", "h", "ANY"]);
    assert_eq!(text(13), ["FAILED", "KILLED"]);
    for id in columns::all().into_iter().filter(|id| !(10..=13).contains(id)) {
        let first = if id == 8 || id == 9 { 1 } else { id as i64 };
        let second = match id {
            1 => 2,
            3 => 1,
            4 => -1,
            5 => 5,
            6 => 6,
            _ => 0,
        };
        assert_eq!(block.column(id).unwrap(), Column::Int(vec![first, second]), "column {id}");
    }
}
