mod common;
use common::*;
use shs_format::columns::*;

/// Every field has its own value, so a wrong JSON name or a swapped column shows up.
#[test]
fn every_field_lands_in_its_column() {
    let start = |id: u32| task_start(3, id);
    let full = r#"{"Event":"SparkListenerTaskEnd","Stage ID":3,"Stage Attempt ID":0,"Task End Reason":{"Reason":"TaskResultLost"},"Task Info":{"Task ID":1,"Index":2,"Attempt":3,"Partition ID":4,"Launch Time":5,"Executor ID":"e","Host":"h","Locality":"ANY","Speculative":true,"Getting Result Time":7,"Finish Time":6,"Failed":true,"Killed":false,"Accumulables":[{"ID":1,"Name":"internal.x","Update":1,"Value":2,"Internal":true},{"ID":2,"Name":"rows","Update":"1","Value":"2","Metadata":"sql"},{"ID":3,"Name":"mine","Update":"4","Value":"5"}]},"Task Metrics":{"Executor Deserialize Time":100,"Executor Deserialize CPU Time":101,"Executor Run Time":102,"Executor CPU Time":103,"Peak Execution Memory":104,"Result Size":105,"JVM GC Time":106,"Result Serialization Time":107,"Memory Bytes Spilled":108,"Disk Bytes Spilled":109,"Input Metrics":{"Bytes Read":110,"Records Read":111},"Output Metrics":{"Bytes Written":112,"Records Written":113},"Shuffle Read Metrics":{"Remote Blocks Fetched":114,"Local Blocks Fetched":115,"Fetch Wait Time":116,"Remote Bytes Read":117,"Remote Bytes Read To Disk":118,"Local Bytes Read":119,"Total Records Read":120,"Remote Requests Duration":121,"Push Based Shuffle":{"Corrupt Merged Block Chunks":125,"Merged Fetch Fallback Count":126,"Merged Remote Blocks Fetched":127,"Merged Local Blocks Fetched":128,"Merged Remote Chunks Fetched":129,"Merged Local Chunks Fetched":130,"Merged Remote Bytes Read":131,"Merged Local Bytes Read":132,"Merged Remote Requests Duration":133}},"Shuffle Write Metrics":{"Shuffle Bytes Written":122,"Shuffle Write Time":123,"Shuffle Records Written":124}}}"#;
    // As Spark 1.x wrote it.
    let old = r#"{"Event":"SparkListenerTaskEnd","Stage ID":3,"Stage Attempt ID":0,"Task End Reason":{"Reason":"Success"},"Task Info":{"Task ID":2,"Index":0,"Launch Time":5,"Executor ID":"e","Host":"h","Locality":"ANY","Getting Result Time":0,"Finish Time":6,"Failed":false}}"#;
    let lines = [
        app_start(),
        stage_start(3, ""),
        start(1),
        start(2),
        full.into(),
        old.into(),
        stage_end(3),
    ];
    let block = history(&lines).tasks(3, 0);

    for (column, values) in [
        (TASK_ID, [1, 2]),
        (INDEX, [2, 0]),
        (ATTEMPT, [3, 1]),
        (PARTITION, [4, -1]),
        (LAUNCH, [5, 5]),
        (FINISH, [6, 6]),
        (RESULT_FETCH_START, [7, 0]),
        (SPECULATIVE, [1, 0]),
        (HAS_METRICS, [1, 1]),
        (HAS_ERROR, [1, 0]),
    ] {
        assert_eq!(block.ints(column).unwrap(), values, "column {column}");
    }
    for (column, values) in [
        (EXECUTOR, ["e", "e"]),
        (HOST, ["h", "h"]),
        (LOCALITY, ["ANY", "ANY"]),
        (STATUS, ["FAILED", "SUCCESS"]),
        (ERROR, ["TaskResultLost (result lost from block manager)", ""]),
        (ACCUMULATORS, [r#"[{"id":3,"name":"mine","update":"4","value":"5"}]"#, ""]),
    ] {
        assert_eq!(text(&block, column), values, "column {column}");
    }
    for metric in 0..METRIC_COUNT as u32 {
        let values = [100 + i64::from(metric), 0];
        assert_eq!(block.ints(METRICS + metric).unwrap(), values, "metric {metric}");
    }
}

/// Spark tells by the deserialization time whether a task has metrics.
#[test]
fn a_task_with_a_negative_deserialization_time_has_no_metrics() {
    let end = |id: u32, time: i64| {
        let metrics = format!(r#""Task Metrics":{{"Executor Deserialize Time":{time},"#);
        task_end(3, id).replace(r#""Task Metrics":{"#, &metrics)
    };
    let lines = [
        app_start(),
        stage_start(3, ""),
        task_start(3, 1),
        task_start(3, 2),
        end(1, -1),
        end(2, 0),
        stage_end(3),
    ];
    assert_eq!(history(&lines).tasks(3, 0).ints(HAS_METRICS).unwrap(), [0, 1]);
}
