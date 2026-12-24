use shs_replay::reason::{Counts, Reason};

fn reason(json: &str) -> Reason {
    serde_json::from_str(json).unwrap()
}

/// The texts of Spark's `TaskEndReason.toErrorString`.
#[test]
fn every_reason_has_sparks_text() {
    for (json, text) in [
        (r#"{"Reason":"Resubmitted"}"#, "Resubmitted (resubmitted due to lost executor)"),
        (r#"{"Reason":"TaskResultLost"}"#, "TaskResultLost (result lost from block manager)"),
        (
            r#"{"Reason":"TaskKilled","Kill Reason":"another attempt succeeded"}"#,
            "another attempt succeeded",
        ),
        (r#"{"Reason":"TaskKilled"}"#, "unknown reason"),
        (r#"{"Reason":"UnknownReason"}"#, "UnknownReason"),
        (
            r#"{"Reason":"TaskCommitDenied","Job ID":1,"Partition ID":2,"Attempt Number":3}"#,
            "TaskCommitDenied (Driver denied task commit) for job: 1, partition: 2, attemptNumber: 3",
        ),
        (
            r#"{"Reason":"ExecutorLostFailure","Executor ID":"4","Exit Caused By App":false,"Loss Reason":"gone"}"#,
            "ExecutorLostFailure (executor 4 exited unrelated to the running tasks) Reason: gone",
        ),
        (
            r#"{"Reason":"ExecutorLostFailure","Executor ID":"4"}"#,
            "ExecutorLostFailure (executor 4 exited caused by one of the running tasks)",
        ),
        (
            r#"{"Reason":"FetchFailed","Block Manager Address":{"Executor ID":"1","Host":"h","Port":7},"Shuffle ID":2,"Map ID":3,"Map Index":4,"Reduce ID":5,"Message":"m"}"#,
            "FetchFailed(BlockManagerId(1, h, 7, None), shuffleId=2, mapIndex=4, mapId=3, reduceId=5, message=\nm\n)",
        ),
        (
            r#"{"Reason":"FetchFailed","Shuffle ID":2,"Map ID":3,"Reduce ID":5,"Message":"m"}"#,
            "FetchFailed(null, shuffleId=2, mapIndex=Unknown, mapId=3, reduceId=5, message=\nm\n)",
        ),
        (
            r#"{"Reason":"FetchFailed","Shuffle ID":2,"Map ID":3,"Map Index":-2147483648,"Reduce ID":5,"Message":"m"}"#,
            "FetchFailed(null, shuffleId=2, mapIndex=Unknown, mapId=3, reduceId=5, message=\nm\n)",
        ),
        (
            r#"{"Reason":"ExceptionFailure","Class Name":"E","Description":"d","Full Stack Trace":"full"}"#,
            "full",
        ),
        (
            r#"{"Reason":"ExceptionFailure","Class Name":"E","Description":"d","Stack Trace":[{"Declaring Class":"a.B","Method Name":"c","File Name":"B.scala","Line Number":9},{"Declaring Class":"a.D","Method Name":"e","File Name":"D.java","Line Number":-2}]}"#,
            "E: d\n        a.B.c(B.scala:9)\n        a.D.e(Native Method)",
        ),
    ] {
        assert_eq!(reason(json).error().as_deref(), Some(text), "{json}");
    }
    assert_eq!(reason(r#"{"Reason":"Success"}"#).error(), None);
}

#[test]
fn reasons_count_as_completed_failed_or_killed() {
    for (kind, completed, failed, killed, active) in [
        ("Success", 1, 0, 0, 1),
        ("TaskKilled", 0, 0, 1, 1),
        ("TaskCommitDenied", 0, 0, 1, 1),
        ("Resubmitted", 0, 1, 0, 0),
        ("FetchFailed", 0, 1, 0, 1),
    ] {
        let counts = reason(&format!(r#"{{"Reason":"{kind}"}}"#)).counts();
        assert_eq!(counts, Counts { completed, failed, killed, active }, "{kind}");
    }
}
