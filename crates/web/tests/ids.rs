//! Application and attempt IDs come from a log, which can name anything.
mod common;

use common::{get, get_below, site};
use std::fs;

const ID: &str = "a');alert(1)//\"><script>x\\\n?#%27&é b";
/// What Spark Connect gives the jobs of an operation.
const TAG: &str = "SparkConnect_OperationTag_User_u_Session_s_Operation_o";
const ENCODED: &str =
    "a%27%29%3Balert%281%29%2F%2F%22%3E%3Cscript%3Ex%5C%0A%3F%23%2527%26%C3%A9%20b";

/// A small log with this ID, with a job, a stage, a stored RDD, a query of each kind, and a client of
/// each server.
fn log(id: &str, attempt: Option<&str>) -> String {
    let quote = |text: &str| text.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
    let attempt = attempt.map(|attempt| format!(r#","App Attempt ID":"{}""#, quote(attempt)));
    let rdd = r#"{"RDD ID":1,"Name":"r","Callsite":"c","Parent IDs":[],"Storage Level":{"Use Disk":false,"Use Memory":true,"Deserialized":true,"Replication":1},"Number of Partitions":1,"Number of Cached Partitions":0,"Memory Size":0,"Disk Size":0}"#;
    let stage = format!(
        r#"{{"Stage ID":0,"Stage Attempt ID":0,"Stage Name":"s","Number of Tasks":1,"RDD Info":[{rdd}],"Parent IDs":[],"Details":"d","Submission Time":2,"Completion Time":5,"Accumulables":[]}}"#
    );
    let block = r#"{"Event":"SparkListenerBlockUpdated","Block Updated Info":{"Block Manager ID":{"Executor ID":"driver","Host":"h","Port":1},"Block ID":"rdd_1_0","Storage Level":{"Use Disk":false,"Use Memory":true,"Deserialized":true,"Replication":1},"Memory Size":9,"Disk Size":0}}"#;
    let job = |id| {
        format!(
            r#"{{"Event":"SparkListenerJobStart","Job ID":{id},"Submission Time":2,"Stage Infos":[{stage}],"Stage IDs":[0],"Properties":{{"spark.job.description":"<a href=\"/x\">l</a>","spark.sql.execution.id":"0","spark.job.tags":"{TAG}","spark.jobGroup.id":"g"}}}}"#
        )
    };
    let client = |event: &str, fields: &str| {
        format!(r#"{{"Event":"org.apache.spark.sql.{event}",{fields},"extraTags":{{}}}}"#)
    };
    let end = |id| {
        format!(
            r#"{{"Event":"SparkListenerJobEnd","Job ID":{id},"Completion Time":6,"Job Result":{{"Result":"JobSucceeded"}}}}"#
        )
    };
    [
        format!(
            r#"{{"Event":"SparkListenerApplicationStart","App Name":"n","App ID":"{}","Timestamp":1,"User":"u"{}}}"#,
            quote(id),
            attempt.unwrap_or_default()
        ),
        r#"{"Event":"SparkListenerBlockManagerAdded","Block Manager ID":{"Executor ID":"driver","Host":"h","Port":1},"Maximum Memory":99,"Timestamp":1}"#.into(),
        r#"{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart","executionId":0,"rootExecutionId":0,"description":"d","details":"d","physicalPlanDescription":"p","sparkPlanInfo":{"nodeName":"n","simpleString":"s","children":[],"metadata":{},"metrics":[]},"time":2,"modifiedConfigs":{},"jobTags":[]}"#.into(),
        r#"{"Event":"org.apache.spark.sql.streaming.StreamingQueryListener$QueryStartedEvent","id":"q","runId":"r","name":"n","timestamp":"2026-12-24T00:00:00.000Z"}"#.into(),
        r#"{"Event":"org.apache.spark.sql.streaming.StreamingQueryListener$QueryProgressEvent","progress":{"id":"q","runId":"r","name":"n","timestamp":"2026-12-24T00:00:01.000Z","batchId":0,"batchDuration":1,"durationMs":{"addBatch":1},"eventTime":{},"stateOperators":[],"sources":[],"sink":{"description":"s","numOutputRows":1},"observedMetrics":{}}}"#.into(),
        r#"{"Event":"org.apache.spark.sql.streaming.StreamingQueryListener$QueryTerminatedEvent","id":"q","runId":"r","exception":null}"#.into(),
        client("connect.service.SparkListenerConnectSessionStarted", r#""sessionId":"s","userId":"u","eventTime":2"#),
        client("connect.service.SparkListenerConnectOperationStarted", &format!(r#""jobTag":"{TAG}","operationId":"o","eventTime":3,"sessionId":"s","userId":"u","userName":"u","statementText":"t","sparkSessionTags":[]"#)),
        client("hive.thriftserver.ui.SparkListenerThriftServerSessionCreated", r#""ip":"i","sessionId":"s","userName":"u","startTime":2"#),
        client("hive.thriftserver.ui.SparkListenerThriftServerOperationStart", r#""id":"o","sessionId":"s","statement":"t","groupId":"g","startTime":3,"userName":"u""#),
        job(0),
        job(1),
        format!(r#"{{"Event":"SparkListenerStageSubmitted","Stage Info":{stage}}}"#),
        block.into(),
        format!(r#"{{"Event":"SparkListenerStageCompleted","Stage Info":{stage}}}"#),
        end(0),
        end(1),
        r#"{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd","executionId":0,"time":7}"#.into(),
        client("connect.service.SparkListenerConnectOperationClosed", &format!(r#""jobTag":"{TAG}","operationId":"o","eventTime":7"#)),
        client("connect.service.SparkListenerConnectSessionClosed", r#""sessionId":"s","userId":"u","eventTime":8"#),
        client("hive.thriftserver.ui.SparkListenerThriftServerOperationClosed", r#""id":"o","closeTime":7"#),
        client("hive.thriftserver.ui.SparkListenerThriftServerSessionClosed", r#""sessionId":"s","finishTime":8"#),
        r#"{"Event":"SparkListenerApplicationEnd","Timestamp":9}"#.into(),
    ]
    .join("\n")
}

/// Puts the pages of an application next to those of one with a plain ID.
fn check(id: &str, attempt: Option<&str>, base: &str) {
    let folder = tempfile::tempdir().unwrap();
    let logs = folder.path().join("logs");
    fs::create_dir(&logs).unwrap();
    fs::write(logs.join("odd"), log(id, attempt)).unwrap();
    fs::write(logs.join("plain"), log("plain", None)).unwrap();
    let (site, _store) = site(logs.to_str().unwrap(), "");
    for page in [
        "jobs/?completedJob.pageSize=1",
        "jobs/job/?id=0",
        "stages/",
        "stages/stage/?id=0&attempt=0",
        "storage/",
        "storage/rdd/?id=1",
        "environment/",
        "executors/",
        "SQL/",
        "SQL/execution/?id=0",
        "StreamingQuery/",
        "StreamingQuery/statistics/?id=r",
        "connect/",
        "connect/session/?id=s&userId=dQ",
        "sqlserver/",
        "sqlserver/session/?id=s",
    ] {
        let odd = get(&site, &format!("{base}/{page}"));
        let plain = get(&site, &format!("/history/plain/{page}"));
        assert!(plain.starts_with("<!DOCTYPE"), "{page}: {plain}");
        assert!(!page.contains("pageSize") || plain.contains("page=2"), "{page}: {plain}");
        assert_eq!(odd.replace(base, "/history/plain"), plain, "{page}");
    }
    let below = |address: &str| get_below(&site, "/proxy", address);
    assert_eq!(below(&format!("{base}/")), format!("302 /proxy{base}/jobs/"));
    assert_eq!(below(&format!("{base}/nope/")), format!("302 /proxy{base}/jobs/"));
}

#[test]
fn an_id_can_not_break_out_of_a_link_or_script() {
    check(ID, None, &format!("/history/{ENCODED}"));
    check("a", Some(ID), &format!("/history/a/{ENCODED}"));
}

#[test]
fn the_newest_attempt_can_have_any_id() {
    let folder = tempfile::tempdir().unwrap();
    let logs = folder.path().join("logs");
    fs::create_dir(&logs).unwrap();
    fs::write(logs.join("odd"), log("a", Some(ID))).unwrap();
    let (site, _store) = site(logs.to_str().unwrap(), "");
    assert_eq!(get(&site, "/history/a"), format!("302 /history/a/{ENCODED}/"));
}
