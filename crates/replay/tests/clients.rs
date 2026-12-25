//! Spark Connect and the Thrift server. All expected values are what the listeners of Spark's
//! branch-4.4 store for the same events, but an open Connect operation has its latest state here.
mod common;
use common::*;
use shs_format::container::BlockKind;
use shs_format::proto::{ClientTexts, Clients};
use shs_replay::limits::Limits;

fn connect(name: &str, fields: &str) -> String {
    let server = "org.apache.spark.sql.connect.service.SparkListenerConnect";
    format!(r#"{{"Event":"{server}{name}",{fields}}}"#)
}

/// An event of the operation `key`.
fn connect_operation(name: &str, key: &str, time: i64) -> String {
    let texts = r#""sessionId":"s","userId":"u","statementText":"st","errorMessage":"bad""#;
    let tag = format!(r#""jobTag":"SparkConnect_OperationTag_{key}""#);
    connect(&format!("Operation{name}"), &format!(r#"{tag},"eventTime":{time},{texts}"#))
}

fn thrift(name: &str, fields: &str) -> String {
    let server = "org.apache.spark.sql.hive.thriftserver.ui.SparkListenerThriftServer";
    format!(r#"{{"Event":"{server}{name}",{fields}}}"#)
}

fn thrift_start(key: &str, group: &str, time: i64) -> String {
    let fields = r#""sessionId":"s","userName":"u","statement":"st""#;
    let fields = format!(r#""id":"{key}","groupId":"{group}","startTime":{time},{fields}"#);
    thrift("OperationStart", &fields)
}

fn thrift_finish(key: &str, time: i64) -> String {
    thrift("OperationFinish", &format!(r#""id":"{key}","finishTime":{time}"#))
}

fn thrift_close(key: &str, time: i64) -> String {
    thrift("OperationClosed", &format!(r#""id":"{key}","closeTime":{time}"#))
}

fn job(id: u32, property: &str, value: &str) -> String {
    let start = job_start(id, &[]);
    format!(r#"{},"Properties":{{"{property}":"{value}"}}}}"#, start.strip_suffix('}').unwrap())
}

fn query(id: u32, key: &str) -> String {
    let event = "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart";
    let tags = format!(r#""jobTags":["SparkConnect_OperationTag_{key}"]"#);
    format!(r#"{{"Event":"{event}","executionId":{id},"time":5,{tags}}}"#)
}

/// The sessions and operations that Spark would still have, with at most `limit` of each.
fn clients(limit: usize, events: Vec<String>) -> (Vec<String>, Vec<String>) {
    let limits = Limits {
        connect_operations: limit,
        thrift_sessions: limit,
        thrift_operations: limit,
        ..Default::default()
    };
    let history = limited(&[vec![app_start()], events].concat(), limits);
    let (mut sessions, mut operations) = (Vec::new(), Vec::new());
    for server in [0, 1] {
        let clients: Option<Clients> =
            history.reader.message(BlockKind::Clients, server, 0).unwrap();
        let clients = clients.unwrap_or_default();
        for s in clients.sessions.iter().filter(|s| !s.dropped) {
            sessions.push(format!("{} {:?} {}-{}", s.id, s.user, s.start_time, s.finish_time));
        }
        for o in clients.operations.iter().filter(|o| !o.dropped) {
            let mut texts = ClientTexts::default();
            let set = |_, found| {
                texts = found;
                Ok(())
            };
            history.reader.shared(BlockKind::ClientTexts, &[o.texts], set).unwrap();
            let key = o.key.trim_start_matches("SparkConnect_OperationTag_");
            let times = format!("{}-{}-{}", o.start_time, o.finish_time, o.close_time);
            let mut row = format!("{key} {} {times} {} {:?}", o.user, o.state, o.jobs);
            row += &format!(" {:?} {}", o.queries, texts.statement);
            if !o.only_statement {
                row += &format!(" {} {}", texts.plan, texts.error);
            }
            operations.push(row.trim_end().to_owned());
        }
    }
    (sessions, operations)
}

#[test]
fn a_closed_connect_operation_starts_over_for_a_late_job_or_query() {
    let (_, operations) = clients(
        10,
        vec![
            connect_operation("Started", "a", 1),
            connect_operation("Started", "b", 2),
            connect_operation("Started", "c", 3),
            connect_operation("Failed", "c", 4),
            query(7, "a"),
            query(7, "a"),
            query(8, "a"),
            job(1, "spark.job.tags", "SparkConnect_OperationTag_a"),
            // The first of the sorted tags counts.
            job(2, "spark.job.tags", "z,SparkConnect_OperationTag_c,SparkConnect_OperationTag_b"),
            query(8, "b"),
            connect_operation("Failed", "a", 4),
            connect_operation("Closed", "a", 5),
            connect_operation("Closed", "b", 0),
            // A job keeps the queries, and a query keeps the jobs.
            job(3, "spark.job.tags", "SparkConnect_OperationTag_a"),
            query(9, "b"),
        ],
    );
    let expected = [
        "a u 1-0-0 STARTED [3] [7, 8] st",
        "b u 2-0-0 STARTED [2] [9] st",
        "c u 3-4-0 FAILED [] [] st  bad",
    ];
    assert_eq!(operations, expected);
}

#[test]
fn a_thrift_job_goes_to_the_open_operations_of_its_group_or_else_to_the_closed_ones() {
    let (_, operations) = clients(
        10,
        vec![
            thrift_start("a", "g", 1),
            thrift("OperationParsed", r#""id":"a","executionPlan":"plan""#),
            thrift("OperationError", r#""id":"a","errorMsg":"bad","finishTime":2"#),
            thrift_start("b", "g", 3),
            thrift_start("c", "other", 4),
            // Takes it to another group.
            thrift_start("c", "third", 5),
            thrift_close("a", 6),
            job(1, "spark.jobGroup.id", "g"),
            thrift_close("b", 0),
            // Both start over, and then have no group.
            job(2, "spark.jobGroup.id", "g"),
            job(3, "spark.jobGroup.id", "g"),
            job(4, "spark.jobGroup.id", ""),
            job(5, "spark.jobGroup.id", "other"),
            job(6, "spark.jobGroup.id", "third"),
        ],
    );
    let expected = [
        "a u 1-0-0 STARTED [4] [] st",
        "b u 3-0-0 STARTED [4] [] st",
        "c u 4-0-0 STARTED [6] [] st",
    ];
    assert_eq!(operations, expected);
}

#[test]
fn a_dropped_operation_stays_dropped() {
    let (_, operations) = clients(
        1,
        vec![
            thrift_start("a", "g", 1),
            thrift_start("b", "g", 2),
            thrift_finish("a", 3),
            thrift_finish("b", 4),
            thrift_close("a", 5),
            thrift_close("b", 6),
            job(1, "spark.jobGroup.id", "g"),
            job(2, "spark.jobGroup.id", ""),
            connect_operation("Started", "a", 1),
            connect_operation("Started", "b", 2),
            connect_operation("Finished", "a", 3),
            connect_operation("Finished", "b", 4),
            connect_operation("Closed", "a", 5),
            connect_operation("Closed", "b", 6),
            job(3, "spark.job.tags", "SparkConnect_OperationTag_a"),
            query(1, "a"),
        ],
    );
    assert_eq!(operations, ["b u 2-4-6 CLOSED [] [] st", "b u 2-0-0 STARTED [2] [] st"]);
}

#[test]
fn a_thrift_session_can_start_again_only_after_its_end() {
    let start = |id: &str, time: i64| {
        let fields = format!(r#""sessionId":"{id}","ip":"1","userName":"u","startTime":{time}"#);
        thrift("SessionCreated", &fields)
    };
    let close = |id: &str, time: i64| {
        thrift("SessionClosed", &format!(r#""sessionId":"{id}","finishTime":{time}"#))
    };
    let (sessions, _) = clients(
        10,
        vec![
            start("a", 1),
            start("a", 2),
            close("a", 3),
            close("a", 4),
            start("b", 5),
            close("b", 6),
            start("b", 7),
            start("c", 8),
            close("c", 0),
        ],
    );
    assert_eq!(sessions, [r#"a "u" 1-3"#, r#"b "u" 7-0"#, r#"c "u" 8-0"#]);
    // One that ended at 0 is never dropped.
    let (sessions, _) = clients(
        1,
        vec![
            start("a", 1),
            close("a", 0),
            start("b", 1),
            close("b", 9),
            start("c", 1),
            close("c", 8),
        ],
    );
    assert_eq!(sessions, [r#"a "u" 1-0"#]);
}

#[test]
fn a_thrift_event_can_lack_its_time_and_user() {
    let (sessions, operations) = clients(
        10,
        vec![
            thrift(
                "SessionCreated",
                r#""sessionId":"a","ip":"1","userName":null,"startTime":null"#,
            ),
            thrift("OperationStart", r#""id":"a","sessionId":"a","statement":"st","groupId":"g""#),
            thrift(
                "OperationStart",
                r#""id":"b","sessionId":"a","statement":"st","groupId":"g","userName":null,"startTime":null"#,
            ),
            thrift("OperationFinish", r#""id":"b","finishTime":null"#),
            thrift("OperationClosed", r#""id":"b","closeTime":null"#),
        ],
    );
    assert_eq!(sessions, [r#"a "" 0-0"#]);
    let expected = ["a UNKNOWN 0-0-0 STARTED [] [] st", "b UNKNOWN 0-0-0 CLOSED [] [] st"];
    assert_eq!(operations, expected);
}
