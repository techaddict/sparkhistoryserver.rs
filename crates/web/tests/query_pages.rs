//! The pages about SQL queries, streaming queries, and the clients of Connect and Thrift servers.
mod common;

use common::{check, get, site};
use std::fs;

const CUSTOM_METRICS: &str = "spark.sql.streaming.ui.enabledCustomMetricList \
    stateOnCurrentVersionSizeBytes, loadedMapCacheHitCount,FORCESNAPSHOTCOUNT\n";

#[test]
fn pages_of_small_real_applications() {
    let (site, _store) = site("api/tests/live/logs", "");
    for (name, page) in [
        ("sql", "local-1798141814918/SQL/"),
        ("query", "local-1798141814918/SQL/execution/?id=3"),
        ("streaming", "local-1798142190548/StreamingQuery/"),
        (
            "statistics",
            "local-1798142190548/StreamingQuery/statistics/?id=adca2117-8ed2-46af-9d29-8ded8fcad743",
        ),
        ("connect", "local-1798142229696/connect/"),
        (
            "connect-session",
            "local-1798142229696/connect/session/?id=2fb2af1e-9267-4aba-8032-d5cdaccf05ac&userId=",
        ),
        ("thrift", "local-thrift/sqlserver/"),
        ("thrift-session", "local-thrift/sqlserver/session/?id=s5"),
    ] {
        check(&site, name, &format!("/history/{page}"));
    }
}

#[test]
fn pages_of_an_application_with_odd_names_and_numbers() {
    let (site, _store) = site("web/tests/pages/logs", CUSTOM_METRICS);
    for (name, page) in [
        ("odd-query", "SQL/execution/?id=3"),
        ("odd-query-with-parent", "SQL/execution/?id=12"),
        ("odd-streaming", "StreamingQuery/?completed.sort=Avg+Input+%2Fsec&completed.pageSize=3"),
        ("odd-statistics", "StreamingQuery/statistics/?id=13f38870-4fec-0f40-9efa-c2922f65ab4e"),
        ("odd-connect", "connect/?sqlstat.sort=Duration&sqlstat.desc=true&sqlstat.pageSize=7"),
        ("odd-connect-session", "connect/session/?id=s0&userId=YTti"),
        ("odd-thrift", "sqlserver/?sessionstat.sort=User"),
    ] {
        check(&site, name, &format!("/history/app-odd/{page}"));
    }
}

#[test]
fn a_setting_shows_queries_below_the_one_that_started_them() {
    for (properties, value) in
        [("", "true"), ("spark.ui.groupSQLSubExecutionEnabled false", "false")]
    {
        let (site, _store) = site("web/tests/pages/logs", properties);
        let page = get(&site, "/history/app-odd/SQL/");
        assert!(page.contains(&format!("data-value=\"{value}\"")), "{page}");
    }
}

#[test]
fn a_setting_limits_the_reports_of_a_streaming_query() {
    let address =
        "/history/app-odd/StreamingQuery/statistics/?id=13f38870-4fec-0f40-9efa-c2922f65ab4e";
    let batches = |properties: &str| {
        let (site, _store) = site("web/tests/pages/logs", properties);
        get(&site, address).matches("formattedTimeTipStrings[").count()
    };
    assert_eq!(batches(""), 12);
    assert_eq!(batches("spark.sql.streaming.ui.retainedProgressUpdates 5"), 5);
}

#[test]
fn wrong_parameters_get_sparks_answers() {
    let (site, _store) = site("web/tests/pages/logs", "");
    for (page, answer) in [
        ("SQL/execution/", "400 requirement failed: Missing execution id parameter"),
        ("SQL/execution/?id=x", "400 For input string: \"x\""),
        ("StreamingQuery/statistics/", "400 requirement failed: Missing id parameter"),
        ("StreamingQuery/statistics/?id=x", "400 Failed to find streaming query x"),
        ("connect/session/", "400 requirement failed: Missing id parameter"),
        ("connect/session/?id=s0", "400 requirement failed: Missing userId parameter"),
        ("connect/session/?id=s0&userId=YTtix", "400 userId must be a base64url-encoded string."),
        ("sqlserver/session/", "400 requirement failed: Missing id parameter"),
        ("sqlserver/session/?id=x", "400 requirement failed: Invalid sessionID[x]"),
    ] {
        assert_eq!(get(&site, &format!("/history/app-odd/{page}")), answer, "{page}");
    }
    for (page, note) in [
        ("SQL/execution/?id=99999", "No information to display for query 99999"),
        ("connect/session/?id=x&userId=YTti", "No information to display for session x"),
        ("StreamingQuery/?completed.sort=x", "Unknown Column: x"),
        ("connect/?sqlstat.sort=x", "Unknown column: x"),
        ("sqlserver/?sessionstat.sort=x", "Unknown column: x"),
    ] {
        let page = get(&site, &format!("/history/app-odd/{page}"));
        assert!(page.contains(note), "{page}");
    }
}

#[test]
fn every_script_and_style_that_these_pages_name_is_there() {
    let (site, _store) = site("web/tests/pages/logs", "");
    for page in [
        "SQL/",
        "SQL/execution/?id=3",
        "StreamingQuery/statistics/?id=13f38870-4fec-0f40-9efa-c2922f65ab4e",
        "connect/",
    ] {
        let page = get(&site, &format!("/history/app-odd/{page}"));
        for link in page.split('"').filter(|text| text.starts_with("/static/")) {
            assert!(!get(&site, link).starts_with("404"), "{link}");
        }
    }
}

/// The IDs of runs in a page, in order, without those of the links.
fn runs(page: &str) -> Vec<&str> {
    let runs = page.split("statistics/?id=").skip(1);
    runs.map(|part| part.split(['"', '<']).next().unwrap()).collect()
}

#[test]
fn queries_and_reports_of_the_same_time_come_by_their_keys() {
    let folder = tempfile::tempdir().unwrap();
    let logs = folder.path().join("logs");
    fs::create_dir(&logs).unwrap();
    let listener = "org.apache.spark.sql.streaming.StreamingQueryListener$";
    let mut log = vec![
        r#"{"Event":"SparkListenerApplicationStart","App Name":"n","App ID":"a","Timestamp":1,"User":"u"}"#.to_owned(),
    ];
    for (run, batches) in [("r3", vec![]), ("r1", vec![9, 10]), ("r4", vec![0]), ("r2", vec![])] {
        log.push(format!(
            r#"{{"Event":"{listener}QueryStartedEvent","id":"q","runId":"{run}","name":"n","timestamp":"2026-12-24T00:00:00.000Z"}}"#
        ));
        for batch in batches {
            log.push(format!(
                r#"{{"Event":"{listener}QueryProgressEvent","progress":{{"id":"q","runId":"{run}","name":"n","timestamp":"2026-12-24T00:00:01.000Z","batchId":{batch},"batchDuration":1,"durationMs":{{}},"eventTime":{{}},"stateOperators":[],"sources":[{{"numInputRows":1,"inputRowsPerSecond":2.5,"processedRowsPerSecond":"Infinity"}}]}}}}"#
            ));
        }
        log.push(format!(
            r#"{{"Event":"{listener}QueryTerminatedEvent","id":"q","runId":"{run}","exception":null}}"#
        ));
    }
    fs::write(logs.join("a"), log.join("\n")).unwrap();
    let (site, _store) = site(logs.to_str().unwrap(), "");
    let list =
        |sort: &str| get(&site, &format!("/history/a/StreamingQuery/?completed.sort={sort}"));
    assert_eq!(runs(&list("Name")), ["r1", "r2", "r3", "r4"]);
    // Those without a report have no rate, which comes after all numbers.
    assert_eq!(runs(&list("Avg+Input+%2Fsec")), ["r1", "r4", "r2", "r3"]);
    assert_eq!(runs(&list("Avg+Input+%2Fsec&completed.desc=true")), ["r2", "r3", "r1", "r4"]);
    let page = get(&site, "/history/a/StreamingQuery/statistics/?id=r1");
    let [tenth, ninth] = ["'batch 10 (", "'batch 9 ("].map(|batch| page.find(batch).unwrap());
    assert!(tenth < ninth);
    assert!(page.contains("Infinity") && !page.contains("inf.0"), "{page}");
}
