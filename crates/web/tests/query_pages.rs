//! The pages about SQL queries, streaming queries, and the clients of Connect and Thrift servers.
mod common;

use common::{check, get, site};
use shs_web::Site;
use std::fs;
use tempfile::TempDir;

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

/// The server for a log with the streaming queries of these runs, and with fields of their reports
/// besides the time.
fn streaming_site(runs: &[(&str, &[&str])], properties: &str) -> (Site, [TempDir; 2]) {
    let folder = tempfile::tempdir().unwrap();
    let logs = folder.path().join("logs");
    fs::create_dir(&logs).unwrap();
    let listener = "org.apache.spark.sql.streaming.StreamingQueryListener$";
    let mut log = vec![
        r#"{"Event":"SparkListenerApplicationStart","App Name":"n","App ID":"a","Timestamp":1,"User":"u"}"#.to_owned(),
    ];
    for (run, reports) in runs {
        log.push(format!(
            r#"{{"Event":"{listener}QueryStartedEvent","id":"Q","runId":"{run}","name":"n","timestamp":"2026-12-24T00:00:00.000Z"}}"#
        ));
        for report in *reports {
            log.push(format!(
                r#"{{"Event":"{listener}QueryProgressEvent","progress":{{"id":"Q","runId":"{run}","timestamp":"2026-12-24T00:00:01.000Z",{report}}}}}"#
            ));
        }
        log.push(format!(
            r#"{{"Event":"{listener}QueryTerminatedEvent","id":"Q","runId":"{run}","exception":null}}"#
        ));
    }
    fs::write(logs.join("a"), log.join("\n")).unwrap();
    let (site, store) = site(logs.to_str().unwrap(), properties);
    (site, [folder, store])
}

#[test]
fn queries_and_reports_of_the_same_time_come_by_their_keys() {
    let source = r#""sources":[{"numInputRows":1,"inputRowsPerSecond":2.5,"processedRowsPerSecond":"Infinity"}]"#;
    let reports: Vec<_> =
        [1, 10].iter().map(|batch| format!(r#""batchId":{batch},{source}"#)).collect();
    let reports: Vec<_> = reports.iter().map(String::as_str).collect();
    let (site, _folders) =
        streaming_site(&[("r3", &[]), ("r1", &reports), ("r4", &reports[..1]), ("r2", &[])], "");
    let list =
        |sort: &str| get(&site, &format!("/history/a/StreamingQuery/?completed.sort={sort}"));
    assert_eq!(runs(&list("Name")), ["r1", "r2", "r3", "r4"]);
    // Those without a report have no rate, which comes after all numbers.
    assert_eq!(runs(&list("Avg+Input+%2Fsec")), ["r1", "r4", "r2", "r3"]);
    assert_eq!(runs(&list("Avg+Input+%2Fsec&completed.desc=true")), ["r2", "r3", "r1", "r4"]);
    let page = get(&site, "/history/a/StreamingQuery/statistics/?id=r1");
    let [tenth, first] = ["'batch 10 (", "'batch 1 ("].map(|batch| page.find(batch).unwrap());
    assert!(tenth < first);
    assert!(page.contains("Infinity") && !page.contains("inf.0"), "{page}");
}

#[test]
fn ids_of_streaming_queries_have_small_letters() {
    let (site, _folders) = streaming_site(&[("AB-1", &[r#""batchId":7"#])], "");
    let list = get(&site, "/history/a/StreamingQuery/");
    assert_eq!(runs(&list), ["ab-1"]);
    assert!(list.contains("<td>q</td>"), "{list}");
    let page = get(&site, "/history/a/StreamingQuery/statistics/?id=ab-1");
    assert!(page.contains("RunId: </strong>ab-1<") && page.contains("'batch 7 ("), "{page}");
}

#[test]
fn a_later_report_replaces_one_of_the_same_batch_and_time() {
    let reports = [r#""batchId":1,"batchDuration":5"#, r#""batchId":1,"batchDuration":6"#];
    let (site, _folders) = streaming_site(&[("r", &reports)], "");
    let page = get(&site, "/history/a/StreamingQuery/statistics/?id=r");
    assert_eq!(page.matches("formattedTimeTipStrings[").count(), 1);
    assert!(page.contains("\"y\": 6.0") && !page.contains("\"y\": 5.0"), "{page}");
}

#[test]
fn rates_can_be_odd() {
    let rate = |input: &str| {
        format!(r#""sources":[{{"inputRowsPerSecond":{input},"processedRowsPerSecond":1}}]"#)
    };
    let zero = rate("-0.0");
    let [infinite, negative] = [r#""Infinity""#, r#""-Infinity""#]
        .map(|rate| format!(r#"{{"inputRowsPerSecond":{rate},"processedRowsPerSecond":1}}"#));
    let none = format!(r#""sources":[{infinite},{negative}]"#);
    let (site, _folders) =
        streaming_site(&[("r1", &[&zero]), ("r2", &[&none, r#""batchId":1"#])], "");
    let list = get(&site, "/history/a/StreamingQuery/");
    assert!(list.contains("<td>-0.00</td>"), "{list}");
    // Not a number is the highest one, whatever its sign.
    let page = get(&site, "/history/a/StreamingQuery/statistics/?id=r2");
    assert!(page.contains("registerTimeline(0.0, NaN);"), "{page}");
}

#[test]
fn names_of_operations_cannot_break_the_page() {
    let odd = "\u{ff5e}\":1,\"\u{1f600}\":1,\"<!--<script>";
    let report = format!(r#""durationMs":{{"{odd}":1}}"#);
    let (site, _folders) = streaming_site(&[("r", &[&report])], "");
    let page = get(&site, "/history/a/StreamingQuery/statistics/?id=r");
    let names = r#"["\u003C!--\u003Cscript>","\uD83D\uDE00","\uFF5E"]"#;
    assert!(page.contains(names), "{page}");
}

#[test]
fn a_page_shows_up_to_1000_operations() {
    let names = |from: usize| {
        let names: Vec<_> = (from..from + 600).map(|at| format!(r#""n{at:04}":1"#)).collect();
        format!(r#""batchId":{from},"durationMs":{{{}}}"#, names.join(","))
    };
    let (site, _folders) = streaming_site(&[("r", &[&names(0), &names(600)])], "");
    let page = get(&site, "/history/a/StreamingQuery/statistics/?id=r");
    assert!(page.contains("n0999") && !page.contains("n1000"));
    let values = page.split("formattedTimeToValues[").nth(1).unwrap().split(';').next().unwrap();
    assert_eq!(values.matches(',').count(), 999);
}

#[test]
fn reports_come_from_as_many_blocks_as_needed() {
    let reports: Vec<_> = (0..450).map(|batch| format!(r#""batchId":{batch}"#)).collect();
    let reports: Vec<_> = reports.iter().map(String::as_str).collect();
    let setting = "spark.sql.streaming.ui.retainedProgressUpdates 300";
    let (site, _folders) = streaming_site(&[("r1", &reports), ("r2", &reports[..3])], setting);
    let page = |run: &str| get(&site, &format!("/history/a/StreamingQuery/statistics/?id={run}"));
    let page = [page("r1"), page("r2")];
    let count = |page: &str| page.matches("formattedTimeTipStrings[").count();
    assert_eq!(page.each_ref().map(|page| count(page)), [300, 3]);
    assert!(page[0].contains("'batch 150 (") && !page[0].contains("'batch 149 ("));
}
