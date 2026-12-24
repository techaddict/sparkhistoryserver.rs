//! Compares our answers with Spark's: the 61 that Spark's own history server test has, and ones
//! saved from a running Spark history server.
use serde_json::Value;
use shs_api::library::Library;
use std::path::{Path, PathBuf};

fn tests(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests").join(name)
}

fn open(logs: &str) -> (tempfile::TempDir, Library) {
    let store = tempfile::tempdir().unwrap();
    let mut problems = Vec::new();
    let library =
        Library::open(&tests(logs), store.path(), |text| problems.push(text.to_owned())).unwrap();
    assert!(problems.is_empty(), "{problems:#?}");
    (store, library)
}

/// Spark's test blanks the values that depend on where and when it runs.
fn blank(value: &mut Value) {
    match value {
        Value::Array(items) => items.iter_mut().for_each(blank),
        Value::Object(fields) => {
            for (name, value) in fields {
                match name.as_str() {
                    "lastUpdated" | "logSourceName" | "logSourceFullPath" => *value = "".into(),
                    "lastUpdatedEpoch" => *value = 0.into(),
                    _ => blank(value),
                }
            }
        }
        _ => {}
    }
}

/// Lists every place where two values differ.
fn diff(at: &str, expected: &Value, found: &Value, out: &mut Vec<String>) {
    match (expected, found) {
        (Value::Object(a), Value::Object(b)) => {
            for (name, value) in a {
                match b.get(name) {
                    Some(other) => diff(&format!("{at}.{name}"), value, other, out),
                    None => out.push(format!("{at}.{name}: missing, expected {value}")),
                }
            }
            for (name, value) in b.iter().filter(|(name, _)| !a.contains_key(*name)) {
                out.push(format!("{at}.{name}: not expected, found {value}"));
            }
        }
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
            for (i, (a, b)) in a.iter().zip(b).enumerate() {
                diff(&format!("{at}[{i}]"), a, b, out);
            }
        }
        (a, b) if a == b => {}
        (a, b) => out.push(format!("{at}: expected {a}, found {b}")),
    }
}

/// Compares our answer to one request, without the parts that depend on the machine.
fn check(library: &Library, request: &str, mut expected: Value) -> Result<(), String> {
    let (path, query) = request.split_once('?').unwrap_or((request, ""));
    let response = shs_api::get(library, &format!("/api/v1/{path}"), query);
    if response.status != 200 {
        let text = String::from_utf8_lossy(&response.body);
        return Err(format!("{request}: status {} {text}", response.status));
    }
    let mut found: Value = serde_json::from_slice(&response.body).unwrap();
    blank(&mut found);
    blank(&mut expected);
    let mut differences = Vec::new();
    diff("", &expected, &found, &mut differences);
    if differences.is_empty() {
        return Ok(());
    }
    let total = differences.len();
    differences.truncate(5);
    Err(format!("{request}: {total} differences\n  {}", differences.join("\n  ")))
}

fn assert_all_match(results: Vec<Result<(), String>>, count: usize) {
    assert_eq!(results.len(), count);
    let failures: Vec<_> = results.into_iter().filter_map(Result::err).collect();
    assert!(failures.is_empty(), "{} of {count} differ\n{}", failures.len(), failures.join("\n"));
}

#[test]
fn answers_match_what_spark_saved() {
    let (_store, library) = open("spark/logs");
    let cases = std::fs::read_to_string(tests("spark/cases.txt")).unwrap();
    let results = cases.lines().map(|line| {
        let (name, request) = line.split_once(" -> ").unwrap();
        let file = name.replace(|c: char| !c.is_ascii_alphanumeric(), "_");
        let expected = tests("spark/expected").join(format!("{file}_expectation.json"));
        check(&library, request, serde_json::from_slice(&std::fs::read(expected).unwrap()).unwrap())
    });
    assert_all_match(results.collect(), 61);
}

/// One log with what Spark's own logs lack, and the answers of a Spark 4.3.0 history server. It has
/// cached and dropped RDDs, failed, killed and speculative tasks, user accumulators, and executors
/// that were excluded or released.
#[test]
fn answers_match_a_spark_server_for_more_rules() {
    let (_store, library) = open("rules/logs");
    let answers = std::fs::read_to_string(tests("rules/answers.jsonl")).unwrap();
    let results = answers.lines().map(|line| {
        let saved: Value = serde_json::from_str(line).unwrap();
        check(&library, saved["request"].as_str().unwrap(), saved["answer"].clone())
    });
    assert_all_match(results.collect(), 59);
}

#[test]
fn bad_requests_get_sparks_answers() {
    let (_store, library) = open("spark/logs");
    for (path, query, status, message) in [
        ("applications/foobar", "", 404, "unknown app: foobar"),
        ("applications/local-1422981780767/stages/12345", "", 404, "unknown stage: 12345"),
        (
            "applications/local-1422981780767/stages/1/1",
            "",
            404,
            "unknown attempt for stage 1.  Found attempts: [0]",
        ),
        ("applications/local-1422981780767/stages/flimflam", "", 404, ""),
        (
            "applications/local-1430917381534/stages/0/0/taskSummary",
            "quantiles=foo,0.1",
            400,
            "Bad value for parameter \"quantiles\".  Expected a double, got \"foo\"",
        ),
        ("foobar", "", 404, ""),
        (
            "applications/local-1422981780767/jobs/x",
            "",
            404,
            "/api/v1/applications/local-1422981780767/jobs/x",
        ),
        (
            "applications/local-1422981780767/holdstatus",
            "",
            503,
            "Hold status not available through the history server.",
        ),
    ] {
        let response = shs_api::get(&library, &format!("/api/v1/{path}"), query);
        let text = String::from_utf8(response.body).unwrap();
        assert_eq!((response.status, text.as_str()), (status, message), "{path}");
    }
}
