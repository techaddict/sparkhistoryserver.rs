//! Compares our answers with Spark's: the 61 that Spark's own history server test has, and ones
//! saved from a running Spark history server.
use serde_json::{Value, json};
use shs_api::library::Library;
use shs_replay::limits::Limits;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn tests(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests").join(name)
}

fn open(logs: &str) -> (tempfile::TempDir, Arc<Library>) {
    open_limited(logs, &Limits::default())
}

fn open_limited(logs: &str, limits: &Limits) -> (tempfile::TempDir, Arc<Library>) {
    let store = tempfile::tempdir().unwrap();
    let mut problems = Vec::new();
    let library =
        Library::open(&tests(logs), store.path(), limits, |text| problems.push(text.to_owned()))
            .unwrap();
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
    check_saved(&library, "rules/answers.jsonl", 59);
}

fn check_saved(library: &Library, answers: &str, count: usize) {
    let answers = std::fs::read_to_string(tests(answers)).unwrap();
    let results = answers.lines().map(|line| {
        let saved: Value = serde_json::from_str(line).unwrap();
        check(library, saved["request"].as_str().unwrap(), saved["answer"].clone())
    });
    assert_all_match(results.collect(), count);
}

/// SQL queries, streaming, Spark Connect, task tables, and logs in every compression. The answers
/// are those of a Spark history server built from branch-4.4 at 972cdf7a.
#[test]
fn answers_match_a_spark_4_4_server() {
    let (_store, library) = open("live/logs");
    check_saved(&library, "live/answers.jsonl", 417);
}

/// The same with limits so low that Spark drops rows of every kind.
#[test]
fn answers_match_a_spark_4_4_server_with_low_limits() {
    let limits = std::fs::read_to_string(tests("live/limits.conf")).unwrap();
    let (_store, library) = open_limited("live/logs", &Limits::from_properties(&limits).unwrap());
    check_saved(&library, "live/answers-limited.jsonl", 250);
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

/// Spark reads these loosely. What it answers was checked on a Spark 4.3.0 server.
#[test]
fn unusual_requests_get_sparks_answers() {
    let (_store, library) = open("spark/logs");
    let ask = |request: &str| {
        let (path, query) = request.split_once('?').unwrap_or((request, ""));
        let response = shs_api::get(&library, &format!("/api/v1/{path}"), query);
        (response.status, serde_json::from_slice::<Value>(&response.body).unwrap_or_default())
    };
    let app = "applications/local-1422981780767";
    for (odd, usual) in [
        ("applications/local%2D1422981780767/jobs/0".to_owned(), format!("{app}/jobs/0")),
        ("applications?limit=&minDate=&maxDate=&minEndDate=".into(), "applications".into()),
        (
            format!("{app}/stages/0/0/taskList?offset=&length=&sortBy="),
            format!("{app}/stages/0/0/taskList"),
        ),
        (format!("{app}/stages/0?details="), format!("{app}/stages/0")),
        ("applications?status=completed&status=".into(), "applications?status=completed".into()),
    ] {
        assert_eq!(ask(&odd), ask(&usual), "{odd}");
        assert_eq!(ask(&odd).0, 200, "{odd}");
    }
    assert_eq!(ask("applications?status="), (200, serde_json::json!([])));
    let (status, summary) = ask(&format!("{app}/stages/0/0/taskSummary?quantiles=0.5f,Infinity"));
    assert_eq!((status, &summary["quantiles"]), (200, &serde_json::json!([0.5, "Infinity"])));
    assert_eq!(ask(&format!("{app}/stages/0/0/taskSummary?quantiles=nan")).0, 400);
}

/// Checked on a Spark server built from branch-4.4 at 972cdf7a.
#[test]
fn bad_requests_to_the_tables_get_sparks_status() {
    let (_store, library) = open("live/logs");
    let app = "/api/v1/applications/local-1798141814918";
    let table = "columnNameToSort=Index&order[0][dir]=asc";
    for (path, query, status) in [
        ("stages/0/0/taskTable", format!("{table}&numTasks=9&start=0&length=5"), 200),
        ("stages/0/0/taskTable", "columnNameToSort=logs&numTasks=9&start=0&length=5".into(), 200),
        ("stages/999/0/taskTable", format!("{table}&numTasks=9&start=0&length=5"), 200),
        ("stages/0/0/taskTable", "numTasks=9&start=0&length=5".into(), 500),
        ("stages/0/0/taskTable", format!("{table}&start=0&length=5"), 500),
        ("stages/0/0/taskTable", format!("{table}&numTasks=9&start=0&length=0"), 500),
        ("stages/0/0/taskTable", format!("{table}&numTasks=9&start=0"), 500),
        ("sql/x", String::new(), 404),
        ("sql/999999", String::new(), 404),
        ("sql", "length=x".into(), 404),
        ("sql/sqlTable", "length=x".into(), 500),
        ("connect", String::new(), 404),
        ("connect/sessions/x", String::new(), 400),
        // 404 is for a user that could be read. "a" is "YQ" or "YQ==".
        ("connect/sessions/x", "userId=YQ".into(), 404),
        ("connect/sessions/x", "userId=YQ%3D".into(), 400),
        ("connect/sessions/x", "userId=YQ%3D%3D".into(), 404),
        ("connect/sessions/x", "userId=YWJj%3D".into(), 400),
        ("connect/sessions/x", "userId=YWJj%3D%3D%3D%3D".into(), 400),
        ("connect/operations/detail", "jobTag=x".into(), 404),
    ] {
        let response = shs_api::get(&library, &format!("{app}/{path}"), &query);
        assert_eq!(response.status, status, "{path}?{query}");
    }
}

/// Spark starts with the newest log, so the older of two copies is what it shows in the end.
#[test]
fn the_older_of_two_logs_of_one_attempt_is_shown() {
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    std::fs::create_dir(&logs).unwrap();
    let now = std::time::SystemTime::now();
    for (file, age, attempt) in [("a", 20, 1), ("b", 90, 1), ("c", 50, 2)] {
        let line = format!(
            r#"{{"Event":"SparkListenerApplicationStart","App Name":"{file}","App ID":"x y","Timestamp":1,"User":"u","App Attempt ID":"{attempt}"}}"#
        );
        std::fs::write(logs.join(file), line).unwrap();
        let log = std::fs::File::options().write(true).open(logs.join(file)).unwrap();
        log.set_modified(now - std::time::Duration::from_secs(age)).unwrap();
    }
    let library = Library::open(&logs, &dir.path().join("store"), &Limits::default(), |text| {
        panic!("{text}")
    })
    .unwrap();
    let response = shs_api::get(&library, "/api/v1/applications/x%20y", "");
    let app: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(app["name"], "b");
    // They started at the same time, so the one read last comes last.
    let attempts = app["attempts"].as_array().unwrap().iter();
    assert_eq!(attempts.map(|attempt| &attempt["attemptId"]).collect::<Vec<_>>(), ["2", "1"]);
}

/// The list of applications has the end from after the event that stopped the replay. The driver's
/// time comes from the replay, so it still runs until now.
#[test]
fn a_stopped_replay_has_an_end_only_in_the_list() {
    let (logs, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let log = r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"app-1","Timestamp":1000,"User":"u"}
{"Event":"SparkListenerBlockManagerAdded","Block Manager ID":{"Executor ID":"driver","Host":"h","Port":7},"Maximum Memory":9,"Timestamp":1000}
{"Event":"SparkListenerJobStart","Job ID":0}
{"Event":"SparkListenerApplicationEnd","Timestamp":3000}"#;
    std::fs::write(logs.path().join("app-1"), log).unwrap();
    let library = Library::open(logs.path(), store.path(), &Limits::default(), |_| {}).unwrap();
    let get = |path: &str| -> Value {
        let path = format!("/api/v1/applications/app-1{path}");
        serde_json::from_slice(&shs_api::get(&library, &path, "").body).unwrap()
    };
    let app = &get("")["attempts"][0];
    assert_eq!((&app["completed"], &app["duration"]), (&true.into(), &2000.into()));
    assert!(get("/executors")[0]["totalDuration"].as_i64().unwrap() > 1_000_000_000_000);
}

/// Spark answers 404 for the whole list when it has dropped the plan of a query that it still lists.
#[test]
fn a_query_without_a_plan_is_listed() {
    let ui = "org.apache.spark.sql.execution.ui.SparkListener";
    let start = |id: u32| {
        format!(
            r#"{{"Event":"{ui}SQLExecutionStart","executionId":{id},"sparkPlanInfo":{{"nodeName":"Scan"}},"time":5}}"#
        )
    };
    let job = |id: u32| {
        format!(
            r#"{{"Event":"SparkListenerJobStart","Job ID":{id},"Stage IDs":[],"Properties":{{"spark.sql.execution.id":"{id}"}}}}"#
        )
    };
    let lines = [
        r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"app-1","Timestamp":1,"User":"u"}"#.into(),
        start(0),
        job(0),
        format!(r#"{{"Event":"{ui}SQLExecutionEnd","executionId":0,"time":9}}"#),
        start(1),
        job(1), // one query is over the limit, so query 0 is dropped
        // Its last job ends, which saves it once more.
        r#"{"Event":"SparkListenerJobEnd","Job ID":0,"Job Result":{"Result":"JobSucceeded"}}"#.into(),
    ];
    let (logs, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    std::fs::write(logs.path().join("app-1"), lines.join("\n")).unwrap();
    let limits = Limits { sql_executions: 1, ..Limits::default() };
    let library =
        Library::open(logs.path(), store.path(), &limits, |text| panic!("{text}")).unwrap();
    let ask =
        |path: &str| shs_api::get(&library, &format!("/api/v1/applications/app-1/{path}"), "");
    let all: Value = serde_json::from_slice(&ask("sql").body).unwrap();
    let found: Vec<_> = (all.as_array().unwrap().iter())
        .map(|query| (query["id"].as_i64().unwrap(), query["nodes"].as_array().unwrap().len()))
        .collect();
    assert_eq!(found, [(0, 0), (1, 1)]);
    assert_eq!((ask("sql/0").status, ask("sql/1").status), (404, 200));
}

/// Converts a log with one stage of these tasks. Asks for a path below that stage.
fn ask_stage(tasks: &[Value], requests: &[String]) -> Vec<(u16, Value)> {
    let stage = json!({"Stage ID": 0, "Stage Attempt ID": 0, "Stage Name": "s",
        "Number of Tasks": tasks.len(), "RDD Info": [], "Parent IDs": [], "Details": "",
        "Submission Time": 1, "Accumulables": []});
    let mut lines = vec![
        json!({"Event": "SparkListenerApplicationStart", "App Name": "a", "App ID": "app-1",
            "Timestamp": 1, "User": "u"}),
        json!({"Event": "SparkListenerStageSubmitted", "Stage Info": stage}),
    ];
    for task in tasks {
        lines.push(json!({"Event": "SparkListenerTaskStart", "Stage ID": 0, "Stage Attempt ID": 0,
            "Task Info": task["Task Info"]}));
        lines.push(task.clone());
    }
    let lines: Vec<_> = lines.iter().map(Value::to_string).collect();
    let (logs, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    std::fs::write(logs.path().join("app-1"), lines.join("\n")).unwrap();
    let library =
        Library::open(logs.path(), store.path(), &Limits::default(), |text| panic!("{text}"))
            .unwrap();
    let ask = |request: &String| {
        let (path, query) = request.split_once('?').unwrap();
        let path = format!("/api/v1/applications/app-1/stages/0/0/{path}");
        let response = shs_api::get(&library, &path, query);
        (response.status, serde_json::from_slice(&response.body).unwrap_or_default())
    };
    requests.iter().map(ask).collect()
}

/// A task that succeeded, with every value that a table can be sorted by at its lowest.
fn plain_task(id: usize) -> Value {
    json!({"Event": "SparkListenerTaskEnd", "Stage ID": 0, "Stage Attempt ID": 0,
        "Task Type": "ResultTask", "Task End Reason": {"Reason": "Success"},
        "Task Info": {"Task ID": id, "Index": id, "Attempt": 0, "Partition ID": 0,
            "Launch Time": 1000, "Executor ID": "1", "Host": "a", "Locality": "ANY",
            "Speculative": false, "Getting Result Time": 0, "Finish Time": 2000, "Failed": false,
            "Killed": false, "Accumulables": []},
        "Task Metrics": {"Executor Deserialize Time": 0, "Executor Deserialize CPU Time": 0,
            "Executor Run Time": 0, "Executor CPU Time": 0, "Peak Execution Memory": 0,
            "Result Size": 0, "JVM GC Time": 0, "Result Serialization Time": 0,
            "Memory Bytes Spilled": 0, "Disk Bytes Spilled": 0,
            "Shuffle Read Metrics": {"Remote Blocks Fetched": 0, "Local Blocks Fetched": 0,
                "Fetch Wait Time": 0, "Remote Bytes Read": 0, "Remote Bytes Read To Disk": 0,
                "Local Bytes Read": 0, "Total Records Read": 0},
            "Shuffle Write Metrics": {"Shuffle Bytes Written": 0, "Shuffle Write Time": 0,
                "Shuffle Records Written": 0},
            "Input Metrics": {"Bytes Read": 0, "Records Read": 0},
            "Output Metrics": {"Bytes Written": 0, "Records Written": 0}}})
}

fn fail(task: &mut Value) {
    task["Task End Reason"] = json!({"Reason": "TaskResultLost"});
    task["Task Info"]["Failed"] = true.into();
}

fn sorted_by(column: &str, order: &str) -> String {
    format!(
        "taskTable?numTasks=99&start=0&length=99&columnNameToSort={column}&order[0][dir]={order}"
    )
}

fn task_ids(answer: &Value) -> Vec<u64> {
    let tasks = answer["aaData"].as_array().unwrap().iter();
    tasks.map(|task| task["taskId"].as_u64().unwrap()).collect()
}

/// Spark takes a task with a negative deserialization time for one without metrics, but still sorts
/// by its numbers and counts them.
#[test]
fn a_task_without_metrics_is_still_measured() {
    let mut tasks = [plain_task(0), plain_task(1)];
    tasks[1]["Task Metrics"]["Executor Deserialize Time"] = json!(-1);
    tasks[1]["Task Metrics"]["Executor Run Time"] = json!(9);
    let requests = [sorted_by("Duration", "desc"), "taskSummary?quantiles=0,1".into()];
    let answers = ask_stage(&tasks, &requests);
    assert_eq!(task_ids(&answers[0].1), [1, 0]);
    let first = &answers[0].1["aaData"][0];
    assert!(first.get("taskMetrics").is_none() && first["schedulerDelay"] == 0);
    assert_eq!(answers[1].1["executorRunTime"], json!([0.0, 9.0]));
}

/// For each column one task has a higher value than all others, so it comes first.
#[test]
fn each_column_of_the_task_table_sorts_by_its_own_values() {
    let columns = [
        ("Index", "/Task Info/Partition ID", json!(1)),
        ("Attempt", "/Task Info/Attempt", json!(1)),
        ("Locality Level", "/Task Info/Locality", json!("RACK_LOCAL")),
        ("Executor ID", "/Task Info/Executor ID", json!("2")),
        ("Host", "/Task Info/Host", json!("b")),
        ("Launch Time", "/Task Info/Launch Time", json!(1001)),
        ("Duration", "/Task Metrics/Executor Run Time", json!(9)),
        ("Scheduler Delay", "/Task Info/Finish Time", json!(2001)),
        ("Task Deserialization Time", "/Task Metrics/Executor Deserialize Time", json!(9)),
        ("GC Time", "/Task Metrics/JVM GC Time", json!(9)),
        ("Result Serialization Time", "/Task Metrics/Result Serialization Time", json!(9)),
        ("Getting Result Time", "/Task Info/Getting Result Time", json!(1900)),
        ("Peak Execution Memory", "/Task Metrics/Peak Execution Memory", json!(9)),
        (
            "Accumulators",
            "/Task Info/Accumulables",
            json!([{"ID": 1, "Name": "mine", "Update": "1", "Value": "1"}]),
        ),
        ("Input Size / Records", "/Task Metrics/Input Metrics/Bytes Read", json!(9)),
        ("Output Size / Records", "/Task Metrics/Output Metrics/Bytes Written", json!(9)),
        (
            "Shuffle Read Fetch Wait Time",
            "/Task Metrics/Shuffle Read Metrics/Fetch Wait Time",
            json!(9),
        ),
        // The sum of local and remote bytes.
        (
            "Shuffle Read Size / Records",
            "/Task Metrics/Shuffle Read Metrics/Local Bytes Read",
            json!(99),
        ),
        ("Shuffle Remote Reads", "/Task Metrics/Shuffle Read Metrics/Remote Bytes Read", json!(9)),
        ("Shuffle Write Time", "/Task Metrics/Shuffle Write Metrics/Shuffle Write Time", json!(9)),
        (
            "Shuffle Write Size / Records",
            "/Task Metrics/Shuffle Write Metrics/Shuffle Bytes Written",
            json!(9),
        ),
        ("Spill (Memory)", "/Task Metrics/Memory Bytes Spilled", json!(9)),
        ("Spill (Disk)", "/Task Metrics/Disk Bytes Spilled", json!(9)),
    ];
    // Task 0 and the last one are plain, and the one before the last failed.
    let failed = columns.len() + 1;
    let last = failed + 1;
    let mut tasks: Vec<_> = (0..=last).map(plain_task).collect();
    fail(&mut tasks[failed]);
    let mut cases = vec![
        ("ID", "desc", last),
        ("ID", "asc", 0),
        ("Status", "desc", last),
        ("Status", "asc", failed),
        ("Errors", "desc", failed),
        ("Logs", "desc", 1), // like Index
        ("lOGS", "desc", 1),
    ];
    for (task, (column, field, value)) in (1..).zip(&columns) {
        *tasks[task].pointer_mut(field).unwrap() = value.clone();
        cases.push((column, "desc", task));
    }
    let requests: Vec<_> =
        cases.iter().map(|(column, order, _)| sorted_by(column, order)).collect();
    for ((column, order, first), (status, answer)) in cases.iter().zip(ask_stage(&tasks, &requests))
    {
        assert_eq!(status, 200, "{column}");
        assert_eq!(task_ids(&answer)[0], *first as u64, "{column} {order}");
    }
}

#[test]
fn the_sort_column_is_decoded_until_it_stops_changing() {
    let mut tasks = [plain_task(0), plain_task(1)];
    tasks[0]["Task Info"]["Launch Time"] = 1001.into();
    let names = [
        ("Launch%20Time", 200),
        ("Launch%2520Time", 200),
        ("Launch%252520Time", 200),
        ("Launch%2BTime", 200),
        ("Launch%252BTime", 200),
        ("%254Cogs", 200),
        ("Launch%25Time", 500),
        ("launch%20time", 500),
        ("Unknown", 500),
        ("", 500),
    ];
    let requests: Vec<_> = names.iter().map(|(name, _)| sorted_by(name, "asc")).collect();
    for ((name, status), (found, answer)) in names.iter().zip(ask_stage(&tasks, &requests)) {
        assert_eq!(found, *status, "{name}");
        if name.starts_with("Launch") && found == 200 {
            assert_eq!(task_ids(&answer), [1, 0], "{name}");
        }
    }
}

/// `TaskDataWrapper.getMetricValue` in Spark. The delay follows from the metrics.
#[test]
fn a_failed_task_shows_no_metric_below_zero() {
    let mut tasks = [plain_task(0), plain_task(1), plain_task(2)];
    tasks[0]["Task Metrics"]["Executor Run Time"] = 100.into();
    tasks[1]["Task Metrics"]["Executor Run Time"] = (-300).into();
    tasks[1]["Task Metrics"]["Input Metrics"]["Bytes Read"] = i64::MIN.into();
    fail(&mut tasks[1]);
    tasks[2]["Task Metrics"]["Executor Run Time"] = (-7).into();
    let answers = ask_stage(
        &tasks,
        &[
            "taskList?".into(),
            sorted_by("Scheduler Delay", "asc"),
            "taskSummary?quantiles=0".into(),
            sorted_by("ID", "asc") + "&search[value]=0.3 s",
        ],
    );
    let list = &answers[0].1;
    let times = |task: usize| {
        let task = &list[task];
        (task["taskMetrics"]["executorRunTime"].clone(), task["schedulerDelay"].clone())
    };
    assert_eq!(times(0), (100.into(), 900.into()));
    assert_eq!(times(1), (300.into(), 700.into()));
    assert_eq!(times(2), ((-7).into(), 1007.into()));
    // Java's `abs` leaves the lowest number as it is.
    assert_eq!(list[1]["taskMetrics"]["inputMetrics"]["bytesRead"], i64::MIN);
    assert_eq!(task_ids(&answers[1].1), [1, 0, 2]);
    assert_eq!(answers[2].1["schedulerDelay"], json!([700.0]));
    assert_eq!(task_ids(&answers[3].1), [1]);
}

/// U+10000 and above come before U+E000 to U+FFFF.
#[test]
fn texts_sort_by_utf_16_like_in_java() {
    let mut tasks = [plain_task(0), plain_task(1), plain_task(2)];
    for (task, host) in tasks.iter_mut().zip(["\u{ff5e}", "\u{10400}", "z"]) {
        task["Task Info"]["Host"] = host.into();
    }
    let answers = ask_stage(&tasks, &[sorted_by("Host", "asc")]);
    assert_eq!(task_ids(&answers[0].1), [2, 1, 0]);
}

/// The pages show the links to an executor's logs in the order of the answer.
#[test]
fn the_logs_of_an_executor_are_in_sparks_order() {
    let (_store, library) = open("spark/logs");
    let answer =
        shs_api::get(&library, "/api/v1/applications/app-20161115172038-0000/executors", "");
    let text = String::from_utf8(answer.body).unwrap();
    let first = |part: &str| {
        part.trim_start_matches([' ', '\n', '"']).split('"').next().unwrap().to_owned()
    };
    // Of the driver, which has none, and of executors 3, 2, 1 and 0.
    let logs: Vec<_> = text
        .split("\"executorLogs\"")
        .skip(1)
        .map(|part| first(&part[part.find('{').unwrap() + 1..]))
        .collect();
    assert_eq!(logs[1..], ["stderr", "stderr", "stderr", "stdout"]);
}
