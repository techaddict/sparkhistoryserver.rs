//! The settings of Spark's history server that change what the REST API shows. Checked on a Spark
//! server built from branch-4.4 at 972cdf7a.
use serde_json::{Value, json};
use shs_api::folders::Folders;
use shs_api::keeper::Keeper;
use shs_api::library::Library;
use shs_api::settings::Settings;
use shs_replay::limits::Limits;
use std::sync::Arc;
use tempfile::TempDir;

/// The server for one application, with these attributes for its only executor.
fn open(attributes: Value, more: &str, properties: &str) -> (Arc<Library>, TempDir) {
    let lines = [
        json!({"Event": "SparkListenerApplicationStart", "App Name": "a", "App ID": "app",
            "Timestamp": 1, "User": "u"}),
        json!({"Event": "SparkListenerEnvironmentUpdate", "Spark Properties": {
            "spark.my.password": "x", "spark.plain": "hush", "spark.other": "ok"}}),
        json!({"Event": "SparkListenerExecutorAdded", "Timestamp": 2, "Executor ID": "1",
            "Executor Info": {"Host": "h", "Total Cores": 1, "Log Urls": {"stdout": "http://old"},
                "Attributes": attributes}}),
    ];
    let dir = tempfile::tempdir().unwrap();
    let text: String = lines.iter().map(|line| format!("{line}\n")).collect();
    std::fs::write(dir.path().join("app"), text + more).unwrap();
    let report = |text: &str| panic!("{text}");
    let (logs, store) = (dir.path().into(), (&dir.path().join(".store")).into());
    let settings = Settings::from_properties(properties).unwrap();
    let keeper =
        Keeper::new(Folders::one(logs).unwrap(), store, None, &Limits::default(), settings, report)
            .unwrap();
    keeper.look().unwrap();
    keeper.convert_all();
    (keeper.library(), dir)
}

fn ask(library: &Library, page: &str) -> Value {
    let response = shs_api::get(library, &format!("/api/v1/applications/app/{page}"), "");
    serde_json::from_slice(&response.body).unwrap()
}

#[test]
fn values_that_match_the_given_pattern_are_hidden() {
    let values = |properties: &str| {
        let (library, _dir) = open(json!({}), "", properties);
        let shown = ask(&library, "environment")["sparkProperties"].take();
        shown.as_array().unwrap().iter().map(|pair| pair[1].to_string()).collect::<Vec<_>>()
    };
    let hidden = "\"*********(redacted)\"";
    assert_eq!(values(""), [hidden, "\"ok\"", "\"hush\""]);
    assert_eq!(values("spark.redaction.regex hush|PASS"), ["\"x\"", "\"ok\"", hidden]);
    assert_eq!(values("spark.redaction.regex plain(?!x)"), ["\"x\"", "\"ok\"", hidden]);
    assert_eq!(values("spark.redaction.regex"), [hidden; 3]);
    let error = Settings::from_properties("spark.redaction.regex a(").unwrap_err().to_string();
    assert_eq!(error, "spark.redaction.regex is \"a(\"");
}

#[test]
fn links_to_logs_can_go_to_another_server() {
    let url = "spark.history.custom.executor.log.url http://logs/{{USER}}/{{FILE_NAME}}?all\n";
    let old = json!({"stdout": "http://old"});
    let links = |attributes: Value, more: &str, properties: &str| {
        let (library, _dir) = open(attributes, more, properties);
        ask(&library, "executors")[0]["executorLogs"].take()
    };
    let attributes = json!({"USER": "me", "LOG_FILES": "out,err,,"});
    let new = json!({"out": "http://logs/me/out?all", "err": "http://logs/me/err?all"});
    assert_eq!(links(attributes.clone(), "", url), new);
    assert_eq!(links(attributes.clone(), "", ""), old);
    // Without what the link needs, the old ones stay.
    assert_eq!(links(json!({"LOG_FILES": "out"}), "", url), old);
    assert_eq!(links(json!({"USER": "me"}), "", url), old);
    assert_eq!(links(attributes.clone(), "", &url.replace("USER", "LOG_FILES")), old);
    let one = url.replace("{{FILE_NAME}}", "");
    assert_eq!(links(attributes.clone(), "", &one), json!({"log": "http://logs/me/?all"}));
    // An event log could ask for a lot of text.
    let many = json!({"USER": "u".repeat(1000), "LOG_FILES": vec!["f"; 1000].join(",")});
    assert_eq!(links(many, "", url), old);

    let ended = "spark.history.custom.executor.log.url.applyIncompleteApplication FALSE\n";
    let ended = url.to_owned() + ended;
    assert_eq!(links(attributes.clone(), "", &ended), old);
    let end = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":9}"#;
    assert_eq!(links(attributes, end, &ended), new);
}
