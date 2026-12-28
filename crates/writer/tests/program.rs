//! The program as the plugin starts it.
use std::io::Write;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

const START: &str = r#"{"Event":"SparkListenerApplicationStart","App Name":"a","App ID":"app","Timestamp":1,"User":"u"}"#;
const END: &str = r#"{"Event":"SparkListenerApplicationEnd","Timestamp":9}"#;

fn start(dir: &Path, settings: &[&str]) -> Child {
    let mut command = Command::new(env!("CARGO_BIN_EXE_shs-writer"));
    command.arg(dir.join("app")).args(settings);
    command.stdin(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap()
}

/// YARN sends SIGTERM to all programs of a container, and Spark still writes events after that.
#[test]
fn only_the_end_of_the_events_stops_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut program = start(dir.path(), &["spark.fasthistory.saveSeconds=1"]);
    let mut input = program.stdin.take().unwrap();
    writeln!(input, "{START}").unwrap();
    let saved = dir.path().join("app/index.shs");
    for _ in 0..200 {
        if !saved.exists() {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    assert!(saved.exists());
    for signal in ["-TERM", "-INT", "-HUP"] {
        let id = program.id().to_string();
        assert!(Command::new("kill").args([signal, &id]).status().unwrap().success());
    }
    writeln!(input, "{END}").unwrap();
    drop(input);
    assert!(program.wait().unwrap().success());
    assert!(dir.path().join("app/app.shs").exists() && !saved.exists());
}

#[test]
fn says_what_is_wrong() {
    let dir = tempfile::tempdir().unwrap();
    for (setting, problem) in [
        ("spark.ui.retainedJobs=1", "the log has no application start"),
        ("spark.ui.retainedJobs=many", "spark.ui.retainedJobs is \"many\""),
    ] {
        let output = start(dir.path(), &[setting]).wait_with_output().unwrap(); // without events
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(!output.status.success() && text.contains(problem), "{text}");
    }
}

/// The driver was killed, so nobody reads the messages.
#[test]
fn ends_the_file_also_when_its_messages_go_nowhere() {
    let dir = tempfile::tempdir().unwrap();
    let mut program = start(dir.path(), &[]);
    drop(program.stderr.take());
    let mut input = program.stdin.take().unwrap();
    writeln!(input, "{START}\n{{\"Event\":\"SparkListenerJobStart\"}}\n{END}").unwrap();
    drop(input);
    assert!(program.wait().unwrap().success());
    assert!(dir.path().join("app/app.shs").exists());
}

#[cfg(target_os = "linux")]
#[test]
fn needs_no_processor_while_it_waits_for_the_application() {
    let dir = tempfile::tempdir().unwrap();
    let mut program = start(dir.path(), &["spark.fasthistory.saveSeconds=1"]);
    let mut input = program.stdin.take().unwrap();
    writeln!(input, r#"{{"Event":"SparkListenerLogStart","Spark Version":"4.4.0"}}"#).unwrap();
    std::thread::sleep(Duration::from_secs(3));
    let stat = std::fs::read_to_string(format!("/proc/{}/stat", program.id())).unwrap();
    // Hundredths of a second in the program and in the system.
    let after_name = stat.rsplit(") ").next().unwrap().split(' ');
    let used: u64 = after_name.skip(11).take(2).map(|ticks| ticks.parse::<u64>().unwrap()).sum();
    drop(input);
    program.wait().unwrap();
    assert!(used < 50, "{used}");
}
