//! The program as the plugin starts it.
use shs_format::container::{BlockKind, Reader};
use shs_format::proto::App;
use std::ffi::OsStr;
use std::io::{Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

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
    for signal in ["-TERM", "-INT", "-HUP", "-QUIT"] {
        let id = program.id().to_string();
        assert!(Command::new("kill").args([signal, &id]).status().unwrap().success());
    }
    writeln!(input, "{END}").unwrap();
    drop(input);
    assert!(program.wait().unwrap().success());
    assert!(dir.path().join("app/app.shs").exists() && !saved.exists());
}

/// The history is worth more than a setting.
#[test]
fn says_what_is_wrong() {
    let dir = tempfile::tempdir().unwrap();
    let bad = [
        ("spark.ui.retainedJobs=many", "spark.ui.retainedJobs is \"many\""),
        ("spark.sql.connect.ui.retainedSessions=5000000000", "retainedSessions is \"5000000000\""),
        ("spark.fasthistory.saveSeconds=5h", "spark.fasthistory.saveSeconds is \"5h\""),
        ("spark.fasthistory.memory=lots", "spark.fasthistory.memory is \"lots\""),
        ("spark.fasthistory.memory=1k", "spark.fasthistory.memory is \"1k\""),
    ];
    // Nothing is wrong with these, and they don't change the others.
    let good = [
        r"spark.x.retainedFoo=C:\users",
        r"spark.x.retainedBar=\",
        "spark.ui.retainedStages= 7 ",
        "spark.fasthistory.memory=1g",
        "spark.fasthistory.saveSeconds=5s",
        "spark.x=a\nspark.ui.retainedTasks=3",
        "nothing",
    ];
    let settings: Vec<&str> = good.iter().copied().chain(bad.map(|(setting, _)| setting)).collect();
    let mut program = start(dir.path(), &settings);
    writeln!(program.stdin.take().unwrap(), "{START}\n{END}").unwrap();
    let output = program.wait_with_output().unwrap();
    let text = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{text}");
    assert_eq!(text.lines().count(), bad.len(), "{text}");
    for (_, problem) in bad {
        assert!(text.contains(problem), "{text}");
    }
    let reader = Reader::open(&dir.path().join("app")).unwrap();
    let app: App = reader.message(BlockKind::App, 0, 0).unwrap().unwrap();
    let limit = |name: &str| app.limits[&format!("spark.ui.retained{name}")];
    assert_eq!((limit("Jobs"), limit("Stages"), limit("Tasks")), (1000, 7, 100_000));

    let output = start(dir.path(), &[]).wait_with_output().unwrap(); // without events
    let text = String::from_utf8(output.stderr).unwrap();
    assert!(
        !output.status.success() && text.contains("the log has no application start"),
        "{text}"
    );
}

#[test]
fn the_folder_can_have_any_name() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path().join(OsStr::from_bytes(b"caf\xe9"));
    let mut program = start(&dir, &[]);
    writeln!(program.stdin.take().unwrap(), "{START}\n{END}").unwrap();
    assert!(program.wait().unwrap().success());
    assert!(dir.join("app/app.shs").exists());
}

#[cfg(target_os = "linux")]
#[test]
fn the_kernel_stops_it_before_the_driver() {
    let dir = tempfile::tempdir().unwrap();
    let mut program = start(dir.path(), &[]);
    let file = format!("/proc/{}/oom_score_adj", program.id());
    let start = Instant::now();
    while std::fs::read_to_string(&file).unwrap().trim() != "1000" {
        assert!(start.elapsed() < Duration::from_secs(20));
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(program.stdin.take());
    program.wait().unwrap();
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

/// Then nobody else would delete them. They stay as long as the driver can copy them, also when it is
/// killed only then. `spark.fasthistory.writer` can be a script that starts the program.
#[test]
fn deletes_its_files_in_a_temporary_folder_when_the_driver_was_killed() {
    for (killed, script) in [(false, false), (true, false), (false, true), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let app = dir.path().join("app");
        let program = env!("CARGO_BIN_EXE_shs-writer");
        let mut command = Command::new(if script { "sh" } else { program });
        if script {
            command.args(["-c", r#""$0" "$@"; true"#, program]);
        }
        command.arg(&app).arg("--temporary").stdin(Stdio::piped()).stdout(Stdio::piped());
        let mut writer = command.spawn().unwrap();
        // The driver has the other ends of both, so they are closed when it is killed.
        let (mut input, mut output) = (writer.stdin.take().unwrap(), writer.stdout.take());
        let wait_for = |what: &mut dyn FnMut() -> bool| {
            let start = Instant::now();
            while !what() {
                assert!(start.elapsed() < Duration::from_secs(20));
                std::thread::sleep(Duration::from_millis(5));
            }
        };
        wait_for(&mut || app.join("app.shs.tmp").exists());
        if killed {
            output = None;
        }
        writeln!(input, "{START}\n{END}").unwrap();
        drop(input);
        if let Some(output) = &mut output {
            let mut complete = [0];
            output.read_exact(&mut complete).unwrap();
            assert_eq!(complete, *b"1");
            std::thread::sleep(Duration::from_secs(1));
            assert!(app.join("app.shs").exists());
        }
        drop(output);
        wait_for(&mut || !app.exists());
        wait_for(&mut || writer.try_wait().unwrap().is_some());
    }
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
