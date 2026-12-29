//! The program itself: how it starts and ends.
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};

fn serve(logs: &str, store: &str) -> Child {
    let mut command = Command::new(env!("CARGO_BIN_EXE_shs"));
    command.args(["serve", logs, store, "127.0.0.1:0"]);
    command.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap()
}

#[test]
fn it_listens_first_and_ends_when_told() {
    let store = tempfile::tempdir().unwrap();
    let logs = concat!(env!("CARGO_MANIFEST_DIR"), "/../api/tests/rules/logs");
    let mut server = serve(logs, store.path().to_str().unwrap());
    let mut lines = BufReader::new(server.stdout.take().unwrap()).lines();
    let mut line = || lines.next().unwrap().unwrap();
    assert!(line().starts_with("listening on http://127.0.0.1:"));
    let ready = line();
    assert!(ready.contains(" applications ready in ") && !ready.starts_with("0 "), "{ready}");
    let stop = Command::new("kill").arg(server.id().to_string()).status().unwrap();
    assert!(stop.success() && server.wait().unwrap().success());
}

/// Each client needs one, and the usual limit is low.
#[test]
fn it_can_have_as_many_open_files_as_the_system_allows() {
    let store = tempfile::tempdir().unwrap();
    let logs = concat!(env!("CARGO_MANIFEST_DIR"), "/../api/tests/rules/logs");
    let mut command = Command::new("sh");
    command.args(["-c", "ulimit -Sn 100 && ulimit -Hn 200 && exec \"$@\"", "sh"]);
    command.args([env!("CARGO_BIN_EXE_shs"), "serve", logs, store.path().to_str().unwrap()]);
    let mut server = command.arg("127.0.0.1:0").stdout(Stdio::piped()).spawn().unwrap();
    let mut line = String::new();
    BufReader::new(server.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let limits = std::fs::read_to_string(format!("/proc/{}/limits", server.id())).unwrap();
    server.kill().unwrap();
    server.wait().unwrap();
    let files = limits.lines().find(|line| line.starts_with("Max open files")).unwrap();
    let files: Vec<_> = files.split_whitespace().skip(3).take(2).collect();
    assert_eq!(files, ["200", "200"]);
}

#[test]
fn it_ends_without_a_folder_of_logs() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();
    let mut server = serve(&path("logs"), &path("store"));
    assert!(!server.wait().unwrap().success());
    let mut text = String::new();
    server.stderr.take().unwrap().read_to_string(&mut text).unwrap();
    assert!(text.contains("No such file") && text.contains("logs"), "{text}");
}

/// `shs serve logs store` has event logs in the folder where Spark would look for the server's log.
#[test]
fn it_shows_its_messages_also_next_to_a_folder_with_that_name() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("logs")).unwrap();
    std::fs::write(dir.path().join("logs/x.out"), "no log of ours").unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_shs"));
    command.args(["serve", "logs", "store", "127.0.0.1:0"]).env_remove("SPARK_LOG_DIR");
    let mut server = command.current_dir(&dir).stdout(Stdio::piped()).spawn().unwrap();
    let mut line = String::new();
    BufReader::new(server.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let address = line.trim().strip_prefix("listening on http://").unwrap();
    let mut client = TcpStream::connect(address).unwrap();
    client
        .write_all(b"GET /log/?self&logType=out HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut answer = String::new();
    client.read_to_string(&mut answer).unwrap();
    server.kill().unwrap();
    server.wait().unwrap();
    assert!(answer.contains(&format!("Z {line}")) && !answer.contains("no log"), "{answer}");
}

/// As Spark's server is started, with nothing but a file of settings.
#[test]
fn the_settings_say_where_the_logs_are() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();
    let tests = concat!(env!("CARGO_MANIFEST_DIR"), "/../api/tests");
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let settings = format!(
        "spark.history.fs.logDirectory file:{tests}/rules/logs, {tests}/spark/logs\n\
         spark.history.fs.logDirectory.names Rules,Samples\n\
         spark.history.fs.cleaner.enabled true\n\
         spark.history.ui.acls.enable true\n\
         spark.history.ui.port {port}\n"
    );
    std::fs::write(path("conf"), &settings).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_shs"));
    command.args(["--properties-file", &path("conf"), "serve"]).env_remove("SPARK_LOCAL_IP");
    let output = command.output().unwrap();
    let text = String::from_utf8(output.stderr).unwrap();
    assert!(!output.status.success() && text.contains("spark.fasthistory.store"), "{text}");

    let store = format!("{settings}spark.fasthistory.store {}\n", path("store"));
    std::fs::write(path("conf"), store).unwrap();
    let mut server = command.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    let mut lines = BufReader::new(server.stdout.take().unwrap()).lines();
    let mut told = vec![lines.next().unwrap().unwrap()];
    told.push(lines.next().unwrap().unwrap());
    server.kill().unwrap();
    server.wait().unwrap();
    let mut errors = String::new();
    server.stderr.take().unwrap().read_to_string(&mut errors).unwrap();
    assert_eq!(told[0], format!("listening on http://127.0.0.1:{port}"));
    assert!(told[1].starts_with("20 applications ready"), "{told:?}");
    assert!(errors.contains("cleaner.enabled has no effect"), "{errors}");
    assert!(errors.contains("acls.enable has no effect"), "{errors}");
}

#[test]
fn a_wrong_port_or_address_ends_it_with_a_reason() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();
    std::fs::create_dir(path("logs")).unwrap();
    let ends = |port: &str, store: &str, ip: &str| {
        let settings = format!(
            "spark.history.fs.logDirectory {}\nspark.fasthistory.store {store}\n\
             spark.history.ui.port {port}\n",
            path("logs")
        );
        std::fs::write(path("conf"), settings).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_shs"));
        command.args(["--properties-file", &path("conf"), "serve"]).env("SPARK_LOCAL_IP", ip);
        let output = command.output().unwrap();
        assert!(!output.status.success());
        String::from_utf8(output.stderr).unwrap()
    };
    for port in ["70000", "-1", "x"] {
        let text = ends(port, &path("store"), "");
        assert!(text.contains("spark.history.ui.port is") && text.contains(port), "{text}");
    }
    let text = ends("0", "", "");
    assert!(text.contains("spark.fasthistory.store"), "{text}");
    let used = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = used.local_addr().unwrap().to_string();
    let text = ends(&used.local_addr().unwrap().port().to_string(), &path("store"), "");
    assert!(text.contains(&format!("listen on {address}")), "{text}");
    // Not an address of this machine, with and without brackets, as Java takes both.
    for ip in ["2001:db8::1", "[2001:db8::1]"] {
        let text = ends("4040", &path("store"), ip);
        assert!(text.contains("listen on [2001:db8::1]:4040"), "{text}");
    }
}

#[test]
fn it_deletes_logs_only_when_told_and_never_for_files_in_memory() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();
    let log = "{\"Event\":\"SparkListenerApplicationStart\",\"App Name\":\"a\",\"App ID\":\"app\",\
               \"Timestamp\":1,\"User\":\"u\"}\n\
               {\"Event\":\"SparkListenerApplicationEnd\",\"Timestamp\":9}\n";
    std::fs::create_dir(path("logs")).unwrap();
    std::fs::write(path("logs/app"), log).unwrap();
    let start = |store: &str, after: &str| {
        let settings = format!(
            "spark.history.fs.logDirectory {}\nspark.fasthistory.store {store}\n\
             spark.history.fs.update.interval 100ms\n\
             spark.fasthistory.deleteEventLogsAfter {after}\n",
            path("logs")
        );
        std::fs::write(path("conf"), settings).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_shs"));
        command.args(["--properties-file", &path("conf"), "serve", "127.0.0.1:0"]);
        command.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap()
    };
    // A wrong value doesn't mean anything else.
    for (after, reason) in [("7x", "7x"), ("-1s", "-1s"), ("7", "7d or 7s")] {
        let output = start(&path("store"), after).wait_with_output().unwrap();
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(!output.status.success() && text.contains(reason), "{text}");
    }
    let is_memory = std::fs::read_to_string("/proc/mounts").unwrap().contains(" /dev/shm tmpfs ");
    if is_memory {
        let output = start("/dev/shm/shs/not/there", "0s").wait_with_output().unwrap();
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(!output.status.success() && text.contains("is in memory"), "{text}");
    }
    let store = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let store = store.path().to_str().unwrap();
    for (after, is_deleted) in [("never", false), ("", false), ("0s", true)] {
        let mut server = start(store, after);
        let end = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut lines = BufReader::new(server.stdout.take().unwrap()).lines();
        while !lines.next().unwrap().unwrap().starts_with("1 applications ready") {}
        match is_deleted {
            true => {
                while std::path::Path::new(&path("logs/app")).exists() {
                    assert!(std::time::Instant::now() < end);
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
            }
            false => std::thread::sleep(std::time::Duration::from_millis(500)),
        }
        server.kill().unwrap();
        server.wait().unwrap();
        assert_eq!(std::path::Path::new(&path("logs/app")).exists(), !is_deleted);
    }
}

/// The kept file would still count, and can be all that is left of a deleted log.
#[test]
fn a_log_is_not_converted_into_a_folder_with_a_kept_file() {
    let log = concat!(env!("CARGO_MANIFEST_DIR"), "/../api/tests/rules/logs/app-rules.zstd");
    let out = tempfile::tempdir().unwrap();
    let convert = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_shs"));
        command.args(["convert", log]).arg(out.path()).output().unwrap()
    };
    assert!(convert().status.success());
    std::fs::rename(out.path().join("app.shs"), out.path().join("kept-1-1-1.shs")).unwrap();
    let output = convert();
    let text = String::from_utf8(output.stderr).unwrap();
    assert!(!output.status.success() && text.contains("kept-1-1-1.shs"), "{text}");
    assert!(!out.path().join("app.shs").exists());
}
