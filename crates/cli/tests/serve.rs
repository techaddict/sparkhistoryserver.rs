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
