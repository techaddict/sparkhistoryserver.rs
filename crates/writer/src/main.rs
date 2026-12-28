//! The program that our Spark plugin starts beside the driver. It reads the driver's events from its
//! standard input, one JSON object per line, and ends when the driver does.
use anyhow::{Context, Result, bail};
use shs_replay::follow::follow;
use shs_replay::limits::Limits;
use signal_hook::consts::{SIGHUP, SIGINT, SIGQUIT, SIGTERM};
use std::ffi::OsString;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

const INTERVAL: &str = "spark.fasthistory.saveSeconds";

fn main() -> Result<()> {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let [dir, settings @ ..] = &args[..] else {
        bail!("usage: shs-writer <folder for the history file> [<setting>=<value>]...");
    };
    // YARN and a terminal send these to the driver and to us. Spark then still has events to write,
    // so only the end of the input counts.
    for signal in [SIGHUP, SIGINT, SIGQUIT, SIGTERM] {
        signal_hook::flag::register(signal, Arc::new(AtomicBool::new(false)))?;
    }
    // When memory runs out, the kernel should stop us and not the driver.
    let _ = std::fs::write("/proc/self/oom_score_adj", "1000");
    // Not `eprintln`, which would end us when the driver was killed and nobody reads this.
    let report = |problem: &str| drop(writeln!(std::io::stderr(), "{problem}"));

    let (mut limits, mut seconds) = (Limits::default(), 5);
    for setting in settings {
        let setting = setting.to_string_lossy();
        let (name, value) = setting.split_once('=').unwrap_or((&setting, ""));
        let result = match name {
            INTERVAL => parse_seconds(value).map(|value| seconds = value),
            _ => limits.set(name, value),
        };
        if let Err(error) = result {
            report(&format!("{error:#}, so the default is used"));
        }
    }
    let (dir, interval) = (PathBuf::from(dir), Duration::from_secs(seconds));
    follow(std::io::stdin(), &dir, &limits, interval, report)
        .with_context(|| format!("write the history file in {}", dir.display()))
}

fn parse_seconds(value: &str) -> Result<u64> {
    let seconds: u32 = value.trim().parse().with_context(|| format!("{INTERVAL} is {value:?}"))?;
    Ok(seconds.max(1).into())
}
