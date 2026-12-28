//! The program that our Spark plugin starts beside the driver. It reads the driver's events from its
//! standard input, one JSON object per line, and ends when the driver does.
use anyhow::{Context, Result, bail};
use shs_replay::follow::follow;
use shs_replay::limits::Limits;
use shs_replay::properties::Properties;
use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

const INTERVAL: &str = "spark.fasthistory.saveSeconds";

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [dir, settings @ ..] = &args[..] else {
        bail!("usage: shs-writer <folder for the history file> [<setting>=<value>]...");
    };
    // YARN and a terminal send these to the driver and to us. Spark then still has events to write,
    // so only the end of the input counts.
    for signal in [SIGHUP, SIGINT, SIGTERM] {
        signal_hook::flag::register(signal, Arc::new(AtomicBool::new(false)))?;
    }
    let settings = settings.join("\n");
    let interval = Properties::parse(&settings)?.number(INTERVAL, 5)?;
    let interval = Duration::from_secs(u64::try_from(interval.max(1))?);
    let limits = Limits::from_properties(&settings)?;
    // Not `eprintln`, which would end us when the driver was killed and nobody reads this.
    let report = |problem: &str| drop(writeln!(std::io::stderr(), "{problem}"));
    follow(std::io::stdin(), Path::new(dir), &limits, interval, report)
        .with_context(|| format!("write the history file in {dir}"))
}
