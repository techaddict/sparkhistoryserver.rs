//! The program that our Spark plugin starts beside the driver. It reads the driver's events from its
//! standard input, one JSON object per line, and ends when the driver does.
use anyhow::{Context, Result, bail};
use mimalloc::MiMalloc;
use shs_format::container::{FILE_NAME, INDEX_NAME, INDEX_TEMP_NAME, PART_NAME};
use shs_replay::follow::follow;
use shs_replay::limits::Limits;
use shs_replay::memory::Counted;
use signal_hook::consts::{SIGHUP, SIGINT, SIGQUIT, SIGTERM};
use std::ffi::OsString;
use std::io::{Write, stderr, stdin, stdout};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

/// That of musl, with which we link, keeps up to 20 times what is in use.
#[global_allocator]
static ALLOCATOR: Counted<MiMalloc> = Counted(MiMalloc);

/// The driver copies the files from the folder, then stops us and deletes it. If it was killed, we
/// delete it. So we can't tell by our end that the file is complete, and write `COMPLETE` instead.
const TEMPORARY: &str = "--temporary";
const COMPLETE: &[u8] = b"1";
const INTERVAL: &str = "spark.fasthistory.saveSeconds";
const MEMORY: &str = "spark.fasthistory.memory";
/// In MB, as in the other settings. A container has at least 384 MB beside the heap of the driver,
/// and Java needs most of that.
const DEFAULT_MEMORY: usize = 128;
/// With less, hardly any application fits.
const LEAST_MEMORY: usize = 32;

fn main() -> Result<()> {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let [dir, settings @ ..] = &args[..] else {
        bail!(
            "usage: shs-writer <folder for the history file> [{TEMPORARY}] [<setting>=<value>]..."
        );
    };
    let (temporary, settings) = match settings {
        [first, rest @ ..] if first == TEMPORARY => (true, rest),
        _ => (false, settings),
    };
    // YARN and a terminal send these to the driver and to us. Spark then still has events to write,
    // so only the end of the input counts.
    for signal in [SIGHUP, SIGINT, SIGQUIT, SIGTERM] {
        signal_hook::flag::register(signal, Arc::new(AtomicBool::new(false)))?;
    }
    keep_little_memory();
    // When memory runs out, the kernel should stop us and not the driver.
    let _ = std::fs::write("/proc/self/oom_score_adj", "1000");
    // Not `eprintln`, which would end us when the driver was killed and nobody reads this.
    let report = |problem: &str| drop(writeln!(stderr(), "{problem}"));

    let (mut limits, mut seconds, mut memory) = (Limits::default(), 5, DEFAULT_MEMORY);
    for setting in settings {
        let setting = setting.to_string_lossy();
        let (name, value) = setting.split_once('=').unwrap_or((&setting, ""));
        let result = match name {
            INTERVAL => parse_seconds(value).map(|value| seconds = value),
            MEMORY => parse_megabytes(value).map(|value| memory = value),
            _ => limits.set(name, value),
        };
        if let Err(error) = result {
            report(&format!("{error:#}, so the default is used"));
        }
    }
    let (dir, interval) = (PathBuf::from(dir), Duration::from_secs(seconds));
    let result = follow(stdin(), &dir, &limits, interval, memory << 20, report)
        .with_context(|| format!("write the history file in {}", dir.display()));
    if temporary {
        if result.is_ok() {
            let _ = stdout().write_all(COMPLETE).and_then(|()| stdout().flush());
            // The driver reads our messages until their end.
            // SAFETY: nothing is written there any more, and no file is opened that could take its place.
            unsafe { libc::close(libc::STDERR_FILENO) };
            while !is_gone(Duration::from_millis(500)) && dir.exists() {}
        }
        if is_gone(Duration::from_millis(500)) {
            delete(&dir);
        }
    }
    result
}

/// Whether the driver is gone, after waiting for that a moment. Only it has the other end of our
/// standard output, so this is right also when a script started us, or when the driver was killed
/// before we had asked for our parent.
fn is_gone(wait: Duration) -> bool {
    let mut output = libc::pollfd { fd: libc::STDOUT_FILENO, events: 0, revents: 0 };
    // SAFETY: `output` is one valid entry, and lives until the call returns.
    unsafe { libc::poll(&mut output, 1, wait.as_millis() as libc::c_int) };
    output.revents != 0
}

/// Deletes what we wrote, and the folder if nothing else is in it.
fn delete(dir: &Path) {
    for name in [FILE_NAME, INDEX_NAME, INDEX_TEMP_NAME, PART_NAME] {
        let _ = std::fs::remove_file(dir.join(name));
    }
    let _ = std::fs::remove_dir(dir);
}

/// Gives what is no longer in use back to the system, at once and also in small pieces.
fn keep_little_memory() {
    const PURGE_DELAY: libmimalloc_sys::mi_option_t = 15; // the crate has no name for it
    // SAFETY: no other thread runs yet, and neither call touches memory of ours.
    unsafe {
        libmimalloc_sys::mi_option_set(PURGE_DELAY, 0);
        #[cfg(target_os = "linux")]
        libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0);
    }
}

/// Such as `5` or `5s`, as in `spark.fasthistory.stopTimeout`.
fn parse_seconds(value: &str) -> Result<u64> {
    let text = value.trim();
    let digits = text.strip_suffix('s').unwrap_or(text);
    let seconds: u32 = digits.parse().with_context(|| format!("{INTERVAL} is {value:?}"))?;
    Ok(seconds.max(1).into())
}

/// As in Spark's settings for memory, such as `200m` or `1g`. A number alone is in MB.
fn parse_megabytes(value: &str) -> Result<usize> {
    let text = value.trim().to_ascii_lowercase();
    let text = text.strip_suffix('b').unwrap_or(&text);
    let digits = text.trim_end_matches(['k', 'm', 'g']);
    let number: Option<usize> = digits.parse().ok();
    let megabytes = number.and_then(|number| match &text[digits.len()..] {
        "k" => Some(number / 1024),
        "" | "m" => Some(number),
        "g" => number.checked_mul(1024),
        _ => None,
    });
    let megabytes = megabytes.filter(|megabytes| (LEAST_MEMORY..=1 << 20).contains(megabytes));
    megabytes.with_context(|| format!("{MEMORY} is {value:?}, not {LEAST_MEMORY}m or more"))
}
