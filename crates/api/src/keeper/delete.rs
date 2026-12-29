//! Deletes event logs whose history files have all of them, when the settings ask for it.
use super::{FIRST_REST, Keeper, Log, fits};
use crate::caught;
use anyhow::{Context, Error, Result, bail, ensure};
use rustix::fs::{Advice, fadvise};
use shs_format::container::{BlockKind, FILE_NAME, Reader, remove_left_overs};
use shs_format::place::{Place, is_away, is_not_found};
use shs_format::proto::App;
use shs_replay::count;
use shs_replay::log::{EventLog, IN_PROGRESS};
use std::ffi::OsStr;
use std::fmt;
use std::fs::File;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A file on HDFS is complete when its servers have it in memory. This long after that it is on their
/// disks too, so that a power cut can't take both the log and its history file.
const SETTLED: Duration = Duration::from_mins(1);
/// The longest time between two tries. Each can read a large log.
const LONGEST_REST: Duration = Duration::from_hours(24);

/// Why a log was not deleted.
pub struct Stays {
    /// The state of the log. For another one this says nothing.
    of: Arc<EventLog>,
    told: bool,
    tries: u32,
    /// `None` when only a change of the log can help.
    again: Option<Instant>,
}

/// For the error of a log that can be deleted later, although it doesn't change.
#[derive(Debug)]
struct NotNow {
    why: String,
    /// Whether that is mostly over at the next try. Then it is not told before that.
    is_short: bool,
}

impl NotNow {
    fn new(why: String) -> Self {
        Self { why, is_short: false }
    }

    fn short(why: String) -> Self {
        Self { why, is_short: true }
    }
}

impl fmt::Display for NotNow {
    fn fmt(&self, out: &mut fmt::Formatter) -> fmt::Result {
        out.write_str(&self.why)
    }
}

impl std::error::Error for NotNow {}

/// For an error after all checks, when some files can be gone.
#[derive(Debug)]
struct Deleting;

impl fmt::Display for Deleting {
    fn fmt(&self, out: &mut fmt::Formatter) -> fmt::Result {
        out.write_str("not all of its files could be deleted")
    }
}

impl Keeper {
    /// Deletes the logs that did not change for this long, one after the other. Each is read once
    /// more before that, and so is its history file. A log that has to stay is tried again when it
    /// changes, or after a while when the reason can pass.
    pub fn delete_logs(&self, after: Duration) {
        let until = crate::now().saturating_sub_unsigned(after.as_millis() as u64);
        let settled =
            if self.store.to_string().starts_with("hdfs://") { SETTLED } else { Duration::ZERO };
        let known = self.known();
        let due = known.logs.iter().filter(|(_, one)| one.due_for_deletion(until, settled));
        let due: Vec<_> =
            due.filter_map(|(name, one)| Some((name.clone(), one.log.clone()?))).collect();
        drop(known);
        for (name, log) in due {
            {
                let known = self.known();
                // The missing folder can have a log of the same name.
                if known.away.is_some() || !known.all_listed {
                    return;
                }
            }
            match caught(|| self.delete_log(&name, &log)) {
                Ok(()) => (self.report)(&format!(
                    "deleted {}, as its history file has all of it",
                    name.to_string_lossy()
                )),
                Err(error) => {
                    self.stays(&name, log, &error);
                    if is_away(&error) {
                        return;
                    }
                }
            }
        }
    }

    /// Notes when to try it again, and says why it was not deleted, but not again for the same state
    /// of the log.
    fn stays(&self, name: &OsStr, log: Arc<EventLog>, error: &Error) {
        let shown = name.to_string_lossy();
        let is_there = match log.is_unchanged() {
            Ok(unchanged) => unchanged,
            Err(error) => error.chain().any(|cause| cause.is::<std::io::Error>()),
        };
        let is_io = error.chain().any(|cause| cause.is::<std::io::Error>());
        let not_now = error.downcast_ref::<NotNow>();
        let can_pass = is_io || not_now.is_some() || !is_there;
        let is_short = not_now.map_or(is_io, |not_now| not_now.is_short);
        let mut known = self.known();
        let Some(one) = known.logs.get_mut(name) else { return };
        let last = one.stays.take().filter(|last| last.of == log);
        let (mut told, tries) = last.map_or((false, 0), |last| (last.told, last.tries));
        if !is_there {
            // Mostly it changed, or another server has deleted it. The next look finds out more.
            if error.is::<Deleting>() && !is_not_found(error) {
                (self.report)(&format!("{shown} is no log any more, but {error:#}"));
            }
        } else if !can_pass || (!told && (!is_short || tries > 0)) {
            // Once can be because another server is at work, or the storage was away for a moment.
            (self.report)(&format!("{shown} is not deleted: {error:#}"));
            told = true;
        }
        let rest = FIRST_REST.saturating_mul(1 << tries.min(20)).min(LONGEST_REST);
        let again = can_pass.then(|| Instant::now() + rest);
        one.stays = Some(Stays { of: log, told, tries: tries + 1, again });
    }

    fn delete_log(&self, name: &OsStr, log: &EventLog) -> Result<()> {
        ensure!(log.is_unchanged()?, "it has just changed");
        // Such as after an unpacked archive without times. Then nobody knows how old it is.
        ensure!(log.modified > 0, "nobody knows when it last changed");
        self.is_alone(name, log)?;
        let place = self.store.join(name);
        if let Some(dir) = place.local() {
            remove_left_overs(dir);
            keep_on_disk(&dir.join(FILE_NAME))?;
        }
        // Not the open one, as the file can have been replaced or damaged since then. And of other
        // storage we keep in memory what we read, so this gets all of it once more.
        let temp;
        let file = match place.local() {
            Some(dir) => Reader::open(dir)?,
            None => {
                temp = self.temp()?;
                let mut copy = File::create(temp.path().join(FILE_NAME))?;
                std::io::copy(&mut place.join(FILE_NAME).open()?, &mut copy)?;
                Reader::open(temp.path())?
            }
        };
        let app: App = file.message(BlockKind::App, 0, 0)?.context("no application block")?;
        ensure!(fits(&app, log), "its history file is of another state of it");
        ensure!(app.completed && !app.end_not_replayed, "the end of the application is not known");
        let (ours, all) = (count::in_file(&file)?, count::in_log(log, &app)?);
        ensure!(ours == all, "it has {all}, and its history file has {ours}");

        // That can have taken minutes.
        self.is_alone(name, log)?;
        for entry in place.list()? {
            let other = entry.name.to_string_lossy();
            if other.ends_with(".tmp") || other == "index.shs" || other.starts_with("part-") {
                bail!(NotNow::short(format!(
                    "{} is there, of someone who writes this history file or was killed",
                    place.join(&entry.name)
                )));
            }
        }
        if !Reader::open(&place)?.is_same(&file) {
            bail!(NotNow::short("its history file was replaced meanwhile".into()));
        }
        ensure!(log.is_unchanged()?, "it has just changed");
        log.delete().context(Deleting)
    }

    /// Fails when there can be another log for the same history file. That one would be converted
    /// next, and maybe it has less.
    fn is_alone(&self, name: &OsStr, log: &EventLog) -> Result<()> {
        if !self.known().all_listed {
            bail!(NotNow::new("not all folders of event logs can be listed".into()));
        }
        let mut in_progress = name.to_owned();
        in_progress.push(IN_PROGRESS);
        for folder in self.logs.iter() {
            // S3 has no folders, so there it is just empty.
            let is_there = |place: &Place| Ok::<_, Error>(place.entry()?.is_some());
            if !folder.place.to_string().starts_with("s3a://") && !is_there(&folder.place)? {
                bail!(NotNow::new(format!("{} is not there", folder.place)));
            }
            // S3 can have both when Spark was stopped while it renamed the log. The one in progress
            // would be shown in place of a job whose log is gone.
            let mut others = vec![folder.place.join(&in_progress)];
            if !folder.has(log) {
                others.push(folder.place.join(name));
            }
            for other in others {
                if is_there(&other)? {
                    bail!(NotNow::new(format!("{other} is there too")));
                }
            }
        }
        Ok(())
    }
}

impl Log {
    fn due_for_deletion(&self, until: i64, settled: Duration) -> bool {
        let (Some(log), Some(made)) = (&self.log, &self.converted) else { return false };
        let is_free = |stays: &Stays| {
            stays.of != *log || stays.again.is_some_and(|again| again <= Instant::now())
        };
        log.completed
            && log.modified <= until
            && !self.unlisted
            && self.unopened.is_none()
            && made.of.as_ref() == Some(log)
            && made.at.elapsed() >= settled
            && self.stays.as_ref().is_none_or(is_free)
    }
}

/// Waits until the file and all names in its path are on the disk. The conversion does that for what
/// is in the file, but someone can also have copied it there. Then takes the file out of memory, so that
/// who reads it sees what the disk has.
fn keep_on_disk(file: &Path) -> Result<()> {
    let path = std::fs::canonicalize(file).with_context(|| format!("open {}", file.display()))?;
    for (above, path) in path.ancestors().enumerate() {
        match File::open(path).and_then(|file| file.sync_all()) {
            // The folder of all history files has its name in the one above. Those further up were
            // there before, and some can't do it.
            Err(error)
                if above > 2
                    && [ErrorKind::PermissionDenied, ErrorKind::InvalidInput]
                        .contains(&error.kind()) => {}
            done => done.with_context(|| format!("write {} to the disk", path.display()))?,
        }
    }
    let _ = fadvise(File::open(&path)?, 0, None, Advice::DontNeed);
    Ok(())
}
