//! Deletes event logs whose history files have all of them, when the settings ask for it.
use super::{FIRST_REST, Keeper, Log, fits};
use crate::caught;
use anyhow::{Context, Error, Result, bail, ensure};
use rustix::fs::{Advice, fadvise};
use shs_format::container::{
    BlockKind, FILE_NAME, KEPT_START, Reader, TEMP_END, is_kept, kept_name, kept_start,
    remove_left_overs,
};
use shs_format::place::{Place, is_away, is_denied, is_not_found};
use shs_format::proto::App;
use shs_replay::count;
use shs_replay::log::{EventLog, IN_PROGRESS, delete_files};
use std::ffi::OsStr;
use std::fmt;
use std::fs::{File, Permissions};
use std::io::ErrorKind;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::NamedTempFile;

/// A file on HDFS is complete when its servers have it in memory. This long after that it is on their
/// disks too, so that a power cut can't take both the log and its history file.
const SETTLED: Duration = Duration::from_mins(1);
/// The longest time between two tries. Each can read a large log.
const LONGEST_REST: Duration = Duration::from_hours(24);
/// A temporary file on other storage that is so old, in milliseconds, is left from a server that was
/// killed. Nobody needs that long to send one, and if so, they only have to send it again.
const LEFT_OVER: i64 = 24 * 3600 * 1000;

/// Why a log was not deleted.
pub struct Stays {
    /// The state of the log. For another one this says nothing.
    of: Arc<EventLog>,
    told: bool,
    tries: u32,
    /// `None` when only a change of the log can help.
    again: Option<Instant>,
}

/// A copy of a history file that we made to delete its log.
#[derive(Clone)]
pub struct Copy {
    file: Place,
    at: Instant,
    /// Whether the log can still go, as the storage only didn't say that it was deleted.
    needed: bool,
}

/// What can be left of a rolling log.
pub struct Rest {
    place: Place,
    tries: u32,
    again: Instant,
}

impl Rest {
    pub fn new(place: Place) -> Self {
        Self { place, tries: 0, again: Instant::now() }
    }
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
        self.delete_rests();
        let until = crate::now().saturating_sub_unsigned(after.as_millis() as u64);
        let settled = self.settled();
        let mut known = self.known();
        let due = known.logs.iter().filter(|(_, one)| one.due_for_deletion(until, settled));
        let due = due.filter_map(|(name, one)| {
            Some((name.clone(), one.log.clone()?, one.converted.as_ref()?.app.clone()))
        });
        let due: Vec<_> = due.collect();
        let is_held_up = !known.all_listed && !due.is_empty() && known.away.is_none();
        if is_held_up && !known.told_unlisted {
            (self.report)("no event log is deleted until all folders of event logs can be listed");
        }
        known.told_unlisted = !known.all_listed && (known.told_unlisted || is_held_up);
        drop(known);
        for (name, log, app) in due {
            {
                let known = self.known();
                // The missing folder can have a log of the same name.
                if known.away.is_some() || !known.all_listed {
                    return;
                }
            }
            let done = caught(|| self.delete_log(&name, &log));
            if done.is_err() {
                // What goes wrong here goes wrong in the next try too.
                let _ = caught(|| self.take_back(&name, &log));
            }
            // There is a kept file now, or one that another server made of another state of the log. Then
            // this converts the log again.
            self.reopen(&name, &app, self.open_converted(&self.store.join(&name)));
            match done {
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
            if error.is::<Deleting>() && is_io && !is_not_found(error) {
                (self.report)(&format!("{shown} is no log any more, but {error:#}"));
            }
        } else if !can_pass || (!told && (!is_short || tries > 0)) {
            // Once can be because another server is at work, or the storage was away for a moment.
            (self.report)(&format!("{shown} is not deleted: {error:#}"));
            told = true;
        }
        let again = can_pass.then(|| Instant::now() + rest_after(tries));
        one.stays = Some(Stays { of: log, told, tries: tries + 1, again });
    }

    /// Before the log goes, a copy of its history file gets a name that no server writes again. So
    /// whoever still writes `app.shs`, it can't replace the only record, and all checks are of the copy.
    /// Each server makes its own, and never counts on that of another one, which may take it back.
    fn delete_log(&self, name: &OsStr, log: &EventLog) -> Result<()> {
        ensure!(log.is_unchanged()?, "it has just changed");
        // Such as after an unpacked archive without times. Then nobody knows how old it is.
        ensure!(log.modified > 0, "nobody knows when it last changed");
        self.is_alone(name, log)?;
        let place = self.store.join(name);
        if let Some(dir) = place.local() {
            remove_left_overs(dir);
        }
        let start = kept_start(log.modified, log.size as i64);
        let made = self.known().copies.get(name).cloned();
        let made = made.filter(|made| made.file.name().starts_with(&start));
        // Not the open one, as the file can have been replaced or damaged since then. And of other
        // storage we keep in memory what we read, so this gets all of it once more.
        let source = match &made {
            Some(made) => Reader::open_one(&made.file)?,
            None => Reader::open(&place)?,
        };
        let temp = self.temp()?;
        let mut copy = temp_copy(place.local().unwrap_or(temp.path()))?;
        std::io::copy(&mut source.path().open()?, &mut copy)?;
        let file = Reader::open_file(copy.path().to_owned())?;
        let app: App = file.message(BlockKind::App, 0, 0)?.context("no application block")?;
        if !fits(&app, log) {
            bail!(NotNow::short("its history file is of another state of it".into()));
        }
        ensure!(app.completed && !app.end_not_replayed, "the end of the application is not known");
        let (ours, all) = (count::in_file(&file)?, count::in_log(log, &app)?);
        ensure!(ours == all, "it has {all}, and its history file has {ours}");

        // That can have taken minutes.
        self.is_alone(name, log)?;
        for entry in place.list()? {
            let other = entry.name.to_string_lossy();
            let is_temp = other.ends_with(TEMP_END);
            if is_temp && place.local().is_none() && entry.modified < crate::now() - LEFT_OVER {
                place.join(&entry.name).remove()?;
            } else if (is_temp && !other.starts_with(KEPT_START))
                || other == "index.shs"
                || other.starts_with("part-")
            {
                bail!(NotNow::short(format!(
                    "{} is there, of someone who writes this history file or was killed",
                    place.join(&entry.name)
                )));
            }
        }
        let is_same = |now: &Reader| match now.is_same(&file) {
            true => Ok(()),
            false => bail!(NotNow::short("its history file was replaced meanwhile".into())),
        };
        is_same(&Reader::open(&place)?)?;
        let made = match made {
            Some(made) => made,
            None => {
                // Another server can have deleted it by now, and then a copy would only take room.
                ensure!(log.is_unchanged()?, "it has just changed");
                let kept = place.join(kept_name(app.log_modified, app.log_size));
                let made = Copy { file: kept.clone(), at: Instant::now(), needed: false };
                self.known().copies.insert(name.to_owned(), made.clone());
                match kept.local() {
                    Some(path) => {
                        copy.as_file().sync_all()?;
                        copy.persist(path)?;
                    }
                    None => kept.put(copy.path())?,
                }
                made
            }
        };
        if made.at.elapsed() < self.settled() {
            bail!(NotNow::short("its history file is new".into()));
        }
        let now = Reader::open_one(&made.file)?;
        is_same(&now)?;
        if let Some(path) = made.file.local() {
            keep_on_disk(path)?;
        }
        now.check()?;
        // On other storage it takes a block from another file when it can't read this one.
        ensure!(now.path() == made.file, "{} is damaged", made.file);
        // After ours is there. So of two servers with different logs of this name, at most one deletes.
        for entry in place.list()? {
            if is_kept(&entry.name) && !entry.name.to_string_lossy().starts_with(&start) {
                bail!(NotNow::new(format!(
                    "{} can be all that is left of another log with this name",
                    place.join(&entry.name)
                )));
            }
        }
        ensure!(log.is_unchanged()?, "it has just changed");
        if let Err(error) = log.delete() {
            let is_refused = is_denied(&error) || is_read_only(&error);
            if !is_refused && let Some(made) = self.known().copies.get_mut(name) {
                made.needed = true;
            }
            return Err(error.context(Deleting));
        }
        self.known().copies.remove(name);
        // Nobody needs it, and this may fail.
        let _ = place.join(FILE_NAME).remove();
        Ok(())
    }

    /// Removes our copy when the log stays after all. Else the job would stay as it is now for good, also
    /// when the log changes or the next run has the same name. Whoever deletes the log has its own copy.
    fn take_back(&self, name: &OsStr, log: &EventLog) -> Result<()> {
        let Some(made) = self.known().copies.get(name).cloned() else { return Ok(()) };
        if made.needed || made.at.elapsed() < self.settled() {
            return Ok(());
        }
        let copy = Reader::open_one(&made.file).inspect_err(|error| {
            if is_not_found(error) {
                self.known().copies.remove(name);
            }
        })?;
        let app = Reader::open_one(&self.store.join(name).join(FILE_NAME))?;
        app.check()?;
        if app.is_same(&copy) && app.path().name() == FILE_NAME && log.is_unchanged()? {
            made.file.remove()?;
            self.known().copies.remove(name);
        }
        Ok(())
    }

    /// How long a new file is not trusted.
    fn settled(&self) -> Duration {
        if self.store.to_string().starts_with("hdfs://") { SETTLED } else { Duration::ZERO }
    }

    /// Goes on where a deletion was interrupted. What is left is no log any more, so this only looks at
    /// what can't be read as one.
    fn delete_rests(&self) {
        let known = self.known();
        let rests = known.rests.iter().filter(|(_, rest)| rest.again <= Instant::now());
        let rests: Vec<_> = rests.map(|(path, rest)| (path.clone(), rest.place.clone())).collect();
        drop(known);
        for (path, place) in rests {
            let done = caught(|| self.delete_rest(&place));
            let mut known = self.known();
            let Some(rest) = known.rests.get_mut(&path) else { continue };
            match done {
                Ok(true) => (self.report)(&format!("deleted the rest of {place}")),
                // Another server can be at work.
                Err(error) if rest.tries == 0 && !is_away(&error) && !is_not_found(&error) => {
                    (self.report)(&format!("the rest of {place} is not deleted: {error:#}"));
                }
                _ => {}
            }
            rest.again = Instant::now() + rest_after(rest.tries);
            rest.tries += 1;
        }
    }

    /// Returns false when this is not the rest of a log that was checked. The file with the last change
    /// goes last, so it is there and tells.
    fn delete_rest(&self, place: &Place) -> Result<bool> {
        let kept = match Reader::open(self.store.join(&*place.name())) {
            Err(error) if is_not_found(&error) => return Ok(false),
            kept => kept?,
        };
        if !kept.is_kept() {
            return Ok(false);
        }
        let app: App = kept.message(BlockKind::App, 0, 0)?.context("no application block")?;
        let files = place.list()?;
        let is_event = |name: &OsStr| name.to_string_lossy().starts_with("events_");
        let is_checksum = |name: &OsStr| name.to_string_lossy().ends_with(".crc");
        let events: Vec<_> = files.iter().filter(|file| is_event(&file.name)).collect();
        let is_rest = files.iter().all(|file| is_event(&file.name) || is_checksum(&file.name))
            && events.iter().map(|file| file.modified).max() == Some(app.log_modified)
            && events.iter().map(|file| file.size).sum::<u64>() <= app.log_size as u64;
        if is_rest {
            let mut events = events;
            events.sort_by_key(|file| file.modified);
            let events = events.into_iter().map(|file| place.join(&file.name)).collect();
            delete_files(place, events)?;
        }
        Ok(is_rest)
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
            && (!made.app.reader.is_kept() || made.at.elapsed() >= settled)
            && self.stays.as_ref().is_none_or(is_free)
    }
}

fn is_read_only(error: &Error) -> bool {
    let mut causes = error.chain().filter_map(|cause| cause.downcast_ref::<std::io::Error>());
    causes.any(|cause| cause.kind() == ErrorKind::ReadOnlyFilesystem)
}

fn rest_after(tries: u32) -> Duration {
    FIRST_REST.saturating_mul(1 << tries.min(20)).min(LONGEST_REST)
}

/// A file for a copy that is not checked yet. It goes when this is dropped, and `remove_left_overs`
/// removes it after a kill, unless it is locked.
fn temp_copy(dir: &Path) -> Result<NamedTempFile> {
    let mut named = tempfile::Builder::new();
    let copy = named.prefix(KEPT_START).suffix(TEMP_END).rand_bytes(16).tempfile_in(dir);
    let copy = copy.with_context(|| format!("write to {}", dir.display()))?;
    let _ = copy.as_file().try_lock();
    // Not every disk can do it.
    let _ = copy.as_file().set_permissions(Permissions::from_mode(0o660));
    Ok(copy)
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
