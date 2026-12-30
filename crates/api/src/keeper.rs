//! Keeps the server up to date: looks for new and changed event logs, converts them, and gives out a
//! `Library` with what there is.
mod delete;

use crate::app::OpenApp;
use crate::caught;
use crate::folders::{Folder, Folders};
use crate::library::{Attempt, Later, Library};
use crate::many::{Misses, Untried, at_once, start_all};
use crate::queue::{Queue, Task};
use crate::settings::Settings;
use crate::written::Written;
use anyhow::{Error, Result, ensure};
use shs_format::container::{FILE_NAME, LEFT_OVER, is_whole, remove_left_overs};
use shs_format::place::{
    Entry, Place, is_away, is_broken, is_denied, is_lost, is_not_found, is_short,
};
use shs_format::proto::App;
use shs_replay::convert::{convert_checked, read_start};
use shs_replay::count::Has;
use shs_replay::limits::Limits;
use shs_replay::log::{EventLog, IN_PROGRESS};
use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::OsStrExt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::sync::watch;

/// For the files of logs only. What our Spark plugin wrote is the only copy. So is this file when the log
/// is gone, and that can be long after it was opened.
const ADVICE: &str = ". Delete this file to convert the event log again, unless that log is gone";
/// How much of what a look has read it takes in at once. The requests wait meanwhile.
const PART: usize = 256;
/// When the storage gave nothing for this long, a look lists the applications without waiting for their
/// history files.
const SLOW: Duration = Duration::from_secs(1);
/// While many logs are converted, their applications are shown this often, as each time takes a
/// while when there are thousands.
const PAUSE: Duration = Duration::from_millis(250);
/// The same for one that someone waits for. Many can wait, each for another one. It is longer when
/// showing them takes long: this many times that, but at most `PAUSE`.
const MOMENT: Duration = Duration::from_millis(20);
const SHARE: u32 = 4;
/// Who opens an application whose log grew waits for the conversion of a log up to this size. For a
/// larger one they get what there was before.
const SMALL: u64 = 32 << 20;
/// Who waits for a log that grew gets what there was before after this time.
const PATIENCE: Duration = Duration::from_secs(5);
/// A log that keeps growing is not converted again before this many times the last conversion's time
/// went by, and neither is one whose conversion failed after more than `LONG`.
const REST: u32 = 5;
const LONG: Duration = Duration::from_secs(1);
/// So many failures in a row may each be tried again at the next look. After that the log rests, each
/// time twice as long, as a full disk or a lack of rights can stay for days.
const QUICK: u32 = 3;
const FIRST_REST: Duration = Duration::from_secs(10);
const LONGEST_REST: Duration = Duration::from_secs(600);
/// After so many tries that could not open the history file of a log, the log is converted again, as
/// HDFS can have lost the blocks of this file. That is done once, and not while many files have no
/// answer.
const LOOKS: usize = 3;
/// How often a log is converted when its new history file can't be opened. Someone can have deleted
/// it, or an older server, which gives its temporary file no name of its own, can have replaced it.
const TRIES: usize = 3;

/// How each history file starts.
const MAGIC: &[u8] = b"SHSF";

type Report = Box<dyn Fn(&str) + Send + Sync>;

pub struct Keeper {
    logs: Arc<Folders>,
    store: Place,
    limits: Limits,
    settings: Arc<Settings>,
    report: Report,
    queue: Arc<Queue>,
    /// For history files on their way to other storage.
    temp: Mutex<Option<TempDir>>,
    /// For one look at a time.
    looks: Mutex<Looks>,
    known: Mutex<Known>,
    /// Damaged history files in place of which others count, which was reported.
    damaged: Mutex<HashSet<String>>,
    /// Whether a thread runs `show_forever`, and what wakes it.
    shows: AtomicBool,
    to_show: Condvar,
    shown: watch::Sender<Arc<Library>>,
}

struct Looks {
    written: Option<Written>,
    /// Logs that are none, with the reason, and whether that was reported.
    odd: Odd,
    /// The same for folders of logs that can't be listed, by their address.
    odd_folders: Odd,
    /// History files without a log that could not be opened because the storage gave no answer. Also
    /// logs that went before we converted them, as another server can have done that.
    unopened: HashSet<OsString>,
    stored: Stored,
    /// How many looks in a row could not open all history files.
    lacking: usize,
    /// When to look again for what killed servers left. A new file can't be told from one that is
    /// written, and servers on other hosts can be killed too.
    clean_at: Instant,
}

/// What was in the folder of the history files. Another server can convert a log and delete it between
/// two looks, so that its history file is all that we can see.
#[derive(Default)]
struct Stored {
    names: HashSet<OsString>,
    /// When the folder had changed before it was listed. Only for a disk, as others take a request.
    modified: i64,
    at: Option<Instant>,
    /// Files that can't be used, which was reported.
    told: HashSet<OsString>,
}

/// By the path.
type Odd = HashMap<OsString, (String, bool)>;

#[derive(Default)]
struct Known {
    /// By the name in the folder.
    logs: BTreeMap<OsString, Log>,
    /// From our Spark plugin.
    written: Vec<Arc<OpenApp>>,
    scanned: Option<i64>,
    /// What keeps us from the files, also from those of our Spark plugin.
    problem: Option<Problem>,
    /// Why nothing can be converted.
    away: Option<String>,
    shown: Option<Instant>,
    /// How long that took.
    took: Duration,
    /// When to show what changed since then.
    show_at: Option<Instant>,
    /// Whether some logs rest after `QUICK` failures.
    resting: bool,
    /// Whether the last look could list all folders of event logs, and whether it was reported that
    /// nothing is deleted meanwhile.
    all_listed: bool,
    told_unlisted: bool,
    /// What is no log, but can be the rest of one that was not deleted to its end. By the address.
    rests: HashMap<OsString, delete::Rest>,
    /// Copies of history files that we made to delete these logs, which are still there.
    copies: HashMap<OsString, delete::Copy>,
}

/// An event log, or the history file that is left of one.
#[derive(Default)]
struct Log {
    /// As the last look found it. `None` when it is gone.
    log: Option<Arc<EventLog>>,
    /// When its folder changed. 0 for a single file.
    folder: i64,
    /// Whether the last look could not list the folder that it is in. Then it is left alone.
    unlisted: bool,
    /// What its start says, until it is converted.
    start: Option<Arc<App>>,
    converted: Option<Converted>,
    /// The state of the log that is not converted, because its history file has more.
    kept: Option<Arc<EventLog>>,
    /// How often its history file was tried, while the storage gives no answer whether it has one.
    unopened: Option<usize>,
    /// Whether that file seems to be lost, so that the log is converted again.
    lost: bool,
    /// Whether that was done, or the file is new. Then another one would help no more.
    remade: bool,
    /// Whether the storage gave no answer for its start.
    unread: bool,
    /// Why this state of the log can't be converted.
    problem: Option<String>,
    /// Whether it is tried again although there was a problem. That stays until the outcome is known,
    /// so that the application doesn't come and go in the list.
    retry: bool,
    /// Set when it failed in a way that can pass. The first look after this time tries it again, and
    /// until then nobody else does, as many may wait for it.
    again: Option<Instant>,
    /// How often that was because of a full disk or missing rights, in a row.
    failures: u32,
    /// How often the storage gave no answer for it.
    missed: usize,
    /// How often its new history file could not be opened.
    unusable: usize,
    /// What was reported last.
    told: Option<String>,
    /// Why it was not deleted, though it is time.
    stays: Option<delete::Stays>,
}

struct Converted {
    app: Arc<OpenApp>,
    /// That of `app`. When the log grew, with a new time of the last update.
    info: Arc<App>,
    /// The state of the log it was made from.
    of: Option<Arc<EventLog>>,
    took: Duration,
    at: Instant,
}

impl Converted {
    fn new(mut app: OpenApp, of: Option<Arc<EventLog>>, settings: &Arc<Settings>) -> Self {
        app.settings = settings.clone();
        let info = Arc::new(app.info.clone());
        Self { app: Arc::new(app), info, of, took: Duration::ZERO, at: Instant::now() }
    }
}

/// What keeps us from the files, and whether the storage didn't answer.
#[derive(Clone, PartialEq)]
struct Problem {
    text: String,
    away: bool,
}

impl Log {
    fn stale(&self) -> bool {
        self.log.is_some()
            && self.kept != self.log
            && self.converted.as_ref().is_some_and(|made| made.of != self.log)
    }

    /// Keeps the history file when it is of a later log, such as one in a folder that gives no answer,
    /// or one that was deleted. Returns whether that is new.
    fn keep_later(&mut self) -> bool {
        let (true, Some(log), Some(made)) = (self.stale(), &self.log, &self.converted) else {
            return false;
        };
        let is_later = is_later(&made.app.info, log);
        if is_later {
            self.kept = Some(log.clone());
        }
        is_later
    }

    /// Whether nothing is known against a conversion. Until its history file could be looked for, that
    /// can be work for nothing.
    fn is_free(&self) -> bool {
        (self.problem.is_none() || self.retry)
            && self.again.is_none()
            && !self.unlisted
            && (self.unopened.is_none() || self.lost)
    }

    fn later(&self) -> Option<Later> {
        let what = if self.unopened.is_some() { Later::File } else { Later::Log };
        (!self.is_free()).then_some(what)
    }

    /// Sets what its start says. The rest is only known after the conversion.
    fn set_start(&mut self, start: Option<App>, scanned: i64) {
        let start = start.or_else(|| self.start.take().map(Arc::unwrap_or_clone));
        let (Some(mut start), Some(log)) = (start, &self.log) else { return };
        start.completed = log.completed;
        start.last_updated = if log.completed { log.modified } else { scanned };
        start.end_time = if log.completed { log.modified } else { -1 };
        start.duration = (start.end_time - start.start_time).max(0);
        self.start = Some(Arc::new(start));
    }

    /// Whether it may be converted now. One that keeps growing has to wait after the last time.
    fn has_rested(&self, log: &EventLog) -> bool {
        let Some(made) = &self.converted else { return true };
        let is_small = made.of.as_ref().is_none_or(|log| log.size <= SMALL);
        self.stale() && (log.completed || is_small || made.at.elapsed() >= made.took * REST)
    }

    /// What the queue needs, when it is to be converted without being asked. A log in progress would
    /// never be done.
    fn due(&self, name: &OsStr) -> Option<Due> {
        let log = self.log.as_ref()?;
        let due = self.is_free() && (self.converted.is_none() || (self.stale() && log.completed));
        due.then(|| (name.to_owned(), log.clone(), self.missed > 0))
    }
}

type Due = (OsString, Arc<EventLog>, bool);

/// What a look finds out about a log.
#[derive(Clone)]
struct Found {
    name: OsString,
    folder: i64,
    log: Arc<EventLog>,
}

/// What there is of a log without converting it.
enum Before {
    Stored(Box<OpenApp>),
    /// What the start of the log says, while the storage takes long to open its history file.
    Early(Box<App>),
    /// What the start of the log says. `unopened` is why it is not known whether there is a history
    /// file. Both errors are only for when the storage gave no answer.
    Start {
        unopened: Option<Error>,
        start: Result<Option<Box<App>>>,
    },
}

/// A history file that a look opens.
struct File {
    name: OsString,
    /// `None` when that is gone.
    log: Option<Found>,
    /// Whether the start of the log is needed when the file can't be opened.
    start: bool,
    /// Whether it was tried.
    done: AtomicBool,
}

impl File {
    fn new(name: OsString, log: Option<Found>, start: bool) -> Self {
        Self { name, log, start, done: AtomicBool::new(false) }
    }
}

/// What comes in while a look reads.
enum Read<'a> {
    /// `None` when nothing had to be read.
    Log(Found, Option<Before>),
    Early(&'a File, Box<App>),
    /// A history file without a log.
    Alone(OsString, Result<Box<OpenApp>>),
}

/// What one look finds out about all.
struct Look {
    scanned: i64,
    /// The first error for which the storage gave no answer.
    away: Option<Error>,
    /// Logs with a history file for which the storage gave no answer.
    silent: HashSet<OsString>,
    /// History files that can be of a log with its old name.
    left: Vec<OsString>,
    /// Logs that are not converted, because their history files are of later ones.
    kept: Vec<(OsString, Arc<EventLog>, String)>,
}

/// The logs in all folders.
#[derive(Default)]
struct Listed {
    /// The names of all.
    there: HashSet<OsString>,
    /// Those that are new, changed, or lacked an answer.
    found: Vec<Found>,
    /// Those that are only known from before, as their folder can't be listed now.
    unlisted: HashSet<OsString>,
}

/// What an earlier look and the conversions since then found out about a log.
struct Old {
    folder: i64,
    log: Arc<EventLog>,
    converted: bool,
    /// Whether it is listed without its history file.
    listed: bool,
    unopened: bool,
    unread: bool,
    /// How often the storage gave no answer for it or its history file.
    tries: usize,
}

impl Keeper {
    /// `written` is the folder of our Spark plugin.
    pub fn new(
        logs: Folders,
        store: Place,
        written: Option<Place>,
        limits: &Limits,
        settings: Settings,
        report: impl Fn(&str) + Send + Sync + 'static,
    ) -> Result<Self> {
        let logs = Arc::new(logs);
        let queue = Arc::<Queue>::default();
        let looks = Looks {
            written: written.map(Written::new),
            odd: HashMap::new(),
            odd_folders: HashMap::new(),
            unopened: HashSet::new(),
            stored: Stored::default(),
            lacking: 0,
            clean_at: Instant::now(),
        };
        let library =
            Library { folders: Some(logs.clone()), queue: queue.clone(), ..Library::default() };
        Ok(Self {
            logs,
            store,
            limits: limits.clone(),
            settings: Arc::new(settings),
            report: Box::new(report),
            queue,
            temp: Mutex::default(),
            looks: Mutex::new(looks),
            known: Mutex::default(),
            damaged: Mutex::default(),
            shows: AtomicBool::new(false),
            to_show: Condvar::new(),
            shown: watch::Sender::new(Arc::new(library)),
        })
    }

    pub fn library(&self) -> Arc<Library> {
        self.shown.borrow().clone()
    }

    fn known(&self) -> MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Looks for logs and files of our Spark plugin that are new, changed or gone. What can't be read
    /// stays as it was. The error is only for a folder of event logs that is not there.
    pub fn look(&self) -> Result<()> {
        let mut looks = self.looks.lock().unwrap_or_else(PoisonError::into_inner);
        let looks = &mut *looks;
        let scanned = crate::now();
        let logs = self.look_at_logs(looks, scanned);
        let gone = matches!(&logs, Err(error) if is_not_found(error));
        let listed = logs.is_ok();
        let mut problem = logs.err();
        if gone && self.known().scanned.is_none() {
            return Err(problem.expect("the folder is gone"));
        }
        if problem.is_none() && self.known().away.is_some() {
            // Perhaps only the folder of the history files, which a look doesn't need.
            problem = self.check().err();
        }
        let away =
            problem.as_ref().filter(|error| is_away(error)).map(|error| format!("{error:#}"));
        if let Some(written) = &mut looks.written {
            let done = written.look(&self.settings, &self.report);
            problem = problem.or(done.err());
            self.known().written = written.apps().cloned().collect();
        }
        let mut known = self.known();
        self.pause(&mut known, away);
        if listed {
            known.scanned = Some(scanned);
        }
        self.queue.found(0);
        self.tell(&mut known, problem);
        self.show(&mut known);
        Ok(())
    }

    /// Fails when the storage is away, and not only some of the files.
    fn check(&self) -> Result<()> {
        self.store.entry()?;
        // One of several can be away, and the others go on. One that is gone has nothing to convert.
        let found = at_once(self.logs.iter().collect(), |folder| folder.place.entry());
        match found.iter().any(|(_, found)| matches!(found, Ok(Some(_)))) {
            true => Ok(()),
            false => found.into_iter().try_for_each(|(_, found)| found.map(drop)),
        }
    }

    /// Reports a problem, but not again when it is still there. While the storage is away, each try
    /// can fail in another way.
    fn tell(&self, known: &mut Known, error: Option<Error>) {
        let problem = error.map(|error| {
            let away = is_away(&error);
            let again = if away { ". This is tried again until the storage answers" } else { "" };
            Problem { text: format!("{error:#}{again}"), away }
        });
        if let Some(new) = &problem
            && !known.problem.as_ref().is_some_and(|old| old == new || (old.away && new.away))
        {
            (self.report)(&new.text);
        }
        known.problem = problem;
    }

    /// Nothing is converted while the storage of the logs or of their history files is away.
    fn pause(&self, known: &mut Known, away: Option<String>) {
        self.queue.pause(away.is_some());
        known.away = away;
    }

    fn look_at_logs(&self, looks: &mut Looks, scanned: i64) -> Result<()> {
        // What fails from here on can be because this look doesn't know yet that the log is gone.
        let now = Instant::now();
        for log in self.known().logs.values_mut() {
            if log.again.is_some_and(|again| again <= now) {
                (log.again, log.retry) = (None, true);
            }
        }
        let first = self.known().scanned.is_none();
        let mut look = Look {
            scanned,
            away: None,
            silent: HashSet::new(),
            left: Vec::new(),
            kept: Vec::new(),
        };
        let old = self.old();
        let listed = self.list(looks, &old, first, &mut look.away);
        self.known().all_listed = listed.is_ok() && looks.odd_folders.is_empty();
        let Listed { there, found, unlisted } = listed?;
        let stored = self.new_in_store(&mut looks.stored, first)?;
        if first {
            self.queue.found(found.len());
        }
        {
            let mut known = self.known();
            for (name, log) in known.logs.iter_mut().filter(|(name, _)| !there.contains(*name)) {
                // On S3 a log is renamed by copying it, so an earlier look can have found both.
                if log.log.take().is_some() {
                    look.left.push(name.clone());
                }
                if log.unopened.take().is_some() || log.converted.is_none() {
                    looks.unopened.insert(name.clone());
                }
            }
            known.logs.retain(|_, log| log.log.is_some() || log.converted.is_some());
            for (name, log) in &mut known.logs {
                log.unlisted = unlisted.contains(name);
                if log.unlisted {
                    // That was because of the folder.
                    log.missed = 0;
                }
            }
            self.queue.keep(|name| there.contains(name) && !unlisted.contains(name));
        }

        let (mut files, mut starts, mut changed) = (Vec::new(), Vec::new(), Vec::new());
        for found in found {
            let (is_file, start) = match old.get(&found.name) {
                Some(old) if old.unopened => (true, !old.listed && !unlisted.contains(&found.name)),
                Some(old) if old.converted => {
                    changed.push(Read::Log(found, None));
                    continue;
                }
                Some(_) => (false, true),
                None => (!first || stored.contains(&found.name), true),
            };
            match is_file {
                true => files.push(File::new(found.name.clone(), Some(found), start)),
                false => starts.push(found),
            }
        }
        // Logs that were deleted when their history files were there. Those are all that is left.
        let without = stored.into_iter().chain(looks.unopened.drain());
        let known = self.known();
        let has = |name: &OsString| known.logs.get(name).is_some_and(|log| log.converted.is_some());
        let without: HashSet<_> =
            without.filter(|name| !there.contains(name) && !has(name)).collect();
        drop(known);
        files.extend(without.into_iter().map(|name| File::new(name, None, false)));
        let mut count = files.iter().filter(|file| file.log.is_some()).count() + starts.len();
        let mut take = |reads: Vec<Read>| {
            let mut known = self.known();
            let mut due = Vec::new();
            for read in reads {
                match read {
                    Read::Log(found, before) => {
                        if before.is_some() {
                            count -= 1;
                        }
                        due.extend(self.apply(&mut known, &found, before, &mut look));
                    }
                    Read::Early(file, start) => {
                        // Its history file can have come meanwhile.
                        if let Some(found) = &file.log
                            && !file.done.load(Ordering::Relaxed)
                        {
                            let before = Some(Before::Early(start));
                            self.apply(&mut known, found, before, &mut look);
                        }
                    }
                    Read::Alone(name, opened) => {
                        self.apply_alone(&mut known, (looks, &mut look), name, opened)
                    }
                }
            }
            if first {
                self.queue.found(count);
            }
            self.queue.add(due);
            self.show_after(&mut known, PAUSE);
        };
        if !changed.is_empty() {
            take(changed);
        }
        let gave_up = self.read(&files, starts, take);

        // Also when the server ended before it could remove them.
        for name in look.left {
            let old = take_old(&mut self.known(), &name);
            if let Some((old, new)) = old {
                remove_old(&self.store.join(old), &new);
            }
        }
        self.tell_kept(&look.kept);
        self.clean(looks);
        let mut known = self.known();
        for (name, log) in &mut known.logs {
            let is_lost = log.unopened.is_some_and(|tries| tries >= LOOKS);
            log.lost = is_lost && look.silent.contains(name) && !gave_up && !log.remade;
        }
        // Also those that failed before, and those of which a conversion missed the change.
        self.queue.add(known.logs.iter().filter_map(|(name, log)| log.due(name)).collect());
        let unopened = known.logs.values().filter(|log| log.unopened.is_some()).count();
        drop(known);
        let unopened = unopened + looks.unopened.len();
        looks.lacking = if unopened > 0 { looks.lacking + 1 } else { 0 };
        // Else only these could not be read, and that is found out again when they are converted.
        if let Some(error) = look.away {
            self.check()?;
            // Once can be because the storage was away for a moment.
            if looks.lacking == 2 {
                (self.report)(&format!(
                    "{unopened} history files can't be opened, and are tried again: {error:#}"
                ));
            }
        }
        Ok(())
    }

    /// What is known about the logs that are there.
    fn old(&self) -> HashMap<OsString, Old> {
        let known = self.known();
        let there = known.logs.iter().filter_map(|(name, one)| {
            let old = Old {
                folder: one.folder,
                log: one.log.clone()?,
                converted: one.converted.is_some(),
                listed: one.converted.is_some() || one.start.is_some(),
                unopened: one.unopened.is_some(),
                unread: one.unread,
                tries: one.unopened.unwrap_or(0) + one.missed,
            };
            Some((name.clone(), old))
        });
        there.collect()
    }

    /// Lists all folders. The error is only for when none of them can be listed.
    fn list(
        &self,
        looks: &mut Looks,
        old: &HashMap<OsString, Old>,
        first: bool,
        away: &mut Option<Error>,
    ) -> Result<Listed> {
        let (mut failed, mut problems) = (Vec::new(), Vec::new());
        // By name. The same name in two folders is of the same attempt, of which Spark shows one too.
        // This is the one that changed last. Of two with the same time it is the one that
        // ended, or else that of the first folder. The flag is for `unlisted`.
        let mut all: HashMap<OsString, (Found, bool)> = HashMap::new();
        let mut add = |found: Found, unlisted| {
            let state = |found: &Found| (found.log.modified, found.log.completed);
            let other = all.get(&found.name).map(|(other, _)| state(other));
            if other.is_none_or(|other| other < state(&found)) {
                all.insert(found.name.clone(), (found, unlisted));
            }
        };
        // What was there before stays while it can't be read.
        let before = |name: &OsString, old: &Old| {
            let (name, folder, log) = (name.clone(), old.folder, old.log.clone());
            Found { name, folder, log }
        };
        for (folder, listed) in at_once(self.logs.iter().collect(), |from| list_one(from, old)) {
            match listed {
                Ok(logs) => {
                    for (name, modified, log) in logs {
                        match log {
                            Ok(log) => {
                                add(Found { name, folder: modified, log: Arc::new(log) }, false)
                            }
                            Err(error) => {
                                if let Some(old) = old.get(&name).filter(|old| folder.has(&old.log))
                                {
                                    add(before(&name, old), false);
                                }
                                problems.push((folder.place.join(&name), name, error));
                            }
                        }
                    }
                }
                Err(error) => {
                    for (name, old) in old.iter().filter(|(_, old)| folder.has(&old.log)) {
                        add(before(name, old), true);
                    }
                    failed.push((folder, error));
                }
            }
        }
        if failed.len() == self.logs.len() {
            // One that gives no answer can still have logs, so the server must not end for the others.
            let at = failed.iter().position(|(_, error)| !is_not_found(error)).unwrap_or(0);
            return Err(failed.swap_remove(at).1);
        }

        let mut told = std::mem::take(&mut looks.odd_folders);
        for (folder, error) in failed {
            let address = OsString::from(&folder.address);
            // Each try can fail in another way while the storage is away.
            let odd = match told.remove(&address) {
                Some((text, true)) if is_away(&error) => (text, true),
                before => self.skip(before, &folder.address, &error, first),
            };
            looks.odd_folders.entry(address).or_insert(odd);
        }
        let mut listed = Listed::default();
        let mut told = std::mem::take(&mut looks.odd);
        let mut rests = std::mem::take(&mut self.known().rests);
        for (path, name, error) in problems {
            let shown = name.to_string_lossy().into_owned();
            // Of one that is no log, a history file still counts, as that of a log that is gone.
            if is_away(&error) {
                listed.there.insert(name);
            }
            let place = path;
            let path = OsString::from(place.to_string());
            let mut before = told.remove(&path);
            let rest = rests.remove(&path).unwrap_or_else(|| delete::Rest::new(place));
            self.known().rests.insert(path.clone(), rest);
            if !is_away(&error) {
                before = Some(self.skip(before, &shown, &error, first));
            } else {
                away.get_or_insert(error);
            }
            if let Some(odd) = before {
                looks.odd.entry(path).or_insert(odd);
            }
        }
        for (name, (found, unlisted)) in all {
            let is_done =
                |old: &Old| *old.log == *found.log && !old.unopened && (!old.unread || unlisted);
            if !old.get(&name).is_some_and(is_done) {
                listed.found.push(found);
            }
            if unlisted {
                listed.unlisted.insert(name.clone());
            }
            listed.there.insert(name);
        }
        // Spark starts with the newest log too. Those without an answer must not keep us from others.
        listed.found.sort_by_cached_key(|found| {
            let tries = old.get(&found.name).map_or(0, |old| old.tries);
            (tries, Reverse(found.log.modified), found.name.clone())
        });
        Ok(listed)
    }

    /// Says once why something is no log, and returns what to keep in `Odd`. `before` is from there.
    fn skip(
        &self,
        before: Option<(String, bool)>,
        shown: &str,
        error: &Error,
        first: bool,
    ) -> (String, bool) {
        let text = format!("skipped {shown}: {error:#}");
        if before.as_ref().is_some_and(|(old, told)| *told && *old == text) {
            return (text, true);
        }
        // Spark may just be making it, so only the second look says so.
        let told = first || before.is_some();
        if told {
            (self.report)(&text);
        }
        (text, told)
    }

    /// A folder with old copies can have very many, so this is one message for all.
    fn tell_kept(&self, kept: &[(OsString, Arc<EventLog>, String)]) {
        let Some((name, log, anyway)) = kept.first() else { return };
        let more = match kept.len() - 1 {
            0 => String::new(),
            more => format!(". The same goes for {more} other logs"),
        };
        (self.report)(&format!(
            "kept the history file of {}, as it is of a later log than {}{anyway}{more}",
            name.to_string_lossy(),
            log.path
        ));
    }

    /// Opens history files and reads the starts of logs, and gives them to `take` as they come. Each
    /// can take half a minute. Returns whether the storage gave no answer for many history files.
    fn read<'a>(
        &self,
        files: &'a [File],
        starts: Vec<Found>,
        mut take: impl FnMut(Vec<Read<'a>>),
    ) -> bool {
        let mut left = files.len() + starts.len();
        // The files can be on different storage.
        let (opens, reads) = (Misses::default(), Misses::default());
        std::thread::scope(|scope| {
            let (send, receive) = channel();
            start_all(scope, starts, &send, |found| {
                let start = self.start(&found.log, &reads);
                Some(Read::Log(found, Some(Before::Start { unopened: None, start })))
            });
            start_all(scope, files.iter().collect(), &send, |file: &File| {
                let opened = opens.count(|| self.open_converted(&self.store.join(&file.name)));
                let Some(found) = file.log.clone() else {
                    return Some(Read::Alone(file.name.clone(), opened.map(Box::new)));
                };
                let before = match opened {
                    Ok(app) => Before::Stored(Box::new(app)),
                    Err(error) => {
                        let start =
                            if file.start { self.start(&found.log, &reads) } else { Ok(None) };
                        // Else it is not there, or has to be made again.
                        let unopened = Some(error).filter(|error| self.can_be_fine(error));
                        Before::Start { unopened, start }
                    }
                };
                file.done.store(true, Ordering::Relaxed);
                Some(Read::Log(found, Some(before)))
            });
            let mut send = Some(send);
            while left > 0 {
                match receive.recv_timeout(SLOW) {
                    Ok(one) => {
                        let part = std::iter::once(one).chain(receive.try_iter().take(PART));
                        let part: Vec<_> = part.collect();
                        left -= part.iter().filter(|one| !matches!(one, Read::Early(..))).count();
                        take(part);
                    }
                    Err(RecvTimeoutError::Timeout) => {
                        let Some(send) = send.take() else { continue };
                        let early = files.iter().filter(|file| file.start).collect();
                        start_all(scope, early, &send, |file: &File| {
                            if file.done.load(Ordering::Relaxed) {
                                return None;
                            }
                            // Who opens the file finds out about a problem.
                            let start = self.start(&file.log.as_ref()?.log, &reads).ok()??;
                            Some(Read::Early(file, start))
                        });
                    }
                    Err(RecvTimeoutError::Disconnected) => return,
                }
            }
        });
        opens.gave_up()
    }

    /// Removes what killed servers left.
    fn clean(&self, looks: &mut Looks) {
        if self.store.local().is_some() && looks.clean_at <= Instant::now() {
            looks.clean_at = Instant::now() + LEFT_OVER;
            at_once(self.stored().unwrap_or_default().into_iter().collect(), |name| {
                if let Some(dir) = self.store.join(name).local() {
                    remove_left_overs(dir);
                }
            });
        }
    }

    /// The names in the folder of the history files that were not there the last time. That is all of
    /// them now and then, as a history file can come long after its folder.
    fn new_in_store(&self, last: &mut Stored, first: bool) -> Result<HashSet<OsString>> {
        let entry = if self.store.local().is_some() { self.store.entry() } else { Ok(None) };
        let listed = entry.map(|entry| entry.map_or(0, |entry| entry.modified));
        let is_old = last.at.is_none_or(|at| at.elapsed() >= LEFT_OVER);
        let listed = match listed {
            Ok(modified) if !is_old && modified == last.modified => return Ok(HashSet::new()),
            Ok(modified) => self.stored().map(|names| (modified, names)),
            Err(error) => Err(error),
        };
        let (modified, names) = match listed {
            // Only the first look needs it.
            Err(_) if !first => return Ok(HashSet::new()),
            listed => listed?,
        };
        let new = names.iter().filter(|name| is_old || !last.names.contains(*name)).cloned();
        let new = new.collect();
        let at = if is_old { Some(Instant::now()) } else { last.at };
        (last.names, last.modified, last.at) = (names, modified, at);
        Ok(new)
    }

    /// The names of the folders with history files.
    fn stored(&self) -> Result<HashSet<OsString>> {
        let there = self.store.entry()?.map(|_| self.store.list()).transpose()?;
        let there = there.unwrap_or_default().into_iter();
        Ok(there.map(|entry| entry.name).collect())
    }

    /// What the start of a log says. The error is only for when the storage gave no answer.
    fn start(&self, log: &EventLog, reads: &Misses) -> Result<Option<Box<App>>> {
        match reads.count(|| caught(|| read_start(log))) {
            Err(error) if is_for_now(&error) => Err(error),
            start => Ok(start.unwrap_or_default().map(Box::new)),
        }
    }

    /// Whether a history file can be fine that could not be opened. On a disk, a new one may help when
    /// we are not allowed to read it.
    fn can_be_fine(&self, error: &Error) -> bool {
        is_for_now(error) || (is_denied(error) && self.store.local().is_none())
    }

    fn apply(
        &self,
        known: &mut Known,
        Found { name, folder, log }: &Found,
        before: Option<Before>,
        look: &mut Look,
    ) -> Option<Due> {
        let entry = known.logs.entry(name.clone()).or_default();
        entry.folder = *folder;
        if entry.log.as_ref() != Some(log) {
            entry.log = Some(log.clone());
            (entry.missed, entry.unusable) = (0, 0);
            entry.retry = true;
            // Then the application may only have started to write it.
            if entry.start.is_none() {
                entry.problem = None;
            }
        }
        let mut start = None;
        match before {
            None => {}
            Some(Before::Stored(app)) => {
                (entry.unopened, entry.lost, entry.remade) = (None, false, false);
                entry.unread = false;
                let of = fits(&app.info, log).then(|| log.clone());
                entry.kept = None;
                entry.converted = Some(Converted::new(*app, of, &self.settings));
                look.left.push(name.clone());
            }
            Some(Before::Early(found)) => {
                // So it is not converted before that is known.
                entry.unopened.get_or_insert(0);
                start = Some(found);
            }
            Some(Before::Start { unopened, start: found }) => {
                match unopened {
                    None => (entry.unopened, entry.lost, entry.remade) = (None, false, false),
                    Some(error) => {
                        entry.unopened = Some(entry.unopened.unwrap_or(0) + tried(&error));
                        if is_away(&error) {
                            look.silent.insert(name.clone());
                        }
                        look.away.get_or_insert(error);
                    }
                }
                // Of a log that is left alone, the start was not tried.
                entry.unread = found.is_err() || (entry.unlisted && entry.start.is_none());
                match found {
                    Ok(found) => start = found,
                    Err(error) => {
                        entry.missed += tried(&error);
                        look.away.get_or_insert(error);
                    }
                }
            }
        }
        // A copy in another folder is the same log. In the same folder more than this can tell changes,
        // as older history files don't have the size.
        if entry.stale()
            && let Some(made) = &mut entry.converted
            && made.of.as_ref().is_none_or(|of| of.path != log.path)
            && fits(&made.app.info, log)
        {
            made.of = Some(log.clone());
        }
        if entry.keep_later()
            && let Some(made) = &entry.converted
        {
            look.kept.push((name.clone(), log.clone(), anyway(&made.app)));
        }
        if entry.converted.is_some() && !entry.stale() {
            self.queue.forget(name);
        }
        if entry.converted.is_none() {
            entry.set_start(start.map(|start| *start), look.scanned);
        }
        if !log.completed
            && entry.stale()
            && let Some(converted) = &mut entry.converted
        {
            Arc::make_mut(&mut converted.info).last_updated = look.scanned;
        }
        entry.due(name)
    }

    /// The same for a history file without a log.
    fn apply_alone(
        &self,
        known: &mut Known,
        (looks, look): (&mut Looks, &mut Look),
        name: OsString,
        opened: Result<Box<OpenApp>>,
    ) {
        match opened {
            Ok(app) => {
                let converted = Some(Converted::new(*app, None, &self.settings));
                known.logs.insert(name.clone(), Log { converted, ..Log::default() });
                look.left.push(name);
            }
            Err(error) if self.can_be_fine(&error) || is_broken(&error) => {
                looks.unopened.insert(name);
                look.away.get_or_insert(error);
            }
            // Not ours, or not there yet.
            Err(error) if is_not_found(&error) => {}
            // Nothing can be done, but it can be all that is left of a job.
            Err(error) => {
                let dir = self.store.join(&name);
                let is_ours = dir.list().unwrap_or_default().iter().any(|file| {
                    let start = || dir.join(&file.name).start(MAGIC.len());
                    is_whole(file) && start().is_ok_and(|start| start == MAGIC)
                });
                if is_ours && looks.stored.told.insert(name.clone()) {
                    (self.report)(&format!("skipped {}: {error:#}", name.to_string_lossy()));
                }
            }
        }
    }

    /// Puts all together and shows it.
    fn show(&self, known: &mut Known) {
        let start = Instant::now();
        // Before the first look is done, any problem holds up all applications.
        let problem = known.problem.as_ref().filter(|_| known.scanned.is_none());
        let away = known.away.as_ref().or(problem.map(|problem| &problem.text)).cloned();
        let mut library = Library {
            folders: Some(self.logs.clone()),
            scanned: known.scanned,
            queue: self.queue.clone(),
            away,
            ..Library::default()
        };
        let mut logs: Vec<_> = known.logs.iter().collect();
        // When two have the same attempt, the last one stays. Files whose log is gone come first, as
        // Spark renames a log at its end.
        logs.sort_by_key(|(name, one)| {
            // A killed run can have left one with the same ID as a later run.
            let alone = one.converted.as_ref().filter(|_| one.log.is_none());
            let alone = alone.map(|made| made.info.log_modified);
            // Of the same age, the finished one.
            let state = one.log.as_ref().map(|log| (Reverse(log.modified), log.completed));
            (one.log.is_some(), state, alone, *name)
        });
        for (name, one) in logs {
            let (info, app) = match (&one.converted, &one.start) {
                (Some(converted), _) => (converted.info.clone(), Some(converted.app.clone())),
                (None, Some(start)) => match &one.problem {
                    Some(problem) => {
                        let key = (start.id.clone(), start.attempt_id.clone());
                        library.problems.insert(key, problem.clone());
                        continue;
                    }
                    None => (start.clone(), None),
                },
                (None, None) => continue,
            };
            let name = Some(name.clone());
            let file = name.clone().filter(|_| app.is_some());
            let mut new = Attempt {
                info,
                app,
                log: one.log.clone(),
                name,
                file,
                stale: one.stale(),
                later: one.later(),
            };
            // Until this log is converted, there can be what was made from it when it had another
            // name.
            if new.app.is_none()
                && let Some(old) = library.find(&new.info.id, new.info.attempt_id.as_deref())
                && old.app.is_some()
            {
                (new.app, new.file, new.stale) = (old.app.clone(), old.file.clone(), true);
            }
            library.add(new);
        }
        for app in &known.written {
            let info = &app.info;
            let mut log = None;
            if let Some(other) = library.find(&info.id, info.attempt_id.as_deref()) {
                let lacks = !info.completed || info.dropped_events > 0 || !info.stopped.is_empty();
                if other.info.completed && lacks {
                    if other.app.is_none() {
                        let app = Some(app.clone());
                        library.add(Attempt { app, stale: true, ..other.clone() });
                    }
                    continue;
                }
                log = other.log.clone();
            }
            let (info, app) = (Arc::new(info.clone()), Some(app.clone()));
            library.add(Attempt {
                info,
                app,
                log,
                name: None,
                file: None,
                stale: false,
                later: None,
            });
        }
        (known.shown, known.took, known.show_at) = (Some(Instant::now()), start.elapsed(), None);
        self.shown.send_replace(Arc::new(library));
    }

    /// Converts logs until the process ends. With `asked`, only those that someone waits for.
    pub fn convert_forever(&self, asked: bool) {
        std::thread::scope(|scope| {
            if !self.shows.swap(true, Ordering::Relaxed) {
                scope.spawn(|| self.show_forever());
            }
            loop {
                let task = self.queue.next(asked);
                if !asked {
                    self.convert(&task);
                    continue;
                }
                // Each has a thread of its own, so that nobody waits for a log that someone else
                // asked for.
                let work = {
                    let task = task.clone();
                    move || {
                        self.convert(&task);
                        while let Some(task) = self.queue.try_next(true) {
                            self.convert(&task);
                        }
                    }
                };
                if std::thread::Builder::new().spawn_scoped(scope, work).is_err() {
                    self.convert(&task);
                }
            }
        })
    }

    /// Shows what changed when this long went by since the last time, or now if it did.
    fn show_after(&self, known: &mut Known, pause: Duration) {
        let at = known.shown.map(|shown| shown + pause);
        match at.filter(|at| *at > Instant::now()) {
            Some(at) => {
                known.show_at = Some(known.show_at.map_or(at, |other| other.min(at)));
                self.to_show.notify_one();
            }
            None => self.show(known),
        }
    }

    /// Shows what someone waits for.
    fn show_soon(&self, known: &mut Known) {
        let pause = (known.took * SHARE).clamp(MOMENT, PAUSE);
        self.show_after(known, pause);
    }

    /// Shows what was left for later.
    fn show_forever(&self) {
        let mut known = self.known();
        loop {
            let left = known.show_at.map(|at| at.saturating_duration_since(Instant::now()));
            known = match left {
                Some(Duration::ZERO) => {
                    self.show(&mut known);
                    known
                }
                Some(left) => {
                    let waited = self.to_show.wait_timeout(known, left);
                    waited.unwrap_or_else(PoisonError::into_inner).0
                }
                None => self.to_show.wait(known).unwrap_or_else(PoisonError::into_inner),
            };
        }
    }

    /// Returns when nothing is left to do now.
    pub fn convert_all(&self) {
        while let Some(task) = self.queue.try_next(false) {
            self.convert(&task);
        }
        self.show(&mut self.known());
    }

    fn convert(&self, task: &Task) {
        let Task { name, log, read, .. } = task;
        let start = Instant::now();
        let done = caught(|| self.convert_one(name, log, read));
        let took = start.elapsed();
        // When the storage is away, the other logs would fail too.
        let away = match &done {
            Err(error) if is_away(error) => self.check().err(),
            _ => None,
        };
        // That says nothing about this log.
        let is_long = took > LONG && away.is_none();
        let rest = if is_long { took * REST } else { Duration::ZERO };
        let mut guard = self.known();
        let known = &mut *guard;
        match done {
            Ok((app, made)) => {
                let shown = name.to_string_lossy();
                let kept = matches!(made, Made::Kept(_)).then(|| log.clone());
                match made {
                    Made::New(None) | Made::Kept(None) => {}
                    Made::New(Some(stopped)) => {
                        (self.report)(&format!("the rest of {shown} was not read: {stopped}"));
                    }
                    Made::Kept(Some(why)) => {
                        (self.report)(&format!("kept the history file of {shown}, as {why}"));
                    }
                }
                // Another server can have put another one in its place. Then this log is converted again.
                let of = fits(&app.info, log).then(|| log.clone());
                let converted = Converted { took, ..Converted::new(app, of, &self.settings) };
                let entry = known.logs.entry(name.clone()).or_default();
                *entry = Log {
                    log: entry.log.take(),
                    folder: entry.folder,
                    unlisted: entry.unlisted,
                    converted: Some(converted),
                    kept,
                    ..Log::default()
                };
                // Then there may be room for the others too.
                if std::mem::take(&mut known.resting) {
                    let rests = |log: &&mut Log| log.again.is_some() && log.failures > QUICK;
                    for log in known.logs.values_mut().filter(rests) {
                        log.again = Some(Instant::now());
                    }
                }
            }
            Err(error) => {
                if let Some(entry) = known.logs.get_mut(name) {
                    let unopened = error.downcast_ref::<Unopened>();
                    let is_made = unopened.is_some_and(|unopened| unopened.new);
                    if unopened.is_some() {
                        // Then only that file is tried again.
                        (entry.unopened, entry.problem) = (Some(1), None);
                    }
                    if entry.unopened.is_some() {
                        (entry.lost, entry.remade) = (false, entry.remade || is_made);
                    }
                    if unopened.is_none() && entry.log.as_ref() == Some(log) {
                        self.failed(entry, name, log, &error, away.is_some());
                    }
                    // Also when it grew meanwhile, as that would fail again too.
                    if unopened.is_none()
                        && (entry.again.is_some() || (is_long && can_pass(&error)))
                    {
                        entry.failures += u32::from(!is_for_now(&error) && !is_not_found(&error));
                        known.resting |= entry.failures > QUICK;
                        let rest = rest.max(rest_after(entry.failures));
                        entry.again = Some(Instant::now() + rest);
                    }
                }
            }
        }
        if let Some(error) = away {
            self.pause(known, Some(format!("{error:#}")));
            self.tell(known, Some(error));
        }
        let asked = self.queue.finish(name);
        match asked {
            _ if self.queue.is_empty() => self.show(known),
            true => self.show_soon(known),
            false => self.show_after(known, PAUSE),
        }
        let old = take_old(known, name);
        drop(guard);
        if let Some((old, new)) = old {
            remove_old(&self.store.join(old), &new);
        }
    }

    fn failed(&self, entry: &mut Log, name: &OsStr, log: &EventLog, error: &Error, away: bool) {
        let shown = name.to_string_lossy();
        if error.is::<Unusable>() && entry.unusable + 1 < TRIES {
            entry.unusable += 1;
            entry.again = Some(Instant::now());
            return;
        }
        entry.again = can_pass(error).then(Instant::now);
        // The look has said why.
        if entry.unlisted {
            return;
        }
        // Once can be because the storage was away for a moment, or because Spark renamed the log. Then
        // the next look finds out.
        if is_for_now(error) || is_not_found(error) {
            entry.missed += 1;
            if !away && entry.missed > 1 && entry.told.is_none() {
                let text = format!("{shown} can't be read, and is tried again: {error:#}");
                (self.report)(&text);
                entry.told = Some(text);
            }
            return;
        }
        (entry.problem, entry.retry) = (Some(format!("{error:#}")), false);
        // The application may only have started to write it.
        let has_started = log.completed || entry.start.is_some() || entry.converted.is_some();
        let text = Some(format!("skipped {shown}: {error:#}"));
        // A log that grows fails each time in the same way.
        if has_started && entry.told != text {
            (self.report)(text.as_deref().unwrap_or_default());
            entry.told = text;
        }
    }

    /// Returns the history file that is there afterwards. A good one is never replaced by one with less
    /// of the same run, as it can be all that is left of a log. For a new run with the same ID, Spark
    /// writes over the old log, and shows the new one. So does this, unless we deleted the old log.
    fn convert_one(
        &self,
        name: &OsStr,
        log: &EventLog,
        read: &Arc<AtomicU64>,
    ) -> Result<(OpenApp, Made)> {
        read.store(0, Ordering::Relaxed);
        let dir = self.store.join(name);
        // When the log has changed since the last look, this is not about the log that is there now.
        let kept = |why: String| Made::Kept(log.is_unchanged().unwrap_or(false).then_some(why));
        // Another server can have made it since the last look, and someone can have deleted it.
        let before = match self.open_converted(&dir) {
            // From another server, which may delete the log now. Then this file is all there is, so it is
            // not replaced, not even by the same from a server with other limits.
            Ok(before) if fits(&before.info, log) => return Ok((before, Made::New(None))),
            Ok(before) => match must_stay(&before, log) {
                Some(why) => return Ok((before, kept(why))),
                None => Some(before),
            },
            Err(error) => {
                let is_lost = self.known().logs.get(name).is_some_and(|one| one.lost);
                if self.can_be_fine(&error) && !is_lost {
                    return Err(error.context(Unopened { new: false }));
                }
                None
            }
        };
        let check = |new: &App, has: &mut dyn FnMut() -> Result<Has>| {
            // Another server can have been faster than this one.
            let now = self.open_converted(&dir).ok();
            let Some(now) = now.as_ref().or(before.as_ref()) else { return Ok(()) };
            let stays = fits(&now.info, log) || must_stay(now, log).is_some();
            ensure!(!stays, Less("is older"));
            ensure!(!lacks_end(new, &now.info), Less("lacks the end of the application"));
            let lacks_some = same_run(new, &now.info)
                && has_end(&now.info)
                && has()?.lacks_some_of(&Has::of(&now.reader)?);
            ensure!(!lacks_some, Less("lacks jobs, stages or tasks that this file has"));
            Ok(())
        };
        let made = match dir.local() {
            // The folder is new when the log could never be converted. This keeps one with files.
            Some(dir) => convert_checked(log, dir, &self.limits, read, check).inspect_err(|_| {
                let _ = std::fs::remove_dir(dir);
            }),
            None => self.temp().and_then(|temp| {
                let stats = convert_checked(log, temp.path(), &self.limits, read, check)?;
                dir.join(FILE_NAME).put(&temp.path().join(FILE_NAME))?;
                Ok(stats)
            }),
        };
        let stats = match made {
            Err(error) => {
                let Some(Less(why)) = error.downcast_ref() else { return Err(error) };
                let now = self.open_converted(&dir)?;
                if fits(&now.info, log) {
                    return Ok((now, Made::New(None)));
                }
                let why = must_stay(&now, log)
                    .unwrap_or_else(|| format!("{} {why}{}", log.path, anyway(&now)));
                return Ok((now, kept(why)));
            }
            Ok(stats) => stats,
        };
        match self.open_converted(&dir) {
            Err(error) if self.can_be_fine(&error) => Err(error.context(Unopened { new: true })),
            Err(error) => Err(error.context(Unusable)),
            Ok(app) => Ok(match must_stay(&app, log).filter(|_| !fits(&app.info, log)) {
                Some(why) => (app, kept(why)),
                None => (app, Made::New(stats.stopped)),
            }),
        }
    }

    /// All of these are in one folder, so that `stop` can remove them.
    fn temp(&self) -> Result<TempDir> {
        let mut all = self.temp.lock().unwrap_or_else(PoisonError::into_inner);
        let all = match &mut *all {
            Some(all) => all,
            none => none.insert(tempfile::Builder::new().prefix("shs-").tempdir()?),
        };
        Ok(tempfile::tempdir_in(all.path())?)
    }

    /// Removes the temporary files. The process should end after that.
    pub fn stop(&self) {
        self.temp.lock().unwrap_or_else(PoisonError::into_inner).take();
    }

    /// Waits until this attempt has a history file, and converts its log before the others. When the
    /// log only grew, this converts it again, and doesn't wait long. Gives up after `patience`, when
    /// the log can't be converted, and when the storage is away or doesn't give the history file.
    pub async fn ready(&self, id: &str, attempt: Option<&str>, patience: Duration) -> Arc<Library> {
        let start = Instant::now();
        let mut shown = self.shown.subscribe();
        loop {
            let library = shown.borrow_and_update().clone();
            let Some(found) = library.find(id, attempt) else { return library };
            let (Some(name), Some(log)) = (&found.name, &found.log) else { return library };
            let patience = match &found.app {
                Some(_) if !found.stale || log.size > SMALL => Duration::ZERO,
                Some(_) => patience.min(PATIENCE),
                None => patience,
            };
            let is_closed = found.app.is_none() && found.later == Some(Later::File);
            if library.away.is_some() || is_closed || (found.app.is_some() && !found.stale) {
                return library;
            }
            if !self.ask(name) && found.app.is_some() {
                return self.library();
            }
            let left = patience.saturating_sub(start.elapsed());
            if left.is_zero() || tokio::time::timeout(left, shown.changed()).await.is_err() {
                return self.library();
            }
        }
    }

    /// Puts a log before the others, or shows it soon when it is converted by now. Returns false when
    /// neither can be before the next look.
    fn ask(&self, name: &OsStr) -> bool {
        // A conversion also ends under this lock, so none can end in between.
        let mut known = self.known();
        if let Some(one) = known.logs.get(name)
            && let Some(log) = &one.log
            && one.is_free()
            && one.has_rested(log)
        {
            self.queue.ask(name, log);
            return true;
        }
        // When nothing changed since the last time, the caller has an older `Library`.
        let is_done =
            known.logs.get(name).is_some_and(|one| one.converted.is_some() && !one.stale());
        if is_done && known.show_at.is_some() {
            self.show_soon(&mut known);
        }
        is_done
    }

    /// After an error with `used`, returns whether there is something else by now. The file can have
    /// been replaced, by us or by another server, or was deleted.
    pub fn renew(&self, used: &Library, id: &str, attempt: Option<&str>) -> bool {
        let find = |library: &Library| library.find(id, attempt).cloned();
        let Some(Attempt { app: Some(used), file, .. }) = find(used) else { return false };
        let now = find(&self.library());
        if !now.and_then(|now| now.app).is_some_and(|now| Arc::ptr_eq(&now, &used)) {
            return true;
        }
        // All of it is only read when the file is the same and there is another one.
        let is_new = file.is_some_and(|name| {
            let dir = self.store.join(&name);
            self.reopen(&name, &used, self.open_converted(&dir))
                || self.reopen(&name, &used, self.opened(caught(|| OpenApp::open_checked(&dir))))
        });
        if is_new {
            self.show(&mut self.known());
        }
        is_new
    }

    fn open_converted(&self, dir: &Place) -> Result<OpenApp> {
        self.opened(caught(|| OpenApp::open(dir)))
    }

    /// Says once when the file is there in place of a damaged one.
    fn opened(&self, app: Result<OpenApp>) -> Result<OpenApp> {
        let mut app = app?;
        app.reader.advice = ADVICE;
        if let Some((damaged, error)) = &app.reader.instead_of {
            let mut told = self.damaged.lock().unwrap_or_else(PoisonError::into_inner);
            if told.insert(damaged.to_string()) {
                (self.report)(&format!("{} counts now, as {error:#}", app.reader.path()));
            }
        }
        Ok(app)
    }

    /// Takes what is there now in place of `used`. Returns false when that is the same.
    fn reopen(&self, name: &OsStr, used: &Arc<OpenApp>, opened: Result<OpenApp>) -> bool {
        let mut known = self.known();
        // The log was renamed, and what was made from its new name may not be shown yet.
        let Some(one) = known.logs.get_mut(name) else { return true };
        // A conversion can have ended meanwhile.
        if !one.converted.as_ref().is_some_and(|now| Arc::ptr_eq(&now.app, used)) {
            return true;
        }
        let is_same = |app: &OpenApp| {
            let is_there = app.reader.path() == used.reader.path();
            is_there && app.info == used.info && app.reader.is_same(&used.reader)
        };
        match opened {
            // Another server can have made the same from a log that grew while it was read.
            Ok(app) if is_same(&app) => return false,
            Ok(app) => {
                let of = one.log.clone().filter(|log| fits(&app.info, log));
                one.kept = None;
                one.converted = Some(Converted::new(app, of, &self.settings));
                // Mostly another server has seen the log grow before us, so there is nothing to tell.
                one.keep_later();
            }
            // It is there, and only can't be read now.
            Err(error) if !is_lost(&error) => return false,
            Err(_) => {
                let start = one.converted.take().map(|converted| converted.info);
                one.start = start;
            }
        }
        self.queue.add(one.due(name).into_iter().collect());
        if one.log.is_none() && one.converted.is_none() {
            known.logs.remove(name);
        }
        true
    }
}

/// For the error of a new history file that can't be opened.
#[derive(Debug)]
struct Unusable;

impl std::fmt::Display for Unusable {
    fn fmt(&self, out: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(out, "the new history file can't be used")
    }
}

/// For the error of one that is there, while the storage gives no answer for it.
#[derive(Debug)]
struct Unopened {
    /// Whether it was just made. Else it is the one from before, which may have more than a new one.
    new: bool,
}

impl std::fmt::Display for Unopened {
    fn fmt(&self, out: &mut std::fmt::Formatter) -> std::fmt::Result {
        let new = if self.new { "new " } else { "" };
        write!(out, "the {new}history file can't be opened now")
    }
}

/// For the error of a log that has less than its history file.
#[derive(Debug)]
struct Less(&'static str);

impl std::fmt::Display for Less {
    fn fmt(&self, out: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(out, "the log {}", self.0)
    }
}

/// What came of a conversion.
enum Made {
    /// With why the rest of the log was not read, if that is so.
    New(Option<String>),
    /// The history file from before stays, with the reason if it is worth telling.
    Kept(Option<String>),
}

/// How many tries this error is of.
fn tried(error: &Error) -> usize {
    usize::from(!error.is::<Untried>())
}

/// The logs in a folder, with the time when a log's own folder changed.
fn list_one(
    from: &Folder,
    old: &HashMap<OsString, Old>,
) -> Result<Vec<(OsString, i64, Result<EventLog>)>> {
    let mut all = Vec::new();
    let logs = &from.place;
    // Spark skips hidden files too.
    let hidden = |name: &OsStr| name.to_string_lossy().starts_with(['.', '_']);
    let rolling = |name: &OsStr| name.to_string_lossy().starts_with("eventlog_v2_");
    let entries: Vec<Entry> = logs.list()?;
    let mut folders = false;
    for entry in entries {
        if entry.folder {
            folders |= rolling(&entry.name);
        } else if !hidden(&entry.name) {
            let log = EventLog::file(logs.join(&entry.name), &entry);
            all.push((entry.name, 0, Ok(log)));
        }
    }
    if folders {
        let is_known = |folder: &Entry| {
            old.get(&folder.name).is_some_and(|old| {
                old.log.completed && old.folder == folder.modified && from.has(&old.log)
            }) || !rolling(&folder.name)
        };
        for (folder, files) in logs.folders(&is_known)? {
            if !rolling(&folder.name) {
                continue;
            }
            let log = match files {
                Ok(None) => match old.get(&folder.name) {
                    Some(old) => Ok((*old.log).clone()),
                    None => continue,
                },
                Ok(Some(files)) => EventLog::folder(logs.join(&folder.name), files),
                Err(error) => Err(error),
            };
            all.push((folder.name, folder.modified, log));
        }
    }
    Ok(all)
}

fn rest_after(failures: u32) -> Duration {
    let Some(doubled) = failures.checked_sub(QUICK + 1) else { return Duration::ZERO };
    (FIRST_REST * (1 << doubled.min(10))).min(LONGEST_REST)
}

/// Whether the storage didn't answer, or the server had no more open files or memory. The next look
/// finds out more.
fn is_for_now(error: &Error) -> bool {
    is_away(error) || is_short(error)
}

/// Whether the same log can be converted later: when the storage is back, someone made room for the
/// history files, or allowed us to read the log.
fn can_pass(error: &Error) -> bool {
    use std::io::ErrorKind::{QuotaExceeded, ReadOnlyFilesystem, StorageFull};
    let mut causes = error.chain().filter_map(|cause| cause.downcast_ref::<std::io::Error>());
    let passes = [QuotaExceeded, ReadOnlyFilesystem, StorageFull];
    let can_change = is_for_now(error) || is_not_found(error) || is_denied(error);
    can_change || causes.any(|cause| passes.contains(&cause.kind()))
}

/// Whether the history file was made from this state of the log.
fn fits(info: &App, log: &EventLog) -> bool {
    (info.log_modified, info.log_completed) == (log.modified, log.completed)
        // Older files don't have the size.
        && [0, log.size as i64].contains(&info.log_size)
}

/// Whether the history file was made from a later state than this. A log that ended has more than one
/// that ran, and its time can be older when it was compacted.
fn is_later(info: &App, log: &EventLog) -> bool {
    let is_later = (info.log_modified, info.log_completed) > (log.modified, log.completed);
    is_later && (info.log_completed || !log.completed)
}

/// Why no other history file may take the place of this one, whatever is in this log.
fn must_stay(before: &OpenApp, log: &EventLog) -> Option<String> {
    let (path, anyway) = (&log.path, anyway(before));
    if before.reader.is_kept() || before.reader.instead_of.is_some() {
        return Some(format!(
            "it can be all that is left of a deleted log. {path} is another one, or another state of it, \
             so it is not converted and not deleted{anyway}"
        ));
    }
    is_later(&before.info, log).then(|| format!("it is of a later log than {path}{anyway}"))
}

/// What to do about a history file that stays although there is another log.
fn anyway(app: &OpenApp) -> String {
    let damaged = app.reader.instead_of.as_ref().map(|(damaged, _)| damaged);
    let file = damaged.cloned().unwrap_or_else(|| app.reader.path());
    format!(". Move {file} to another place to convert that log anyway")
}

/// Whether `new` lacks the end of the application, and `before` has it. That happens with a copy of a
/// log that is cut off, or that was made while the application ran.
fn lacks_end(new: &App, before: &App) -> bool {
    same_run(new, before) && has_end(before) && !has_end(new)
}

fn has_end(app: &App) -> bool {
    (app.completed && !app.end_not_replayed) || app.unlisted_end_time.is_some()
}

/// A client can give the same ID to each of its runs, and two clusters can start one in the same second.
fn same_run(one: &App, other: &App) -> bool {
    let run = |app: &App| (app.id.clone(), app.attempt_id.clone(), app.start_time);
    run(one) == run(other)
}

/// Spark takes the end off a log's name when the application ends. Forgets the history file of the
/// log with its old name when there is one for the new name, and returns both.
fn take_old(known: &mut Known, name: &OsStr) -> Option<(OsString, Arc<OpenApp>)> {
    let name = name.as_bytes();
    let new = name.strip_suffix(IN_PROGRESS.as_bytes()).unwrap_or(name);
    let new = OsStr::from_bytes(new).to_owned();
    let mut old = new.clone();
    old.push(IN_PROGRESS);
    let new = known.logs.get(&new)?.converted.as_ref()?.app.clone();
    let left = known.logs.get(&old)?;
    // Spark can leave both, and then each has its history file.
    let is_done =
        |left: &OpenApp| same_run(&left.info, &new.info) && !lacks_end(&new.info, &left.info);
    if left.log.is_some() || !left.converted.as_ref().is_some_and(|left| is_done(&left.app)) {
        return None;
    }
    known.logs.remove(&old);
    Some((old, new))
}

/// Removes the history file that was made before the application ended. A file that is not of the same
/// run is not ours, so it stays. So does one with more, and a folder with other files.
fn remove_old(dir: &Place, app: &OpenApp) {
    let has_less = |old: &OpenApp| {
        let (new, old) = (Has::of(&app.reader)?, Has::of(&old.reader)?);
        Ok::<_, Error>(new.lacks_some_of(&old))
    };
    if let Ok(old) = OpenApp::open(dir)
        && same_run(&old.info, &app.info)
        && !(has_end(&old.info) && has_less(&old).unwrap_or(true))
        && dir.join(FILE_NAME).remove().is_ok()
    {
        let _ = dir.remove();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A server that is killed again and again must not fill the disk of the others.
    #[test]
    fn what_was_left_a_moment_ago_goes_later() {
        let dir = tempfile::tempdir().unwrap();
        let (logs, store) = (dir.path().join("logs"), dir.path().join("store"));
        std::fs::create_dir(&logs).unwrap();
        std::fs::create_dir_all(store.join("app")).unwrap();
        let left = store.join("app/app.shs.0123456789abcdef.tmp");
        std::fs::write(&left, "half").unwrap();
        let (limits, settings) = (Limits::default(), Settings::default());
        let keeper = Keeper::new(
            Folders::one((&logs).into()).unwrap(),
            (&store).into(),
            None,
            &limits,
            settings,
            |_| {},
        );
        let keeper = keeper.unwrap();
        keeper.look().unwrap();
        let file = std::fs::File::options().append(true).open(&left).unwrap();
        file.set_modified(std::time::SystemTime::now() - 2 * LEFT_OVER).unwrap();
        // Not each look goes through all folders.
        keeper.look().unwrap();
        assert!(left.exists());
        let mut looks = keeper.looks.lock().unwrap();
        assert!(looks.clean_at <= Instant::now() + LEFT_OVER);
        looks.clean_at = Instant::now();
        drop(looks);
        keeper.look().unwrap();
        assert!(!store.join("app").exists());
    }
}
