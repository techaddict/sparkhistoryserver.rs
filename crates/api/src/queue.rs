//! The event logs that wait for their conversion, and those that are converted now.
use shs_replay::log::EventLog;
use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap};
use std::ffi::{OsStr, OsString};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

/// How many logs are converted at once at most. A large one takes about 130 MB of memory, and can use
/// several cores.
const MOST: usize = 8;

/// A log to convert.
#[derive(Clone)]
pub struct Task {
    pub name: OsString,
    pub log: Arc<EventLog>,
    /// When someone asked for it, counted from 1.
    asked: Option<u64>,
    /// Whether the storage gave no answer the last time.
    tried: bool,
    /// How many bytes of the log's files were read.
    pub read: Arc<AtomicU64>,
}

/// How far a log is.
#[derive(Debug, PartialEq)]
pub enum Position {
    /// So many others come first.
    Waits(usize),
    /// So many bytes of all were read.
    Runs(u64, u64),
}

#[derive(Default)]
pub struct Queue {
    tasks: Mutex<Tasks>,
    changed: Condvar,
}

#[derive(Default)]
struct Tasks {
    /// There can be very many, so nothing that a request does may look at all of them.
    waiting: BTreeMap<Place, Task>,
    /// Where each log is in `waiting`.
    places: HashMap<OsString, Place>,
    running: Vec<Task>,
    asked: u64,
    /// While the storage is away.
    paused: bool,
    /// How many logs a look has found that are not in `waiting` yet.
    found: usize,
}

/// Those that someone asked for are first, then the logs of applications that have ended, and of them
/// the newest. What failed before must not keep us from the others.
type Place = (u64, bool, bool, Reverse<i64>, OsString);

impl Task {
    fn place(&self) -> Place {
        let asked = self.asked.unwrap_or(u64::MAX);
        let log = &self.log;
        (asked, self.tried, !log.completed, Reverse(log.modified), self.name.clone())
    }
}

impl Tasks {
    fn next(&mut self, asked: bool) -> Option<Task> {
        if self.paused || self.running.len() >= MOST {
            return None;
        }
        // One that changed while it is converted waits until that is done.
        let is_free = |task: &&Task| !self.running.iter().any(|running| running.name == task.name);
        let mut first = self.waiting.values().take_while(|task| !asked || task.asked.is_some());
        let task = first.find(is_free)?.clone();
        self.take(&task.name);
        self.running.push(task.clone());
        Some(task)
    }

    fn put(&mut self, task: Task) {
        let place = task.place();
        self.places.insert(task.name.clone(), place.clone());
        self.waiting.insert(place, task);
    }

    fn take(&mut self, name: &OsStr) -> Option<Task> {
        self.waiting.remove(&self.places.remove(name)?)
    }

    fn add(&mut self, name: OsString, log: Arc<EventLog>, tried: bool) {
        if self.running.iter().any(|task| task.name == name && task.log == log) {
            return;
        }
        let task = match self.take(&name) {
            Some(task) => Task { log, tried, ..task },
            None => Task { name, log, asked: None, tried, read: Arc::default() },
        };
        self.put(task);
    }
}

impl Queue {
    fn lock(&self) -> MutexGuard<'_, Tasks> {
        self.tasks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds these logs, or puts the new state of a log in place of the one that waits. The flag says
    /// whether the storage gave no answer for it the last time.
    pub fn add(&self, logs: Vec<(OsString, Arc<EventLog>, bool)>) {
        let mut tasks = self.lock();
        for (name, log, tried) in logs {
            tasks.add(name, log, tried);
        }
        self.changed.notify_all();
    }

    /// Puts a log before all that nobody asked for.
    pub fn ask(&self, name: &OsStr, log: &Arc<EventLog>) {
        let mut tasks = self.lock();
        let tasks = &mut *tasks;
        let mut asked = tasks.asked;
        let is_running = tasks.running.iter().any(|task| task.name == name);
        if !is_running && !tasks.places.contains_key(name) {
            tasks.add(name.to_owned(), log.clone(), false);
        }
        // Everyone who waits asks again after each change, and there can be very many.
        if let Some(task) = tasks.running.iter_mut().find(|task| task.name == name)
            && task.asked.is_none()
        {
            asked += 1;
            task.asked = Some(asked);
        }
        if tasks.places.get(name).is_some_and(|(asked, ..)| *asked == u64::MAX)
            && let Some(task) = tasks.take(name)
        {
            asked += 1;
            tasks.put(Task { asked: Some(asked), ..task });
            self.changed.notify_all();
        }
        tasks.asked = asked;
    }

    /// Takes out a log that needs no conversion after all.
    pub fn forget(&self, name: &OsStr) {
        self.lock().take(name);
    }

    /// Takes out what is waiting and not in `there`, as those logs are gone.
    pub fn keep(&self, there: impl Fn(&OsStr) -> bool) {
        let mut tasks = self.lock();
        tasks.waiting.retain(|_, task| there(&task.name));
        tasks.places.retain(|name, _| there(name));
    }

    /// Waits for a log to convert, with `asked` for one that someone asked for. `finish` must follow.
    pub fn next(&self, asked: bool) -> Task {
        let mut tasks = self.lock();
        loop {
            if let Some(task) = tasks.next(asked) {
                return task;
            }
            tasks = self.changed.wait(tasks).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// The same, without waiting.
    pub fn try_next(&self, asked: bool) -> Option<Task> {
        self.lock().next(asked)
    }

    /// Returns whether someone asked for the log.
    pub fn finish(&self, name: &OsStr) -> bool {
        let mut tasks = self.lock();
        let at = tasks.running.iter().position(|task| task.name == name);
        let asked = at.is_some_and(|at| tasks.running.swap_remove(at).asked.is_some());
        self.changed.notify_all();
        asked
    }

    pub fn pause(&self, paused: bool) {
        self.lock().paused = paused;
        self.changed.notify_all();
    }

    /// Tells how many logs a look has found and not added yet.
    pub fn found(&self, count: usize) {
        self.lock().found = count;
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// With those that a look has found and not added yet.
    pub fn len(&self) -> usize {
        let tasks = self.lock();
        tasks.found + tasks.waiting.len() + tasks.running.len()
    }

    /// `None` when the log neither waits nor is converted.
    pub fn position(&self, name: &OsStr) -> Option<Position> {
        let tasks = self.lock();
        if let Some(task) = tasks.running.iter().find(|task| task.name == name) {
            let read = task.read.load(Ordering::Relaxed);
            return Some(Position::Runs(read.min(task.log.size), task.log.size));
        }
        // Mostly someone asked for it, and then few come before it.
        let place = tasks.places.get(name)?;
        Some(Position::Waits(tasks.waiting.range(..place).count()))
    }
}
