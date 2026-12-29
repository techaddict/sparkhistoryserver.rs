//! The event logs that wait for their conversion, and those that are converted now.
use shs_replay::log::EventLog;
use std::cmp::Reverse;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::ffi::{OsStr, OsString};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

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
    waiting: Vec<Task>,
    running: Vec<Task>,
    asked: u64,
    /// While the storage is away.
    paused: bool,
    /// How many logs a look has found that are not in `waiting` yet.
    found: usize,
}

impl Tasks {
    /// Those that someone asked for are first, then the logs of applications that have ended, and of
    /// them the newest. What failed before must not keep us from the others.
    fn sort(&mut self) {
        self.waiting.sort_by_cached_key(|task| {
            let asked = task.asked.unwrap_or(u64::MAX);
            let log = &task.log;
            (asked, task.tried, !log.completed, Reverse(log.modified), task.name.clone())
        });
    }

    fn next(&mut self, asked: bool) -> Option<Task> {
        // One that changed while it is converted waits until that is done.
        let free = |task: &Task| {
            !self.running.iter().any(|running| running.name == task.name)
                && (!asked || task.asked.is_some())
        };
        let at = self.waiting.iter().position(free).filter(|_| !self.paused)?;
        let task = self.waiting.remove(at);
        self.running.push(task.clone());
        Some(task)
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
        // Each look adds all that still wait, which can be very many.
        let names = tasks.waiting.iter().enumerate();
        let mut places: HashMap<_, _> = names.map(|(at, task)| (task.name.clone(), at)).collect();
        for (name, log, tried) in logs {
            let same = |task: &Task| task.name == name && task.log == log;
            if tasks.running.iter().any(same) {
                continue;
            }
            match places.entry(name.clone()) {
                Entry::Occupied(at) => {
                    let task = &mut tasks.waiting[*at.get()];
                    (task.log, task.tried) = (log, tried);
                }
                Entry::Vacant(place) => {
                    place.insert(tasks.waiting.len());
                    let read = Arc::default();
                    tasks.waiting.push(Task { name, log, asked: None, tried, read });
                }
            }
        }
        tasks.sort();
        self.changed.notify_all();
    }

    /// Puts a log before all that nobody asked for.
    pub fn ask(&self, name: &OsStr, log: &Arc<EventLog>) {
        if self.position(name).is_none() {
            self.add(vec![(name.to_owned(), log.clone(), false)]);
        }
        let mut tasks = self.lock();
        let tasks = &mut *tasks;
        let all = tasks.running.iter_mut().chain(&mut tasks.waiting);
        let before = tasks.asked;
        for task in all.filter(|task| task.name == name && task.asked.is_none()) {
            tasks.asked += 1;
            task.asked = Some(tasks.asked);
        }
        // Everyone who waits asks again after each change, and there can be very many.
        if tasks.asked > before {
            tasks.sort();
            self.changed.notify_all();
        }
    }

    /// Takes out what is waiting and not in `there`, as those logs are gone.
    pub fn keep(&self, there: impl Fn(&OsStr) -> bool) {
        self.lock().waiting.retain(|task| there(&task.name));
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
        tasks.waiting.iter().position(|task| task.name == name).map(Position::Waits)
    }
}
