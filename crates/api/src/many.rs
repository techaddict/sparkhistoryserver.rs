//! The same work for many files at once. On S3 and HDFS it is mostly waiting.
use anyhow::{Error, Result};
use shs_format::place::is_away;
use std::fmt;
use std::io::ErrorKind;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::Scope;

const AT_ONCE: usize = 32;

/// Does the same with each item, for many of them at once, and gives them back in their order.
pub fn at_once<T: Send, R: Send>(items: Vec<T>, work: impl Fn(&T) -> R + Sync) -> Vec<(T, R)> {
    let mut done: Vec<_> = std::thread::scope(|scope| {
        let (send, receive) = channel();
        start_all(scope, items.into_iter().enumerate().collect(), &send, |(at, item)| {
            let result = work(&item);
            Some((at, (item, result)))
        });
        drop(send);
        receive.iter().collect()
    });
    done.sort_unstable_by_key(|(at, _)| *at);
    done.into_iter().map(|(_, both)| both).collect()
}

/// The same, but sends the results as they come. Those of `None` are left out.
pub fn start_all<'scope, T: Send + 'scope, R: Send + 'scope>(
    scope: &'scope Scope<'scope, '_>,
    items: Vec<T>,
    send: &Sender<R>,
    work: impl Fn(T) -> Option<R> + Send + Sync + 'scope,
) {
    let workers = items.len().min(AT_ONCE);
    let shared = Arc::new((Mutex::new(items.into_iter()), work));
    for _ in 0..workers {
        let (shared, send) = (shared.clone(), send.clone());
        scope.spawn(move || {
            loop {
                let next = shared.0.lock().unwrap_or_else(PoisonError::into_inner).next();
                let Some(item) = next else { return };
                if let Some(result) = shared.1(item) {
                    let _ = send.send(result);
                }
            }
        });
    }
}

/// Counts tries in a row to which the storage gave no answer. Each can take half a minute, so after
/// some of them the others fail at once.
#[derive(Default)]
pub struct Misses(AtomicUsize);

/// For the error of a file that was not tried, so this says nothing about it.
#[derive(Debug)]
pub struct Untried;

impl fmt::Display for Untried {
    fn fmt(&self, out: &mut fmt::Formatter) -> fmt::Result {
        write!(out, "the storage gave no answer for several files, so others wait")
    }
}

impl Misses {
    /// Whether so many had no answer that this is about the storage and not about single files.
    pub fn gave_up(&self) -> bool {
        self.0.load(Ordering::Relaxed) >= AT_ONCE
    }

    pub fn count<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        if self.gave_up() {
            let error = Error::from(std::io::Error::from(ErrorKind::TimedOut));
            return Err(error.context(Untried));
        }
        let result = work();
        if result.as_ref().is_err_and(is_away) {
            self.0.fetch_add(1, Ordering::Relaxed);
        } else {
            // Those that were still on their way change nothing any more.
            let start_over = |count| (count < AT_ONCE).then_some(0);
            let _ = self.0.fetch_update(Ordering::Relaxed, Ordering::Relaxed, start_over);
        }
        result
    }
}
