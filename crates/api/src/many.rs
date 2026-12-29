//! The same work for many files at once. On S3 and HDFS it is mostly waiting.
use anyhow::{Error, Result};
use shs_format::place::is_away;
use std::fmt;
use std::io::ErrorKind;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};

const AT_ONCE: usize = 32;

/// Does the same with each item, for many of them at once, and gives them back in their order.
pub fn at_once<T: Send, R: Send>(items: Vec<T>, work: impl Fn(&T) -> R + Sync) -> Vec<(T, R)> {
    let workers = items.len().min(AT_ONCE);
    let (left, done) = (Mutex::new(items.into_iter().enumerate()), Mutex::new(Vec::new()));
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let next = left.lock().unwrap_or_else(PoisonError::into_inner).next();
                    let Some((at, item)) = next else { return };
                    let result = work(&item);
                    let mut done = done.lock().unwrap_or_else(PoisonError::into_inner);
                    done.push((at, (item, result)));
                }
            });
        }
    });
    let mut done = done.into_inner().unwrap_or_else(PoisonError::into_inner);
    done.sort_unstable_by_key(|(at, _)| *at);
    done.into_iter().map(|(_, both)| both).collect()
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
            self.0.store(0, Ordering::Relaxed);
        }
        result
    }
}
