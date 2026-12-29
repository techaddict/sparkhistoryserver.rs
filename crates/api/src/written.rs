//! The folder in which our Spark plugin writes.
use crate::app::OpenApp;
use crate::caught;
use crate::many::{Misses, at_once};
use crate::settings::Settings;
use anyhow::{Result, bail, ensure};
use shs_format::container::{FILE_NAME, INDEX_NAME};
use shs_format::place::{Entry, Place, is_away, is_not_found};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::sync::Arc;

/// It has a folder for each application attempt.
pub struct Written {
    dir: Place,
    /// By the name of the folder.
    found: BTreeMap<OsString, Found>,
}

#[derive(Default)]
struct Found {
    /// When the folder last changed.
    modified: i64,
    /// The one that `app` was opened from.
    file: Option<Entry>,
    /// The last one that could be read.
    app: Option<Arc<OpenApp>>,
    /// Why it could not be read the last time.
    problem: Option<String>,
}

impl Written {
    pub fn new(dir: Place) -> Self {
        Self { dir, found: BTreeMap::new() }
    }

    pub fn apps(&self) -> impl Iterator<Item = &Arc<OpenApp>> {
        self.found.values().filter_map(|found| found.app.as_ref())
    }

    /// Looks for new and changed files. What can't be read stays as it was, and `report` is told why,
    /// but not again when the next try fails in the same way.
    /// The error is why some files or all could not be read, and what could be is there.
    pub fn look(&mut self, settings: &Arc<Settings>, report: &dyn Fn(&str)) -> Result<()> {
        let written = self;
        let folders = written.dir.folders(&|folder| {
            let old = written.found.get(&folder.name);
            old.is_some_and(|old| old.file.is_some() && old.modified == folder.modified)
        });
        // S3 has no folders, so there it looks like an empty one.
        let not_there = match &folders {
            Ok(folders) if folders.is_empty() && written.found.is_empty() => {
                written.dir.entry()?.is_none()
            }
            Ok(_) => false,
            Err(error) => is_not_found(error),
        };
        if not_there {
            let dir = &written.dir;
            // The plugin doesn't make the folder where it could be on the wrong disk.
            ensure!(dir.to_string().starts_with("s3a://"), "{dir} is not there. Create it");
            bail!("{dir} is not there yet. The first job with the plugin makes it");
        }
        let folders = folders?;
        let mut left = std::mem::take(&mut written.found);
        let mut looks = Vec::new();
        for (folder, files) in folders {
            let old = left.remove(&folder.name).unwrap_or_default();
            let file = files.map(|files| match files {
                Some(files) => history_file(files),
                None => old.file.clone(),
            });
            looks.push((folder.name, folder.modified, file, old));
        }
        // They are gone, or were missed as below.
        looks.extend(left.into_iter().map(|(name, old)| (name, 0, Ok(None), old)));

        let (mut found, mut changed) = (BTreeMap::new(), Vec::new());
        for (name, modified, file, old) in looks {
            match &file {
                // Another folder, or an application that has not started yet.
                Ok(None) if old.app.is_none() => {}
                // After an error it is tried again, as the storage can have been away.
                Ok(Some(_)) if old.problem.is_none() && file.as_ref().ok() == Some(&old.file) => {
                    found.insert(name, Found { modified, ..old });
                }
                _ => changed.push((name, modified, file, old)),
            }
        }
        let (mut away, misses) = (None, Misses::default());
        let opened = at_once(changed, |(name, _, file, _)| {
            let open = || {
                let dir = written.dir.join(name);
                let file = match file {
                    Ok(Some(file)) => Some(file.clone()),
                    Ok(None) => look_again(&dir)?,
                    Err(error) => bail!("{error:#}"),
                };
                let app = file.is_some().then(|| OpenApp::open(&dir)).transpose()?;
                Ok(file.zip(app))
            };
            misses.count(|| caught(open))
        });
        for ((name, modified, _, old), opened) in opened {
            let new = match opened {
                Ok(None) => continue,
                Ok(Some((file, mut app))) => {
                    app.settings = settings.clone();
                    if app.info.completed && app.info.dropped_events > 0 {
                        let (id, dropped) = (&app.info.id, app.info.dropped_events);
                        report(&format!("{id} lacks {dropped} events that Spark dropped"));
                    }
                    if !app.info.stopped.is_empty() {
                        let (id, reason) = (&app.info.id, &app.info.stopped);
                        report(&format!("{id} lacks its last events: {reason}"));
                    }
                    let app = Some(Arc::new(app));
                    Found { modified, file: Some(file), app, problem: None }
                }
                Err(error) if is_away(&error) => {
                    away.get_or_insert(error);
                    // So that it is tried again.
                    Found { problem: Some("no answer".into()), ..old }
                }
                Err(error) => {
                    let problem = Some(format!("skipped {}: {error:#}", name.to_string_lossy()));
                    if let Some(problem) = problem.as_ref().filter(|_| problem != old.problem) {
                        report(problem);
                    }
                    Found { problem, ..old }
                }
            };
            found.insert(name, new);
        }
        written.found = found;
        away.map_or(Ok(()), Err)
    }
}

/// The file that tells when the history of an application changed.
fn history_file(files: Vec<Entry>) -> Option<Entry> {
    let find = |name| files.iter().find(|file: &&Entry| file.name == name);
    find(FILE_NAME).or_else(|| find(INDEX_NAME)).cloned()
}

/// For an application that was there the last time. One that ended during the look can have been
/// missed: what it had before was gone, and `app.shs` was not there yet.
fn look_again(dir: &Place) -> Result<Option<Entry>> {
    for name in [FILE_NAME, INDEX_NAME, FILE_NAME] {
        if let Some(file) = dir.join(name).entry()? {
            return Ok(Some(file));
        }
    }
    Ok(None)
}
