//! The folders of the event logs, and the names that the pages show for them.
use anyhow::{Context, Result, ensure};
use shs_format::place::Place;
use shs_replay::log::EventLog;
use std::collections::HashMap;

pub struct Folder {
    pub place: Place,
    /// As it was given, or the whole path.
    pub address: String,
    pub name: String,
}

/// At least one.
pub struct Folders(Vec<Folder>);

impl Folders {
    /// A folder with its whole path as its name.
    pub fn one(place: Place) -> Result<Self> {
        let address = match place.local() {
            Some(path) => std::fs::canonicalize(path)
                .with_context(|| format!("open {}", path.display()))?
                .display()
                .to_string(),
            None => place.to_string(),
        };
        Ok(Self(vec![Folder { place, name: address.clone(), address }]))
    }

    /// The folders of `spark.history.fs.logDirectory`, and the names from the setting with `.names`
    /// at its end. As in Spark, an empty name stands for the address, and all do when there are more
    /// or fewer names than folders.
    pub fn new(places: Vec<(Place, String)>, names: Option<&str>) -> Result<Self> {
        ensure!(!places.is_empty(), "spark.history.fs.logDirectory names no folder");
        let names: Vec<_> =
            names.map(|names| names.split(',').map(str::trim).collect()).unwrap_or_default();
        let named = names.len() == places.len();
        let mut all: Vec<Folder> = Vec::new();
        for (at, (place, address)) in places.into_iter().enumerate() {
            let name = names.get(at).filter(|name| named && !name.is_empty());
            let name = name.map_or(address.clone(), |name| name.to_string());
            // The same folder twice is harmless, but Spark takes no name twice.
            ensure!(
                !named || all.iter().all(|other| other.name != name),
                "spark.history.fs.logDirectory.names has {name} twice"
            );
            all.push(Folder { place, address, name });
        }
        // Spark keeps the names by address, so the last one counts for a folder that is there twice.
        let names: HashMap<_, _> =
            all.iter().map(|folder| (folder.address.clone(), folder.name.clone())).collect();
        for folder in &mut all {
            folder.name.clone_from(&names[&folder.address]);
        }
        Ok(Self(all))
    }

    pub fn iter(&self) -> impl Iterator<Item = &Folder> {
        self.0.iter()
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// The first folder that the log is in, at any depth, as in Spark. For a job whose log is gone,
    /// this is the first one, as nobody knows where the log was.
    pub fn of(&self, log: Option<&EventLog>) -> &Folder {
        let first = &self.0[0];
        let Some(log) = log.filter(|_| self.0.len() > 1) else { return first };
        self.iter().find(|folder| log.path.is_in(&folder.place)).unwrap_or(first)
    }

    /// What the page with all applications shows.
    pub fn text(&self) -> String {
        let texts = self.iter().map(|Folder { address, name, .. }| match name == address {
            true => address.clone(),
            false => format!("{name} ({address})"),
        });
        texts.collect::<Vec<_>>().join(", ")
    }
}

impl Folder {
    /// Whether the log is right in this folder.
    pub fn has(&self, log: &EventLog) -> bool {
        log.path.parent().as_ref() == Some(&self.place)
    }
}
