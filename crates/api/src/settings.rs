//! The settings of Spark's history server that change what an application shows.
use crate::java_pattern::java_pattern;
use anyhow::{Context, Result};
use fancy_regex::{Captures, Regex};
use shs_format::proto::TextEntry;
use shs_replay::properties::Properties;
use shs_replay::scala_order::string_map_order;
use std::collections::{BTreeMap, HashSet};
use std::sync::LazyLock;

const SECRET: &str = "(?i)secret|password|token|access[.]?key|credential";
static PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\{\{([A-Za-z0-9_\-]+)\}\}").expect("a valid pattern"));

/// Of all links to the logs of one executor.
const MOST_TEXT: usize = 64 << 10;

#[derive(Debug)]
pub struct Settings {
    /// Finds the names and values of settings that are secret.
    secret: Regex,
    /// Replaces the links to the logs of executors.
    log_url: Option<String>,
    log_url_if_incomplete: bool,
}

impl Default for Settings {
    fn default() -> Self {
        let secret = Regex::new(SECRET).expect("a valid pattern");
        Self { secret, log_url: None, log_url_if_incomplete: true }
    }
}

impl Settings {
    /// Reads the text of a properties file, such as `spark-defaults.conf`. Other settings are
    /// ignored.
    pub fn from_properties(text: &str) -> Result<Self> {
        let properties = Properties::parse(text)?;
        let name = "spark.redaction.regex";
        let secret = properties.text(name).unwrap_or(SECRET);
        let name_incomplete = "spark.history.custom.executor.log.url.applyIncompleteApplication";
        Ok(Self {
            secret: java_pattern(secret).with_context(|| format!("{name} is {secret:?}"))?,
            log_url: properties.text("spark.history.custom.executor.log.url").map(str::to_owned),
            log_url_if_incomplete: properties.flag(name_incomplete, true)?,
        })
    }

    /// Hides values that look secret.
    pub(crate) fn redact(&self, properties: BTreeMap<String, String>) -> Vec<(String, String)> {
        // A search that is given up, as it takes too many steps, counts as found.
        let found = |text: &str| self.secret.is_match(text).unwrap_or(true);
        let hide = |(key, value): (String, String)| {
            let secret = found(&key) || found(&value);
            (key, if secret { "*********(redacted)".into() } else { value })
        };
        properties.into_iter().map(hide).collect()
    }

    /// The links to an executor's logs, after Spark's `ExecutorLogUrlHandler`. `None` leaves them
    /// as they are in the event log.
    pub(crate) fn log_links(
        &self,
        completed: bool,
        attributes: &[TextEntry],
    ) -> Option<Vec<TextEntry>> {
        let url = self.log_url.as_deref().filter(|url| !url.is_empty())?;
        if !completed && !self.log_url_if_incomplete {
            return None;
        }
        let attribute = |name: &str| {
            attributes.iter().find(|entry| entry.key == name).map(|entry| entry.value.as_str())
        };
        let names: Vec<_> =
            PATTERN.captures_iter(url).flatten().map(|found| found[1].to_owned()).collect();
        // Spark lets a link name each of the files, but not the list of them.
        let known = |name: &String| {
            name == "FILE_NAME" || (name != "LOG_FILES" && attribute(name).is_some())
        };
        if !names.iter().all(known) {
            return None;
        }
        let fill = |file: &str| {
            let value = |found: &Captures<str>| match &found[1] {
                "FILE_NAME" => file.to_owned(),
                name => attribute(name).unwrap_or_default().to_owned(),
            };
            PATTERN.replace_all(url, value).into_owned()
        };
        if !names.iter().any(|name| name == "FILE_NAME") {
            return Some(vec![TextEntry { key: "log".into(), value: fill("") }]);
        }
        let files = attribute("LOG_FILES")?;
        // Every link repeats the attributes, so a strange event log could fill the memory.
        if (files.matches(',').count() + 1) * fill("").len() > MOST_TEXT {
            return None;
        }
        // Java leaves out empty names at the end, but not the only one.
        let kept = files.trim_end_matches(',');
        let kept = kept.split(',').filter(|_| files.is_empty() || !kept.is_empty());
        let mut seen = HashSet::new();
        let kept = kept.filter(|file| seen.insert(*file));
        let mut links: Vec<_> =
            kept.map(|file| TextEntry { key: file.into(), value: fill(file) }).collect();
        string_map_order(&mut links, |link| &link.key);
        Some(links)
    }
}
