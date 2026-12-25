//! How much Spark's history server keeps of an application. We keep all of it, and mark what
//! Spark would have dropped.
use anyhow::{Context, Result};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub struct Limits {
    pub jobs: usize,
    pub stages: usize,
    pub tasks_per_stage: usize,
    pub dead_executors: usize,
    pub sql_executions: usize,
    pub streaming_queries: usize,
    pub streaming_progress: usize,
    pub connect_sessions: usize,
    pub connect_operations: usize,
    pub thrift_sessions: usize,
    pub thrift_operations: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            jobs: 1000,
            stages: 1000,
            tasks_per_stage: 100_000,
            dead_executors: 100,
            sql_executions: 1000,
            streaming_queries: 100,
            streaming_progress: 100,
            connect_sessions: 200,
            connect_operations: 200,
            thrift_sessions: 200,
            thrift_operations: 200,
        }
    }
}

impl Limits {
    /// Each limit by the name of Spark's setting for it.
    fn settings(&mut self) -> [(&'static str, &mut usize); 11] {
        [
            ("spark.ui.retainedJobs", &mut self.jobs),
            ("spark.ui.retainedStages", &mut self.stages),
            ("spark.ui.retainedTasks", &mut self.tasks_per_stage),
            ("spark.ui.retainedDeadExecutors", &mut self.dead_executors),
            ("spark.sql.ui.retainedExecutions", &mut self.sql_executions),
            ("spark.sql.streaming.ui.retainedQueries", &mut self.streaming_queries),
            ("spark.sql.streaming.ui.retainedProgressUpdates", &mut self.streaming_progress),
            ("spark.sql.connect.ui.retainedSessions", &mut self.connect_sessions),
            ("spark.sql.connect.ui.retainedStatements", &mut self.connect_operations),
            ("spark.sql.thriftserver.ui.retainedSessions", &mut self.thrift_sessions),
            ("spark.sql.thriftserver.ui.retainedStatements", &mut self.thrift_operations),
        ]
    }

    pub fn by_name(&self) -> BTreeMap<String, u64> {
        let mut limits = self.clone();
        let settings = limits.settings().into_iter();
        settings.map(|(name, limit)| (name.to_owned(), *limit as u64)).collect()
    }

    /// Reads the limits from the text of a properties file, such as `spark-defaults.conf`. Other
    /// settings are ignored.
    pub fn from_properties(text: &str) -> Result<Self> {
        let mut limits = Self::default();
        let between = |c: char| c.is_whitespace() || c == '=' || c == ':';
        for line in text.lines().map(str::trim) {
            let (key, value) = line.split_at(line.find(between).unwrap_or(line.len()));
            for (name, limit) in limits.settings() {
                if name == key {
                    let value = value.trim_start_matches(between);
                    *limit = value.parse().with_context(|| format!("{key} is {value:?}"))?;
                }
            }
        }
        Ok(limits)
    }
}

/// How many of `count` entries go. At least a tenth of the limit, so that this is not needed for
/// each new entry.
pub fn number_to_remove(count: usize, limit: usize) -> usize {
    if count > limit { (limit / 10).max(count - limit) } else { 0 }
}
