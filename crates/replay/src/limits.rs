//! How much Spark's history server keeps of an application. We keep all of it, and mark what
//! Spark would have dropped.
use crate::properties::Properties;
use anyhow::{Context, Result};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub struct Limits {
    pub jobs: i32,
    pub stages: i32,
    pub tasks_per_stage: i32,
    pub dead_executors: i32,
    /// How many RDDs without a parent the graph of a stage shows. The others are not stored.
    pub root_rdds: i32,
    pub sql_executions: i32,
    pub streaming_queries: i32,
    pub streaming_progress: i32,
    pub connect_sessions: i32,
    pub connect_operations: i32,
    pub thrift_sessions: i32,
    pub thrift_operations: i32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            jobs: 1000,
            stages: 1000,
            tasks_per_stage: 100_000,
            dead_executors: 100,
            root_rdds: i32::MAX,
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
    fn settings(&mut self) -> [(&'static str, &mut i32); 12] {
        [
            ("spark.ui.retainedJobs", &mut self.jobs),
            ("spark.ui.retainedStages", &mut self.stages),
            ("spark.ui.retainedTasks", &mut self.tasks_per_stage),
            ("spark.ui.retainedDeadExecutors", &mut self.dead_executors),
            ("spark.ui.dagGraph.retainedRootRDDs", &mut self.root_rdds),
            ("spark.sql.ui.retainedExecutions", &mut self.sql_executions),
            ("spark.sql.streaming.ui.retainedQueries", &mut self.streaming_queries),
            ("spark.sql.streaming.ui.retainedProgressUpdates", &mut self.streaming_progress),
            ("spark.sql.connect.ui.retainedSessions", &mut self.connect_sessions),
            ("spark.sql.connect.ui.retainedStatements", &mut self.connect_operations),
            ("spark.sql.thriftserver.ui.retainedSessions", &mut self.thrift_sessions),
            ("spark.sql.thriftserver.ui.retainedStatements", &mut self.thrift_operations),
        ]
    }

    pub fn by_name(&self) -> BTreeMap<String, i32> {
        let mut limits = self.clone();
        let settings = limits.settings().into_iter();
        settings.map(|(name, limit)| (name.to_owned(), *limit)).collect()
    }

    /// Changes one limit. Other settings are ignored.
    pub fn set(&mut self, name: &str, value: &str) -> Result<()> {
        if let Some((_, limit)) = self.settings().into_iter().find(|(known, _)| *known == name) {
            *limit = value.trim().parse().with_context(|| format!("{name} is {value:?}"))?;
        }
        Ok(())
    }

    /// Reads the limits from the text of a properties file, such as `spark-defaults.conf`. Other
    /// settings are ignored.
    pub fn from_properties(text: &str) -> Result<Self> {
        let mut limits = Self::default();
        let properties = Properties::parse(text)?;
        for (name, limit) in limits.settings() {
            *limit = properties.number(name, *limit)?;
        }
        Ok(limits)
    }
}

/// How many of `count` entries go. At least a tenth of the limit, so that this is not needed for
/// each new entry.
pub fn number_to_remove(count: i64, limit: i32) -> usize {
    let limit = i64::from(limit);
    if count > limit { (limit / 10).max(count - limit) as usize } else { 0 }
}
