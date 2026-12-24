//! Task rows. They are kept only until their stage ends, then written as one block.
use super::{StageKey, block_key};
use crate::columns;
use crate::events::{TaskEnd, TaskInfo, TaskStart};
use crate::metrics::Metrics;
use anyhow::Result;
use shs_format::columns::TASK_ID;
use shs_format::container::{BlockKind, Writer};
use shs_format::tasks::{TaskBlock, encode, merge};
use std::collections::{HashMap, HashSet};

pub struct TaskRow {
    pub info: TaskInfo,
    pub error: Option<String>,
    /// `None` while the task is running.
    pub metrics: Option<Metrics>,
}

#[derive(Default)]
pub struct Tasks {
    stages: HashMap<StageKey, StageTasks>,
    written: HashSet<StageKey>,
    count: u64,
}

#[derive(Default)]
struct StageTasks {
    running: HashMap<i64, TaskInfo>,
    ended: Vec<TaskRow>,
}

impl Tasks {
    pub fn start(&mut self, event: TaskStart) {
        let stage = self.stages.entry((event.stage, event.attempt)).or_default();
        stage.running.insert(event.info.id, event.info);
    }

    pub fn is_running(&self, stage: StageKey, task: i64) -> bool {
        self.stages.get(&stage).is_some_and(|stage| stage.running.contains_key(&task))
    }

    pub fn end(&mut self, event: TaskEnd) {
        let stage = self.stages.entry((event.stage, event.attempt)).or_default();
        stage.running.remove(&event.info.id);
        let error = event.reason.error();
        stage.ended.push(TaskRow { info: event.info, error, metrics: Some(event.metrics) });
    }

    /// Writes the tasks of a stage that ended. Tasks can still start after that when the scheduler
    /// was late to hear of it. Those wait for `finish`, so that no block is rewritten many times.
    pub fn write(&mut self, key: StageKey, writer: &mut Writer) -> Result<()> {
        let done = self.stages.get(&key).is_some_and(|stage| stage.running.is_empty());
        if !done || !self.written.insert(key) {
            return Ok(());
        }
        let stage = self.stages.remove(&key).unwrap_or_default();
        self.add(key, stage.ended, writer)
    }

    /// Writes the tasks that are left, with those still running. Returns the number of all tasks.
    pub fn finish(mut self, writer: &mut Writer) -> Result<u64> {
        let mut stages: Vec<_> = std::mem::take(&mut self.stages).into_iter().collect();
        stages.sort_unstable_by_key(|(key, _)| *key);
        for (key, mut stage) in stages {
            let running = stage.running.into_values();
            stage.ended.extend(running.map(|info| TaskRow { info, error: None, metrics: None }));
            self.add(key, stage.ended, writer)?;
        }
        Ok(self.count)
    }

    fn add(&mut self, key: StageKey, mut rows: Vec<TaskRow>, writer: &mut Writer) -> Result<()> {
        self.count += rows.len() as u64;
        rows.sort_unstable_by_key(|row| row.info.id);
        let columns = columns::build(&rows);
        let (a, b) = block_key(key);
        let block = match writer.read(BlockKind::Tasks, a, b)? {
            Some(old) => merge(&TaskBlock::parse(old)?, columns, TASK_ID)?,
            None => encode(rows.len(), &columns)?,
        };
        writer.replace(BlockKind::Tasks, a, b, &block)
    }
}
