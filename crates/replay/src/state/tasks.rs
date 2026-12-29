//! Task rows. They are kept only until their stage ends, then written as one block. While an
//! application runs, the tasks of a large stage are written in parts before that.
use super::lazy::Lazy;
use super::{StageKey, block_key};
use crate::columns;
use crate::events::{TaskEnd, TaskInfo, TaskStart};
use crate::metrics::Metrics;
use anyhow::Result;
use shs_format::columns::{DROPPED, TASK_ID};
use shs_format::container::{BlockKind, Writer, task_part};
use shs_format::tasks::{Column, TaskBlock, encode, encode_last, merge};
use std::collections::{BTreeSet, HashMap, HashSet};

/// How many tasks a part has.
const PART_ROWS: usize = 8192;

#[derive(Clone)]
pub struct TaskRow {
    pub info: TaskInfo,
    pub error: Option<String>,
    /// `None` while the task is running.
    pub metrics: Option<Metrics>,
    /// Spark would not have it any more.
    pub dropped: bool,
}

#[derive(Default, Clone)]
pub struct Tasks {
    stages: HashMap<StageKey, Lazy<StageTasks>>,
    written: HashSet<StageKey>,
    /// Stages whose tasks were dropped after they were written.
    dropped: BTreeSet<StageKey>,
    count: u64,
    /// Whether large stages are written in parts.
    in_parts: bool,
    /// How many ended tasks are in `stages`.
    waiting: usize,
}

#[derive(Default, Clone)]
struct StageTasks {
    running: HashMap<i64, TaskInfo>,
    /// Those that are not in a part.
    ended: Vec<TaskRow>,
    parts: u32,
    /// For each task of the parts, whether it is dropped.
    part_dropped: Vec<bool>,
    /// Finish time, ID and position of the tasks that are not dropped. Those of the parts come first.
    kept: Vec<(i64, i64, usize)>,
}

impl Tasks {
    pub fn new(in_parts: bool) -> Self {
        Self { in_parts, ..Default::default() }
    }

    pub fn start(&mut self, event: TaskStart) {
        let stage = self.stages.entry((event.stage, event.attempt)).or_default();
        stage.running.insert(event.info.id, event.info);
    }

    /// The stage in which a task that is running started. That is `likely` the one of its end, but
    /// Spark goes by the ID of the task alone.
    pub fn stage_of(&self, task: i64, likely: StageKey) -> Option<StageKey> {
        let is_in = |stage: &Lazy<StageTasks>| stage.running.contains_key(&task);
        if self.stages.get(&likely).is_some_and(is_in) {
            return Some(likely);
        }
        self.stages.iter().find(|(_, stage)| is_in(stage)).map(|(key, _)| *key)
    }

    /// `key` is from `stage_of`.
    pub fn end(&mut self, key: StageKey, mut event: TaskEnd, writer: &mut Writer) -> Result<()> {
        let stage = self.stages.entry(key).or_default();
        stage.running.remove(&event.info.id);
        let error = event.reason.error();
        let position = stage.part_dropped.len() + stage.ended.len();
        stage.kept.push((event.info.finish, event.info.id, position));
        event.info.accumulables.updates = Vec::new(); // only SQL queries need them
        let metrics = Some(event.metrics);
        stage.ended.push(TaskRow { info: event.info, error, metrics, dropped: false });
        self.waiting += 1;
        if !self.in_parts {
            return Ok(());
        }
        if stage.ended.len() >= PART_ROWS {
            return self.write_part(key, writer);
        }
        if self.waiting >= 2 * PART_ROWS {
            let stages = self.stages.iter().filter(|(key, _)| !self.written.contains(*key));
            if let Some((key, _)) = stages.max_by_key(|(key, stage)| (stage.ended.len(), **key)) {
                return self.write_part(*key, writer);
            }
        }
        Ok(())
    }

    /// Not for a stage that started over, as its old block has a last part already.
    fn write_part(&mut self, key: StageKey, writer: &mut Writer) -> Result<()> {
        let stage = self.stages.get_mut(&key).filter(|_| !self.written.contains(&key));
        let Some(stage) = stage else { return Ok(()) };
        let rows = std::mem::take(&mut stage.ended);
        self.waiting -= rows.len();
        self.count += rows.len() as u64;
        stage.part_dropped.extend(rows.iter().map(|row| row.dropped));
        let mut columns = columns::build(&rows);
        columns.retain(|(id, _)| *id != DROPPED);
        let (a, b) = block_key(key);
        let part = task_part(b, stage.parts);
        stage.parts += 1;
        writer.replace(BlockKind::TaskPart, a, part, &encode(rows.len(), &columns)?)
    }

    /// The blocks that `write` and `finish` can need.
    pub fn stages(&self) -> impl Iterator<Item = StageKey> {
        self.stages.keys().copied()
    }

    /// Forgets a stage that Spark dropped, unless it has tasks again.
    pub fn forget(&mut self, key: StageKey, writer: &mut Writer) {
        self.written.remove(&key);
        self.dropped.remove(&key);
        let (a, b) = block_key(key);
        writer.forget(BlockKind::Tasks, a, b..=b);
        writer.forget(BlockKind::TaskPart, a, task_part(b, 0)..=task_part(b, u32::MAX));
    }

    /// Drops the `count` tasks of a stage that ended first.
    pub fn drop_oldest(&mut self, key: StageKey, count: usize) {
        let Some(stage) = self.stages.get_mut(&key) else { return };
        let stage: &mut StageTasks = stage;
        if count < stage.kept.len() {
            stage.kept.select_nth_unstable(count);
        }
        for (_, _, position) in stage.kept.drain(..count.min(stage.kept.len())) {
            match stage.part_dropped.get_mut(position) {
                Some(dropped) => *dropped = true,
                None => stage.ended[position - stage.part_dropped.len()].dropped = true,
            }
        }
    }

    /// Drops all tasks of a stage that ended until now.
    pub fn drop_all(&mut self, key: StageKey) {
        self.drop_oldest(key, usize::MAX);
        if self.written.contains(&key) {
            self.dropped.insert(key);
        }
    }

    /// Stages of which every task in the file is dropped, whatever its own mark says.
    pub fn dropped_stages(&self) -> &BTreeSet<StageKey> {
        &self.dropped
    }

    /// Writes the tasks of a stage that ended. Tasks can still start after that when the scheduler
    /// was late to hear of it. Those wait for `finish`, so that no block is rewritten many times.
    pub fn write(&mut self, key: StageKey, writer: &mut Writer) -> Result<()> {
        let done = self.stages.get(&key).is_some_and(|stage| stage.running.is_empty());
        if !done || !self.written.insert(key) {
            return Ok(());
        }
        let stage = self.stages.remove(&key).unwrap_or_default();
        self.waiting -= stage.ended.len();
        self.add(key, stage.take(), writer)
    }

    /// Writes the tasks that are left, with those still running. Returns the number of all tasks.
    pub fn finish(&mut self, writer: &mut Writer) -> Result<u64> {
        let mut stages: Vec<_> = std::mem::take(&mut self.stages).into_iter().collect();
        stages.sort_unstable_by_key(|(key, _)| *key);
        for (key, stage) in stages {
            let mut stage = stage.take();
            let running = std::mem::take(&mut stage.running).into_values();
            stage.ended.extend(running.map(|info| TaskRow {
                info,
                error: None,
                metrics: None,
                dropped: false,
            }));
            self.add(key, stage, writer)?;
        }
        Ok(self.count)
    }

    fn add(&mut self, key: StageKey, stage: StageTasks, writer: &mut Writer) -> Result<()> {
        let StageTasks { ended: mut rows, parts, part_dropped, .. } = stage;
        self.count += rows.len() as u64;
        rows.sort_by_key(|row| row.info.id); // an odd log can have one twice
        let mut columns = columns::build(&rows);
        if parts > 0
            && let Some((_, Column::Int(own))) = columns.iter_mut().find(|(id, _)| *id == DROPPED)
        {
            own.splice(..0, part_dropped.iter().map(|dropped| i64::from(*dropped)));
        }
        let (a, b) = block_key(key);
        let block = match writer.read(BlockKind::Tasks, a, b)? {
            Some(old) => {
                let old = TaskBlock::parse(old)?;
                let mark = self.dropped.remove(&key).then_some((DROPPED, 1));
                merge(&old, columns, TASK_ID, mark)?
            }
            None => encode_last(rows.len(), &columns, parts, part_dropped.len())?,
        };
        writer.replace(BlockKind::Tasks, a, b, &block)
    }
}
