//! Task column numbers. They are part of the file format, so never reuse or renumber one.
use crate::events::{TaskEnd, TaskMetrics};
use shs_format::tasks::{Column, StrBuilder};

pub const TASK_ID: u32 = 1;
pub const GC_TIME: u32 = 26;

type Info = (u32, fn(&TaskEnd) -> i64);
type Metric = (u32, fn(&TaskMetrics) -> i64);
type Text = (u32, fn(&TaskEnd) -> &str);

const INFO: [Info; 9] = [
    (TASK_ID, |t| t.info.id),
    (2, |t| t.info.index),
    (3, |t| t.info.attempt),
    (4, |t| t.info.partition),
    (5, |t| t.info.launch),
    (6, |t| t.info.finish),
    (7, |t| t.info.getting_result),
    (8, |t| t.info.speculative as i64),
    // Whether the log had metrics. Spark shows zeros when it did not.
    (9, |t| t.metrics.is_some() as i64),
];

const TEXT: [Text; 4] = [
    (10, |t| &t.info.executor),
    (11, |t| &t.info.host),
    (12, |t| &t.info.locality),
    (13, |t| match (t.info.failed, t.info.killed) {
        (true, _) => "FAILED",
        (_, true) => "KILLED",
        _ => "SUCCESS",
    }),
];

const METRICS: [Metric; 25] = [
    (20, |m| m.deserialize_time),
    (21, |m| m.deserialize_cpu_time),
    (22, |m| m.run_time),
    (23, |m| m.cpu_time),
    (24, |m| m.peak_memory),
    (25, |m| m.result_size),
    (GC_TIME, |m| m.gc_time),
    (27, |m| m.serialization_time),
    (28, |m| m.memory_spilled),
    (29, |m| m.disk_spilled),
    (30, |m| m.input.bytes),
    (31, |m| m.input.records),
    (32, |m| m.output.bytes),
    (33, |m| m.output.records),
    (34, |m| m.shuffle_read.remote_blocks),
    (35, |m| m.shuffle_read.local_blocks),
    (36, |m| m.shuffle_read.fetch_wait),
    (37, |m| m.shuffle_read.remote_bytes),
    (38, |m| m.shuffle_read.remote_to_disk),
    (39, |m| m.shuffle_read.local_bytes),
    (40, |m| m.shuffle_read.records),
    (41, |m| m.shuffle_read.remote_requests),
    (42, |m| m.shuffle_write.bytes),
    (43, |m| m.shuffle_write.time),
    (44, |m| m.shuffle_write.records),
];

/// Every column number, for reading all of a task row.
pub fn all() -> Vec<u32> {
    let info = INFO.iter().map(|c| c.0);
    info.chain(TEXT.iter().map(|c| c.0)).chain(METRICS.iter().map(|c| c.0)).collect()
}

pub fn build(tasks: &[TaskEnd]) -> Vec<(u32, Column)> {
    let none = TaskMetrics::default();
    let mut columns = Vec::with_capacity(INFO.len() + TEXT.len() + METRICS.len());
    for (id, get) in INFO {
        columns.push((id, Column::Int(tasks.iter().map(get).collect())));
    }
    for (id, get) in TEXT {
        let mut text = StrBuilder::default();
        tasks.iter().for_each(|task| text.push(get(task)));
        columns.push((id, text.finish()));
    }
    for (id, get) in METRICS {
        let values = tasks.iter().map(|t| get(t.metrics.as_ref().unwrap_or(&none))).collect();
        columns.push((id, Column::Int(values)));
    }
    columns
}
