//! Turns task rows into the columns of a task block.
use crate::state::TaskRow;
use shs_format::columns::metric::DESERIALIZE_TIME;
use shs_format::columns::*;
use shs_format::tasks::{Column, StrBuilder};

type Number = (u32, fn(&TaskRow) -> i64);

const NUMBERS: [Number; 11] = [
    (TASK_ID, |t| t.info.id),
    (INDEX, |t| t.info.index.into()),
    (ATTEMPT, |t| t.info.attempt),
    (PARTITION, |t| t.info.partition),
    (LAUNCH, |t| t.info.launch),
    (FINISH, |t| t.info.finish),
    (RESULT_FETCH_START, |t| t.info.getting_result),
    (SPECULATIVE, |t| t.info.speculative.into()),
    (HAS_METRICS, |t| t.metrics.as_ref().is_some_and(|m| m.0[DESERIALIZE_TIME] >= 0).into()),
    (HAS_ERROR, |t| t.error.is_some().into()),
    (DROPPED, |t| t.dropped.into()),
];

type Text = (u32, fn(&TaskRow) -> &str);

const TEXTS: [Text; 5] = [
    (EXECUTOR, |t| &t.info.executor),
    (HOST, |t| &t.info.host),
    (LOCALITY, |t| &t.info.locality),
    (STATUS, |t| t.info.status()),
    (ERROR, |t| t.error.as_deref().unwrap_or_default()),
];

pub fn build(tasks: &[TaskRow]) -> Vec<(u32, Column)> {
    let mut columns = Vec::with_capacity(NUMBERS.len() + TEXTS.len() + 1 + METRIC_COUNT);
    for (id, get) in NUMBERS {
        columns.push((id, Column::Int(tasks.iter().map(get).collect())));
    }
    for (id, get) in TEXTS {
        let mut text = StrBuilder::default();
        tasks.iter().for_each(|task| text.push(get(task)));
        columns.push((id, text.finish()));
    }
    columns.push((ACCUMULATORS, accumulators(tasks)));
    for metric in 0..METRIC_COUNT {
        let value = |t: &TaskRow| t.metrics.as_ref().map_or(-1, |metrics| metrics.0[metric]);
        columns.push((METRICS + metric as u32, Column::Int(tasks.iter().map(value).collect())));
    }
    columns
}

fn accumulators(tasks: &[TaskRow]) -> Column {
    let mut text = StrBuilder::default();
    for task in tasks {
        match task.info.accumulables.user.as_slice() {
            [] => text.push(""),
            user => text.push(&serde_json::to_string(user).expect("plain fields")),
        }
    }
    text.finish()
}
