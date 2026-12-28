//! Task lists and summaries, read from a stage's task block.
pub mod table;

use crate::quantiles::{Doubles, doubles, pick, positions};
use crate::response::Failure;
use anyhow::{Context, Result};
use serde::ser::{Error, SerializeMap, SerializeSeq, Serializer};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use shs_format::columns::{self as c, METRIC_COUNT, metric as m};
use shs_format::json::{self, text_map};
use shs_format::proto::TextEntry;
use shs_format::tasks::{Column, TaskBlock};
use std::collections::BTreeMap;

pub const STATUSES: [&str; 5] = ["RUNNING", "KILLED", "FAILED", "SUCCESS", "UNKNOWN"];

/// What to sort tasks by.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Sort {
    Id,
    /// A column of numbers.
    Number(u32),
    Text(u32),
    Metric(usize),
    ShuffleRead,
    SchedulerDelay,
    GettingResult,
    /// The first one's name and value.
    Accumulators,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Order {
    pub sort: Sort,
    pub descending: bool,
}

impl Order {
    pub const ID: Self = Self { sort: Sort::Id, descending: false };

    pub fn parse(text: &str) -> Option<Self> {
        let by_run_time = |descending| Self { sort: Sort::Metric(m::RUN_TIME), descending };
        match text.to_ascii_lowercase().as_str() {
            "id" => Some(Self::ID),
            "runtime" | "increasing_runtime" => Some(by_run_time(false)),
            "-runtime" | "decreasing_runtime" => Some(by_run_time(true)),
            _ => None,
        }
    }
}

pub type Logs = BTreeMap<String, Vec<TextEntry>>;

/// The numbers behind the pages of one stage.
pub struct Tasks<'a> {
    block: Option<&'a TaskBlock>,
    /// When the log last changed. A task still running then counts as running until this moment.
    log_modified: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskData<'a> {
    task_id: i64,
    index: i64,
    attempt: i64,
    partition_id: i64,
    launch_time: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    result_fetch_start: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration: Option<i64>,
    executor_id: &'a str,
    host: &'a str,
    status: &'a str,
    task_locality: &'a str,
    speculative: bool,
    #[serde(serialize_with = "json_list")]
    accumulator_updates: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_message: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    task_metrics: Option<TaskMetrics>,
    #[serde(serialize_with = "text_map")]
    executor_logs: &'a [TextEntry],
    scheduler_delay: i64,
    getting_result_time: i64,
}

/// Writes a list that is JSON already. The file has nothing for an empty one.
fn json_list<S: Serializer>(list: &&str, serializer: S) -> Result<S::Ok, S::Error> {
    let list = if list.is_empty() { "[]" } else { list };
    serde_json::from_str::<&RawValue>(list).map_err(S::Error::custom)?.serialize(serializer)
}

/// Task metrics in the shape of the REST API: numbers for one task, lists for a summary.
macro_rules! metric_groups {
    ($($name:ident { $($field:ident = $metric:expr),* $(,)? })*) => {$(
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct $name<T> { $($field: T),* }

        impl<T> $name<T> {
            fn new(get: &impl Fn(usize) -> T) -> Self {
                Self { $($field: get($metric)),* }
            }
        }
    )*};
}

metric_groups! {
    Input { bytes_read = m::INPUT_BYTES, records_read = m::INPUT_RECORDS }
    Output { bytes_written = m::OUTPUT_BYTES, records_written = m::OUTPUT_RECORDS }
    PushRead {
        corrupt_merged_block_chunks = m::CORRUPT_CHUNKS,
        merged_fetch_fallback_count = m::FETCH_FALLBACKS,
        remote_merged_blocks_fetched = m::MERGED_REMOTE_BLOCKS,
        local_merged_blocks_fetched = m::MERGED_LOCAL_BLOCKS,
        remote_merged_chunks_fetched = m::MERGED_REMOTE_CHUNKS,
        local_merged_chunks_fetched = m::MERGED_LOCAL_CHUNKS,
        remote_merged_bytes_read = m::MERGED_REMOTE_BYTES,
        local_merged_bytes_read = m::MERGED_LOCAL_BYTES,
        remote_merged_reqs_duration = m::MERGED_REMOTE_REQUESTS,
    }
    ReadCounts {
        remote_blocks_fetched = m::REMOTE_BLOCKS,
        local_blocks_fetched = m::LOCAL_BLOCKS,
        fetch_wait_time = m::FETCH_WAIT,
        remote_bytes_read = m::REMOTE_BYTES,
        remote_bytes_read_to_disk = m::REMOTE_BYTES_TO_DISK,
        remote_reqs_duration = m::REMOTE_REQUESTS,
    }
    Write {
        bytes_written = m::WRITE_BYTES,
        write_time = m::WRITE_TIME,
        records_written = m::WRITE_RECORDS,
    }
    WriteSummary {
        write_bytes = m::WRITE_BYTES,
        write_records = m::WRITE_RECORDS,
        write_time = m::WRITE_TIME,
    }
    Main {
        executor_deserialize_time = m::DESERIALIZE_TIME,
        executor_deserialize_cpu_time = m::DESERIALIZE_CPU_TIME,
        executor_run_time = m::RUN_TIME,
        executor_cpu_time = m::CPU_TIME,
        result_size = m::RESULT_SIZE,
        jvm_gc_time = m::GC_TIME,
        result_serialization_time = m::SERIALIZATION_TIME,
        memory_bytes_spilled = m::MEMORY_SPILLED,
        disk_bytes_spilled = m::DISK_SPILLED,
        peak_execution_memory = m::PEAK_MEMORY,
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TaskMetrics {
    #[serde(flatten)]
    main: Main<i64>,
    input_metrics: Input<i64>,
    output_metrics: Output<i64>,
    shuffle_read_metrics: ShuffleRead,
    shuffle_write_metrics: Write<i64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ShuffleRead {
    #[serde(flatten)]
    counts: ReadCounts<i64>,
    local_bytes_read: i64,
    records_read: i64,
    shuffle_push_read_metrics: PushRead<i64>,
}

impl TaskMetrics {
    fn new(get: &impl Fn(usize) -> i64) -> Self {
        Self {
            main: Main::new(get),
            input_metrics: Input::new(get),
            output_metrics: Output::new(get),
            shuffle_read_metrics: ShuffleRead {
                counts: ReadCounts::new(get),
                local_bytes_read: get(m::LOCAL_BYTES),
                records_read: get(m::READ_RECORDS),
                shuffle_push_read_metrics: PushRead::new(get),
            },
            shuffle_write_metrics: Write::new(get),
        }
    }
}

/// Spark's `TaskMetricDistributions`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskSummary {
    quantiles: Doubles,
    duration: Doubles,
    getting_result_time: Doubles,
    scheduler_delay: Doubles,
    #[serde(flatten)]
    main: Main<Doubles>,
    input_metrics: Input<Doubles>,
    output_metrics: Output<Doubles>,
    shuffle_read_metrics: ShuffleReadSummary,
    shuffle_write_metrics: WriteSummary<Doubles>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ShuffleReadSummary {
    read_bytes: Doubles,
    read_records: Doubles,
    total_blocks_fetched: Doubles,
    #[serde(flatten)]
    counts: ReadCounts<Doubles>,
    shuffle_push_read_metrics_dist: PushRead<Doubles>,
}

/// A decoded text column.
struct Texts {
    dict: Vec<String>,
    codes: Vec<i64>,
}

impl Texts {
    fn read(block: &TaskBlock, column: u32) -> Result<Self> {
        match block.column(column)? {
            Column::Str { dict, codes } => Ok(Self { dict, codes }),
            Column::Int(_) => anyhow::bail!("task column {column} is not text"),
        }
    }

    fn get(&self, row: usize) -> &str {
        &self.dict[self.codes[row] as usize]
    }

    /// The place of each row's text in Java's order, which is by UTF-16 code units. Equal texts
    /// have the same place.
    fn ranks(&self) -> Vec<i64> {
        let mut sorted: Vec<&str> = self.dict.iter().map(String::as_str).collect();
        let order = |a: &&str, b: &&str| a.encode_utf16().cmp(b.encode_utf16());
        sorted.sort_unstable_by(order);
        sorted.dedup();
        let place = |text: &String| {
            sorted.binary_search_by(|other| order(other, &text.as_str())).unwrap_or_default() as i64
        };
        let places: Vec<_> = self.dict.iter().map(place).collect();
        self.codes.iter().map(|code| places[*code as usize]).collect()
    }
}

/// The times of a stage's tasks.
struct Times {
    launch: Vec<i64>,
    fetch_start: Vec<i64>,
    duration: Vec<i64>,
}

impl Times {
    fn read(block: &TaskBlock, log_modified: i64) -> Result<Self> {
        let launch = block.ints(c::LAUNCH)?;
        let end = block.ints(c::FINISH)?.into_iter();
        let end = end.map(|finish| if finish == 0 { log_modified } else { finish });
        let duration = end.zip(&launch).map(|(end, launch)| end - launch).collect();
        Ok(Self { launch, fetch_start: block.ints(c::RESULT_FETCH_START)?, duration })
    }

    fn getting_result(&self, row: usize) -> i64 {
        match (self.fetch_start[row], self.duration[row]) {
            (start, _) if start <= 0 => 0,
            (start, duration) if duration > 0 => self.launch[row] + duration - start,
            (start, _) => crate::now() - start,
        }
    }

    /// The part of the task's time that no other number explains.
    fn scheduler_delay(&self, row: usize, metric: &impl Fn(usize) -> i64) -> i64 {
        let known = metric(m::RUN_TIME) + metric(m::DESERIALIZE_TIME);
        self.delay(row, known + metric(m::SERIALIZATION_TIME))
    }

    fn delay(&self, row: usize, known: i64) -> i64 {
        (self.duration[row] - known - self.getting_result(row)).max(0)
    }
}

/// A metric as Spark shows it: never below 0 for a task that did not succeed.
fn shown(value: i64, status: &str) -> i64 {
    if status == "SUCCESS" { value } else { value.wrapping_abs() }
}

fn kept_rows(block: &TaskBlock) -> Result<Vec<usize>> {
    let dropped = block.ints(c::DROPPED)?;
    Ok((0..block.rows()).filter(|row| dropped[*row] == 0).collect())
}

/// A task without metrics counts as -1.
fn without_metrics_first(block: &TaskBlock, mut values: Vec<i64>) -> Result<Vec<i64>> {
    for (value, has_metrics) in values.iter_mut().zip(block.ints(c::HAS_METRICS)?) {
        if has_metrics == 0 {
            *value = -1;
        }
    }
    Ok(values)
}

/// The text by which Spark sorts a task's accumulators.
fn first_accumulator(list: &str) -> Result<String> {
    #[derive(Deserialize)]
    struct Accumulator {
        name: Option<String>,
        value: Option<String>,
    }
    if list.is_empty() {
        return Ok(String::new());
    }
    let list: Vec<Accumulator> = serde_json::from_str(list).context("bad accumulators")?;
    let null = || "null".to_owned();
    let text = |first: Accumulator| {
        format!("{}:{}", first.name.unwrap_or_else(null), first.value.unwrap_or_else(null))
    };
    Ok(list.into_iter().next().map(text).unwrap_or_default())
}

impl<'a> Tasks<'a> {
    pub fn new(block: Option<&'a TaskBlock>, log_modified: i64) -> Self {
        Self { block, log_modified }
    }

    /// How many tasks there are, without the dropped ones.
    pub fn count(&self) -> Result<usize> {
        self.block.map_or(Ok(0), |block| Ok(kept_rows(block)?.len()))
    }

    /// The rows of one page, in order.
    pub fn page(
        &self,
        order: Order,
        statuses: &[&str],
        offset: usize,
        length: usize,
    ) -> Result<Vec<usize>> {
        let Some(block) = self.block else { return Ok(Vec::new()) };
        let mut rows = kept_rows(block)?;
        if order.sort != Sort::Id {
            let keys = self.sort_keys(block, order.sort)?;
            rows.sort_by_key(|row| keys[*row]);
        }
        if order.descending {
            rows.reverse();
        }
        if !statuses.is_empty() {
            let status = Texts::read(block, c::STATUS)?;
            rows.retain(|row| statuses.contains(&status.get(*row)));
        }
        Ok(rows.into_iter().skip(offset).take(length).collect())
    }

    fn sort_keys(&self, block: &TaskBlock, sort: Sort) -> Result<Vec<i64>> {
        let metric = |metric: usize| block.ints(c::METRICS + metric as u32);
        match sort {
            Sort::Id => block.ints(c::TASK_ID),
            Sort::Number(column) => block.ints(column),
            Sort::Text(column) => Ok(Texts::read(block, column)?.ranks()),
            Sort::Metric(number) => {
                // Spark puts a task that failed at `-value - 1`, before all that succeeded.
                let mut values = metric(number)?;
                let status = Texts::read(block, c::STATUS)?;
                let has_metrics = block.ints(c::HAS_METRICS)?;
                for (row, value) in values.iter_mut().enumerate() {
                    if status.get(row) != "SUCCESS" && has_metrics[row] == 1 {
                        *value = -*value - 1;
                    }
                }
                Ok(values)
            }
            Sort::ShuffleRead => {
                let (local, remote) = (metric(m::LOCAL_BYTES)?, metric(m::REMOTE_BYTES)?);
                let status = Texts::read(block, c::STATUS)?;
                let sum = |row| match status.get(row) {
                    "SUCCESS" => local[row] + remote[row],
                    _ => -local[row] - remote[row] - 2,
                };
                without_metrics_first(block, (0..block.rows()).map(sum).collect())
            }
            Sort::SchedulerDelay => {
                let times = Times::read(block, self.log_modified)?;
                let known = [m::RUN_TIME, m::DESERIALIZE_TIME, m::SERIALIZATION_TIME];
                let known = [metric(known[0])?, metric(known[1])?, metric(known[2])?];
                let status = Texts::read(block, c::STATUS)?;
                let delay = |row| {
                    let known = known.iter().map(|values| shown(values[row], status.get(row)));
                    times.delay(row, known.sum())
                };
                without_metrics_first(block, (0..block.rows()).map(delay).collect())
            }
            Sort::GettingResult => {
                let times = Times::read(block, self.log_modified)?;
                let values = (0..block.rows()).map(|row| times.getting_result(row)).collect();
                without_metrics_first(block, values)
            }
            Sort::Accumulators => {
                let mut lists = Texts::read(block, c::ACCUMULATORS)?;
                for text in &mut lists.dict {
                    *text = first_accumulator(text)?;
                }
                Ok(lists.ranks())
            }
        }
    }

    /// Writes the rows as a JSON list, or as an object by task ID.
    pub fn view(&self, rows: Vec<usize>, logs: &'a Logs) -> Result<TaskRows<'a>> {
        let Some(block) = self.block else { return Ok(TaskRows { rows, table: None }) };
        let mut metrics = Vec::with_capacity(METRIC_COUNT);
        for metric in 0..METRIC_COUNT as u32 {
            metrics.push(block.ints(c::METRICS + metric)?);
        }
        let table = Table {
            block,
            id: block.ints(c::TASK_ID)?,
            index: block.ints(c::INDEX)?,
            attempt: block.ints(c::ATTEMPT)?,
            partition: block.ints(c::PARTITION)?,
            speculative: block.ints(c::SPECULATIVE)?,
            has_metrics: block.ints(c::HAS_METRICS)?,
            has_error: block.ints(c::HAS_ERROR)?,
            executor: Texts::read(block, c::EXECUTOR)?,
            host: Texts::read(block, c::HOST)?,
            locality: Texts::read(block, c::LOCALITY)?,
            status: Texts::read(block, c::STATUS)?,
            error: Texts::read(block, c::ERROR)?,
            times: Times::read(block, self.log_modified)?,
            metrics,
            logs,
        };
        Ok(TaskRows { rows, table: Some(table) })
    }

    /// `None` when no task has metrics.
    pub fn summary(&self, quantiles: &[f64]) -> Result<Option<TaskSummary>, Failure> {
        let Some(block) = self.block else { return Ok(None) };
        let status = Texts::read(block, c::STATUS)?;
        let has_metrics = block.ints(c::HAS_METRICS)?;
        let mut metrics = Vec::with_capacity(METRIC_COUNT);
        for metric in 0..METRIC_COUNT as u32 {
            metrics.push(block.ints(c::METRICS + metric)?);
        }
        let times = Times::read(block, self.log_modified)?;
        // Times cover every task, but the metrics only those that succeeded.
        let all = kept_rows(block)?;
        let measured: Vec<_> = all.iter().copied().filter(|row| has_metrics[*row] == 1).collect();
        let good: Vec<_> =
            measured.iter().copied().filter(|row| status.get(*row) == "SUCCESS").collect();
        // A single metric also counts when Spark takes the task for one without metrics.
        let counted: Vec<_> = (all.iter().copied())
            .filter(|row| has_metrics[*row] == 0 || status.get(*row) == "SUCCESS")
            .collect();
        let count = counted.iter().filter(|row| metrics[m::RUN_TIME][**row] >= 0).count();
        if count == 0 {
            return Ok(None);
        }
        let positions = positions(quantiles, count);
        let choose = |rows: &[usize], value: &dyn Fn(usize) -> i64| {
            let values = rows.iter().map(|row| value(*row)).filter(|value| *value >= 0);
            pick(values.collect(), &positions)
        };
        let metric = |metric: usize| choose(&counted, &|row| metrics[metric][row]);
        let sum = |a: usize, b: usize| choose(&good, &|row| metrics[a][row] + metrics[b][row]);
        Ok(Some(TaskSummary {
            quantiles: doubles(quantiles),
            duration: choose(&all, &|row| times.duration[row]),
            getting_result_time: choose(&measured, &|row| times.getting_result(row)),
            scheduler_delay: choose(&measured, &|row| {
                times.scheduler_delay(row, &|metric| shown(metrics[metric][row], status.get(row)))
            }),
            main: Main::new(&metric),
            input_metrics: Input::new(&metric),
            output_metrics: Output::new(&metric),
            shuffle_read_metrics: ShuffleReadSummary {
                read_bytes: sum(m::LOCAL_BYTES, m::REMOTE_BYTES),
                read_records: metric(m::READ_RECORDS),
                total_blocks_fetched: sum(m::LOCAL_BLOCKS, m::REMOTE_BLOCKS),
                counts: ReadCounts::new(&metric),
                shuffle_push_read_metrics_dist: PushRead::new(&metric),
            },
            shuffle_write_metrics: WriteSummary::new(&metric),
        }))
    }
}

struct Table<'a> {
    block: &'a TaskBlock,
    id: Vec<i64>,
    index: Vec<i64>,
    attempt: Vec<i64>,
    partition: Vec<i64>,
    speculative: Vec<i64>,
    has_metrics: Vec<i64>,
    has_error: Vec<i64>,
    executor: Texts,
    host: Texts,
    locality: Texts,
    status: Texts,
    error: Texts,
    times: Times,
    metrics: Vec<Vec<i64>>,
    logs: &'a Logs,
}

impl Table<'_> {
    fn metric(&self, row: usize, metric: usize) -> i64 {
        shown(self.metrics[metric][row], self.status.get(row))
    }

    /// All of a task but its accumulators, which can be much more text than the rest.
    fn task(&self, row: usize) -> TaskData<'_> {
        let metric = |metric: usize| self.metric(row, metric);
        let times = &self.times;
        let status = self.status.get(row);
        let finished = matches!(status, "FAILED" | "KILLED" | "SUCCESS");
        let duration = Some(times.duration[row]).filter(|duration| *duration > 0);
        let has_metrics = self.has_metrics[row] == 1;
        let fetch_start = Some(times.fetch_start[row]).filter(|start| *start > 0);
        let executor = self.executor.get(row);
        TaskData {
            task_id: self.id[row],
            index: self.index[row],
            attempt: self.attempt[row],
            partition_id: self.partition[row],
            launch_time: json::format_date(times.launch[row]),
            result_fetch_start: fetch_start.map(json::format_date),
            duration,
            executor_id: executor,
            host: self.host.get(row),
            status,
            task_locality: self.locality.get(row),
            speculative: self.speculative[row] == 1,
            accumulator_updates: "",
            error_message: (self.has_error[row] == 1).then(|| self.error.get(row)),
            task_metrics: has_metrics.then(|| TaskMetrics::new(&metric)),
            executor_logs: self.logs.get(executor).map_or(&[], Vec::as_slice),
            scheduler_delay: match finished && has_metrics && duration.is_some() {
                true => times.scheduler_delay(row, &metric),
                false => 0,
            },
            getting_result_time: times.getting_result(row),
        }
    }
}

/// What the timeline of a stage page shows of a task. Times are in milliseconds.
#[derive(Debug, Clone, Copy)]
pub struct TaskTimes<'a> {
    pub index: i64,
    pub attempt: i64,
    pub executor: &'a str,
    pub host: &'a str,
    pub status: &'a str,
    pub launch: i64,
    pub duration: Option<i64>,
    /// `None` for a task without metrics.
    pub run_time: Option<i64>,
    pub fetch_wait: i64,
    pub shuffle_write: i64,
    pub serialization: i64,
    pub deserialization: i64,
    pub getting_result: i64,
    pub scheduler_delay: i64,
}

impl TaskRows<'_> {
    pub fn times(&self) -> impl Iterator<Item = TaskTimes<'_>> {
        self.table.iter().flat_map(|table| self.rows.iter().map(|row| table.times(*row)))
    }
}

impl Table<'_> {
    fn times(&self, row: usize) -> TaskTimes<'_> {
        let task = self.task(row);
        let metric = |metric| match self.has_metrics[row] {
            1 => self.metric(row, metric),
            _ => 0,
        };
        TaskTimes {
            index: task.index,
            attempt: task.attempt,
            executor: task.executor_id,
            host: task.host,
            status: task.status,
            launch: self.times.launch[row],
            duration: task.duration,
            run_time: (self.has_metrics[row] == 1).then(|| self.metric(row, m::RUN_TIME)),
            fetch_wait: metric(m::FETCH_WAIT),
            // Spark goes by way of a floating-point number.
            shuffle_write: (metric(m::WRITE_TIME) as f64 / 1e6) as i64,
            serialization: metric(m::SERIALIZATION_TIME),
            deserialization: metric(m::DESERIALIZE_TIME),
            getting_result: task.getting_result_time,
            scheduler_delay: task.scheduler_delay,
        }
    }
}

pub struct TaskRows<'a> {
    rows: Vec<usize>,
    table: Option<Table<'a>>,
}

impl TaskRows<'_> {
    /// Calls `write` with each task, now with its accumulators.
    fn each<E: Error>(&self, mut write: impl FnMut(&TaskData) -> Result<(), E>) -> Result<(), E> {
        let Some(table) = self.table.as_ref().filter(|_| !self.rows.is_empty()) else {
            return Ok(());
        };
        let lists = Texts::read(table.block, c::ACCUMULATORS).map_err(E::custom)?;
        for row in &self.rows {
            write(&TaskData { accumulator_updates: lists.get(*row), ..table.task(*row) })?;
        }
        Ok(())
    }
}

impl Serialize for TaskRows<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut list = serializer.serialize_seq(Some(self.rows.len()))?;
        self.each(|task| list.serialize_element(task))?;
        list.end()
    }
}

/// The same rows as an object by task ID, for a stage's details.
pub struct TasksById<'a>(pub TaskRows<'a>);

impl Serialize for TasksById<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        self.0.each(|task| map.serialize_entry(&task.task_id, task))?;
        map.end()
    }
}
