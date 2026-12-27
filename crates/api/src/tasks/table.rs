//! The task table of a stage page, after Spark's `taskTable`. The page asks for one part at a time.
use super::{Logs, Order, Sort, Table, TaskData, TaskRows, Tasks};
use crate::query::Query;
use crate::response::{Failure, Reply, json};
use percent_encoding::percent_decode_str;
use serde::Serialize;
use shs_format::columns::{self as c, metric as m};
use shs_format::text::{bytes, clock_time, java_date, short_duration};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Answer<'a> {
    aa_data: TaskRows<'a>,
    records_total: &'a str,
    records_filtered: String,
}

/// A missing or bad parameter is an error of the server in Spark.
fn text<'a>(query: &'a Query, name: &str) -> Result<&'a str, Failure> {
    query.first(name).ok_or_else(|| Failure(500, format!("no {name}")))
}

fn number(query: &Query, name: &str) -> Result<i32, Failure> {
    let text = text(query, name)?;
    text.parse().map_err(|_| Failure(500, format!("{name} is not a number: {text}")))
}

/// Decodes until nothing changes, as Spark does for proxies that encode the parameters once more.
fn decoded(text: &str) -> String {
    let mut text = text.to_owned();
    loop {
        let spaced = text.replace('+', " ");
        let next = percent_decode_str(&spaced).decode_utf8_lossy().into_owned();
        if next == text {
            return text;
        }
        text = next;
    }
}

pub fn answer(tasks: &Tasks, logs: &Logs, query: &Query) -> Reply {
    let total = text(query, "numTasks")?;
    let count = number(query, "numTasks")?;
    let column = decoded(text(query, "columnNameToSort")?);
    let sort = column_sort(&column)
        .ok_or_else(|| Failure(500, format!("Invalid sort column: {column}")))?;
    let ascending =
        query.first("order[0][dir]").is_some_and(|order| order.eq_ignore_ascii_case("asc"));
    let order = Order { sort, descending: !ascending };
    let search = query.given("search[value]").map(str::to_lowercase);
    let (start, length) = match search {
        Some(_) => (0, count), // the search covers all tasks
        None => (number(query, "start")?, number(query, "length")?),
    };
    if length <= 0 {
        return Err(Failure(500, "max must be positive.".into()));
    }
    let rows = tasks.page(order, &[], start.max(0) as usize, length as usize)?;
    let mut aa_data = tasks.view(rows, logs)?;
    let mut records_filtered = total.to_owned();
    if let Some(search) = search
        && !aa_data.rows.is_empty()
    {
        aa_data.keep_matches(&search);
        records_filtered = aa_data.rows.len().to_string();
        if !aa_data.rows.is_empty() {
            let (start, length) = (number(query, "start")?, number(query, "length")?);
            let end = start.saturating_add(length).max(0) as usize;
            aa_data.rows.truncate(end);
            aa_data.rows.drain(..aa_data.rows.len().min(start.max(0) as usize));
        }
    }
    json(&Answer { aa_data, records_total: total, records_filtered })
}

/// By the name in the table's header.
pub fn column_sort(name: &str) -> Option<Sort> {
    Some(match name {
        "ID" => Sort::Id,
        "Index" => Sort::Number(c::PARTITION),
        "Attempt" => Sort::Number(c::ATTEMPT),
        "Status" => Sort::Text(c::STATUS),
        "Locality Level" => Sort::Text(c::LOCALITY),
        "Executor ID" => Sort::Text(c::EXECUTOR),
        "Host" => Sort::Text(c::HOST),
        "Launch Time" => Sort::Number(c::LAUNCH),
        "Duration" => Sort::Metric(m::RUN_TIME),
        "Scheduler Delay" => Sort::SchedulerDelay,
        "Task Deserialization Time" => Sort::Metric(m::DESERIALIZE_TIME),
        "GC Time" => Sort::Metric(m::GC_TIME),
        "Result Serialization Time" => Sort::Metric(m::SERIALIZATION_TIME),
        "Getting Result Time" => Sort::GettingResult,
        "Peak Execution Memory" => Sort::Metric(m::PEAK_MEMORY),
        "Accumulators" => Sort::Accumulators,
        "Input Size / Records" => Sort::Metric(m::INPUT_BYTES),
        "Output Size / Records" => Sort::Metric(m::OUTPUT_BYTES),
        "Shuffle Read Fetch Wait Time" => Sort::Metric(m::FETCH_WAIT),
        "Shuffle Read Size / Records" => Sort::ShuffleRead,
        "Shuffle Remote Reads" => Sort::Metric(m::REMOTE_BYTES),
        "Shuffle Write Time" => Sort::Metric(m::WRITE_TIME),
        "Shuffle Write Size / Records" => Sort::Metric(m::WRITE_BYTES),
        "Spill (Memory)" => Sort::Metric(m::MEMORY_SPILLED),
        "Spill (Disk)" => Sort::Metric(m::DISK_SPILLED),
        "Errors" => Sort::Text(c::ERROR),
        // There is nothing to sort logs by.
        name if name.eq_ignore_ascii_case("Logs") => Sort::Number(c::PARTITION),
        _ => return None,
    })
}

impl TaskRows<'_> {
    /// Keeps the rows that show `search`, which is in lower case.
    fn keep_matches(&mut self, search: &str) {
        let Some(table) = &self.table else { return };
        self.rows.retain(|row| table.matches(*row, search));
    }
}

impl Table<'_> {
    fn matches(&self, row: usize, search: &str) -> bool {
        let task: TaskData = self.task(row);
        let has = |text: &str| text.to_lowercase().contains(search);
        let time = |value| has(&short_duration(value));
        let fetch_start = self.times.fetch_start[row];
        [task.task_id, task.index, task.attempt].iter().any(|number| has(&number.to_string()))
            || has(&clock_time(self.times.launch[row]))
            // Spark puts "d" where a task has no such value.
            || has(&if fetch_start > 0 { java_date(fetch_start) } else { "d".into() })
            || [task.executor_id, task.host, task.status, task.task_locality].into_iter().any(has)
            || has(if task.speculative { "true" } else { "false" })
            || has(task.error_message.unwrap_or("d"))
            || (task.task_metrics.is_some() && self.metrics_match(row, &has))
            || time(task.scheduler_delay)
            || time(task.getting_result_time)
    }

    fn metrics_match(&self, row: usize, has: &impl Fn(&str) -> bool) -> bool {
        let get = |metric: usize| self.metric(row, metric);
        let times = [
            get(m::DESERIALIZE_TIME),
            get(m::RUN_TIME),
            get(m::GC_TIME),
            get(m::SERIALIZATION_TIME),
            get(m::FETCH_WAIT),
            get(m::WRITE_TIME) / 1_000_000,
        ];
        let sizes = [
            get(m::MEMORY_SPILLED),
            get(m::DISK_SPILLED),
            get(m::PEAK_MEMORY),
            get(m::INPUT_BYTES),
            get(m::OUTPUT_BYTES),
            get(m::REMOTE_BYTES),
            get(m::LOCAL_BYTES) + get(m::REMOTE_BYTES),
            get(m::WRITE_BYTES),
        ];
        let counts =
            [m::INPUT_RECORDS, m::OUTPUT_RECORDS, m::READ_RECORDS, m::WRITE_RECORDS].map(get);
        times.into_iter().any(|time| has(&short_duration(time)))
            || sizes.into_iter().any(|size| has(&bytes(size)))
            || counts.iter().any(|count| has(&count.to_string()))
    }
}
