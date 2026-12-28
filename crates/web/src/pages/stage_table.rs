//! The tables of stages on several pages, after Spark's `StageTableBase`.
use super::jobs::submitted;
use crate::app::AppPage;
use crate::description;
use crate::layout::{Progress, details, progress_bar};
use crate::request::Result;
use crate::table::{Column, Table, or_message, page_number};
use crate::text::{java_order, text};
use maud::{Markup, html};
use regex::Regex;
use shs_format::proto::{RddStorageInfo, StageData};
use shs_format::text::{bytes, short_duration};
use std::cmp::Ordering;
use std::sync::LazyLock;

pub struct StageTable<'a> {
    /// Of the heading above.
    pub id: &'a str,
    pub tag: &'a str,
    /// The page that the table is on.
    pub path: &'a str,
    /// Whether to say why each stage failed.
    pub failed: bool,
    pub rdds: &'a [RddStorageInfo],
}

struct Row<'a> {
    stage: &'a StageData,
    /// From the start of the first task.
    duration: Option<i64>,
}

fn by<K: Ord>(a: &Row, b: &Row, key: impl Fn(&Row) -> K) -> Ordering {
    key(a).cmp(&key(b))
}

fn by_description(a: &Row, b: &Row) -> Ordering {
    let order = match (&a.stage.description, &b.stage.description) {
        (Some(a), Some(b)) => java_order(a, b),
        (a, b) => a.is_some().cmp(&b.is_some()),
    };
    order.then_with(|| java_order(&a.stage.name, &b.stage.name))
}

impl StageTable<'_> {
    pub fn show(&self, page: &AppPage, stages: Vec<&StageData>) -> Result<Markup> {
        let number = page_number(page.request, self.tag)?;
        if stages.is_empty() {
            return Ok(html! {});
        }
        let now = shs_api::now();
        let rows = stages.into_iter().map(|stage| {
            let end = stage.completion_time.unwrap_or(now);
            let duration = stage.first_task_launched_time.map(|start| match end > start {
                true => end - start,
                false => now - start,
            });
            Row { stage, duration }
        });
        let mut columns: Vec<Column<Row>> = vec![
            Column::new("Stage Id", "", Some(|a, b| by(a, b, |row| row.stage.stage_id))),
            Column::new("Description", "", Some(by_description)),
            Column::new(
                "Submitted",
                "",
                Some(|a, b| by(a, b, |row| row.stage.submission_time.unwrap_or(0))),
            ),
            Column::new(
                "Duration",
                DURATION,
                Some(|a, b| by(a, b, |row| row.duration.unwrap_or(-1))),
            ),
            Column::new("Tasks: Succeeded/Total", "", None),
            Column::new(
                "Input",
                "Bytes read from Hadoop or from Spark storage.",
                Some(|a, b| by(a, b, |row| row.stage.input_bytes)),
            ),
            Column::new(
                "Output",
                "Bytes written to Hadoop.",
                Some(|a, b| by(a, b, |row| row.stage.output_bytes)),
            ),
            Column::new(
                "Shuffle Read",
                SHUFFLE_READ,
                Some(|a, b| by(a, b, |row| row.stage.shuffle_read_bytes)),
            ),
            Column::new(
                "Shuffle Write",
                "Bytes and records written to disk in order to be read by a shuffle in a future \
                 stage.",
                Some(|a, b| by(a, b, |row| row.stage.shuffle_write_bytes)),
            ),
        ];
        if self.failed {
            columns.push(Column::new("Failure Reason", "", None));
        }
        let table = Table {
            tag: self.tag,
            id: &format!("{}-table", self.tag),
            class: "table table-bordered table-sm table-striped table-head-clickable \
                    table-cell-width-limited",
            columns,
            path: format!("{}?{}", page.link(self.path), page.request.other_tables(self.tag)),
            anchor: self.id,
            header_anchor: self.id,
        };
        or_message(
            "stage",
            table.show(page.request, number, rows.collect(), |row| self.row(page, row)),
        )
    }

    fn row(&self, page: &AppPage, row: &Row) -> Markup {
        let stage = &row.stage;
        let size = |size: i64| if size > 0 { bytes(size) } else { String::new() };
        let (id, attempt) = (stage.stage_id, stage.attempt_id);
        html! {
            tr id={ "stage-" (id) "-" (attempt) } {
                td { (id) @if attempt > 0 { " (retry " (attempt) ")" } }
                td { div { (self.description(page, stage)) } }
                td valign="middle" { (submitted(page, stage.submission_time)) }
                td { (row.duration.map_or("Unknown".into(), short_duration)) }
                td.progress-cell {
                    (progress_bar(&Progress {
                        started: stage.num_active_tasks,
                        completed: stage.num_complete_tasks,
                        failed: stage.num_failed_tasks,
                        skipped: 0,
                        killed: &stage.killed_tasks_summary,
                        total: stage.num_tasks,
                    }))
                }
                td { (size(stage.input_bytes)) }
                td { (size(stage.output_bytes)) }
                td { (size(stage.shuffle_read_bytes)) }
                td { (size(stage.shuffle_write_bytes)) }
                @if self.failed { (error_cell(stage.failure_reason.as_deref().unwrap_or(""))) }
            }
        }
    }

    fn description(&self, page: &AppPage, stage: &StageData) -> Markup {
        let (id, attempt) = (stage.stage_id, stage.attempt_id);
        let link = page.link(&format!("/stages/stage/?id={id}&attempt={attempt}"));
        let rdds: Vec<_> = self
            .rdds
            .iter()
            .filter(|rdd| rdd.num_cached_partitions > 0 && stage.rdd_ids.contains(&rdd.id))
            .collect();
        html! {
            @if let Some(description) = &stage.description {
                (description::show(description, &page.link("")))
            }
            " " a.name-link href=(link) { (text(&stage.name)) } " "
            @if !stage.details.is_empty() {
                (details("stage-details", html! {
                    @if !rdds.is_empty() { "RDD: " }
                    @for rdd in rdds {
                        a href=(page.link(&format!("/storage/rdd/?id={}", rdd.id))) {
                            (text(&rdd.name))
                        }
                    }
                    pre { (text(&stage.details)) }
                }))
            }
        }
    }
}

/// The short form of an error, with the rest behind "+details".
pub fn error_cell(error: &str) -> Markup {
    static CLASS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\[([A-Z][A-Z_.]+[A-Z])\]").expect("a valid pattern"));
    let class = CLASS.captures(error).and_then(|found| found.get(1)).map(|class| class.as_str());
    let short = class
        .or_else(|| error.split_once('\n').map(|(line, _)| line))
        .or_else(|| error.split_once(':').map(|(start, _)| start));
    html! {
        td {
            (text(short.unwrap_or(error)))
            @if short.is_some() {
                (details("stacktrace-details", html! { pre { (text(error)) } }))
            }
        }
    }
}

const DURATION: &str =
    "Elapsed time since the first task of the stage was launched until execution completion of
       all its tasks (Excluding the time of the stage waits to be launched after submitted).
    ";
const SHUFFLE_READ: &str =
    "Total shuffle bytes and records read (includes both data read locally and data read from
       remote executors). ";
