//! The list of jobs, after Spark's `AllJobsPage`.
use crate::app::{AppPage, end_time};
use crate::description;
use crate::layout::{Needs, Progress, app_page_with_help, fact, folding, progress_bar};
use crate::request::Result;
use crate::table::{Column, Table, UNKNOWN, or_message, page_number};
use crate::text::{java_order, text};
use crate::timeline::{self, Event};
use maud::{Markup, html};
use shs_format::proto::{JobData, StageData};
use shs_format::text::short_duration;
use std::collections::HashMap;

/// A job with its last stage, which gives it a name.
pub struct Row<'a> {
    pub job: &'a JobData,
    stage: Option<&'a StageData>,
}

impl<'a> Row<'a> {
    /// `stages` are the first attempts by ID.
    pub fn new(job: &'a JobData, stages: &HashMap<i32, &'a StageData>) -> Self {
        let last = job.stage_ids.iter().max();
        Self { job, stage: last.and_then(|id| stages.get(id)).copied() }
    }

    pub fn stage_name(&self) -> &str {
        self.stage.map_or("", |stage| &stage.name)
    }

    fn stage_description(&self) -> &str {
        self.stage.and_then(|stage| stage.description.as_deref()).unwrap_or(&self.job.name)
    }

    pub fn description(&self) -> &str {
        self.job.description.as_deref().unwrap_or_else(|| self.stage_description())
    }

    fn duration(&self) -> i64 {
        duration(self.job).unwrap_or(-1)
    }
}

pub fn first_attempts(stages: &[StageData]) -> HashMap<i32, &StageData> {
    stages.iter().filter(|stage| stage.attempt_id == 0).map(|s| (s.stage_id, s)).collect()
}

pub fn duration(job: &JobData) -> Option<i64> {
    Some(job.completion_time.unwrap_or_else(shs_api::now) - job.submission_time?)
}

pub fn show(page: &AppPage) -> Result<Markup> {
    let app = page.app;
    let mut jobs = app.jobs()?;
    jobs.reverse();
    let stages = app.stages()?;
    let first_attempts = first_attempts(&stages);
    let rows = |status: fn(&str) -> bool| -> Vec<Row> {
        let jobs = jobs.iter().filter(|job| status(&job.status));
        jobs.map(|job| Row::new(job, &first_attempts)).collect()
    };
    let active = rows(|status| status != "SUCCEEDED" && status != "FAILED");
    let completed = rows(|status| status == "SUCCEEDED");
    let failed = rows(|status| status == "FAILED");

    let known = [&active, &completed, &failed].into_iter().flatten();
    let events = known.filter_map(|row| {
        let submitted = row.job.submission_time.filter(|_| row.job.status != "UNKNOWN")?;
        Some(Event {
            label: format!("Job {}", row.job.job_id),
            description: row.description(),
            status: &row.job.status,
            submitted,
            completed: row.job.completion_time,
        })
    });
    let timeline = timeline::show(
        page,
        &timeline::JOBS,
        events.collect(),
        jobs.len(),
        page.request.site.settings.timeline_jobs,
        &app.executors()?.executors,
    );

    let completed_count = match (completed.len(), app.info.succeeded_jobs) {
        (shown, all) if shown as i64 == i64::from(all) => shown.to_string(),
        (shown, all) => format!("{all}, only showing {shown}"),
    };
    let lists = [
        ("active", "Active", active.len().to_string(), active),
        ("completed", "Completed", completed_count, completed),
        ("failed", "Failed", failed.len().to_string(), failed),
    ];
    let mut facts = summary(page)?;
    let mut tables = html! {};
    for (id, title, count, rows) in lists {
        let tag = format!("{id}Job");
        let number = page_number(page.request, &tag)?;
        if rows.is_empty() {
            continue;
        }
        facts = html! {
            (facts)
            li id=[(id == "completed").then_some("completed-summary")] {
                a href={ "#" (id) } { strong { (title) " Jobs:" } } " " (count)
            }
        };
        let table = table(page, id, &tag, number, rows)?;
        let title = html! { (title) " Jobs (" (count) ")" };
        let name = format!("collapse-aggregated-{id}Jobs");
        tables = html! {
            (tables)
            (folding(Some(id), &format!("aggregated-{id}Jobs"), &name, title, table))
        };
    }
    let content = html! { div { ul.list-unstyled { (facts) } } (timeline) (tables) };
    let help = "A job is triggered by an action, like count() or saveAsTextFile(). \
                Click on a job to see information about the stages of tasks inside it.";
    let needs = Needs { timeline: true, ..Needs::default() };
    Ok(app_page_with_help(page, "Spark Jobs", help, needs, content))
}

fn summary(page: &AppPage) -> Result<Markup> {
    let info = &page.app.info;
    let end = end_time(page.app);
    let environment = page.app.environment()?.unwrap_or_default();
    let mode = environment.spark_properties.get("spark.scheduler.mode");
    Ok(html! {
        (fact("User:", text(&info.spark_user)))
        (fact("Started At:", html! { (page.request.date(info.start_time)) }))
        (fact("Total Uptime:", html! {
            @if end > 0 { (short_duration(end - info.start_time)) }
        }))
        @if let Some(code) = info.exit_code.filter(|code| *code != 0) {
            (fact("Exit Code:", html! { (code) }))
        }
        (fact("Scheduling Mode: ", html! {
            @match mode { Some(mode) => (text(&mode.to_uppercase())), None => "Unknown" }
        }))
    })
}

fn table(page: &AppPage, id: &str, tag: &str, number: i32, rows: Vec<Row>) -> Result<Markup> {
    let has_group = rows.iter().any(|row| row.job.job_group.is_some());
    let id_column = if has_group { "Job Id (Job Group)" } else { "Job Id" };
    let table = Table::<Row> {
        tag,
        id: &format!("{tag}-table"),
        class: "table table-bordered table-sm table-striped table-head-clickable \
                table-cell-width-limited",
        columns: vec![
            Column::new(id_column, "", Some(|a, b| a.job.job_id.cmp(&b.job.job_id))),
            Column::new(
                "Description",
                "",
                Some(|a, b| {
                    java_order(a.stage_description(), b.stage_description())
                        .then_with(|| java_order(a.stage_name(), b.stage_name()))
                }),
            ),
            Column::new(
                "Submitted",
                "",
                Some(|a, b| {
                    let time = |row: &Row| row.job.submission_time.unwrap_or(-1);
                    time(a).cmp(&time(b))
                }),
            ),
            Column::new(
                "Duration",
                "Elapsed time since the job was submitted until execution completion of all its \
                 stages.",
                Some(|a, b| a.duration().cmp(&b.duration())),
            ),
            Column::new("Stages: Succeeded/Total", "", None),
            Column::new("Tasks (for all stages): Succeeded/Total", "", None),
        ],
        default_sort: id_column,
        complaints: UNKNOWN,
        path: format!("{}?{}", page.link("/jobs/"), page.request.other_tables(tag)),
        anchor: id,
        header_anchor: id,
    };
    or_message("job", table.show(page.request, number, rows, |row| show_row(page, row)))
}

fn show_row(page: &AppPage, row: &Row) -> Markup {
    let job = row.job;
    html! {
        tr id={ "job-" (job.job_id) } {
            td { (job.job_id) @if let Some(group) = &job.job_group { " (" (text(group)) ")" } }
            td {
                (description::show(row.description(), &page.link(""))) " "
                a.name-link href=(page.link(&format!("/jobs/job/?id={}", job.job_id))) {
                    (text(row.stage_name()))
                }
            }
            td { (submitted(page, job.submission_time)) }
            td { (formatted_duration(job)) }
            td.stage-progress-cell { (stages(job)) }
            td.progress-cell {
                (tasks(job))
            }
        }
    }
}

pub fn tasks(job: &JobData) -> Markup {
    progress_bar(&Progress {
        started: job.num_active_tasks,
        completed: job.num_completed_indices,
        failed: job.num_failed_tasks,
        skipped: job.num_skipped_tasks,
        killed: &job.killed_tasks_summary,
        total: job.num_tasks.wrapping_sub(job.num_skipped_tasks),
    })
}

/// How many of its stages are done.
pub fn stages(job: &JobData) -> Markup {
    let ended = |count: i32, what: &str| match count {
        1.. => format!(" ({count} {what})"),
        _ => String::new(),
    };
    html! {
        (job.num_completed_stages) "/"
        (job.stage_ids.len() as i64 - i64::from(job.num_skipped_stages))
        (ended(job.num_failed_stages, "failed"))
        (ended(job.num_skipped_stages, "skipped"))
    }
}

pub fn submitted(page: &AppPage, time: Option<i64>) -> String {
    time.map_or("Unknown".into(), |time| page.request.date(time))
}

pub fn formatted_duration(job: &JobData) -> String {
    duration(job).map_or("Unknown".into(), short_duration)
}
