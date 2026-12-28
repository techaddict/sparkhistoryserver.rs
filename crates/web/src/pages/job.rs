//! One job, after Spark's `JobPage`.
use super::jobs::{formatted_duration, submitted};
use super::stage_table::StageTable;
use crate::app::AppPage;
use crate::graph;
use crate::layout::{Needs, app_page, fact, folding};
use crate::request::Result;
use crate::table::required_number;
use crate::text::text;
use crate::timeline::{self, Event};
use maud::{Markup, html};
use shs_format::proto::{JobData, StageData};

pub fn show(page: &AppPage) -> Result<Markup> {
    let id = required_number(page.request, "id")?;
    let title = format!("Details for Job {id}");
    let Some(job) = page.app.jobs()?.into_iter().find(|job| job.job_id == id) else {
        let content = html! { #no-info { p { "No information to display for job " (id) } } };
        return Ok(app_page(page, &title, Needs::default(), content));
    };
    let ended = job.status != "RUNNING";
    let all = page.app.stages()?;
    let rdds = page.app.rdds()?.rdds;
    let (mut active, mut waiting) = (Vec::new(), Vec::new());
    let (mut completed, mut failed) = (Vec::new(), Vec::new());
    for id in &job.stage_ids {
        let last = all.iter().filter(|stage| stage.stage_id == *id).max_by_key(|s| s.attempt_id);
        let stage = last.cloned().unwrap_or_else(|| unknown_stage(*id));
        let list = match (stage.submission_time, stage.completion_time) {
            (None, _) => &mut waiting,
            (_, None) => &mut active,
            _ if stage.status == "FAILED" => &mut failed,
            _ => &mut completed,
        };
        list.push(stage);
    }

    let shown = || [&active, &completed, &failed].into_iter().flatten();
    let events = shown().map(|stage| Event {
        label: format!("Stage {}.{}", stage.stage_id, stage.attempt_id),
        description: stage.name.clone(),
        status: stage.status.clone(),
        submitted: stage.submission_time.unwrap_or_default(),
        completed: stage.completion_time,
    });
    let timeline = timeline::show(
        page,
        &timeline::STAGES,
        events.collect(),
        shown().count(),
        page.request.site.settings.timeline_stages,
        &page.app.executors()?.executors,
    );
    let graph = job_graph(page, &job)?;

    let (waiting_id, waiting_title) =
        if ended { ("skipped", "Skipped") } else { ("pending", "Pending") };
    // Where the skipped stages go depends on whether the job has ended.
    let mut lists = vec![
        ("active", "Active", "activeStage", "activeStages", active),
        ("completed", "Completed", "completedStage", "completedStages", completed),
        ("failed", "Failed", "failedStage", "failedStages", failed),
    ];
    let position = if ended { 2 } else { 1 };
    lists.insert(
        position,
        (waiting_id, waiting_title, "pendingStage", "pendingOrSkippedStages", waiting),
    );
    let (mut facts, mut tables) = (html! {}, html! {});
    for (id, title, tag, name, stages) in lists {
        let count = stages.len();
        let table = StageTable { id, tag, path: "/jobs/job/", failed: id == "failed", rdds: &rdds };
        let table = table.show(page, stages)?;
        if count == 0 {
            continue;
        }
        facts = html! {
            (facts)
            li { a href={ "#" (id) } { strong { (title) " Stages:" } } " " (count) }
        };
        let target = format!("aggregated-{id}Stages");
        let title = html! { (title) " Stages (" (count) ")" };
        let name = format!("collapse-aggregated-{name}");
        tables = html! { (tables) (folding(Some(id), &target, &name, title, table)) };
    }
    let content = html! {
        div { ul.list-unstyled {
            (fact("Status:", html! { (job.status) }))
            (fact("Submitted:", html! { (submitted(page, job.submission_time)) }))
            (fact("Duration:", html! { (formatted_duration(&job)) }))
            @if let Some(query) = job.sql_execution_id {
                (fact("Associated SQL Query: ", html! {
                    a href=(page.link(&format!("/SQL/execution/?id={query}"))) { (query) }
                }))
            }
            @if let Some(group) = &job.job_group { (fact("Job Group:", text(group))) }
            (facts)
        } }
        (timeline) (graph) (tables)
    };
    let needs = Needs { graph: true, timeline: true, ..Needs::default() };
    Ok(app_page(page, &title, needs, content))
}

fn job_graph(page: &AppPage, job: &JobData) -> Result<Markup> {
    let mut ids = job.stage_ids.clone();
    ids.sort_unstable();
    let graphs: Option<Vec<_>> = page.app.graphs(&ids)?.into_iter().collect();
    let Some(mut graphs) = graphs else {
        return Ok(html! {
            #no-info {
                p { "No DAG visualization information to display for job " (job.job_id) }
            }
        });
    };
    for (id, graph) in ids.iter().zip(&mut graphs) {
        if let Some(stage) = graph.clusters.first_mut()
            && job.skipped_stages.contains(id)
            && !stage.name.contains("skipped")
        {
            stage.name.push_str(" (skipped)");
        }
    }
    Ok(graph::show(&graphs, true))
}

/// A stage that never started, or that Spark dropped.
fn unknown_stage(id: i32) -> StageData {
    StageData {
        status: "PENDING".into(),
        stage_id: id,
        name: "Unknown".into(),
        details: "Unknown".into(),
        ..StageData::default()
    }
}
