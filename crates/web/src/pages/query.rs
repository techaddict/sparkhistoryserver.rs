//! One SQL query, after Spark's `ExecutionPage`.
use super::jobs::{Row, duration, first_attempts, stages, tasks};
use crate::app::AppPage;
use crate::description;
use crate::layout::{Needs, app_page, arrow, foldable, folding, script, style};
use crate::plan_graph;
use crate::request::{Problem, Result, bad};
use crate::text::{escape, escape_js, java_order, text};
use crate::timeline::{most, zoom_lock};
use maud::{Markup, PreEscaped, html};
use serde_json::Value;
use shs_api::sql;
use shs_format::proto::{JobData, SqlDetail, SqlExecution};
use shs_format::text::short_duration;
use std::collections::{BTreeMap, HashMap};

const PANDAS: &str = "pandas_on_Spark.";

pub fn show(page: &AppPage) -> Result<Markup> {
    let id = page.request.param("id").filter(|id| !id.is_empty());
    let id = id.ok_or_else(|| bad("requirement failed: Missing execution id parameter"))?;
    let wrong = |_| Problem::BadNumber(format!("For input string: \"{id}\""));
    let id: i64 = id.parse().map_err(wrong)?;
    let queries = sql::executions(page.app)?;
    let content = match queries.iter().find(|query| query.id == id) {
        Some(query) => {
            let detail = sql::detail(page.app, id)?.unwrap_or_default();
            let (pandas, properties): (BTreeMap<_, _>, BTreeMap<_, _>) =
                detail.modified_configs.iter().partition(|(name, _)| name.starts_with(PANDAS));
            html! {
                (summary(page, query, &queries))
                (plan_graph(page, &detail))
                (plan_text(detail.physical_plan_description.as_deref().unwrap_or_default()))
                (jobs_table(page, query)?)
                @if !properties.is_empty() {
                    (folded(
                        "sql-properties",
                        "collapse-sql-properties",
                        "SQL / DataFrame Properties",
                        properties_table(properties.into_iter().map(own).collect()),
                    ))
                }
                @if !pandas.is_empty() {
                    (folded(
                        "pandas-on-spark-properties",
                        "collapse-pandas-on-spark-properties",
                        "Pandas API Properties",
                        properties_table(pandas.into_iter().map(as_in_python).collect()),
                    ))
                }
                br;
            }
        }
        None => html! { div { "No information to display for query " (id) } },
    };
    let needs = Needs { tables: true, timeline: true, ..Needs::default() };
    Ok(app_page(page, &format!("Details for Query {id}"), needs, content))
}

/// A script fills the table from the REST API.
fn summary(page: &AppPage, query: &SqlExecution, queries: &[SqlExecution]) -> Markup {
    let root = page.request.root;
    let parent = Some(query.root_execution_id).filter(|parent| *parent != query.id);
    let started = |other: &&SqlExecution| {
        page.request.site.settings.group_queries
            && other.root_execution_id == query.id
            && other.id != query.id
    };
    let children: Vec<_> = queries.iter().filter(started).collect();
    let link = |id: i64| html! { a href={ "?id=" (id) } { (id) } };
    let button = |id: &str, title: &str, name: &str| {
        html! {
            button id=(id) ."btn btn-sm btn-outline-secondary ms-2" type="button" title=(title) {
                (name)
            }
        }
    };
    html! {
        .mb-3 {
            table #sql-execution-table."table table-striped compact cell-border"
                style="width:100%" data-execution-id=(query.id) {}
            @if parent.is_some() || !children.is_empty() {
                ul."list-unstyled small text-muted mb-2" {
                    @if let Some(parent) = parent {
                        li { strong { "Parent Execution: " } " " (link(parent)) }
                    }
                    @if !children.is_empty() {
                        li {
                            strong { "Sub Executions: " } " "
                            @for child in children { (link(child.id)) span { "\u{a0}" } }
                        }
                    }
                }
            }
            #plan-viz-download-btn-container {
                select #plan-viz-format-select aria-label="Plan visualization download format" {
                    option value="svg" { "SVG" }
                    option value="dot" { "DOT" }
                    option value="txt" { "TXT" }
                }
                " "
                (button("plan-viz-download-btn", "Download plan visualization",
                    "\u{2b07}\u{fe0f} Download"))
                " "
                (button("copy-plan-btn", "Copy physical plan to clipboard", "\u{1f4cb} Copy Plan"))
                " "
                (button("copy-link-btn", "Copy shareable link to this execution",
                    "\u{1f517} Copy Link"))
            }
            (script(root, "sql/sql-table-utils.js"))
            (script(root, "sql/executionpage.js"))
        }
    }
}

fn plan_graph(page: &AppPage, detail: &SqlDetail) -> Markup {
    let root = page.request.root;
    let check = |id: &str, label: &str| {
        html! { div { input type="checkbox" id=(id); " " span { (label) } } }
    };
    html! {
        div {
            div {
                span data-action="togglePlanViz" {
                    h4 {
                        span #plan-viz-graph-arrow.arrow-open {} " "
                        a { "Plan Visualization" }
                    }
                }
            }
            #plan-viz-content.row {
                #plan-viz-graph-col.col-12 {
                    #plan-viz-graph {
                        (check("stageId-and-taskId-checkbox",
                            "Show the Stage ID and Task ID that corresponds to the max metric"))
                        (check("detailed-labels-checkbox",
                            "Show metrics in graph nodes (detailed mode)"))
                        #plan-viz-zoom-toolbar.plan-viz-zoom-toolbar { (search()) (zoom()) }
                    }
                }
                #plan-viz-details-col."col-4 d-none" {
                    #plan-viz-details-panel.sticky-top style="top: 4rem; z-index: 1;" {
                        .card {
                            ."card-header d-flex justify-content-between align-items-center" {
                                span #plan-viz-details-title.fw-bold { "Details" }
                                " "
                                button #plan-viz-panel-close."btn btn-sm btn-close"
                                    type="button" title="Close panel" {}
                            }
                            #plan-viz-details-body.card-body {
                                p."text-muted mb-0" { "Click a node to view details" }
                            }
                        }
                    }
                }
            }
            #plan-viz-metadata style="display:none" {
                .dot-file { (text(&plan_graph::dot(detail))) }
                .node-details { (text(&plan_graph::details(detail))) }
            }
            (style(root, "sql/spark-sql-viz.css"))
            @for file in ["d3", "dagre-d3", "graphlib-dot"] {
                (script(root, &format!("{file}.min.js")))
            }
            (script(root, "sql/spark-sql-viz.js"))
        }
    }
}

fn tool(id: &str, title: &str, name: &str) -> Markup {
    html! { button id=(id) type="button" ."btn btn-light border" title=(title) { (name) } }
}

fn search() -> Markup {
    html! {
        #plan-viz-search-collapsed."btn-group btn-group-sm me-2" role="group" aria-label="Search" {
            (tool("plan-viz-search-toggle", "Find node (/)", "\u{1f50d}"))
        }
        #plan-viz-search-expanded."input-group input-group-sm me-2 d-none" role="group"
            aria-label="Search" {
            input #plan-viz-search-input type="search" autocomplete="off"
                ."form-control form-control-sm border" placeholder="Find node..."
                aria-label="Find node";
            span #plan-viz-search-count."input-group-text bg-light" {}
            (tool("plan-viz-search-prev", "Previous match (Shift+Enter)", "↑"))
            (tool("plan-viz-search-next", "Next match (Enter)", "↓"))
            (tool("plan-viz-search-close", "Close search (Esc)", "×"))
        }
    }
}

fn zoom() -> Markup {
    html! {
        ."btn-group btn-group-sm" role="group" aria-label="Zoom controls" {
            (tool("plan-viz-zoom-out", "Zoom out (-)", "\u{2212}"))
            button #plan-viz-zoom-reset type="button" ."btn btn-light border"
                title="Reset zoom to fit (0)" {
                span #plan-viz-zoom-level { "100%" }
            }
            (tool("plan-viz-zoom-in", "Zoom in (+)", "+"))
        }
    }
}

/// Closed at first.
fn folded(target: &str, name: &str, title: &str, content: Markup) -> Markup {
    let heading = html! { h4 { (arrow(false)) " " a { (title) } } };
    html! { div { (foldable(None, target, name, false, heading, content)) } }
}

fn plan_text(plan: &str) -> Markup {
    let (first, last) = plans(plan);
    let pill = |target: &str, name: &str, class: &str| {
        html! {
            li.nav-item role="presentation" {
                button class=(class) data-bs-toggle="pill" data-bs-target=(target) type="button"
                    role="tab" { (name) }
            }
        }
    };
    let half = |name: &str, plan: &str| {
        html! {
            .col-6 {
                h6."fw-bold text-muted" { (name) }
                pre."border rounded p-2"
                    style="font-size: 0.8rem; max-height: 600px; overflow: auto;" { (text(plan)) }
            }
        }
    };
    let content = html! {
        @if first.is_empty() || last.is_empty() {
            pre { (text(plan)) }
        } @else {
            div {
                ul."nav nav-pills nav-pills-sm mb-2" role="tablist" {
                    (pill("#plan-unified-tab", "Unified", "nav-link active btn-sm"))
                    (pill("#plan-split-tab", "Split", "nav-link btn-sm"))
                }
                .tab-content {
                    #plan-unified-tab."tab-pane fade show active" role="tabpanel" {
                        pre { (text(plan)) }
                    }
                    #plan-split-tab."tab-pane fade" role="tabpanel" {
                        .row { (half("Initial Plan", &first)) (half("Final Plan", &last)) }
                    }
                }
            }
        }
    };
    folded("physical-plan-details", "collapse-plan-details", "Plan Details", content)
}

/// The initial and the final plan of a query that changed its plan while it ran.
fn plans(text: &str) -> (String, String) {
    let mut plans: [Vec<&str>; 2] = Default::default();
    let mut current = None;
    // As in Java. Rust's own also removes other spaces.
    let trim = |text: &str| text.trim_matches(|c| c <= ' ').to_owned();
    for line in text.split('\n') {
        let start = trim(line);
        // The details of the nodes come after the plans, as in "(1) Scan".
        let is_detail = start.starts_with('(')
            && start.contains(')')
            && !start.starts_with("(+")
            && !start.starts_with("(-");
        if start.contains("== Final Plan ==") {
            current = Some(1);
        } else if start.contains("== Initial Plan ==") {
            current = Some(0);
        } else if is_detail {
            current = None;
        } else if let Some(plan) = current {
            plans[plan].push(line);
        }
    }
    let [first, last] = plans.map(|lines| trim(&lines.join("\n")));
    (first, last)
}

fn jobs_table(page: &AppPage, query: &SqlExecution) -> Result<Markup> {
    let mut ids: Vec<_> = query.jobs.iter().map(|job| job.id).collect();
    if ids.is_empty() {
        return Ok(html! {});
    }
    ids.sort_unstable();
    let (all_jobs, all_stages) = (page.app.jobs()?, page.app.stages()?);
    let stages = first_attempts(&all_stages);
    // Spark may have dropped some.
    let jobs: HashMap<i32, &JobData> = all_jobs.iter().map(|job| (job.job_id, job)).collect();
    let rows = |ids: &[i32]| -> Vec<Row> {
        ids.iter().filter_map(|id| Some(Row::new(jobs.get(id)?, &stages))).collect()
    };
    let first = ids.len().saturating_sub(most(page.request.site.settings.timeline_jobs));
    let table = html! {
        (timeline(page, query.submission_time, &rows(&ids[first..])))
        .table-responsive {
            table."table table-bordered table-hover table-sm sortable" {
                thead { tr {
                    th { "Job ID" }
                    th { "Description" }
                    th { "Submitted" }
                    th { "Duration" }
                    th.sorttable_nosort { "Stages: Succeeded/Total" }
                    th.sorttable_nosort { "Tasks (for all stages): Succeeded/Total" }
                } }
                tbody { @for row in rows(&ids).iter().rev() { (job_row(page, row)) } }
            }
        }
    };
    let title = html! { "Associated Jobs (" (ids.len()) ")" };
    Ok(html! { div { (folding(None, "sql-jobs-table", "collapse-sql-jobs", title, table)) } })
}

fn job_row(page: &AppPage, row: &Row) -> Markup {
    let job = row.job;
    let link = page.link(&format!("/jobs/job/?id={}", job.job_id));
    let duration = duration(job).unwrap_or(-1);
    html! {
        tr id={ "job-" (job.job_id) } {
            td { a href=(link) { (job.job_id) } }
            td {
                (description::show(row.description(), &page.link(""))) " "
                a.name-link href=(link) { (text(row.stage_name())) }
            }
            td sorttable_customkey=(job.submission_time.unwrap_or(-1)) {
                @if let Some(time) = job.submission_time { (page.request.date(time)) }
            }
            td sorttable_customkey=(duration) {
                @if duration >= 0 { (short_duration(duration)) }
            }
            td.stage-progress-cell { (stages(job)) }
            td.progress-cell { (tasks(job)) }
        }
    }
}

/// Unlike the timeline on the page of all jobs, this one has no executors and no legend.
fn timeline(page: &AppPage, start: i64, rows: &[Row]) -> Markup {
    let now = shs_api::now();
    let event = |row: &Row| {
        let job = row.job;
        let submitted = job.submission_time?;
        let end = job.completion_time.unwrap_or(now);
        let class = match job.status.as_str() {
            "SUCCEEDED" => "succeeded",
            "FAILED" => "failed",
            "RUNNING" => "running",
            _ => "unknown",
        };
        let label = escape(row.description());
        Some(format!(
            "{{
  'className': 'job application-timeline-object {class}',
  'group': 'jobs',
  'start': new Date({submitted}),
  'end': new Date({end}),
  'content': '<div class=\"application-timeline-content\"' +
    'data-bs-html=\"true\" data-bs-toggle=\"tooltip\"' +
    'data-bs-title=\"{} (Job {id})<br>' +
    'Status: {}<br>' +
    'Duration: {}\">' +
    '{} (Job {id})</div>'
}}",
            escape_js(&escape(&label)),
            job.status,
            short_duration(end - submitted),
            escape_js(&label),
            id = job.job_id
        ))
    };
    let events: Vec<_> = rows.iter().filter_map(event).collect();
    if events.is_empty() || !page.request.site.settings.timeline {
        return html! {};
    }
    let script = format!(
        "drawApplicationTimeline([{{'id': 'jobs', 'content': '<div>Jobs</div>'}}], [{}], {start}, \
         {});",
        events.join(","),
        page.request.site.clock.offset()
    );
    html! {
        div {
            span.expand-application-timeline {
                span."expand-application-timeline-arrow arrow-closed" {} " "
                a { "Job Timeline" }
            }
            #application-timeline.collapsed {
                .control-panel { (zoom_lock("application-timeline")) }
            }
            script type="text/javascript" nonce=(page.request.nonce) { (PreEscaped(script)) }
        }
    }
}

fn properties_table(mut properties: Vec<(String, String)>) -> Markup {
    properties.sort_by(|a, b| java_order(&a.0, &b.0).then_with(|| java_order(&a.1, &b.1)));
    html! {
        .table-responsive {
            table."table table-bordered table-hover table-sm table-striped sortable" {
                thead { @for name in ["Name", "Value"] { th width="50.0%" class="" { (name) } } }
                tbody { @for (name, value) in properties {
                    tr { td { (text(&name)) } td { (text(&value)) } }
                } }
            }
        }
    }
}

fn own((name, value): (&String, &String)) -> (String, String) {
    (name.clone(), value.clone())
}

/// The value is JSON. Spark ignores what comes after it.
fn as_in_python((name, value): (&String, &String)) -> (String, String) {
    let shown = match serde_json::Deserializer::from_str(value).into_iter().next() {
        Some(Ok(Value::Null)) => "None".into(),
        Some(Ok(Value::Bool(true))) => "True".into(),
        Some(Ok(Value::Bool(false))) => "False".into(),
        Some(Ok(Value::String(text))) => format!("'{text}'"),
        _ => value.clone(),
    };
    (name.strip_prefix(PANDAS).unwrap_or(name).to_owned(), shown)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plans_are_found_in_the_text() {
        let text = "== Final Plan ==\n\u{a0}(2) keep?\n\t(3) Scan\n== Initial Plan ==\n a \n";
        assert_eq!(plans(text), ("a".into(), "\u{a0}(2) keep?".into()));
    }

    #[test]
    fn settings_of_pandas_look_as_in_python() {
        for (value, shown) in [
            ("null null", "None"),
            ("true x", "True"),
            ("false", "False"),
            ("\"a\" b", "'a'"),
            ("7", "7"),
            ("", ""),
        ] {
            let name = format!("{PANDAS}a");
            assert_eq!(as_in_python((&name, &value.into())), ("a".into(), shown.into()));
        }
    }
}
