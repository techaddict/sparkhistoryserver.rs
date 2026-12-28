//! "Event Timeline": the calls that draw the charts of jobs, stages and executors. The drawing
//! library takes the texts as HTML, so they are escaped for that and then for JavaScript.
use crate::app::AppPage;
use crate::description;
use crate::layout::tooltip_link;
use crate::text::{escape, escape_js};
use maud::{Markup, PreEscaped, html};
use shs_format::proto::ExecutorSummary;

/// The timeline of all jobs, or that of the stages of one job.
pub struct Kind {
    /// In names of classes and elements.
    pub name: &'static str,
    pub function: &'static str,
    /// Of the group, such as `jobs`.
    pub group: &'static str,
    pub title: &'static str,
    pub help: &'static str,
    /// Class and name of each color.
    pub legend: [(&'static str, &'static str); 3],
}

pub const JOBS: Kind = Kind {
    name: "application-timeline",
    function: "drawApplicationTimeline",
    group: "jobs",
    title: "Jobs",
    help: "Shows when jobs started and ended and when executors joined or left. Drag to scroll.
       Click Enable Zooming and use mouse wheel to zoom in/out.",
    legend: [
        ("succeeded-job-legend", "Succeeded"),
        ("failed-job-legend", "Failed"),
        ("running-job-legend", "Running"),
    ],
};

pub const STAGES: Kind = Kind {
    name: "job-timeline",
    function: "drawJobTimeline",
    group: "stages",
    title: "Stages",
    help: "Shows when stages started and ended and when executors joined or left. Drag to scroll.
       Click Enable Zooming and use mouse wheel to zoom in/out.",
    legend: [
        ("completed-stage-legend", "Completed"),
        ("failed-stage-legend", "Failed"),
        ("active-stage-legend", "Active"),
    ],
};

/// A job or a stage.
pub struct Event<'a> {
    /// As in `Job 3`.
    pub label: String,
    /// Can hold HTML if it is that of a job.
    pub description: &'a str,
    /// In capital letters.
    pub status: &'a str,
    pub submitted: i64,
    pub completed: Option<i64>,
}

impl Event<'_> {
    fn script(&self, kind: &Kind, page: &AppPage, now: i64) -> String {
        let label = &self.label;
        let (class, description) = match kind.group {
            "jobs" => ("job", description::plain(self.description)),
            _ => ("stage", self.description.to_owned()),
        };
        let description = escape(&description);
        let tooltip = escape_js(&escape(&description));
        let description = escape_js(&description);
        let completed = self.completed.unwrap_or(now);
        let completed_text = match self.status {
            "RUNNING" => String::new(),
            _ => format!("<br>Completed: {}", page.request.date(completed)),
        };
        format!(
            "{{
  'className': '{class} {name}-object {}',
  'group': '{}',
  'start': new Date({}),
  'end': new Date({completed}),
  'content': '<div class=\"{name}-content\" data-bs-html=\"true\" data-bs-toggle=\"tooltip\"' +
    'data-bs-title=\"{tooltip} ({label})<br>Status: {}<br>' +
    'Submitted: {}{completed_text}\">' +
    '{description} ({label})</div>'
}}",
            self.status.to_ascii_lowercase(),
            kind.group,
            self.submitted,
            self.status,
            page.request.date(self.submitted),
            name = kind.name,
        )
    }
}

/// Executors with their comings and goings.
fn executor_scripts(executors: &[ExecutorSummary], page: &AppPage) -> Vec<String> {
    let mut executors: Vec<_> = executors.iter().collect();
    executors.sort_by_key(|executor| executor.remove_time.unwrap_or(executor.add_time));
    let limit = most(page.request.site.settings.timeline_executors);
    let first = executors.len().saturating_sub(limit);
    let mut events = Vec::new();
    for executor in &executors[first..] {
        let id = escape(&executor.id);
        let (tooltip, id) = (escape_js(&escape(&id)), escape_js(&id));
        let mut add = |what: &str, title: &str, time: i64, reason: &str| {
            events.push(format!(
                "{{
  'className': 'executor {what}',
  'group': 'executors',
  'start': new Date({time}),
  'content': '<div class=\"executor-event-content\" data-bs-toggle=\"tooltip\"' +
    'data-bs-title=\"Executor {tooltip}<br>{title} at {}{reason}\"' +
    'data-bs-html=\"true\">Executor {id} {what}</div>'
}}",
                page.request.date(time)
            ));
        };
        add("added", "Added", executor.add_time, "");
        if let Some(time) = executor.remove_time {
            let reason = executor.remove_reason.as_ref().map(|reason| {
                let reason = escape(&escape(&reason.replace('\n', " ")));
                format!("<br>Reason: {}", escape_js(&reason))
            });
            add("removed", "Removed", time, &reason.unwrap_or_default());
        }
    }
    events
}

/// A limit below 0 leaves nothing, as in Spark.
pub fn most(limit: i32) -> usize {
    limit.max(0) as usize
}

fn legend(entries: &[(&str, &str)]) -> String {
    let rows = entries.iter().enumerate().map(|(at, (class, name))| {
        let y = 5 + 25 * at;
        format!(
            "<rect class=\"{class}\" x=\"5px\" y=\"{y}px\" width=\"20px\" height=\"15px\" \
             rx=\"2px\" ry=\"2px\"></rect><text x=\"35px\" y=\"{}px\">{name}</text>",
            y + 12
        )
    });
    let height = 5 + 25 * entries.len() + if entries.len() == 3 { 5 } else { 0 };
    let rows: String = rows.collect();
    format!(
        "<div class=\"legend-area\"><svg width=\"150px\" height=\"{height}px\">{rows}</svg></div>"
    )
}

/// `events` are those with a start.
pub fn show(
    page: &AppPage,
    kind: &Kind,
    mut events: Vec<Event>,
    count: usize,
    limit: i32,
    executors: &[ExecutorSummary],
) -> Markup {
    let settings = &page.request.site.settings;
    if !settings.timeline {
        return html! {};
    }
    let now = shs_api::now();
    events.sort_by_key(|event| (event.completed.unwrap_or(now), event.submitted));
    let first = events.len().saturating_sub(most(limit));
    let mut scripts: Vec<_> =
        events[first..].iter().map(|event| event.script(kind, page, now)).collect();
    scripts.extend(executor_scripts(executors, page));
    let groups = [
        (
            "executors",
            "Executors",
            legend(&[("executor-added-legend", "Added"), ("executor-removed-legend", "Removed")]),
        ),
        (kind.group, kind.title, legend(&kind.legend)),
    ];
    let groups = groups.map(|(id, title, legend)| {
        format!("{{ 'id': '{id}', 'content': '<div>{title}</div>{legend}' }}")
    });
    let script = format!(
        "{}([{}], [{}], {}, {});",
        kind.function,
        groups.join(", "),
        scripts.join(","),
        page.app.info.start_time,
        page.request.site.clock.offset()
    );
    let too_many = |limit: i32, count: usize, what: &str| {
        html! { @if i64::from(limit) < count as i64 {
            div { strong {
                "Only the most recent " (limit) " " (what) " (of " (count) " total) are shown."
            } }
        } }
    };
    let whats = format!("submitted/completed {}", kind.group);
    html! {
        span class={ "expand-" (kind.name) } {
            span."arrow-closed".{ "expand-" (kind.name) "-arrow" } {} " "
            (tooltip_link("Event Timeline", kind.help))
        }
        #(kind.name).collapsed {
            (too_many(limit, count, &whats))
            (too_many(settings.timeline_executors, executors.len(), "added/removed executors"))
            .control-panel { (zoom_lock(kind.name)) }
        }
        script type="text/javascript" nonce=(page.request.nonce) { (PreEscaped(script)) }
    }
}

pub fn zoom_lock(name: &str) -> Markup {
    html! {
        div id={ (name) "-zoom-lock" } { input type="checkbox"; " " span { "Enable zooming" } }
    }
}
