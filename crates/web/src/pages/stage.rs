//! One stage, after Spark's `StagePage`. Its scripts load the tables from the REST API.
use super::jobs::submitted;
use crate::app::AppPage;
use crate::graph;
use crate::layout::{Needs, app_page, fact, module};
use crate::request::{Result, bad, decode};
use crate::table::required_number;
use crate::text::{double, escape, escape_js};
use crate::timeline::{most, zoom_lock};
use maud::{Markup, PreEscaped, html};
use shs_api::tasks::table::column_sort;
use shs_api::tasks::{Order, TaskTimes, Tasks};
use shs_format::proto::StageData;
use shs_format::text::{bytes, short_duration};
use shs_replay::scala_order::{Table, hash_str};
use std::cmp::Reverse;
use std::collections::BTreeMap;

pub fn show(page: &AppPage) -> Result<Markup> {
    let request = page.request;
    request.required("id")?;
    request.required("attempt")?;
    let chart_page = request.number("task.eventTimelinePageNumber", 1)?;
    let chart_size = request.number("task.eventTimelinePageSize", 100)?;
    let sort = request.param("task.sort").map_or(Ok("Index".into()), decode)?;
    let descending = request.flag("task.desc")?.unwrap_or(false);
    request.number("task.pageSize", 100)?;
    let id = required_number(request, "id")?;
    let attempt = required_number(request, "attempt")?;

    let title = format!("Details for Stage {id} (Attempt {attempt})");
    let mut stages = page.app.stages()?.into_iter();
    let Some(stage) = stages.find(|stage| (stage.stage_id, stage.attempt_id) == (id, attempt))
    else {
        let content = html! {
            #no-info {
                p { "No information to display for Stage " (id) " (Attempt " (attempt) ")" }
            }
        };
        return Ok(app_page(page, &title, Needs::default(), content));
    };
    let total = [
        stage.num_active_tasks,
        stage.num_complete_tasks,
        stage.num_failed_tasks,
        stage.num_killed_tasks,
    ];
    let total = total.into_iter().fold(0, i32::wrapping_add);
    if total == 0 {
        let content = html! {
            div {
                h4 { "Summary Metrics" } " No tasks have started yet "
                h4 { "Tasks" } " No tasks have started yet "
            }
        };
        return Ok(app_page(page, &title, Needs::default(), content));
    }
    let graphs = page.app.graphs(&[id])?.into_iter().flatten();
    let graphs: Vec<_> = graphs.map(|graph| (graph, false)).collect();
    let chart = Chart::new(total, chart_page, chart_size);
    let content = html! {
        (summary(page, &stage))
        (graph::show(&graphs, false))
        #showAdditionalMetrics {}
        @if request.site.settings.timeline {
            @let invalid = || bad(format!("Invalid sort column: {sort}"));
            @let sort = column_sort(&sort).ok_or_else(invalid)?;
            (timeline(page, &stage, &chart, Order { sort, descending })?)
        }
        #parent-container {
            (module(request.root, "utils.js"))
            (module(request.root, "stagepage.js"))
            script type="module" nonce=(request.nonce) {
                (PreEscaped(format!(
                    "import {{setTaskThreadDumpEnabled}} from \"{}/static/stagepage.js\";\n\
                     setTaskThreadDumpEnabled(false);",
                    request.root
                )))
            }
        }
    };
    Ok(app_page(page, &title, Needs { graph: true, tables: true, timeline: true }, content))
}

fn summary(page: &AppPage, stage: &StageData) -> Markup {
    let duration = stage
        .submission_time
        .map(|start| stage.completion_time.unwrap_or_else(shs_api::now) - start);
    let amount =
        |name: &str, size: i64, records: i64| fact(name, html! { (bytes(size)) " / " (records) });
    let mut jobs = stage.job_ids.clone();
    jobs.sort_unstable();
    html! {
        div { ul.list-unstyled {
            (fact("Submitted:", html! { (submitted(page, stage.submission_time)) }))
            (fact("Duration", html! { (duration.map_or("Unknown".into(), short_duration)) }))
            (fact("Resource Profile Id: ", html! { (stage.resource_profile_id) }))
            (fact("Total Time Across All Tasks: ", html! {
                (short_duration(stage.executor_run_time))
            }))
            (fact("Locality Level Summary: ", html! { (locality(&stage.locality)) }))
            @if stage.input_bytes > 0 || stage.input_records > 0 {
                (amount("Input Size / Records: ", stage.input_bytes, stage.input_records))
            }
            @if stage.output_bytes > 0 || stage.output_records > 0 {
                (amount("Output Size / Records: ", stage.output_bytes, stage.output_records))
            }
            @if stage.shuffle_read_bytes > 0 {
                (amount(
                    "Shuffle Read Size / Records: ",
                    stage.shuffle_read_bytes,
                    stage.shuffle_read_records,
                ))
            }
            @if stage.shuffle_write_bytes > 0 {
                (amount(
                    "Shuffle Write Size / Records: ",
                    stage.shuffle_write_bytes,
                    stage.shuffle_write_records,
                ))
            }
            @if stage.disk_bytes_spilled > 0 || stage.memory_bytes_spilled > 0 {
                (fact("Spill (Memory): ", html! { (bytes(stage.memory_bytes_spilled)) }))
                (fact("Spill (Disk): ", html! { (bytes(stage.disk_bytes_spilled)) }))
            }
            @if !jobs.is_empty() {
                (fact("Associated Job Ids: ", html! {
                    @for job in jobs {
                        a href=(page.link(&format!("/jobs/job/?id={job}"))) { (job) }
                        span { (PreEscaped("&nbsp;")) }
                    }
                }))
            }
        } }
    }
}

fn locality(counts: &BTreeMap<String, i64>) -> String {
    let names = [
        ("ANY", "Any"),
        ("NODE_LOCAL", "Node local"),
        ("PROCESS_LOCAL", "Process local"),
        ("RACK_LOCAL", "Rack local"),
    ];
    let known = names.iter().filter_map(|(key, name)| Some((name, counts.get(*key)?)));
    known.map(|(name, count)| format!("{name}: {count}")).collect::<Vec<_>>().join("; ")
}

/// The part of the tasks that the timeline shows.
struct Chart {
    total: i32,
    page: i32,
    pages: i32,
    size: i32,
}

impl Chart {
    fn new(total: i32, page: i32, size: i32) -> Self {
        let size = if size < 1 || size > total { total } else { size };
        let pages = total.wrapping_add(size).wrapping_sub(1) / size;
        let page = if page < 1 || page > pages { 1 } else { page };
        Self { total, page, pages, size }
    }
}

fn timeline(page: &AppPage, stage: &StageData, chart: &Chart, order: Order) -> Result<Markup> {
    let block = page.app.task_block(stage.stage_id, stage.attempt_id)?;
    let tasks = Tasks::new(block.as_ref(), page.app.info.last_updated);
    let start = i64::from(chart.page - 1) * i64::from(chart.size);
    let end = (start + i64::from(chart.size)).min(tasks.count()? as i64);
    if end <= start {
        return Err(bad("max must be positive."));
    }
    let rows = tasks.page(order, &[], start as usize, (end - start) as usize)?;
    let logs = BTreeMap::new();
    let rows = tasks.view(rows, &logs)?;
    let mut tasks: Vec<_> = rows.times().collect();
    let count = tasks.len();
    let limit = page.request.site.settings.timeline_tasks;
    tasks.sort_by_key(|task| Reverse(task.launch));
    tasks.truncate(most(limit));

    let now = shs_api::now();
    let end = |task: &TaskTimes| task.duration.map_or(now, |duration| task.launch + duration);
    let first = tasks.iter().map(|task| task.launch).min().unwrap_or(i64::MAX);
    let last = tasks.iter().map(end).max().unwrap_or(i64::MIN);
    let events: Vec<_> = tasks.iter().map(|task| event(page, task, end(task))).collect();
    let script = format!(
        "drawTaskAssignmentTimeline([{}], [{}], {first}, {last}, {})",
        groups(&tasks).join(","),
        events.join(","),
        page.request.site.clock.offset()
    );
    let name = "task-assignment-timeline";
    Ok(html! {
        span."expand-task-assignment-timeline" {
            span."expand-task-assignment-timeline-arrow arrow-closed" {} " "
            a { "Event Timeline" }
        }
        #(name).collapsed {
            @if i64::from(limit) < count as i64 {
                strong {
                    "Only the most recent " (limit) " tasks (of " (count) " total) are shown."
                }
            }
            .control-panel { (zoom_lock(name)) div { (form(stage, chart)) } }
            (legend())
        }
        script type="text/javascript" nonce=(page.request.nonce) { (PreEscaped(script)) }
    })
}

fn form(stage: &StageData, chart: &Chart) -> Markup {
    html! {
        form #form-event-timeline-page method="get" action=""
            ."d-flex float-end justify-content-end align-items-center gap-1 mb-0" {
            label { "Tasks: " (chart.total) ". " (chart.pages) " Pages. Jump to" }
            input type="hidden" name="id" value=(stage.stage_id);
            input type="hidden" name="attempt" value=(stage.attempt_id);
            input #form-event-timeline-page-no."form-control form-control-sm" type="text"
                name="task.eventTimelinePageNumber" value=(chart.page) style="width: 60px;";
            label { ". Show " }
            input #form-event-timeline-page-size."form-control form-control-sm" type="text"
                name="task.eventTimelinePageSize" value=(chart.size) style="width: 60px;";
            label { "items in a page." }
            button."btn btn-outline-secondary" type="submit" { "Go" }
        }
    }
}

fn legend() -> Markup {
    let parts = [
        ("scheduler-delay-proportion", "Scheduler Delay"),
        ("deserialization-time-proportion", "Task Deserialization Time"),
        ("shuffle-read-time-proportion", "Shuffle Read Time"),
        ("executor-runtime-proportion", "Executor Computing Time"),
        ("shuffle-write-time-proportion", "Shuffle Write Time"),
        ("serialization-time-proportion", "Result Serialization Time"),
        ("getting-result-time-proportion", "Getting Result Time"),
    ];
    html! {
        .legend-area { svg {
            @for (at, (class, name)) in parts.into_iter().enumerate() {
                @let (x, y) = (at / 3 * 210, at % 3 * 15);
                rect x={ (5 + x) "px" } y={ (10 + y) "px" } width="10px" height="10px"
                    class=(class) {}
                text x={ (25 + x) "px" } y={ (20 + y) "px" } { (name) }
            }
        } }
    }
}

/// The executors in the order of a Scala set of these very texts, which the chart keeps.
fn groups(tasks: &[TaskTimes]) -> Vec<String> {
    let mut groups: Vec<String> = Vec::new();
    let mut table = Table::default();
    let mut seen = std::collections::HashSet::new();
    for task in tasks.iter().filter(|task| seen.insert((task.executor, task.host))) {
        let (executor, host) = (script_text(task.executor), script_text(task.host));
        table.grow(groups.len());
        groups.push(format!(
            "
            {{
              'id': '{executor}',
              'content': '{executor} / {host}',
            }}
          "
        ));
    }
    groups.sort_by_key(|group| table.key(hash_str(group)));
    groups
}

fn script_text(text: &str) -> String {
    escape_js(&escape(text))
}

fn event(page: &AppPage, task: &TaskTimes, end: i64) -> String {
    let total = end - task.launch;
    // The duration of a task without one is open, so its parts can't be known.
    let known = task.serialization + task.deserialization + task.getting_result;
    let running = (total - known - task.scheduler_delay).max(0);
    let running = match task.duration {
        Some(_) => running,
        None => task.run_time.unwrap_or(running),
    };
    let computing = running - task.fetch_wait - task.shuffle_write;
    let share = |time: i64| time as f64 / total as f64 * 100.0;
    let [delay, read, write, serialization, deserialization, result] = [
        task.scheduler_delay,
        task.fetch_wait,
        task.shuffle_write,
        task.serialization,
        task.deserialization,
        task.getting_result,
    ]
    .map(share);
    // In this order, because each step rounds.
    let rest = 100.0 - delay - read - write - serialization - deserialization - result;
    let parts = [
        ("scheduler-delay", delay),
        ("deserialization-time", deserialization),
        ("shuffle-read-time", read),
        ("executor-runtime", rest.max(0.0)),
        ("shuffle-write-time", write),
        ("serialization-time", serialization),
        ("getting-result-time", result),
    ];
    let mut bar = String::new();
    let mut start = 0.0;
    for (at, (name, width)) in parts.into_iter().enumerate() {
        if total == 0 {
            break;
        }
        let x = if at == 0 { "0".to_owned() } else { double(start) };
        bar.push_str(&format!(
            "<rect class=\"{name}-proportion\" x=\"{x}%\" y=\"0px\" height=\"26px\" \
             width=\"{}%\"></rect>",
            double(width)
        ));
        start += width;
    }
    let finish = match task.duration {
        Some(_) => String::new(),
        None => format!("<br>Finish Time: {}", page.request.date(end)),
    };
    format!(
        "{{ 'className': 'task task-assignment-timeline-object', 'group': '{}', \
         'content': '<div class=\"task-assignment-timeline-content\" data-bs-toggle=\"tooltip\" \
         data-bs-html=\"true\" data-bs-container=\"body\" \
         data-bs-title=\"Task {} (attempt {})<br> Status: {}<br> Launch Time: {} {finish} \
         <br>Scheduler Delay: {} ms <br>Task Deserialization Time: {} \
         <br>Shuffle Read Time: {} <br>Executor Computing Time: {} \
         <br>Shuffle Write Time: {} <br>Result Serialization Time: {} \
         <br>Getting Result Time: {}\"> \
         <svg class=\"task-assignment-timeline-duration-bar\">{bar}</svg>', \
         'start': new Date({}), 'end': new Date({end}) }}",
        script_text(task.executor),
        task.index,
        task.attempt,
        escape_js(&escape(&escape(task.status))),
        page.request.date(task.launch),
        task.scheduler_delay,
        short_duration(task.deserialization),
        short_duration(task.fetch_wait),
        short_duration(computing),
        short_duration(task.shuffle_write),
        short_duration(task.serialization),
        short_duration(task.getting_result),
        task.launch,
    )
}
