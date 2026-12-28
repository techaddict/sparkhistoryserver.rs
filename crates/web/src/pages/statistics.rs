//! The charts of one streaming query, after Spark's `StreamingQueryStatisticsPage`.
use super::streaming::name;
use crate::app::AppPage;
use crate::charts::{Chart, Charts, Durations, labels, value};
use crate::layout::{Needs, app_page, module, script, style};
use crate::reports::{Report, StateOperator, finite, queries, reports};
use crate::request::{Result, bad};
use crate::state_metrics;
use crate::text::{long_duration, text};
use crate::timeline::most;
use maud::{Markup, PreEscaped, html};
use shs_format::proto::StreamingQuery;
use shs_replay::scala_order::mutable_map_order;
use std::slice;

pub fn show(page: &AppPage) -> Result<Markup> {
    let id = page.request.required("id")?;
    let query = queries(page.app)?.into_iter().find(|query| query.run_id == id);
    let query = query.ok_or_else(|| bad(format!("Failed to find streaming query {id}")))?;
    let limit = most(page.request.site.settings.streaming_reports);
    let reports =
        reports(page.app, slice::from_ref(&query), limit, |_, reports| reports)?.remove(0);
    let root = page.request.root;
    let content = html! {
        (script(root, "d3.min.js"))
        (style(root, "streaming-page.css"))
        (module(root, "streaming-page.js"))
        (module(root, "structured-streaming-page.js"))
        (facts(page, &query, &reports))
        (charts(page, &reports))
    };
    Ok(app_page(page, "Streaming Query Statistics", Needs::default(), content))
}

fn facts(page: &AppPage, query: &StreamingQuery, reports: &[Report]) -> Markup {
    let ends = reports.first().zip(reports.last());
    let duration = match ends {
        _ if query.active => long_duration(shs_api::now() - query.start_time),
        Some((first, last)) => long_duration(last.time - first.time),
        None => "-".into(),
    };
    let batches = ends.map_or(0, |(_, last)| last.batch_id.wrapping_add(1));
    html! {
        div {
            "Running batches for " strong { (duration) " " } "since "
            strong { (page.request.date(query.start_time)) " " }
            "(" strong { (batches) } " completed batches)"
        }
        br;
        div { strong { "Name: " } (text(name(query))) }
        div { strong { "Id: " } (text(&query.id)) }
        div { strong { "RunId: " } (text(&query.run_id)) }
        br;
    }
}

/// The data for tooltips, which other scripts look up by the names of these variables.
fn tooltips(
    page: &AppPage,
    reports: &[Report],
    durations: &[(i64, Durations)],
    labels: &[&str],
) -> Markup {
    let clock = |time: i64| page.request.site.clock.time(time);
    let values = durations.iter().map(|(time, durations)| {
        let values: Vec<_> =
            labels.iter().map(|label| format!("\"{}\"", value(durations, label))).collect();
        format!("formattedTimeToValues[\"{}\"] = [{}];", clock(*time), values.join(","))
    });
    let tip = |report: &Report| format!("'batch {} ({})'", report.batch_id, clock(report.time));
    let by_clock = reports.iter().map(|report| {
        format!("formattedTimeTipStrings[\"{}\"] = {};", clock(report.time), tip(report))
    });
    let clocks =
        reports.iter().map(|one| format!("timeFormat[{}] = '{}';", one.time, clock(one.time)));
    let by_time = reports.iter().map(|one| format!("timeTipStrings[{}] = {};", one.time, tip(one)));
    let script = |name: &str, lines: Vec<String>| {
        let script = format!("var {name} = {{}};\n{}", lines.join("\n"));
        html! { script nonce=(page.request.nonce) { (PreEscaped(script)) } }
    };
    html! {
        (script("formattedTimeToValues", values.collect()))
        (script("formattedTimeTipStrings", by_clock.collect()))
        (script("timeFormat", clocks.collect()))
        (script("timeTipStrings", by_time.collect()))
    }
}

/// A line of the table.
struct Line<'a> {
    title: String,
    help: &'a str,
    width: &'static str,
    /// Of the two cells with the charts.
    classes: [String; 2],
    chart: Chart<'a>,
}

impl Line<'_> {
    fn show(&self, charts: &mut Charts, variable: &str) -> Markup {
        let drawn = charts.draw(&self.chart, variable);
        html! {
            tr {
                (self.heading())
                @for (class, chart) in self.classes.iter().zip(drawn) {
                    td class=(class) { (chart) }
                }
            }
        }
    }

    fn heading(&self) -> Markup {
        heading(&self.title, self.help, self.width)
    }
}

fn heading(title: &str, help: &str, width: &str) -> Markup {
    html! {
        td style="vertical-align: middle;" {
            div style={ "width: " (width) ";" } {
                div { strong {
                    (title) sup { " (" a data-bs-toggle="tooltip" title=(help) { "?" } ")" }
                } }
            }
        }
    }
}

/// Lines that belong together, whose data comes before the drawing of any of them.
fn show_lines(charts: &mut Charts, lines: &[Line]) -> Markup {
    let variables: Vec<_> = lines.iter().map(|line| charts.add(&line.chart)).collect();
    html! {
        @for (line, variable) in lines.iter().zip(&variables) { (line.show(charts, variable)) }
    }
}

fn charts(page: &AppPage, reports: &[Report]) -> Markup {
    let durations: Vec<_> =
        reports.iter().map(|report| (report.time, report.duration_ms.clone())).collect();
    let labels = labels(&durations);
    let tooltips = tooltips(page, reports, &durations, &labels);
    let (Some(first), Some(last)) = (reports.first(), reports.last()) else {
        // Spark writes the script all the same.
        let mut charts = Charts::new(page.request, (0, 0));
        for chart in main_lines(reports) {
            charts.add(&chart.chart);
        }
        return html! {
            (tooltips)
            #empty-streaming-query-message { b { "No visualization information available." } }
            (charts.script())
        };
    };
    let mut charts = Charts::new(page.request, (first.time, last.time));
    let operations = "The amount of time taken to perform various operations in milliseconds.";
    let table = html! {
        table #stat-table."table table-bordered" style="width: auto" {
            thead { tr {
                th style="width: 160px;" {}
                th style="width: 492px;" { "Timelines" }
                th style="width: 350px;" { "Histograms" }
            } }
            tbody {
                (show_lines(&mut charts, &main_lines(reports)))
                tr {
                    (heading("Operation Duration ", operations, "auto"))
                    td.duration-area-stack colspan="2" {
                        (charts.draw_areas("duration-area-stack", &durations, &labels))
                    }
                }
                @if last.has_watermark() {
                    @if let Some(line) = watermark_line(reports) {
                        (show_lines(&mut charts, &[line]))
                    }
                }
                @if let Some(operator) = last.state_operators.first() {
                    (show_lines(&mut charts, &state_lines(reports)))
                    @for name in custom_metrics(page, operator) {
                        (custom_line(&mut charts, name, reports))
                    }
                }
            }
        }
    };
    html! { (tooltips) (table) (charts.script()) }
}

/// Java has a number that is none as the highest. Rust does so only when its sign is positive.
fn highest(values: impl Iterator<Item = f64>) -> f64 {
    values
        .map(|value| if value.is_nan() { f64::NAN } else { value })
        .max_by(f64::total_cmp)
        .unwrap_or_default()
}

fn main_lines(reports: &[Report]) -> [Line<'static>; 4] {
    let line = |title: &str, name, unit, help, value: fn(&Report) -> f64| Line {
        title: title.to_owned(),
        help,
        width: "160px",
        classes: ["timeline".into(), "histogram".into()],
        chart: Chart {
            name,
            values: reports.iter().map(|report| (report.time, finite(value(report)))).collect(),
            highest: highest(reports.iter().map(value)),
            unit,
        },
    };
    [
        line(
            "Input Rate ",
            "input-rate",
            "records/sec",
            "The aggregate (across all sources) rate of data arriving.",
            Report::input_rate,
        ),
        line(
            "Process Rate ",
            "process-rate",
            "records/sec",
            "The aggregate (across all sources) rate at which Spark is processing data.",
            Report::process_rate,
        ),
        line(
            "Input Rows ",
            "input-rows",
            "records",
            "The aggregate (across all sources) number of records processed in a trigger.",
            |report| report.input_rows() as f64,
        ),
        line(
            "Batch Duration ",
            "batch-duration",
            "ms",
            "The process duration of each batch.",
            |report| report.batch_duration as f64,
        ),
    ]
}

/// Whose cells have the names of their charts as classes.
fn own_line<'a>(title: &str, help: &'a str, chart: Chart<'a>) -> Line<'a> {
    Line {
        title: title.to_owned(),
        help,
        width: "160px",
        classes: ["timeline", "histogram"].map(|kind| format!("{}-{kind}", chart.name)),
        chart,
    }
}

fn watermark_line(reports: &[Report]) -> Option<Line<'static>> {
    let gap = |report: &Report| {
        let watermark = report.watermark().filter(|time| *time > 0)?;
        Some((report.time, (report.time - watermark) as f64 / 1000.0))
    };
    let values: Vec<_> = reports.iter().filter_map(gap).collect();
    let highest = values.iter().map(|(_, gap)| *gap).max_by(f64::total_cmp)?;
    let help = "The gap between batch timestamp and global watermark for the batch.";
    let chart = Chart { name: "watermark-gap", values, highest, unit: "seconds" };
    Some(own_line("Global Watermark Gap ", help, chart))
}

fn state_lines(reports: &[Report]) -> [Line<'static>; 5] {
    let line = |title: &str, name, unit, help, count: fn(&StateOperator) -> i64| {
        let value = |report: &Report| report.state(count) as f64;
        let values = reports.iter().map(|report| (report.time, value(report))).collect();
        let highest = highest(reports.iter().map(value));
        own_line(title, help, Chart { name, values, highest, unit })
    };
    let removed = line(
        "Aggregated Number Of Removed State Rows",
        "aggregated-num-removed-state-rows",
        "records",
        "Aggregated number of state rows removed from the state. Normally it means the number of \
         rows evicted from the state because watermark has passed, except in \
         flatMapGroupsWithState, where users can manually remove the state.",
        |operator| operator.num_rows_removed,
    );
    [
        line(
            "Aggregated Number Of Total State Rows ",
            "aggregated-num-total-state-rows",
            "records",
            "Aggregated number of total state rows.",
            |operator| operator.num_rows_total,
        ),
        line(
            "Aggregated Number Of Updated State Rows ",
            "aggregated-num-updated-state-rows",
            "records",
            "Aggregated number of updated state rows.",
            |operator| operator.num_rows_updated,
        ),
        removed,
        line(
            "Aggregated State Memory Used In Bytes ",
            "aggregated-state-memory-used-bytes",
            "bytes",
            "Aggregated state memory used in bytes.",
            |operator| operator.memory_used_bytes,
        ),
        line(
            "Aggregated Number Of Late Rows Dropped By Watermark ",
            "aggregated-num-rows-dropped-by-watermark",
            "records",
            "Accumulates all late input rows being dropped in stateful operators by watermark. \
             This only represents the late rows ever reached to stateful operators, not rows from \
             the source. A row could be filtered out at an earlier stage.",
            |operator| operator.num_rows_dropped_by_watermark,
        ),
    ]
}

/// The metrics that the settings ask for, in the order of a Scala set.
fn custom_metrics<'a>(page: &AppPage, operator: &'a StateOperator) -> Vec<&'a str> {
    let wanted = &page.request.site.settings.streaming_metrics;
    let names = operator.custom_metrics.keys().map(String::as_str);
    let mut names: Vec<_> = names.filter(|name| wanted.contains(&name.to_lowercase())).collect();
    mutable_map_order(&mut names, |name| name);
    names
}

fn custom_line(charts: &mut Charts, name: &str, reports: &[Report]) -> Markup {
    let value = |report: &Report| {
        let values = report.state_operators.iter().map(|one| one.custom_metrics.get(name));
        values.map(|value| value.copied().unwrap_or_default() as f64).sum::<f64>() + 0.0
    };
    let chart = Chart {
        name: &format!("aggregated-{name}"),
        values: reports.iter().map(|report| (report.time, value(report))).collect(),
        highest: highest(reports.iter().map(value)),
        unit: "",
    };
    let title = format!("Aggregated Custom Metric {name} ");
    let help = state_metrics::description(name).unwrap_or_default();
    let line = Line { width: "240px", ..own_line(&title, help, chart) };
    show_lines(charts, &[line])
}
