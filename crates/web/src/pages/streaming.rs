//! The list of streaming queries, after Spark's `StreamingQueryPage`.
use crate::app::AppPage;
use crate::layout::{Needs, app_page, arrow, error_cell, foldable};
use crate::reports::{finite, queries, reports};
use crate::request::Result;
use crate::table::{Column, Table, or_message, page_number};
use crate::text::{java_order, long_duration, text};
use crate::timeline::most;
use maud::{Markup, html};
use shs_format::proto::StreamingQuery;
use shs_format::text::fixed;
use std::cmp::Ordering;

pub fn show(page: &AppPage) -> Result<Markup> {
    let (active, completed): (Vec<_>, Vec<_>) =
        queries(page.app)?.into_iter().partition(|query| query.active);
    let lists = [("active", "Active", active), ("completed", "Completed", completed)];
    let mut content = html! {};
    for (tag, title, queries) in lists {
        if queries.is_empty() {
            continue;
        }
        let heading = html! {
            h5 id={ (tag) "queries" } {
                (arrow(true)) " "
                a { (title) " Streaming Queries (" (queries.len()) ")" }
            }
        };
        let target = format!("aggregated-{tag}Queries");
        let table = html! { ul { (table(page, tag, queries)?) } };
        let name = format!("collapse-{target}");
        content = html! {
            (content) (foldable(Some(tag), &target, &name, true, heading, table))
        };
    }
    Ok(app_page(page, "Streaming Query", Needs::default(), content))
}

struct Row {
    query: StreamingQuery,
    duration: i64,
    /// Rows per second that came in and that Spark worked on. Not a number before the first batch.
    rates: [f64; 2],
    last_batch: Option<i64>,
}

impl Row {
    fn new(page: &AppPage, query: StreamingQuery) -> Result<Self> {
        let limit = most(page.request.site.settings.streaming_reports);
        let reports = reports(page.app, &query, limit)?;
        let last = reports.last();
        let duration = match last {
            _ if query.active => shs_api::now() - query.start_time,
            Some(last) => last.time - query.start_time,
            None => 0,
        };
        // Java sorts what is not a number last. Rust does so only when its sign is positive, which
        // it isn't for zero divided by zero.
        let average = |rates: &mut dyn Iterator<Item = f64>| match reports.len() {
            0 => f64::NAN,
            count => rates.sum::<f64>() / count as f64,
        };
        let rates = [
            average(&mut reports.iter().map(|report| finite(report.input_rate()))),
            average(&mut reports.iter().map(|report| finite(report.process_rate()))),
        ];
        Ok(Self { duration, rates, last_batch: last.map(|last| last.batch_id), query })
    }
}

pub fn name(query: &StreamingQuery) -> &str {
    query.name.as_deref().filter(|name| !name.is_empty()).unwrap_or("<no name>")
}

fn status(query: &StreamingQuery) -> &'static str {
    match &query.exception {
        _ if query.active => "RUNNING",
        Some(_) => "FAILED",
        None => "FINISHED",
    }
}

/// `UUID.compareTo` in Java compares two signed numbers.
fn uuid_order(a: &str, b: &str) -> Ordering {
    let halves = |id: &str| {
        let digits = u128::from_str_radix(&id.replace('-', ""), 16).unwrap_or_default();
        ((digits >> 64) as i64, digits as i64)
    };
    halves(a).cmp(&halves(b))
}

fn table(page: &AppPage, tag: &str, queries: Vec<StreamingQuery>) -> Result<Markup> {
    let number = page_number(page.request, tag)?;
    let rows: Result<Vec<_>> = queries.into_iter().map(|query| Row::new(page, query)).collect();
    let is_active = tag == "active";
    let column = |name, order| Column::<Row>::new(name, "", Some(order));
    let mut columns = vec![
        column("Name", |a, b| java_order(name(&a.query), name(&b.query))),
        column("Status", |a, b| status(&a.query).cmp(status(&b.query))),
        column("ID", |a, b| uuid_order(&a.query.id, &b.query.id)),
        column("Run ID", |a, b| a.query.run_id.cmp(&b.query.run_id)),
        column("Start Time", |a, b| a.query.start_time.cmp(&b.query.start_time)),
        column("Duration", |a, b| a.duration.cmp(&b.duration)),
        column("Avg Input /sec", |a, b| a.rates[0].total_cmp(&b.rates[0])),
        column("Avg Process /sec", |a, b| a.rates[1].total_cmp(&b.rates[1])),
        column("Latest Batch", |a, b| a.last_batch.cmp(&b.last_batch)),
    ];
    if !is_active {
        columns.push(Column::new("Error", "", None));
    }
    let table = Table {
        tag,
        id: &format!("{tag}-table"),
        class: "table table-bordered table-sm table-striped table-head-clickable \
                table-cell-width-limited",
        columns,
        default_sort: "Start Time",
        complaints: ["Unknown Column"; 2],
        path: format!("{}?{}", page.link("/StreamingQuery/"), page.request.other_tables(tag)),
        anchor: tag,
        header_anchor: tag,
    };
    or_message("execution", table.show(page.request, number, rows?, |row| show_row(page, row)))
}

fn show_row(page: &AppPage, row: &Row) -> Markup {
    let query = &row.query;
    let rate = |rate: f64| if rate.is_nan() { "NaN".into() } else { fixed(rate, 2) };
    let link = page.link(&format!("/StreamingQuery/statistics/?id={}", query.run_id));
    html! {
        tr {
            td { (text(name(query))) }
            td { (status(query)) }
            td { (text(&query.id)) }
            td { a href=(text(&link)) { (text(&query.run_id)) } }
            td { (page.request.date(query.start_time)) }
            td { (long_duration(row.duration)) }
            td { (rate(row.rates[0])) }
            td { (rate(row.rates[1])) }
            td { @match row.last_batch { Some(batch) => (batch), None => "NaN" } }
            @if !query.active { (error_cell(query.exception.as_deref().unwrap_or("-"))) }
        }
    }
}
