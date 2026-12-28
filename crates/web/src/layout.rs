//! The frame around every page, after Spark's `UIUtils`.
use crate::app::AppPage;
use crate::request::Request;
use crate::text::{double, text};
use maud::{DOCTYPE, Markup, PreEscaped, html};
use regex::Regex;
use shs_api::SPARK_VERSION;
use std::collections::BTreeMap;
use std::sync::LazyLock;

/// The name of an error at the start of its message, such as `[DIVIDE_BY_ZERO]`.
static ERROR_KIND: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\[([A-Z][A-Z_.]+[A-Z])]").expect("the pattern is valid"));

/// Which scripts and styles a page needs besides the common ones.
#[derive(Clone, Copy, Default)]
pub struct Needs {
    pub graph: bool,
    pub tables: bool,
    pub timeline: bool,
}

pub fn style(root: &str, file: &str) -> Markup {
    html! { link rel="stylesheet" href={ (root) "/static/" (file) } type="text/css"; }
}

pub fn script(root: &str, file: &str) -> Markup {
    html! { script src={ (root) "/static/" (file) } {} }
}

pub fn module(root: &str, file: &str) -> Markup {
    html! { script type="module" src={ (root) "/static/" (file) } {} }
}

fn head(request: &Request, title: Markup, base: Option<&str>, needs: Needs) -> Markup {
    let root = request.root;
    let nonce = request.nonce;
    let styles = |files: &[&str]| html! { @for file in files { (style(root, file)) } };
    let scripts = |files: &[&str]| html! { @for file in files { (script(root, file)) } };
    let theme = "document.documentElement.setAttribute('data-bs-theme',\
                 localStorage.getItem('spark-theme')||\
                 (matchMedia('(prefers-color-scheme:dark)').matches?'dark':'light'))";
    html! {
        head {
            meta http-equiv="Content-type" content="text/html; charset=utf-8";
            meta name="viewport" content="width=device-width, initial-scale=1";
            (styles(&["bootstrap.min.css", "webui.css"]))
            (scripts(&[
                "sorttable.js",
                "jquery.min.js",
                "bootstrap.bundle.min.js",
                "initialize-tooltips.js",
                "table.js",
                "log-view.js",
                "webui.js",
            ]))
            (module(root, "scroll-button.js"))
            script nonce=(nonce) { (PreEscaped(format!("setUIRoot('{root}')"))) }
            script nonce=(nonce) { (PreEscaped(theme)) }
            @if let Some(base) = base {
                script nonce=(nonce) { "setAppBasePath('" (base) "')" }
            }
            @if needs.graph {
                (styles(&["spark-dag-viz.css"]))
                (scripts(&[
                    "d3.min.js",
                    "dagre-d3.min.js",
                    "graphlib-dot.min.js",
                    "spark-dag-viz.js",
                ]))
            }
            @if needs.tables {
                (styles(&[
                    "dataTables.bootstrap5.min.css",
                    "jquery.dataTables.min.css",
                    "webui-dataTables.css",
                ]))
                (scripts(&["jquery.dataTables.min.js", "dataTables.bootstrap5.min.js"]))
            }
            @if needs.timeline {
                (styles(&["vis-timeline-graph2d.min.css", "timeline-view.css"]))
                (scripts(&["vis-timeline-graph2d.min.js", "timeline-view.js"]))
            }
            link rel="shortcut icon" href={ (root) "/static/spark-logo.svg" };
            title { (title) }
        }
    }
}

fn body(content: Markup) -> Markup {
    html! {
        body."d-flex flex-column min-vh-100" {
            #loading-overlay."position-fixed top-0 start-0 w-100 h-100 d-flex \
                              justify-content-center align-items-center d-none" {
                .text-center {
                    ."spinner-border text-primary" role="status" {
                        span.visually-hidden { "Loading..." }
                    }
                    h3.mt-2 { "Loading..." }
                }
            }
            (content)
        }
    }
}

fn footer(version: &str, user: &str, started: Option<(i64, String)>) -> Markup {
    html! {
        footer."footer mt-auto py-2 bg-body-tertiary border-top" {
            .container-fluid {
                ."d-flex justify-content-between align-items-center small text-body-secondary" {
                    span { (text(version)) }
                    " "
                    @if let Some((time, date)) = started {
                        span { "Started: " (date) }
                        " "
                        span #footer-uptime data-start-time=(time) {}
                    }
                    " "
                    span { (text(user)) }
                }
            }
        }
    }
}

fn logo(root: &str) -> Markup {
    html! { img.spark-logo src={ (root) "/static/spark-logo.svg" } alt="Spark Logo" height="36"; }
}

/// A page of the server itself.
pub fn server_page(request: &Request, title: &str, needs: Needs, content: Markup) -> Markup {
    let user = whoami::username();
    let root = request.root;
    let main = html! {
        ."container-fluid flex-fill" {
            .row { .col-12 {
                h3."align-middle d-inline-block" {
                    a.text-decoration-none href={ (root) "/" } {
                        (logo(root)) " " span."version me-3" { (SPARK_VERSION) }
                    }
                    " " (text(title)) " "
                    button #theme-toggle type="button" title="Toggle dark mode"
                        ."btn btn-sm btn-link text-decoration-none fs-5 ms-2 p-0 align-middle" {}
                }
            } }
            .row { .col-12 { (content) } }
        }
        (footer(SPARK_VERSION, &user, None))
    };
    html! {
        (DOCTYPE)
        html lang="en" data-bs-theme="light" {
            (head(request, text(title), None, needs))
            (body(main))
        }
    }
}

/// A page of one application.
pub fn app_page(page: &AppPage, title: &str, needs: Needs, content: Markup) -> Markup {
    app_page_with_help(page, title, "", needs, content)
}

pub fn app_page_with_help(
    page: &AppPage,
    title: &str,
    help: &str,
    needs: Needs,
    content: Markup,
) -> Markup {
    let info = &page.app.info;
    let root = page.request.root;
    // Java counts UTF-16 code units.
    let units: Vec<u16> = page.name.encode_utf16().collect();
    let short = match units.len() {
        ..36 => page.name.to_owned(),
        _ => format!("{}...", String::from_utf16_lossy(&units[..32])),
    };
    let started = (info.start_time, page.request.date(info.start_time));
    let main = html! {
        nav."navbar navbar-expand-md navbar-light bg-light mb-4" {
            .navbar-header { .navbar-brand { a href={ (root) "/" } { (logo(root)) } } }
            button.navbar-toggler type="button" data-bs-toggle="collapse"
                data-bs-target="#navbarCollapse" aria-controls="navbarCollapse"
                aria-expanded="false" aria-label="Toggle navigation" {
                span.navbar-toggler-icon {}
            }
            #navbarCollapse."collapse navbar-collapse" {
                ul."navbar-nav me-auto" {
                    @for tab in page.tabs() {
                        li.nav-item.active[tab == page.tab] {
                            a.nav-link href=(page.link(&format!("/{}/", tab.path()))) {
                                (tab.name())
                            }
                        }
                    }
                }
                span."navbar-text navbar-right d-none d-md-block" {
                    strong.text-nowrap title=(text(page.name)) { (text(&short)) }
                    " "
                    span.text-nowrap { "application UI" }
                }
                button #theme-toggle type="button" title="Toggle dark mode"
                    ."btn btn-sm btn-link text-decoration-none fs-5 ms-2 p-0" {}
            }
        }
        ."container-fluid flex-fill" {
            .row { .col-12 {
                h3."align-bottom text-nowrap overflow-hidden text-truncate" {
                    (text(title)) " "
                    @if !help.is_empty() {
                        sup { "(" a data-bs-toggle="tooltip" title=(help) { "?" } ")" }
                    }
                }
            } }
            .row { .col-12 { (content) } }
        }
        (footer(&info.app_spark_version, &info.spark_user, Some(started)))
    };
    let full_title = html! { (text(page.name)) " - " (text(title)) };
    html! {
        (DOCTYPE)
        html lang="en" data-bs-theme="light" {
            (head(page.request, full_title, Some(&page.path), needs))
            (body(main))
        }
    }
}

pub fn tooltip_span(content: Markup, tooltip: &str) -> Markup {
    html! { span data-bs-toggle="tooltip" title=(tooltip) { (content) } }
}

pub fn tooltip_link(content: &str, tooltip: &str) -> Markup {
    html! { a data-bs-toggle="tooltip" title=(tooltip) { (content) } }
}

/// One line of the list at the top of a page.
pub fn fact(name: &str, value: Markup) -> Markup {
    html! { li { strong { (name) } " " (value) } }
}

/// A heading that folds the table below it.
pub fn folding(id: Option<&str>, target: &str, name: &str, title: Markup, table: Markup) -> Markup {
    let heading = html! { h4 { (arrow(true)) " " a { (title) } } };
    foldable(id, target, name, true, heading, table)
}

pub fn arrow(open: bool) -> Markup {
    html! { span.collapse-table-arrow.(if open { "arrow-open" } else { "arrow-closed" }) {} }
}

/// Any heading that folds what is below it, which can be folded away at the start.
pub fn foldable(
    id: Option<&str>,
    target: &str,
    name: &str,
    open: bool,
    heading: Markup,
    content: Markup,
) -> Markup {
    html! {
        span.collapse-table id=[id] data-bs-toggle="collapse" data-bs-target={ "#" (target) }
            aria-expanded=(open) aria-controls=(target) data-collapse-name=(name) {
            (heading)
        }
        ."collapsible-table collapse".show[open] id=(target) { (content) }
    }
}

/// The table cell of an error: its kind or its first line, and the rest folded away.
pub fn error_cell(message: &str) -> Markup {
    let kind = ERROR_KIND.captures(message).map(|found| found.extract::<1>().1[0]);
    let first_part = |end: char| message.split_once(end).map(|(start, _)| start);
    let brief = kind.or_else(|| first_part('\n')).or_else(|| first_part(':'));
    html! {
        td {
            (text(brief.unwrap_or(message)))
            @if brief.is_some() {
                (details("stacktrace-details", html! { pre { (text(message)) } }))
            }
        }
    }
}

pub struct Progress<'a> {
    pub started: i32,
    pub completed: i32,
    pub failed: i32,
    pub skipped: i32,
    pub killed: &'a BTreeMap<String, i32>,
    pub total: i32,
}

pub fn progress_bar(progress: &Progress) -> Markup {
    let Progress { started, completed, failed, skipped, killed, total } = *progress;
    let part = |count: i32, of_nothing| match total {
        0 => of_nothing,
        _ => f64::from(count) / f64::from(total) * 100.0,
    };
    let done = part(completed, 100.0);
    // With speculative tasks, more can have started than there are.
    let running = part(started.min(total.wrapping_sub(completed)), 0.0);
    let count = |count: i32, name: &str| match count {
        1.. => format!(" ({count} {name})"),
        _ => String::new(),
    };
    let mut reasons: Vec<_> = killed.iter().collect();
    reasons.sort_by_key(|(_, count)| std::cmp::Reverse(**count));
    let reasons = reasons.into_iter().map(|(reason, count)| {
        let units: Vec<u16> = reason.encode_utf16().collect();
        match units.len() {
            ..=120 => format!(" ({count} killed: {reason})"),
            _ => format!(" ({count} killed: {}...)", String::from_utf16_lossy(&units[..120])),
        }
    });
    let common = [count(failed, "failed"), count(skipped, "skipped")].concat();
    let title = format!(
        "{completed}/{total}{}{common}{}",
        count(started, "running"),
        reasons.collect::<String>()
    );
    let label = format!(
        "{completed}/{total}{}{common}{}",
        if failed == 0 && skipped == 0 { count(started, "running") } else { String::new() },
        count(killed.values().fold(0, |sum: i32, count| sum.wrapping_add(*count)), "killed"),
    );
    let bar = |name: &str, class: &str, percent: f64| {
        html! {
            .progress role="progressbar" aria-label=(name) aria-valuenow=(percent as i32)
                aria-valuemin="0" aria-valuemax="100"
                style={ "width: " (double(percent)) "%" } {
                .progress-bar.(class) {}
            }
        }
    };
    html! {
        .progress-stacked title=(text(&title)) {
            span."position-absolute w-100 h-100 d-flex align-items-center justify-content-center" {
                (label)
            }
            (bar("Completed", "progress-completed", done))
            (bar("Running", "progress-started", running))
        }
    }
}

/// Text that is folded away behind "+details".
pub fn details(class: &str, content: Markup) -> Markup {
    html! {
        span."expand-details float-end" data-toggle-details={ "." (class) } { "+details" }
        ." collapsed".(class) { (content) }
    }
}

pub struct Header<'a> {
    pub name: &'a str,
    pub tooltip: Option<&'a str>,
}

/// A table that the browser sorts, or nobody.
pub fn listing_table(id: &str, sortable: bool, headers: &[Header], rows: Markup) -> Markup {
    html! {
        .table-responsive {
            table #(id)."table table-bordered table-hover table-sm table-striped"
                .sortable[sortable] {
                thead { @for header in headers {
                    th width="" class="" {
                        @match header.tooltip {
                            Some(tooltip) => (tooltip_span(html! { (header.name) }, tooltip)),
                            None => (header.name),
                        }
                    }
                } }
                tbody { (rows) }
            }
        }
    }
}
