//! The frame around every page, after Spark's `UIUtils`.
use crate::request::Request;
use crate::text::text;
use maud::{DOCTYPE, Markup, PreEscaped, html};

/// The Spark version that these pages come from.
pub const SPARK_VERSION: &str = "4.4.0-SNAPSHOT";

/// Which scripts and styles a page needs besides the common ones.
#[derive(Clone, Copy, Default)]
pub struct Needs {
    pub graph: bool,
    pub tables: bool,
    pub timeline: bool,
}

fn style(root: &str, file: &str) -> Markup {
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
                script nonce=(nonce) { "setAppBasePath('" (text(base)) "')" }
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
