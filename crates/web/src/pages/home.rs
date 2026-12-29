//! The list of applications, after Spark's `HistoryPage`. A script loads it from the REST API.
use crate::layout::{Needs, module, script, server_page};
use crate::pages::waiting;
use crate::request::{Request, Result};
use crate::text::text;
use maud::{Markup, PreEscaped, html};

pub fn show(request: &Request) -> Result<Markup> {
    let running = request.flag("showIncomplete")?.unwrap_or(false);
    let library = &request.site.library;
    let root = request.root;
    let limit = format!(
        "import {{setAppLimit}} from \"{root}/static/historypage.js\";\nsetAppLimit({});",
        request.site.settings.max_applications
    );
    let count = library.in_work();
    let folders = library.folders.as_ref().map(|folders| folders.text()).unwrap_or_default();
    let content = html! {
        (module(root, "historypage-common.js"))
        (module(root, "utils.js"))
        .container-fluid {
            ul.list-unstyled {
                // Spark looks for commas too, so one folder with a comma in its name is also cut.
                @let parts: Vec<_> = folders.split(',').map(str::trim).collect();
                @if parts.len() > 1 {
                    li {
                        strong { "Event log directory:" } " " (parts.len()) " directories "
                        a.ms-1 data-bs-toggle="collapse" href="#logDirList" role="button"
                            aria-expanded="false" aria-controls="logDirList" { "(show)" }
                        ul #logDirList .collapse."mt-1" {
                            @for part in parts { li { (text(part)) } }
                        }
                    }
                } @else {
                    li { strong { "Event log directory:" } " " (text(&folders)) }
                }
            }
            @if count > 0 {
                p {
                    "There are " (count) " event log(s) currently being processed which may \
                     result in additional applications getting listed on this page. Refresh the \
                     page to view updates. "
                }
            }
            @if let Some(scanned) = library.scanned {
                p { "Last updated: " span #last-updated { (scanned) } }
            }
            p { "Client local time zone: " span #time-zone {} }
        }
        .container-fluid {
            @if library.has_any(!running) {
                (script(root, "dataTables.rowsGroup.js"))
                (module(root, "historypage.js"))
                script type="module" nonce=(request.nonce) { (PreEscaped(limit)) }
                #history-summary {}
            } @else if running {
                h4 { "No incomplete applications found!" }
            } @else {
                h4 { "No completed applications found!" }
                @if count == 0 {
                    p {
                        "Did you specify the correct logging directory? Please verify your setting \
                         of "
                        span style="font-style:italic" { "spark.history.fs.logDirectory" }
                        " listed above and whether you have the permissions to access it." br;
                        " It is also possible that your application did not run to completion or did \
                         not stop the SparkContext."
                    }
                }
            }
        }
        .container-fluid {
            a href={ (root) "/?showIncomplete=" (!running) } {
                (if running { "Back to completed applications" }
                 else { "Show incomplete applications" })
            }
            p { a href={ (root) "/logPage/?self&logType=out" } { "Show server log" } }
        }
    };
    let title = &request.site.settings.title;
    Ok(server_page(request, title, Needs { tables: true, ..Needs::default() }, content))
}

/// For an application or attempt that isn't there. `next` is what comes after the application in the
/// address, which can be an attempt. Also returns the status of the answer.
pub fn not_found(request: &Request, id: &str, next: Option<&str>) -> (u16, Markup) {
    let next = next.filter(|next| !next.is_empty());
    let library = &request.site.library;
    let problems = library.problems.iter().filter(|((known, attempt), _)| {
        known == id && (attempt.is_none() || next.is_none() || attempt.as_deref() == next)
    });
    let mut problems = problems.peekable();
    if library.scanned.is_none() && problems.peek().is_none() {
        return (503, waiting::not_yet(request, id));
    }
    let content = html! {
        .row { "Application " (text(id)) " not found." }
        @for ((_, attempt), problem) in problems {
            .row {
                @match attempt {
                    Some(attempt) => { "The event log of attempt " (text(attempt)) }
                    None => { "Its event log" }
                }
                " can't be converted: " (text(problem))
            }
        }
    };
    (404, server_page(request, "Not Found", Needs::default(), content))
}
