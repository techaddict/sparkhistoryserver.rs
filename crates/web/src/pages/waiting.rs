//! What there is instead of an application's pages while its event log is converted. Spark's browser
//! just waits then.
use crate::layout::{Needs, server_page};
use crate::request::Request;
use crate::text::text;
use maud::{Markup, PreEscaped, html};
use shs_api::NO_FILE;
use shs_api::library::{Attempt, Later, NOT_YET};
use shs_api::queue::Position;

/// The page asks again after this many milliseconds.
const AGAIN: u32 = 1000;

pub fn show(request: &Request, attempt: &Attempt) -> Markup {
    let library = &request.site.library;
    let percent = |read: u64, all: u64| (read * 100).checked_div(all).unwrap_or(100);
    let content = html! {
        p { a href={ (request.root) "/" } { "Back to Main page" } }
        p {
            @if attempt.later == Some(Later::File) {
                (NO_FILE)
            } @else {
                "The event log of " (text(&attempt.info.id))
                @if attempt.info.completed {
                    " is converted once, and after that its pages open at once."
                } @else {
                    " is converted first. It still grows, so that happens again later when \
                     someone opens a page."
                }
            }
            " This page loads again by itself."
        }
        @if let Some(problem) = &library.away {
            p { "This waits for the storage: " (text(problem)) }
        } @else {
            @match library.position(attempt) {
                Some(Position::Runs(read, all)) => {
                    @let percent = percent(read, all);
                    .progress role="progressbar" aria-valuenow=(percent) aria-valuemin="0"
                        aria-valuemax="100" {
                        .progress-bar style={ "width: " (percent) "%" } { (percent) "%" }
                    }
                    p { "Read " (megabytes(read)) " of " (megabytes(all)) "." }
                }
                // Others can be converted now, for a long time.
                Some(Position::Waits(0)) => { p { "This event log comes next." } }
                Some(Position::Waits(before)) => {
                    p { "Event logs that come before this one: " (before) }
                }
                None if attempt.later == Some(Later::Log) => {
                    p {
                        "The event log can't be converted now. The server tries it again when it looks \
                         for new logs, but after a long try only some time later."
                    }
                }
                // It is done, and shown soon.
                None => {}
            }
        }
        (load_again(request))
    };
    server_page(request, &attempt.info.name, Needs::default(), content)
}

/// For an application that isn't found while the server starts.
pub fn not_yet(request: &Request, id: &str) -> Markup {
    let content = html! {
        p { a href={ (request.root) "/" } { "Back to Main page" } }
        p {
            "Application " (text(id)) " not found, but there may be more. " (NOT_YET)
            " This page loads again by itself."
        }
        @if let Some(problem) = &request.site.library.away {
            p { "This waits for the storage: " (text(problem)) }
        }
        (load_again(request))
    };
    server_page(request, "Not Found Yet", Needs::default(), content)
}

fn load_again(request: &Request) -> Markup {
    let load = format!("setTimeout(() => location.reload(), {AGAIN});");
    html! { script nonce=(request.nonce) { (PreEscaped(load)) } }
}

fn megabytes(bytes: u64) -> String {
    format!("{:.1} MB", bytes as f64 / 1e6)
}
