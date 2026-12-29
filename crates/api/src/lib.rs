//! Spark's REST API over history files. `get` answers a request without any network, so tests can
//! call it directly.
pub mod app;
pub mod connect;
mod dates;
pub mod download;
pub mod folders;
mod java_pattern;
pub mod keeper;
pub mod library;
mod many;
pub mod messages;
mod quantiles;
mod query;
pub mod queue;
pub mod response;
pub mod settings;
pub mod sql;
mod stages;
pub mod tasks;
mod written;

use anyhow::{Result, anyhow};
use library::{Later, Library};
use percent_encoding::percent_decode_str;
use query::Query;
pub use response::Response;
use response::{Reply, json, not_found, unavailable};
use serde::Serialize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::{SystemTime, UNIX_EPOCH};

/// The Spark version whose API this is: branch-4.4 at 972cdf7a.
pub const SPARK_VERSION: &str = "4.4.0-SNAPSHOT";

/// What someone is told who asks for an application whose history file can't be opened now.
pub const NO_FILE: &str = "The storage gives no answer for the history file of this application. The \
                           server tries it again when it looks for new logs the next time.";

#[derive(Serialize)]
struct Version {
    spark: &'static str,
}

/// `path` starts after the host, such as `/api/v1/applications`.
pub fn get(library: &Library, path: &str, query: &str) -> Response {
    let query = Query::parse(query);
    route(library, path, &query).unwrap_or_else(Response::from)
}

fn route(library: &Library, path: &str, query: &Query) -> Reply {
    let raw: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    let decoded: Vec<_> =
        raw.iter().map(|part| percent_decode_str(part).decode_utf8_lossy()).collect();
    let segments: Vec<&str> = decoded.iter().map(|part| part.as_ref()).collect();
    let ["api", "v1", rest @ ..] = &segments[..] else { return Err(not_found("")) };
    match rest {
        ["version"] => json(&Version { spark: SPARK_VERSION }),
        ["applications"] => library.list(query),
        ["applications", id] => library.one(id),
        ["applications", id, tail @ ..] => {
            // An attempt ID comes before the page's name, and no page has a name like an ID.
            let (attempt, page) = match PAGES.contains(&raw[4]) {
                true => (None, tail),
                false => (Some(tail[0]), &tail[1..]),
            };
            if let (Some(attempt), []) = (attempt, page) {
                return library.one_attempt(id, attempt);
            }
            if page == ["logs"] {
                return library.logs(id, attempt);
            }
            let found = library.find(id, attempt).ok_or_else(|| library.missing(id, attempt))?;
            let app = found.app.as_ref().ok_or_else(|| {
                let reason = match found.later {
                    Some(Later::File) => NO_FILE,
                    _ => "The event log of this application is being converted.",
                };
                unavailable(library.away.as_deref().unwrap_or(reason))
            })?;
            app::handle(app, page, path, query)
        }
        _ => Err(not_found("")),
    }
}

/// The application attempt whose history file a request needs, by its ID.
pub fn needs(path: &str) -> Option<(String, Option<String>)> {
    let raw: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    let text = |part: &str| percent_decode_str(part).decode_utf8_lossy().into_owned();
    let ["api", "v1", "applications", id, rest @ ..] = &raw[..] else { return None };
    match rest {
        ["logs", ..] => None,
        [page, ..] if PAGES.contains(page) => Some((text(id), None)),
        // These only need what the list has.
        [] | [_] | [_, "logs"] => None,
        [attempt, ..] => Some((text(id), Some(text(attempt)))),
    }
}

const PAGES: [&str; 12] = [
    "jobs",
    "stages",
    "executors",
    "allexecutors",
    "allmiscellaneousprocess",
    "storage",
    "environment",
    "holdstatus",
    "threads",
    "sql",
    "connect",
    "logs",
];

/// Tells whoever runs the server. Unlike `eprintln`, this goes on when nobody reads it any more.
pub fn report(problem: &str) {
    messages::tell(problem, std::io::stderr());
}

/// Turns a panic into an error, so that one odd file doesn't end more than its own work.
pub fn caught<T>(work: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(work)).unwrap_or_else(|panic| {
        let text = panic.downcast_ref::<String>().map(String::as_str);
        let text = text.or_else(|| panic.downcast_ref::<&str>().copied());
        Err(anyhow!("this is a bug in the server: {}", text.unwrap_or("no message")))
    })
}

/// Milliseconds since 1970.
pub fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}
