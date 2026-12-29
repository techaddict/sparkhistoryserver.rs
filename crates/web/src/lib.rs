//! The pages of Spark's history server. `Site::get` answers a request without any network, so
//! tests can call it directly.
mod app;
mod charts;
mod description;
mod graph;
mod layout;
mod log_page;
mod pages;
mod plan_graph;
mod reports;
mod request;
pub mod server;
pub mod settings;
mod state_metrics;
mod table;
pub mod text;
mod timeline;

use app::{AppPage, Tab, app_path};
use include_dir::{Dir, include_dir};
use maud::Markup;
use pages::{
    clients, environment, executors, home, job, jobs, query, sql, stage, stages, statistics,
    storage, streaming, waiting,
};
use percent_encoding::percent_decode_str;
use request::{Problem, Request, Result};
pub use request::{Site, Visit};
use text::escape;

/// Spark's scripts, styles and images, unchanged.
static STATIC: Dir = include_dir!("$CARGO_MANIFEST_DIR/assets/static");

pub enum Answer {
    Page {
        status: u16,
        html: String,
    },
    /// An empty page, as Spark gives for `/json` after the address of a page.
    Json,
    Text(String),
    File {
        content_type: &'static str,
        body: &'static [u8],
    },
    /// To this address, for good or not.
    Redirect {
        to: String,
        permanent: bool,
    },
    Error {
        status: u16,
        message: String,
    },
}

impl Site {
    /// Answers everything but the REST API. `path` starts after the host.
    pub fn get(&self, visit: &Visit, path: &str, query: &str) -> Answer {
        let request = Request::new(self, visit, query);
        let decoded: Vec<_> = path
            .split('/')
            .skip(1)
            .map(|part| percent_decode_str(part).decode_utf8_lossy().into_owned())
            .collect();
        let parts: Vec<&str> = decoded.iter().map(String::as_str).collect();
        match parts[..] {
            ["static" | "history" | "json" | "logPage" | "log" | "api"] => {
                with_slash(&request, path, query)
            }
            ["static", ref file @ ..] => static_file(&file.join("/")),
            ["json", ..] => Answer::Json,
            ["history", ""] => {
                Answer::Redirect { to: format!("{}/", request.root), permanent: false }
            }
            ["history", id, ref rest @ ..] => self.application(&request, id, rest, path, query),
            ["logPage", "json"] => with_slash(&request, path, query),
            ["logPage", "json", ..] => Answer::Json,
            ["logPage", ..] => page(200, log_page::show(&request)),
            ["log", ..] => match log_page::plain(&request) {
                Ok(text) => Answer::Text(text),
                Err(problem) => failed(problem),
            },
            _ => page(200, home::show(&request)),
        }
    }

    /// The application attempt whose history file a request needs, by its ID.
    pub fn needs(&self, path: &str) -> Option<(String, Option<String>)> {
        if path.starts_with("/api/") {
            return shs_api::needs(path);
        }
        let mut parts = path.split('/').skip(1);
        let mut next = || Some(percent_decode_str(parts.next()?).decode_utf8_lossy().into_owned());
        if next()? != "history" {
            return None;
        }
        // An address that ends here is only redirected.
        let (id, attempt) = (next()?, next()?);
        let attempt = self.library.find(&id, None).is_none().then_some(attempt);
        // The same for one that ends after the attempt.
        if attempt.is_some() {
            next()?;
        }
        self.library.find(&id, attempt.as_deref())?;
        Some((id, attempt))
    }

    fn application(
        &self,
        request: &Request,
        id: &str,
        rest: &[&str],
        path: &str,
        query: &str,
    ) -> Answer {
        let not_found = || {
            let (status, html) = home::not_found(request, id, rest.first().copied());
            page(status, Ok(html))
        };
        let Some((newest, name)) = self.library.newest(id) else { return not_found() };
        // An application without attempts comes first, and then the first part is an attempt.
        let (attempt, rest) = match (self.library.find(id, None), rest) {
            (Some(attempt), rest) => (attempt, rest),
            (None, [] | [""]) => {
                let newest = app_path("", newest).split_off("/history/".len());
                let path = format!("{}{newest}", path.trim_end_matches('/'));
                return Answer::Redirect {
                    to: with_query(request, &path, query),
                    permanent: false,
                };
            }
            (None, [attempt, rest @ ..]) => match self.library.find(id, Some(attempt)) {
                Some(attempt) => (attempt, rest),
                None => return not_found(),
            },
        };
        let with_slash = || with_slash(request, path, query);
        let (tab, page_name) = match rest {
            [] => return with_slash(),
            [tab, page_name @ ..] => (*tab, page_name),
        };
        let Some(app) = &attempt.app else { return page(200, Ok(waiting::show(request, attempt))) };
        let sections = match app.sections() {
            Ok(sections) => sections,
            Err(error) => return failed(error.into()),
        };
        let base = app_path(id, app.attempt());
        let Some(tab) = Tab::all(sections).find(|known| known.path() == tab) else {
            let to = format!("{}{base}/jobs/", request.root);
            return Answer::Redirect { to, permanent: false };
        };
        let context = AppPage { request, app, name, tab, sections, path: base };
        match page_name {
            [] | ["json"] => with_slash(),
            ["json", ..] => Answer::Json,
            [name] if tab.pages().contains(name) => with_slash(),
            [name, "json"] if tab.pages().contains(name) => with_slash(),
            [name, "json", ..] if tab.pages().contains(name) => Answer::Json,
            ["hold" | "resume"] | [_, "kill"] if is_action(tab, page_name) => with_slash(),
            _ if is_action(tab, page_name) => {
                Answer::Error { status: 405, message: "Method Not Allowed".into() }
            }
            [name, ..] => {
                let name = Some(*name).filter(|name| tab.pages().contains(name));
                page(200, show(&context, tab, name.unwrap_or_default()))
            }
        }
    }
}

/// The parts of Spark's UI that change a running application.
fn is_action(tab: Tab, page: &[&str]) -> bool {
    matches!(
        (tab, page),
        (Tab::Jobs, ["job", "kill", ..] | ["hold" | "resume", ..])
            | (Tab::Stages, ["stage", "kill", ..])
    )
}

fn show(page: &AppPage, tab: Tab, name: &str) -> Result<Markup> {
    match (tab, name) {
        (Tab::Jobs, "job") => job::show(page),
        (Tab::Jobs, "") => jobs::show(page),
        (Tab::Stages, "stage") => stage::show(page),
        // Pools are only known while an application runs.
        (Tab::Stages, "pool") => {
            let name = page.request.param("poolname").filter(|name| !name.is_empty());
            Err(request::bad(match name {
                Some(name) => format!("Unknown pool: {name}"),
                None => "Missing poolname parameter".into(),
            }))
        }
        (Tab::Stages, "") => stages::show(page),
        (Tab::Storage, "rdd") => storage::rdd(page),
        (Tab::Storage, "") => storage::show(page),
        (Tab::Environment, "") => Ok(environment::show(page)),
        (Tab::Executors, "") => Ok(executors::show(page)),
        (Tab::Sql, "execution") => query::show(page),
        (Tab::Sql, "") => Ok(sql::show(page)),
        (Tab::Streaming, "statistics") => statistics::show(page),
        (Tab::Streaming, "") => streaming::show(page),
        (Tab::Connect | Tab::Thrift, "session") => clients::session(page),
        (Tab::Connect | Tab::Thrift, "") => clients::show(page),
        // `Tab::pages` has no other names.
        _ => Err(request::bad(format!("Unknown page: {name}"))),
    }
}

fn with_slash(request: &Request, path: &str, query: &str) -> Answer {
    Answer::Redirect { to: with_query(request, path, query), permanent: true }
}

fn with_query(request: &Request, path: &str, query: &str) -> String {
    let root = request.root;
    match query {
        "" => format!("{root}{path}/"),
        query => format!("{root}{path}/?{query}"),
    }
}

fn page(status: u16, content: Result<Markup>) -> Answer {
    match content {
        Ok(html) => Answer::Page { status, html: html.into_string() },
        Err(problem) => failed(problem),
    }
}

fn failed(problem: Problem) -> Answer {
    match problem {
        Problem::BadRequest(message) | Problem::BadNumber(message) => {
            Answer::Error { status: 400, message }
        }
        Problem::Failed(error) => Answer::Error { status: 500, message: format!("{error:#}") },
    }
}

/// The page for an error, as Spark's web server writes it.
pub fn error_page(status: u16, path: &str, message: &str) -> String {
    let (path, message) = (escape(path), escape(message));
    format!(
        "<html>\n<head>\n<meta http-equiv=\"Content-Type\" content=\"text/html;charset=utf-8\"/>\n\
         <title>Error {status} {message}</title>\n</head>\n<body>\n\
         <h2>HTTP ERROR {status} {message}</h2>\n<table>\n\
         <tr><th>URI:</th><td>{path}</td></tr>\n<tr><th>STATUS:</th><td>{status}</td></tr>\n\
         <tr><th>MESSAGE:</th><td>{message}</td></tr>\n</table>\n\n</body>\n</html>\n"
    )
}

fn static_file(name: &str) -> Answer {
    let Some(file) = STATIC.get_file(name) else {
        return Answer::Error { status: 404, message: "Not Found".into() };
    };
    let content_type = match name.rsplit('.').next().unwrap_or_default() {
        "css" => "text/css",
        "js" => "text/javascript",
        "svg" => "image/svg+xml",
        "html" => "text/html",
        _ => "application/json",
    };
    Answer::File { content_type, body: file.contents() }
}
