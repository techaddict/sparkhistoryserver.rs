//! The pages of Spark's history server. `Site::get` answers a request without any network, so
//! tests can call it directly.
mod layout;
mod pages;
mod request;
pub mod server;
pub mod settings;
pub mod text;

use include_dir::{Dir, include_dir};
use maud::Markup;
use pages::home;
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
        let with_slash = |permanent| Answer::Redirect { to: with_query(path, query), permanent };
        match parts[..] {
            ["static" | "history" | "json" | "logPage"] => with_slash(true),
            ["static", ref file @ ..] => static_file(&file.join("/")),
            ["json", ..] => Answer::Json,
            ["history", ""] => {
                Answer::Redirect { to: format!("{}/", request.root), permanent: false }
            }
            ["history", id, ..] => page(404, Ok(home::not_found(&request, id))),
            _ => page(200, home::show(&request)),
        }
    }
}

fn with_query(path: &str, query: &str) -> String {
    match query {
        "" => format!("{path}/"),
        query => format!("{path}/?{query}"),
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
        Problem::BadRequest(message) => Answer::Error { status: 400, message },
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
