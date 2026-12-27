//! What a page knows about the request: its parameters, and where the server is.
use crate::settings::Settings;
use crate::text::{Clock, escape};
use shs_api::library::Library;
use shs_replay::scala_order::{mutable_map_order, string_map_order};

/// Why a page can't be shown.
#[derive(Debug)]
pub enum Problem {
    /// Java's `IllegalArgumentException`, which a page or a table can cause.
    BadRequest(String),
    Failed(anyhow::Error),
}

pub type Result<T> = std::result::Result<T, Problem>;

impl From<anyhow::Error> for Problem {
    fn from(error: anyhow::Error) -> Self {
        Self::Failed(error)
    }
}

pub fn bad(message: impl Into<String>) -> Problem {
    Problem::BadRequest(message.into())
}

/// The parts of the server that every page can use.
pub struct Site {
    pub library: Library,
    pub settings: Settings,
    pub clock: Clock,
}

/// How a request reaches the server.
pub struct Visit {
    /// The path under which a proxy shows this server. Mostly empty.
    pub root: String,
    /// Allows the scripts of this page only.
    pub nonce: String,
}

impl Visit {
    pub fn new(root: &str) -> Self {
        // It goes into links and scripts.
        let plain = |c: char| c.is_ascii_alphanumeric() || "/._-~".contains(c);
        let is_path = root.starts_with('/') && !root.starts_with("//");
        let root = if is_path && root.chars().all(plain) { root } else { "" };
        Self { root: root.to_owned(), nonce: uuid::Uuid::new_v4().to_string() }
    }
}

pub struct Request<'a> {
    pub site: &'a Site,
    pub root: &'a str,
    pub nonce: &'a str,
    /// The first value of each parameter, in Scala's order.
    params: Vec<(String, String)>,
}

impl<'a> Request<'a> {
    pub fn new(site: &'a Site, visit: &'a Visit, query: &str) -> Self {
        let mut params: Vec<(String, String)> = Vec::new();
        for (name, value) in form_urlencoded::parse(query.as_bytes()) {
            let name = safe(&name);
            if !params.iter().any(|(known, _)| *known == name) {
                params.push((name, safe(&value)));
            }
        }
        // Spark puts them into a mutable map, and then into an immutable one.
        mutable_map_order(&mut params, |(name, _)| name);
        string_map_order(&mut params, |(name, _)| name);
        Self { site, root: &visit.root, nonce: &visit.nonce, params }
    }

    pub fn param(&self, name: &str) -> Option<&str> {
        self.params.iter().find(|(key, _)| key == name).map(|(_, value)| value.as_str())
    }

    pub fn flag(&self, name: &str) -> Result<Option<bool>> {
        let flag = |value: &str| match value.to_ascii_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => Err(bad(format!("For input string: \"{value}\""))),
        };
        self.param(name).map(flag).transpose()
    }

    pub fn date(&self, ms: i64) -> String {
        self.site.clock.date(ms)
    }
}

/// Spark's `XssSafeRequest`: no line breaks and single quotes, and no HTML.
fn safe(text: &str) -> String {
    let mut text = text.replace(['\r', '\n', '\''], "");
    for code in ["%0D", "%0d", "%0A", "%0a", "%27"] {
        text = text.replace(code, "");
    }
    escape(&text)
}
