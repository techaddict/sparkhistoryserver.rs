//! What a page knows about the request: its parameters, and where the server is.
use crate::settings::Settings;
use crate::text::{Clock, escape};
use percent_encoding::percent_decode;
use shs_api::library::Library;
use shs_replay::scala_order::{mutable_map_order, string_map_order};
use std::str::FromStr;
use std::sync::Arc;

/// Why a page can't be shown.
#[derive(Debug)]
pub enum Problem {
    /// Java's `IllegalArgumentException`, which a page or a table can cause.
    BadRequest(String),
    /// The same for a number.
    BadNumber(String),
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
#[derive(Clone)]
pub struct Site {
    pub library: Arc<Library>,
    pub settings: Arc<Settings>,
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

/// A path without its `.` and `..`. `None` if Spark's web server refuses it, as others could take
/// it for another path.
pub fn plain_path(path: &str) -> Option<String> {
    let is_code = |text: &str| {
        let digits = text.as_bytes().get(..2).unwrap_or_default();
        digits.len() == 2
            && digits.iter().all(u8::is_ascii_hexdigit)
            && !digits.eq_ignore_ascii_case(b"2f")
    };
    if !path.split('%').skip(1).all(is_code) {
        return None;
    }
    let mut parts = Vec::new();
    let mut given = path.split('/').skip(1).peekable();
    while let Some(part) = given.next() {
        let is_last = given.peek().is_none();
        match part {
            "" if !is_last => return None,
            "." | ".." => {
                if part == ".." {
                    parts.pop()?;
                }
                if is_last {
                    parts.push("");
                }
            }
            part => parts.push(part),
        }
    }
    Some(format!("/{}", parts.join("/")))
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

    /// A parameter that must be there.
    pub fn required(&self, name: &str) -> Result<&str> {
        self.param(name)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| bad(format!("requirement failed: Missing {name} parameter")))
    }

    pub fn number(&self, name: &str, default: i32) -> Result<i32> {
        self.param(name).map_or(Ok(default), number)
    }

    pub fn flag(&self, name: &str) -> Result<Option<bool>> {
        let flag = |value: &str| match value.to_ascii_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => Err(bad(format!("For input string: \"{value}\""))),
        };
        self.param(name).map(flag).transpose()
    }

    /// The parameters that belong to other tables of the page, for this table's links.
    pub fn other_tables(&self, tag: &str) -> String {
        let others = self.params.iter().filter(|(name, _)| !name.starts_with(tag));
        let mut others: Vec<_> = others.collect();
        mutable_map_order(&mut others, |(name, _)| name);
        others.iter().map(|(name, value)| format!("{name}={value}")).collect::<Vec<_>>().join("&")
    }

    pub fn date(&self, ms: i64) -> String {
        self.site.clock.date(ms)
    }
}

pub fn number<T: FromStr>(text: &str) -> Result<T> {
    text.parse().map_err(|_| Problem::BadNumber(format!("For input string: \"{text}\"")))
}

/// Spark's `XssSafeRequest`: no line breaks and single quotes, and no HTML.
fn safe(text: &str) -> String {
    let mut text = text.replace(['\r', '\n', '\''], "");
    for code in ["%0D", "%0d", "%0A", "%0a", "%27"] {
        text = text.replace(code, "");
    }
    escape(&text)
}

/// Decodes until nothing changes, for proxies that encode the parameters once more.
pub fn decode(text: &str) -> Result<String> {
    let mut text = text.to_owned();
    loop {
        let next = decode_once(&text)?;
        if next == text {
            return Ok(text);
        }
        text = next;
    }
}

/// Java's `URLDecoder.decode`.
pub fn decode_once(text: &str) -> Result<String> {
    for (at, _) in text.match_indices('%') {
        let wrong = |message: &str| bad(format!("URLDecoder: {message}"));
        let mut code = text[at + 1..].chars();
        let (Some(a), Some(b)) = (code.next(), code.next()) else {
            return Err(wrong("Incomplete trailing escape (%) pattern"));
        };
        if let Some(index) = [a, b].iter().position(|digit| !digit.is_ascii_hexdigit()) {
            return Err(wrong(&format!(
                "Illegal hex characters in escape (%) pattern - Error at index {index} in: \"{a}{b}\""
            )));
        }
    }
    Ok(percent_decode(text.replace('+', " ").as_bytes()).decode_utf8_lossy().into())
}
