//! What the pages of one application share.
use crate::request::Request;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use shs_api::app::{OpenApp, Sections};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Tab {
    Jobs,
    Stages,
    Storage,
    Environment,
    Executors,
    Sql,
    Thrift,
    Streaming,
    Connect,
}

impl Tab {
    /// As in the address.
    pub fn path(self) -> &'static str {
        match self {
            Self::Jobs => "jobs",
            Self::Stages => "stages",
            Self::Storage => "storage",
            Self::Environment => "environment",
            Self::Executors => "executors",
            Self::Sql => "SQL",
            Self::Thrift => "sqlserver",
            Self::Streaming => "StreamingQuery",
            Self::Connect => "connect",
        }
    }

    /// The names of its pages besides the first one.
    pub fn pages(self) -> &'static [&'static str] {
        match self {
            Self::Jobs => &["job"],
            Self::Stages => &["stage", "pool"],
            Self::Storage => &["rdd"],
            Self::Environment | Self::Executors => &[],
            Self::Sql => &["execution"],
            Self::Thrift | Self::Connect => &["session"],
            Self::Streaming => &["statistics"],
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Jobs => "Jobs",
            Self::Stages => "Stages",
            Self::Storage => "Storage",
            Self::Environment => "Environment",
            Self::Executors => "Executors",
            Self::Sql => "SQL / DataFrame",
            Self::Thrift => "JDBC/ODBC Server",
            Self::Streaming => "Structured Streaming",
            Self::Connect => "Connect",
        }
    }

    /// In Spark's order. The last four are only there when the application has something to show.
    pub fn all(sections: Sections) -> impl Iterator<Item = Self> {
        let tabs = [
            (Self::Jobs, true),
            (Self::Stages, true),
            (Self::Storage, true),
            (Self::Environment, true),
            (Self::Executors, true),
            (Self::Sql, sections.sql),
            (Self::Thrift, sections.thrift),
            (Self::Streaming, sections.streaming),
            (Self::Connect, sections.connect),
        ];
        tabs.into_iter().filter(|(_, shown)| *shown).map(|(tab, _)| tab)
    }
}

pub struct AppPage<'a> {
    pub request: &'a Request<'a>,
    pub app: &'a OpenApp,
    /// As in the list of applications, which has one name for all attempts.
    pub name: &'a str,
    pub tab: Tab,
    pub sections: Sections,
    /// `/history/<id>`, or `/history/<id>/<attempt>`.
    pub path: String,
}

impl AppPage<'_> {
    pub fn tabs(&self) -> impl Iterator<Item = Tab> {
        Tab::all(self.sections)
    }

    /// The address of another page of this application. `page` starts with a slash.
    pub fn link(&self, page: &str) -> String {
        format!("{}{}{page}", self.request.root, self.path)
    }
}

/// All but the letters that mean nothing special in a path, in HTML or in a script.
const SPECIAL: AsciiSet = NON_ALPHANUMERIC.remove(b'-').remove(b'.').remove(b'_').remove(b'~');

/// The address of an application without a proxy's path. A log can name any ID, so what this
/// returns must be safe to put into links and scripts as it is.
pub fn app_path(id: &str, attempt: Option<&str>) -> String {
    let encode = |text| utf8_percent_encode(text, &SPECIAL);
    let attempt = attempt.map(|attempt| format!("/{}", encode(attempt))).unwrap_or_default();
    format!("/history/{}{attempt}", encode(id))
}

/// When the application ended, as its replay found it. -1 if it did not.
pub fn end_time(app: &OpenApp) -> i64 {
    let info = &app.info;
    match info.unlisted_end_time {
        Some(end) => end,
        None if info.end_not_replayed => -1,
        None => info.end_time,
    }
}
