//! The sessions of Spark Connect and of the JDBC/ODBC server, and what they ran. Spark has two
//! copies of these pages, which differ in some columns and words.
use crate::app::{AppPage, Tab};
use crate::layout::{Needs, app_page, error_cell, folding};
use crate::request::{Result, bad};
use crate::table::{Column, Table, or_message, page_number, sort_column};
use crate::text::{encode_url, java_order, long_duration, text};
use maud::{Markup, html};
use shs_api::connect::{self, Server, clients, decode_user, encode_user, time_between};
use shs_format::proto::{ClientOperation, ClientSession, ClientTexts};
use std::cmp::Ordering;

const CLASS: &str =
    "table table-bordered table-sm table-striped table-head-clickable table-cell-width-limited";
const COMPLAINTS: [&str; 2] = ["Unknown column"; 2];
/// In Spark's order, which the tables sort by.
const STATES: [&str; 8] =
    ["STARTED", "COMPILED", "READY", "CANCELED", "TIMEDOUT", "FAILED", "FINISHED", "CLOSED"];

fn server(page: &AppPage) -> Server {
    if page.tab == Tab::Thrift { Server::Thrift } else { Server::Connect }
}

/// All sessions and operations.
pub fn show(page: &AppPage) -> Result<Markup> {
    let server = server(page);
    let clients = clients(page.app, server)?;
    let online = clients.sessions.iter().filter(|session| session.finish_time == 0).count();
    let running = clients.operations.iter().filter(|one| is_active(one, server)).count();
    let (title, what, operations) = match server {
        Server::Connect => ("Spark Connect", "Request(s)", "Request Statistics"),
        Server::Thrift => ("JDBC/ODBC Server", "SQL statement(s)", "SQL Statistics"),
    };
    let counted = |name: &str, count: usize| html! { (name) " (" (count) ")" };
    let session_title = counted("Session Statistics", clients.sessions.len());
    let operation_title = counted(operations, clients.operations.len());
    let content = html! {
        (facts(page, None))
        br;
        h4 { (online) " session(s) are online, running " (running) " " (what) }
        (section("sessionstat", session_title, sessions(page, clients.sessions)?))
        (section(
            "sqlstat",
            operation_title,
            self::operations(page, "sqlstat", clients.operations)?,
        ))
    };
    Ok(app_page(page, title, Needs::default(), content))
}

/// One session.
pub fn session(page: &AppPage) -> Result<Markup> {
    let server = server(page);
    let id = page.request.required("id")?;
    let user = match server {
        Server::Connect => {
            let user = page.request.param("userId");
            let user = user.ok_or_else(|| bad("requirement failed: Missing userId parameter"))?;
            Some(
                decode_user(user)
                    .ok_or_else(|| bad("userId must be a base64url-encoded string."))?,
            )
        }
        Server::Thrift => None,
    };
    let all = clients(page.app, server)?;
    let is_wanted =
        |one: &ClientSession| one.id == id && user.as_ref().is_none_or(|user| *user == one.user);
    let session = all.sessions.iter().find(|session| is_wanted(session));
    let mut own = all.operations;
    own.retain(|one| one.session_id == id && user.as_ref().is_none_or(|user| *user == one.user));
    let (title, name) = match server {
        Server::Connect => ("Spark Connect Session", "Request Statistics"),
        Server::Thrift => ("JDBC/ODBC Session", "SQL Statistics"),
    };
    let content = match (session, server) {
        (None, Server::Connect) => {
            html! { div { "No information to display for session " (text(id)) } }
        }
        (None, Server::Thrift) => {
            return Err(bad(format!("requirement failed: Invalid sessionID[{id}]")));
        }
        (Some(session), _) => {
            let created = page.request.date(session.start_time);
            let user = text(&session.user);
            html! {
                (facts(page, (server == Server::Connect).then_some(id)))
                br;
                h4 { @match server {
                    Server::Connect => {
                        "User " (user) " , Session created at " (created) " , Total run "
                        (session.operations) " Request(s)"
                    }
                    Server::Thrift => {
                        "User " (user) ", IP " (text(&session.ip)) ", Session created at "
                        (created) ", Total run " (session.operations) " SQL"
                    }
                } }
                (section("sqlsessionstat", html! { (name) }, operations(page, "sqlsessionstat", own)?))
            }
        }
    };
    Ok(app_page(page, title, Needs::default(), content))
}

fn facts(page: &AppPage, session: Option<&str>) -> Markup {
    let start = page.app.info.start_time;
    html! {
        ul.list-unstyled {
            @if let Some(session) = session { li { strong { "Session ID: " } " " (text(session)) } }
            li { strong { "Started at: " } " " (page.request.date(start)) }
            li { strong { "Time since start: " } (long_duration(shs_api::now() - start)) }
        }
    }
}

fn section(tag: &str, title: Markup, table: Option<Markup>) -> Markup {
    let table = table.unwrap_or_else(|| html! { "No statistics have been generated yet." });
    let name = format!("collapse-aggregated-{tag}");
    folding(Some(tag), &format!("aggregated-{tag}"), &name, title, table)
}

fn is_active(operation: &ClientOperation, server: Server) -> bool {
    let state = operation.state.as_str();
    match server {
        Server::Connect => ["STARTED", "COMPILED", "READY"].contains(&state),
        // Until it is closed, as it still holds its results.
        Server::Thrift => !["FAILED", "CANCELED", "TIMEDOUT", "CLOSED"].contains(&state),
    }
}

fn duration(ms: i64) -> Markup {
    text(&long_duration(ms))
}

/// The time of an event, which may not have come yet.
fn date(page: &AppPage, ms: i64) -> Markup {
    html! { @if ms > 0 { (page.request.date(ms)) } }
}

fn session_link(page: &AppPage, id: &str, user: &str) -> Markup {
    let path = format!("/{}/session/?id=", page.tab.path());
    let link = page.link(&match server(page) {
        Server::Connect => format!("{path}{}&userId={}", encode_url(id), encode_user(user)),
        Server::Thrift => format!("{path}{id}"),
    });
    html! { a href=(text(&link)) { (text(id)) } }
}

struct Session {
    session: ClientSession,
    duration: i64,
}

/// `None` without any rows. Spark doesn't read the parameters of the table then.
fn sessions(page: &AppPage, sessions: Vec<ClientSession>) -> Result<Option<Markup>> {
    if sessions.is_empty() {
        return Ok(None);
    }
    let server = server(page);
    let rows = sessions.into_iter().map(|session| {
        let duration = time_between(session.start_time, session.finish_time);
        Session { session, duration }
    });
    let mut columns = vec![Column::<Session>::new(
        "User",
        "",
        Some(|a, b| java_order(&a.session.user, &b.session.user)),
    )];
    if server == Server::Thrift {
        columns.push(Column::new("IP", "", Some(|a, b| java_order(&a.session.ip, &b.session.ip))));
    }
    columns.extend([
        Column::<Session>::new(
            "Session ID",
            "",
            Some(|a, b| java_order(&a.session.id, &b.session.id)),
        ),
        Column::new("Start Time", "", Some(|a, b| a.session.start_time.cmp(&b.session.start_time))),
        Column::new(
            "Finish Time",
            "",
            Some(|a, b| a.session.finish_time.cmp(&b.session.finish_time)),
        ),
        Column::new(
            "Duration",
            "Elapsed time since session start, or until closed if the session was closed",
            Some(|a, b| a.duration.cmp(&b.duration)),
        ),
        Column::new(
            "Total Execute",
            "Number of operations submitted in this session",
            Some(|a, b| a.session.operations.cmp(&b.session.operations)),
        ),
    ]);
    if server == Server::Connect {
        let help = "Current cached ML model usage for an active Spark Connect session";
        columns.push(Column::new("ML Cache", help, None));
    }
    let row = |Session { session, duration }: &Session| {
        html! {
            tr {
                td { (text(&session.user)) }
                @if server == Server::Thrift { td { (text(&session.ip)) } }
                td { (session_link(page, &session.id, &session.user)) }
                td { (page.request.date(session.start_time)) }
                td { (date(page, session.finish_time)) }
                td { (self::duration(*duration)) }
                td { (session.operations) }
                // Only a running application knows it.
                @if server == Server::Connect { td { span { "N/A" } } }
            }
        }
    };
    let tag = "sessionstat";
    let number = page_number(page.request, tag)?;
    let table = table(page, tag, "", columns).show(page.request, number, rows.collect(), row);
    or_message("job", table).map(Some)
}

fn table<'a, T>(
    page: &AppPage,
    tag: &'a str,
    own: &str,
    columns: Vec<Column<'a, T>>,
) -> Table<'a, T> {
    let path = page.link(&format!("/{}/{own}", page.tab.path()));
    Table {
        tag,
        id: tag,
        class: CLASS,
        columns,
        default_sort: "Start Time",
        complaints: COMPLAINTS,
        path: format!("{path}?{}", page.request.other_tables(tag)),
        anchor: tag,
        header_anchor: tag,
    }
}

struct Operation {
    operation: ClientOperation,
    /// IDs as texts, which Spark sorts as such.
    jobs: Vec<String>,
    queries: Vec<String>,
    /// From start to finish, and to the closing.
    times: [i64; 2],
    /// Read when a page or an order needs them.
    texts: Option<ClientTexts>,
}

impl Operation {
    fn new(mut operation: ClientOperation) -> Self {
        fn sorted(ids: impl Iterator<Item = String>) -> Vec<String> {
            let mut ids: Vec<_> = ids.collect();
            ids.sort_unstable();
            ids
        }
        operation.tags.sort_unstable_by(|a, b| java_order(a, b));
        let time = |end| time_between(operation.start_time, end);
        Self {
            jobs: Vec::new(),
            queries: sorted(operation.queries.iter().map(i64::to_string)),
            times: [time(operation.finish_time), time(operation.close_time)],
            texts: None,
            operation,
        }
    }

    fn statement(&self) -> &str {
        self.texts.as_ref().map_or("", |texts| &texts.statement)
    }

    /// Its error, or else its plan.
    fn detail(&self) -> &str {
        match &self.texts {
            Some(texts) if !self.operation.only_statement => {
                if texts.error.is_empty() {
                    &texts.plan
                } else {
                    &texts.error
                }
            }
            _ => "",
        }
    }

    fn state_position(&self) -> Option<usize> {
        STATES.iter().position(|state| *state == self.operation.state)
    }
}

fn add_texts(page: &AppPage, rows: &mut [Operation]) -> Result<()> {
    let mut rows: Vec<_> = rows.iter_mut().filter(|row| row.texts.is_none()).collect();
    let ids: Vec<_> = rows.iter().map(|row| row.operation.texts).collect();
    Ok(connect::texts(page.app, &ids, |at, texts| {
        rows[at].texts = Some(texts);
        Ok(())
    })?)
}

type Order = fn(&Operation, &Operation) -> Ordering;

fn operations(
    page: &AppPage,
    tag: &str,
    operations: Vec<ClientOperation>,
) -> Result<Option<Markup>> {
    if operations.is_empty() {
        return Ok(None);
    }
    let number = page_number(page.request, tag)?;
    let mut rows: Vec<_> = operations.into_iter().map(Operation::new).collect();
    if let Ok(Some("Statement" | "Detail")) =
        sort_column(page.request, tag).as_ref().map(Option::as_deref)
    {
        add_texts(page, &mut rows)?;
    }
    let of_session = tag == "sqlsessionstat";
    let columns = operation_columns(server(page), of_session);
    let table = table(page, tag, if of_session { "session/" } else { "" }, columns);
    let table = table.show_some(page.request, number, rows, |shown| {
        for row in shown.iter_mut() {
            row.jobs = row.operation.jobs.iter().map(i32::to_string).collect();
            row.jobs.sort_unstable();
        }
        add_texts(page, shown)?;
        Ok(html! { @for row in shown { (operation_row(page, row, of_session)) } })
    });
    or_message("job", table).map(Some)
}

fn operation_columns(server: Server, of_session: bool) -> Vec<Column<'static, Operation>> {
    let plain = |name, order: Order| Column::new(name, "", Some(order));
    let mut columns = vec![plain("User", |a, b| java_order(&a.operation.user, &b.operation.user))];
    let by_job: Order = |a, b| {
        let first = |row: &Operation| row.operation.jobs.iter().map(i32::to_string).min();
        first(a).cmp(&first(b))
    };
    match server {
        Server::Connect => {
            columns.push(plain("Job ID", by_job));
            columns.push(plain("SQL Query ID", |a, b| a.queries.first().cmp(&b.queries.first())));
            if !of_session {
                columns.push(plain("Session ID", |a, b| {
                    java_order(&a.operation.session_id, &b.operation.session_id)
                }));
            }
        }
        Server::Thrift => {
            columns.push(plain("JobID", by_job));
            columns
                .push(plain("GroupID", |a, b| java_order(&a.operation.group, &b.operation.group)));
        }
    }
    let time = |name, tooltip, order: Order| Column::new(name, tooltip, Some(order));
    columns.extend([
        plain("Start Time", |a, b| a.operation.start_time.cmp(&b.operation.start_time)),
        time("Finish Time", "Execution finish time, before fetching the results", |a, b| {
            a.operation.finish_time.cmp(&b.operation.finish_time)
        }),
        time("Close Time", "Operation close time after fetching the results", |a, b| {
            a.operation.close_time.cmp(&b.operation.close_time)
        }),
        time("Execution Time", "Difference between start time and finish time", |a, b| {
            a.times[0].cmp(&b.times[0])
        }),
        time("Duration", "Difference between start time and close time", |a, b| {
            a.times[1].cmp(&b.times[1])
        }),
        plain("Statement", |a, b| java_order(a.statement(), b.statement())),
        plain("State", |a, b| a.state_position().cmp(&b.state_position())),
    ]);
    if server == Server::Connect {
        columns.extend([
            plain("Operation ID", |a, b| java_order(&a.operation.id, &b.operation.id)),
            plain("Job Tag", |a, b| java_order(&a.operation.key, &b.operation.key)),
            plain("Spark Session Tags", |a, b| {
                match (a.operation.tags.first(), b.operation.tags.first()) {
                    (Some(a), Some(b)) => java_order(a, b),
                    (a, b) => a.is_some().cmp(&b.is_some()),
                }
            }),
        ]);
    }
    columns.push(plain("Detail", |a, b| java_order(a.detail(), b.detail())));
    columns
}

fn operation_row(page: &AppPage, row: &Operation, of_session: bool) -> Markup {
    let one = &row.operation;
    let server = server(page);
    let links = |ids: &[String], path: &str| {
        let link = |id| page.link(&format!("{path}?id={id}"));
        html! { @for id in ids { a href=(link(id)) { "[" (id) "]" } } }
    };
    let state = match server {
        Server::Connect if is_active(one, server) => "RUNNING",
        _ => &one.state,
    };
    html! {
        tr {
            td { (text(&one.user)) }
            td { (links(&row.jobs, "/jobs/job/")) }
            @match server {
                Server::Connect => {
                    td { (links(&row.queries, "/SQL/execution/")) }
                    @if !of_session { td { (session_link(page, &one.session_id, &one.user)) } }
                }
                Server::Thrift => td { (text(&one.group)) },
            }
            td { (page.request.date(one.start_time)) }
            td { (date(page, one.finish_time)) }
            td { (date(page, one.close_time)) }
            td { (duration(row.times[0])) }
            td { (duration(row.times[1])) }
            td { span.description-input { (text(row.statement())) } }
            td { (state) }
            @if server == Server::Connect {
                td { (text(&one.id)) }
                td { (text(&one.key)) }
                td { (text(&one.tags.join(", "))) }
            }
            (error_cell(row.detail()))
        }
    }
}
