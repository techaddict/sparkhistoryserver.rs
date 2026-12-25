//! The sessions and operations of a Spark Connect server.
use crate::app::OpenApp;
use crate::query::Query;
use crate::response::{Failure, Reply, bad_request, json, not_found};
use anyhow::Result;
use base64::Engine;
use base64::alphabet::URL_SAFE;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use serde::Serialize;
use shs_format::container::BlockKind;
use shs_format::proto::{ClientOperation, ClientSession, ClientTexts, Clients};

/// As lenient as Java's, except for the number of `=` at the end.
const BASE64: GeneralPurpose = GeneralPurpose::new(
    &URL_SAFE,
    GeneralPurposeConfig::new()
        .with_decode_padding_mode(DecodePaddingMode::Indifferent)
        .with_decode_allow_trailing_bits(true),
);

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SessionView {
    session_id: String,
    user_id: String,
    start_timestamp: i64,
    finish_timestamp: i64,
    total_execution: i32,
    total_time: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OperationView {
    job_tag: String,
    operation_id: String,
    session_id: String,
    user_id: String,
    statement: String,
    state: String,
    start_timestamp: i64,
    finish_timestamp: i64,
    close_timestamp: i64,
    duration: i64,
    execution_time: i64,
    spark_session_tags: Vec<String>,
    job_ids: Vec<String>,
    sql_exec_ids: Vec<String>,
    detail: String,
    #[serde(skip)]
    only_statement: bool,
}

fn clients(app: &OpenApp) -> Result<Clients> {
    let clients: Option<Clients> = app.reader.message(BlockKind::Clients, 0, 0)?;
    let mut clients = clients.unwrap_or_default();
    clients.sessions.retain(|session| !session.dropped);
    clients.operations.retain(|operation| !operation.dropped);
    Ok(clients)
}

pub fn sessions(app: &OpenApp, query: &Query) -> Reply {
    let sessions = page(clients(app)?.sessions, query)?;
    json(&sessions.into_iter().map(session_view).collect::<Vec<_>>())
}

/// Two users can have a session with the same ID, so the request must name the user.
pub fn session(app: &OpenApp, id: &str, query: &Query) -> Reply {
    let user = query.first("userId").ok_or_else(|| bad_request("userId is required."))?;
    // There may be none at the end, but not too few or too many.
    let padded = !user.contains('=') || user.len() % 4 == 0;
    let user = BASE64.decode(user).ok().filter(|_| padded);
    let user = user.ok_or_else(|| bad_request("userId must be a base64url-encoded string."))?;
    let user = String::from_utf8_lossy(&user);
    let mut sessions = clients(app)?.sessions.into_iter();
    let session = sessions.find(|session| session.id == id && session.user == user);
    json(&session_view(session.ok_or_else(|| not_found(format!("unknown session id: {id}")))?))
}

pub fn operations(app: &OpenApp, query: &Query) -> Reply {
    json(&operation_views(app, page(clients(app)?.operations, query)?)?)
}

pub fn operation(app: &OpenApp, query: &Query) -> Reply {
    let tag = query.given("jobTag").ok_or_else(|| bad_request("jobTag is required."))?;
    let operation = clients(app)?.operations.into_iter().find(|operation| operation.key == tag);
    let operation = operation.ok_or_else(|| not_found(format!("unknown jobTag: {tag}")))?;
    json(&operation_views(app, vec![operation])?.pop())
}

fn page<T>(all: Vec<T>, query: &Query) -> Result<Vec<T>, Failure> {
    let offset = query.number::<i32>("offset")?.unwrap_or(0).max(0) as usize;
    Ok(match query.number::<i32>("length")?.unwrap_or(-1) {
        ..=0 => all,
        length => all.into_iter().skip(offset).take(length as usize).collect(),
    })
}

/// Until now for something that has not ended.
fn time_between(start: i64, end: i64) -> i64 {
    (if end == 0 { crate::now() } else { end }) - start
}

fn session_view(session: ClientSession) -> SessionView {
    SessionView {
        session_id: session.id,
        user_id: session.user,
        start_timestamp: session.start_time,
        finish_timestamp: session.finish_time,
        total_execution: session.operations,
        total_time: time_between(session.start_time, session.finish_time),
    }
}

fn operation_views(app: &OpenApp, operations: Vec<ClientOperation>) -> Result<Vec<OperationView>> {
    let ids: Vec<_> = operations.iter().map(|operation| operation.texts).collect();
    let mut views: Vec<_> = operations.into_iter().map(operation_view).collect();
    app.reader.shared(BlockKind::ClientTexts, &ids, |at, texts: ClientTexts| {
        let view = &mut views[at];
        view.statement = texts.statement;
        if !view.only_statement {
            view.detail = texts.error;
        }
        Ok(())
    })?;
    Ok(views)
}

/// Without its texts.
fn operation_view(mut operation: ClientOperation) -> OperationView {
    operation.jobs.sort_unstable();
    operation.queries.sort_unstable();
    OperationView {
        job_tag: operation.key,
        operation_id: operation.id,
        session_id: operation.session_id,
        user_id: operation.user,
        statement: String::new(),
        state: operation.state,
        start_timestamp: operation.start_time,
        finish_timestamp: operation.finish_time,
        close_timestamp: operation.close_time,
        duration: time_between(operation.start_time, operation.close_time),
        execution_time: time_between(operation.start_time, operation.finish_time),
        spark_session_tags: operation.tags,
        job_ids: operation.jobs.iter().map(i32::to_string).collect(),
        sql_exec_ids: operation.queries.iter().map(i64::to_string).collect(),
        detail: String::new(),
        only_statement: operation.only_statement,
    }
}
