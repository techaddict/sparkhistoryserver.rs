//! What a request gives back.
use crate::download::Download;
use serde::Serialize;

#[derive(Debug, PartialEq)]
pub struct Response {
    pub status: u16,
    pub content_type: &'static str,
    pub body: Vec<u8>,
    /// Sent in place of `body`.
    pub download: Option<Download>,
}

/// A request that can't be answered: its status and message.
#[derive(Debug)]
pub struct Failure(pub u16, pub String);

pub type Reply = Result<Response, Failure>;

pub fn json(value: &impl Serialize) -> Reply {
    let body = serde_json::to_vec(value).map_err(|error| Failure(500, error.to_string()))?;
    Ok(json_text(body))
}

/// An answer that is JSON already.
pub fn json_text(body: Vec<u8>) -> Response {
    Response { status: 200, content_type: "application/json", body, download: None }
}

pub fn not_found(message: impl Into<String>) -> Failure {
    Failure(404, message.into())
}

pub fn bad_request(message: impl Into<String>) -> Failure {
    Failure(400, message.into())
}

pub fn unavailable(message: impl Into<String>) -> Failure {
    Failure(503, message.into())
}

impl From<Failure> for Response {
    fn from(Failure(status, message): Failure) -> Self {
        Self { status, content_type: "text/plain", body: message.into_bytes(), download: None }
    }
}

/// A damaged file or the like.
impl From<anyhow::Error> for Failure {
    fn from(error: anyhow::Error) -> Self {
        Failure(500, format!("{error:#}"))
    }
}
