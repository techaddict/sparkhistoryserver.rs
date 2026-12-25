//! The HTTP side of the server.
use crate::library::Library;
use anyhow::{Context, Result};
use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, Uri, header};
use axum::response::{IntoResponse, Response as HttpResponse};
use std::sync::Arc;
use tokio::net::TcpListener;

/// Serves until the process ends.
pub async fn serve(listener: TcpListener, library: Library) -> Result<()> {
    let router = Router::new().fallback(axum::routing::get(answer)).with_state(Arc::new(library));
    axum::serve(listener, router).await.context("serve")
}

async fn answer(State(library): State<Arc<Library>>, uri: Uri) -> HttpResponse {
    let work = move || crate::get(&library, uri.path(), uri.query().unwrap_or_default());
    // Reading a large stage takes a while, so it must not hold up other requests.
    match tokio::task::spawn_blocking(work).await {
        Ok(response) => {
            let status = StatusCode::from_u16(response.status).expect("a valid status");
            let content_type = [(header::CONTENT_TYPE, response.content_type)];
            let Some(download) = response.download else {
                return (status, content_type, response.body).into_response();
            };
            let disposition = format!("attachment; filename={}", download.file_name);
            let disposition = [(header::CONTENT_DISPOSITION, disposition)];
            (status, content_type, disposition, download.body()).into_response()
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, [(header::CONTENT_TYPE, "text/plain")], "")
            .into_response(),
    }
}
