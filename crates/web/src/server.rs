//! The HTTP side of the server.
use crate::{Answer, Site, Visit, error_page};
use anyhow::{Context, Result};
use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response as HttpResponse};
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
use shs_api::response::Response;
use std::sync::Arc;
use tokio::net::TcpListener;
use tower_http::compression::CompressionLayer;

/// These could end a text in a script or a tag.
const NOT_IN_PAGES: &AsciiSet =
    &CONTROLS.add(b' ').add(b'"').add(b'\'').add(b'<').add(b'>').add(b'\\');

/// Serves until the process ends.
pub async fn serve(listener: TcpListener, site: Site) -> Result<()> {
    let router = Router::new()
        .fallback(axum::routing::get(answer))
        .layer(CompressionLayer::new())
        .with_state(Arc::new(site));
    axum::serve(listener, router).await.context("serve")
}

async fn answer(State(site): State<Arc<Site>>, uri: Uri, headers: HeaderMap) -> HttpResponse {
    // Knox, a proxy for Hadoop clusters, sends its own path along.
    let root = headers.get("X-Forwarded-Context").and_then(|root| root.to_str().ok());
    let mut visit = Visit::new(root.unwrap_or_default());
    if let Some(base) = &site.settings.proxy_base {
        visit.root = utf8_percent_encode(base, NOT_IN_PAGES).to_string();
    }
    let policy = policy(&visit.nonce);
    let work = move || {
        let (path, query) = (uri.path(), uri.query().unwrap_or_default());
        if path.starts_with("/api/") {
            return api_response(shs_api::get(&site.library, path, query));
        }
        page_response(site.get(&visit, path, query), path, &headers)
    };
    // Reading a large stage takes a while, so it must not hold up other requests.
    let mut response = tokio::task::spawn_blocking(work).await.unwrap_or_else(|_| {
        (StatusCode::INTERNAL_SERVER_ERROR, [(header::CONTENT_TYPE, "text/plain")], "")
            .into_response()
    });
    protect(response.headers_mut(), &policy);
    response
}

/// The headers that Spark sends with everything. The policy decides which scripts may run.
fn protect(headers: &mut HeaderMap, policy: &str) {
    let fixed = [
        (header::CACHE_CONTROL, "no-cache, no-store, must-revalidate"),
        (header::CONTENT_SECURITY_POLICY, policy),
        (header::X_FRAME_OPTIONS, "SAMEORIGIN"),
        (header::X_XSS_PROTECTION, "0"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ];
    for (name, value) in fixed {
        let value = HeaderValue::from_str(value).expect("plain text");
        headers.entry(name).or_insert(value);
    }
}

fn policy(nonce: &str) -> String {
    format!(
        "default-src 'self'; script-src 'self' 'nonce-{nonce}'; style-src 'self' 'unsafe-inline'; \
         img-src 'self' data:; object-src 'none'; base-uri 'self'; frame-ancestors 'self';"
    )
}

fn page_response(answer: Answer, path: &str, headers: &HeaderMap) -> HttpResponse {
    let status = |status| StatusCode::from_u16(status).expect("a valid status");
    let content = |content_type: &'static str| [(header::CONTENT_TYPE, content_type)];
    match answer {
        Answer::Page { status: code, html } => {
            (status(code), content("text/html;charset=utf-8"), html).into_response()
        }
        Answer::Json => (content("text/json;charset=utf-8"), "").into_response(),
        Answer::File { content_type, body } => {
            // Browsers keep the file, and ask each time whether it is still the same.
            let tag = format!("\"{:08x}\"", crc32c::crc32c(body));
            let known = headers.get(header::IF_NONE_MATCH).is_some_and(|known| *known == tag);
            let caching = [(header::CACHE_CONTROL, "no-cache".to_owned()), (header::ETAG, tag)];
            if known {
                return (StatusCode::NOT_MODIFIED, caching).into_response();
            }
            (content(content_type), caching, body).into_response()
        }
        Answer::Redirect { to, permanent } => {
            let code = if permanent { 301 } else { 302 };
            match HeaderValue::from_str(&to) {
                Ok(to) => (status(code), [(header::LOCATION, to)]).into_response(),
                Err(_) => status(400).into_response(),
            }
        }
        Answer::Error { status: code, message } => {
            let page = error_page(code, path, &message);
            (status(code), content("text/html;charset=utf-8"), page).into_response()
        }
    }
}

fn api_response(response: Response) -> HttpResponse {
    let status = StatusCode::from_u16(response.status).expect("a valid status");
    let content_type = [(header::CONTENT_TYPE, response.content_type)];
    let Some(download) = response.download else {
        return (status, content_type, response.body).into_response();
    };
    let disposition = format!("attachment; filename={}", download.file_name);
    let disposition = [(header::CONTENT_DISPOSITION, latin1(&disposition))];
    (status, content_type, disposition, download.body()).into_response()
}

/// Like Spark's web server, which puts a space for a letter that Latin-1 doesn't have.
fn latin1(text: &str) -> HeaderValue {
    let bytes = text.encode_utf16().map(|unit| match u8::try_from(unit) {
        Ok(byte) if byte >= b' ' && byte != 0x7f => byte,
        _ => b' ',
    });
    HeaderValue::from_bytes(&bytes.collect::<Vec<_>>()).expect("no control characters")
}
