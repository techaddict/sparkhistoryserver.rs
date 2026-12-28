//! S3 allows names that `object_store` doesn't, such as `a//b`, and then it fails for all files of a
//! listing. Everyone who runs jobs can make one, so this takes them out of what S3 sends.
use object_store::client::{
    ClientOptions, HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse,
    HttpResponseBody, HttpService, ReqwestConnector,
};

#[derive(Debug, Default)]
pub struct Connector(ReqwestConnector);

impl HttpConnector for Connector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Service(self.0.connect(options)?)))
    }
}

#[derive(Debug)]
struct Service(HttpClient);

#[async_trait::async_trait]
impl HttpService for Service {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let query = request.uri().query().unwrap_or_default();
        let is_listing = query.split('&').any(|part| part == "list-type=2");
        let response = self.0.execute(request).await?;
        if !is_listing || !response.status().is_success() {
            return Ok(response);
        }
        let (head, body) = response.into_parts();
        let body = body.bytes().await?;
        let body = match std::str::from_utf8(&body) {
            Ok(text) => without_odd_names(text).into(),
            Err(_) => body,
        };
        Ok(HttpResponse::from_parts(head, HttpResponseBody::from(body)))
    }
}

/// The names are escaped, so what looks like a tag is one.
fn without_odd_names(listing: &str) -> String {
    let mut text = listing.to_owned();
    for (item, name) in [("Contents", "Key"), ("CommonPrefixes", "Prefix")] {
        let (start, end) = (format!("<{item}>"), format!("</{item}>"));
        let mut parts = text.split(&start);
        let mut kept = parts.next().unwrap_or_default().to_owned();
        for part in parts {
            let (inside, after) = part.split_once(&end).unwrap_or((part, ""));
            let found = inside.split_once(&format!("<{name}>"));
            let found = found.and_then(|(_, rest)| rest.split_once(&format!("</{name}>")));
            if !found.is_some_and(|(name, _)| is_odd(name)) {
                kept.extend([&start, inside, &end]);
            }
            kept.push_str(after);
        }
        text = kept;
    }
    text
}

/// Folders have a slash at their end.
fn is_odd(name: &str) -> bool {
    let name = name.strip_suffix('/').unwrap_or(name);
    let escaped_control = name.split("&#").skip(1).any(|code| {
        let code = code.split(';').next().unwrap_or_default();
        let code = match code.strip_prefix('x') {
            Some(code) => u32::from_str_radix(code, 16),
            None => code.parse(),
        };
        code.is_ok_and(|code| code < 0x20 || code == 0x7f)
    });
    escaped_control
        || name.contains(|letter: char| letter.is_ascii_control())
        || name.split('/').any(|part| matches!(part, "" | "." | ".."))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_odd_name_does_not_hide_the_others() {
        let list = |files: &[&str], folders: &[&str]| {
            let mut text = "<ListBucketResult><Prefix>p/</Prefix>".to_owned();
            for name in files {
                text += &format!("<Contents><Key>{name}</Key><Size>1</Size></Contents>");
            }
            for name in folders {
                text += &format!("<CommonPrefixes><Prefix>{name}</Prefix></CommonPrefixes>");
            }
            text + "</ListBucketResult>"
        };
        let odd = ["p//a", "/p/a", "p/./a", "p/..", "p/a//", "p/a&#x1;", "p/a&#10;", "p/a\u{7f}"];
        let files = ["p/a/app.shs", "p/b/", "p/a &amp; b&#x2F;", "p/..."];
        let folders = ["p/a/", "p/b/"];
        let all = |good: &[&'static str]| [&odd[..4], good, &odd[4..]].concat();
        let left = without_odd_names(&list(&all(&files), &all(&folders)));
        assert_eq!(left, list(&files, &folders));
    }
}
