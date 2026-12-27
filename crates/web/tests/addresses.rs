//! Which addresses redirect, fail or show a page. Recorded from Spark's history server.
mod common;

use common::{get, get_below, site};

#[test]
fn every_address_answers_like_sparks() {
    let (site, _store) = site("api/tests/spark/logs", "");
    let cases = [
        ("/static", "301 /static/"),
        ("/static/webui.css", "text/css"),
        ("/static/nope", "404 Not Found"),
        ("/static/../Cargo.toml", "404 Not Found"),
        ("/json", "301 /json/"),
        ("/json/", "json"),
        ("/history", "301 /history/"),
        ("/history/", "302 /"),
        ("/history/nope", "404 page"),
        ("/history/nope/jobs/", "404 page"),
    ];
    for (address, expected) in cases {
        assert_eq!(get(&site, address), expected, "{address}");
    }
}

#[test]
fn links_start_with_the_path_of_a_proxy() {
    let (site, _store) = site("api/tests/spark/logs", "");
    let page = get_below(&site, "/gateway/shs", "/");
    assert!(page.contains("src=\"/gateway/shs/static/webui.js\""));
    assert!(!page.contains("\"/static/"));
    assert_eq!(get_below(&site, "/gateway/shs", "/history/"), "302 /gateway/shs/");
    // It is the client that sends the path, so it can't be trusted.
    for path in ["/a\"><script>", "//example.com", "javascript:"] {
        let page = get_below(&site, path, "/");
        assert!(page.contains("src=\"/static/webui.js\""), "{path}");
    }
}
