//! Which addresses redirect, fail or show a page. Recorded from Spark's history server.
mod common;

use common::{get, get_below, site};

#[test]
fn every_address_answers_like_sparks() {
    let (site, _store) = site("api/tests/spark/logs", "");
    let app = "/history/local-1422981780767";
    let attempts = "/history/local-1426533911241";
    let cases = [
        ("/static", "301 /static/"),
        ("/static/webui.css", "text/css"),
        ("/static/nope", "404 Not Found"),
        ("/static/../Cargo.toml", "404 Not Found"),
        ("/json", "301 /json/"),
        ("/json/", "json"),
        ("/api", "301 /api/"),
        ("/history", "301 /history/"),
        ("/history/", "302 /"),
        ("/history/nope", "404 page"),
        ("/history/nope/jobs/", "404 page"),
        // An application without attempts.
        ("{app}", "301 {app}/"),
        ("{app}/", "302 {app}/jobs/"),
        ("{app}/jobs", "301 {app}/jobs/"),
        ("{app}/jobs?x=1", "301 {app}/jobs/?x=1"),
        ("{app}/nope/", "302 {app}/jobs/"),
        ("{app}/jobs/json", "301 {app}/jobs/json/"),
        ("{app}/jobs/json/", "json"),
        ("{app}/jobs/job", "301 {app}/jobs/job/"),
        ("{app}/jobs/job/", "400 requirement failed: Missing id parameter"),
        ("{app}/jobs/job/?id=x", "400 For input string: \"x\""),
        ("{app}/stages/stage/", "400 requirement failed: Missing id parameter"),
        ("{app}/stages/stage/kill/", "405 Method Not Allowed"),
        ("{app}/stages/pool/", "400 Missing poolname parameter"),
        ("{app}/stages/pool/?poolname=default", "400 Unknown pool: default"),
        ("{app}/jobs/hold/", "405 Method Not Allowed"),
        ("{app}/jobs/hold", "301 {app}/jobs/hold/"),
        ("{app}/stages/stage/kill?id=1", "301 {app}/stages/stage/kill/?id=1"),
        // One with two attempts.
        ("{attempts}", "302 {attempts}/2/"),
        ("{attempts}/", "302 {attempts}/2/"),
        ("{attempts}?a=1", "302 {attempts}/2/?a=1"),
        ("{attempts}/1", "301 {attempts}/1/"),
        ("{attempts}/1/", "302 {attempts}/1/jobs/"),
        ("{attempts}/7/", "404 page"),
    ];
    for (address, expected) in cases {
        let fill = |text: &str| text.replace("{app}", app).replace("{attempts}", attempts);
        assert_eq!(get(&site, &fill(address)), fill(expected), "{address}");
    }
}

#[test]
fn links_and_redirects_start_with_the_path_of_a_proxy() {
    let (site, _store) = site("api/tests/spark/logs", "");
    let app = "/history/local-1422981780767";
    let to_jobs = get_below(&site, "/gateway/shs", &format!("{app}/"));
    assert_eq!(to_jobs, format!("302 /gateway/shs{app}/jobs/"));
    // Spark leaves the path out of these two.
    let with_slash = get_below(&site, "/gateway/shs", &format!("{app}/jobs?x=1"));
    assert_eq!(with_slash, format!("301 /gateway/shs{app}/jobs/?x=1"));
    let newest = get_below(&site, "/gateway/shs", "/history/local-1426533911241");
    assert_eq!(newest, "302 /gateway/shs/history/local-1426533911241/2/");
    let jobs = get_below(&site, "/gateway/shs", &format!("{app}/jobs/"));
    assert!(jobs.contains("src=\"/gateway/shs/static/webui.js\""));
    assert!(jobs.contains(&format!("href=\"/gateway/shs{app}/stages/\"")));
    assert!(!jobs.contains("\"/static/") && !jobs.contains("\"/history/"));
    // It is the client that sends the path, so it can't be trusted.
    for path in ["/a\"><script>", "//example.com", "javascript:"] {
        let jobs = get_below(&site, path, &format!("{app}/jobs/"));
        assert!(jobs.contains("src=\"/static/webui.js\""), "{path}");
    }
}
