//! A proxy can show this server under another path.
mod common;

/// The links of the first page to a style, for a request through Knox.
fn style(properties: &str) -> String {
    let (address, _, _store) = common::serve("api/tests/rules/logs", properties);
    let page = common::send(address, "GET", "/", "X-Forwarded-Context: /knox\r\n");
    let page = String::from_utf8(page).unwrap();
    page.split("webui.css").next().unwrap().rsplit("href=\"").next().unwrap().to_owned()
}

#[test]
fn the_setting_comes_before_the_header() {
    assert_eq!(style(""), "/knox/static/");
    assert_eq!(style("spark.ui.proxyBase /spark"), "/spark/static/");
    assert_eq!(style("spark.ui.proxyBase"), "/static/");
    assert_eq!(style("spark.ui.proxyBase https://proxy:8443/a"), "https://proxy:8443/a/static/");
    assert_eq!(style("spark.ui.proxyBase /a'\"<b"), "/a%27%22%3Cb/static/");
}
