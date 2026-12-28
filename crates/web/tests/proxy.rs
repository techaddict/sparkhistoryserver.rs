//! A proxy can show this server under another path.
mod common;

use std::io::{Read, Write};

/// The links of the first page to a style, for a request through Knox.
fn style(properties: &str) -> String {
    let (site, _store) = common::site("api/tests/rules/logs", properties);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            shs_web::server::serve(listener, shs_web::server::Current::new(site)).await
        })
    });
    let mut stream = std::net::TcpStream::connect(address).unwrap();
    let request =
        "GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\nX-Forwarded-Context: /knox\r\n";
    write!(stream, "{request}\r\n").unwrap();
    let mut page = String::new();
    stream.read_to_string(&mut page).unwrap();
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
