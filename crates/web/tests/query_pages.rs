//! The pages about SQL queries.
mod common;

use common::{check, get, site};

#[test]
fn pages_of_small_real_applications() {
    let (site, _store) = site("api/tests/live/logs", "");
    for (name, page) in
        [("sql", "local-1798141814918/SQL/"), ("query", "local-1798141814918/SQL/execution/?id=3")]
    {
        check(&site, name, &format!("/history/{page}"));
    }
}

#[test]
fn pages_of_an_application_with_odd_names_and_numbers() {
    let (site, _store) = site("web/tests/pages/logs", "");
    for (name, page) in
        [("odd-query", "SQL/execution/?id=3"), ("odd-query-with-parent", "SQL/execution/?id=12")]
    {
        check(&site, name, &format!("/history/app-odd/{page}"));
    }
}

#[test]
fn a_setting_shows_queries_below_the_one_that_started_them() {
    for (properties, value) in
        [("", "true"), ("spark.ui.groupSQLSubExecutionEnabled false", "false")]
    {
        let (site, _store) = site("web/tests/pages/logs", properties);
        let page = get(&site, "/history/app-odd/SQL/");
        assert!(page.contains(&format!("data-value=\"{value}\"")), "{page}");
    }
}

#[test]
fn wrong_parameters_get_sparks_answers() {
    let (site, _store) = site("web/tests/pages/logs", "");
    for (page, answer) in [
        ("SQL/execution/", "400 requirement failed: Missing execution id parameter"),
        ("SQL/execution/?id=x", "400 For input string: \"x\""),
    ] {
        assert_eq!(get(&site, &format!("/history/app-odd/{page}")), answer, "{page}");
    }
    let page = get(&site, "/history/app-odd/SQL/execution/?id=99999");
    assert!(page.contains("No information to display for query 99999"), "{page}");
}

#[test]
fn every_script_and_style_that_these_pages_name_is_there() {
    let (site, _store) = site("web/tests/pages/logs", "");
    for page in ["SQL/", "SQL/execution/?id=3"] {
        let page = get(&site, &format!("/history/app-odd/{page}"));
        for link in page.split('"').filter(|text| text.starts_with("/static/")) {
            assert!(!get(&site, link).starts_with("404"), "{link}");
        }
    }
}
