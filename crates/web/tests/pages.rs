//! Compares pages with saved ones. `tools/compare_pages.py` found the saved ones equal to those of
//! Spark's history server. After a change, compare again, and then save the new pages with
//! `SAVE_PAGES=1 cargo test -p shs-web --test pages`.
mod common;

use common::{get, site};
use shs_web::Site;
use std::fs;
use std::path::Path;

fn check(site: &Site, name: &str, address: &str) {
    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("tests/pages/{name}.html"));
    let page = get(site, address);
    assert!(page.starts_with("<!DOCTYPE html>"), "{address}: {page}");
    // One tag per line, so that `git diff` shows what changed.
    let page = page.replace("><", ">\n<");
    if std::env::var_os("SAVE_PAGES").is_some() {
        fs::write(&file, &page).unwrap();
    }
    let saved = fs::read_to_string(&file).unwrap_or_default();
    if let Some((at, (ours, saved))) =
        page.lines().zip(saved.lines()).enumerate().find(|(_, (ours, saved))| ours != saved)
    {
        panic!("{name}.html, line {}:\n{ours}\ninstead of\n{saved}", at + 1);
    }
    assert_eq!(page.len(), saved.len(), "{name}.html");
}

#[test]
fn pages_of_an_application_with_failures() {
    let (site, _store) = site("api/tests/rules/logs", "");
    for (name, page) in [
        ("jobs", "jobs/"),
        (
            "jobs-sorted",
            "jobs/?completedJob.sort=Duration&completedJob.pageSize=2&completedJob.page=2&failedJob.desc=x",
        ),
        ("job-with-skipped-stage", "jobs/job/?id=4"),
        ("stages", "stages/"),
        ("stage-with-failures", "stages/stage/?id=8&attempt=0&task.eventTimelinePageSize=5"),
        ("storage", "storage/"),
        ("rdd", "storage/rdd/?id=1&block.sort=Block+Name&block.desc=true"),
        ("executors", "executors/"),
        ("environment", "environment/"),
    ] {
        check(&site, name, &format!("/history/app-rules/{page}"));
    }
}

#[test]
fn graphs_and_descriptions_with_markup() {
    let (site, _store) = site("web/tests/pages/logs", "spark.ui.dagGraph.retainedRootRDDs 2");
    check(&site, "graphs", "/history/local-dag2/jobs/job/?id=1");
    check(&site, "descriptions", "/history/local-dag2/jobs/");
}

#[test]
fn the_list_of_applications_follows_the_settings() {
    let (site, _store) = site(
        "api/tests/rules/logs",
        "spark.history.ui.title Our <jobs>\nspark.history.ui.maxApplications 7",
    );
    let page = get(&site, "/");
    assert!(page.contains("<title>Our &lt;jobs&gt;</title>"));
    assert!(page.contains("setAppLimit(7)"));
    assert!(page.contains("Show incomplete applications"));
    let incomplete = get(&site, "/?showIncomplete=true");
    assert!(incomplete.contains("No incomplete applications found!"));
}

#[test]
fn every_script_and_style_that_a_page_names_is_there() {
    let (site, _store) = site("api/tests/rules/logs", "");
    let mut files = 0;
    for page in [
        "",
        "history/app-rules/jobs/",
        "history/app-rules/stages/stage/?id=8&attempt=0",
        "history/app-rules/executors/",
        "history/app-rules/environment/",
    ] {
        let page = get(&site, &format!("/{page}"));
        for link in page.split('"').filter(|text| text.starts_with("/static/")) {
            assert!(!get(&site, link).starts_with("404"), "{link}");
            files += 1;
        }
    }
    assert!(files > 50, "{files}");
}
