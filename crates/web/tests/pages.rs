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
fn a_timeline_can_have_a_limit_below_0() {
    let limits = ["jobs -4", "stages -5", "tasks -6", "executors -7"]
        .map(|limit| format!("spark.ui.timeline.{}\n", limit.replace(' ', ".maximum ")));
    let (site, _store) = site("api/tests/rules/logs", &limits.concat());
    for (page, notes) in [
        ("jobs/", ["recent -4 submitted/completed jobs", "recent -7 added/removed executors"]),
        ("jobs/job/?id=4", ["recent -5 submitted/completed stages", "recent -7 added/removed"]),
        ("stages/stage/?id=8&attempt=0", ["recent -6 tasks (of ", " total) are shown."]),
    ] {
        let page = get(&site, &format!("/history/app-rules/{page}"));
        assert!(notes.iter().all(|note| page.contains(note)), "{page}");
        assert!(!page.contains("new Date("), "{page}");
    }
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

#[test]
fn only_the_timeline_reads_the_order_of_the_tasks() {
    let page = "/history/app-rules/stages/stage/?id=8&attempt=0&task.sort=x";
    let (with_timeline, _store) = site("api/tests/rules/logs", "");
    assert_eq!(get(&with_timeline, page), "400 Invalid sort column: x");
    let (without, _store) = site("api/tests/rules/logs", "spark.ui.timelineEnabled false");
    assert!(get(&without, page).starts_with("<!DOCTYPE html>"));
}

#[test]
fn a_job_can_name_a_stage_many_times() {
    let folder = tempfile::tempdir().unwrap();
    let logs = folder.path().join("logs");
    fs::create_dir(&logs).unwrap();
    let rdd = r#"{"RDD ID":1,"Name":"r","Callsite":"c","Parent IDs":[],"Storage Level":{"Use Disk":false,"Use Memory":false,"Deserialized":false,"Replication":1},"Number of Partitions":1,"Number of Cached Partitions":0,"Memory Size":0,"Disk Size":0}"#;
    let stage = format!(
        r#"{{"Stage ID":0,"Stage Attempt ID":0,"Stage Name":"s","Number of Tasks":1,"RDD Info":[{rdd}],"Details":"d","Submission Time":2,"Completion Time":5,"Accumulables":[]}}"#
    );
    let log = format!(
        r#"{{"Event":"SparkListenerApplicationStart","App Name":"n","App ID":"a","Timestamp":1,"User":"u"}}
{{"Event":"SparkListenerJobStart","Job ID":0,"Submission Time":2,"Stage Infos":[{stage},{stage},{stage}],"Stage IDs":[0,0,0],"Properties":{{}}}}
{{"Event":"SparkListenerStageSubmitted","Stage Info":{stage}}}
{{"Event":"SparkListenerStageCompleted","Stage Info":{stage}}}
"#
    );
    fs::write(logs.join("a"), log).unwrap();
    let (site, _store) = site(logs.to_str().unwrap(), "");
    let page = get(&site, "/history/a/jobs/job/?id=0");
    assert_eq!(page.matches("id=\"stage-0-0\"").count(), 3);
    assert_eq!(page.matches("class=\"stage-metadata\"").count(), 1);
}
