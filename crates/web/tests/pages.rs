//! The pages about jobs, stages, storage, executors and settings.
mod common;

use common::{check, get, site};
use shs_api::folders::Folders;
use shs_api::keeper::Keeper;
use shs_format::place::Place;
use shs_replay::limits::Limits;
use shs_web::Site;
use shs_web::settings::Settings;
use shs_web::text::Clock;
use std::fs;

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

/// Checked on a Spark server built from branch-4.4 at 972cdf7a.
#[test]
fn several_folders_of_logs_are_listed_as_in_spark() {
    let dir = tempfile::tempdir().unwrap();
    let given = |name: &str| {
        let folder = dir.path().join(name);
        std::fs::create_dir_all(&folder).unwrap();
        (Place::from(&folder), format!("/logs/{name}"))
    };
    let folders = Folders::new(vec![given("a"), given("b<")], Some("Old,")).unwrap();
    let store = (&dir.path().join("store")).into();
    let (limits, settings) = (Limits::default(), Default::default());
    let keeper = Keeper::new(folders, store, None, &limits, settings, |_| {}).unwrap();
    keeper.look().unwrap();
    let settings = Settings::from_properties("").unwrap().into();
    let page = get(&Site { library: keeper.library(), settings, clock: Clock::utc() }, "/");
    let expected = "<strong>Event log directory:</strong> 2 directories <a class=\"ms-1\" \
        data-bs-toggle=\"collapse\" href=\"#logDirList\" role=\"button\" aria-expanded=\"false\" \
        aria-controls=\"logDirList\">(show)</a><ul class=\"collapse mt-1\" id=\"logDirList\">\
        <li>Old (/logs/a)</li><li>/logs/b&lt;</li></ul>";
    assert!(page.contains(expected), "{page}");
}
