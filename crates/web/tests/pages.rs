//! The pages of the server itself.
mod common;

use common::{get, site};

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
    let page = get(&site, "/");
    let links = page.split('"').filter(|text| text.starts_with("/static/"));
    assert!(links.clone().count() > 15);
    for link in links {
        assert!(!get(&site, link).starts_with("404"), "{link}");
    }
}
