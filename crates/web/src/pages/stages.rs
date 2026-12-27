//! The list of stages, after Spark's `AllStagesPage`.
use super::stage_table::StageTable;
use crate::app::AppPage;
use crate::layout::{Needs, app_page, folding};
use crate::request::Result;
use maud::{Markup, html};

pub fn show(page: &AppPage) -> Result<Markup> {
    let mut stages = page.app.stages()?;
    stages.reverse();
    let rdds = page.app.rdds()?.rdds;
    let kinds = [
        ("ACTIVE", "active", "Active"),
        ("PENDING", "pending", "Pending"),
        ("COMPLETE", "completed", "Completed"),
        ("SKIPPED", "skipped", "Skipped"),
        ("FAILED", "failed", "Failed"),
    ];
    let (mut facts, mut tables) = (html! {}, html! {});
    for (status, id, title) in kinds {
        let mut shown: Vec<_> =
            stages.iter().filter(|stage| stage.status == status).cloned().collect();
        if shown.is_empty() {
            continue;
        }
        if status == "FAILED" {
            shown.reverse();
        }
        let all = page.app.info.completed_stages;
        let count = match shown.len() {
            shown if status == "COMPLETE" && i64::from(all) != shown as i64 => {
                format!("{all}, only showing {shown}")
            }
            shown => shown.to_string(),
        };
        facts = html! {
            (facts)
            li id=[(status == "COMPLETE").then_some("completed-summary")] {
                a href={ "#" (id) } { strong { (title) " Stages:" } } " " (count)
            }
        };
        let table = StageTable {
            id,
            tag: &format!("{id}Stage"),
            path: "/stages/",
            failed: status == "FAILED",
            rdds: &rdds,
        };
        let table = table.show(page, shown)?;
        let target = format!("aggregated-all{title}Stages");
        let name = format!("collapse-{target}");
        let title = html! { (title) " Stages (" (count) ")" };
        tables = html! { (tables) (folding(Some(id), &target, &name, title, table)) };
    }
    let content = html! { div { ul.list-unstyled { (facts) } } (tables) };
    Ok(app_page(page, "Stages for All Jobs", Needs::default(), content))
}
