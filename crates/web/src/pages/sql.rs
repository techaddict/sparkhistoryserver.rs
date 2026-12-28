//! The list of SQL queries, after Spark's `AllExecutionsPage`. Scripts fill it from the REST API.
use crate::app::AppPage;
use crate::layout::{Needs, app_page, script};
use maud::{Markup, html};

pub fn show(page: &AppPage) -> Markup {
    let root = page.request.root;
    let spinner = html! {
        ."text-center p-3" {
            ."spinner-border text-primary" role="status" { span.visually-hidden { "Loading..." } }
        }
    };
    let content = html! {
        span {
            #group-sub-exec-config style="display:none"
                data-value=(page.request.site.settings.group_queries) {}
            #sql-summary-bar.mb-3 { (spinner) }
            #sql-executions-table { (spinner) }
            (script(root, "sql/sql-table-utils.js"))
            (script(root, "sql/allexecutionspage.js"))
        }
    };
    app_page(page, "SQL / DataFrame", Needs { tables: true, ..Needs::default() }, content)
}
