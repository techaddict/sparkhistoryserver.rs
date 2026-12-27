//! The settings of the application. A script fills the page in from the REST API.
use crate::app::AppPage;
use crate::layout::{Needs, app_page, module};
use maud::{Markup, PreEscaped, html};

/// Spark's own settings with their defaults, recorded from the version that this server follows.
const DEFAULTS: &str = include_str!("../../assets/config-defaults.json");

const TABS: [(&str, &str, &str); 7] = [
    ("runtime-tab", "runtime", "Runtime Information"),
    ("spark-props-tab", "spark-props", "Spark Properties"),
    ("resource-profiles-tab", "resource-profiles", "Resource Profiles"),
    ("hadoop-props-tab", "hadoop-props", "Hadoop Properties"),
    ("system-props-tab", "system-props", "System Properties"),
    ("metrics-props-tab", "metrics-props", "Metrics Properties"),
    ("classpath-tab", "classpath", "Classpath Entries"),
];

pub fn show(page: &AppPage) -> Markup {
    let root = page.request.root;
    let defaults = DEFAULTS.replace("{time zone}", page.request.site.clock.zone());
    let content = html! {
        span {
            #spark-config-defaults.d-none { (PreEscaped(defaults)) }
            ."d-flex align-items-start" {
                #envTabs."nav flex-column nav-pills me-3" role="tablist"
                    aria-orientation="vertical" style="min-width: 200px;" {
                    @for (at, (id, target, name)) in TABS.into_iter().enumerate() {
                        button #(id)."nav-link".active[at == 0]."text-start" data-bs-toggle="pill"
                            data-bs-target={ "#" (target) } type="button" role="tab"
                            aria-controls=(target) aria-selected=(at == 0) { (name) " " }
                    }
                }
                #envTabContent."tab-content flex-fill" {
                    @for (at, (id, target, _)) in TABS.into_iter().enumerate() {
                        #(target)."tab-pane fade".show[at == 0].active[at == 0] role="tabpanel"
                            aria-labelledby=(id) {
                            ."text-center p-3" {
                                ."spinner-border text-primary" role="status" {
                                    span.visually-hidden { "Loading..." }
                                }
                            }
                        }
                    }
                }
            }
            (module(root, "utils.js"))
            (module(root, "environmentpage.js"))
        }
    };
    app_page(page, "Environment", Needs { tables: true, ..Needs::default() }, content)
}
