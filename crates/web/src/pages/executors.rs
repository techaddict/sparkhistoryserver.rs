//! The executors. A script fills the page in from the REST API.
use crate::app::AppPage;
use crate::layout::{Needs, app_page, module};
use maud::{Markup, PreEscaped, html};

pub fn show(page: &AppPage) -> Markup {
    let root = page.request.root;
    let script = format!(
        "import {{setThreadDumpEnabled, setHeapHistogramEnabled}} \
         from \"{root}/static/executorspage.js\";\n\
         setThreadDumpEnabled(false);\nsetHeapHistogramEnabled(false)"
    );
    let content = html! {
        #active-executors {}
        #executor-detail-offcanvas."offcanvas offcanvas-end" tabindex="-1"
            aria-labelledby="executor-detail-offcanvas-label"
            style="width: 60vw; max-width: 900px;" {
            #offcanvas-resize-handle.offcanvas-resize-handle {}
            .offcanvas-header {
                h5 #executor-detail-offcanvas-label.offcanvas-title {}
                button.btn-close type="button" data-bs-dismiss="offcanvas" aria-label="Close" {}
            }
            #executor-detail-offcanvas-body.offcanvas-body {}
        }
        (module(root, "utils.js"))
        (module(root, "executorspage.js"))
        script type="module" nonce=(page.request.nonce) { (PreEscaped(script)) }
    };
    app_page(page, "Executors", Needs { tables: true, ..Needs::default() }, content)
}
