# Web Pages for SQL, Structured Streaming, Spark Connect and JDBC/ODBC Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `shs serve` shows Spark's pages for SQL queries, Structured Streaming, Spark Connect and JDBC/ODBC, and they match Spark's history server in HTML and in the browser. With them, every page of an application is there.

**Architecture:** The pages go into `shs-web`, next to those of plan 4, and use the same frame, tables and tests. Four new modules hold what is more than HTML: `plan_graph.rs` writes the graph of a query's plan for Spark's script, `reports.rs` reads the reports of streaming queries, `charts.rs` collects the scripts that draw their charts, and `state_metrics.rs` has Spark's descriptions of state store metrics. All data is in the history files since plan 3, so the file format doesn't change and no log has to be converted again.

**Tech Stack:** Rust (edition 2024) as before. No new crates: `shs-web` now also uses serde and serde_json, which the other crates have. To compare: Python with selectolax, Node with Playwright and Chromium, and Spark built from source.

**Spec:** [`docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md`](../specs/2026-12-23-fast-spark-history-server-design.md). This plan completes the pages in step 3 of its build order.

**This plan is built, and the code has moved on.** An agent built each task and another one reviewed it, mostly by comparing strange logs and addresses with a Spark server. The fixes are in commits of their own. The code blocks below show the plan before those fixes, so read the code itself for how things work now. "What the reviews changed" lists what is different.

## Global Constraints

- The behavior to match is Spark `branch-4.4` at commit `972cdf7a`.
- "Spark's JavaScript, CSS and images are used unchanged, with their Apache 2.0 notices. Only the HTML that Spark builds in Scala is rebuilt, as Rust templates."
- Comparison: "HTML: follow every link on both servers, and compare each page's structure and text." "Tables: sort every column both ways, and check every page and a few searches." "Browser: compare what appears after JavaScript has run, including graphs and timelines."
- Limits: "We keep every row and mark the ones Spark would drop. Pages leave out the marked rows, so they match Spark."
- There are no view permissions, and nothing on a page can change an application.
- Text from a log is untrusted. It reaches a page only through `text`, `escape`, `escape_js`, `escape_java` or `escape_json`. Links to an application go through `app_path`, so use `page.link`.
- A page must not read all texts to show some rows.
- Event logs are never changed or deleted.
- License: Apache-2.0. No `protoc` and no Node is needed to build.
- Before each commit: `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass.

## How to read the code blocks

A path marked "(new)" is followed by the whole file. Every other path is followed by a diff against the state after the task before. Save the diff to a file and run `git apply <file>`, or make the edits by hand. `Cargo.lock` is not shown: cargo updates it on the next build, and it is part of the commit of task 1.

The code was tried out as a whole and compared with a Spark server before this plan was split into tasks. After each task, all tests pass.

These files are already in the repository, because they are data or tools and not part of the server:

- `crates/web/tests/pages/`: 15 new saved pages, and `logs/odd.zstd`, a log with odd names and numbers. The README there says where each comes from.
- `tools/compare_pages.py` and `tools/compare_browser.js`, which now also know the new pages
- a fix for a test in `crates/web/src/server.rs` that failed when the machine was fast

## What this plan leaves out

| Plan | Delivers | Done when |
| --- | --- | --- |
| 1 to 4 (done) | File format, the whole replay, the REST API, and the pages for jobs, stages, storage, environment and executors | the comparisons find no difference that is not listed |
| 5 (this one, done) | The pages for SQL, Structured Streaming, Spark Connect and JDBC/ODBC | the same comparisons match |
| 6 | S3 and HDFS, conversion in the background, the progress page, new logs while running, the server log page | the same results from S3 and HDFS as from a disk |
| 7 | The Spark plugin for 4.0 to 4.4 | its files hold the same data as converted logs |
| 8 | Full match run and the targets | 100% match, apart from the reviewed list |

What we measured with the trial code, before the reviews ("Results" has the numbers of the final code):

| Comparison with a Spark 4.4 server | Result |
| --- | --- |
| HTML of the new pages: 28 applications, every link and many odd parameters, 9,595 pages | only the differences below |
| The same for 16 logs that a script made up, about 38,600 pages. Four of them with low limits | only the differences below |
| Browser: 8 applications, 57 pages, 822 views after steps such as sorting, folding, and searching the plan | only the SQL lists of `local-thrift` and `app-odd`, where Spark's REST API fails |
| REST API: 32,376 requests | no difference |
| Pages of plan 4: 12 applications, 6,107 pages | only one default setting that depends on the heap of Spark's server, listed in plan 4 |
| A log with 1,500 SQL queries, 130 streaming queries and 80 sessions | 0.4 to 6 ms for each page, and 82 ms for the list of streaming queries |
| Converting a log of 1.9 GB | 2.6 s, as before |

Differences from Spark that we accept, besides those in plans 2 to 4:

- When the user in the address of a Connect session is not base64url, the error 400 has other words.
- Spark fails with an error 500 in these cases, and we show the page:
  - the list of streaming queries sorted by "Latest Batch", when a query has no batch yet
  - a SQL query whose plan or jobs Spark dropped because of its limits, or whose plan is missing in the log
  - a part of a plan with two metrics whose names start with "duration"
  - a report of a streaming query with a time or a number that Spark can't read. We leave that report out.
  - a pandas setting whose value is not JSON
  - a streaming query whose last report has a watermark when an earlier one has none
  - a metric in `spark.sql.streaming.ui.enabledCustomMetricList` that the state store provider doesn't know
  - a report where `durationMs`, `eventTime`, or both `sources` and `stateOperators` are null
  - a Connect or JDBC/ODBC operation or session with a null value such as the user, when Spark sorts by it
- The search on the SQL list works when a query has no description. Spark's REST API fails then.
- The session of a JDBC/ODBC or Connect client can have any ID. Spark doesn't find one with letters such as `é`. Only the other way round, we don't find one with control characters, which Spark does.
- A JDBC/ODBC session ID that ends in a lone `%` gives an error 400 in Spark, and the page here.
- The charts of a streaming query show at most 1,000 different operations, the first by name. Spark shows all, and a log of 2 MB could make a page of 415 MB.
- A report whose counts, such as `batchDuration`, are null or text is left out. Spark's own writer always writes numbers there.
- When a report comes twice and the limit of reports is nearly reached, Spark can drop the newer copy too. We keep it.
- A report that the log has before the start of its query is lost. Spark shows it once the query starts.
- Two streaming queries that still run and started in the same millisecond can change places when sorted by "Duration". Spark orders them by the time at which it looks at each.
- Spark's server saves changes to a Connect session or operation that never ended only when 100 ms have passed since the last one, by the clock of the server. So its numbers for those depend on how fast it reads the log. We show the last state.
- When Spark drops streaming queries because of `spark.sql.streaming.ui.retainedQueries`, those that ended while it read the log within the same millisecond go in any order.
- The names of the operations in the scripts of a streaming query are escaped. Spark writes them as they are.

In one place Spark's own page is broken, and ours is the same: when two batches of a streaming query started at the same time of day, to the millisecond, the script that draws the chart of operations stops with "duplicate key".

"ML Cache" on the Connect page is always "N/A", as in Spark, because only a running application knows it.

## Results

Compared with a Spark server at `972cdf7a` after all fixes. Every difference is in the list above or in an earlier plan:

| Comparison | Result |
| --- | --- |
| HTML of the new pages: 29 applications, 15,607 pages | one kind of difference, the words of an error 400 |
| The same for the odd log and 9 logs that a script made up, about 24,600 pages, half of them with low limits | only listed differences |
| HTML of the pages of plan 4: 29 applications, 37,837 pages | a default setting that depends on the heap of Spark's server, and the jobs pages of `app-order` and `local-thrift`, which fail in Spark |
| Browser, new pages: 7 applications, 38 pages, 690 views after steps such as sorting, folding, and searching the plan | no difference |
| REST API: 32,376 requests | no difference |

One picture of a plan differed in a first browser run and matched in a second one. The SQL lists of `local-thrift` and `app-odd` were left out in the browser, because Spark's REST API, which fills them, fails for these logs.

In logs with low limits and Connect sessions that never end, the numbers of those sessions differ, for the reason in the list above. So those runs use logs in which everything ends.

## What the reviews changed

- The list of streaming queries reads the reports of all queries together. With 10,000 running queries it went from 7.8 s to 0.02 s.
- The page for JDBC/ODBC makes the texts about jobs only for the rows that it shows. With 2,000 operations and 20,000 jobs in one group it went from 4.5 s and 2.7 GB to 0.35 s and 0.29 GB.
- The charts of a streaming query are limited to 1,000 operations, see above.
- Reports with the same time are in the order of Spark's keys, and the last of two equal ones counts. Dates and odd numbers in reports are read as Java reads them.
- Rows that a sorting leaves equal have the order of Spark's store, which is by UTF-16. `java_order` is now in `shs-format`.
- Small fixes for odd text: long names cut within an emoji, control characters, blanks that only Java or only Rust trims, and names that look like a script's end.

What matters for plan 6:

- Nothing in the format changed, so a history file made by plan 4 works with the new pages.
- The server converts all logs and opens all history files before it answers the first request. Plan 6 moves this to the background, and must limit how many files are open.
- A page makes several small reads from a history file. From S3 each one would be a request, so these files need a local copy or a cache.

## File Structure

| File | Purpose |
| --- | --- |
| `crates/web/src/pages/sql.rs` | The list of SQL queries, which a script fills |
| `crates/web/src/pages/query.rs` | One SQL query: its plan, jobs and settings |
| `crates/web/src/plan_graph.rs` | A plan as a graph, and the details of its nodes |
| `crates/web/src/pages/streaming.rs` | The list of streaming queries |
| `crates/web/src/pages/statistics.rs` | The charts of one streaming query |
| `crates/web/src/reports.rs` | Streaming queries and the reports about their batches |
| `crates/web/src/charts.rs` | The scripts that draw charts |
| `crates/web/src/state_metrics.rs` | Spark's descriptions of state store metrics |
| `crates/web/src/pages/clients.rs` | The sessions and operations of Spark Connect and of the JDBC/ODBC server |
| `crates/web/src/{layout,table,text,settings}.rs` | Changed: parts that the new pages share with the others |
| `crates/api/src/{sql,connect}.rs` | Changed: gives the pages the data that the REST API reads |
| `crates/web/tests/query_pages.rs` | Saved pages, wrong addresses, settings, and rows with equal times |

## How to compare with Spark

You need Spark built at `972cdf7a` (`./build/mvn -DskipTests -Phive -Phive-thriftserver package`), and the two servers on the same folder of logs. A copy of `crates/api/tests/{spark,live,rules}/logs` and `crates/web/tests/pages/logs` is a good start.

```bash
printf 'spark.history.fs.logDirectory /tmp/logs\nspark.history.ui.port 18310\n' > /tmp/shs.conf
$SPARK_HOME/bin/spark-class org.apache.spark.deploy.history.HistoryServer --properties-file /tmp/shs.conf &
cargo run --release -- serve /tmp/logs /tmp/store 127.0.0.1:18311 &
python3 tools/compare_pages.py http://127.0.0.1:18310 http://127.0.0.1:18311 12 app-odd '/(SQL|sqlserver|connect|StreamingQuery)'
node tools/compare_browser.js http://127.0.0.1:18310 http://127.0.0.1:18311 4 app-odd '/(SQL|sqlserver|connect|StreamingQuery)'
```

The number is the most pages of each kind, then come the application and a pattern for the addresses. Without the last two, everything is compared, which takes a while. Before task 4, both tools also report the pages that later tasks bring.

A log with Connect sessions that never ended only compares well when Spark has `spark.ui.liveUpdate.period 0`, for the reason in the list above. Don't use that setting together with low limits, because Spark then drops other rows.

---

### Task 1: SQL queries

**Files:**
- Create: `crates/web/src/pages/{sql,query}.rs`, `crates/web/src/plan_graph.rs`
- Modify: `crates/api/src/{lib,sql}.rs`, `crates/web/Cargo.toml`, `crates/web/src/{lib,layout,pages,settings,text}.rs`, `crates/web/src/pages/jobs.rs`
- Test: `crates/web/tests/query_pages.rs`, `crates/web/tests/{pages,common/mod}.rs`, and the tests in `plan_graph.rs` and `settings.rs`

**Interfaces:**
- Consumes: `AppPage`, `Needs`, `folding`, `script`, `timeline::{most, zoom_lock}`, `description::show` from plan 4; `proto::{SqlExecution, SqlDetail, PlanNode, GraphEdge}` from plan 3.
- Produces: `shs_api::sql::{executions(&OpenApp) -> Result<Vec<SqlExecution>>, detail(&OpenApp, id: i64) -> Result<Option<SqlDetail>>, status(&SqlExecution) -> &'static str}`; `layout::{style(root, file), arrow(open: bool), foldable(id: Option<&str>, target, name, open: bool, heading: Markup, content: Markup)}`, all returning `Markup`; `pages::jobs::{Row::new(&JobData, &HashMap<i32, &StageData>), first_attempts(&[StageData]), stages(&JobData), tasks(&JobData)}`; `text::escape_json(&str) -> String`; `Settings::group_queries: bool`; in the tests, `common::check(&Site, name: &str, address: &str)`, which compares a page with a saved one.

Spark's script `spark-sql-viz.js` draws the plan from two texts in the page: a graph in the language of Graphviz, and JSON with the metrics of each node. The jobs in the table below it look like those on the page of all jobs, so `jobs.rs` shares its rows. The timeline there has no executors, and its text is escaped once more, as in Spark.

- [ ] **Step 1: Write the failing tests**

`check` moves from `pages.rs` to `common/mod.rs`, so that both test files can use it.

`crates/web/tests/common/mod.rs`:

```diff
--- a/crates/web/tests/common/mod.rs
+++ b/crates/web/tests/common/mod.rs
@@ -6,6 +6,7 @@ use shs_replay::limits::Limits;
 use shs_web::settings::Settings;
 use shs_web::text::Clock;
 use shs_web::{Answer, Site, Visit};
+use std::fs;
 use std::path::Path;
 use tempfile::TempDir;
 
@@ -38,3 +39,24 @@ pub fn get_below(site: &Site, root: &str, address: &str) -> String {
         Answer::Error { status, message } => format!("{status} {message}"),
     }
 }
+
+/// Compares a page with a saved one. `tools/compare_pages.py` found the saved ones equal to those of
+/// Spark's history server. After a change, compare again, and then save the new pages with
+/// `SAVE_PAGES=1 cargo test -p shs-web`.
+pub fn check(site: &Site, name: &str, address: &str) {
+    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("tests/pages/{name}.html"));
+    let page = get(site, address);
+    assert!(page.starts_with("<!DOCTYPE html>"), "{address}: {page}");
+    // One tag per line, so that `git diff` shows what changed.
+    let page = page.replace("><", ">\n<");
+    if std::env::var_os("SAVE_PAGES").is_some() {
+        fs::write(&file, &page).unwrap();
+    }
+    let saved = fs::read_to_string(&file).unwrap_or_default();
+    if let Some((at, (ours, saved))) =
+        page.lines().zip(saved.lines()).enumerate().find(|(_, (ours, saved))| ours != saved)
+    {
+        panic!("{name}.html, line {}:\n{ours}\ninstead of\n{saved}", at + 1);
+    }
+    assert_eq!(page.len(), saved.len(), "{name}.html");
+}
```

`crates/web/tests/pages.rs`:

```diff
--- a/crates/web/tests/pages.rs
+++ b/crates/web/tests/pages.rs
@@ -1,30 +1,8 @@
-//! Compares pages with saved ones. `tools/compare_pages.py` found the saved ones equal to those of
-//! Spark's history server. After a change, compare again, and then save the new pages with
-//! `SAVE_PAGES=1 cargo test -p shs-web --test pages`.
+//! The pages about jobs, stages, storage, executors and settings.
 mod common;
 
-use common::{get, site};
-use shs_web::Site;
+use common::{check, get, site};
 use std::fs;
-use std::path::Path;
-
-fn check(site: &Site, name: &str, address: &str) {
-    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("tests/pages/{name}.html"));
-    let page = get(site, address);
-    assert!(page.starts_with("<!DOCTYPE html>"), "{address}: {page}");
-    // One tag per line, so that `git diff` shows what changed.
-    let page = page.replace("><", ">\n<");
-    if std::env::var_os("SAVE_PAGES").is_some() {
-        fs::write(&file, &page).unwrap();
-    }
-    let saved = fs::read_to_string(&file).unwrap_or_default();
-    if let Some((at, (ours, saved))) =
-        page.lines().zip(saved.lines()).enumerate().find(|(_, (ours, saved))| ours != saved)
-    {
-        panic!("{name}.html, line {}:\n{ours}\ninstead of\n{saved}", at + 1);
-    }
-    assert_eq!(page.len(), saved.len(), "{name}.html");
-}
 
 #[test]
 fn pages_of_an_application_with_failures() {
```

`crates/web/tests/query_pages.rs` (new):

```rust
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
```

- [ ] **Step 2: Run the tests to make sure they fail**

Run: `cargo test -p shs-web --test query_pages`
Expected: FAIL, 4 of 5 tests, because the server says that it does not have the page yet

- [ ] **Step 3: Give the pages the data of a query**

`crates/api/src/lib.rs`:

```diff
--- a/crates/api/src/lib.rs
+++ b/crates/api/src/lib.rs
@@ -10,7 +10,7 @@ mod quantiles;
 mod query;
 pub mod response;
 pub mod settings;
-mod sql;
+pub mod sql;
 mod stages;
 pub mod tasks;
 
```

`crates/api/src/sql.rs`:

```diff
--- a/crates/api/src/sql.rs
+++ b/crates/api/src/sql.rs
@@ -41,25 +41,30 @@ pub fn one(app: &OpenApp, id: &str, query: &Query) -> Reply {
     let execution = executions(app)?.into_iter().find(|execution| execution.id == id);
     let unknown = || not_found(format!("unknown query execution id: {id}"));
     let execution = execution.ok_or_else(unknown)?;
-    let mut found = None;
-    app.reader.shared(BlockKind::SqlDetail, &[id], |_, detail: SqlDetail| {
-        found = Some(detail);
-        Ok(())
-    })?;
     // Spark takes any missing entry for a missing application.
-    let detail = found.filter(|detail| detail.has_graph);
+    let detail = detail(app, id)?.filter(|detail| detail.has_graph);
     let detail = detail.ok_or_else(|| no_such_app(&app.info.id, app.attempt()))?;
     json(&View::new(&execution, detail, &task_times(app)?, query))
 }
 
 /// By ID.
-fn executions(app: &OpenApp) -> Result<Vec<SqlExecution>> {
+pub fn executions(app: &OpenApp) -> Result<Vec<SqlExecution>> {
     let all: Option<SqlExecutions> = app.reader.message(BlockKind::SqlExecutions, 0, 0)?;
     let mut executions = all.unwrap_or_default().executions;
     executions.retain(|execution| !execution.dropped);
     Ok(executions)
 }
 
+/// The parts of a query that only its own page needs.
+pub fn detail(app: &OpenApp, id: i64) -> Result<Option<SqlDetail>> {
+    let mut found = None;
+    app.reader.shared(BlockKind::SqlDetail, &[id], |_, detail: SqlDetail| {
+        found = Some(detail);
+        Ok(())
+    })?;
+    Ok(found)
+}
+
 /// Of all attempts together.
 fn task_times(app: &OpenApp) -> Result<TaskTimes> {
     let mut times = TaskTimes::new();
@@ -76,7 +81,7 @@ fn task_time(execution: &SqlExecution, times: &TaskTimes) -> i64 {
     }
 }
 
-fn status(execution: &SqlExecution) -> &'static str {
+pub fn status(execution: &SqlExecution) -> &'static str {
     match &execution.error_message {
         Some(error) if error.is_empty() => COMPLETED,
         Some(_) => FAILED,
```

- [ ] **Step 4: Share the rows of jobs, and parts that fold**

`crates/web/src/layout.rs`:

```diff
--- a/crates/web/src/layout.rs
+++ b/crates/web/src/layout.rs
@@ -14,7 +14,7 @@ pub struct Needs {
     pub timeline: bool,
 }
 
-fn style(root: &str, file: &str) -> Markup {
+pub fn style(root: &str, file: &str) -> Markup {
     html! { link rel="stylesheet" href={ (root) "/static/" (file) } type="text/css"; }
 }
 
@@ -237,12 +237,29 @@ pub fn fact(name: &str, value: Markup) -> Markup {
 
 /// A heading that folds the table below it.
 pub fn folding(id: Option<&str>, target: &str, name: &str, title: Markup, table: Markup) -> Markup {
+    let heading = html! { h4 { (arrow(true)) " " a { (title) } } };
+    foldable(id, target, name, true, heading, table)
+}
+
+pub fn arrow(open: bool) -> Markup {
+    html! { span.collapse-table-arrow.(if open { "arrow-open" } else { "arrow-closed" }) {} }
+}
+
+/// Any heading that folds what is below it, which can be folded away at the start.
+pub fn foldable(
+    id: Option<&str>,
+    target: &str,
+    name: &str,
+    open: bool,
+    heading: Markup,
+    content: Markup,
+) -> Markup {
     html! {
         span.collapse-table id=[id] data-bs-toggle="collapse" data-bs-target={ "#" (target) }
-            aria-expanded="true" aria-controls=(target) data-collapse-name=(name) {
-            h4 { span."collapse-table-arrow arrow-open" {} " " a { (title) } }
+            aria-expanded=(open) aria-controls=(target) data-collapse-name=(name) {
+            (heading)
         }
-        ."collapsible-table collapse show" id=(target) { (table) }
+        ."collapsible-table collapse".show[open] id=(target) { (content) }
     }
 }
 
```

`crates/web/src/pages/jobs.rs`:

```diff
--- a/crates/web/src/pages/jobs.rs
+++ b/crates/web/src/pages/jobs.rs
@@ -12,13 +12,19 @@ use shs_format::text::short_duration;
 use std::collections::HashMap;
 
 /// A job with its last stage, which gives it a name.
-struct Row<'a> {
-    job: &'a JobData,
+pub struct Row<'a> {
+    pub job: &'a JobData,
     stage: Option<&'a StageData>,
 }
 
-impl Row<'_> {
-    fn stage_name(&self) -> &str {
+impl<'a> Row<'a> {
+    /// `stages` are the first attempts by ID.
+    pub fn new(job: &'a JobData, stages: &HashMap<i32, &'a StageData>) -> Self {
+        let last = job.stage_ids.iter().max();
+        Self { job, stage: last.and_then(|id| stages.get(id)).copied() }
+    }
+
+    pub fn stage_name(&self) -> &str {
         self.stage.map_or("", |stage| &stage.name)
     }
 
@@ -26,7 +32,7 @@ impl Row<'_> {
         self.stage.and_then(|stage| stage.description.as_deref()).unwrap_or(&self.job.name)
     }
 
-    fn description(&self) -> &str {
+    pub fn description(&self) -> &str {
         self.job.description.as_deref().unwrap_or_else(|| self.stage_description())
     }
 
@@ -35,6 +41,10 @@ impl Row<'_> {
     }
 }
 
+pub fn first_attempts(stages: &[StageData]) -> HashMap<i32, &StageData> {
+    stages.iter().filter(|stage| stage.attempt_id == 0).map(|s| (s.stage_id, s)).collect()
+}
+
 pub fn duration(job: &JobData) -> Option<i64> {
     Some(job.completion_time.unwrap_or_else(shs_api::now) - job.submission_time?)
 }
@@ -44,12 +54,10 @@ pub fn show(page: &AppPage) -> Result<Markup> {
     let mut jobs = app.jobs()?;
     jobs.reverse();
     let stages = app.stages()?;
-    let first_attempts: HashMap<i32, &StageData> =
-        stages.iter().filter(|stage| stage.attempt_id == 0).map(|s| (s.stage_id, s)).collect();
+    let first_attempts = first_attempts(&stages);
     let rows = |status: fn(&str) -> bool| -> Vec<Row> {
         let jobs = jobs.iter().filter(|job| status(&job.status));
-        let last_stage = |job: &JobData| first_attempts.get(job.stage_ids.iter().max()?).copied();
-        jobs.map(|job| Row { job, stage: last_stage(job) }).collect()
+        jobs.map(|job| Row::new(job, &first_attempts)).collect()
     };
     let active = rows(|status| status != "SUCCEEDED" && status != "FAILED");
     let completed = rows(|status| status == "SUCCEEDED");
@@ -180,10 +188,6 @@ fn table(page: &AppPage, id: &str, tag: &str, number: i32, rows: Vec<Row>) -> Re
 
 fn show_row(page: &AppPage, row: &Row) -> Markup {
     let job = row.job;
-    let ended = |count: i32, what: &str| match count {
-        1.. => format!(" ({count} {what})"),
-        _ => String::new(),
-    };
     html! {
         tr id={ "job-" (job.job_id) } {
             td { (job.job_id) @if let Some(group) = &job.job_group { " (" (text(group)) ")" } }
@@ -195,26 +199,39 @@ fn show_row(page: &AppPage, row: &Row) -> Markup {
             }
             td { (submitted(page, job.submission_time)) }
             td { (formatted_duration(job)) }
-            td.stage-progress-cell {
-                (job.num_completed_stages) "/"
-                (job.stage_ids.len() as i64 - i64::from(job.num_skipped_stages))
-                (ended(job.num_failed_stages, "failed"))
-                (ended(job.num_skipped_stages, "skipped"))
-            }
+            td.stage-progress-cell { (stages(job)) }
             td.progress-cell {
-                (progress_bar(&Progress {
-                    started: job.num_active_tasks,
-                    completed: job.num_completed_indices,
-                    failed: job.num_failed_tasks,
-                    skipped: job.num_skipped_tasks,
-                    killed: &job.killed_tasks_summary,
-                    total: job.num_tasks.wrapping_sub(job.num_skipped_tasks),
-                }))
+                (tasks(job))
             }
         }
     }
 }
 
+pub fn tasks(job: &JobData) -> Markup {
+    progress_bar(&Progress {
+        started: job.num_active_tasks,
+        completed: job.num_completed_indices,
+        failed: job.num_failed_tasks,
+        skipped: job.num_skipped_tasks,
+        killed: &job.killed_tasks_summary,
+        total: job.num_tasks.wrapping_sub(job.num_skipped_tasks),
+    })
+}
+
+/// How many of its stages are done.
+pub fn stages(job: &JobData) -> Markup {
+    let ended = |count: i32, what: &str| match count {
+        1.. => format!(" ({count} {what})"),
+        _ => String::new(),
+    };
+    html! {
+        (job.num_completed_stages) "/"
+        (job.stage_ids.len() as i64 - i64::from(job.num_skipped_stages))
+        (ended(job.num_failed_stages, "failed"))
+        (ended(job.num_skipped_stages, "skipped"))
+    }
+}
+
 pub fn submitted(page: &AppPage, time: Option<i64>) -> String {
     time.map_or("Unknown".into(), |time| page.request.date(time))
 }
```

`crates/web/src/text.rs`:

```diff
--- a/crates/web/src/text.rs
+++ b/crates/web/src/text.rs
@@ -31,6 +31,11 @@ pub fn escape_js(text: &str) -> String {
     escape_code(text, "\"'\\/")
 }
 
+/// `StringEscapeUtils.escapeJson`.
+pub fn escape_json(text: &str) -> String {
+    escape_code(text, "\"\\/")
+}
+
 /// `StringEscapeUtils.escapeJava`, for the graphs.
 pub fn escape_java(text: &str) -> String {
     escape_code(text, "\"\\")
```

`crates/web/src/settings.rs`:

```diff
--- a/crates/web/src/settings.rs
+++ b/crates/web/src/settings.rs
@@ -12,6 +12,8 @@ pub struct Settings {
     pub timeline_stages: i32,
     pub timeline_tasks: i32,
     pub timeline_executors: i32,
+    /// Whether the table of SQL queries puts those that another query started below that one.
+    pub group_queries: bool,
     /// The path under which a proxy shows this server, whatever a request says.
     pub proxy_base: Option<String>,
 }
@@ -26,6 +28,7 @@ impl Default for Settings {
             timeline_stages: 500,
             timeline_tasks: 1000,
             timeline_executors: 250,
+            group_queries: true,
             proxy_base: None,
         }
     }
@@ -49,6 +52,8 @@ impl Settings {
             timeline_stages: most("stages", default.timeline_stages)?,
             timeline_tasks: most("tasks", default.timeline_tasks)?,
             timeline_executors: most("executors", default.timeline_executors)?,
+            group_queries: properties
+                .flag("spark.ui.groupSQLSubExecutionEnabled", default.group_queries)?,
             proxy_base: properties.text("spark.ui.proxyBase").map(str::to_owned),
         })
     }
@@ -70,5 +75,8 @@ mod tests {
                    spark.history.ui.maxApplications -1\n";
         let odd = Settings::from_properties(odd).unwrap();
         assert_eq!((odd.timeline, odd.timeline_tasks, odd.max_applications), (true, -1, -1));
+        let queries = "spark.ui.groupSQLSubExecutionEnabled false";
+        let queries = Settings::from_properties(queries).unwrap();
+        assert!(!queries.group_queries);
     }
 }
```

- [ ] **Step 5: Write the graph of a plan**

`crates/web/Cargo.toml`:

```diff
--- a/crates/web/Cargo.toml
+++ b/crates/web/Cargo.toml
@@ -17,6 +17,7 @@ maud.workspace = true
 percent-encoding.workspace = true
 regex.workspace = true
 roxmltree.workspace = true
+serde_json.workspace = true
 shs-api = { path = "../api" }
 shs-format = { path = "../format" }
 shs-replay = { path = "../replay" }
```

`crates/web/src/plan_graph.rs` (new):

```rust
//! The plan of a query as a graph, after Spark's `SparkPlanGraph`: text that a script draws, and
//! what it shows about each node.
use crate::text::{escape_java, escape_json};
use regex::Regex;
use shs_format::proto::{GraphEdge, PlanNode, SqlDetail};
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;
use std::sync::LazyLock;

const WRITES: &str = "a string takes all text";
const MAX_LABEL: usize = 36;

/// Such as `catalog.schema.table`.
static QUALIFIED_NAME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"[0-9A-Za-z_]\.[0-9A-Za-z_]+\.[0-9A-Za-z_]").expect("the pattern is valid")
});
static CODEGEN_ID: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\([0-9]+\)").expect("the pattern is valid"));

/// The text of each metric by accumulator.
type Values = BTreeMap<i64, String>;

/// In the language of Graphviz.
pub fn dot(detail: &SqlDetail) -> String {
    let values = &detail.metric_values;
    let mut out = String::from("digraph G {\n");
    for node in &detail.nodes {
        match node.is_cluster {
            true => write_cluster(node, values, &mut out),
            false => write_node(node, &mut out),
        }
        out.push('\n');
    }
    // Only the numbers of rows that edges show.
    let rows: HashMap<i64, &String> = all_nodes(detail)
        .filter_map(|node| {
            let rows = node.metrics.iter().find(|one| one.name == "number of output rows")?;
            Some((node.id, values.get(&rows.accumulator_id)?))
        })
        .collect();
    for GraphEdge { from_id, to_id } in &detail.edges {
        write!(out, "  {from_id}->{to_id}").expect(WRITES);
        if let Some(rows) = rows.get(from_id) {
            let rows = escape_java(rows);
            write!(out, " [label=\"{rows}\" labeltooltip=\"{rows} rows\"]").expect(WRITES);
        }
        out.push_str(";\n\n");
    }
    out.push('}');
    out
}

/// Those in a cluster come before it.
fn all_nodes(detail: &SqlDetail) -> impl Iterator<Item = &PlanNode> {
    detail.nodes.iter().flat_map(|node| node.children.iter().chain([node]))
}

/// Spark writes a missing description this way.
fn description(node: &PlanNode) -> &str {
    node.desc.as_deref().unwrap_or("null")
}

fn write_node(node: &PlanNode, out: &mut String) {
    let id = node.id;
    let (label, tooltip) = (escape_java(&short_label(&node.name)), escape_java(description(node)));
    write!(out, "  {id} [id=\"node{id}\" label=\"{label}\" tooltip=\"{tooltip}\"];").expect(WRITES);
}

fn write_cluster(node: &PlanNode, values: &Values, out: &mut String) {
    let name = CODEGEN_ID.find(&node.name).map_or(node.name.as_str(), |found| found.as_str());
    let duration = node.metrics.iter().find(|metric| metric.name.starts_with("duration"));
    let duration = duration.and_then(|metric| values.get(&metric.accumulator_id));
    let label = match duration {
        Some(duration) => format!("{name} / {}", total(duration)),
        None => name.to_owned(),
    };
    let (label, tooltip) = (escape_java(&label), escape_java(description(node)));
    write!(
        out,
        "\n  subgraph cluster{id} {{\n    isCluster=\"true\";\n    id=\"cluster{id}\";\n    \
         label=\"{label}\";\n    tooltip=\"{tooltip}\";\n    ",
        id = node.id
    )
    .expect(WRITES);
    for (at, child) in node.children.iter().enumerate() {
        if at > 0 {
            out.push_str("    \n");
        }
        write_node(child, out);
    }
    out.push_str("\n  }\n     ");
}

/// The `10.0 s` of `total (min, med, max)\n10.0 s (1.0 s, 2.0 s, 3.0 s)`.
fn total(metric: &str) -> &str {
    let mut lines = metric.split('\n');
    let first = lines.next().unwrap_or_default();
    let line = lines.next().unwrap_or(first).trim();
    line.split('(').next().unwrap_or_default().trim()
}

/// Leaves out the middle of a long name with a table in it.
fn short_label(name: &str) -> String {
    let units: Vec<u16> = name.encode_utf16().collect();
    let has_lines = name.contains(['\n', '\r', '\u{85}', '\u{2028}', '\u{2029}']);
    if units.len() <= MAX_LABEL || has_lines || !QUALIFIED_NAME.is_match(name) {
        return name.to_owned();
    }
    let half = (MAX_LABEL - 3) / 2;
    let text = |units: &[u16]| String::from_utf16_lossy(units);
    format!("{}...{}", text(&units[..half]), text(&units[units.len() - half..]))
}

/// JSON with the name, the description and the metrics of each node.
pub fn details(detail: &SqlDetail) -> String {
    let mut out = String::from("{\n");
    for (at, node) in all_nodes(detail).enumerate() {
        if at > 0 {
            out.push_str(",\n");
        }
        let kind = if node.is_cluster { "cluster" } else { "node" };
        let (name, description) = (escape_json(&node.name), escape_json(description(node)));
        write!(out, "  \"{kind}{}\":{{\"name\":\"{name}\",\"desc\":\"{description}\"", node.id)
            .expect(WRITES);
        let metrics = node.metrics.iter().filter_map(|metric| {
            let value = escape_json(detail.metric_values.get(&metric.accumulator_id)?);
            Some(format!("{{\"name\":\"{}\",\"value\":\"{value}\"}}", escape_json(&metric.name)))
        });
        let metrics: Vec<_> = metrics.collect();
        write!(out, ",\"metrics\":[{}]", metrics.join(",")).expect(WRITES);
        if node.is_cluster {
            let children = node.children.iter().map(|child| format!("\"node{}\"", child.id));
            let children: Vec<_> = children.collect();
            write!(out, ",\"children\":[{}]", children.join(",")).expect(WRITES);
        }
        out.push('}');
    }
    out.push_str("\n}");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_are_short() {
        let long = "Scan parquet spark_catalog.default.a_table_with_a_long_name";
        assert_eq!(short_label(long), "Scan parquet spa...with_a_long_name");
        for name in ["Scan parquet a.b.c", "A long name without any table in it at all", ""] {
            assert_eq!(short_label(name), name);
        }
        let lines = format!("{long}\n");
        assert_eq!(short_label(&lines), lines);
    }

    #[test]
    fn a_cluster_shows_its_total_time() {
        assert_eq!(total("total (min, med, max)\n10.0 s (1.0 s, 2.0 s, 3.0 s)"), "10.0 s");
        assert_eq!(total("12 ms"), "12 ms");
        assert_eq!(total(""), "");
    }
}
```

- [ ] **Step 6: Build the pages**

`crates/web/src/pages/sql.rs` (new):

```rust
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
```

`crates/web/src/pages/query.rs` (new):

```rust
//! One SQL query, after Spark's `ExecutionPage`.
use super::jobs::{Row, duration, first_attempts, stages, tasks};
use crate::app::AppPage;
use crate::description;
use crate::layout::{Needs, app_page, arrow, foldable, folding, script, style};
use crate::plan_graph;
use crate::request::{Problem, Result, bad};
use crate::text::{escape, escape_js, java_order, text};
use crate::timeline::{most, zoom_lock};
use maud::{Markup, PreEscaped, html};
use serde_json::Value;
use shs_api::sql;
use shs_format::proto::{JobData, SqlDetail, SqlExecution};
use shs_format::text::short_duration;
use std::collections::{BTreeMap, HashMap};

const PANDAS: &str = "pandas_on_Spark.";

pub fn show(page: &AppPage) -> Result<Markup> {
    let id = page.request.param("id").filter(|id| !id.is_empty());
    let id = id.ok_or_else(|| bad("requirement failed: Missing execution id parameter"))?;
    let wrong = |_| Problem::BadNumber(format!("For input string: \"{id}\""));
    let id: i64 = id.parse().map_err(wrong)?;
    let queries = sql::executions(page.app)?;
    let content = match queries.iter().find(|query| query.id == id) {
        Some(query) => {
            let detail = sql::detail(page.app, id)?.unwrap_or_default();
            let (pandas, properties): (BTreeMap<_, _>, BTreeMap<_, _>) =
                detail.modified_configs.iter().partition(|(name, _)| name.starts_with(PANDAS));
            html! {
                (summary(page, query, &queries))
                (plan_graph(page, &detail))
                (plan_text(detail.physical_plan_description.as_deref().unwrap_or_default()))
                (jobs_table(page, query)?)
                @if !properties.is_empty() {
                    (folded(
                        "sql-properties",
                        "collapse-sql-properties",
                        "SQL / DataFrame Properties",
                        properties_table(properties.into_iter().map(own).collect()),
                    ))
                }
                @if !pandas.is_empty() {
                    (folded(
                        "pandas-on-spark-properties",
                        "collapse-pandas-on-spark-properties",
                        "Pandas API Properties",
                        properties_table(pandas.into_iter().map(as_in_python).collect()),
                    ))
                }
                br;
            }
        }
        None => html! { div { "No information to display for query " (id) } },
    };
    let needs = Needs { tables: true, timeline: true, ..Needs::default() };
    Ok(app_page(page, &format!("Details for Query {id}"), needs, content))
}

/// A script fills the table from the REST API.
fn summary(page: &AppPage, query: &SqlExecution, queries: &[SqlExecution]) -> Markup {
    let root = page.request.root;
    let parent = Some(query.root_execution_id).filter(|parent| *parent != query.id);
    let started = |other: &&SqlExecution| {
        page.request.site.settings.group_queries
            && other.root_execution_id == query.id
            && other.id != query.id
    };
    let children: Vec<_> = queries.iter().filter(started).collect();
    let link = |id: i64| html! { a href={ "?id=" (id) } { (id) } };
    let button = |id: &str, title: &str, name: &str| {
        html! {
            button id=(id) ."btn btn-sm btn-outline-secondary ms-2" type="button" title=(title) {
                (name)
            }
        }
    };
    html! {
        .mb-3 {
            table #sql-execution-table."table table-striped compact cell-border"
                style="width:100%" data-execution-id=(query.id) {}
            @if parent.is_some() || !children.is_empty() {
                ul."list-unstyled small text-muted mb-2" {
                    @if let Some(parent) = parent {
                        li { strong { "Parent Execution: " } " " (link(parent)) }
                    }
                    @if !children.is_empty() {
                        li {
                            strong { "Sub Executions: " } " "
                            @for child in children { (link(child.id)) span { "\u{a0}" } }
                        }
                    }
                }
            }
            #plan-viz-download-btn-container {
                select #plan-viz-format-select aria-label="Plan visualization download format" {
                    option value="svg" { "SVG" }
                    option value="dot" { "DOT" }
                    option value="txt" { "TXT" }
                }
                " "
                (button("plan-viz-download-btn", "Download plan visualization",
                    "\u{2b07}\u{fe0f} Download"))
                " "
                (button("copy-plan-btn", "Copy physical plan to clipboard", "\u{1f4cb} Copy Plan"))
                " "
                (button("copy-link-btn", "Copy shareable link to this execution",
                    "\u{1f517} Copy Link"))
            }
            (script(root, "sql/sql-table-utils.js"))
            (script(root, "sql/executionpage.js"))
        }
    }
}

fn plan_graph(page: &AppPage, detail: &SqlDetail) -> Markup {
    let root = page.request.root;
    let check = |id: &str, label: &str| {
        html! { div { input type="checkbox" id=(id); " " span { (label) } } }
    };
    html! {
        div {
            div {
                span data-action="togglePlanViz" {
                    h4 {
                        span #plan-viz-graph-arrow.arrow-open {} " "
                        a { "Plan Visualization" }
                    }
                }
            }
            #plan-viz-content.row {
                #plan-viz-graph-col.col-12 {
                    #plan-viz-graph {
                        (check("stageId-and-taskId-checkbox",
                            "Show the Stage ID and Task ID that corresponds to the max metric"))
                        (check("detailed-labels-checkbox",
                            "Show metrics in graph nodes (detailed mode)"))
                        #plan-viz-zoom-toolbar.plan-viz-zoom-toolbar { (search()) (zoom()) }
                    }
                }
                #plan-viz-details-col."col-4 d-none" {
                    #plan-viz-details-panel.sticky-top style="top: 4rem; z-index: 1;" {
                        .card {
                            ."card-header d-flex justify-content-between align-items-center" {
                                span #plan-viz-details-title.fw-bold { "Details" }
                                " "
                                button #plan-viz-panel-close."btn btn-sm btn-close"
                                    type="button" title="Close panel" {}
                            }
                            #plan-viz-details-body.card-body {
                                p."text-muted mb-0" { "Click a node to view details" }
                            }
                        }
                    }
                }
            }
            #plan-viz-metadata style="display:none" {
                .dot-file { (text(&plan_graph::dot(detail))) }
                .node-details { (text(&plan_graph::details(detail))) }
            }
            (style(root, "sql/spark-sql-viz.css"))
            @for file in ["d3", "dagre-d3", "graphlib-dot"] {
                (script(root, &format!("{file}.min.js")))
            }
            (script(root, "sql/spark-sql-viz.js"))
        }
    }
}

fn tool(id: &str, title: &str, name: &str) -> Markup {
    html! { button id=(id) type="button" ."btn btn-light border" title=(title) { (name) } }
}

fn search() -> Markup {
    html! {
        #plan-viz-search-collapsed."btn-group btn-group-sm me-2" role="group" aria-label="Search" {
            (tool("plan-viz-search-toggle", "Find node (/)", "\u{1f50d}"))
        }
        #plan-viz-search-expanded."input-group input-group-sm me-2 d-none" role="group"
            aria-label="Search" {
            input #plan-viz-search-input type="search" autocomplete="off"
                ."form-control form-control-sm border" placeholder="Find node..."
                aria-label="Find node";
            span #plan-viz-search-count."input-group-text bg-light" {}
            (tool("plan-viz-search-prev", "Previous match (Shift+Enter)", "↑"))
            (tool("plan-viz-search-next", "Next match (Enter)", "↓"))
            (tool("plan-viz-search-close", "Close search (Esc)", "×"))
        }
    }
}

fn zoom() -> Markup {
    html! {
        ."btn-group btn-group-sm" role="group" aria-label="Zoom controls" {
            (tool("plan-viz-zoom-out", "Zoom out (-)", "\u{2212}"))
            button #plan-viz-zoom-reset type="button" ."btn btn-light border"
                title="Reset zoom to fit (0)" {
                span #plan-viz-zoom-level { "100%" }
            }
            (tool("plan-viz-zoom-in", "Zoom in (+)", "+"))
        }
    }
}

/// Closed at first.
fn folded(target: &str, name: &str, title: &str, content: Markup) -> Markup {
    let heading = html! { h4 { (arrow(false)) " " a { (title) } } };
    html! { div { (foldable(None, target, name, false, heading, content)) } }
}

fn plan_text(plan: &str) -> Markup {
    let (first, last) = plans(plan);
    let pill = |target: &str, name: &str, class: &str| {
        html! {
            li.nav-item role="presentation" {
                button class=(class) data-bs-toggle="pill" data-bs-target=(target) type="button"
                    role="tab" { (name) }
            }
        }
    };
    let half = |name: &str, plan: &str| {
        html! {
            .col-6 {
                h6."fw-bold text-muted" { (name) }
                pre."border rounded p-2"
                    style="font-size: 0.8rem; max-height: 600px; overflow: auto;" { (text(plan)) }
            }
        }
    };
    let content = html! {
        @if first.is_empty() || last.is_empty() {
            pre { (text(plan)) }
        } @else {
            div {
                ul."nav nav-pills nav-pills-sm mb-2" role="tablist" {
                    (pill("#plan-unified-tab", "Unified", "nav-link active btn-sm"))
                    (pill("#plan-split-tab", "Split", "nav-link btn-sm"))
                }
                .tab-content {
                    #plan-unified-tab."tab-pane fade show active" role="tabpanel" {
                        pre { (text(plan)) }
                    }
                    #plan-split-tab."tab-pane fade" role="tabpanel" {
                        .row { (half("Initial Plan", &first)) (half("Final Plan", &last)) }
                    }
                }
            }
        }
    };
    folded("physical-plan-details", "collapse-plan-details", "Plan Details", content)
}

/// The initial and the final plan of a query that changed its plan while it ran.
fn plans(text: &str) -> (String, String) {
    let mut plans: [Vec<&str>; 2] = Default::default();
    let mut current = None;
    for line in text.split('\n') {
        let start = line.trim();
        // The details of the nodes come after the plans, as in "(1) Scan".
        let is_detail = start.starts_with('(')
            && start.contains(')')
            && !start.starts_with("(+")
            && !start.starts_with("(-");
        if start.contains("== Final Plan ==") {
            current = Some(1);
        } else if start.contains("== Initial Plan ==") {
            current = Some(0);
        } else if is_detail {
            current = None;
        } else if let Some(plan) = current {
            plans[plan].push(line);
        }
    }
    let [first, last] = plans.map(|lines| lines.join("\n").trim().to_owned());
    (first, last)
}

fn jobs_table(page: &AppPage, query: &SqlExecution) -> Result<Markup> {
    let mut ids: Vec<_> = query.jobs.iter().map(|job| job.id).collect();
    if ids.is_empty() {
        return Ok(html! {});
    }
    ids.sort_unstable();
    let (all_jobs, all_stages) = (page.app.jobs()?, page.app.stages()?);
    let stages = first_attempts(&all_stages);
    // Spark may have dropped some.
    let jobs: HashMap<i32, &JobData> = all_jobs.iter().map(|job| (job.job_id, job)).collect();
    let rows = |ids: &[i32]| -> Vec<Row> {
        ids.iter().filter_map(|id| Some(Row::new(jobs.get(id)?, &stages))).collect()
    };
    let first = ids.len().saturating_sub(most(page.request.site.settings.timeline_jobs));
    let table = html! {
        (timeline(page, query.submission_time, &rows(&ids[first..])))
        .table-responsive {
            table."table table-bordered table-hover table-sm sortable" {
                thead { tr {
                    th { "Job ID" }
                    th { "Description" }
                    th { "Submitted" }
                    th { "Duration" }
                    th.sorttable_nosort { "Stages: Succeeded/Total" }
                    th.sorttable_nosort { "Tasks (for all stages): Succeeded/Total" }
                } }
                tbody { @for row in rows(&ids).iter().rev() { (job_row(page, row)) } }
            }
        }
    };
    let title = html! { "Associated Jobs (" (ids.len()) ")" };
    Ok(html! { div { (folding(None, "sql-jobs-table", "collapse-sql-jobs", title, table)) } })
}

fn job_row(page: &AppPage, row: &Row) -> Markup {
    let job = row.job;
    let link = page.link(&format!("/jobs/job/?id={}", job.job_id));
    let duration = duration(job).unwrap_or(-1);
    html! {
        tr id={ "job-" (job.job_id) } {
            td { a href=(link) { (job.job_id) } }
            td {
                (description::show(row.description(), &page.link(""))) " "
                a.name-link href=(link) { (text(row.stage_name())) }
            }
            td sorttable_customkey=(job.submission_time.unwrap_or(-1)) {
                @if let Some(time) = job.submission_time { (page.request.date(time)) }
            }
            td sorttable_customkey=(duration) {
                @if duration >= 0 { (short_duration(duration)) }
            }
            td.stage-progress-cell { (stages(job)) }
            td.progress-cell { (tasks(job)) }
        }
    }
}

/// Unlike the timeline on the page of all jobs, this one has no executors and no legend.
fn timeline(page: &AppPage, start: i64, rows: &[Row]) -> Markup {
    let now = shs_api::now();
    let event = |row: &Row| {
        let job = row.job;
        let submitted = job.submission_time?;
        let end = job.completion_time.unwrap_or(now);
        let class = match job.status.as_str() {
            "SUCCEEDED" => "succeeded",
            "FAILED" => "failed",
            "RUNNING" => "running",
            _ => "unknown",
        };
        let label = escape(row.description());
        Some(format!(
            "{{
  'className': 'job application-timeline-object {class}',
  'group': 'jobs',
  'start': new Date({submitted}),
  'end': new Date({end}),
  'content': '<div class=\"application-timeline-content\"' +
    'data-bs-html=\"true\" data-bs-toggle=\"tooltip\"' +
    'data-bs-title=\"{} (Job {id})<br>' +
    'Status: {}<br>' +
    'Duration: {}\">' +
    '{} (Job {id})</div>'
}}",
            escape_js(&escape(&label)),
            job.status,
            short_duration(end - submitted),
            escape_js(&label),
            id = job.job_id
        ))
    };
    let events: Vec<_> = rows.iter().filter_map(event).collect();
    if events.is_empty() || !page.request.site.settings.timeline {
        return html! {};
    }
    let script = format!(
        "drawApplicationTimeline([{{'id': 'jobs', 'content': '<div>Jobs</div>'}}], [{}], {start}, \
         {});",
        events.join(","),
        page.request.site.clock.offset()
    );
    html! {
        div {
            span.expand-application-timeline {
                span."expand-application-timeline-arrow arrow-closed" {} " "
                a { "Job Timeline" }
            }
            #application-timeline.collapsed {
                .control-panel { (zoom_lock("application-timeline")) }
            }
            script type="text/javascript" nonce=(page.request.nonce) { (PreEscaped(script)) }
        }
    }
}

fn properties_table(mut properties: Vec<(String, String)>) -> Markup {
    properties.sort_by(|a, b| java_order(&a.0, &b.0).then_with(|| java_order(&a.1, &b.1)));
    html! {
        .table-responsive {
            table."table table-bordered table-hover table-sm table-striped sortable" {
                thead { @for name in ["Name", "Value"] { th width="50.0%" class="" { (name) } } }
                tbody { @for (name, value) in properties {
                    tr { td { (text(&name)) } td { (text(&value)) } }
                } }
            }
        }
    }
}

fn own((name, value): (&String, &String)) -> (String, String) {
    (name.clone(), value.clone())
}

/// The value is JSON.
fn as_in_python((name, value): (&String, &String)) -> (String, String) {
    let shown = match serde_json::from_str(value) {
        Ok(Value::Null) => "None".into(),
        Ok(Value::Bool(true)) => "True".into(),
        Ok(Value::Bool(false)) => "False".into(),
        Ok(Value::String(text)) => format!("'{text}'"),
        _ => value.clone(),
    };
    (name.strip_prefix(PANDAS).unwrap_or(name).to_owned(), shown)
}
```

`crates/web/src/pages.rs`:

```diff
--- a/crates/web/src/pages.rs
+++ b/crates/web/src/pages.rs
@@ -4,6 +4,8 @@ pub mod executors;
 pub mod home;
 pub mod job;
 pub mod jobs;
+pub mod query;
+pub mod sql;
 pub mod stage;
 pub mod stage_table;
 pub mod stages;
```

`crates/web/src/lib.rs`:

```diff
--- a/crates/web/src/lib.rs
+++ b/crates/web/src/lib.rs
@@ -5,6 +5,7 @@ mod description;
 mod graph;
 mod layout;
 mod pages;
+mod plan_graph;
 mod request;
 pub mod server;
 pub mod settings;
@@ -15,7 +16,7 @@ mod timeline;
 use app::{AppPage, Tab, app_path};
 use include_dir::{Dir, include_dir};
 use maud::{Markup, html};
-use pages::{environment, executors, home, job, jobs, stage, stages, storage};
+use pages::{environment, executors, home, job, jobs, query, sql, stage, stages, storage};
 use percent_encoding::percent_decode_str;
 use request::{Problem, Request, Result};
 pub use request::{Site, Visit};
@@ -156,6 +157,8 @@ fn show(page: &AppPage, tab: Tab, name: &str) -> Result<Markup> {
         (Tab::Storage, "") => storage::show(page),
         (Tab::Environment, "") => Ok(environment::show(page)),
         (Tab::Executors, "") => Ok(executors::show(page)),
+        (Tab::Sql, "execution") => query::show(page),
+        (Tab::Sql, "") => Ok(sql::show(page)),
         _ => {
             let content = html! { p { "This server does not have this page yet." } };
             Ok(layout::app_page(page, tab.name(), layout::Needs::default(), content))
```

- [ ] **Step 7: Run the tests**

Run: `cargo test --workspace`
Expected: PASS, 182 tests

- [ ] **Step 8: Commit**

```bash
git add -A && git commit -m "feat(web): show SQL queries with their plans"
```

### Task 2: The list of streaming queries

**Files:**
- Create: `crates/web/src/pages/streaming.rs`, `crates/web/src/reports.rs`
- Modify: `Cargo.toml`, `crates/format/src/json.rs`, `crates/replay/src/state/streaming.rs`, `crates/web/Cargo.toml`, `crates/web/src/{lib,layout,pages,settings,table,text}.rs`, `crates/web/src/pages/{jobs,stage_table,storage}.rs`
- Test: `crates/web/tests/query_pages.rs`, `crates/format/tests/json.rs`, and the tests in `reports.rs`, `text.rs` and `settings.rs`

**Interfaces:**
- Consumes: `layout::{arrow, foldable}` and `common::check` from task 1; `proto::{StreamingQuery, StreamingProgress}` and `progress_id` from plan 3.
- Produces: `shs_format::json::streaming_time(&str) -> Option<i64>`; `reports::{Report, queries(&OpenApp) -> Result<Vec<StreamingQuery>>, reports(&OpenApp, &StreamingQuery, most: usize) -> Result<Vec<Report>>, finite(f64) -> f64}` with `Report::{input_rate, process_rate}() -> f64`; `pages::streaming::name(&StreamingQuery) -> &str`; `Table::{default_sort: &str, complaints: [&str; 2]}` and `table::UNKNOWN`; `layout::error_cell(&str) -> Markup`; `text::long_duration(i64) -> String`; `Settings::streaming_reports: i32`.

The history file has the reports of a query as Spark wrote them, in JSON. Three things about them are easy to get wrong:

- serde_json reads some numbers a tiny bit off unless it has the feature `float_roundtrip`, and then `27.808676307007783` ends in `6`.
- Java sorts what is not a number after all numbers. In Rust that depends on its sign, and zero divided by zero is negative on most machines.
- Spark gives rows with the same time in the order of their keys, which are texts, so batch 10 comes before batch 9.

- [ ] **Step 1: Write the failing tests**

`crates/web/tests/query_pages.rs`:

```diff
--- a/crates/web/tests/query_pages.rs
+++ b/crates/web/tests/query_pages.rs
@@ -1,14 +1,17 @@
-//! The pages about SQL queries.
+//! The pages about SQL queries and streaming queries.
 mod common;
 
 use common::{check, get, site};
+use std::fs;
 
 #[test]
 fn pages_of_small_real_applications() {
     let (site, _store) = site("api/tests/live/logs", "");
-    for (name, page) in
-        [("sql", "local-1798141814918/SQL/"), ("query", "local-1798141814918/SQL/execution/?id=3")]
-    {
+    for (name, page) in [
+        ("sql", "local-1798141814918/SQL/"),
+        ("query", "local-1798141814918/SQL/execution/?id=3"),
+        ("streaming", "local-1798142190548/StreamingQuery/"),
+    ] {
         check(&site, name, &format!("/history/{page}"));
     }
 }
@@ -16,9 +19,11 @@ fn pages_of_small_real_applications() {
 #[test]
 fn pages_of_an_application_with_odd_names_and_numbers() {
     let (site, _store) = site("web/tests/pages/logs", "");
-    for (name, page) in
-        [("odd-query", "SQL/execution/?id=3"), ("odd-query-with-parent", "SQL/execution/?id=12")]
-    {
+    for (name, page) in [
+        ("odd-query", "SQL/execution/?id=3"),
+        ("odd-query-with-parent", "SQL/execution/?id=12"),
+        ("odd-streaming", "StreamingQuery/?completed.sort=Avg+Input+%2Fsec&completed.pageSize=3"),
+    ] {
         check(&site, name, &format!("/history/app-odd/{page}"));
     }
 }
@@ -43,8 +48,13 @@ fn wrong_parameters_get_sparks_answers() {
     ] {
         assert_eq!(get(&site, &format!("/history/app-odd/{page}")), answer, "{page}");
     }
-    let page = get(&site, "/history/app-odd/SQL/execution/?id=99999");
-    assert!(page.contains("No information to display for query 99999"), "{page}");
+    for (page, note) in [
+        ("SQL/execution/?id=99999", "No information to display for query 99999"),
+        ("StreamingQuery/?completed.sort=x", "Unknown Column: x"),
+    ] {
+        let page = get(&site, &format!("/history/app-odd/{page}"));
+        assert!(page.contains(note), "{page}");
+    }
 }
 
 #[test]
@@ -57,3 +67,41 @@ fn every_script_and_style_that_these_pages_name_is_there() {
         }
     }
 }
+
+/// The IDs of runs in a page, in order, without those of the links.
+fn runs(page: &str) -> Vec<&str> {
+    let runs = page.split("statistics/?id=").skip(1);
+    runs.map(|part| part.split(['"', '<']).next().unwrap()).collect()
+}
+
+#[test]
+fn queries_of_the_same_time_come_by_their_keys() {
+    let folder = tempfile::tempdir().unwrap();
+    let logs = folder.path().join("logs");
+    fs::create_dir(&logs).unwrap();
+    let listener = "org.apache.spark.sql.streaming.StreamingQueryListener$";
+    let mut log = vec![
+        r#"{"Event":"SparkListenerApplicationStart","App Name":"n","App ID":"a","Timestamp":1,"User":"u"}"#.to_owned(),
+    ];
+    for (run, batches) in [("r3", vec![]), ("r1", vec![9, 10]), ("r4", vec![0]), ("r2", vec![])] {
+        log.push(format!(
+            r#"{{"Event":"{listener}QueryStartedEvent","id":"q","runId":"{run}","name":"n","timestamp":"2026-12-24T00:00:00.000Z"}}"#
+        ));
+        for batch in batches {
+            log.push(format!(
+                r#"{{"Event":"{listener}QueryProgressEvent","progress":{{"id":"q","runId":"{run}","name":"n","timestamp":"2026-12-24T00:00:01.000Z","batchId":{batch},"batchDuration":1,"durationMs":{{}},"eventTime":{{}},"stateOperators":[],"sources":[{{"numInputRows":1,"inputRowsPerSecond":2.5,"processedRowsPerSecond":"Infinity"}}]}}}}"#
+            ));
+        }
+        log.push(format!(
+            r#"{{"Event":"{listener}QueryTerminatedEvent","id":"q","runId":"{run}","exception":null}}"#
+        ));
+    }
+    fs::write(logs.join("a"), log.join("\n")).unwrap();
+    let (site, _store) = site(logs.to_str().unwrap(), "");
+    let list =
+        |sort: &str| get(&site, &format!("/history/a/StreamingQuery/?completed.sort={sort}"));
+    assert_eq!(runs(&list("Name")), ["r1", "r2", "r3", "r4"]);
+    // Those without a report have no rate, which comes after all numbers.
+    assert_eq!(runs(&list("Avg+Input+%2Fsec")), ["r1", "r4", "r2", "r3"]);
+    assert_eq!(runs(&list("Avg+Input+%2Fsec&completed.desc=true")), ["r2", "r3", "r1", "r4"]);
+}
```

`crates/format/tests/json.rs`:

```diff
--- a/crates/format/tests/json.rs
+++ b/crates/format/tests/json.rs
@@ -56,3 +56,12 @@ const NAMES: [&str; 23] = [
 fn a_time_that_is_not_known_yet_is_just_before_1970() {
     assert_eq!(shs_format::json::format_date(-1), "1969-12-31T23:59:59.999GMT");
 }
+
+#[test]
+fn reports_have_one_form_of_a_date() {
+    use shs_format::json::streaming_time;
+    assert_eq!(streaming_time("2026-12-24T19:56:34.683Z"), Some(1_798_142_194_683));
+    for text in ["", "now", "2026-12-24T19:56:34Z", "é026-12-24T19:56:34.683Z"] {
+        assert_eq!(streaming_time(text), None, "{text}");
+    }
+}
```

- [ ] **Step 2: Run the tests to make sure they fail**

Run: `cargo test -p shs-web --test query_pages`
Expected: FAIL, 4 of 6 tests, because the server says that it does not have the page yet

- [ ] **Step 3: Read the dates and numbers of reports**

`Cargo.toml`:

```diff
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -29,7 +29,7 @@ rayon = "1"
 regex = "1"
 roxmltree = "0.21"
 serde = { version = "1", features = ["derive"] }
-serde_json = { version = "1", features = ["raw_value", "unbounded_depth"] }
+serde_json = { version = "1", features = ["float_roundtrip", "raw_value", "unbounded_depth"] }
 serde_stacker = "0.1"
 snap = "1"
 tempfile = "3"
```

`crates/format/src/json.rs`:

```diff
--- a/crates/format/src/json.rs
+++ b/crates/format/src/json.rs
@@ -30,6 +30,14 @@ pub fn resource_map<S: Serializer>(
     serializer.collect_map(entries.iter().map(|entry| (&entry.key, &entry.value)))
 }
 
+/// Reads `2026-12-24T19:56:34.683Z`, the only form of a date in reports about streaming queries.
+pub fn streaming_time(text: &str) -> Option<i64> {
+    let number = |from: usize, len: usize| text.get(from..from + len)?.parse::<i64>().ok();
+    let day = days(number(0, 4)?, number(5, 2)?)? + number(8, 2)? - 1;
+    let seconds = ((day * 24 + number(11, 2)?) * 60 + number(14, 2)?) * 60 + number(17, 2)?;
+    Some(seconds * 1000 + number(20, 3)?)
+}
+
 /// Days since 1970 to a date, after Howard Hinnant's `civil_from_days`.
 pub fn civil(days: i64) -> (i64, i64, i64) {
     let z = days + 719_468;
```

`crates/replay/src/state/streaming.rs`:

```diff
--- a/crates/replay/src/state/streaming.rs
+++ b/crates/replay/src/state/streaming.rs
@@ -5,7 +5,7 @@ use crate::events::{QueryProgress, QueryStarted, QueryTerminated};
 use anyhow::Result;
 use prost::Message;
 use shs_format::container::{BlockKind, Writer, pack, progress_id};
-use shs_format::json::days;
+use shs_format::json::streaming_time;
 use shs_format::proto::{StreamingProgress, StreamingQueries, StreamingQuery};
 use std::collections::BTreeMap;
 
@@ -33,7 +33,7 @@ impl Streaming {
     }
 
     pub fn started(&mut self, e: QueryStarted) {
-        let Some(start_time) = e.timestamp.as_deref().and_then(time) else { return };
+        let Some(start_time) = e.timestamp.as_deref().and_then(streaming_time) else { return };
         self.kept.save(&e.run_id, None);
         let number = self.queries.len() as u32;
         let (query, _) = self
@@ -113,11 +113,3 @@ fn write(
     query.report_blocks += 1;
     written.add(id, progress.encode_to_vec(), writer)
 }
-
-/// Reads `2026-12-24T19:56:34.683Z`, the only form that Spark reads here.
-fn time(text: &str) -> Option<i64> {
-    let number = |from: usize, len: usize| text.get(from..from + len)?.parse::<i64>().ok();
-    let day = days(number(0, 4)?, number(5, 2)?)? + number(8, 2)? - 1;
-    let seconds = ((day * 24 + number(11, 2)?) * 60 + number(14, 2)?) * 60 + number(17, 2)?;
-    Some(seconds * 1000 + number(20, 3)?)
-}
```

- [ ] **Step 4: Let a table choose its first order and its complaints**

`crates/web/src/table.rs`:

```diff
--- a/crates/web/src/table.rs
+++ b/crates/web/src/table.rs
@@ -24,8 +24,11 @@ pub struct Table<'a, T> {
     pub tag: &'a str,
     pub id: &'a str,
     pub class: &'a str,
-    /// The first one is the order at the start, which is the other way round then.
     pub columns: Vec<Column<'a, T>>,
+    /// The column that gives the order at the start, which is the other way round then.
+    pub default_sort: &'a str,
+    /// What Spark says about a column that is not there, and about one that can't be sorted.
+    pub complaints: [&'a str; 2],
     /// The address of the page, with the parameters that aren't about this table.
     pub path: String,
     /// The part after `#` in the links of the pages, if any.
@@ -34,6 +37,9 @@ pub struct Table<'a, T> {
     pub header_anchor: &'a str,
 }
 
+/// The complaints of most tables.
+pub const UNKNOWN: [&str; 2] = ["Unknown column", "Unsortable column"];
+
 /// The part of a table that a request asks for.
 struct Choice {
     sort: String,
@@ -66,11 +72,11 @@ impl<T> Table<'_, T> {
         mut rows: Vec<T>,
         row: impl Fn(&T) -> Markup,
     ) -> Result<Markup> {
-        let choice = Choice::read(request, self.tag, self.columns[0].name)?;
+        let choice = Choice::read(request, self.tag, self.default_sort)?;
         let column = self.columns.iter().find(|column| column.name == choice.sort);
-        let column = column.ok_or_else(|| bad(format!("Unknown column: {}", choice.sort)))?;
-        let order =
-            column.order.ok_or_else(|| bad(format!("Unsortable column: {}", choice.sort)))?;
+        let [unknown, unsortable] = self.complaints;
+        let wrong = |complaint: &str| bad(format!("{complaint}: {}", choice.sort));
+        let order = column.ok_or_else(|| wrong(unknown))?.order.ok_or_else(|| wrong(unsortable))?;
         match choice.descending {
             true => rows.sort_by(|a, b| order(b, a)),
             false => rows.sort_by(order),
```

`crates/web/src/pages/jobs.rs`:

```diff
--- a/crates/web/src/pages/jobs.rs
+++ b/crates/web/src/pages/jobs.rs
@@ -3,7 +3,7 @@ use crate::app::{AppPage, end_time};
 use crate::description;
 use crate::layout::{Needs, Progress, app_page_with_help, fact, folding, progress_bar};
 use crate::request::Result;
-use crate::table::{Column, Table, or_message, page_number};
+use crate::table::{Column, Table, UNKNOWN, or_message, page_number};
 use crate::text::{java_order, text};
 use crate::timeline::{self, Event};
 use maud::{Markup, html};
@@ -143,17 +143,14 @@ fn summary(page: &AppPage) -> Result<Markup> {
 
 fn table(page: &AppPage, id: &str, tag: &str, number: i32, rows: Vec<Row>) -> Result<Markup> {
     let has_group = rows.iter().any(|row| row.job.job_group.is_some());
+    let id_column = if has_group { "Job Id (Job Group)" } else { "Job Id" };
     let table = Table::<Row> {
         tag,
         id: &format!("{tag}-table"),
         class: "table table-bordered table-sm table-striped table-head-clickable \
                 table-cell-width-limited",
         columns: vec![
-            Column::new(
-                if has_group { "Job Id (Job Group)" } else { "Job Id" },
-                "",
-                Some(|a, b| a.job.job_id.cmp(&b.job.job_id)),
-            ),
+            Column::new(id_column, "", Some(|a, b| a.job.job_id.cmp(&b.job.job_id))),
             Column::new(
                 "Description",
                 "",
@@ -179,6 +176,8 @@ fn table(page: &AppPage, id: &str, tag: &str, number: i32, rows: Vec<Row>) -> Re
             Column::new("Stages: Succeeded/Total", "", None),
             Column::new("Tasks (for all stages): Succeeded/Total", "", None),
         ],
+        default_sort: id_column,
+        complaints: UNKNOWN,
         path: format!("{}?{}", page.link("/jobs/"), page.request.other_tables(tag)),
         anchor: id,
         header_anchor: id,
```

`crates/web/src/pages/storage.rs`:

```diff
--- a/crates/web/src/pages/storage.rs
+++ b/crates/web/src/pages/storage.rs
@@ -2,7 +2,7 @@
 use crate::app::AppPage;
 use crate::layout::{Header, Needs, app_page, fact, folding, listing_table};
 use crate::request::{Problem, Result};
-use crate::table::{Column, Table, page_number, required_number};
+use crate::table::{Column, Table, UNKNOWN, page_number, required_number};
 use crate::text::{java_order, text};
 use maud::{Markup, PreEscaped, html};
 use shs_format::proto::{RddDataDistribution, RddStorageInfo, StreamBlock};
@@ -232,6 +232,8 @@ fn block_table(page: &AppPage, number: i32, rdd: &RddStorageInfo) -> Result<Mark
             Column::new("Size on Disk", "", Some(|a, b| a.disk.cmp(&b.disk))),
             Column::new("Executors", "", Some(|a, b| java_order(&a.executors, &b.executors))),
         ],
+        default_sort: "Block Name",
+        complaints: UNKNOWN,
         path: page.link(&format!("/storage/rdd/?id={}", rdd.id)),
         anchor: "",
         header_anchor: "block",
```

- [ ] **Step 5: Share the cell for errors**

`error_cell` moves from `stage_table.rs` to `layout.rs`.

`crates/web/src/layout.rs`:

```diff
--- a/crates/web/src/layout.rs
+++ b/crates/web/src/layout.rs
@@ -3,8 +3,14 @@ use crate::app::AppPage;
 use crate::request::Request;
 use crate::text::{double, text};
 use maud::{DOCTYPE, Markup, PreEscaped, html};
+use regex::Regex;
 use shs_api::SPARK_VERSION;
 use std::collections::BTreeMap;
+use std::sync::LazyLock;
+
+/// The name of an error at the start of its message, such as `[DIVIDE_BY_ZERO]`.
+static ERROR_KIND: LazyLock<Regex> =
+    LazyLock::new(|| Regex::new(r"\[([A-Z][A-Z_.]+[A-Z])]").expect("the pattern is valid"));
 
 /// Which scripts and styles a page needs besides the common ones.
 #[derive(Clone, Copy, Default)]
@@ -263,6 +269,21 @@ pub fn foldable(
     }
 }
 
+/// The table cell of an error: its kind or its first line, and the rest folded away.
+pub fn error_cell(message: &str) -> Markup {
+    let kind = ERROR_KIND.captures(message).map(|found| found.extract::<1>().1[0]);
+    let first_part = |end: char| message.split_once(end).map(|(start, _)| start);
+    let brief = kind.or_else(|| first_part('\n')).or_else(|| first_part(':'));
+    html! {
+        td {
+            (text(brief.unwrap_or(message)))
+            @if brief.is_some() {
+                (details("stacktrace-details", html! { pre { (text(message)) } }))
+            }
+        }
+    }
+}
+
 pub struct Progress<'a> {
     pub started: i32,
     pub completed: i32,
```

`crates/web/src/pages/stage_table.rs`:

```diff
--- a/crates/web/src/pages/stage_table.rs
+++ b/crates/web/src/pages/stage_table.rs
@@ -2,16 +2,14 @@
 use super::jobs::submitted;
 use crate::app::AppPage;
 use crate::description;
-use crate::layout::{Progress, details, progress_bar};
+use crate::layout::{Progress, details, error_cell, progress_bar};
 use crate::request::Result;
-use crate::table::{Column, Table, or_message, page_number};
+use crate::table::{Column, Table, UNKNOWN, or_message, page_number};
 use crate::text::{java_order, text};
 use maud::{Markup, html};
-use regex::Regex;
 use shs_format::proto::{RddStorageInfo, StageData};
 use shs_format::text::{bytes, short_duration};
 use std::cmp::Ordering;
-use std::sync::LazyLock;
 
 pub struct StageTable<'a> {
     /// Of the heading above.
@@ -102,6 +100,8 @@ impl StageTable<'_> {
             class: "table table-bordered table-sm table-striped table-head-clickable \
                     table-cell-width-limited",
             columns,
+            default_sort: "Stage Id",
+            complaints: UNKNOWN,
             path: format!("{}?{}", page.link(self.path), page.request.other_tables(self.tag)),
             anchor: self.id,
             header_anchor: self.id,
@@ -169,24 +169,6 @@ impl StageTable<'_> {
     }
 }
 
-/// The short form of an error, with the rest behind "+details".
-pub fn error_cell(error: &str) -> Markup {
-    static CLASS: LazyLock<Regex> =
-        LazyLock::new(|| Regex::new(r"\[([A-Z][A-Z_.]+[A-Z])\]").expect("a valid pattern"));
-    let class = CLASS.captures(error).and_then(|found| found.get(1)).map(|class| class.as_str());
-    let short = class
-        .or_else(|| error.split_once('\n').map(|(line, _)| line))
-        .or_else(|| error.split_once(':').map(|(start, _)| start));
-    html! {
-        td {
-            (text(short.unwrap_or(error)))
-            @if short.is_some() {
-                (details("stacktrace-details", html! { pre { (text(error)) } }))
-            }
-        }
-    }
-}
-
 const DURATION: &str =
     "Elapsed time since the first task of the stage was launched until execution completion of
        all its tasks (Excluding the time of the stage waits to be launched after submitted).
```

`crates/web/src/text.rs`:

```diff
--- a/crates/web/src/text.rs
+++ b/crates/web/src/text.rs
@@ -93,6 +93,39 @@ pub fn double(value: f64) -> String {
     format!("{value:?}")
 }
 
+/// `formatDurationVerbose` in Spark, such as `5 seconds 35 ms`.
+pub fn long_duration(ms: i64) -> String {
+    const SECOND: i64 = 1000;
+    const MINUTE: i64 = 60 * SECOND;
+    const HOUR: i64 = 60 * MINUTE;
+    const DAY: i64 = 24 * HOUR;
+    const WEEK: i64 = 7 * DAY;
+    const YEAR: i64 = 365 * DAY;
+    let part = |count: i64, unit: &str| match count {
+        0 => String::new(),
+        1 => format!("1 {unit}"),
+        _ => format!("{count} {unit}s"),
+    };
+    let ms_part = match ms {
+        SECOND.. if ms % SECOND == 0 => String::new(),
+        _ => format!("{} ms", ms % SECOND),
+    };
+    let seconds = part(ms % MINUTE / SECOND, "second");
+    let minutes = part(ms % HOUR / MINUTE, "minute");
+    let hours = part(ms % DAY / HOUR, "hour");
+    let days = part(ms % WEEK / DAY, "day");
+    let weeks = part(ms % YEAR / WEEK, "week");
+    match ms {
+        ..SECOND => ms_part,
+        SECOND..MINUTE => format!("{seconds} {ms_part}"),
+        MINUTE..HOUR => format!("{minutes} {seconds}"),
+        HOUR..DAY => format!("{hours} {minutes} {seconds}"),
+        DAY..WEEK => format!("{days} {hours} {minutes}"),
+        WEEK..YEAR => format!("{weeks} {days} {hours}"),
+        _ => format!("{} {weeks} {days}", part(ms / YEAR, "year")),
+    }
+}
+
 /// Dates in the time zone of this server, as in Spark.
 pub struct Clock(TimeZone);
 
@@ -164,6 +197,24 @@ mod tests {
         }
     }
 
+    #[test]
+    fn long_durations_have_up_to_three_units() {
+        for (ms, text) in [
+            (-5, "-5 ms"),
+            (0, "0 ms"),
+            (999, "999 ms"),
+            (1000, "1 second "),
+            (62_003, "1 minute 2 seconds"),
+            (7_325_004, "2 hours 2 minutes 5 seconds"),
+            (86_400_000, "1 day  "),
+            (694_800_000, "1 week 1 day 1 hour"),
+            // The weeks are those of the year, and the days those of all weeks.
+            (34_300_800_000, "1 year 4 weeks 5 days"),
+        ] {
+            assert_eq!(long_duration(ms), text);
+        }
+    }
+
     #[test]
     fn dates_follow_the_time_zone() {
         let clock = Clock(TimeZone::fixed(jiff::tz::offset(-8)));
```

`crates/web/src/settings.rs`:

```diff
--- a/crates/web/src/settings.rs
+++ b/crates/web/src/settings.rs
@@ -14,6 +14,8 @@ pub struct Settings {
     pub timeline_executors: i32,
     /// Whether the table of SQL queries puts those that another query started below that one.
     pub group_queries: bool,
+    /// How many reports of a streaming query count.
+    pub streaming_reports: i32,
     /// The path under which a proxy shows this server, whatever a request says.
     pub proxy_base: Option<String>,
 }
@@ -29,6 +31,7 @@ impl Default for Settings {
             timeline_tasks: 1000,
             timeline_executors: 250,
             group_queries: true,
+            streaming_reports: 100,
             proxy_base: None,
         }
     }
@@ -54,6 +57,10 @@ impl Settings {
             timeline_executors: most("executors", default.timeline_executors)?,
             group_queries: properties
                 .flag("spark.ui.groupSQLSubExecutionEnabled", default.group_queries)?,
+            streaming_reports: properties.number(
+                "spark.sql.streaming.ui.retainedProgressUpdates",
+                default.streaming_reports,
+            )?,
             proxy_base: properties.text("spark.ui.proxyBase").map(str::to_owned),
         })
     }
@@ -75,8 +82,9 @@ mod tests {
                    spark.history.ui.maxApplications -1\n";
         let odd = Settings::from_properties(odd).unwrap();
         assert_eq!((odd.timeline, odd.timeline_tasks, odd.max_applications), (true, -1, -1));
-        let queries = "spark.ui.groupSQLSubExecutionEnabled false";
+        let queries = "spark.ui.groupSQLSubExecutionEnabled false\n\
+                       spark.sql.streaming.ui.retainedProgressUpdates 5\n";
         let queries = Settings::from_properties(queries).unwrap();
-        assert!(!queries.group_queries);
+        assert_eq!((queries.group_queries, queries.streaming_reports), (false, 5));
     }
 }
```

- [ ] **Step 6: Build the page**

`crates/web/Cargo.toml`:

```diff
--- a/crates/web/Cargo.toml
+++ b/crates/web/Cargo.toml
@@ -17,6 +17,7 @@ maud.workspace = true
 percent-encoding.workspace = true
 regex.workspace = true
 roxmltree.workspace = true
+serde.workspace = true
 serde_json.workspace = true
 shs-api = { path = "../api" }
 shs-format = { path = "../format" }
```

`crates/web/src/reports.rs` (new):

```rust
//! Streaming queries with the reports that Spark writes after each batch, as far as the pages show
//! them.
use anyhow::Result;
use serde::{Deserialize, Deserializer};
use shs_api::app::OpenApp;
use shs_format::container::{BlockKind, progress_id};
use shs_format::json::streaming_time;
use shs_format::proto::{StreamingProgress, StreamingQueries, StreamingQuery};

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Report {
    #[serde(deserialize_with = "or_default")]
    timestamp: String,
    /// From `timestamp`.
    #[serde(skip)]
    pub time: i64,
    pub batch_id: i64,
    #[serde(deserialize_with = "or_default")]
    sources: Vec<Source>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Source {
    #[serde(deserialize_with = "rate")]
    input_rows_per_second: f64,
    #[serde(deserialize_with = "rate")]
    processed_rows_per_second: f64,
}

impl Default for Source {
    fn default() -> Self {
        Self { input_rows_per_second: f64::NAN, processed_rows_per_second: f64::NAN }
    }
}

fn or_default<'de, D: Deserializer<'de>, T: Deserialize<'de> + Default>(
    deserializer: D,
) -> Result<T, D::Error> {
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

/// Rates that are not finite are texts in the log, such as `"NaN"`.
fn rate<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Rate {
        Number(f64),
        Text(String),
        Missing(()),
    }
    Ok(match Rate::deserialize(deserializer)? {
        Rate::Number(rate) => rate,
        Rate::Text(text) => text.parse().unwrap_or(f64::NAN),
        Rate::Missing(()) => 0.0,
    })
}

impl Report {
    /// `None` for a report that Spark can't show.
    fn parse(json: &str) -> Option<Self> {
        let mut report: Self = serde_json::from_str(json).ok()?;
        report.time = streaming_time(&report.timestamp)?;
        Some(report)
    }

    /// Of all sources together.
    pub fn input_rate(&self) -> f64 {
        self.sources.iter().map(|source| source.input_rows_per_second).sum::<f64>() + 0.0
    }

    pub fn process_rate(&self) -> f64 {
        self.sources.iter().map(|source| source.processed_rows_per_second).sum::<f64>() + 0.0
    }
}

/// A rate that charts and averages can use.
pub fn finite(rate: f64) -> f64 {
    if rate.is_finite() { rate } else { 0.0 }
}

/// The queries that Spark shows, by their start.
pub fn queries(app: &OpenApp) -> Result<Vec<StreamingQuery>> {
    let all: Option<StreamingQueries> = app.reader.message(BlockKind::StreamingQueries, 0, 0)?;
    let mut queries = all.unwrap_or_default().queries;
    queries.retain(|query| !query.dropped && query.start_time >= 0);
    queries.sort_by(|a, b| (a.start_time, &a.run_id).cmp(&(b.start_time, &b.run_id)));
    Ok(queries)
}

/// The newest reports of a query, by time.
pub fn reports(app: &OpenApp, query: &StreamingQuery, most: usize) -> Result<Vec<Report>> {
    let mut texts = Vec::new();
    for block in (0..query.report_blocks).rev() {
        if texts.len() >= most {
            break;
        }
        let id = progress_id(query.number, block);
        app.reader.shared(
            BlockKind::StreamingProgress,
            &[id],
            |_, progress: StreamingProgress| {
                texts.extend(progress.reports.into_iter().rev());
                Ok(())
            },
        )?;
    }
    texts.truncate(most);
    let mut reports: Vec<_> = texts.iter().rev().filter_map(|text| Report::parse(text)).collect();
    // Those with the same time come by the text of their batch, as in Spark's keys.
    let key = |report: &Report| (report.timestamp.clone(), report.batch_id.to_string());
    reports.sort_by_cached_key(key);
    Ok(reports)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_what_a_log_can_have() {
        let json = r#"{"timestamp":"2026-12-24T19:56:35.423Z","batchId":3,"name":null,
            "durationMs":{"triggerExecution":870,"getBatch":1},"eventTime":null,
            "sources":[{"numInputRows":2,"inputRowsPerSecond":1.5},
                       {"numInputRows":3,"inputRowsPerSecond":2,"processedRowsPerSecond":"NaN"}]}"#;
        let report = Report::parse(json).unwrap();
        assert_eq!((report.time, report.batch_id), (1_798_142_195_423, 3));
        assert_eq!(report.input_rate(), 3.5);
        assert!(report.process_rate().is_nan());
        assert!(Report::parse(r#"{"timestamp":"now"}"#).is_none());
        assert!(Report::parse("{}").is_none());
    }
}
```

`crates/web/src/pages/streaming.rs` (new):

```rust
//! The list of streaming queries, after Spark's `StreamingQueryPage`.
use crate::app::AppPage;
use crate::layout::{Needs, app_page, arrow, error_cell, foldable};
use crate::reports::{finite, queries, reports};
use crate::request::Result;
use crate::table::{Column, Table, or_message, page_number};
use crate::text::{java_order, long_duration, text};
use crate::timeline::most;
use maud::{Markup, html};
use shs_format::proto::StreamingQuery;
use shs_format::text::fixed;
use std::cmp::Ordering;

pub fn show(page: &AppPage) -> Result<Markup> {
    let (active, completed): (Vec<_>, Vec<_>) =
        queries(page.app)?.into_iter().partition(|query| query.active);
    let lists = [("active", "Active", active), ("completed", "Completed", completed)];
    let mut content = html! {};
    for (tag, title, queries) in lists {
        if queries.is_empty() {
            continue;
        }
        let heading = html! {
            h5 id={ (tag) "queries" } {
                (arrow(true)) " "
                a { (title) " Streaming Queries (" (queries.len()) ")" }
            }
        };
        let target = format!("aggregated-{tag}Queries");
        let table = html! { ul { (table(page, tag, queries)?) } };
        let name = format!("collapse-{target}");
        content = html! {
            (content) (foldable(Some(tag), &target, &name, true, heading, table))
        };
    }
    Ok(app_page(page, "Streaming Query", Needs::default(), content))
}

struct Row {
    query: StreamingQuery,
    duration: i64,
    /// Rows per second that came in and that Spark worked on. Not a number before the first batch.
    rates: [f64; 2],
    last_batch: Option<i64>,
}

impl Row {
    fn new(page: &AppPage, query: StreamingQuery) -> Result<Self> {
        let limit = most(page.request.site.settings.streaming_reports);
        let reports = reports(page.app, &query, limit)?;
        let last = reports.last();
        let duration = match last {
            _ if query.active => shs_api::now() - query.start_time,
            Some(last) => last.time - query.start_time,
            None => 0,
        };
        // Java sorts what is not a number last. Rust does so only when its sign is positive, which
        // it isn't for zero divided by zero.
        let average = |rates: &mut dyn Iterator<Item = f64>| match reports.len() {
            0 => f64::NAN,
            count => rates.sum::<f64>() / count as f64,
        };
        let rates = [
            average(&mut reports.iter().map(|report| finite(report.input_rate()))),
            average(&mut reports.iter().map(|report| finite(report.process_rate()))),
        ];
        Ok(Self { duration, rates, last_batch: last.map(|last| last.batch_id), query })
    }
}

pub fn name(query: &StreamingQuery) -> &str {
    query.name.as_deref().filter(|name| !name.is_empty()).unwrap_or("<no name>")
}

fn status(query: &StreamingQuery) -> &'static str {
    match &query.exception {
        _ if query.active => "RUNNING",
        Some(_) => "FAILED",
        None => "FINISHED",
    }
}

/// `UUID.compareTo` in Java compares two signed numbers.
fn uuid_order(a: &str, b: &str) -> Ordering {
    let halves = |id: &str| {
        let digits = u128::from_str_radix(&id.replace('-', ""), 16).unwrap_or_default();
        ((digits >> 64) as i64, digits as i64)
    };
    halves(a).cmp(&halves(b))
}

fn table(page: &AppPage, tag: &str, queries: Vec<StreamingQuery>) -> Result<Markup> {
    let number = page_number(page.request, tag)?;
    let rows: Result<Vec<_>> = queries.into_iter().map(|query| Row::new(page, query)).collect();
    let is_active = tag == "active";
    let column = |name, order| Column::<Row>::new(name, "", Some(order));
    let mut columns = vec![
        column("Name", |a, b| java_order(name(&a.query), name(&b.query))),
        column("Status", |a, b| status(&a.query).cmp(status(&b.query))),
        column("ID", |a, b| uuid_order(&a.query.id, &b.query.id)),
        column("Run ID", |a, b| a.query.run_id.cmp(&b.query.run_id)),
        column("Start Time", |a, b| a.query.start_time.cmp(&b.query.start_time)),
        column("Duration", |a, b| a.duration.cmp(&b.duration)),
        column("Avg Input /sec", |a, b| a.rates[0].total_cmp(&b.rates[0])),
        column("Avg Process /sec", |a, b| a.rates[1].total_cmp(&b.rates[1])),
        column("Latest Batch", |a, b| a.last_batch.cmp(&b.last_batch)),
    ];
    if !is_active {
        columns.push(Column::new("Error", "", None));
    }
    let table = Table {
        tag,
        id: &format!("{tag}-table"),
        class: "table table-bordered table-sm table-striped table-head-clickable \
                table-cell-width-limited",
        columns,
        default_sort: "Start Time",
        complaints: ["Unknown Column"; 2],
        path: format!("{}?{}", page.link("/StreamingQuery/"), page.request.other_tables(tag)),
        anchor: tag,
        header_anchor: tag,
    };
    or_message("execution", table.show(page.request, number, rows?, |row| show_row(page, row)))
}

fn show_row(page: &AppPage, row: &Row) -> Markup {
    let query = &row.query;
    let rate = |rate: f64| if rate.is_nan() { "NaN".into() } else { fixed(rate, 2) };
    let link = page.link(&format!("/StreamingQuery/statistics/?id={}", query.run_id));
    html! {
        tr {
            td { (text(name(query))) }
            td { (status(query)) }
            td { (text(&query.id)) }
            td { a href=(text(&link)) { (text(&query.run_id)) } }
            td { (page.request.date(query.start_time)) }
            td { (long_duration(row.duration)) }
            td { (rate(row.rates[0])) }
            td { (rate(row.rates[1])) }
            td { @match row.last_batch { Some(batch) => (batch), None => "NaN" } }
            @if !query.active { (error_cell(query.exception.as_deref().unwrap_or("-"))) }
        }
    }
}
```

`crates/web/src/pages.rs`:

```diff
--- a/crates/web/src/pages.rs
+++ b/crates/web/src/pages.rs
@@ -10,3 +10,4 @@ pub mod stage;
 pub mod stage_table;
 pub mod stages;
 pub mod storage;
+pub mod streaming;
```

`crates/web/src/lib.rs`:

```diff
--- a/crates/web/src/lib.rs
+++ b/crates/web/src/lib.rs
@@ -6,6 +6,7 @@ mod graph;
 mod layout;
 mod pages;
 mod plan_graph;
+mod reports;
 mod request;
 pub mod server;
 pub mod settings;
@@ -16,7 +17,9 @@ mod timeline;
 use app::{AppPage, Tab, app_path};
 use include_dir::{Dir, include_dir};
 use maud::{Markup, html};
-use pages::{environment, executors, home, job, jobs, query, sql, stage, stages, storage};
+use pages::{
+    environment, executors, home, job, jobs, query, sql, stage, stages, storage, streaming,
+};
 use percent_encoding::percent_decode_str;
 use request::{Problem, Request, Result};
 pub use request::{Site, Visit};
@@ -159,6 +162,7 @@ fn show(page: &AppPage, tab: Tab, name: &str) -> Result<Markup> {
         (Tab::Executors, "") => Ok(executors::show(page)),
         (Tab::Sql, "execution") => query::show(page),
         (Tab::Sql, "") => Ok(sql::show(page)),
+        (Tab::Streaming, "") => streaming::show(page),
         _ => {
             let content = html! { p { "This server does not have this page yet." } };
             Ok(layout::app_page(page, tab.name(), layout::Needs::default(), content))
```

- [ ] **Step 7: Run the tests**

Run: `cargo test --workspace`
Expected: PASS, 186 tests

- [ ] **Step 8: Commit**

```bash
git add -A && git commit -m "feat(web): list streaming queries"
```

### Task 3: The charts of a streaming query

**Files:**
- Create: `crates/web/src/pages/statistics.rs`, `crates/web/src/charts.rs`, `crates/web/src/state_metrics.rs`
- Modify: `crates/web/src/{lib,pages,reports,settings,text}.rs`
- Test: `crates/web/tests/query_pages.rs`, and the tests in `reports.rs`, `text.rs` and `settings.rs`

**Interfaces:**
- Consumes: `reports::{Report, queries, reports, finite}`, `streaming::name` and `long_duration` from task 2; `layout::style` from task 1.
- Produces: `charts::{Charts, Chart, Durations}`, where `Durations = BTreeMap<String, i64>`; `Charts::{new(&Request, span: (i64, i64)), add(&mut self, &Chart) -> String, draw(&mut self, &Chart, variable: &str) -> [Markup; 2], draw_areas(&mut self, name: &str, &[(i64, Durations)]) -> Markup, script(self) -> Markup}`; `state_metrics::description(name: &str) -> Option<&'static str>`; `Clock::time(i64) -> String`; `Settings::streaming_metrics: Vec<String>`.

Spark numbers the variables in its script by the order in which it writes them, and puts the imports into a Scala set. `Charts` does the same, so that the scripts can be compared as text. A rate that is not a number is drawn as 0, but it still counts for the height of the chart.

- [ ] **Step 1: Write the failing tests**

`crates/web/tests/query_pages.rs`:

```diff
--- a/crates/web/tests/query_pages.rs
+++ b/crates/web/tests/query_pages.rs
@@ -4,6 +4,9 @@ mod common;
 use common::{check, get, site};
 use std::fs;
 
+const CUSTOM_METRICS: &str = "spark.sql.streaming.ui.enabledCustomMetricList \
+    stateOnCurrentVersionSizeBytes, loadedMapCacheHitCount,FORCESNAPSHOTCOUNT\n";
+
 #[test]
 fn pages_of_small_real_applications() {
     let (site, _store) = site("api/tests/live/logs", "");
@@ -11,6 +14,10 @@ fn pages_of_small_real_applications() {
         ("sql", "local-1798141814918/SQL/"),
         ("query", "local-1798141814918/SQL/execution/?id=3"),
         ("streaming", "local-1798142190548/StreamingQuery/"),
+        (
+            "statistics",
+            "local-1798142190548/StreamingQuery/statistics/?id=adca2117-8ed2-46af-9d29-8ded8fcad743",
+        ),
     ] {
         check(&site, name, &format!("/history/{page}"));
     }
@@ -18,11 +25,12 @@ fn pages_of_small_real_applications() {
 
 #[test]
 fn pages_of_an_application_with_odd_names_and_numbers() {
-    let (site, _store) = site("web/tests/pages/logs", "");
+    let (site, _store) = site("web/tests/pages/logs", CUSTOM_METRICS);
     for (name, page) in [
         ("odd-query", "SQL/execution/?id=3"),
         ("odd-query-with-parent", "SQL/execution/?id=12"),
         ("odd-streaming", "StreamingQuery/?completed.sort=Avg+Input+%2Fsec&completed.pageSize=3"),
+        ("odd-statistics", "StreamingQuery/statistics/?id=13f38870-4fec-0f40-9efa-c2922f65ab4e"),
     ] {
         check(&site, name, &format!("/history/app-odd/{page}"));
     }
@@ -39,12 +47,26 @@ fn a_setting_shows_queries_below_the_one_that_started_them() {
     }
 }
 
+#[test]
+fn a_setting_limits_the_reports_of_a_streaming_query() {
+    let address =
+        "/history/app-odd/StreamingQuery/statistics/?id=13f38870-4fec-0f40-9efa-c2922f65ab4e";
+    let batches = |properties: &str| {
+        let (site, _store) = site("web/tests/pages/logs", properties);
+        get(&site, address).matches("formattedTimeTipStrings[").count()
+    };
+    assert_eq!(batches(""), 12);
+    assert_eq!(batches("spark.sql.streaming.ui.retainedProgressUpdates 5"), 5);
+}
+
 #[test]
 fn wrong_parameters_get_sparks_answers() {
     let (site, _store) = site("web/tests/pages/logs", "");
     for (page, answer) in [
         ("SQL/execution/", "400 requirement failed: Missing execution id parameter"),
         ("SQL/execution/?id=x", "400 For input string: \"x\""),
+        ("StreamingQuery/statistics/", "400 requirement failed: Missing id parameter"),
+        ("StreamingQuery/statistics/?id=x", "400 Failed to find streaming query x"),
     ] {
         assert_eq!(get(&site, &format!("/history/app-odd/{page}")), answer, "{page}");
     }
@@ -60,7 +82,11 @@ fn wrong_parameters_get_sparks_answers() {
 #[test]
 fn every_script_and_style_that_these_pages_name_is_there() {
     let (site, _store) = site("web/tests/pages/logs", "");
-    for page in ["SQL/", "SQL/execution/?id=3"] {
+    for page in [
+        "SQL/",
+        "SQL/execution/?id=3",
+        "StreamingQuery/statistics/?id=13f38870-4fec-0f40-9efa-c2922f65ab4e",
+    ] {
         let page = get(&site, &format!("/history/app-odd/{page}"));
         for link in page.split('"').filter(|text| text.starts_with("/static/")) {
             assert!(!get(&site, link).starts_with("404"), "{link}");
@@ -75,7 +101,7 @@ fn runs(page: &str) -> Vec<&str> {
 }
 
 #[test]
-fn queries_of_the_same_time_come_by_their_keys() {
+fn queries_and_reports_of_the_same_time_come_by_their_keys() {
     let folder = tempfile::tempdir().unwrap();
     let logs = folder.path().join("logs");
     fs::create_dir(&logs).unwrap();
@@ -104,4 +130,8 @@ fn queries_of_the_same_time_come_by_their_keys() {
     // Those without a report have no rate, which comes after all numbers.
     assert_eq!(runs(&list("Avg+Input+%2Fsec")), ["r1", "r4", "r2", "r3"]);
     assert_eq!(runs(&list("Avg+Input+%2Fsec&completed.desc=true")), ["r2", "r3", "r1", "r4"]);
+    let page = get(&site, "/history/a/StreamingQuery/statistics/?id=r1");
+    let [tenth, ninth] = ["'batch 10 (", "'batch 9 ("].map(|batch| page.find(batch).unwrap());
+    assert!(tenth < ninth);
+    assert!(page.contains("Infinity") && !page.contains("inf.0"), "{page}");
 }
```

- [ ] **Step 2: Run the tests to make sure they fail**

Run: `cargo test -p shs-web --test query_pages`
Expected: FAIL, 5 of 7 tests, because the server says that it does not have the page yet

- [ ] **Step 3: Read the rest of the reports**

`crates/web/src/reports.rs`:

```diff
--- a/crates/web/src/reports.rs
+++ b/crates/web/src/reports.rs
@@ -1,11 +1,13 @@
 //! Streaming queries with the reports that Spark writes after each batch, as far as the pages show
 //! them.
+use crate::charts::Durations;
 use anyhow::Result;
 use serde::{Deserialize, Deserializer};
 use shs_api::app::OpenApp;
 use shs_format::container::{BlockKind, progress_id};
 use shs_format::json::streaming_time;
 use shs_format::proto::{StreamingProgress, StreamingQueries, StreamingQuery};
+use std::collections::BTreeMap;
 
 #[derive(Debug, Default, Deserialize)]
 #[serde(rename_all = "camelCase", default)]
@@ -16,13 +18,39 @@ pub struct Report {
     #[serde(skip)]
     pub time: i64,
     pub batch_id: i64,
+    pub batch_duration: i64,
+    #[serde(deserialize_with = "or_default")]
+    pub duration_ms: Durations,
+    #[serde(deserialize_with = "or_default")]
+    event_time: EventTime,
+    #[serde(deserialize_with = "or_default")]
+    pub state_operators: Vec<StateOperator>,
     #[serde(deserialize_with = "or_default")]
     sources: Vec<Source>,
 }
 
+#[derive(Debug, Default, Deserialize)]
+#[serde(default)]
+struct EventTime {
+    watermark: Option<String>,
+}
+
+#[derive(Debug, Default, Deserialize)]
+#[serde(rename_all = "camelCase", default)]
+pub struct StateOperator {
+    pub num_rows_total: i64,
+    pub num_rows_updated: i64,
+    pub num_rows_removed: i64,
+    pub memory_used_bytes: i64,
+    pub num_rows_dropped_by_watermark: i64,
+    #[serde(deserialize_with = "or_default")]
+    pub custom_metrics: BTreeMap<String, i64>,
+}
+
 #[derive(Debug, Deserialize)]
 #[serde(rename_all = "camelCase", default)]
 struct Source {
+    num_input_rows: i64,
     #[serde(deserialize_with = "rate")]
     input_rows_per_second: f64,
     #[serde(deserialize_with = "rate")]
@@ -31,7 +59,11 @@ struct Source {
 
 impl Default for Source {
     fn default() -> Self {
-        Self { input_rows_per_second: f64::NAN, processed_rows_per_second: f64::NAN }
+        Self {
+            num_input_rows: 0,
+            input_rows_per_second: f64::NAN,
+            processed_rows_per_second: f64::NAN,
+        }
     }
 }
 
@@ -62,10 +94,16 @@ impl Report {
     fn parse(json: &str) -> Option<Self> {
         let mut report: Self = serde_json::from_str(json).ok()?;
         report.time = streaming_time(&report.timestamp)?;
+        // It counts the time of the others once more.
+        report.duration_ms.remove("triggerExecution");
         Some(report)
     }
 
     /// Of all sources together.
+    pub fn input_rows(&self) -> i64 {
+        self.sources.iter().fold(0, |sum, source| sum.wrapping_add(source.num_input_rows))
+    }
+
     pub fn input_rate(&self) -> f64 {
         self.sources.iter().map(|source| source.input_rows_per_second).sum::<f64>() + 0.0
     }
@@ -73,6 +111,18 @@ impl Report {
     pub fn process_rate(&self) -> f64 {
         self.sources.iter().map(|source| source.processed_rows_per_second).sum::<f64>() + 0.0
     }
+
+    pub fn has_watermark(&self) -> bool {
+        self.event_time.watermark.is_some()
+    }
+
+    pub fn watermark(&self) -> Option<i64> {
+        streaming_time(self.event_time.watermark.as_deref()?)
+    }
+
+    pub fn state(&self, count: fn(&StateOperator) -> i64) -> i64 {
+        self.state_operators.iter().map(count).fold(0, i64::wrapping_add)
+    }
 }
 
 /// A rate that charts and averages can use.
@@ -126,8 +176,9 @@ mod tests {
                        {"numInputRows":3,"inputRowsPerSecond":2,"processedRowsPerSecond":"NaN"}]}"#;
         let report = Report::parse(json).unwrap();
         assert_eq!((report.time, report.batch_id), (1_798_142_195_423, 3));
-        assert_eq!(report.input_rate(), 3.5);
-        assert!(report.process_rate().is_nan());
+        assert_eq!(report.duration_ms, Durations::from([("getBatch".into(), 1)]));
+        assert_eq!((report.input_rows(), report.input_rate()), (5, 3.5));
+        assert!(report.process_rate().is_nan() && !report.has_watermark());
         assert!(Report::parse(r#"{"timestamp":"now"}"#).is_none());
         assert!(Report::parse("{}").is_none());
     }
```

`crates/web/src/text.rs`:

```diff
--- a/crates/web/src/text.rs
+++ b/crates/web/src/text.rs
@@ -84,6 +84,12 @@ pub fn java_order(a: &str, b: &str) -> Ordering {
 
 /// Java's `Double.toString`.
 pub fn double(value: f64) -> String {
+    if value.is_infinite() {
+        return if value > 0.0 { "Infinity".into() } else { "-Infinity".into() };
+    }
+    if value.is_nan() {
+        return "NaN".into();
+    }
     if value != 0.0 && !(1e-3..1e7).contains(&value.abs()) {
         let text = format!("{value:E}");
         let (digits, exponent) = text.split_once('E').unwrap_or((&text, "0"));
@@ -157,6 +163,13 @@ impl Clock {
         format!("{sign}{year:04}{}", time.strftime("/%m/%d %H:%M:%S"))
     }
 
+    /// `16:43:07.191`.
+    pub fn time(&self, ms: i64) -> String {
+        let date = self.date(ms);
+        let (_, time) = date.split_once(' ').unwrap_or_default();
+        format!("{time}.{:03}", ms.rem_euclid(1000))
+    }
+
     /// Minutes ahead of UTC now.
     pub fn offset(&self) -> i32 {
         self.0.to_offset(Timestamp::now()).seconds() / 60
@@ -192,6 +205,9 @@ mod tests {
             (-12.5, "-12.5"),
             (-1.5e-5, "-1.5E-5"),
             (-1e7, "-1.0E7"),
+            (f64::INFINITY, "Infinity"),
+            (f64::NEG_INFINITY, "-Infinity"),
+            (-f64::NAN, "NaN"),
         ] {
             assert_eq!(double(value), text);
         }
```

`crates/web/src/settings.rs`:

```diff
--- a/crates/web/src/settings.rs
+++ b/crates/web/src/settings.rs
@@ -14,8 +14,10 @@ pub struct Settings {
     pub timeline_executors: i32,
     /// Whether the table of SQL queries puts those that another query started below that one.
     pub group_queries: bool,
-    /// How many reports of a streaming query count.
+    /// How many reports the page of a streaming query shows.
     pub streaming_reports: i32,
+    /// More charts for that page, by the names of the metrics in small letters.
+    pub streaming_metrics: Vec<String>,
     /// The path under which a proxy shows this server, whatever a request says.
     pub proxy_base: Option<String>,
 }
@@ -32,6 +34,7 @@ impl Default for Settings {
             timeline_executors: 250,
             group_queries: true,
             streaming_reports: 100,
+            streaming_metrics: Vec::new(),
             proxy_base: None,
         }
     }
@@ -61,6 +64,10 @@ impl Settings {
                 "spark.sql.streaming.ui.retainedProgressUpdates",
                 default.streaming_reports,
             )?,
+            streaming_metrics: properties
+                .text("spark.sql.streaming.ui.enabledCustomMetricList")
+                .map(|names| names.split(',').map(|name| name.trim().to_lowercase()).collect())
+                .unwrap_or_default(),
             proxy_base: properties.text("spark.ui.proxyBase").map(str::to_owned),
         })
     }
@@ -83,8 +90,10 @@ mod tests {
         let odd = Settings::from_properties(odd).unwrap();
         assert_eq!((odd.timeline, odd.timeline_tasks, odd.max_applications), (true, -1, -1));
         let queries = "spark.ui.groupSQLSubExecutionEnabled false\n\
-                       spark.sql.streaming.ui.retainedProgressUpdates 5\n";
+                       spark.sql.streaming.ui.retainedProgressUpdates 5\n\
+                       spark.sql.streaming.ui.enabledCustomMetricList oneCount, Two\n";
         let queries = Settings::from_properties(queries).unwrap();
         assert_eq!((queries.group_queries, queries.streaming_reports), (false, 5));
+        assert_eq!(queries.streaming_metrics, ["onecount", "two"]);
     }
 }
```

- [ ] **Step 4: Collect the scripts**

`crates/web/src/charts.rs` (new):

```rust
//! The charts of a streaming query, after Spark's `GraphUIData` and `JsCollector`: elements that
//! are empty at first, and a script that draws into them.
use crate::request::Request;
use crate::text::{double, escape_js};
use maud::{Markup, PreEscaped, html};
use shs_replay::scala_order::mutable_map_order;
use std::collections::{BTreeMap, BTreeSet};

/// Of one batch, in milliseconds by what they were for.
pub type Durations = BTreeMap<String, i64>;

/// Collects the script while the page is written.
pub struct Charts<'a> {
    request: &'a Request<'a>,
    /// The time of the first and of the last batch.
    span: (i64, i64),
    imports: Vec<String>,
    first: Vec<String>,
    then: Vec<String>,
}

/// One value for each batch, by its time.
pub struct Chart<'a> {
    /// The elements are `<name>-timeline` and `<name>-histogram`.
    pub name: &'a str,
    pub values: Vec<(i64, f64)>,
    pub highest: f64,
    pub unit: &'a str,
}

impl<'a> Charts<'a> {
    pub fn new(request: &'a Request, span: (i64, i64)) -> Self {
        Self { request, span, imports: Vec::new(), first: Vec::new(), then: Vec::new() }
    }

    fn import(&mut self, file: &str, function: &str) {
        let line =
            format!("import {{{function}}} from \"{}/static/{file}.js\";", self.request.root);
        if !self.imports.contains(&line) {
            self.imports.push(line);
        }
    }

    /// The name of a new variable.
    fn variable(&mut self, value: &str) -> String {
        let count = self.first.iter().filter(|line| line.starts_with("var ")).count();
        let name = format!("v{}", count + 1);
        self.first.push(format!("var {name} = {value};"));
        name
    }

    /// All variables of a table come before its drawing, so this gives a name for `draw`.
    pub fn add(&mut self, chart: &Chart) -> String {
        let point = |(x, y): &(i64, f64)| format!("{{\"x\": {x}, \"y\": {}}}", double(*y));
        let points: Vec<_> = chart.values.iter().map(point).collect();
        self.variable(&format!("[{}]", points.join(",")))
    }

    /// The elements for the timeline and for the histogram.
    pub fn draw(&mut self, chart: &Chart, variable: &str) -> [Markup; 2] {
        let Chart { name, unit, .. } = chart;
        let ((from, to), highest) = (self.span, double(chart.highest));
        let page = "streaming-page";
        self.import(page, "registerTimeline");
        self.first.push(format!("registerTimeline(0.0, {highest});"));
        self.import(page, "drawTimeline");
        self.then.push(format!(
            "drawTimeline('#{name}-timeline', {variable}, {from}, {to}, 0.0, {highest}, '{unit}');"
        ));
        let values = format!("{variable}.map(function(d) {{ return d.y; }})");
        self.import(page, "registerHistogram");
        self.first.push(format!("registerHistogram({values}, 0.0, {highest});"));
        self.import(page, "drawHistogram");
        self.then.push(format!(
            "drawHistogram('#{name}-histogram', {values}, 0.0, {highest}, '{unit}');"
        ));
        ["timeline", "histogram"].map(|kind| html! { div id={ (name) "-" (kind) } {} })
    }

    /// The parts of each batch on top of each other.
    pub fn draw_areas(&mut self, name: &str, batches: &[(i64, Durations)]) -> Markup {
        let labels = labels(batches);
        let rows = batches.iter().map(|(time, durations)| {
            let parts = labels
                .iter()
                .map(|label| format!("\"{}\": \"{}\"", escape_js(label), value(durations, label)));
            let parts: Vec<_> = parts.collect();
            format!("{{x: \"{}\", {}}}", self.request.site.clock.time(*time), parts.join(","))
        });
        let rows: Vec<_> = rows.collect();
        let names: Vec<_> = labels.iter().map(|label| escape_js(label)).collect();
        let rows = self.variable(&format!("[{}]", rows.join(",")));
        let names = self.variable(&format!("[\"{}\"]", names.join("\",\"")));
        self.import("structured-streaming-page", "drawAreaStack");
        self.then.push(format!("drawAreaStack('#{name}', {names}, {rows})"));
        html! { div id=(name) {} }
    }

    pub fn script(mut self) -> Markup {
        // Spark puts them into a Scala set.
        mutable_map_order(&mut self.imports, |line| line);
        let [imports, first, then] =
            [&self.imports, &self.first, &self.then].map(|lines| lines.join("\n"));
        let script = format!(
            "\n{imports}\n\n$(document).ready(function() {{\n    {first}\n    {then}\n}});"
        );
        html! {
            script type="module" nonce=(self.request.nonce) { (PreEscaped(script)) }
        }
    }
}

/// What any of the batches spent time on.
pub fn labels(batches: &[(i64, Durations)]) -> BTreeSet<&str> {
    batches.iter().flat_map(|(_, durations)| durations.keys().map(String::as_str)).collect()
}

/// As Spark's scripts want it. A batch does not always do everything.
pub fn value(durations: &Durations, label: &str) -> String {
    double(durations.get(label).copied().unwrap_or_default() as f64)
}
```

`crates/web/src/state_metrics.rs` (new):

```rust
//! What the metrics of the two kinds of state stores in Spark mean.

/// `name` in any case.
pub fn description(name: &str) -> Option<&'static str> {
    let known = METRICS.iter().find(|(known, _)| known.eq_ignore_ascii_case(name));
    known.map(|(_, description)| *description)
}

/// Those that keep the state in files on HDFS come first, then those of RocksDB.
const METRICS: [(&str, &str); 41] = [
    ("stateOnCurrentVersionSizeBytes", "estimated size of state only on current version"),
    ("loadedMapCacheHitCount", "count of cache hit on states cache in provider"),
    ("loadedMapCacheMissCount", "count of cache miss on states cache in provider"),
    (
        "numSnapshotsAutoRepaired",
        "number of snapshots that were automatically repaired during store load",
    ),
    ("forceSnapshotCount", "number of stores that had forced snapshot"),
    ("rocksdbGetLatency", "RocksDB: total get call latency"),
    ("rocksdbPutLatency", "RocksDB: total put call latency"),
    ("rocksdbGetCount", "RocksDB: number of get calls"),
    ("rocksdbPutCount", "RocksDB: number of put calls"),
    ("rocksdbCommitFlushLatency", "RocksDB: commit - flush time"),
    ("rocksdbCommitCompactLatency", "RocksDB: commit - compact time"),
    ("rocksdbCommitCheckpointLatency", "RocksDB: commit - checkpoint time"),
    ("rocksdbCommitFileSyncLatencyMs", "RocksDB: commit - file sync to external storage time"),
    ("rocksdbFilesCopied", "RocksDB: file manager - files copied"),
    ("rocksdbBytesCopied", "RocksDB: file manager - bytes copied"),
    ("rocksdbFilesReused", "RocksDB: file manager - files reused"),
    ("rocksdbZipFileBytesUncompressed", "RocksDB: file manager - uncompressed zip file bytes"),
    ("rocksdbChangeLogWriterCommitLatencyMs", "RocksDB: commit - changelog commit time"),
    ("rocksdbSaveZipFilesLatencyMs", "RocksDB: commit - zip files sync to external storage time"),
    (
        "rocksdbLoadFromSnapshotLatencyMs",
        "RocksDB: load from snapshot - time taken to load the store from snapshot",
    ),
    ("rocksdbLoadLatencyMs", "RocksDB: load - time taken to load the store"),
    ("rocksdbReplayChangeLogLatencyMs", "RocksDB: load - time taken to replay the change log"),
    ("rocksdbNumReplayChangelogFiles", "RocksDB: load - number of change log files replayed"),
    ("rocksdbNumLoadedFromDfs", "RocksDB: load - number of state loads from external storage"),
    (
        "rocksdbReadBlockCacheMissCount",
        "RocksDB: read - count of cache misses that required reading from local disk",
    ),
    (
        "rocksdbReadBlockCacheHitCount",
        "RocksDB: read - count of cache hits in RocksDB block cache avoiding disk read",
    ),
    (
        "rocksdbTotalBytesRead",
        "RocksDB: read - total of uncompressed bytes read (from memtables/cache/sst) from DB::Get()",
    ),
    (
        "rocksdbTotalBytesWritten",
        "RocksDB: write - total of uncompressed bytes written by DB::{Put(), Delete(), Merge(), Write()}",
    ),
    (
        "rocksdbTotalBytesReadThroughIterator",
        "RocksDB: read - total of uncompressed bytes read using an iterator",
    ),
    (
        "rocksdbWriterStallLatencyMs",
        "RocksDB: write - writer wait time for compaction or flush to finish",
    ),
    (
        "rocksdbTotalCompactionLatencyMs",
        "RocksDB: compaction - total compaction time including background",
    ),
    (
        "rocksdbTotalBytesReadByCompaction",
        "RocksDB: compaction - total bytes read by the compaction process",
    ),
    (
        "rocksdbTotalBytesWrittenByCompaction",
        "RocksDB: compaction - total bytes written by the compaction process",
    ),
    ("rocksdbTotalBytesWrittenByFlush", "RocksDB: flush - total bytes written by flush"),
    ("rocksdbPinnedBlocksMemoryUsage", "RocksDB: memory usage for pinned blocks"),
    (
        "rocksdbNumInternalColFamiliesKeys",
        "RocksDB: number of internal keys for internal column families",
    ),
    ("rocksdbNumExternalColumnFamilies", "RocksDB: number of external column families"),
    ("rocksdbNumInternalColumnFamilies", "RocksDB: number of internal column families"),
    ("rocksdbSstFileSize", "RocksDB: size of all SST files"),
    (
        "rocksdbNumSnapshotsAutoRepaired",
        "RocksDB: number of snapshots that were automatically repaired during store load",
    ),
    ("rocksdbForceSnapshotCount", "RocksDB: number of stores that had forced snapshot on commit"),
];
```

- [ ] **Step 5: Build the page**

`crates/web/src/pages/statistics.rs` (new):

```rust
//! The charts of one streaming query, after Spark's `StreamingQueryStatisticsPage`.
use super::streaming::name;
use crate::app::AppPage;
use crate::charts::{Chart, Charts, Durations, labels, value};
use crate::layout::{Needs, app_page, module, script, style};
use crate::reports::{Report, StateOperator, finite, queries, reports};
use crate::request::{Result, bad};
use crate::state_metrics;
use crate::text::{long_duration, text};
use crate::timeline::most;
use maud::{Markup, PreEscaped, html};
use shs_format::proto::StreamingQuery;
use shs_replay::scala_order::mutable_map_order;

pub fn show(page: &AppPage) -> Result<Markup> {
    let id = page.request.required("id")?;
    let query = queries(page.app)?.into_iter().find(|query| query.run_id == id);
    let query = query.ok_or_else(|| bad(format!("Failed to find streaming query {id}")))?;
    let limit = most(page.request.site.settings.streaming_reports);
    let reports = reports(page.app, &query, limit)?;
    let root = page.request.root;
    let content = html! {
        (script(root, "d3.min.js"))
        (style(root, "streaming-page.css"))
        (module(root, "streaming-page.js"))
        (module(root, "structured-streaming-page.js"))
        (facts(page, &query, &reports))
        (charts(page, &reports))
    };
    Ok(app_page(page, "Streaming Query Statistics", Needs::default(), content))
}

fn facts(page: &AppPage, query: &StreamingQuery, reports: &[Report]) -> Markup {
    let ends = reports.first().zip(reports.last());
    let duration = match ends {
        _ if query.active => long_duration(shs_api::now() - query.start_time),
        Some((first, last)) => long_duration(last.time - first.time),
        None => "-".into(),
    };
    let batches = ends.map_or(0, |(_, last)| last.batch_id.wrapping_add(1));
    html! {
        div {
            "Running batches for " strong { (duration) " " } "since "
            strong { (page.request.date(query.start_time)) " " }
            "(" strong { (batches) } " completed batches)"
        }
        br;
        div { strong { "Name: " } (text(name(query))) }
        div { strong { "Id: " } (text(&query.id)) }
        div { strong { "RunId: " } (text(&query.run_id)) }
        br;
    }
}

/// The data for tooltips, which other scripts look up by the names of these variables.
fn tooltips(page: &AppPage, reports: &[Report], durations: &[(i64, Durations)]) -> Markup {
    let clock = |time: i64| page.request.site.clock.time(time);
    let labels = labels(durations);
    let values = durations.iter().map(|(time, durations)| {
        let values: Vec<_> =
            labels.iter().map(|label| format!("\"{}\"", value(durations, label))).collect();
        format!("formattedTimeToValues[\"{}\"] = [{}];", clock(*time), values.join(","))
    });
    let tip = |report: &Report| format!("'batch {} ({})'", report.batch_id, clock(report.time));
    let by_clock = reports.iter().map(|report| {
        format!("formattedTimeTipStrings[\"{}\"] = {};", clock(report.time), tip(report))
    });
    let clocks =
        reports.iter().map(|one| format!("timeFormat[{}] = '{}';", one.time, clock(one.time)));
    let by_time = reports.iter().map(|one| format!("timeTipStrings[{}] = {};", one.time, tip(one)));
    let script = |name: &str, lines: Vec<String>| {
        let script = format!("var {name} = {{}};\n{}", lines.join("\n"));
        html! { script nonce=(page.request.nonce) { (PreEscaped(script)) } }
    };
    html! {
        (script("formattedTimeToValues", values.collect()))
        (script("formattedTimeTipStrings", by_clock.collect()))
        (script("timeFormat", clocks.collect()))
        (script("timeTipStrings", by_time.collect()))
    }
}

/// A line of the table.
struct Line<'a> {
    title: String,
    help: &'a str,
    width: &'static str,
    /// Of the two cells with the charts.
    classes: [String; 2],
    chart: Chart<'a>,
}

impl Line<'_> {
    fn show(&self, charts: &mut Charts, variable: &str) -> Markup {
        let drawn = charts.draw(&self.chart, variable);
        html! {
            tr {
                (self.heading())
                @for (class, chart) in self.classes.iter().zip(drawn) {
                    td class=(class) { (chart) }
                }
            }
        }
    }

    fn heading(&self) -> Markup {
        heading(&self.title, self.help, self.width)
    }
}

fn heading(title: &str, help: &str, width: &str) -> Markup {
    html! {
        td style="vertical-align: middle;" {
            div style={ "width: " (width) ";" } {
                div { strong {
                    (title) sup { " (" a data-bs-toggle="tooltip" title=(help) { "?" } ")" }
                } }
            }
        }
    }
}

/// Lines that belong together, whose data comes before the drawing of any of them.
fn show_lines(charts: &mut Charts, lines: &[Line]) -> Markup {
    let variables: Vec<_> = lines.iter().map(|line| charts.add(&line.chart)).collect();
    html! {
        @for (line, variable) in lines.iter().zip(&variables) { (line.show(charts, variable)) }
    }
}

fn charts(page: &AppPage, reports: &[Report]) -> Markup {
    let durations: Vec<_> =
        reports.iter().map(|report| (report.time, report.duration_ms.clone())).collect();
    let tooltips = tooltips(page, reports, &durations);
    let (Some(first), Some(last)) = (reports.first(), reports.last()) else {
        // Spark writes the script all the same.
        let mut charts = Charts::new(page.request, (0, 0));
        for chart in main_lines(reports) {
            charts.add(&chart.chart);
        }
        return html! {
            (tooltips)
            #empty-streaming-query-message { b { "No visualization information available." } }
            (charts.script())
        };
    };
    let mut charts = Charts::new(page.request, (first.time, last.time));
    let operations = "The amount of time taken to perform various operations in milliseconds.";
    let table = html! {
        table #stat-table."table table-bordered" style="width: auto" {
            thead { tr {
                th style="width: 160px;" {}
                th style="width: 492px;" { "Timelines" }
                th style="width: 350px;" { "Histograms" }
            } }
            tbody {
                (show_lines(&mut charts, &main_lines(reports)))
                tr {
                    (heading("Operation Duration ", operations, "auto"))
                    td.duration-area-stack colspan="2" {
                        (charts.draw_areas("duration-area-stack", &durations))
                    }
                }
                @if last.has_watermark() {
                    @if let Some(line) = watermark_line(reports) {
                        (show_lines(&mut charts, &[line]))
                    }
                }
                @if let Some(operator) = last.state_operators.first() {
                    (show_lines(&mut charts, &state_lines(reports)))
                    @for name in custom_metrics(page, operator) {
                        (custom_line(&mut charts, name, reports))
                    }
                }
            }
        }
    };
    html! { (tooltips) (table) (charts.script()) }
}

/// Java has a number that is none as the highest.
fn highest(values: impl Iterator<Item = f64>) -> f64 {
    values.max_by(f64::total_cmp).unwrap_or_default()
}

fn main_lines(reports: &[Report]) -> [Line<'static>; 4] {
    let line = |title: &str, name, unit, help, value: fn(&Report) -> f64| Line {
        title: title.to_owned(),
        help,
        width: "160px",
        classes: ["timeline".into(), "histogram".into()],
        chart: Chart {
            name,
            values: reports.iter().map(|report| (report.time, finite(value(report)))).collect(),
            highest: highest(reports.iter().map(value)),
            unit,
        },
    };
    [
        line(
            "Input Rate ",
            "input-rate",
            "records/sec",
            "The aggregate (across all sources) rate of data arriving.",
            Report::input_rate,
        ),
        line(
            "Process Rate ",
            "process-rate",
            "records/sec",
            "The aggregate (across all sources) rate at which Spark is processing data.",
            Report::process_rate,
        ),
        line(
            "Input Rows ",
            "input-rows",
            "records",
            "The aggregate (across all sources) number of records processed in a trigger.",
            |report| report.input_rows() as f64,
        ),
        line(
            "Batch Duration ",
            "batch-duration",
            "ms",
            "The process duration of each batch.",
            |report| report.batch_duration as f64,
        ),
    ]
}

/// Whose cells have the names of their charts as classes.
fn own_line<'a>(title: &str, help: &'a str, chart: Chart<'a>) -> Line<'a> {
    Line {
        title: title.to_owned(),
        help,
        width: "160px",
        classes: ["timeline", "histogram"].map(|kind| format!("{}-{kind}", chart.name)),
        chart,
    }
}

fn watermark_line(reports: &[Report]) -> Option<Line<'static>> {
    let gap = |report: &Report| {
        let watermark = report.watermark().filter(|time| *time > 0)?;
        Some((report.time, (report.time - watermark) as f64 / 1000.0))
    };
    let values: Vec<_> = reports.iter().filter_map(gap).collect();
    let highest = values.iter().map(|(_, gap)| *gap).max_by(f64::total_cmp)?;
    let help = "The gap between batch timestamp and global watermark for the batch.";
    let chart = Chart { name: "watermark-gap", values, highest, unit: "seconds" };
    Some(own_line("Global Watermark Gap ", help, chart))
}

fn state_lines(reports: &[Report]) -> [Line<'static>; 5] {
    let line = |title: &str, name, unit, help, count: fn(&StateOperator) -> i64| {
        let value = |report: &Report| report.state(count) as f64;
        let values = reports.iter().map(|report| (report.time, value(report))).collect();
        let highest = highest(reports.iter().map(value));
        own_line(title, help, Chart { name, values, highest, unit })
    };
    let removed = line(
        "Aggregated Number Of Removed State Rows",
        "aggregated-num-removed-state-rows",
        "records",
        "Aggregated number of state rows removed from the state. Normally it means the number of \
         rows evicted from the state because watermark has passed, except in \
         flatMapGroupsWithState, where users can manually remove the state.",
        |operator| operator.num_rows_removed,
    );
    [
        line(
            "Aggregated Number Of Total State Rows ",
            "aggregated-num-total-state-rows",
            "records",
            "Aggregated number of total state rows.",
            |operator| operator.num_rows_total,
        ),
        line(
            "Aggregated Number Of Updated State Rows ",
            "aggregated-num-updated-state-rows",
            "records",
            "Aggregated number of updated state rows.",
            |operator| operator.num_rows_updated,
        ),
        removed,
        line(
            "Aggregated State Memory Used In Bytes ",
            "aggregated-state-memory-used-bytes",
            "bytes",
            "Aggregated state memory used in bytes.",
            |operator| operator.memory_used_bytes,
        ),
        line(
            "Aggregated Number Of Late Rows Dropped By Watermark ",
            "aggregated-num-rows-dropped-by-watermark",
            "records",
            "Accumulates all late input rows being dropped in stateful operators by watermark. \
             This only represents the late rows ever reached to stateful operators, not rows from \
             the source. A row could be filtered out at an earlier stage.",
            |operator| operator.num_rows_dropped_by_watermark,
        ),
    ]
}

/// The metrics that the settings ask for, in the order of a Scala set.
fn custom_metrics<'a>(page: &AppPage, operator: &'a StateOperator) -> Vec<&'a str> {
    let wanted = &page.request.site.settings.streaming_metrics;
    let names = operator.custom_metrics.keys().map(String::as_str);
    let mut names: Vec<_> = names.filter(|name| wanted.contains(&name.to_lowercase())).collect();
    mutable_map_order(&mut names, |name| name);
    names
}

fn custom_line(charts: &mut Charts, name: &str, reports: &[Report]) -> Markup {
    let value = |report: &Report| {
        let values = report.state_operators.iter().map(|one| one.custom_metrics.get(name));
        values.map(|value| value.copied().unwrap_or_default() as f64).sum::<f64>() + 0.0
    };
    let chart = Chart {
        name: &format!("aggregated-{name}"),
        values: reports.iter().map(|report| (report.time, value(report))).collect(),
        highest: highest(reports.iter().map(value)),
        unit: "",
    };
    let title = format!("Aggregated Custom Metric {name} ");
    let help = state_metrics::description(name).unwrap_or_default();
    let line = Line { width: "240px", ..own_line(&title, help, chart) };
    show_lines(charts, &[line])
}
```

`crates/web/src/pages.rs`:

```diff
--- a/crates/web/src/pages.rs
+++ b/crates/web/src/pages.rs
@@ -9,5 +9,6 @@ pub mod sql;
 pub mod stage;
 pub mod stage_table;
 pub mod stages;
+pub mod statistics;
 pub mod storage;
 pub mod streaming;
```

`crates/web/src/lib.rs`:

```diff
--- a/crates/web/src/lib.rs
+++ b/crates/web/src/lib.rs
@@ -1,6 +1,7 @@
 //! The pages of Spark's history server. `Site::get` answers a request without any network, so
 //! tests can call it directly.
 mod app;
+mod charts;
 mod description;
 mod graph;
 mod layout;
@@ -10,6 +11,7 @@ mod reports;
 mod request;
 pub mod server;
 pub mod settings;
+mod state_metrics;
 mod table;
 pub mod text;
 mod timeline;
@@ -18,7 +20,8 @@ use app::{AppPage, Tab, app_path};
 use include_dir::{Dir, include_dir};
 use maud::{Markup, html};
 use pages::{
-    environment, executors, home, job, jobs, query, sql, stage, stages, storage, streaming,
+    environment, executors, home, job, jobs, query, sql, stage, stages, statistics, storage,
+    streaming,
 };
 use percent_encoding::percent_decode_str;
 use request::{Problem, Request, Result};
@@ -162,6 +165,7 @@ fn show(page: &AppPage, tab: Tab, name: &str) -> Result<Markup> {
         (Tab::Executors, "") => Ok(executors::show(page)),
         (Tab::Sql, "execution") => query::show(page),
         (Tab::Sql, "") => Ok(sql::show(page)),
+        (Tab::Streaming, "statistics") => statistics::show(page),
         (Tab::Streaming, "") => streaming::show(page),
         _ => {
             let content = html! { p { "This server does not have this page yet." } };
```

- [ ] **Step 6: Run the tests**

Run: `cargo test --workspace`
Expected: PASS, 187 tests

- [ ] **Step 7: Commit**

```bash
git add -A && git commit -m "feat(web): draw the charts of a streaming query"
```

### Task 4: The clients of Spark Connect and JDBC/ODBC

**Files:**
- Create: `crates/web/src/pages/clients.rs`
- Modify: `crates/api/src/{lib,connect}.rs`, `crates/web/src/{lib,pages,table}.rs`
- Test: `crates/web/tests/{query_pages,ids,common/mod}.rs`

**Interfaces:**
- Consumes: `Table`, `error_cell`, `long_duration` from task 2; `proto::{Clients, ClientSession, ClientOperation, ClientTexts}` from plan 3.
- Produces: `shs_api::connect::{Server, clients(&OpenApp, Server) -> Result<Clients>, texts(&OpenApp, &[i64], impl FnMut(usize, ClientTexts) -> Result<()>) -> Result<()>, encode_user(&str) -> String, decode_user(&str) -> Option<String>, time_between(start: i64, end: i64) -> i64}`; `Table::show_some(&Request, page: i32, rows: Vec<T>, body: impl FnOnce(&mut [T]) -> Result<Markup>) -> Result<Markup>`; `table::sort_column(&Request, tag: &str) -> Result<Option<String>>`.

Spark has two copies of these pages with small differences in columns and words, so one file here serves both. Statements and plans can be long. `show_some` gives a page only the rows it shows, so their texts are read after sorting, unless the table is sorted by them. This is the last tab, so the note "This server does not have this page yet." goes away.

- [ ] **Step 1: Write the failing tests**

`ids.rs` now puts all pages of an application with an odd ID next to those of one with a plain ID.

`crates/web/tests/common/mod.rs`:

```diff
--- a/crates/web/tests/common/mod.rs
+++ b/crates/web/tests/common/mod.rs
@@ -48,7 +48,11 @@ pub fn check(site: &Site, name: &str, address: &str) {
     let page = get(site, address);
     assert!(page.starts_with("<!DOCTYPE html>"), "{address}: {page}");
     // One tag per line, so that `git diff` shows what changed.
-    let page = page.replace("><", ">\n<");
+    let mut page = page.replace("><", ">\n<");
+    if let Some((before, after)) = page.split_once("Time since start: </strong>") {
+        let (_, after) = after.split_once("</li>").unwrap();
+        page = format!("{before}Time since start: </strong>LONG</li>{after}");
+    }
     if std::env::var_os("SAVE_PAGES").is_some() {
         fs::write(&file, &page).unwrap();
     }
```

`crates/web/tests/query_pages.rs`:

```diff
--- a/crates/web/tests/query_pages.rs
+++ b/crates/web/tests/query_pages.rs
@@ -1,4 +1,4 @@
-//! The pages about SQL queries and streaming queries.
+//! The pages about SQL queries, streaming queries, and the clients of Connect and Thrift servers.
 mod common;
 
 use common::{check, get, site};
@@ -18,6 +18,13 @@ fn pages_of_small_real_applications() {
             "statistics",
             "local-1798142190548/StreamingQuery/statistics/?id=adca2117-8ed2-46af-9d29-8ded8fcad743",
         ),
+        ("connect", "local-1798142229696/connect/"),
+        (
+            "connect-session",
+            "local-1798142229696/connect/session/?id=2fb2af1e-9267-4aba-8032-d5cdaccf05ac&userId=",
+        ),
+        ("thrift", "local-thrift/sqlserver/"),
+        ("thrift-session", "local-thrift/sqlserver/session/?id=s5"),
     ] {
         check(&site, name, &format!("/history/{page}"));
     }
@@ -31,6 +38,9 @@ fn pages_of_an_application_with_odd_names_and_numbers() {
         ("odd-query-with-parent", "SQL/execution/?id=12"),
         ("odd-streaming", "StreamingQuery/?completed.sort=Avg+Input+%2Fsec&completed.pageSize=3"),
         ("odd-statistics", "StreamingQuery/statistics/?id=13f38870-4fec-0f40-9efa-c2922f65ab4e"),
+        ("odd-connect", "connect/?sqlstat.sort=Duration&sqlstat.desc=true&sqlstat.pageSize=7"),
+        ("odd-connect-session", "connect/session/?id=s0&userId=YTti"),
+        ("odd-thrift", "sqlserver/?sessionstat.sort=User"),
     ] {
         check(&site, name, &format!("/history/app-odd/{page}"));
     }
@@ -67,12 +77,20 @@ fn wrong_parameters_get_sparks_answers() {
         ("SQL/execution/?id=x", "400 For input string: \"x\""),
         ("StreamingQuery/statistics/", "400 requirement failed: Missing id parameter"),
         ("StreamingQuery/statistics/?id=x", "400 Failed to find streaming query x"),
+        ("connect/session/", "400 requirement failed: Missing id parameter"),
+        ("connect/session/?id=s0", "400 requirement failed: Missing userId parameter"),
+        ("connect/session/?id=s0&userId=YTtix", "400 userId must be a base64url-encoded string."),
+        ("sqlserver/session/", "400 requirement failed: Missing id parameter"),
+        ("sqlserver/session/?id=x", "400 requirement failed: Invalid sessionID[x]"),
     ] {
         assert_eq!(get(&site, &format!("/history/app-odd/{page}")), answer, "{page}");
     }
     for (page, note) in [
         ("SQL/execution/?id=99999", "No information to display for query 99999"),
+        ("connect/session/?id=x&userId=YTti", "No information to display for session x"),
         ("StreamingQuery/?completed.sort=x", "Unknown Column: x"),
+        ("connect/?sqlstat.sort=x", "Unknown column: x"),
+        ("sqlserver/?sessionstat.sort=x", "Unknown column: x"),
     ] {
         let page = get(&site, &format!("/history/app-odd/{page}"));
         assert!(page.contains(note), "{page}");
@@ -86,6 +104,7 @@ fn every_script_and_style_that_these_pages_name_is_there() {
         "SQL/",
         "SQL/execution/?id=3",
         "StreamingQuery/statistics/?id=13f38870-4fec-0f40-9efa-c2922f65ab4e",
+        "connect/",
     ] {
         let page = get(&site, &format!("/history/app-odd/{page}"));
         for link in page.split('"').filter(|text| text.starts_with("/static/")) {
```

`crates/web/tests/ids.rs`:

```diff
--- a/crates/web/tests/ids.rs
+++ b/crates/web/tests/ids.rs
@@ -5,10 +5,13 @@ use common::{get, get_below, site};
 use std::fs;
 
 const ID: &str = "a');alert(1)//\"><script>x\\\n?#%27&é b";
+/// What Spark Connect gives the jobs of an operation.
+const TAG: &str = "SparkConnect_OperationTag_User_u_Session_s_Operation_o";
 const ENCODED: &str =
     "a%27%29%3Balert%281%29%2F%2F%22%3E%3Cscript%3Ex%5C%0A%3F%23%2527%26%C3%A9%20b";
 
-/// A small log with this ID, with a job, a stage and a stored RDD.
+/// A small log with this ID, with a job, a stage, a stored RDD, a query of each kind, and a client of
+/// each server.
 fn log(id: &str, attempt: Option<&str>) -> String {
     let quote = |text: &str| text.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
     let attempt = attempt.map(|attempt| format!(r#","App Attempt ID":"{}""#, quote(attempt)));
@@ -19,9 +22,12 @@ fn log(id: &str, attempt: Option<&str>) -> String {
     let block = r#"{"Event":"SparkListenerBlockUpdated","Block Updated Info":{"Block Manager ID":{"Executor ID":"driver","Host":"h","Port":1},"Block ID":"rdd_1_0","Storage Level":{"Use Disk":false,"Use Memory":true,"Deserialized":true,"Replication":1},"Memory Size":9,"Disk Size":0}}"#;
     let job = |id| {
         format!(
-            r#"{{"Event":"SparkListenerJobStart","Job ID":{id},"Submission Time":2,"Stage Infos":[{stage}],"Stage IDs":[0],"Properties":{{"spark.job.description":"<a href=\"/x\">l</a>"}}}}"#
+            r#"{{"Event":"SparkListenerJobStart","Job ID":{id},"Submission Time":2,"Stage Infos":[{stage}],"Stage IDs":[0],"Properties":{{"spark.job.description":"<a href=\"/x\">l</a>","spark.sql.execution.id":"0","spark.job.tags":"{TAG}","spark.jobGroup.id":"g"}}}}"#
         )
     };
+    let client = |event: &str, fields: &str| {
+        format!(r#"{{"Event":"org.apache.spark.sql.{event}",{fields},"extraTags":{{}}}}"#)
+    };
     let end = |id| {
         format!(
             r#"{{"Event":"SparkListenerJobEnd","Job ID":{id},"Completion Time":6,"Job Result":{{"Result":"JobSucceeded"}}}}"#
@@ -34,6 +40,14 @@ fn log(id: &str, attempt: Option<&str>) -> String {
             attempt.unwrap_or_default()
         ),
         r#"{"Event":"SparkListenerBlockManagerAdded","Block Manager ID":{"Executor ID":"driver","Host":"h","Port":1},"Maximum Memory":99,"Timestamp":1}"#.into(),
+        r#"{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart","executionId":0,"rootExecutionId":0,"description":"d","details":"d","physicalPlanDescription":"p","sparkPlanInfo":{"nodeName":"n","simpleString":"s","children":[],"metadata":{},"metrics":[]},"time":2,"modifiedConfigs":{},"jobTags":[]}"#.into(),
+        r#"{"Event":"org.apache.spark.sql.streaming.StreamingQueryListener$QueryStartedEvent","id":"q","runId":"r","name":"n","timestamp":"2026-12-24T00:00:00.000Z"}"#.into(),
+        r#"{"Event":"org.apache.spark.sql.streaming.StreamingQueryListener$QueryProgressEvent","progress":{"id":"q","runId":"r","name":"n","timestamp":"2026-12-24T00:00:01.000Z","batchId":0,"batchDuration":1,"durationMs":{"addBatch":1},"eventTime":{},"stateOperators":[],"sources":[],"sink":{"description":"s","numOutputRows":1},"observedMetrics":{}}}"#.into(),
+        r#"{"Event":"org.apache.spark.sql.streaming.StreamingQueryListener$QueryTerminatedEvent","id":"q","runId":"r","exception":null}"#.into(),
+        client("connect.service.SparkListenerConnectSessionStarted", r#""sessionId":"s","userId":"u","eventTime":2"#),
+        client("connect.service.SparkListenerConnectOperationStarted", &format!(r#""jobTag":"{TAG}","operationId":"o","eventTime":3,"sessionId":"s","userId":"u","userName":"u","statementText":"t","sparkSessionTags":[]"#)),
+        client("hive.thriftserver.ui.SparkListenerThriftServerSessionCreated", r#""ip":"i","sessionId":"s","userName":"u","startTime":2"#),
+        client("hive.thriftserver.ui.SparkListenerThriftServerOperationStart", r#""id":"o","sessionId":"s","statement":"t","groupId":"g","startTime":3,"userName":"u""#),
         job(0),
         job(1),
         format!(r#"{{"Event":"SparkListenerStageSubmitted","Stage Info":{stage}}}"#),
@@ -41,6 +55,11 @@ fn log(id: &str, attempt: Option<&str>) -> String {
         format!(r#"{{"Event":"SparkListenerStageCompleted","Stage Info":{stage}}}"#),
         end(0),
         end(1),
+        r#"{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd","executionId":0,"time":7}"#.into(),
+        client("connect.service.SparkListenerConnectOperationClosed", &format!(r#""jobTag":"{TAG}","operationId":"o","eventTime":7"#)),
+        client("connect.service.SparkListenerConnectSessionClosed", r#""sessionId":"s","userId":"u","eventTime":8"#),
+        client("hive.thriftserver.ui.SparkListenerThriftServerOperationClosed", r#""id":"o","closeTime":7"#),
+        client("hive.thriftserver.ui.SparkListenerThriftServerSessionClosed", r#""sessionId":"s","finishTime":8"#),
         r#"{"Event":"SparkListenerApplicationEnd","Timestamp":9}"#.into(),
     ]
     .join("\n")
@@ -63,6 +82,14 @@ fn check(id: &str, attempt: Option<&str>, base: &str) {
         "storage/rdd/?id=1",
         "environment/",
         "executors/",
+        "SQL/",
+        "SQL/execution/?id=0",
+        "StreamingQuery/",
+        "StreamingQuery/statistics/?id=r",
+        "connect/",
+        "connect/session/?id=s&userId=dQ",
+        "sqlserver/",
+        "sqlserver/session/?id=s",
     ] {
         let odd = get(&site, &format!("{base}/{page}"));
         let plain = get(&site, &format!("/history/plain/{page}"));
```

- [ ] **Step 2: Run the tests to make sure they fail**

Run: `cargo test -p shs-web --test query_pages`
Expected: FAIL, 3 of 7 tests, because the server says that it does not have the page yet

- [ ] **Step 3: Give the pages the data of the clients**

`crates/api/src/lib.rs`:

```diff
--- a/crates/api/src/lib.rs
+++ b/crates/api/src/lib.rs
@@ -1,7 +1,7 @@
 //! Spark's REST API over history files. `get` answers a request without any network, so tests can
 //! call it directly.
 pub mod app;
-mod connect;
+pub mod connect;
 mod dates;
 pub mod download;
 mod java_pattern;
```

`crates/api/src/connect.rs`:

```diff
--- a/crates/api/src/connect.rs
+++ b/crates/api/src/connect.rs
@@ -5,6 +5,7 @@ use crate::response::{Failure, Reply, bad_request, json, not_found};
 use anyhow::Result;
 use base64::Engine;
 use base64::alphabet::URL_SAFE;
+use base64::engine::general_purpose::URL_SAFE_NO_PAD;
 use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
 use serde::Serialize;
 use shs_format::container::BlockKind;
@@ -51,8 +52,15 @@ struct OperationView {
     only_statement: bool,
 }
 
-fn clients(app: &OpenApp) -> Result<Clients> {
-    let clients: Option<Clients> = app.reader.message(BlockKind::Clients, 0, 0)?;
+/// The two servers whose clients a log can have.
+#[derive(Debug, Clone, Copy, PartialEq)]
+pub enum Server {
+    Connect = 0,
+    Thrift = 1,
+}
+
+pub fn clients(app: &OpenApp, server: Server) -> Result<Clients> {
+    let clients: Option<Clients> = app.reader.message(BlockKind::Clients, server as u64, 0)?;
     let mut clients = clients.unwrap_or_default();
     clients.sessions.retain(|session| !session.dropped);
     clients.operations.retain(|operation| !operation.dropped);
@@ -60,34 +68,46 @@ fn clients(app: &OpenApp) -> Result<Clients> {
 }
 
 pub fn sessions(app: &OpenApp, query: &Query) -> Reply {
-    let sessions = page(clients(app)?.sessions, query)?;
+    let sessions = page(clients(app, Server::Connect)?.sessions, query)?;
     json(&sessions.into_iter().map(session_view).collect::<Vec<_>>())
 }
 
 /// Two users can have a session with the same ID, so the request must name the user.
 pub fn session(app: &OpenApp, id: &str, query: &Query) -> Reply {
     let user = query.first("userId").ok_or_else(|| bad_request("userId is required."))?;
-    // There may be none at the end, but not too few or too many.
-    let padded = !user.contains('=') || user.len() % 4 == 0;
-    let user = BASE64.decode(user).ok().filter(|_| padded);
-    let user = user.ok_or_else(|| bad_request("userId must be a base64url-encoded string."))?;
-    let user = String::from_utf8_lossy(&user);
-    let mut sessions = clients(app)?.sessions.into_iter();
+    let user = decode_user(user)
+        .ok_or_else(|| bad_request("userId must be a base64url-encoded string."))?;
+    let mut sessions = clients(app, Server::Connect)?.sessions.into_iter();
     let session = sessions.find(|session| session.id == id && session.user == user);
     json(&session_view(session.ok_or_else(|| not_found(format!("unknown session id: {id}")))?))
 }
 
 pub fn operations(app: &OpenApp, query: &Query) -> Reply {
-    json(&operation_views(app, page(clients(app)?.operations, query)?)?)
+    json(&operation_views(app, page(clients(app, Server::Connect)?.operations, query)?)?)
 }
 
 pub fn operation(app: &OpenApp, query: &Query) -> Reply {
     let tag = query.given("jobTag").ok_or_else(|| bad_request("jobTag is required."))?;
-    let operation = clients(app)?.operations.into_iter().find(|operation| operation.key == tag);
+    let operation = clients(app, Server::Connect)?
+        .operations
+        .into_iter()
+        .find(|operation| operation.key == tag);
     let operation = operation.ok_or_else(|| not_found(format!("unknown jobTag: {tag}")))?;
     json(&operation_views(app, vec![operation])?.pop())
 }
 
+/// A user's name as it is in addresses.
+pub fn encode_user(user: &str) -> String {
+    URL_SAFE_NO_PAD.encode(user)
+}
+
+pub fn decode_user(text: &str) -> Option<String> {
+    // There may be no `=` at the end, but not too few or too many.
+    let padded = !text.contains('=') || text.len().is_multiple_of(4);
+    let user = BASE64.decode(text).ok().filter(|_| padded)?;
+    Some(String::from_utf8_lossy(&user).into_owned())
+}
+
 fn page<T>(all: Vec<T>, query: &Query) -> Result<Vec<T>, Failure> {
     let offset = query.number::<i32>("offset")?.unwrap_or(0).max(0) as usize;
     Ok(match query.number::<i32>("length")?.unwrap_or(-1) {
@@ -97,7 +117,7 @@ fn page<T>(all: Vec<T>, query: &Query) -> Result<Vec<T>, Failure> {
 }
 
 /// Until now for something that has not ended.
-fn time_between(start: i64, end: i64) -> i64 {
+pub fn time_between(start: i64, end: i64) -> i64 {
     (if end == 0 { crate::now() } else { end }) - start
 }
 
@@ -115,7 +135,7 @@ fn session_view(session: ClientSession) -> SessionView {
 fn operation_views(app: &OpenApp, operations: Vec<ClientOperation>) -> Result<Vec<OperationView>> {
     let ids: Vec<_> = operations.iter().map(|operation| operation.texts).collect();
     let mut views: Vec<_> = operations.into_iter().map(operation_view).collect();
-    app.reader.shared(BlockKind::ClientTexts, &ids, |at, texts: ClientTexts| {
+    texts(app, &ids, |at, texts| {
         let view = &mut views[at];
         view.statement = texts.statement;
         if !view.only_statement {
@@ -126,6 +146,15 @@ fn operation_views(app: &OpenApp, operations: Vec<ClientOperation>) -> Result<Ve
     Ok(views)
 }
 
+/// Calls `each` with the position of the ID and its texts.
+pub fn texts(
+    app: &OpenApp,
+    ids: &[i64],
+    mut each: impl FnMut(usize, ClientTexts) -> Result<()>,
+) -> Result<()> {
+    app.reader.shared(BlockKind::ClientTexts, ids, &mut each)
+}
+
 /// Without its texts.
 fn operation_view(mut operation: ClientOperation) -> OperationView {
     operation.jobs.sort_unstable();
```

- [ ] **Step 4: Let a page fill only the rows it shows**

`crates/web/src/table.rs`:

```diff
--- a/crates/web/src/table.rs
+++ b/crates/web/src/table.rs
@@ -49,16 +49,18 @@ struct Choice {
 
 impl Choice {
     fn read(request: &Request, tag: &str, default_sort: &str) -> Result<Self> {
-        let sort = match request.param(&format!("{tag}.sort")) {
-            Some(sort) => decode(sort)?,
-            None => default_sort.to_owned(),
-        };
+        let sort = sort_column(request, tag)?.unwrap_or_else(|| default_sort.to_owned());
         let descending = request.flag(&format!("{tag}.desc"))?.unwrap_or(sort == default_sort);
         let page_size = request.number(&format!("{tag}.pageSize"), 100)?;
         Ok(Self { sort, descending, page_size })
     }
 }
 
+/// The column that the request sorts by.
+pub fn sort_column(request: &Request, tag: &str) -> Result<Option<String>> {
+    request.param(&format!("{tag}.sort")).map(decode).transpose()
+}
+
 /// The page to show. Spark reads it before anything else, even for a table without rows.
 pub fn page_number(request: &Request, tag: &str) -> Result<i32> {
     request.number(&format!("{tag}.page"), 1)
@@ -69,8 +71,21 @@ impl<T> Table<'_, T> {
         &self,
         request: &Request,
         page: i32,
-        mut rows: Vec<T>,
+        rows: Vec<T>,
         row: impl Fn(&T) -> Markup,
+    ) -> Result<Markup> {
+        self.show_some(request, page, rows, |shown| {
+            Ok(html! { @for item in shown { (row(item)) } })
+        })
+    }
+
+    /// `body` gets only the rows of the page, for rows that take work to show.
+    pub fn show_some(
+        &self,
+        request: &Request,
+        page: i32,
+        mut rows: Vec<T>,
+        body: impl FnOnce(&mut [T]) -> Result<Markup>,
     ) -> Result<Markup> {
         let choice = Choice::read(request, self.tag, self.default_sort)?;
         let column = self.columns.iter().find(|column| column.name == choice.sort);
@@ -88,7 +103,8 @@ impl<T> Table<'_, T> {
         let page = if page <= 0 { 1 } else { page.min(pages) };
         let start = page.wrapping_sub(1).wrapping_mul(size).max(0) as usize;
         let end = count.min(page.wrapping_mul(size)).max(0) as usize;
-        let shown = rows.get(start..end).unwrap_or_default();
+        let shown = rows.get_mut(start..end).unwrap_or_default();
+        let body = body(shown)?;
 
         let desc = choice.descending;
         let sort = format!("{0}.sort={1}&{0}.desc={desc}", self.tag, encode_url(&choice.sort));
@@ -117,7 +133,7 @@ impl<T> Table<'_, T> {
                 (navigation.show(&format!("{}-top", self.id), &hidden))
                 table #(self.id) class=(self.class) {
                     thead { tr { @for column in &self.columns { (self.header(column, &choice)) } } }
-                    tbody { @for item in shown { (row(item)) } }
+                    tbody { (body) }
                 }
                 (navigation.show(&format!("{}-bottom", self.id), &hidden))
             }
```

- [ ] **Step 5: Build the pages**

`crates/web/src/pages/clients.rs` (new):

```rust
//! The sessions of Spark Connect and of the JDBC/ODBC server, and what they ran. Spark has two
//! copies of these pages, which differ in some columns and words.
use crate::app::{AppPage, Tab};
use crate::layout::{Needs, app_page, error_cell, folding};
use crate::request::{Result, bad};
use crate::table::{Column, Table, or_message, page_number, sort_column};
use crate::text::{encode_url, java_order, long_duration, text};
use maud::{Markup, html};
use shs_api::connect::{self, Server, clients, decode_user, encode_user, time_between};
use shs_format::proto::{ClientOperation, ClientSession, ClientTexts};
use std::cmp::Ordering;

const CLASS: &str =
    "table table-bordered table-sm table-striped table-head-clickable table-cell-width-limited";
const COMPLAINTS: [&str; 2] = ["Unknown column"; 2];
/// In Spark's order, which the tables sort by.
const STATES: [&str; 8] =
    ["STARTED", "COMPILED", "READY", "CANCELED", "TIMEDOUT", "FAILED", "FINISHED", "CLOSED"];

fn server(page: &AppPage) -> Server {
    if page.tab == Tab::Thrift { Server::Thrift } else { Server::Connect }
}

/// All sessions and operations.
pub fn show(page: &AppPage) -> Result<Markup> {
    let server = server(page);
    let clients = clients(page.app, server)?;
    let online = clients.sessions.iter().filter(|session| session.finish_time == 0).count();
    let running = clients.operations.iter().filter(|one| is_active(one, server)).count();
    let (title, what, operations) = match server {
        Server::Connect => ("Spark Connect", "Request(s)", "Request Statistics"),
        Server::Thrift => ("JDBC/ODBC Server", "SQL statement(s)", "SQL Statistics"),
    };
    let counted = |name: &str, count: usize| html! { (name) " (" (count) ")" };
    let session_title = counted("Session Statistics", clients.sessions.len());
    let operation_title = counted(operations, clients.operations.len());
    let content = html! {
        (facts(page, None))
        br;
        h4 { (online) " session(s) are online, running " (running) " " (what) }
        (section("sessionstat", session_title, sessions(page, clients.sessions)?))
        (section(
            "sqlstat",
            operation_title,
            self::operations(page, "sqlstat", clients.operations)?,
        ))
    };
    Ok(app_page(page, title, Needs::default(), content))
}

/// One session.
pub fn session(page: &AppPage) -> Result<Markup> {
    let server = server(page);
    let id = page.request.required("id")?;
    let user = match server {
        Server::Connect => {
            let user = page.request.param("userId");
            let user = user.ok_or_else(|| bad("requirement failed: Missing userId parameter"))?;
            Some(
                decode_user(user)
                    .ok_or_else(|| bad("userId must be a base64url-encoded string."))?,
            )
        }
        Server::Thrift => None,
    };
    let all = clients(page.app, server)?;
    let is_wanted =
        |one: &ClientSession| one.id == id && user.as_ref().is_none_or(|user| *user == one.user);
    let session = all.sessions.iter().find(|session| is_wanted(session));
    let mut own = all.operations;
    own.retain(|one| one.session_id == id && user.as_ref().is_none_or(|user| *user == one.user));
    let (title, name) = match server {
        Server::Connect => ("Spark Connect Session", "Request Statistics"),
        Server::Thrift => ("JDBC/ODBC Session", "SQL Statistics"),
    };
    let content = match (session, server) {
        (None, Server::Connect) => {
            html! { div { "No information to display for session " (text(id)) } }
        }
        (None, Server::Thrift) => {
            return Err(bad(format!("requirement failed: Invalid sessionID[{id}]")));
        }
        (Some(session), _) => {
            let created = page.request.date(session.start_time);
            let user = text(&session.user);
            html! {
                (facts(page, (server == Server::Connect).then_some(id)))
                br;
                h4 { @match server {
                    Server::Connect => {
                        "User " (user) " , Session created at " (created) " , Total run "
                        (session.operations) " Request(s)"
                    }
                    Server::Thrift => {
                        "User " (user) ", IP " (text(&session.ip)) ", Session created at "
                        (created) ", Total run " (session.operations) " SQL"
                    }
                } }
                (section("sqlsessionstat", html! { (name) }, operations(page, "sqlsessionstat", own)?))
            }
        }
    };
    Ok(app_page(page, title, Needs::default(), content))
}

fn facts(page: &AppPage, session: Option<&str>) -> Markup {
    let start = page.app.info.start_time;
    html! {
        ul.list-unstyled {
            @if let Some(session) = session { li { strong { "Session ID: " } " " (text(session)) } }
            li { strong { "Started at: " } " " (page.request.date(start)) }
            li { strong { "Time since start: " } (long_duration(shs_api::now() - start)) }
        }
    }
}

fn section(tag: &str, title: Markup, table: Option<Markup>) -> Markup {
    let table = table.unwrap_or_else(|| html! { "No statistics have been generated yet." });
    let name = format!("collapse-aggregated-{tag}");
    folding(Some(tag), &format!("aggregated-{tag}"), &name, title, table)
}

fn is_active(operation: &ClientOperation, server: Server) -> bool {
    let state = operation.state.as_str();
    match server {
        Server::Connect => ["STARTED", "COMPILED", "READY"].contains(&state),
        // Until it is closed, as it still holds its results.
        Server::Thrift => !["FAILED", "CANCELED", "TIMEDOUT", "CLOSED"].contains(&state),
    }
}

fn duration(ms: i64) -> Markup {
    text(&long_duration(ms))
}

/// The time of an event, which may not have come yet.
fn date(page: &AppPage, ms: i64) -> Markup {
    html! { @if ms > 0 { (page.request.date(ms)) } }
}

fn session_link(page: &AppPage, id: &str, user: &str) -> Markup {
    let path = format!("/{}/session/?id=", page.tab.path());
    let link = page.link(&match server(page) {
        Server::Connect => format!("{path}{}&userId={}", encode_url(id), encode_user(user)),
        Server::Thrift => format!("{path}{id}"),
    });
    html! { a href=(text(&link)) { (text(id)) } }
}

struct Session {
    session: ClientSession,
    duration: i64,
}

/// `None` without any rows. Spark doesn't read the parameters of the table then.
fn sessions(page: &AppPage, sessions: Vec<ClientSession>) -> Result<Option<Markup>> {
    if sessions.is_empty() {
        return Ok(None);
    }
    let server = server(page);
    let rows = sessions.into_iter().map(|session| {
        let duration = time_between(session.start_time, session.finish_time);
        Session { session, duration }
    });
    let mut columns = vec![Column::<Session>::new(
        "User",
        "",
        Some(|a, b| java_order(&a.session.user, &b.session.user)),
    )];
    if server == Server::Thrift {
        columns.push(Column::new("IP", "", Some(|a, b| java_order(&a.session.ip, &b.session.ip))));
    }
    columns.extend([
        Column::<Session>::new(
            "Session ID",
            "",
            Some(|a, b| java_order(&a.session.id, &b.session.id)),
        ),
        Column::new("Start Time", "", Some(|a, b| a.session.start_time.cmp(&b.session.start_time))),
        Column::new(
            "Finish Time",
            "",
            Some(|a, b| a.session.finish_time.cmp(&b.session.finish_time)),
        ),
        Column::new(
            "Duration",
            "Elapsed time since session start, or until closed if the session was closed",
            Some(|a, b| a.duration.cmp(&b.duration)),
        ),
        Column::new(
            "Total Execute",
            "Number of operations submitted in this session",
            Some(|a, b| a.session.operations.cmp(&b.session.operations)),
        ),
    ]);
    if server == Server::Connect {
        let help = "Current cached ML model usage for an active Spark Connect session";
        columns.push(Column::new("ML Cache", help, None));
    }
    let row = |Session { session, duration }: &Session| {
        html! {
            tr {
                td { (text(&session.user)) }
                @if server == Server::Thrift { td { (text(&session.ip)) } }
                td { (session_link(page, &session.id, &session.user)) }
                td { (page.request.date(session.start_time)) }
                td { (date(page, session.finish_time)) }
                td { (self::duration(*duration)) }
                td { (session.operations) }
                // Only a running application knows it.
                @if server == Server::Connect { td { span { "N/A" } } }
            }
        }
    };
    let tag = "sessionstat";
    let number = page_number(page.request, tag)?;
    let table = table(page, tag, "", columns).show(page.request, number, rows.collect(), row);
    or_message("job", table).map(Some)
}

fn table<'a, T>(
    page: &AppPage,
    tag: &'a str,
    own: &str,
    columns: Vec<Column<'a, T>>,
) -> Table<'a, T> {
    let path = page.link(&format!("/{}/{own}", page.tab.path()));
    Table {
        tag,
        id: tag,
        class: CLASS,
        columns,
        default_sort: "Start Time",
        complaints: COMPLAINTS,
        path: format!("{path}?{}", page.request.other_tables(tag)),
        anchor: tag,
        header_anchor: tag,
    }
}

struct Operation {
    operation: ClientOperation,
    /// IDs as texts, which Spark sorts as such.
    jobs: Vec<String>,
    queries: Vec<String>,
    /// From start to finish, and to the closing.
    times: [i64; 2],
    /// Read when a page or an order needs them.
    texts: Option<ClientTexts>,
}

impl Operation {
    fn new(mut operation: ClientOperation) -> Self {
        fn sorted(ids: impl Iterator<Item = String>) -> Vec<String> {
            let mut ids: Vec<_> = ids.collect();
            ids.sort_unstable();
            ids
        }
        operation.tags.sort_unstable_by(|a, b| java_order(a, b));
        let time = |end| time_between(operation.start_time, end);
        Self {
            jobs: sorted(operation.jobs.iter().map(i32::to_string)),
            queries: sorted(operation.queries.iter().map(i64::to_string)),
            times: [time(operation.finish_time), time(operation.close_time)],
            texts: None,
            operation,
        }
    }

    fn statement(&self) -> &str {
        self.texts.as_ref().map_or("", |texts| &texts.statement)
    }

    /// Its error, or else its plan.
    fn detail(&self) -> &str {
        match &self.texts {
            Some(texts) if !self.operation.only_statement => {
                if texts.error.is_empty() {
                    &texts.plan
                } else {
                    &texts.error
                }
            }
            _ => "",
        }
    }

    fn state_position(&self) -> Option<usize> {
        STATES.iter().position(|state| *state == self.operation.state)
    }
}

fn add_texts(page: &AppPage, rows: &mut [Operation]) -> Result<()> {
    let mut rows: Vec<_> = rows.iter_mut().filter(|row| row.texts.is_none()).collect();
    let ids: Vec<_> = rows.iter().map(|row| row.operation.texts).collect();
    Ok(connect::texts(page.app, &ids, |at, texts| {
        rows[at].texts = Some(texts);
        Ok(())
    })?)
}

type Order = fn(&Operation, &Operation) -> Ordering;

fn operations(
    page: &AppPage,
    tag: &str,
    operations: Vec<ClientOperation>,
) -> Result<Option<Markup>> {
    if operations.is_empty() {
        return Ok(None);
    }
    let number = page_number(page.request, tag)?;
    let mut rows: Vec<_> = operations.into_iter().map(Operation::new).collect();
    if let Ok(Some("Statement" | "Detail")) =
        sort_column(page.request, tag).as_ref().map(Option::as_deref)
    {
        add_texts(page, &mut rows)?;
    }
    let of_session = tag == "sqlsessionstat";
    let columns = operation_columns(server(page), of_session);
    let table = table(page, tag, if of_session { "session/" } else { "" }, columns);
    let table = table.show_some(page.request, number, rows, |shown| {
        add_texts(page, shown)?;
        Ok(html! { @for row in shown { (operation_row(page, row, of_session)) } })
    });
    or_message("job", table).map(Some)
}

fn operation_columns(server: Server, of_session: bool) -> Vec<Column<'static, Operation>> {
    let plain = |name, order: Order| Column::new(name, "", Some(order));
    let mut columns = vec![plain("User", |a, b| java_order(&a.operation.user, &b.operation.user))];
    let by_job: Order = |a, b| a.jobs.first().cmp(&b.jobs.first());
    match server {
        Server::Connect => {
            columns.push(plain("Job ID", by_job));
            columns.push(plain("SQL Query ID", |a, b| a.queries.first().cmp(&b.queries.first())));
            if !of_session {
                columns.push(plain("Session ID", |a, b| {
                    java_order(&a.operation.session_id, &b.operation.session_id)
                }));
            }
        }
        Server::Thrift => {
            columns.push(plain("JobID", by_job));
            columns
                .push(plain("GroupID", |a, b| java_order(&a.operation.group, &b.operation.group)));
        }
    }
    let time = |name, tooltip, order: Order| Column::new(name, tooltip, Some(order));
    columns.extend([
        plain("Start Time", |a, b| a.operation.start_time.cmp(&b.operation.start_time)),
        time("Finish Time", "Execution finish time, before fetching the results", |a, b| {
            a.operation.finish_time.cmp(&b.operation.finish_time)
        }),
        time("Close Time", "Operation close time after fetching the results", |a, b| {
            a.operation.close_time.cmp(&b.operation.close_time)
        }),
        time("Execution Time", "Difference between start time and finish time", |a, b| {
            a.times[0].cmp(&b.times[0])
        }),
        time("Duration", "Difference between start time and close time", |a, b| {
            a.times[1].cmp(&b.times[1])
        }),
        plain("Statement", |a, b| java_order(a.statement(), b.statement())),
        plain("State", |a, b| a.state_position().cmp(&b.state_position())),
    ]);
    if server == Server::Connect {
        columns.extend([
            plain("Operation ID", |a, b| java_order(&a.operation.id, &b.operation.id)),
            plain("Job Tag", |a, b| java_order(&a.operation.key, &b.operation.key)),
            plain("Spark Session Tags", |a, b| {
                match (a.operation.tags.first(), b.operation.tags.first()) {
                    (Some(a), Some(b)) => java_order(a, b),
                    (a, b) => a.is_some().cmp(&b.is_some()),
                }
            }),
        ]);
    }
    columns.push(plain("Detail", |a, b| java_order(a.detail(), b.detail())));
    columns
}

fn operation_row(page: &AppPage, row: &Operation, of_session: bool) -> Markup {
    let one = &row.operation;
    let server = server(page);
    let links = |ids: &[String], path: &str| {
        let link = |id| page.link(&format!("{path}?id={id}"));
        html! { @for id in ids { a href=(link(id)) { "[" (id) "]" } } }
    };
    let state = match server {
        Server::Connect if is_active(one, server) => "RUNNING",
        _ => &one.state,
    };
    html! {
        tr {
            td { (text(&one.user)) }
            td { (links(&row.jobs, "/jobs/job/")) }
            @match server {
                Server::Connect => {
                    td { (links(&row.queries, "/SQL/execution/")) }
                    @if !of_session { td { (session_link(page, &one.session_id, &one.user)) } }
                }
                Server::Thrift => td { (text(&one.group)) },
            }
            td { (page.request.date(one.start_time)) }
            td { (date(page, one.finish_time)) }
            td { (date(page, one.close_time)) }
            td { (duration(row.times[0])) }
            td { (duration(row.times[1])) }
            td { span.description-input { (text(row.statement())) } }
            td { (state) }
            @if server == Server::Connect {
                td { (text(&one.id)) }
                td { (text(&one.key)) }
                td { (text(&one.tags.join(", "))) }
            }
            (error_cell(row.detail()))
        }
    }
}
```

`crates/web/src/pages.rs`:

```diff
--- a/crates/web/src/pages.rs
+++ b/crates/web/src/pages.rs
@@ -1,4 +1,5 @@
 //! One module for each tab, after Spark's page classes.
+pub mod clients;
 pub mod environment;
 pub mod executors;
 pub mod home;
```

`crates/web/src/lib.rs`:

```diff
--- a/crates/web/src/lib.rs
+++ b/crates/web/src/lib.rs
@@ -18,10 +18,10 @@ mod timeline;
 
 use app::{AppPage, Tab, app_path};
 use include_dir::{Dir, include_dir};
-use maud::{Markup, html};
+use maud::Markup;
 use pages::{
-    environment, executors, home, job, jobs, query, sql, stage, stages, statistics, storage,
-    streaming,
+    clients, environment, executors, home, job, jobs, query, sql, stage, stages, statistics,
+    storage, streaming,
 };
 use percent_encoding::percent_decode_str;
 use request::{Problem, Request, Result};
@@ -167,10 +167,10 @@ fn show(page: &AppPage, tab: Tab, name: &str) -> Result<Markup> {
         (Tab::Sql, "") => Ok(sql::show(page)),
         (Tab::Streaming, "statistics") => statistics::show(page),
         (Tab::Streaming, "") => streaming::show(page),
-        _ => {
-            let content = html! { p { "This server does not have this page yet." } };
-            Ok(layout::app_page(page, tab.name(), layout::Needs::default(), content))
-        }
+        (Tab::Connect | Tab::Thrift, "session") => clients::session(page),
+        (Tab::Connect | Tab::Thrift, "") => clients::show(page),
+        // `Tab::pages` has no other names.
+        _ => Err(request::bad(format!("Unknown page: {name}"))),
     }
 }
 
```

- [ ] **Step 6: Run the tests**

Run: `cargo test --workspace`
Expected: PASS, 187 tests

- [ ] **Step 7: Commit**

```bash
git add -A && git commit -m "feat(web): show the clients of Spark Connect and JDBC/ODBC"
```

### Task 5: Compare everything, and write it down

**Files:**
- Modify: `README.md`

**Interfaces:**
- Consumes: the finished server.
- Produces: the results of the comparisons.

- [ ] **Step 1: Compare the HTML of all logs in the repository**

Start both servers as in "How to compare with Spark", and run `tools/compare_pages.py` with 12 pages of each kind for each application, a few at a time. Then do the same with both servers on these settings:

```
spark.ui.retainedJobs 12
spark.ui.retainedStages 12
spark.sql.ui.retainedExecutions 9
spark.sql.streaming.ui.retainedProgressUpdates 7
spark.sql.streaming.ui.enabledCustomMetricList stateOnCurrentVersionSizeBytes,loadedMapCacheHitCount
spark.sql.connect.ui.retainedSessions 2
spark.sql.connect.ui.retainedStatements 5
spark.sql.thriftserver.ui.retainedSessions 2
spark.sql.thriftserver.ui.retainedStatements 6
spark.ui.groupSQLSubExecutionEnabled false
```

Expected: only differences from the lists in this plan and in plan 4.

- [ ] **Step 2: Compare in the browser**

Run `tools/compare_browser.js` with 4 pages of each kind for `local-1798141814918`, `local-1798142190548`, `local-1798142229696`, `local-1642039451826`, `app-20200706201101-0003`, `local-thrift` and `app-odd`.
Expected: "0 pages differ", except for the SQL lists of `local-thrift` and `app-odd`. For the first Spark's REST API fails, and for the second it does so when searching.

- [ ] **Step 3: Compare the REST API**

Run `tools/compare_api.py` on the same servers.
Expected: "0 with differences" for the logs of plans 2 and 3. `app-odd` can add the search on its SQL list.

- [ ] **Step 4: Write down what is new**

`README.md`:

````diff
--- a/README.md
+++ b/README.md
@@ -2,10 +2,10 @@
 
 The goal is a fast history server for Apache Spark, written in Rust. It will convert each event log once into a small indexed file, then serve Spark's UI from that file without replaying the log.
 
-Most of the UI works: the list of applications and the pages for jobs, stages, storage, the environment and executors. The pages for SQL, Structured Streaming, Spark Connect and JDBC/ODBC are not there yet. These parts work, for event logs on local disk in every compression that Spark has:
+The whole UI works: the list of applications, and the pages for jobs, stages, storage, the environment, executors, SQL queries, Structured Streaming, Spark Connect and JDBC/ODBC. These parts work, for event logs on local disk in every compression that Spark has:
 
 - converting an event log, also one that was cut off when its job died
-- serving those pages, with the same content as in Spark's history server
+- serving these pages, with the same content as in Spark's history server
 - serving Spark's REST API at `/api/v1`, with the same answers as Spark's history server
 
 ```bash
@@ -22,6 +22,8 @@ Spark shows only the newest jobs, stages, tasks and queries. We keep every row i
 - `spark.redaction.regex`, which hides secret settings
 - `spark.history.custom.executor.log.url`, which leads to the logs of executors
 - `spark.ui.proxyBase`, the path under which a proxy shows this server
+- `spark.ui.groupSQLSubExecutionEnabled`, which shows SQL queries below the one that started them
+- `spark.sql.streaming.ui.retainedProgressUpdates` and `spark.sql.streaming.ui.enabledCustomMetricList`, for the charts of streaming queries
 
 The limits count when a log is converted. To use new ones for old jobs, delete the folder for history files and start again.
 
@@ -31,7 +33,7 @@ Three tools compare this server with a running Spark history server that reads t
 
 - `tools/compare_api.py` compares the REST API
 - `tools/compare_pages.py` follows every link and compares the HTML
-- `tools/compare_browser.js` opens pages in Chromium, sorts and searches the tables, opens the graphs and timelines, and compares what is on the screen
+- `tools/compare_browser.js` opens pages in Chromium, sorts and searches the tables, opens the graphs, plans and timelines, and compares what is on the screen
 
 - [Design](docs/superpowers/specs/2026-12-23-fast-spark-history-server-design.md)
 - [Plan 1: file format and speed test](docs/superpowers/plans/2026-12-24-history-file-format-and-speed-test.md)
````

- [ ] **Step 5: Run the tests**

Run: `cargo test --workspace`
Expected: PASS, 187 tests

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "docs: say that all pages of an application are there"
```
