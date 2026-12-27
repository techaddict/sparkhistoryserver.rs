# Saved pages

The pages of two applications, as this server writes them, with one tag per line. `tests/pages.rs` compares new pages with these.

`tools/compare_pages.py` and `tools/compare_browser.js` found these pages equal to those of Spark's history server at commit `972cdf7a`, apart from white space and the differences that plan 4 lists. If a page has to change, run both tools again first. Then save the new pages:

```bash
SAVE_PAGES=1 cargo test -p shs-web --test pages
```

- `app-rules` comes from `crates/api/tests/rules/logs`.
- `logs/graphs.zstd` holds `local-dag2`: a small PySpark job with unions, a join and barrier tasks, job descriptions with HTML in them, and a scheduler pool. A script then gave its RDDs random names, scopes inside other scopes, storage levels and output levels, so that the graphs have everything that Spark can draw. `graphs.html` shows it with `spark.ui.dagGraph.retainedRootRDDs` at 2.
