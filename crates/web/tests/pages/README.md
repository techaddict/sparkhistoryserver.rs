# Saved pages

Pages as this server writes them, with one tag per line. `tests/pages.rs` and `tests/query_pages.rs` compare new pages with these.

`tools/compare_pages.py` and `tools/compare_browser.js` found these pages equal to those of Spark's history server at commit `972cdf7a`, apart from white space and the differences that plans 4 and 5 list. If a page has to change, run both tools again first. Then save the new pages:

```bash
SAVE_PAGES=1 cargo test -p shs-web --test pages --test query_pages
```

- `app-rules` comes from `crates/api/tests/rules/logs`.
- `logs/graphs.zstd` holds `local-dag2`: a small PySpark job with unions, a join and barrier tasks, job descriptions with HTML in them, and a scheduler pool. A script then gave its RDDs random names, scopes inside other scopes, storage levels and output levels, so that the graphs have everything that Spark can draw. `graphs.html` shows it with `spark.ui.dagGraph.retainedRootRDDs` at 2.
- `local-1798…` and `local-thrift` come from `crates/api/tests/live/logs`.
- `logs/odd.zstd` holds `app-odd`, which a script wrote: SQL queries with nested parts and random metrics, streaming queries with rates that are not numbers and custom metrics, and clients of both servers. Its names have quotes, HTML, spaces and emoji in them.
