# More replay rules

Two event logs with what Spark's own sample logs lack, and what a Spark 4.3.0 history server answers for them.

- `logs/app-rules.zstd` comes from `tools/rules_log.py`, which runs small jobs with cached and dropped RDDs, failed, killed and speculative tasks, and excluded and released executors. The machine's own settings and paths were taken out. So were the events for removed broadcast blocks, because Spark 4.3 and 4.4 count those differently.
- `logs/app-order` comes from `tools/order_log.py`. Its lists show the order of Scala's hash tables.
- `answers.jsonl` comes from `tools/record_api.py`, one request per line.
