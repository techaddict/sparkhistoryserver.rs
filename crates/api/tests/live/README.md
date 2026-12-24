# What Spark 4.4 makes of these logs

`logs` has seven small event logs. All but `local-thrift` come from jobs on PySpark 4.3.

| Log | What it has |
| --- | --- |
| `local-1798141814918.zstd` | SQL queries: joins, subqueries, caching, writes, failures, and queries that run at the same time |
| `local-1798142190548.zstd` | Structured Streaming, scheduler pools, and RDD jobs with their stage graphs |
| `local-1798142229696.zstd` | Spark Connect |
| `local-1798143138990.lz4`, `local-1798143153153.lzf`, `local-1798143169436.snappy` | one small query in each of the other compressions, written by Spark's own code |
| `local-thrift` | the Thrift server's sessions and operations, and blocks of a stream. Written by hand |

The machine's own settings and paths were taken out. The Spark Connect log got one more event, which closes its last session.

The answers come from a Spark history server built from branch-4.4 at `972cdf7a`:

- `answers.jsonl` comes from `tools/record_api.py SPARK_URL APP_ID answers.jsonl more`, for each application but `local-thrift`. Spark does not list that one, because it is dated 1970.
- `answers-limited.jsonl` is the same with the settings in `limits.conf`.
- `stored` has what Spark stores but its REST API does not show. It comes from `tools/record_stored.py SPARK_HOME LOG stored/APP_ID.json`, or `stored/APP_ID-limited.json` with `limits.conf` as the last argument.
