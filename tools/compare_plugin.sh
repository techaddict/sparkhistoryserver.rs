#!/usr/bin/env bash
# Runs a job with our plugin and with Spark's event log, on each Spark given. Then compares the
# history file from the plugin with the one that is converted from the event log.
# Usage: tools/compare_plugin.sh JAR SPARK_HOME...
# Needs `cargo build --release`, and Python with selectolax. A Spark from PyPI also needs PYTHONPATH
# with its own `pyspark` and `py4j`.
# To write on S3 or HDFS, set WRITTEN to an empty folder there, and HADOOP_CONF_DIR for how to reach it.
# For S3, JAR can be a list with commas that also has hadoop-aws and the AWS bundle for that Spark.
set -euo pipefail
jar=$1
shift
tools=$(realpath "$(dirname "$0")")
shs=${CARGO_TARGET_DIR:-$tools/../target}/release/shs
python=${PYTHON:-python3}
work=$(mktemp -d)
mkdir "$work"/{logs,written,none}
written=${WRITTEN:-$work/written}
trap 'kill $(jobs -p) 2>/dev/null || true; wait; rm -rf "$work"' EXIT

for home in "$@"; do
  SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=python3 SPARK_HOME=$home "$home/bin/spark-submit" \
    --master 'local[2]' --jars "$jar" \
    --conf spark.plugins=org.apache.spark.fasthistory.FastHistoryPlugin \
    --conf spark.fasthistory.dir="$written" --conf spark.fasthistory.saveSeconds=1 \
    --conf spark.eventLog.enabled=true --conf spark.eventLog.dir="$work/logs" \
    --conf spark.ui.enabled=false "$tools/plugin_job.py" > "$work/out.txt" 2>&1 ||
    { tail -20 "$work/out.txt"; exit 1; }
  grep "history file" "$work/out.txt" | tail -1
done

port=${PORT:-18401}
urls=("http://127.0.0.1:$port" "http://127.0.0.1:$((port + 1))")
echo "spark.fasthistory.dir $written" > "$work/written.conf"
"$shs" serve "$work/logs" "$work/converted" "127.0.0.1:$port" &
"$shs" --properties-file "$work/written.conf" serve "$work/none" "$work/unused" "127.0.0.1:$((port + 1))" &
sleep 3
# These differ: when the log was last changed, how long a task ran that never ended, the folder of the
# logs, and the download of the log.
"$python" "$tools/compare_api.py" "${urls[@]}" | tail -1 || true
for app in "$work"/logs/*; do
  "$python" "$tools/compare_pages.py" "${urls[@]}" 5 "${app##*/eventlog_v2_}" || true
done
