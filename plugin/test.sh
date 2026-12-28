#!/usr/bin/env bash
# Checks with real Spark that a job ends well and in time, whatever happens to its history file.
# Usage: plugin/test.sh JAR SPARK_HOME...
# For Spark from the package `pyspark`, set PYTHONPATH as usual.
# To test other storage too, set STORAGE to a folder that exists there, and STORAGE_SETTINGS to what Spark
# needs for it, such as "spark.hadoop.fs.s3a.endpoint=...". For S3, STORAGE_JARS is the paths of hadoop-aws
# and the SDK of AWS that it needs, with a comma between them.
set -euo pipefail
jar=$(realpath "$1")${STORAGE_JARS:+,$STORAGE_JARS}
shift
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failed=0
cd "$work" # Spark makes a folder where it starts

# The events of so many tasks don't fit in the pipe to the program.
cat > "$work/job.py" <<'END'
import os, time
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
name, conf = spark.sparkContext.applicationId, spark.sparkContext._jsc.hadoopConfiguration()
folder = spark.conf.get("spark.fasthistory.dir")
print("counted", spark.range(0, 2000, 1, 2000).count())
if "CLOSE_ALL" in os.environ:
    spark._jvm.org.apache.hadoop.fs.FileSystem.closeAll()
start = time.time()
spark.stop()
print("stopped after", int(time.time() - start))
if folder == os.environ.get("STORAGE"):
    path = spark._jvm.org.apache.hadoop.fs.Path(folder, name)
    files = path.getFileSystem(conf).listStatus(path)
    print("files", *(file.getPath().getName() for file in files))
END
cat > "$work/exit.py" <<'END'
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
spark.range(0, 20, 1, 20).count()
spark._jvm.System.exit(7)
END
cat > "$work/kill.py" <<'END'
import os
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
spark.range(0, 20, 1, 20).count()
os.kill(spark._jvm.ProcessHandle.current().pid(), 9)
END
program() {
  printf '#!/bin/sh\n%s\n' "$2" > "$work/$1"
  chmod +x "$work/$1"
}
program ends 'echo "no room" >&2; exit 3'
program halts 'exec sleep 40'
# To kill the next one leaves its child, which keeps the pipe open. So does a program that waits for a
# disk that doesn't answer.
program stays 'exec 3<&0; sleep 40 <&3 & wait'
program hangs 'exec sleep 90'
program busy 'echo "it runs" >&2; exit 3'
program badtext 'printf "\\377\\n" >&2; echo "after it" >&2; cat > /dev/null; exit 3'

# check NAME MESSAGE [SETTING...]: the driver's log must have MESSAGE.
check() {
  local name=$1 message=$2 out=$work/$1.txt settings=()
  shift 2
  for setting in "$@"; do settings+=(--conf "$setting"); done
  mkdir "$work/files $name" "$work/tmp"
  local problem=
  SPARK_LOCAL_IP=127.0.0.1 SPARK_HOME=$home timeout 60 "$home/bin/spark-submit" --master 'local[2]' \
    --jars "$jar" --conf spark.plugins=org.apache.spark.fasthistory.FastHistoryPlugin \
    --conf spark.fasthistory.dir="$work/files $name" --conf spark.fasthistory.stopTimeout=4s \
    --driver-java-options "-Djava.io.tmpdir=$work/tmp" --conf spark.ui.enabled=false "${settings[@]}" "$work/job.py" 2> "$out" > "$work/result" ||
    problem="the job ended with $?"
  grep -q "^counted 2000$" "$work/result" || problem+=" no result"
  # 4 s for us, and 2 s for Spark.
  grep -q "^stopped after [0-6]$" "$work/result" || problem+=" too slow at the end"
  grep -qF "$message" "$out" || problem+=" no message '$message'"
  if [ "$message" = "Wrote the history file in" ]; then
    { grep "^files " "$work/result" || (cd "$work/files $name" && echo files "$(ls ./*)"); } 2> /dev/null |
      grep -q "^files app.shs$" || problem+=" not only app.shs"
  elif grep -q "Wrote the history file in" "$out"; then
    problem+=" says that it wrote the file"
  fi
  if [ -n "$problem" ]; then
    echo "FAIL $name: $problem"
    grep -i "history" "$out" | cut -c1-300 | tail -5 || true
    failed=1
  else
    echo "ok   $name"
  fi
  if compgen -G "$work/tmp/fast-history*" > /dev/null; then
    echo "FAIL $name: left a temporary folder"
    failed=1
  fi
  rm -r "$work/files $name" "$work/tmp"
}

# The driver ends without spark.stop(), with the default timeout. Spark's own event log must be whole.
check_exit() {
  local out=$work/exit.txt start=$SECONDS problem= status=0
  mkdir "$work/files" "$work/logs"
  SPARK_LOCAL_IP=127.0.0.1 SPARK_HOME=$home timeout 60 "$home/bin/spark-submit" --master 'local[2]' \
    --jars "$jar" --conf spark.plugins=org.apache.spark.fasthistory.FastHistoryPlugin \
    --conf spark.fasthistory.dir="$work/files" --conf spark.fasthistory.writer="$work/hangs" \
    --conf spark.eventLog.enabled=true --conf spark.eventLog.dir="$work/logs" \
    --conf spark.ui.enabled=false "$@" "$work/exit.py" > "$out" 2>&1 || status=$?
  [ $status = 7 ] || problem="the job ended with $status"
  grep -qF "is not complete, because it took longer than 15.0 s" "$out" || problem+=" no message"
  if [ -z "$(find "$work/logs" -type f)" ] || [ -n "$(find "$work/logs" -name '*.inprogress')" ]; then
    problem+=" the event log is not complete"
  fi
  if [ -n "$problem" ]; then
    echo "FAIL exit $*: $problem, after $((SECONDS - start)) s"
    failed=1
  else
    echo "ok   exit $*"
  fi
  rm -r "$work/files" "$work/logs"
}

# After `kill -9` of the driver, only our program can delete the temporary folder.
check_kill() {
  local out=$work/kill.txt
  mkdir "$work/tmp"
  # In a shell of its own, as this one would say that it was killed.
  (SPARK_LOCAL_IP=127.0.0.1 SPARK_HOME=$home timeout 60 "$home/bin/spark-submit" --master 'local[2]' \
    --jars "$jar" --conf spark.plugins=org.apache.spark.fasthistory.FastHistoryPlugin \
    --conf spark.fasthistory.dir=hdfs://127.0.0.1:1/a --driver-java-options "-Djava.io.tmpdir=$work/tmp" \
    --conf spark.ui.enabled=false "$work/kill.py" > "$out" 2>&1 || true) 2> /dev/null
  for _ in {1..50}; do
    compgen -G "$work/tmp/fast-history*" > /dev/null || break
    sleep 0.1
  done
  if ! grep -q "Writing the history file in" "$out" || compgen -G "$work/tmp/fast-history*" > /dev/null; then
    echo "FAIL kill: left a temporary folder, or never started"
    failed=1
  else
    echo "ok   kill"
  fi
  rm -r "$work/tmp"
}

for home in "$@"; do
  echo "$home"
  check written "Wrote the history file in"
  check bad-timeout "Wrote the history file in" spark.fasthistory.stopTimeout=soon
  check zero-timeout "Wrote the history file in" spark.fasthistory.stopTimeout=0
  check short-timeout "took longer than 0.5 s" spark.fasthistory.stopTimeout=500ms \
    spark.fasthistory.writer="$work/halts"
  check no-folder "is not a folder" spark.fasthistory.dir=/nope
  check no-storage "No history file is written in" spark.fasthistory.dir=nope://a/b
  check storage-away "is not complete" spark.fasthistory.dir=hdfs://127.0.0.1:1/a \
    spark.hadoop.dfs.client.retry.policy.enabled=true
  if [ -n "${STORAGE:-}" ]; then
    # shellcheck disable=SC2086
    check storage "Wrote the history file in" spark.fasthistory.dir="$STORAGE" ${STORAGE_SETTINGS:-}
    # shellcheck disable=SC2086
    CLOSE_ALL=1 check close-all "Wrote the history file in" spark.fasthistory.dir="$STORAGE" ${STORAGE_SETTINGS:-}
    if [[ $STORAGE == hdfs:* ]]; then
      check no-storage-folder "is not a folder" spark.fasthistory.dir="$STORAGE/nope"
    fi
  fi
  check no-program "No history file is written" spark.fasthistory.writer=/nope
  check ends "History file: no room" spark.fasthistory.writer="$work/ends"
  check bad-text "History file: after it" spark.fasthistory.writer="$work/badtext"
  # As when another thread starts a process while the program is written.
  while :; do sleep 0.9 3>> "$work/busy"; sleep 0.1; done 2> /dev/null &
  check busy "History file: it runs" spark.fasthistory.writer="$work/busy"
  kill $!
  wait $! 2> /dev/null || true
  check halts "is not complete" spark.fasthistory.writer="$work/halts"
  check stays "is not complete" spark.fasthistory.writer="$work/stays"
  check_kill
  check_exit
  check_exit --conf spark.fasthistory.stopTimeout=60s
done
exit $failed
