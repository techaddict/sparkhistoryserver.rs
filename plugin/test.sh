#!/usr/bin/env bash
# Checks with real Spark that a job ends well and in time, whatever happens to its history file.
# Usage: plugin/test.sh JAR SPARK_HOME...
# For Spark from the package `pyspark`, set PYTHONPATH as usual.
set -euo pipefail
jar=$(realpath "$1")
shift
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failed=0
cd "$work" # Spark makes a folder where it starts

# The events of so many tasks don't fit in the pipe to the program.
cat > "$work/job.py" <<'END'
import time
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
print("counted", spark.range(0, 2000, 1, 2000).count())
start = time.time()
spark.stop()
print("stopped after", int(time.time() - start))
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
program badtext 'printf "\\377\\n" >&2; echo "after it" >&2; cat > /dev/null; exit 3'

# check NAME MESSAGE [SETTING...]: the driver's log must have MESSAGE.
check() {
  local name=$1 message=$2 out=$work/$1.txt settings=()
  shift 2
  for setting in "$@"; do settings+=(--conf "$setting"); done
  mkdir "$work/files $name"
  local problem=
  SPARK_LOCAL_IP=127.0.0.1 SPARK_HOME=$home timeout 60 "$home/bin/spark-submit" --master 'local[2]' \
    --jars "$jar" --conf spark.plugins=org.apache.spark.fasthistory.FastHistoryPlugin \
    --conf spark.fasthistory.dir="$work/files $name" --conf spark.fasthistory.stopTimeout=4s \
    --conf spark.ui.enabled=false "${settings[@]}" "$work/job.py" 2> "$out" > "$work/result" ||
    problem="the job ended with $?"
  grep -q "^counted 2000$" "$work/result" || problem+=" no result"
  # 4 s for us, and 2 s for Spark.
  grep -q "^stopped after [0-6]$" "$work/result" || problem+=" too slow at the end"
  grep -qF "$message" "$out" || problem+=" no message '$message'"
  if [ "$message" = "Wrote the history file in" ]; then
    [ "$(cd "$work/files $name" && ls ./* 2> /dev/null)" = app.shs ] || problem+=" not only app.shs"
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
  rm -r "$work/files $name"
}

for home in "$@"; do
  echo "$home"
  check written "Wrote the history file in"
  check bad-timeout "Wrote the history file in" spark.fasthistory.stopTimeout=soon
  check no-folder "is not a folder" spark.fasthistory.dir=/nope
  check no-program "No history file is written" spark.fasthistory.writer=/nope
  check ends "History file: no room" spark.fasthistory.writer="$work/ends"
  check bad-text "History file: after it" spark.fasthistory.writer="$work/badtext"
  check halts "is not complete" spark.fasthistory.writer="$work/halts"
  check stays "is not complete" spark.fasthistory.writer="$work/stays"
done
exit $failed
