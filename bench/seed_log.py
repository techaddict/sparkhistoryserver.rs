"""Runs three 10,000-task queries, about a minute, with event logging on. Usage: seed_log.py OUT_FOLDER"""
import os
import sys

from pyspark.sql import SparkSession

out = os.path.abspath(sys.argv[1])
os.makedirs(out, exist_ok=True)
spark = (
    SparkSession.builder.master("local[8]")
    .appName("bench")
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.dir", f"file://{out}")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.shuffle.partitions", "10000")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
for _ in range(3):
    counts = spark.range(0, 20000, 1, 16).selectExpr("id % 997 k", "id v").groupBy("k").count()
    counts.write.format("noop").mode("overwrite").save()
spark.stop()
