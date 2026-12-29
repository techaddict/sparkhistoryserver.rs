"""Something for most pages of the UI: jobs that share a stage or fail, SQL, a cache and a stream."""
import tempfile
import time

from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("plugin <job> é").getOrCreate()
sc = spark.sparkContext
sc.setJobDescription("first <b>job</b>")
sums = sc.parallelize(range(1000), 4).map(lambda x: (x % 7, x)).reduceByKey(lambda a, b: a + b)
sums.cache()
sums.count()
sums.collect()
sc.setJobGroup("group", "a group", True)
rows = spark.range(0, 200000, 1, 6).withColumn("k", F.col("id") % 100)
rows.createOrReplaceTempView("t")
spark.sql("select k, sum(id) from t group by k order by 2 desc limit 5").collect()
rows.join(rows.groupBy("k").count(), "k").agg(F.max("count")).collect()
rows.cache().count()
rows.unpersist()
try:
    sc.parallelize([1], 1).map(lambda x: x // 0).collect()
except Exception:
    print("one job failed, as it should")
counts = (
    spark.readStream.format("rate").option("rowsPerSecond", 50).load()
    .withWatermark("timestamp", "5 seconds").groupBy(F.window("timestamp", "2 seconds")).count()
)
query = (
    counts.writeStream.queryName("stream").outputMode("append").format("noop")
    .option("checkpointLocation", tempfile.mkdtemp()).trigger(processingTime="1 second").start()
)
time.sleep(6)
query.stop()
spark.stop()
