"""Runs small jobs that use the replay rules Spark's sample logs miss, with event logging on:
failed and killed tasks, retries, cached and dropped RDDs, user accumulators, released executors,
job groups and tags, and skipped stages. Takes about a minute. Usage: rules_log.py OUT_FOLDER"""
import os
import sys
import threading
import time

from pyspark import SparkConf, SparkContext, StorageLevel, TaskContext

out = os.path.abspath(sys.argv[1])
os.makedirs(out, exist_ok=True)
conf = SparkConf().setMaster("local-cluster[2,2,1024]").setAppName("rules")
for key, value in {
    "spark.eventLog.enabled": "true",
    "spark.eventLog.dir": f"file://{out}",
    "spark.eventLog.logBlockUpdates.enabled": "true",
    "spark.eventLog.logStageExecutorMetrics": "true",
    "spark.executor.memory": "1g",
    "spark.executor.cores": "2",
    # Idle executors are released, also when they hold cached blocks.
    "spark.dynamicAllocation.enabled": "true",
    "spark.dynamicAllocation.shuffleTracking.enabled": "true",
    "spark.dynamicAllocation.shuffleTracking.timeout": "3s",
    "spark.dynamicAllocation.initialExecutors": "2",
    "spark.dynamicAllocation.executorIdleTimeout": "3s",
    "spark.dynamicAllocation.cachedExecutorIdleTimeout": "4s",
    "spark.excludeOnFailure.enabled": "true",
    "spark.excludeOnFailure.task.maxTaskAttemptsPerExecutor": "2",
    "spark.excludeOnFailure.task.maxTaskAttemptsPerNode": "3",
    "spark.excludeOnFailure.stage.maxFailedTasksPerExecutor": "3",
    "spark.excludeOnFailure.stage.maxFailedExecutorsPerNode": "3",
    "spark.scheduler.excludeOnFailure.unschedulableTaskSetTimeout": "1s",
    "spark.speculation": "true",
    "spark.speculation.interval": "100ms",
    "spark.speculation.quantile": "0.5",
    "spark.ui.enabled": "false",
    "spark.test.password": "made-up",
}.items():
    conf.set(key, value)
sc = SparkContext(conf=conf)
sc.setLogLevel("OFF")


def attempt(action):
    try:
        action()
    except Exception as error:
        print("expected failure:", type(error).__name__)


def fail_first(x):
    if TaskContext.get().attemptNumber() == 0 and x % 4 == 0:
        raise ValueError(f"first try of {x}")
    return x


def fail_always(x):
    if x == 7:
        raise ValueError("always")
    return x


def slow_once(x):
    time.sleep(6 if x == 3 and TaskContext.get().attemptNumber() == 0 else 0.3)
    return x


sc.setJobGroup("cache", "cache three RDDs")
sc.addJobTag("b-tag")
sc.addJobTag("a-tag")
memory = sc.parallelize(range(100000), 6).map(lambda x: (x % 10, x)).setName("in memory")
memory.persist(StorageLevel.MEMORY_ONLY)
both = memory.map(lambda kv: kv[1]).setName("both").persist(StorageLevel.MEMORY_AND_DISK_2)
disk = memory.mapValues(str).persist(StorageLevel.DISK_ONLY)
for rdd in (memory, both, disk):
    rdd.count()
counts = memory.reduceByKey(lambda a, b: a + b, 4)
counts.count()
counts.count()  # skips a stage
sc.clearJobTags()

sc.setJobGroup("accumulators", "twenty of them")
user = [sc.accumulator(0) for _ in range(20)]
sc.parallelize(range(8), 8).foreach(lambda x: [a.add(x) for a in user])

sc.setJobGroup("failures", "tasks that fail")
attempt(lambda: sc.parallelize(range(8), 8).map(fail_first).count())
attempt(lambda: sc.parallelize(range(8), 8).map(fail_always).count())
sc.setJobGroup("speculation", "one slow task")
sc.parallelize(range(6), 6).map(slow_once).count()
sc.setJobGroup("cancelled", "cancelled")
threading.Timer(2, lambda: sc.cancelJobGroup("cancelled")).start()
attempt(lambda: sc.parallelize(range(8), 8).foreach(lambda x: time.sleep(5)))
both.unpersist(blocking=True)
time.sleep(10)  # the executors are released
sc.setJobGroup("again", "on new executors")
attempt(lambda: disk.reduceByKey(lambda a, b: a, 3).count())
print("application", sc.applicationId)
sc.stop()
