"""Writes a small event log whose lists Spark returns in the order of its hash tables.
Usage: order_log.py OUT_FILE"""
import json
import sys

START = 1_766_000_000_000  # 2025-12-17
ids = [40, 3, 17, 33, 1, 2**33, 2**31 + 5, 70000, 16, 12, 65539, 64, 48, 49]
executors = ["driver", "1", "2", "10", "11", "25", "100", "37", "8", "a-long-executor-name", "19", "42", "5", "77"]
level = {"Use Disk": False, "Use Memory": True, "Use Off Heap": False, "Deserialized": True, "Replication": 1}
accumulators = [{"ID": i, "Name": f"acc {i}", "Update": "1", "Value": str(i), "Internal": False, "Count Failed Values": False} for i in ids]


def stage(**more):
    rdd = {"RDD ID": 0, "Name": "numbers", "Number of Partitions": len(executors), "Number of Cached Partitions": 0, "Storage Level": level, "Barrier": False, "Parent IDs": [], "Memory Size": 0, "Disk Size": 0}
    return {"Stage ID": 0, "Stage Attempt ID": 0, "Stage Name": "count", "Number of Tasks": 1, "RDD Info": [rdd], "Parent IDs": [], "Details": "", "Submission Time": START + 5, "Accumulables": [], "Resource Profile Id": 0, **more}


def manager(executor):
    return {"Executor ID": executor, "Host": "h" + executor, "Port": 7}


task = {"Task ID": 0, "Index": 0, "Attempt": 0, "Partition ID": 0, "Launch Time": START + 10, "Executor ID": "1", "Host": "h1", "Locality": "ANY", "Speculative": False, "Getting Result Time": 0, "Finish Time": 0, "Failed": False, "Killed": False, "Accumulables": []}
events = [
    {"Event": "LogStart", "Spark Version": "4.3.0"},
    {"Event": "ApplicationStart", "App Name": "order", "App ID": "app-order", "Timestamp": START + 1, "User": "spark"},
    {"Event": "JobStart", "Job ID": 0, "Submission Time": START + 4, "Stage Infos": [stage()], "Stage IDs": [0], "Properties": {}},
]
events += [{"Event": "BlockManagerAdded", "Block Manager ID": manager(e), "Maximum Memory": 1000, "Timestamp": START + 3, "Maximum Onheap Memory": 1000, "Maximum Offheap Memory": 0} for e in executors]
events += [{"Event": "StageSubmitted", "Stage Info": stage(), "Properties": {}}]
events += [
    {"Event": "BlockUpdated", "Block Updated Info": {"Block Manager ID": manager(e), "Block ID": f"rdd_0_{i}", "Storage Level": level, "Memory Size": 10 + i, "Disk Size": 0}}
    for i, e in enumerate(executors)
]
events += [
    {"Event": "TaskStart", "Stage ID": 0, "Stage Attempt ID": 0, "Task Info": task},
    {"Event": "TaskEnd", "Stage ID": 0, "Stage Attempt ID": 0, "Task Type": "ResultTask", "Task End Reason": {"Reason": "Success"}, "Task Info": {**task, "Finish Time": START + 20, "Accumulables": accumulators}},
    {"Event": "StageCompleted", "Stage Info": stage(**{"Completion Time": START + 30, "Accumulables": accumulators})},
    {"Event": "JobEnd", "Job ID": 0, "Completion Time": START + 31, "Job Result": {"Result": "JobSucceeded"}},
    {"Event": "ApplicationEnd", "Timestamp": START + 40},
]
with open(sys.argv[1], "w") as out:
    for event in events:
        out.write(json.dumps({**event, "Event": "SparkListener" + event["Event"]}, separators=(",", ":")) + "\n")
