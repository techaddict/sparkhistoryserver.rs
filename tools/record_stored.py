"""Saves what Spark stores of an event log but does not show in its REST API: stage graphs, pools,
streaming queries, stream blocks, and the Thrift server's sessions and operations.
Usage: record_stored.py SPARK_HOME LOG_FILE OUT_FILE [SPARK_SETTINGS_FILE]"""
import json
import os
import subprocess
import sys

home, log, out, *settings = sys.argv[1:]
jars = f"{home}/assembly/target/scala-2.13/jars/*"
opens = [f"--add-opens=java.base/{name}=ALL-UNNAMED" for name in ("java.lang", "java.nio", "sun.nio.ch")]
source = os.path.join(os.path.dirname(os.path.abspath(__file__)), "stored", "Dump.java")
command = ["java", *opens, "-cp", jars, source, log, *settings]
lines = subprocess.run(command, check=True, stdout=subprocess.PIPE).stdout.decode().splitlines()
rows = {}
for line in lines:
    name, row = line.split("\t", 1)
    rows.setdefault(name.rsplit(".", 1)[1], []).append(json.loads(row))


def pick(row, **names):
    """The fields of `row` under our names. Fields without a value are left out."""
    found = {ours: row.get(spark) for ours, spark in names.items()}
    return {name: value for name, value in found.items() if value is not None}


def text(value):
    return value["value"] if isinstance(value, dict) else value


def cluster(row):
    nodes = []
    for node in row["childNodes"]:
        names = "id name cached barrier callsite".split()
        nodes.append(pick(node, **{name: name for name in names}) | {"outputLevel": text(node["outputDeterministicLevel"])})
    return {"id": row["id"], "name": row["name"], "nodes": nodes, "clusters": [cluster(c) for c in row["childClusters"]]}


def graph(row):
    assert not row["outgoingEdges"]
    return {"edges": row["edges"], "incomingEdges": row["incomingEdges"], "root": cluster(row["rootCluster"])}


reports = {}
for row in rows.get("StreamingQueryProgressWrapper", []):
    reports.setdefault(row["progress"]["runId"], []).append([row["progress"]["timestamp"], row["progress"]["batchId"]])
names = dict(runId="runId", id="id", name="name", startTime="startTimestamp", active="isActive", exception="exception")
queries = [pick(row, **names) for row in rows.get("StreamingQueryData", [])]
names = "name executorId hostPort storageLevel useMemory useDisk deserialized diskSize".split()
blocks = [pick(row, memorySize="memSize", **{name: name for name in names}) for row in rows.get("StreamBlockData", [])]
names = dict(id="sessionId", user="userName", ip="ip", startTime="startTimestamp", finishTime="finishTimestamp", operations="totalExecution")
sessions = [pick(row, **names) for row in rows.get("SessionInfo", []) if "ip" in row]
names = dict(key="execId", sessionId="sessionId", user="userName", statement="statement", startTime="startTimestamp")
names |= dict(finishTime="finishTimestamp", closeTime="closeTimestamp", error="detail", plan="executePlan", group="groupId")
operations = []
for row in rows.get("ExecutionInfo", []):
    if "groupId" in row:
        operations.append(pick(row, **names) | {"state": text(row["state"]), "jobs": [int(job) for job in row["jobId"]]})
summary = rows["AppSummary"][0]
stored = {
    "succeededJobs": summary["numCompletedJobs"],
    "completedStages": summary["numCompletedStages"],
    "graphs": {row["stageId"]: graph(row) for row in rows.get("RDDOperationGraphWrapper", [])},
    "pools": {row["name"]: sorted(row["stageIds"]) for row in rows.get("PoolData", [])},
    "streamingQueries": sorted(queries, key=lambda row: row["runId"]),
    "streamingReports": {run: sorted(times) for run, times in reports.items()},
    "streamBlocks": blocks,
    "thriftSessions": sorted(sessions, key=lambda row: row["id"]),
    "thriftOperations": sorted(operations, key=lambda row: row["key"]),
}
with open(out, "w") as file:
    json.dump(stored, file, separators=(",", ":"), sort_keys=True)
    file.write("\n")
