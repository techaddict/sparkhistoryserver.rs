"""Measures the speed and size targets with your own event logs, and says which are met.

Usage: targets.py --shs target/release/shs [--spark SPARK_HOME] [--properties-file FILE] [--store FOLDER] LOG...
Each LOG is a file or folder of one application, on a disk. With --spark it also measures how long Spark's history
server takes to open it, which can take very long. With --store the converted job is opened from there, such as from
s3a://bucket/folder with the settings for S3 in the properties file. The folder must be empty, and it stays."""
import argparse
import json
import os
import pathlib
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

# Python doesn't look in this folder itself.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "tools"))
import servers

parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
parser.add_argument("logs", nargs="+", type=pathlib.Path)
parser.add_argument("--shs", required=True)
parser.add_argument("--spark")
parser.add_argument("--memory", default="4g", help="the heap of Spark's server (4g)")
parser.add_argument("--properties-file")
parser.add_argument("--store")
parser.add_argument("--runs", type=int, default=5, help="how often to open the job and sort the table, the slowest counts (5)")
given = parser.parse_args()
missed = 0
# A history file can take more than the log below this size, but never much.
SMALL = 1_000_000
# How long a server may take to look at the log, and after that until it lists its application.
LONGEST, AFTER = 3600, 30
# The servers are on this machine, so no proxy.
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class Failed(Exception):
    """One log can't be measured. The others still are."""


def files(place):
    return [place] if place.is_file() else [file for file in place.rglob("*") if file.is_file()]


def forget(place):
    """Takes files out of the memory of the system, so that the next read is from the disk."""
    os.sync()
    for file in files(place):
        with open(file, "rb") as one:
            os.posix_fadvise(one.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


def tell(what, value, target, met):
    global missed
    missed += met is False
    print(f"  {what:<50}{value:>14}   {target:<34}{ {True: 'met', False: 'NOT MET', None: ''}[met]}", flush=True)


def get(url):
    start = time.time()
    with opener.open(url, timeout=7200) as answer:
        body = answer.read()
    return body, time.time() - start


class Server:
    """One of the two servers, from when it has the application in its list."""

    def __init__(self, settings, work, **program):
        port = servers.free_port()
        settings = {"spark.history.ui.port": port} | settings
        command = servers.command(work / f"{port}.conf", given.properties_file, settings, **program)
        env = os.environ | {"SPARK_LOCAL_IP": "127.0.0.1"} | ({"SPARK_HOME": given.spark} if given.spark else {})
        self.log = work / f"{port}.log"
        self.start = time.time()
        with open(self.log, "w") as log:
            self.process = subprocess.Popen(command, stdout=log, stderr=log, env=env)
        self.url = f"http://127.0.0.1:{port}"

    def __enter__(self):
        try:
            seen = asked = time.time()
            while not self.listed():
                time.sleep(0.005)
                if (now := time.time()) - self.start > LONGEST:
                    raise self.failed(f"the server doesn't list the application after {LONGEST} s")
                # The page would slow down what is measured, so this looks at it rarely.
                if now - asked > 1:
                    asked = now
                    if self.looks():
                        seen = now
                    elif now - seen > AFTER:
                        raise self.failed("the server has looked at the log and doesn't list an application")
        except BaseException:
            self.__exit__()
            raise
        return self

    def failed(self, problem):
        return Failed(f"{problem}:\n{self.log.read_text(errors='replace')[-2000:]}")

    def looks(self):
        """Whether it still looks at the log, or doesn't answer yet."""
        try:
            return servers.busy(get(self.url)[0].decode(errors="replace"))
        except (urllib.error.URLError, ConnectionError):
            return True

    def listed(self):
        if self.process.poll() is not None:
            raise self.failed("the server stopped")
        try:
            apps = json.loads(get(self.url + servers.ALL)[0])
        except urllib.error.URLError as error:
            # Until the server listens. Anything else would never end, such as a redirect to HTTPS.
            if isinstance(error.reason, ConnectionError):
                return False
            raise
        except (ConnectionError, json.JSONDecodeError):
            return False  # Spark's server first answers with another page
        if apps:
            attempt = apps[0]["attempts"][0].get("attemptId")
            self.app = "/".join(part for part in (urllib.parse.quote(apps[0]["id"]), attempt) if part)
        return bool(apps)

    def __exit__(self, *_):
        self.process.terminate()
        self.process.wait()

    def open(self):
        return get(f"{self.url}/history/{self.app}/environment/")[1]

    def opened(self):
        """How long it took from the start of the server until it showed the job."""
        self.open()
        return time.time() - self.start


def zstd_size(log):
    """The size of the log as Spark writes it with zstd, which is its default. None if that can't be told."""
    size = 0
    for file in files(log):
        # The other files are the status of a rolling log, and checksums.
        if file.name.startswith(".") or log.is_dir() and not file.name.startswith("events_"):
            continue
        # The codec comes before these two.
        kind = pathlib.Path(file.name.removesuffix(".inprogress").removesuffix(".compact")).suffix
        if kind == ".zstd":
            size += file.stat().st_size
        elif kind in (".lz4", ".lzf", ".snappy") or not shutil.which("zstd"):
            return None
        else:
            with open(file, "rb") as plain, subprocess.Popen(["zstd", "-1", "-c"], stdin=plain, stdout=subprocess.PIPE) as zstd:
                while part := zstd.stdout.read(1 << 20):
                    size += len(part)
            if zstd.returncode:
                return None
    return size


def measure(log, work):
    print(log)
    logs, store = work / "logs", work / "store"
    logs.mkdir()
    (logs / log.name).symlink_to(log)
    out = work / "out"
    start = time.time()
    options = ["--properties-file", given.properties_file] if given.properties_file else []
    process = subprocess.Popen([given.shs, *options, "convert", log, out], stdout=subprocess.DEVNULL)
    try:
        _, status, used = os.wait4(process.pid, 0)
    except BaseException:
        process.kill()
        raise
    process.returncode = os.waitstatus_to_exitcode(status)
    if process.returncode:
        raise Failed("it could not be converted")
    took = time.time() - start

    size, zstd = sum(file.stat().st_size for file in files(out)), zstd_size(log)
    shutil.rmtree(out)
    settings = {"spark.history.fs.logDirectory": logs.as_uri(), "spark.fasthistory.store": f"{given.store}/{log.name}" if given.store else store}
    with Server(settings, work, shs=given.shs) as server:
        server.open()  # converts it
        stages = json.loads(get(f"{server.url}/api/v1/applications/{server.app}/stages?details=false")[0])
    opened = []
    for _ in range(given.runs):
        if not given.store:
            forget(store)
        with Server(settings, work, shs=given.shs) as server:
            opened.append(server.opened())
    limit = 1 if given.store else 0.5
    tell("start and open the converted job, from " + ("storage" if given.store else "disk"), f"{max(opened) * 1000:.0f} ms", f"under {limit * 1000:.0f} ms", max(opened) < limit)
    if stages:
        # A log can have more tasks than its stage was said to have.
        tasks, _, stage = max((max(stage["numTasks"], stage["numCompleteTasks"]), -at, stage) for at, stage in enumerate(stages))
        sorted_in = []
        with Server(settings, work, shs=given.shs) as server:
            for run in range(given.runs):
                for column in ("Duration", "Executor ID", "Shuffle Read Size / Records"):
                    query = {"numTasks": tasks, "columnNameToSort": column, "order[0][dir]": ("asc", "desc")[run % 2], "start": tasks // 2, "length": 20, "search[value]": ""}
                    path = f"stages/{stage['stageId']}/{stage['attemptId']}/taskTable?{urllib.parse.urlencode(query)}"
                    sorted_in.append(get(f"{server.url}/api/v1/applications/{server.app}/{path}")[1])
        met = max(sorted_in) < 0.2
        tell(f"sort and page a table of {tasks:,} tasks", f"{max(sorted_in) * 1000:.0f} ms", "under 200 ms for 100,000 tasks", met if met or tasks <= 100_000 else None)
    tell("size of the history file", f"{size / 1000:,.0f} KB", f"at most {zstd / 1000:,.0f} KB, the zstd log" if zstd else "(no zstd log to compare)", size <= zstd if zstd and (size <= zstd or zstd >= SMALL) else None)
    if given.spark:
        (work / "spark").mkdir()
        with Server(settings | {"spark.history.store.path": work / "spark"}, work, spark=given.spark, memory=given.memory) as server:
            spark = server.open()
        tell("convert the log", f"{took:.1f} s", f"under {spark / 3:.1f} s, a third of Spark's", took < spark / 3)
    else:
        tell("convert the log", f"{took:.1f} s", "(needs --spark)", None)
    print(f"  most memory for converting: {used.ru_maxrss / 1024:.0f} MB")


# When it is stopped, it also stops the server and removes its files.
signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
for log in given.logs:
    with tempfile.TemporaryDirectory(prefix="targets-") as work:
        try:
            measure(pathlib.Path(os.path.abspath(log)), pathlib.Path(work))
        except (Failed, OSError) as error:
            missed += 1
            print(f"  NOT MEASURED: {error}", flush=True)
sys.exit(bool(missed))
