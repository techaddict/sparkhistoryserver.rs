"""Compares everything that Spark's history server and ours show for your event logs, and writes a report.
It only reads the logs. It exits with 1 when something differs that isn't on the reviewed list.

Usage:
  match.py --spark SPARK_HOME --shs target/release/shs [options] FOLDER_OF_LOGS   starts both servers
  match.py --urls SPARK_URL OUR_URL [options]                                     uses running ones

Needs Python with selectolax, and Node with Playwright and Chromium for the part "browser"."""
import argparse
import base64
import contextlib
import datetime
import difflib
import html
import json
import os
import pathlib
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

TOOLS = pathlib.Path(__file__).resolve().parent
PARTS = {"api": "requests", "pages": "pages", "browser": "pages in a browser"}
SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
# How many addresses the report lists for one kind of difference, and how much of a picture it takes in.
PLACES, PICTURE = 200, 3_000_000
# The servers and tools that run now. After `stopping`, no other is started.
running, stopping, starting = set(), threading.Event(), threading.RLock()


def options():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("logs", nargs="?", help="the folder of event logs, or several with commas, as in spark.history.fs.logDirectory")
    parser.add_argument("--spark", help="the folder of the Spark whose history server is the right one")
    parser.add_argument("--shs", help="our program")
    parser.add_argument("--urls", nargs=2, metavar=("SPARK", "OURS"))
    parser.add_argument("--properties-file", help="settings for both servers")
    parser.add_argument("--memory", default="4g", help="the heap of Spark's server (4g)")
    parser.add_argument("--report", default="match.html", help="where to write the report (match.html)")
    parser.add_argument("--reviewed", action="append", default=[], help="another list of differences that are fine, like tools/reviewed.json")
    parser.add_argument("--parts", default=",".join(PARTS), help="what to compare (%(default)s)")
    parser.add_argument("--only", action="append", help="only this application, can be given several times")
    parser.add_argument("--newest", type=int, help="only so many applications, those that ended last")
    parser.add_argument("--most", type=int, default=5, help="how many pages of one kind to follow for each application (5)")
    parser.add_argument("--views", type=int, default=3, help="how many jobs, stages and queries of each application to open in the browser (3)")
    parser.add_argument("--at-once", type=int, default=2, help="how many applications to compare at once (2)")
    parser.add_argument("--keep", action="store_true", help="leave both servers running at the end, so that the links in the report work")
    given = parser.parse_args()
    if bool(given.urls) == bool(given.logs and given.spark and given.shs):
        parser.error("give either --urls, or --spark, --shs and the folder of logs")
    given.parts = given.parts.split(",")
    if unknown := set(given.parts) - set(PARTS):
        parser.error(f"unknown parts: {unknown}")
    return given


def free_port():
    with socket.socket() as one:
        one.bind(("127.0.0.1", 0))
        return one.getsockname()[1]


def launch(command, **more):
    """Starts a program in a session of its own, so that all its processes can be stopped at once.
    Not for the main thread: a signal could come between the start and `running`."""
    with starting:
        if stopping.is_set():
            raise SystemExit
        running.add(one := subprocess.Popen(command, start_new_session=True, **more))
    return one


def start(given, work):
    """Starts both servers with the same settings. Neither may delete or change anything of the user."""
    ports = [free_port(), free_port()]
    own = pathlib.Path(given.properties_file).read_text() if given.properties_file else ""
    (work / "slog").mkdir()
    servers = []
    for name, port in zip(("spark", "ours"), ports):
        settings = {
            "spark.history.fs.logDirectory": given.logs,
            "spark.history.ui.port": port,
            "spark.history.fs.cleaner.enabled": "false",
            "spark.history.fs.driverlog.cleaner.enabled": "false",
            # With fewer, Spark's server replaces the oldest files of a rolling log by a shorter one.
            "spark.history.fs.eventLog.rolling.maxFilesToRetain": 2**31 - 1,
            "spark.fasthistory.deleteEventLogsAfter": "never",
            "spark.fasthistory.store": work / "store",
            # Spark's server doesn't know these jobs.
            "spark.fasthistory.dir": "",
        }
        if "spark.history.store.path" in own:
            settings["spark.history.store.path"] = work / "spark-store"
            (work / "spark-store").mkdir(exist_ok=True)
        conf = work / f"{name}.conf"
        # The last one of a name counts. The empty line ends a value that goes on in the next line.
        conf.write_text(own + "\n\n" + "".join(f"{key}={value}\n" for key, value in settings.items()))
        # For Spark a system property counts more than the file, and `conf/java-opts` can have some.
        properties = [f"-D{key}={value}" for key, value in settings.items()]
        run = [f"{given.spark}/bin/spark-class", f"-Xmx{given.memory}", *properties, "org.apache.spark.deploy.history.HistoryServer", "--properties-file", conf]
        run = run if name == "spark" else [given.shs, "--properties-file", conf, "serve"]
        env = os.environ | {"SPARK_LOG_DIR": str(work / "slog"), "SPARK_LOCAL_IP": "127.0.0.1", "SPARK_HOME": given.spark}
        with open(work / f"{name}.log", "w") as log:
            servers.append(launch(run, stdout=log, stderr=log, env=env))
    return servers, [f"http://127.0.0.1:{port}" for port in ports]


def applications(url):
    with urllib.request.urlopen(f"{url}/api/v1/applications?minDate=1960-01-01&minEndDate=1960-01-01", timeout=600) as answer:
        return {app["id"]: app for app in json.load(answer)}


def busy(url):
    """Whether the server has not looked at all logs yet."""
    with urllib.request.urlopen(url, timeout=600) as answer:
        page = answer.read().decode(errors="replace")
    return "currently being processed" in page or 'id="last-updated"' not in page


def listed(urls, servers, work):
    """The applications on both servers, once both have looked at all logs, and the lists are the same or don't change any more."""
    since, last = time.time(), None
    while True:
        for server, name in zip(servers, ("spark", "ours")):
            if server.poll() is not None:
                sys.exit(f"The server ended:\n{(work / f'{name}.log').read_text()[-3000:]}")
        try:
            now = [applications(url) for url in urls]
            work_left = [url for url in urls if busy(url)]
        except (urllib.error.URLError, ConnectionError):
            now, work_left = None, urls  # not started yet
        state = now and [{name: len(app["attempts"]) for name, app in apps.items()} for apps in now], work_left
        if state != last:
            since, last = time.time(), state
        waited = time.time() - since
        if not work_left and waited > (3 if state[0][0] and state[0][0] == state[0][1] else 45):
            return now
        if waited > (3600 if now else 600):
            sys.exit(f"Not ready: {work_left}")
        time.sleep(1)


def log_of(url, app):
    """The names of the event logs of an application, from the start of what the server lets download."""
    names = []
    for attempt in app["attempts"]:
        path = "/".join(urllib.parse.quote(part) for part in (app["id"], attempt.get("attemptId")) if part)
        folder = attempt.get("logSourceFullPath", "")
        try:
            with urllib.request.urlopen(f"{url}/api/v1/applications/{path}/logs", timeout=600) as answer:
                start = answer.read(30)
                name = answer.read(int.from_bytes(start[26:28], "little")).decode(errors="replace")
        except OSError:
            name = "(no event log)"
        names.append(f"{folder.rstrip('/')}/{name.split('/')[0]}")
    return names


def run(given, urls, part, app, work):
    """What one of the tools finds for one application, or for the pages that belong to none."""
    file = work / f"{part}-{threading.get_ident()}-{time.time_ns()}.json"
    only, problem = app or "-", ""
    if part == "api":
        command = [sys.executable, "-I", TOOLS / "compare_api.py", *urls, only]
    elif part == "pages" and app:
        command = [sys.executable, "-I", TOOLS / "compare_pages.py", *urls, str(given.most), app, "^/history/" + re.escape(urllib.parse.quote(app)) + "(/|$)"]
    elif part == "pages":
        command = [sys.executable, "-I", TOOLS / "compare_pages.py", *urls, str(given.most), "-"]
    else:
        command = ["node", TOOLS / "compare_browser.js", *urls, str(given.views), only]
    try:
        # The pictures go into the same folder.
        tool = launch([*command, "--json", file], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace", env=os.environ | {"TMPDIR": str(work)})
        problem = tool.communicate()[0].strip()[-2000:]
        running.discard(tool)
        result = json.loads(file.read_text())
        # Each tool ends with 1 when it has found something, and with 0 when not.
        if result["checked"] and tool.returncode == bool(result["found"]):
            return result
        problem = f"It ended with {tool.returncode} after {result['checked']} {PARTS[part]}.\n{problem}"
    except (OSError, ValueError) as error:
        result, problem = {"checked": 0, "found": []}, f"{error}\n{problem}"
    return result | {"found": [*result["found"], failure(f"/history/{app}/" if app else "/", problem)]}


def failure(path, problem):
    """Counts as a difference that no list can review."""
    return {"path": path, "what": "the comparison itself failed", "spark": problem, "ours": problem, "failed": True}


def stop(*_):
    """Ends what this has started. The threads would wait for their tools."""
    stopping.set()
    with starting:
        left = list(running)
    for how in (signal.SIGTERM, signal.SIGKILL):
        for one in left:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(one.pid, how)
        for one in left:
            with contextlib.suppress(subprocess.TimeoutExpired):
                one.wait(10)
    if _:
        shutil.rmtree(work.name, ignore_errors=True)
        os._exit(1)


def reviewed_list(files):
    entries = []
    for file in files:
        for entry in json.loads(pathlib.Path(file).read_text()):
            if unknown := entry.keys() - {"parts", "path", "what", "spark", "ours", "differs", "reason"}:
                sys.exit(f"{file}: unknown {unknown}")
            # An address alone would also hide what nobody has looked at.
            if not entry.get("reason") or not ("differs" in entry or {"spark", "ours"} <= entry.keys()):
                sys.exit(f'{file}: each entry needs a reason, and patterns for "spark" and "ours" or for what "differs": {entry}')
            entries.append(entry | {"found": 0})
    return entries


def reason(entries, part, one):
    """Why a difference is fine, or nothing. Without what the pattern "differs" finds, both values must be the same."""
    if one.get("failed") or one.get("cut"):
        return None
    for entry in entries:
        if "differs" in entry:
            rest = [re.sub(entry["differs"], "\0", one[name]) for name in ("spark", "ours")]
            if one["spark"] == one["ours"] or rest[0] != rest[1]:
                continue
        names = [name for name in ("path", "what", "spark", "ours") if name in entry]
        if part in entry.get("parts", PARTS) and all(re.search(entry[name], one[name], re.S) for name in names):
            entry["found"] += 1
            return entry["reason"]
    return None


def marked(a, b):
    """Both values, with what differs highlighted."""
    words = [re.findall(r"\w+|\s+|.", text, re.S) for text in (a, b)]
    out = ["", ""]
    for kind, *at in difflib.SequenceMatcher(None, *words, False).get_opcodes():
        for side, (start, end) in enumerate((at[:2], at[2:])):
            text = html.escape("".join(words[side][start:end]))
            out[side] += text if kind == "equal" else f"<mark>{text}</mark>"
    return out


STYLE = """body{font:15px/1.5 system-ui,sans-serif;margin:2rem auto;max-width:75rem;padding:0 1rem;color:#1c1e21;background:#fff}
h1{margin-bottom:0}.good{color:#1a7f37}.bad{color:#b3261e}table{border-collapse:collapse;width:100%}td,th{padding:.3rem .6rem;border-bottom:1px solid #ddd;text-align:left;overflow-wrap:anywhere}
td.n,th.n{text-align:right;white-space:nowrap}.pair{display:grid;grid-template-columns:1fr 1fr;gap:1rem}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#f5f6f8;padding:.6rem;margin:.2rem 0;max-height:24rem;overflow:auto}
mark{background:#ffd54a}section{border-top:2px solid #ddd;margin-top:1.5rem}img{max-width:100%;border:1px solid #ddd}.pair>div{min-width:0}.table{overflow-x:auto}"""


def report(given, urls, jobs, groups, entries, listed, seconds):
    new = [group for group in groups.values() if not group["reason"]]
    old = [group for group in groups.values() if group["reason"]]
    text = html.escape

    def link(server, path):
        return f'<a href="{text(urls[server] + path)}">{("Spark", "ours")[server]}</a>'

    def section(group):
        one, places = group["places"][0], group["places"]
        a, b = marked(one["spark"], one["ours"])
        pictures = [pathlib.Path(name).read_bytes() for name in one.get("pictures", [])]
        if pictures and max(map(len, pictures)) < PICTURE:
            a, b = (f'<img alt="" src="data:image/png;base64,{base64.b64encode(data).decode()}">' for data in pictures)
        else:
            a, b = f"<pre>{a}</pre>", f"<pre>{b}</pre>"
        rows = "".join(f"<tr><td>{text(place['path'])}<td>{link(0, place['path'])} {link(1, place['path'])}<td>{text(', '.join(place['logs']))}" for place in places[:PLACES])
        more = f"<p>and {len(places) - PLACES} more" if len(places) > PLACES else ""
        why = f"<p>Reviewed: {text(group['reason'])}" if group["reason"] else ""
        return f"""<section><h3>{text(one['what'])}, in {text(PARTS[group['part']])}: {len(places)} times</h3>{why}
<p>First at {text(one['path'])} ({link(0, one['path'])}, {link(1, one['path'])}). Event log: {text(', '.join(one['logs']))}
<div class="pair"><div><b>Spark</b>{a}</div><div><b>Ours</b>{b}</div></div>
<details><summary>All places</summary><div class="table"><table>{rows}</table></div>{more}</details></section>"""

    head = "".join(f'<th class="n">{PARTS[part]}' for part in given.parts)
    rows = ""
    for job in sorted(jobs, key=lambda job: (-job["new"], job["name"])):
        counts = "".join(f'<td class="n">{job["checked"].get(part, 0):,}' for part in given.parts)
        rows += f'<tr><td>{text(job["name"])}<td>{text(", ".join(job["logs"]))}{counts}<td class="n {"bad" if job["new"] else "good"}">{job["new"]:,}<td class="n">{job["old"]:,}'
    many = sum(len(group["places"]) for group in new)
    verdict = f'<p class="bad"><b>{many:,} differences of {len(new)} kinds are not on the reviewed list.</b>' if new else '<p class="good"><b>Everything matches, except for what is on the reviewed list.</b>'
    unused = [entry["reason"] for entry in entries if not entry["found"]]
    checked = ", ".join(f"{sum(job['checked'].get(part, 0) for job in jobs):,} {PARTS[part]}" for part in given.parts)
    page = f"""<!DOCTYPE html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>Match with Spark's history server</title><style>{STYLE}</style>
<h1>Match with Spark's history server</h1><p>{datetime.datetime.now():%Y-%m-%d %H:%M}, {seconds / 60:.0f} minutes. Compared {checked} of {len(jobs) - 1} applications. Spark's server lists {listed:,}.
{verdict}<p>The links work while both servers run: Spark's at {text(urls[0])}, ours at {text(urls[1])}.
{"<h2>Differences</h2>" if new else ""}{"".join(map(section, new))}
<h2>Applications</h2><div class="table"><table><tr><th>Application<th>Event log{head}<th class="n">differences<th class="n">reviewed</tr>{rows}</table></div>
<h2>On the reviewed list</h2>{"".join(map(section, old)) or "<p>None was found."}
{"<h3>Not found this time</h3><ul>" + "".join(f"<li>{text(reason)}" for reason in unused) + "</ul>" if unused else ""}</html>"""
    pathlib.Path(given.report).write_text(page)
    return len(new)


def main(given, work):
    begin, servers = time.time(), []
    entries = reviewed_list([TOOLS / "reviewed.json", *given.reviewed])
    if given.urls:
        urls = [url.rstrip("/") for url in given.urls]
    else:
        with ThreadPoolExecutor(1) as other:
            servers, urls = other.submit(start, given, work).result()
    theirs, our = listed(urls, servers, work)
    groups, jobs, lock = {}, [], threading.Lock()

    def add(job, part, found):
        for one in found:
            one["logs"] = job["logs"]
            why = reason(entries, part, one)
            job["old" if why else "new"] += 1
            # A reviewed kind is one, whatever the values are. Short numbers can be a status.
            key = (part, why) if why else (part, why, *(re.sub(r"\d{4,}|(?<=\[)\d+(?=\])", "0", one[name]) for name in ("what", "spark", "ours")))
            groups.setdefault(key, {"part": part, "reason": why, "places": []})["places"].append(one)

    names = [name for name in theirs if name in our]
    ended = {name: max(attempt["endTimeEpoch"] for attempt in theirs[name]["attempts"]) for name in names}
    names = sorted(names, key=lambda name: -ended[name])
    if given.only:
        if missing := set(given.only) - theirs.keys():
            sys.exit(f"Spark's server doesn't list {missing}")
        names = [name for name in names if name in given.only]
    names = names[:given.newest]
    server = {"name": "(the pages of the server)", "logs": ["none"], "checked": {}, "new": 0, "old": 0}
    for name in theirs.keys() ^ our.keys():
        side, app = (0, theirs[name]) if name in theirs else (1, our[name])
        values = [json.dumps(app), "not listed"]
        found = {"path": "/", "what": f"{name} is only listed by one server", "spark": values[side], "ours": values[1 - side]}
        add(job := server | {"logs": log_of(urls[side], app)}, "api", [found])
        server |= {"new": job["new"], "old": job["old"]}
    if not names:
        add(server, "api", [failure("/", "There is no application to compare.")])

    def compare(name):
        job = {"name": name, "logs": log_of(urls[1], our[name]), "checked": {}, "new": 0, "old": 0} if name else server
        for part in given.parts:
            result = run(given, urls, part, name, work)
            with lock:
                job["checked"][part] = result["checked"]
                add(job, part, result["found"])
        with lock:
            jobs.append(job)
            print(f"{len(jobs)} of {len(names) + 1}: {job['name']}, {job['new']} differences", flush=True)

    with ThreadPoolExecutor(given.at_once) as pool:
        list(pool.map(compare, [None, *names]))
    kinds = report(given, urls, jobs, groups, entries, len(theirs), time.time() - begin)
    print(f"{len(names)} applications, {kinds} kinds of differences that are not on the reviewed list. See {given.report}")
    if given.keep and servers:
        for one in SIGNALS:
            signal.signal(one, lambda *_: None)
        print(f"Both servers run until you press Ctrl-C: {' '.join(urls)}", flush=True)
        signal.pause()
    return kinds


if __name__ == "__main__":
    given = options()
    work = tempfile.TemporaryDirectory(prefix="match-")
    for one in SIGNALS:
        signal.signal(one, stop)
    # So that nobody takes the report of a run before for this one.
    pathlib.Path(given.report).unlink(missing_ok=True)
    try:
        kinds = main(given, pathlib.Path(work.name))
    finally:
        stop()
    work.cleanup()
    sys.exit(bool(kinds))
