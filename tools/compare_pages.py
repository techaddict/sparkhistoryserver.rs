"""Follows every link on two history servers and lists each difference between their pages.
Usage: compare_pages.py SPARK_URL OUR_URL [most pages of one kind, 400] [only this application] [only pages with this pattern]
Needs: pip install selectolax"""
import collections
import difflib
import http.client
import json
import re
import sys
import time
import urllib.parse
from concurrent.futures import ProcessPoolExecutor
from selectolax.lexbor import LexborHTMLParser

spark, ours = (url.rstrip("/") for url in sys.argv[1:3])
most = int(sys.argv[3]) if len(sys.argv) > 3 else 400
only = sys.argv[4] if len(sys.argv) > 4 else None
pattern = re.compile(sys.argv[5] if len(sys.argv) > 5 else "")
# How many links away from the pages that it starts with. Tables link to ever more sortings.
DEPTH = 3
start = time.time()
# These don't start a new line or box, so a space next to them can be seen.
INLINE = {"a", "b", "br", "i", "span", "strong", "sup"}
DURATION = re.compile(r"(?=\d)(?:(\d+) years?)? *(?:(\d+) weeks?)? *(?:(\d+) days?)? *(?:(\d+) hours?)? *(?:(\d+) minutes?)? *(?:(\d+) seconds?)?")
SECONDS = [365 * 86400, 7 * 86400, 86400, 3600, 60, 1]


def get(server, path):
    path = re.sub(r"[^!-~]", lambda char: urllib.parse.quote(char[0]), path)  # as a browser does
    host = urllib.parse.urlsplit(server).netloc
    connection = http.client.HTTPConnection(host, timeout=120)
    connection.request("GET", path)
    response = connection.getresponse()
    body = response.read().decode(errors="replace")
    connection.close()
    target = response.headers["Location"]
    if target:
        target = urllib.parse.urljoin(server + path, target).replace(server, "")
    return response.status, target, {name.lower(): value for name, value in response.headers.items()}, body


def moments(text):
    """Hides times that are now, because the two servers answer one after the other."""
    def number(match):
        return "NOW" if abs(int(match[0]) / 1000 - time.time()) < 3600 else match[0]

    def date(match):
        moment = time.mktime(time.strptime(match[0], "%Y/%m/%d %H:%M:%S"))
        return "NOW" if abs(moment - time.time()) < 3600 else match[0]

    text = re.sub(r"\b\d{13}\b", number, text)
    return re.sub(r"\b\d{4}/\d\d/\d\d \d\d:\d\d:\d\d\b", date, text)


AGE = re.compile(r'(?<=sorttable_customkey=")\d+(?=")')


def hide_ages(pages):
    """Hides how long ago something was, which can change between the two answers."""
    def seconds(text):
        match = DURATION.fullmatch(text)
        return match and sum(int(count or 0) * unit for count, unit in zip(match.groups(), SECONDS))

    if len(pages[0]) != len(pages[1]):
        return
    for at, texts in enumerate(zip(*pages)):
        ages = [seconds(text) for text in texts] if texts[0] != texts[1] else [None]
        # Only the three largest units are there, so a long one can differ by its last unit.
        if None not in ages and abs(ages[0] - ages[1]) <= (60 if min(ages) < 7 * 86400 else 3600 if min(ages) < 365 * 86400 else 86400):
            pages[1][at] = texts[0]
        # What still runs also has its age in milliseconds, to sort by.
        keys = [AGE.search(text) for text in texts] if texts[0] != texts[1] else [None]
        if None not in keys and min(int(key[0]) for key in keys) > 10**10 and abs(int(keys[0][0]) - int(keys[1][0])) < 60000:
            pages[1][at] = AGE.sub(keys[0][0], texts[1])


def script(text):
    text = re.sub(r"'\s*\+\s*'", "", text)
    text = re.sub(r"\s+", " ", text)
    text = re.sub(r" ?([\[\]{}(),:;<>\"']) ?", r"\1", text).replace(",}", "}").replace(",]", "]")
    swapped = 'data-bs-toggle="tooltip"data-bs-html="true"'
    text = text.replace(swapped, 'data-bs-html="true"data-bs-toggle="tooltip"')
    return re.sub(r"(?<=})(?=,{)|(?<=>),(?={)", "\n", text).strip("; ").replace(";;", ";")


def tokens(body, nonce):
    """The page as a list: tags with sorted attributes, and texts."""
    out = []

    def text(value):
        if re.match(r"\s", value):
            out.append(" ")
        out.extend([re.sub(r"\s+", " ", value).strip()] if value.strip() else [])
        if re.search(r"\s$", value):
            out.append(" ")

    def walk(node):
        while node:
            if node.tag == "-text":
                text(moments(node.text_content or ""))
            elif not node.tag.startswith("-") and node.tag != "_comment":
                if "class" in node.attributes:
                    node.attrs["class"] = " ".join(sorted((node.attributes["class"] or "").split()))
                values = {name: (value or "").replace(nonce, "NONCE") for name, value in node.attributes.items()}
                out.append(f"<{node.tag}" + "".join(f' {k}="{moments(v)}"' for k, v in sorted(values.items())) + ">")
                if node.tag == "script":
                    out.extend(script(moments(node.text() or "")).split("\n"))
                elif node.attributes.get("id") == "spark-config-defaults":
                    out.extend(sorted(defaults(node.text()).split("\n")))
                elif node.child:
                    walk(node.child)
                out.append(f"</{node.tag}>")
            node = node.next

    def defaults(value):
        try:
            values = json.loads(value)
        except ValueError:
            return "not JSON\n" + value.replace(",", "\n")
        values.pop("spark.sql.warehouse.dir", None)  # depends on the folder of the server
        return "\n".join(f"{key} = {value}" for key, value in values.items())

    walk(LexborHTMLParser(body).root)
    # A browser shows spaces between two texts as one, also when tags are in between.
    spaced, space, line = [], False, False
    for token in out:
        if token == " ":
            space = True
        elif not token.startswith("<"):
            spaced += [" "] if space and line else []
            spaced.append(token)
            space, line = False, True
        else:
            spaced.append(token)
            if re.match(r"</?([^ >]*)", token)[1] not in INLINE or "float-end" in token:
                space = line = False
    return spaced


def compare(path):
    """The differences of one page, and the links on it."""
    (code, target, headers, body), (our_code, our_target, our_headers, our_body) = (get(server, path) for server in (spark, ours))
    found = []
    if "java.lang.ArithmeticException" in error(body):
        return [], set()  # Spark divides by the size of a table that isn't even shown
    if (code, target) != (our_code, our_target):
        return [f"{code} {target or error(body)}  /  {our_code} {our_target or error(our_body)}"], set()
    nonces = []
    for one in (headers, our_headers):
        policy = one.get("content-security-policy", "")
        nonces.append((re.findall(r"nonce-([^']+)", policy) or ["no nonce"])[0])
        one["content-security-policy"] = policy.replace(nonces[-1], "NONCE")
    for name in ("content-type", "content-security-policy", "x-frame-options", "x-xss-protection", "x-content-type-options"):
        if code == 200 and headers.get(name) != our_headers.get(name):
            found.append(f"{name}: {headers.get(name)}  /  {our_headers.get(name)}")
    if code != 200:
        if error(body) != error(our_body):
            found.append(f"{error(body)}  /  {error(our_body)}")
        return found, set()
    if headers.get("content-type", "").startswith("text/plain"):
        first = next((at for at, pair in enumerate(zip(body, our_body)) if pair[0] != pair[1]), min(len(body), len(our_body)))
        same = body == our_body
        return found + ([] if same else [f"{body[max(first - 40, 0):first + 80]!r}  /  {our_body[max(first - 40, 0):first + 80]!r}"]), set()
    pages = [tokens(*page) for page in ((body, nonces[0]), (our_body, nonces[1]))]
    pages = [without_trace(page) for page in pages]
    hide_ages(pages)
    if pages[0] != pages[1]:
        # `difflib` is slow on long pages, so it gets the part around the first difference.
        first = next((at for at, pair in enumerate(zip(*pages)) if pair[0] != pair[1]), min(map(len, pages)))
        lines = difflib.unified_diff(*(page[max(first - 2, 0):first + 200] for page in pages), lineterm="", n=2)
        found.append("\n".join(line[:400] for line in list(lines)[2:40]))
    links = set()
    for node in LexborHTMLParser(body).css("a[href], form[action]"):
        link = urllib.parse.urljoin(path, node.attributes.get("href") or node.attributes.get("action") or "")
        link = urllib.parse.urldefrag(link)[0]
        if link.startswith("/") and not link.startswith("/api/"):
            links.add(link.replace(" ", "%20"))
    return found, links


def error(body):
    message = re.search(r"<title>(.*?)</title>", body, re.S)
    return message[1] if message else body[:200]


def without_trace(page):
    """A table that can't be shown has a Java stack trace. Only its first line counts."""
    return [re.sub(r"(java\.lang\.\w+: .*?) at [\w.$/]+\(.*", r"\1", token) for token in page]


def probes(path):
    """Parameters that no link has."""
    if match := re.fullmatch(r"(/history/.*?)/(jobs|stages)/|(/history/.*?)/jobs/job/\?id=\d+", path):
        kind = "Job" if match[2] == "jobs" else "Stage"
        names = ["active", "completed", "failed"] + (["pending", "skipped"] if kind == "Stage" else [])
        tags = [name + kind for name in names]
    elif re.fullmatch(r"/history/.*/StreamingQuery/", path):
        tags = ["active", "completed"]
        for tag in tags:
            for column in ("Name", "Status", "ID", "Run ID", "Start Time", "Duration", "Avg Input /sec", "Avg Process /sec", "Latest Batch", "Error"):
                yield from (f"{path}?{tag}.sort={urllib.parse.quote(column)}&{tag}.desc={desc}" for desc in ("true", "false"))
    elif re.fullmatch(r"/history/.*/(sqlserver|connect)/|/history/.*/(sqlserver|connect)/session/\?id=[^&]+(&userId=[^&]*)?", path):
        tags = ["sqlsessionstat"] if "/session/" in path else ["sqlstat", "sessionstat"]
        for tag in tags:
            for column in ("User", "IP", "JobID", "Job ID", "GroupID", "SQL Query ID", "Session ID", "Start Time", "Finish Time", "Close Time", "Execution Time",
                           "Duration", "Statement", "State", "Operation ID", "Job Tag", "Spark Session Tags", "Detail", "Total Execute", "ML Cache"):
                yield from (f"{path}{'&' if '?' in path else '?'}{tag}.sort={urllib.parse.quote(column)}&{tag}.desc={desc}" for desc in ("true", "false"))
        if "/session/" in path:
            yield from (path + "x", path.replace("id=", "id=x"), path.replace("userId=", "user="), path.replace("id=", "ib=", 1), path.split("&")[0])
    elif re.fullmatch(r"/history/.*/(SQL/execution|StreamingQuery/statistics)/\?id=[^&]+", path):
        yield from (path + "9", path + "x", path.replace("id=", "ib="), path + "&id=7")
        return
    elif re.fullmatch(r"/history/.*/storage/rdd/\?id=\d+", path):
        tags = ["block"]
    elif re.fullmatch(r"/history/.*/stages/stage/\?id=\d+&attempt=\d+", path):
        chart = "&task.eventTimelinePage"
        yield from (f"{path}{chart}Size={size}{chart}Number={number}" for size, number in ((1, 1), (2, 2), (3, 99), (0, 1), (7, -1)))
        for column in ("ID", "Index", "Host", "Launch Time", "Duration", "Scheduler Delay", "Status", "Nope"):
            yield from (f"{path}&task.sort={urllib.parse.quote(column)}&task.desc={desc}{chart}Size=5" for desc in ("true", "false"))
        yield from (f"{path}&{name}=x" for name in ("task.eventTimelinePageNumber", "task.eventTimelinePageSize", "task.desc", "task.pageSize", "id"))
        yield from (path.split("&")[0], path + "9", path.replace("id=", "id=9"), path.replace("id=", "ib="))
        return
    else:
        return
    between = "&" if "?" in path else "?"
    for tag in tags:
        for more in ("pageSize=2&{}.page=2", "pageSize=1&{}.page=11", "pageSize=0", "pageSize=-3", "page=99", "page=-1", "page=x",
                     "pageSize=x", "pageSize=2147483647", "desc=x", "desc=TRUE", "sort=Nope", "sort=Duration&other=a%26b",
                     "sort=Tasks%3A+Succeeded%2FTotal", "sort=Stages%3A%20Succeeded%2FTotal", "sort=%2544uration", "sort=50%25",
                     "sort=Description&{}.pageSize=3&a=1&b=2&c=%3Cx%3E&d=%27e%27&f=g+h&activeJob.x=1"):
            yield f"{path}{between}{tag}.{more.format(tag)}"


def fixed(apps):
    yield from ("/", "/?showIncomplete=true", "/?showIncomplete=x", "/nope", "/history", "/history/", "/history/nope", "/history/nope/x/")
    yield from ("/json", "/json/", "/static/nope", "/static/webui.css", "/history/nope/jobs/")
    # Both servers need the same folder in SPARK_LOG_DIR.
    yield from ("/logPage", "/logPage/", "/logPage/json/", "/log", "/log/?logType=nope", "/logPage/?logType=%3Cb%3E%26%27")
    for kind in ("out", "stdout", "stderr"):
        for more in ("", "&byteLength=0", "&byteLength=1", "&byteLength=-1", "&byteLength=x", "&byteLength=5000000", "&offset=0", "&offset=-7",
                     "&offset=7&byteLength=300", "&offset=99999999", "&offset=x", "&offset=99999999999999999999", "&offset=2990&byteLength=9000"):
            yield from (f"/{page}/?self&logType={kind}{more}" for page in ("logPage", "log"))
    for app in apps:
        base = f"/history/{urllib.parse.quote(app['id'])}"
        yield from (base + "/", f"{base}/?a=1", f"{base}/7", f"{base}/7/jobs/")
        attempts = [one["attemptId"] for one in app["attempts"] if "attemptId" in one]
        for root in [f"{base}/{attempt}" for attempt in attempts] or [base]:
            yield from (f"{root}/{page}/" for page in "jobs stages storage environment executors SQL sqlserver connect StreamingQuery".split())
            yield from (f"{root}/{page}" for page in ("jobs", "jobs?x=1", "foo", "foo/", "jobs/foo", "jobs/json", "jobs/json/", "jobs/job"))
            yield from (f"{root}/{page}" for page in ("jobs/job/", "jobs/job/?id=", "jobs/job/?id=x", "jobs/job/?id=99999", "jobs/job/?id=99999999999"))
            yield from (f"{root}/{page}" for page in ("stages/pool/", "stages/pool/?poolname=default", "stages/stage", "stages/stage/kill/", "jobs/hold/"))
            for page in ("SQL/execution", "sqlserver/session", "connect/session", "StreamingQuery/statistics"):
                yield from (f"{root}/{page}{more}" for more in ("", "/", "/?id=", "/?id=x", "/?id=99999", "/?id=99999999999999999999", "/json/"))
            queries = json.loads(get(ours, f"/api/v1/applications{root[8:]}/sql?details=false&planDescription=false&length=0")[3])
            yield from (f"{root}/SQL/execution/?id={query['id']}" for query in queries)
            yield from (f"{root}/{page}" for page in ("storage/rdd/", "storage/rdd/?id=99999", "storage/rdd/?id=x", "executors/threadDump/", "static/webui.css"))


apps = json.loads(get(spark, "/api/v1/applications?minDate=1960-01-01&minEndDate=1960-01-01")[3])
if only:
    apps = [app for app in apps if app["id"] == only] or sys.exit(f"Spark doesn't have {only}")
for app in apps:  # so that Spark has loaded each one, and doesn't redirect for that
    for attempt in app["attempts"]:
        get(spark, "/history/" + "/".join([app["id"], *([attempt["attemptId"]] if "attemptId" in attempt else [])]))
seen, kinds, waiting = set(), collections.Counter(), list(fixed(apps))
places, counts, asked = collections.defaultdict(list), collections.Counter(), 0
with ProcessPoolExecutor() as pool:
    for _ in range(DEPTH + 1):
        batch = []
        for path in waiting:
            page, _, query = path.partition("?")
            kind = re.sub(r"\d+", "0", page), *sorted({re.sub(r"\d+", "0", part.split("=")[0]) for part in query.split("&")})
            if path in seen or not pattern.search(path) or (only and path.startswith("/history/") and only not in path):
                continue
            seen.add(path)
            kinds[kind] += 1
            if kinds[kind] <= most:
                batch.append(path)
        waiting = []
        for path, (found, links) in zip(batch, pool.map(compare, batch, chunksize=8)):
            asked += 1
            waiting += sorted(links) + list(probes(path))
            for difference in found:
                key = re.sub(r"\d+", "0", difference)
                counts[key] += 1
                places[key].append((path, difference))
print(f"{asked} pages in {time.time() - start:.0f} s, {sum(counts.values())} differences of {len(counts)} kinds")
for key, count in counts.most_common(25):
    path, difference = places[key][0]
    print(f"\n{count} times, first at {path}\n{difference}")
sys.exit(bool(counts))
