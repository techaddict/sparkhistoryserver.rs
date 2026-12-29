"""Follows every link on two history servers and lists each difference between their pages.
Usage: compare_pages.py SPARK_URL OUR_URL [most pages of one kind, 400] [only this application, or - for what belongs to none] [only pages with this pattern] [--json FILE]
With --json it also writes all differences into the file, for `match.py`.
Needs: pip install selectolax"""
import base64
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

args = sys.argv[1:]
into = args.pop(args.index("--json") + 1) if "--json" in args else None
args = [arg for arg in args if arg != "--json"]
spark, ours = (url.rstrip("/") for url in args[:2])
most = int(args[2]) if len(args) > 2 else 400
only = args[3] if len(args) > 3 else None
pattern = re.compile(args[4] if len(args) > 4 else "")
# How many links away from the pages that it starts with. Tables link to ever more sortings.
DEPTH = 3
# How many lines of a page are compared at once after a difference, how many differences of a page are listed, and how long each can be.
WINDOW, MOST_PARTS, LONGEST = 600, 200, 4000
start = time.time()
# These don't start a new line or box, so a space next to them can be seen.
INLINE = {"a", "b", "br", "i", "span", "strong", "sup"}
DURATION = re.compile(r"(?=\d)(?:(\d+) years?)? *(?:(\d+) weeks?)? *(?:(\d+) days?)? *(?:(\d+) hours?)? *(?:(\d+) minutes?)? *(?:(\d+) seconds?)?")
SECONDS = [365 * 86400, 7 * 86400, 86400, 3600, 60, 1]


def get(server, path):
    path = re.sub(r"[^!-~]", lambda char: urllib.parse.quote(char[0]), path)  # as a browser does
    host = urllib.parse.urlsplit(server).netloc
    connection = http.client.HTTPConnection(host, timeout=600)
    connection.request("GET", path)
    response = connection.getresponse()
    body = response.read().decode(errors="replace")
    connection.close()
    target = response.headers["Location"]
    if target:
        target = urllib.parse.urljoin(server + path, target).replace(server, "")
    return response.status, target, {name.lower(): value for name, value in response.headers.items()}, body


DATE = re.compile(r"\b\d{4}/\d\d/\d\d \d\d:\d\d:\d\d\b")
MILLIS = re.compile(r"\b\d{13}\b")


def moment(date, shift):
    return time.mktime(time.strptime(date, "%Y/%m/%d %H:%M:%S")) - shift


def shift_of(page):
    """How many seconds the clock on this page is ahead of ours, as the server can be in another time zone. The end of a
    page of an application has its start twice, also as a number."""
    for at, token in enumerate(page):
        if found := re.search(r'data-start-time="(\d+)"', token):
            dates = DATE.findall("".join(page[max(at - 4, 0):at]))
            return moment(dates[-1], 0) - int(found[1]) // 1000 if dates else 0
    return 0


def moments(text, shift):
    """Hides times that are now, because the two servers answer one after the other."""
    def number(match):
        return "NOW" if abs(int(match[0]) / 1000 - time.time()) < 3600 else match[0]

    def date(match):
        return "NOW" if abs(moment(match[0], shift) - time.time()) < 3600 else match[0]

    return DATE.sub(date, MILLIS.sub(number, text))


AGE = re.compile(r'(?<=sorttable_customkey=")\d+(?=")')
SHORT = re.compile(r"(\d+(?:\.\d)?) (s|min|h)")


def lasted(text):
    """How many seconds a text says that something lasted, and how many that can be wrong by."""
    if match := AGE.search(text):
        return int(match[0]) / 1000, 0
    if match := SHORT.fullmatch(text):
        unit = {"s": 1, "min": 60, "h": 3600}[match[2]]
        return float(match[1]) * unit, unit / 10 if "." in match[1] else unit
    if match := DURATION.fullmatch(text):
        length = sum(int(count or 0) * unit for count, unit in zip(match.groups(), SECONDS))
        # Only the three largest units are there.
        return length, 1 if length < 86400 else 60 if length < 7 * 86400 else 3600 if length < 365 * 86400 else 86400
    return None


def around(page, at):
    """The row of a table that a token is in, or else what is near it."""
    for start in range(at, max(at - 400, 0), -1):
        if page[start].startswith(("</tr", "</table", "<table")):
            break
        if page[start].startswith("<tr"):
            end = next((end for end in range(at, len(page)) if page[end] == "</tr>"), len(page))
            return page[start:end]
    return page[max(at - 12, 0):at + 12]


def is_age(page, at, begin, shift):
    """Whether this is how long something has lasted until now: it began then, says a time next to it. How long something
    took that has ended does not reach until now."""
    if not (found := lasted(page[at])):
        return False
    length, wrong = found
    near = around(page, at)
    starts = [moment(date, shift) for text in near for date in DATE.findall(text)] + [int(number) / 1000 for text in near for number in MILLIS.findall(text)]
    # The times have no parts of a second.
    return any(begin - start - wrong - 2 <= length <= time.time() - start + wrong + 2 for start in starts)


def hide_ages(pages, begin, shifts):
    """Hides how long something has lasted that still runs, which can change between the two answers."""
    if len(pages[0]) != len(pages[1]):
        return
    for at, texts in enumerate(zip(*pages)):
        # The number that a table is sorted by is in a tag. The rest of that must be the same.
        rest = [AGE.sub("", text) if text.startswith("<") else "" for text in texts]
        if texts[0] != texts[1] and rest[0] == rest[1] and all(is_age(page, at, begin, shift) for page, shift in zip(pages, shifts)):
            pages[1][at] = texts[0]


def never_ended(pages, at, our_at, path):
    """Whether this is only the number of operations of a Spark Connect session that never ended, and Spark's is not
    larger. The list of sessions has a cell for the end. The page of one doesn't tell, so this asks the REST API."""
    numbers = [re.fullmatch(r"(.*Total run (?=\d+ Request)|)(\d+)( Request\(s\)|)", page[one]) for page, one in zip(pages, (at, our_at))]
    if "/connect/" not in path or None in numbers or int(numbers[0][2]) > int(numbers[1][2]):
        return False
    if page_of := re.match(r"/history/([^?]+)/connect/session/\?", path):
        query = urllib.parse.parse_qs(path.partition("?")[2])
        status, _, _, body = get(spark, f"/api/v1/applications/{page_of[1]}/connect/sessions")
        ends = [one["finishTimestamp"] for one in json.loads(body) if [one["sessionId"]] == query.get("id") and user(one) == query.get("userId", [""])[0].rstrip("=")] if status == 200 else []
        return bool(numbers[0][1]) and bool(ends) and not any(ends)
    return all(is_open_session(page, one) for page, one in zip(pages, (at, our_at)))


def user(session):
    return base64.urlsafe_b64encode(session["userId"].encode()).decode().rstrip("=")


def is_open_session(page, at):
    """Whether this is in the column "Total Execute", in a row without a "Finish Time"."""
    row = next((start for start in range(at, 0, -1) if page[start].startswith("<tr")), 0)
    table = next((start for start in range(row, 0, -1) if page[start].startswith("<table")), 0)
    heads = [start for start in range(table, row) if page[start].startswith("<th ") or page[start] == "<th>"]
    names = [" ".join(text for text in page[start:end] if not text.startswith("<")).strip(" ▾▴") for start, end in zip(heads, [*heads[1:], row])]
    cells = [start for start in range(row, next((end for end in range(at, len(page)) if page[end] == "</tr>"), len(page))) if re.match("<td[ >]", page[start])]
    if len(cells) != len(names) or not {"Finish Time", "Total Execute"} <= set(names):
        return False
    return cells[names.index("Total Execute")] == at - 1 and page[cells[names.index("Finish Time")] + 1] == "</td>"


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
                text(node.text_content or "")
            elif not node.tag.startswith("-") and node.tag != "_comment":
                if "class" in node.attributes:
                    node.attrs["class"] = " ".join(sorted((node.attributes["class"] or "").split()))
                values = {name: (value or "").replace(nonce, "NONCE") for name, value in node.attributes.items()}
                out.append(f"<{node.tag}" + "".join(f' {k}="{v}"' for k, v in sorted(values.items())) + ">")
                if node.tag == "script":
                    out.extend(script(node.text() or "").split("\n"))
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


def checked(path):
    """What `compare` finds, short enough for a report."""
    found, links = compare(path)
    return [(what, *short(a, b)) for what, a, b in found], links


def short(a, b):
    """Both values from shortly before their first difference, and whether something was left out."""
    if max(len(a), len(b)) <= LONGEST:
        return a, b, False
    first = next((at for at, pair in enumerate(zip(a, b)) if pair[0] != pair[1]), min(len(a), len(b)))
    begin = max(first - 200, 0)
    return a[begin:begin + LONGEST], b[begin:begin + LONGEST], True


def compare(path):
    """The differences of one page, each with what differs and both values, and the links on it."""
    begin = time.time()
    (code, target, headers, body), (our_code, our_target, our_headers, our_body) = (get(server, path) for server in (spark, ours))
    found = []
    if (code, target) != (our_code, our_target):
        return [("answer", f"{code} {target or error(body)}", f"{our_code} {our_target or error(our_body)}")], set()
    nonces = []
    for one in (headers, our_headers):
        policy = one.get("content-security-policy", "")
        nonces.append((re.findall(r"nonce-([^']+)", policy) or ["no nonce"])[0])
        one["content-security-policy"] = policy.replace(nonces[-1], "NONCE")
    for name in ("content-type", "content-security-policy", "x-frame-options", "x-xss-protection", "x-content-type-options"):
        if code == 200 and headers.get(name) != our_headers.get(name):
            found.append((name, str(headers.get(name)), str(our_headers.get(name))))
    if code != 200:
        if error(body) != error(our_body):
            found.append(("message", error(body), error(our_body)))
        return found, set()
    if headers.get("content-type", "").startswith("text/plain"):
        first = next((at for at, pair in enumerate(zip(body, our_body)) if pair[0] != pair[1]), min(len(body), len(our_body)))
        part = slice(max(first - 40, 0), first + 80)
        return found + ([] if body == our_body else [("text", body[part], our_body[part])]), set()
    pages = [tokens(*page) for page in ((body, nonces[0]), (our_body, nonces[1]))]
    pages = [without_trace(page) for page in pages]
    if pages[0] != pages[1]:
        shifts = [shift_of(page) for page in pages]
        hide_ages(pages, begin, shifts)
        found += parts(*([moments(text, shift) for text in page] for page, shift in zip(pages, shifts)), path)
    links = set()
    for node in LexborHTMLParser(body).css("a[href], form[action]"):
        link = urllib.parse.urljoin(path, node.attributes.get("href") or node.attributes.get("action") or "")
        link = urllib.parse.urldefrag(link)[0]
        if link.startswith("/") and not link.startswith("/api/"):
            links.add(link.replace(" ", "%20"))
    return found, links


def parts(a, b, path):
    """The places where two pages differ, each with two lines before and after it."""
    at, our_at = 0, 0
    for _ in range(MOST_PARTS):
        same = next((n for n, pair in enumerate(zip(a[at:], b[our_at:])) if pair[0] != pair[1]), min(len(a) - at, len(b) - our_at))
        at, our_at = at + same, our_at + same
        if at == len(a) and our_at == len(b):
            return
        # `difflib` is slow on long pages, so it gets the next part only.
        blocks = difflib.SequenceMatcher(None, a[at:at + WINDOW], b[our_at:our_at + WINDOW]).get_matching_blocks()
        # A few tags are the same anywhere.
        after = next((block for block in blocks if block.size >= 6), None)
        end, our_end = (at + after.a, our_at + after.b) if after else (len(a), len(b))
        one = end - at == our_end - our_at == 1
        what = "content of a session that never ended" if one and never_ended((a, b), at, our_at, path) else "content"
        yield what, *("\n".join(page[max(start - 2, 0):stop + 2]) for page, start, stop in ((a, at, end), (b, our_at, our_end)))
        at, our_at = end, our_end
    if a[at:] != b[our_at:]:
        yield "content after too many differences", *("\n".join(page[start:]) for page, start in ((a, at), (b, our_at)))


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
if only == "-":
    apps = []
elif only:
    apps = [app for app in apps if app["id"] == only] or sys.exit(f"Spark doesn't have {only}")
for app in apps:  # so that Spark has loaded each one, and doesn't redirect for that
    for attempt in app["attempts"]:
        get(spark, "/history/" + "/".join([app["id"], *([attempt["attemptId"]] if "attemptId" in attempt else [])]))
seen, kinds, waiting = set(), collections.Counter(), list(fixed(apps))
places, counts, asked, every = {}, collections.Counter(), 0, []
with ProcessPoolExecutor() as pool:
    for _ in range(DEPTH + 1):
        batch = []
        for path in waiting:
            page, _, query = path.partition("?")
            kind = re.sub(r"\d+", "0", page), *sorted({re.sub(r"\d+", "0", part.split("=")[0]) for part in query.split("&")})
            if path in seen or not pattern.search(path) or (only and path.startswith("/history/") and urllib.parse.quote(only) not in path):
                continue
            seen.add(path)
            kinds[kind] += 1
            if kinds[kind] <= most:
                batch.append(path)
        waiting = []
        for path, (found, links) in zip(batch, pool.map(checked, batch, chunksize=8)):
            asked += 1
            waiting += sorted(links) + list(probes(path))
            for what, a, b, cut in found:
                key = tuple(re.sub(r"\d+", "0", text) for text in (what, a, b))
                counts[key] += 1
                places.setdefault(key, (path, what, a, b))
                every.append({"path": path, "what": what, "spark": a, "ours": b, "cut": cut})
if into:
    with open(into, "w") as file:
        json.dump({"checked": asked, "found": every}, file)
print(f"{asked} pages in {time.time() - start:.0f} s, {sum(counts.values())} differences of {len(counts)} kinds")
for key, count in counts.most_common(25):
    path, what, a, b = places[key]
    lines = list(difflib.unified_diff(a.split("\n"), b.split("\n"), lineterm="", n=2))[3:40] if what == "content" else [f"{a}  /  {b}"]
    print(f"\n{count} times, first at {path}\n{what}:", *lines, sep="\n")
sys.exit(bool(counts))
