// Opens pages of Spark's history server and of ours in a browser, uses them, and compares what they show.
//
// Usage: node tools/compare_browser.js SPARK_URL OUR_URL [most jobs and stages of each application] [only this application, or - for what belongs to none] [only paths with this pattern] [--json FILE]
// With --json it also writes all differences into the file, for `match.py`.
// Needs Playwright with Chromium.
const fs = require("fs");
const os = require("os");
const { chromium } = require("playwright");
const args = process.argv.slice(2);
const jsonAt = args.indexOf("--json");
const into = jsonAt >= 0 && args.splice(jsonAt, 2)[1];
const [spark, ours, most = "3", only, pattern = ""] = args;
const folder = fs.mkdtempSync(`${os.tmpdir()}/pictures-`);
// How long a value in the file for `match.py` can be.
const LONGEST = 4000;
const APP_PAGES = ["jobs/", "stages/", "storage/", "environment/", "executors/", "SQL/"];
/** The tabs that only some applications have, with what the links to their other pages start with. */
const TABS = { "StreamingQuery/": "StreamingQuery/statistics/?id=", "connect/": "connect/session/?", "sqlserver/": "sqlserver/session/?" };

/** The IDs of the Spark Connect sessions that never ended. */
const openSessions = new Set();

async function json(path) {
  const response = await fetch(spark + "/api/v1" + path);
  if (response.status === 404) return []; // as for a job without this kind
  if (!response.ok) throw new Error(`${path}: ${response.status}`); // else its pages would be left out
  return response.json();
}

/** The addresses that the links of a page have, or nothing if the application has no such page. */
async function links(path) {
  const response = await fetch(spark + path, { redirect: "manual" });
  if (!response.ok) return;
  const text = await response.text();
  return new Set([...text.matchAll(/href="([^"]*)"/g)].map((link) => link[1].replaceAll("&amp;", "&")));
}

async function pages() {
  const paths = only && only !== "-" ? [] : ["/", "/?showIncomplete=true"];
  for (const app of await json("/applications?minDate=1960-01-01&minEndDate=1960-01-01")) {
    if (only && app.id !== only) continue;
    for (const { attemptId } of app.attempts) {
      const id = attemptId ? `${app.id}/${attemptId}` : app.id;
      paths.push(...APP_PAGES.map((page) => `/history/${id}/${page}`));
      const newest = (list) => list.slice(0, Number(most));
      for (const job of newest(await json(`/applications/${id}/jobs`))) paths.push(`/history/${id}/jobs/job/?id=${job.jobId}`);
      for (const stage of newest(await json(`/applications/${id}/stages`))) {
        paths.push(`/history/${id}/stages/stage/?id=${stage.stageId}&attempt=${stage.attemptId}`);
      }
      for (const rdd of newest(await json(`/applications/${id}/storage/rdd`))) paths.push(`/history/${id}/storage/rdd/?id=${rdd.id}`);
      for (const query of newest(await json(`/applications/${id}/sql?details=false&length=100000`))) paths.push(`/history/${id}/SQL/execution/?id=${query.id}`);
      for (const [tab, details] of Object.entries(TABS)) {
        const inTab = await links(`/history/${id}/${tab}`);
        if (!inTab) continue;
        if (tab === "connect/") for (const one of await json(`/applications/${id}/connect/sessions`)) if (!one.finishTimestamp) openSessions.add(one.sessionId);
        paths.push(`/history/${id}/${tab}`, ...newest([...inTab].filter((link) => link.startsWith(`/history/${id}/${details}`))));
      }
    }
  }
  return paths.filter((path) => path.match(pattern));
}

/** The text without what must differ: the address of the server, IDs that are new on each page, and
 *  parts of a pixel, as the timeline of a task that never ended reaches until now. */
const clean = (text, origin) => text.replaceAll(origin, "").replace(/-?\d+\.\d+px/g, (size) => `${Math.round(parseFloat(size))}px`).replace(/\b[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}\b/g, "ID");

/** Makes the time and random numbers the same on both servers, and the widths of tables too: a picture of the whole page
 *  makes the window larger, and the tables would work them out again while it is taken. Runs in the browser. */
function repeatable() {
  window.addEventListener("resize", (event) => event.isTrusted && event.stopImmediatePropagation(), true);
  let last = 1;
  Math.random = () => (last = (last * 48271) % 2147483647) / 2147483647;
}

/** The elements and texts of the page, and for each text in a table what is around it. Runs in the browser. */
function shown() {
  // Spark lists its default settings in any order. `compare_pages.py` compares them.
  const LEFT_OUT = "script, link, meta, #spark-config-defaults";
  const lines = [];
  const places = [];
  /** The heading of the column, and whether it's the row of a Spark Connect session that never ended, which has a cell for its end. */
  const place = (cell) => {
    const heads = [...(cell?.closest("table").tHead?.rows[0]?.cells ?? [])].map((head) => head.textContent.replace(/[▾▴]/g, "").trim());
    if (!cell || heads.length !== cell.parentNode.cells.length) return;
    const end = heads.indexOf("Finish Time");
    return { column: heads[cell.cellIndex], open: end >= 0 && !cell.parentNode.cells[end].textContent.trim() };
  };
  (function add(node, depth) {
    if (node.nodeType === Node.TEXT_NODE) {
      const text = node.data.replace(/\s+/g, " ").trim();
      if (text) places[lines.push(" ".repeat(depth) + text) - 1] = place(node.parentNode.closest("td"));
    } else if (node.nodeType === Node.ELEMENT_NODE && !node.matches(LEFT_OUT) && (node.offsetParent || !node.matches(".vis-timeline"))) {
      const names = [...node.attributes].map((one) => {
        const value = one.name === "class" ? [...node.classList].sort().join(" ") : one.value;
        return `${one.name}="${value.replace(/\s+/g, " ").trim()}"`;
      });
      lines.push(" ".repeat(depth) + [node.tagName.toLowerCase(), ...names.sort()].join(" "));
      node.childNodes.forEach((child) => add(child, depth + 1));
    }
  })(document.documentElement, 0);
  return { text: lines.join("\n"), places };
}

/** Works out the widths of columns again. Those from while the page loads depend on what was there first. Not for tables
 *  that say their widths, as each time would add elements. Runs in the browser. */
function settle() {
  const tables = window.jQuery?.fn.dataTable?.tables({ visible: true }) ?? [];
  for (const table of tables) {
    const one = window.jQuery(table).DataTable();
    if (!one.settings()[0].aoColumns.some((column) => column.sWidthOrig)) one.columns.adjust();
  }
}

/** What a page shows at first and after each step. */
async function visit(browser, origin, path) {
  const context = await browser.newContext({ viewport: { width: 1400, height: 1000 }, timezoneId: "America/New_York", reducedMotion: "reduce" });
  const page = await context.newPage();
  await page.clock.setFixedTime("2027-01-01T00:00:00Z");
  await page.addInitScript(repeatable);
  const problems = [];
  page.on("console", (message) => message.type() === "error" && problems.push(clean(`${message.text().split("\n")[0]} ${message.location().url}`, origin)));
  page.on("pageerror", (error) => problems.push(clean(error.message, origin)));
  // The page itself only knows whether the network was idle once.
  const requests = new Set();
  page.on("request", (one) => requests.add(one));
  for (const end of ["requestfinished", "requestfailed"]) page.on(end, (one) => requests.delete(one));
  const [steps, begin] = [[], Date.now()];
  let failed, status;
  const record = async (name, withPicture = true) => {
    // Timelines draw in steps. A folded one does not draw.
    for (let [before, now] = [null, ""]; before !== now; ) {
      await page.waitForTimeout(60);
      await page.waitForLoadState("networkidle");
      for (const end = Date.now() + 30000; requests.size; await page.waitForTimeout(20)) {
        if (Date.now() > end) throw new Error(`no answer: ${[...requests][0].url()}`);
      }
      await page.waitForFunction(() => ![...document.querySelectorAll(".vis-timeline")].some((one) => one.offsetParent && one.style.visibility === "hidden"));
      await page.evaluate(settle);
      [before, now] = [now, (await page.evaluate(shown)).text];
    }
    // The server's clock is on the list of applications.
    await page.evaluate(() => document.getElementById("last-updated")?.replaceChildren("NOW"));
    const { text, places } = await page.evaluate(shown);
    const lines = clean(text, origin).split("\n");
    const picture = withPicture ? await page.screenshot({ fullPage: true, animations: "disabled" }) : Buffer.alloc(0);
    steps.push({ name, lines, places, picture });
  };
  try {
    status = (await page.goto(origin + path)).status();
    await record("open");
    for (const name of ["expand-dag-viz", "expand-application-timeline", "expand-job-timeline", "expand-task-assignment-timeline", "expand-additional-metrics"]) {
      const links = page.locator("." + name);
      if (await links.count()) {
        await links.first().click();
        await record(name);
        // Later steps would only find that it sometimes draws its axis in another way.
        if (name.endsWith("-timeline")) await links.first().click();
      }
    }
    for (const box of await page.locator("input[type=checkbox]:visible").all()) await box.click();
    if (await page.locator("input[type=checkbox]:visible").count()) await record("all boxes");
    for (const name of ["#plan-viz-graph g.node", "#plan-viz-graph g.cluster"]) {
      const parts = page.locator(name);
      for (const at of new Set([0, (await parts.count()) - 1])) {
        if (at < 0 || !(await parts.count())) continue;
        await parts.nth(at).dispatchEvent("click");
        await record(`${name} ${at}`);
      }
    }
    if (await page.locator("#plan-viz-search-toggle:visible").count()) {
      await page.locator("#plan-viz-search-toggle").click();
      for (const text of ["Scan", "nothing has this", "e"]) {
        await page.locator("#plan-viz-search-input").fill(text);
        await record(`search the plan for "${text}"`);
      }
      await page.locator("#plan-viz-search-next").click();
      await record("next in the plan");
      await page.locator("#plan-viz-zoom-out").click();
      await record("zoom out");
    }
    for (const name of ["[onclick]:not(.collapse-table, .expand-dag-viz, a, button)", ".collapse-table, [data-collapse-name]"]) {
      const headings = await page.locator(`:is(${name}):visible`).all();
      // Not with the mouse, because the closed timeline can lie over one.
      for (const heading of headings) await heading.evaluate((one) => one.click());
      if (headings.length) await record(`click ${name}`);
      for (const heading of headings) if (await heading.isVisible()) await heading.evaluate((one) => one.click());
      if (headings.length) await record(`click ${name} again`);
    }
    const tables = page.locator("table.dataTable:visible");
    for (let at = 0; at < (await tables.count()); at++) {
      const table = tables.nth(at);
      const id = await table.getAttribute("id");
      for (let column = 0; column < (await table.locator("thead th").count()); column++) {
        for (const order of ["first", "second"]) {
          await table.locator("thead th").nth(column).click({ position: { x: 5, y: 5 } });
          await record(`${id}: sort column ${column}, ${order} click`, false);
        }
      }
      const search = page.locator(`#${id}_filter input`);
      if (await search.count()) {
        for (const text of ["1", "driver", "nothing has this", ""]) {
          await search.fill(text);
          // The table of tasks only looks when a key goes up. Tables that ask the server wait before that.
          await search.press("End");
          await page.waitForFunction(([id, text]) => window.jQuery(`#${id}`).DataTable().search() === text, [id, text]);
          await record(`${id}: search "${text}"`);
        }
      }
      const next = page.locator(`#${id}_paginate .next:not(.disabled) a`);
      if (await next.count()) {
        await next.first().click();
        await record(`${id}: next page`);
      }
    }
  } catch (error) {
    failed = String(error).split("\n")[0].replaceAll(origin, "");
  }
  await context.close();
  return { steps, problems, failed, status, begin };
}

/** Whether two pictures look the same. The edges of shapes can have slightly other shades. */
async function alike(canvas, pictures) {
  if (pictures[0].equals(pictures[1])) return true;
  return canvas.evaluate(async (sources) => {
    const [one, two] = await Promise.all(sources.map(async (source) => {
      const image = await createImageBitmap(await (await fetch(source)).blob());
      const context = new OffscreenCanvas(image.width, image.height).getContext("2d");
      context.drawImage(image, 0, 0);
      return context.getImageData(0, 0, image.width, image.height).data;
    }));
    return one.length === two.length && one.every((shade, at) => Math.abs(shade - two[at]) <= 64);
  }, pictures.map((picture) => `data:image/png;base64,${picture.toString("base64")}`));
}

/** Both values from shortly before their first difference, and whether something was left out. */
function short(a, b) {
  if (Math.max(a.length, b.length) <= LONGEST) return { spark: a, ours: b, cut: false };
  let first = 0;
  while (first < Math.min(a.length, b.length) && a[first] === b[first]) first++;
  const begin = Math.max(first - 200, 0);
  return { spark: a.slice(begin, begin + LONGEST), ours: b.slice(begin, begin + LONGEST), cut: true };
}

/** What a line of a page is, for the list of reviewed differences. The page of a session doesn't tell whether it ended. */
function what(name, path, line, place) {
  const session = path.includes("/connect/session/?") && new URLSearchParams(path.split("?")[1]).get("id");
  const open = place ? place.open && place.column === "Total Execute" : openSessions.has(session) && /Total run \d+ Request/.test(line);
  const column = place?.column ? `${name}, in the column "${place.column}"` : name;
  return open && path.includes("/connect/") ? `${column}, of a session that never ended` : column;
}

/** Whether a line only has how long something has lasted until now, in milliseconds: it began then, says the same row of the table. */
function isAge({ lines, begin }, at) {
  const number = (line) => Number(line?.match(/^\s*td sorttable_customkey="(\d+)"$/)?.[1]);
  const now = (start) => start + number(lines[at]) >= begin - 2000 && start + number(lines[at]) <= Date.now() + 2000;
  for (let above = at - 1; above >= 0 && !/^\s*tr( |$)/.test(lines[above]); above--) if (now(number(lines[above]))) return true;
  return false;
}

/** What differs, each with both values. A difference that stays on the page in later steps is there once. */
async function differences(canvas, path, theirs, our) {
  if (theirs.failed || our.failed) return [{ what: "could not be used", spark: String(theirs.failed), ours: String(our.failed) }];
  const errors = [theirs, our].map(({ problems }) => problems.sort().join("\n"));
  const failures = errors[0] === errors[1] ? [] : [{ what: "errors", ...short(...errors) }];
  // An error page has nothing in common with the page.
  if (theirs.status !== our.status) return failures.length ? failures : [{ what: "status", spark: String(theirs.status), ours: String(our.status) }];
  if (theirs.steps.length !== our.steps.length) return [...failures, { what: "steps", spark: String(theirs.steps.length), ours: String(our.steps.length) }];
  const found = new Map();
  const add = (what, spark, ours, more) => {
    const key = JSON.stringify([spark, ours, more]);
    if (!found.has(key)) found.set(key, { what, ...short(spark, ours), ...more });
  };
  for (const [at, { name, lines, places, picture }] of theirs.steps.entries()) {
    const mine = our.steps[at];
    const other = lines.flatMap((line, at) => (line === mine.lines[at] || (isAge({ lines, begin: theirs.begin }, at) && isAge({ lines: mine.lines, begin: our.begin }, at)) ? [] : [at]));
    if (lines.length !== mine.lines.length) {
      const from = Math.max((other[0] ?? lines.length) - 2, 0);
      const part = (all) => all.slice(from).join("\n");
      add(name, part(lines), part(mine.lines));
    } else if (other.length) {
      for (const at of other) add(what(name, path, lines[at], places[at]), lines[at], mine.lines[at]);
    } else if (!(await alike(canvas, [picture, mine.picture]))) {
      const file = `${folder}/${path.replace(/\W+/g, "_")}`;
      fs.writeFileSync(`${file}.spark.png`, picture);
      fs.writeFileSync(`${file}.ours.png`, mine.picture);
      add(name, "another picture", "another picture", { pictures: [`${file}.spark.png`, `${file}.ours.png`] });
    }
  }
  return [...failures, ...found.values()];
}

(async () => {
  const start = Date.now();
  const browser = await chromium.launch();
  const canvas = await browser.newPage();
  const waiting = await pages();
  let [count, steps, bad] = [0, 0, 0];
  const every = [];
  const work = async () => {
    for (let path = waiting.shift(); path; path = waiting.shift()) {
      let theirs, our, found;
      // Timelines and the widths of columns are not always the same, not even on the same server.
      for (let attempt = 0; attempt < 5 && (attempt === 0 || found.length); attempt++) {
        [theirs, our] = await Promise.all([visit(browser, spark, path), visit(browser, ours, path)]);
        found = await differences(canvas, path, theirs, our);
      }
      count += 1;
      steps += theirs.steps.length;
      if (found.length) {
        bad += 1;
        every.push(...found.map((one) => ({ path, ...one })));
        for (const { what, spark, ours, pictures = "" } of found.slice(0, 3)) console.log(`${path}\n${what}:\n${spark}\n  /\n${ours}\n${pictures}`);
      }
    }
  };
  await Promise.all([work(), work(), work()]);
  await browser.close();
  if (into) fs.writeFileSync(into, JSON.stringify({ checked: count, views: steps, found: every }));
  console.log(`${count} pages in ${Math.round((Date.now() - start) / 1000)} s, ${steps} views, ${bad} pages differ`);
  process.exitCode = bad ? 1 : 0;
})();
