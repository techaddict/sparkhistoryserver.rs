// Opens pages of Spark's history server and of ours in a browser, uses them, and compares what they show.
//
// Usage: node tools/compare_browser.js SPARK_URL OUR_URL [most jobs and stages of each application] [only this application] [only paths with this pattern]
// Needs Playwright with Chromium.
const fs = require("fs");
const os = require("os");
const { chromium } = require("playwright");
const [spark, ours, most = "3", only, pattern = ""] = process.argv.slice(2);
const folder = fs.mkdtempSync(`${os.tmpdir()}/pictures-`);
const APP_PAGES = ["jobs/", "stages/", "storage/", "environment/", "executors/", "SQL/"];
/** The tabs that only some applications have, with what the links to their other pages start with. */
const TABS = { "StreamingQuery/": "StreamingQuery/statistics/?id=", "connect/": "connect/session/?", "sqlserver/": "sqlserver/session/?" };

async function json(path) {
  const response = await fetch(spark + "/api/v1" + path);
  return response.ok ? response.json() : [];
}

/** The addresses that the links of a page have, or nothing if the application has no such page. */
async function links(path) {
  const response = await fetch(spark + path, { redirect: "manual" });
  if (!response.ok) return;
  const text = await response.text();
  return new Set([...text.matchAll(/href="([^"]*)"/g)].map((link) => link[1].replaceAll("&amp;", "&")));
}

async function pages() {
  const paths = ["/", "/?showIncomplete=true"];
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
        paths.push(`/history/${id}/${tab}`, ...newest([...inTab].filter((link) => link.startsWith(`/history/${id}/${details}`))));
      }
    }
  }
  return paths.filter((path) => path.match(pattern));
}

/** The text without what must differ: the address of the server, and IDs that are new on each page. */
const clean = (text, origin) => text.replaceAll(origin, "").replace(/\b[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}\b/g, "ID");

/** Makes the time and random numbers the same on both servers. Runs in the browser. */
function repeatable() {
  let last = 1;
  Math.random = () => (last = (last * 48271) % 2147483647) / 2147483647;
}

/** The elements and texts of the page. Runs in the browser. */
function shown() {
  // Spark lists its default settings in any order. `compare_pages.py` compares them.
  const LEFT_OUT = "script, link, meta, #spark-config-defaults";
  const lines = [];
  (function add(node, depth) {
    if (node.nodeType === Node.TEXT_NODE) {
      const text = node.data.replace(/\s+/g, " ").trim();
      if (text) lines.push(" ".repeat(depth) + text);
    } else if (node.nodeType === Node.ELEMENT_NODE && !node.matches(LEFT_OUT) && (node.offsetParent || !node.matches(".vis-timeline"))) {
      const names = [...node.attributes].map((one) => {
        const value = one.name === "class" ? [...node.classList].sort().join(" ") : one.value;
        return `${one.name}="${value.replace(/\s+/g, " ").trim()}"`;
      });
      lines.push(" ".repeat(depth) + [node.tagName.toLowerCase(), ...names.sort()].join(" "));
      node.childNodes.forEach((child) => add(child, depth + 1));
    }
  })(document.documentElement, 0);
  return lines.join("\n");
}

/** What a page shows at first and after each step. */
async function visit(browser, origin, path) {
  const context = await browser.newContext({ viewport: { width: 1400, height: 1000 }, timezoneId: "America/New_York", reducedMotion: "reduce" });
  const page = await context.newPage();
  await page.clock.setFixedTime("2027-01-01T00:00:00Z");
  await page.addInitScript(repeatable);
  const problems = [];
  page.on("console", (message) => message.type() === "error" && problems.push(clean(message.text().split("\n")[0], origin)));
  page.on("pageerror", (error) => problems.push(clean(error.message, origin)));
  const steps = [];
  let failed;
  const record = async (name, withPicture = true) => {
    // Tables wait before they search, and timelines draw in steps. A folded one does not draw.
    for (let [before, now] = [null, ""]; before !== now; ) {
      await page.waitForTimeout(60);
      await page.waitForLoadState("networkidle");
      await page.waitForFunction(() => ![...document.querySelectorAll(".vis-timeline")].some((one) => one.offsetParent && one.style.visibility === "hidden"));
      [before, now] = [now, await page.evaluate(shown)];
    }
    // The server's clock is on the list of applications.
    await page.evaluate(() => document.getElementById("last-updated")?.replaceChildren("NOW"));
    const lines = clean(await page.evaluate(shown), origin).split("\n");
    const picture = withPicture ? await page.screenshot({ fullPage: true, animations: "disabled" }) : Buffer.alloc(0);
    steps.push({ name, lines, picture });
  };
  try {
    await page.goto(origin + path);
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
      for (const heading of headings) await heading.click({ position: { x: 5, y: 5 } });
      if (headings.length) await record(`click ${name}`);
      for (const heading of headings) if (await heading.isVisible()) await heading.click({ position: { x: 5, y: 5 } });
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
  return { steps, problems, failed };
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

async function difference(canvas, path, theirs, our) {
  if (theirs.failed || our.failed) return `could not be used: ${theirs.failed}  /  ${our.failed}`;
  if (JSON.stringify(theirs.problems.sort()) !== JSON.stringify(our.problems.sort())) {
    return `errors: ${theirs.problems.slice(0, 3)}  /  ${our.problems.slice(0, 3)}`;
  }
  if (theirs.steps.length !== our.steps.length) return `${theirs.steps.length}  /  ${our.steps.length} steps`;
  for (const [at, { name, lines, picture }] of theirs.steps.entries()) {
    const mine = our.steps[at];
    const line = lines.findIndex((line, at) => line !== mine.lines[at]);
    if (line >= 0 || lines.length !== mine.lines.length) {
      const from = Math.max(line - 2, 0);
      const part = (all) => all.slice(from, from + 6).join("\n").slice(0, 1200);
      return `${name}:\n${part(lines)}\n  /\n${part(mine.lines)}`;
    }
    if (!(await alike(canvas, [picture, mine.picture]))) {
      const file = `${folder}/${path.replace(/\W+/g, "_")}`;
      fs.writeFileSync(`${file}.spark.png`, picture);
      fs.writeFileSync(`${file}.ours.png`, mine.picture);
      return `${name}: the pictures ${file}.*.png differ`;
    }
  }
}

(async () => {
  const start = Date.now();
  const browser = await chromium.launch();
  const canvas = await browser.newPage();
  const waiting = await pages();
  let [count, steps, bad] = [0, 0, 0];
  const work = async () => {
    for (let path = waiting.shift(); path; path = waiting.shift()) {
      let theirs, our, found;
      // Timelines and the widths of columns are not always the same, not even on the same server.
      for (let attempt = 0; attempt < 5 && (attempt === 0 || found); attempt++) {
        [theirs, our] = await Promise.all([visit(browser, spark, path), visit(browser, ours, path)]);
        found = await difference(canvas, path, theirs, our);
      }
      count += 1;
      steps += theirs.steps.length;
      if (found) {
        bad += 1;
        console.log(`${path}\n${found}\n`);
      }
    }
  };
  await Promise.all([work(), work(), work()]);
  await browser.close();
  console.log(`${count} pages in ${Math.round((Date.now() - start) / 1000)} s, ${steps} views, ${bad} pages differ`);
  process.exitCode = bad ? 1 : 0;
})();
