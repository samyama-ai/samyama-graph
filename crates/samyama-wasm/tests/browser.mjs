// Uses the page as a person would, in a real browser (HW-14, #1692): the sample
// graph loads, every query answers what the native engine answered, a long query
// can be stopped, files open, and nothing leaves the page's own origin.
//
//   node browser.mjs <directory build.sh wrote> [chromium|firefox|webkit ...]
//
// `playwright` is found from the working directory, or through NODE_PATH.
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { basename, extname, join, resolve } from "node:path";

const dir = resolve(process.argv[2]);
const names = process.argv.length > 3 ? process.argv.slice(3) : ["chromium"];
const playwright = createRequire(join(process.cwd(), "x.js"))("playwright");

const TYPES = { ".html": "text/html", ".js": "text/javascript", ".css": "text/css", ".wasm": "application/wasm" };
const server = createServer(async (req, res) => {
  const file = basename(new URL(req.url, "http://localhost").pathname) || "index.html";
  try {
    let body = await readFile(join(dir, file));
    // No query is known to crash the engine, so one is made to: see TRAP below.
    if (file === "worker.js") {
      const call = "graph.query(cypher)";
      assert.ok(body.includes(call), "worker.js no longer makes the call this test breaks");
      body = String(body).replace(call, `(cypher === "TRAP" ? trap() : ${call})`) +
        "\nfunction trap() { graph = null; throw new WebAssembly.RuntimeError('unreachable'); }\n";
    }
    res.writeHead(200, { "content-type": TYPES[extname(file)] ?? "application/octet-stream" }).end(body);
  } catch {
    res.writeHead(404).end();
  }
});
await new Promise((ok) => server.listen(0, "127.0.0.1", ok));
const origin = `http://127.0.0.1:${server.address().port}`;

const sgsnap = await readFile(join(dir, "graph.sgsnap"));
const cases = JSON.parse(await readFile(join(dir, "answers.json"), "utf8"));
const shown = (v) => (typeof v === "string" ? v : JSON.stringify(v));

async function check(name) {
  const browser = await playwright[name].launch();
  try {
    const page = await browser.newPage();
    const elsewhere = [];
    const complaints = [];
    page.on("request", (r) => /^(data|blob):/.test(r.url()) || r.url().startsWith(origin) || elsewhere.push(r.url()));
    page.on("console", (m) => m.type() === "error" && complaints.push(m.text()));
    page.on("pageerror", (e) => complaints.push(String(e)));

    const run = async (cypher) => {
      await page.fill("#cypher", cypher);
      await page.click("#run");
      await page.waitForFunction(() => !document.querySelector("#run").disabled, null, { timeout: 60_000 });
    };
    const loaded = (text) =>
      page.waitForFunction((t) => document.querySelector("#graph").textContent.includes(t), text, { timeout: 60_000 });

    await page.goto(origin);
    await loaded("10,000 edges");
    console.log(`${name} ${browser.version()}: ${await page.textContent("#graph")}`);

    for (const [cypher, kind, expected] of cases) {
      await run(cypher);
      if (kind === "error") {
        assert.equal(await page.textContent("#error"), expected, cypher);
        continue;
      }
      const { columns, records } = JSON.parse(expected);
      const got = await page.evaluate(() =>
        [...document.querySelectorAll("#table tr")].map((r) => [...r.cells].map((c) => c.textContent)));
      assert.deepEqual(got, [columns, ...records].map((r) => r.map(shown)), cypher);
    }

    for (const option of await page.locator("#example option").all()) {
      await page.selectOption("#example", await option.getAttribute("value"));
      await run(await page.inputValue("#cypher"));
      assert.ok(await page.isHidden("#error"), `example: ${await option.textContent()}: ${await page.textContent("#error")}`);
      assert.ok((await page.locator("#table tbody tr").count()) > 0, `example: ${await option.textContent()}`);
    }

    // Text from a graph is never markup.
    await run("RETURN '<img src=x onerror=alert(1)>' AS html");
    assert.equal(await page.locator("#table img").count(), 0);
    assert.equal(await page.textContent("#table td"), "<img src=x onerror=alert(1)>");

    await run("MATCH (p:Person) RETURN p.id AS id");
    assert.match(await page.textContent("#status"), /^2,000 rows in .* the first 500 shown/);
    assert.equal(await page.locator("#table tbody tr").count(), 500);

    // Eight billion combinations: it ends only because it is stopped.
    await page.fill("#cypher", "MATCH (a:Person), (b:Person), (c:Person) WHERE a.id + b.id + c.id = -1 RETURN count(a)");
    await page.click("#run");
    await page.waitForTimeout(500);
    assert.equal(await page.textContent("#status"), "Running…");
    await page.click("#stop");
    await page.waitForFunction(() => !document.querySelector("#run").disabled, null, { timeout: 60_000 });
    assert.equal(await page.textContent("#status"), "Stopped.");
    await run("MATCH (n) RETURN count(n) AS n");
    assert.equal(await page.textContent("#table td"), "2020");

    // Nested far too deep. Refused or crashed, the page has to work afterwards.
    await run(`RETURN ${"(".repeat(20_000)}1${")".repeat(20_000)} AS x`);
    console.log(`  nested too deep: ${(await page.textContent("#status"))} ${(await page.textContent("#error")).slice(0, 80)}`);
    await run("MATCH (n) RETURN count(n) AS n");
    assert.equal(await page.textContent("#table td"), "2020");

    // A crash loses the engine, not the page: it restarts with the same graph.
    await run("TRAP");
    assert.match(await page.textContent("#status"), /crashed on this query and was restarted/);
    assert.equal(await page.textContent("#error"), "unreachable");
    await run("MATCH (n) RETURN count(n) AS n");
    assert.equal(await page.textContent("#table td"), "2020");

    // A file that is no snapshot leaves the open graph open; a good one opens.
    await page.setInputFiles("#file", { name: "bad.sgsnap", mimeType: "", buffer: Buffer.from("not a snapshot") });
    await page.waitForSelector("#error:not([hidden])");
    await loaded("Sample graph: 2,020 nodes");
    assert.match(await page.textContent("#error"), /bad\.sgsnap could not be opened/);
    await page.setInputFiles("#file", { name: "mine.sgsnap", mimeType: "", buffer: sgsnap });
    await loaded("mine.sgsnap: 2,020 nodes");
    await run("MATCH ()-[r]->() RETURN count(r) AS n");
    assert.equal(await page.textContent("#table td"), "10000");

    await page.setViewportSize({ width: 360, height: 700 });
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), "scrolls sideways on a phone");
    assert.deepEqual(elsewhere, [], "requests to other origins");
    assert.deepEqual(complaints, [], "console errors");
    if (process.env.SCREENSHOTS) {
      await page.selectOption("#example", "2");
      await run(await page.inputValue("#cypher"));
      await page.screenshot({ path: join(process.env.SCREENSHOTS, `${name}-phone.png`), fullPage: true });
      await page.setViewportSize({ width: 1100, height: 850 });
      await page.screenshot({ path: join(process.env.SCREENSHOTS, `${name}.png`), fullPage: true });
    }
    console.log(`  ${cases.length} queries answer as the native engine does; stop, crash, files and examples work`);
  } finally {
    await browser.close();
  }
}

try {
  for (const name of names) await check(name);
} finally {
  server.close();
}
