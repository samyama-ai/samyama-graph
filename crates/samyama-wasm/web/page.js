// The page: opens a snapshot, sends queries to the worker, shows the answers.
// Everything from a snapshot is shown as text, never as HTML: it may be anyone's.

const EXAMPLES = [
  ["People per city", "MATCH (p:Person)-[:LIVES_IN]->(c:City)\nRETURN c.name AS city, count(p) AS people\nORDER BY people DESC, city"],
  ["Who does person 42 know?", "MATCH (p:Person {id: 42})-[:KNOWS]->(q)\nRETURN q.id AS id, q.name AS name, q.age AS age\nORDER BY id"],
  ["Shortest path between two people", "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*1..6]->(b:Person {id: 900}))\nRETURN length(path) AS hops, [n IN nodes(path) | n.name] AS people"],
  ["Nearest vectors", "CALL db.index.vector.queryNodes('faces', 5, [0.1, 0.9, 0.3])\nYIELD node, score\nRETURN node.name AS name, score"],
  ["What is in this graph?", "MATCH (n)\nRETURN labels(n) AS labels, count(n) AS nodes\nORDER BY nodes DESC"],
];
const SHOWN = 500;

const $ = (id) => document.getElementById(id);
const count = (n, one) => `${n.toLocaleString("en")} ${one}${n === 1 ? "" : "s"}`;

let worker;
let bytes; // of the open snapshot, to load again after a stop
let name;
let waiting = new Map();
let lastId = 0;

function startWorker() {
  worker?.terminate();
  for (const { reject } of waiting.values()) reject(new Error("Stopped"));
  waiting = new Map();
  worker = new Worker("worker.js", { type: "module" });
  worker.onmessage = ({ data }) => {
    const ask = waiting.get(data.id);
    waiting.delete(data.id);
    if (!ask) return;
    if (data.error === undefined) ask.resolve(data);
    else ask.reject(Object.assign(new Error(data.error), { crashed: data.crashed }));
  };
  worker.onerror = (e) => {
    for (const { reject } of waiting.values()) reject(new Error(e.message || "The engine could not be loaded"));
    waiting.clear();
  };
}

function ask(message) {
  return new Promise((resolve, reject) => {
    waiting.set(++lastId, { resolve, reject });
    worker.postMessage({ id: lastId, ...message });
  });
}

function busy(what) {
  $("run").disabled = what !== "idle";
  $("stop").disabled = what !== "query";
  $("file").disabled = what !== "idle";
}

function showError(text) {
  $("error").textContent = text ?? "";
  $("error").hidden = !text;
}

/** Load `bytes` into the worker. True when a graph is open afterwards. */
async function load() {
  busy("load");
  $("graph").textContent = `Loading ${name}…`;
  try {
    const { answer, ms } = await ask({ open: bytes });
    $("graph").textContent = `${name}: ${count(answer.nodes, "node")}, ${count(answer.edges, "edge")}, loaded in ${ms.toFixed(0)} ms.`;
    busy("idle");
    return true;
  } catch (e) {
    $("graph").textContent = `${name} could not be opened.`;
    showError(e.message);
    busy("idle");
    $("run").disabled = true;
    return false;
  }
}

async function open(newName, newBytes) {
  const before = [name, bytes];
  [name, bytes] = [newName, newBytes];
  showError();
  clearRows();
  $("status").textContent = "Nothing has run yet.";
  startWorker();
  if ((await load()) || !before[1]) return;
  // Not a snapshot: go back to the graph that was open, and keep the reason.
  const reason = `${newName} could not be opened: ${$("error").textContent}`;
  [name, bytes] = before;
  startWorker();
  await load();
  showError(reason);
}

function clearRows() {
  $("table").tHead.replaceChildren();
  $("table").tBodies[0].replaceChildren();
  $("scroll").hidden = true;
}

function showRows({ columns, records }) {
  const cell = (kind, value) => {
    const c = document.createElement(kind);
    c.textContent = typeof value === "string" ? value : JSON.stringify(value);
    if (kind === "th") c.scope = "col";
    if (typeof value === "number") c.className = "number";
    return c;
  };
  const row = (kind, values) => {
    const r = document.createElement("tr");
    r.append(...values.map((v) => cell(kind, v)));
    return r;
  };
  $("table").tHead.replaceChildren(row("th", columns));
  $("table").tBodies[0].replaceChildren(...records.slice(0, SHOWN).map((r) => row("td", r)));
  $("scroll").hidden = columns.length === 0;
}

async function run() {
  if ($("run").disabled) return;
  busy("query");
  showError();
  clearRows();
  $("status").textContent = "Running…";
  try {
    const { answer, ms } = await ask({ cypher: $("cypher").value });
    showRows(answer);
    const n = answer.records.length;
    const cut = n > SHOWN ? `, the first ${SHOWN} shown` : "";
    $("status").textContent = `${count(n, "row")} in ${ms.toFixed(1)} ms${cut}.`;
    busy("idle");
  } catch (e) {
    if (e.message === "Stopped") return;
    $("status").textContent = "The query did not run.";
    if (e.crashed) {
      startWorker();
      await load();
      $("status").textContent = "The engine crashed on this query and was restarted.";
    }
    showError(e.message);
    busy("idle");
  }
}

$("form").addEventListener("submit", (e) => {
  e.preventDefault();
  run();
});
$("cypher").addEventListener("keydown", (e) => {
  if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) {
    e.preventDefault();
    run();
  }
});
$("stop").addEventListener("click", async () => {
  startWorker();
  $("status").textContent = "Stopped.";
  await load();
});
$("file").addEventListener("change", async () => {
  const [file] = $("file").files;
  $("file").value = "";
  if (file) await open(file.name, await file.arrayBuffer());
});
for (const [i, [label]] of EXAMPLES.entries()) $("example").add(new Option(label, i));
$("example").addEventListener("change", () => ($("cypher").value = EXAMPLES[$("example").value][1]));
$("cypher").value = EXAMPLES[0][1];

try {
  const response = await fetch("graph.sgsnap");
  if (!response.ok) throw new Error(`graph.sgsnap: HTTP ${response.status}`);
  await open("Sample graph", await response.arrayBuffer());
} catch (e) {
  $("graph").textContent = "The sample graph could not be fetched. Open a file instead.";
  showError(e.message);
  $("file").disabled = false;
}
