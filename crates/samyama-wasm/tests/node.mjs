// Runs the browser build in Node and checks it answers what the native engine
// answered (HW-14, #1692). Compiling proves little: a clock or a thread that a
// browser does not have fails only when it is used.
//
//   node node.mjs <wasm-bindgen --target nodejs output> <fixture directory>
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { join, resolve } from "node:path";

const [pkg, fixture] = process.argv.slice(2).map((p) => resolve(p));
const { Graph } = createRequire(import.meta.url)(join(pkg, "samyama_wasm.js"));

const bytes = readFileSync(join(fixture, "graph.sgsnap"));
let t = performance.now();
const graph = Graph.fromSnapshot(bytes);
console.log(`loaded ${graph.nodeCount} nodes, ${graph.edgeCount} edges in ${(performance.now() - t).toFixed(0)} ms`);
assert.equal(graph.edgeCount, 10_000);

const cases = JSON.parse(readFileSync(join(fixture, "answers.json"), "utf8"));
assert.ok(cases.length > 0);
let failed = 0;
for (const [cypher, kind, expected] of cases) {
  t = performance.now();
  let got;
  try {
    got = ["answer", graph.query(cypher)];
  } catch (e) {
    // A trap leaves the instance unusable, so nothing after it means anything.
    if (e instanceof WebAssembly.RuntimeError) throw new Error(`crashed on: ${cypher}`, { cause: e });
    got = ["error", e.message];
  }
  const same = got[0] === kind && got[1] === expected;
  console.log(`${same ? "ok  " : "FAIL"} ${(performance.now() - t).toFixed(1).padStart(7)} ms  ${cypher.slice(0, 90)}`);
  if (!same) {
    failed++;
    console.log(`  native: ${kind} ${expected}\n  wasm:   ${got[0]} ${got[1]}`);
  }
}
assert.equal(failed, 0, `${failed} of ${cases.length} queries differ from the native engine`);
console.log(`${cases.length} queries answer as the native engine does`);
