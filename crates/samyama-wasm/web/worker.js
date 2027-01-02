// Holds the graph, off the page's own thread, so a long query freezes nothing
// and can be stopped by ending the worker.
import init, { Graph } from "./samyama_wasm.js";

const ready = init();
let graph;

self.onmessage = async ({ data: { id, open, cypher } }) => {
  try {
    await ready;
    const started = performance.now();
    let answer;
    if (open) {
      const next = Graph.fromSnapshot(new Uint8Array(open));
      graph?.free();
      graph = next;
      answer = { nodes: graph.nodeCount, edges: graph.edgeCount };
    } else {
      answer = JSON.parse(graph.query(cypher));
    }
    self.postMessage({ id, answer, ms: performance.now() - started });
  } catch (e) {
    // After a trap, or running out of stack, the engine's memory cannot be trusted; the page starts over.
    self.postMessage({ id, error: e.message, crashed: e instanceof WebAssembly.RuntimeError || e instanceof RangeError });
  }
};
