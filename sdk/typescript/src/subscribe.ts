/**
 * Push-based Subgraph Change-Feed & Continuous Query Subscription helpers
 * (`POST /api/subscribe` SSE & WebSocket `GraphDeltaFrame` async iterator,
 * VIS-14 / API-07, #2647).
 */

import type { SdkNode, SdkEdge } from "./types.js";

export interface StreamedGraphNode {
  id: number;
  labels: string[];
  properties: Record<string, unknown>;
}

export interface StreamedGraphEdge {
  id: number;
  source: number;
  target: number;
  type: string;
  properties: Record<string, unknown>;
}

export interface GraphDeltaFrame {
  frame_type: "snapshot" | "delta" | "snapshot_reset";
  mvcc_seq: number;
  from_mvcc_seq?: number | null;
  server_time_ms: number;
  nodes_added: StreamedGraphNode[];
  nodes_updated: StreamedGraphNode[];
  nodes_evicted: number[];
  edges_added: StreamedGraphEdge[];
  edges_updated: StreamedGraphEdge[];
  edges_evicted: number[];
  rows?: unknown[][];
}

export interface SubscribeGraphOptions {
  mode?: "watch_subgraph" | "watch_query";
  graph?: string;
  node_ids?: number[];
  edge_ids?: number[];
  seed_nodes?: number[];
  hops?: number;
  bbox?: [number, number, number, number];
  hierarchy_index?: string;
  hierarchy_root?: number;
  query?: string;
  params?: Record<string, unknown>;
  frame_interval_ms?: number;
  since_mvcc_seq?: number;
  redact_pii?: boolean;
  max_frames?: number;
  token?: string;
  signal?: AbortSignal;
}

/**
 * Async generator streaming coalesced `GraphDeltaFrame` updates over SSE
 * (`POST /api/subscribe`), supporting `Last-Event-ID` MVCC watermark resume
 * and `AbortSignal` cancellation with natural pull-based backpressure.
 */
export async function* subscribeGraphDeltas(
  baseUrl: string,
  options: SubscribeGraphOptions,
): AsyncGenerator<GraphDeltaFrame, void, undefined> {
  let trimmedBase = baseUrl;
  while (trimmedBase.endsWith("/")) {
    trimmedBase = trimmedBase.slice(0, -1);
  }
  const url = `${trimmedBase}/api/subscribe`;
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    Accept: "text/event-stream",
  };
  if (options.since_mvcc_seq !== undefined) {
    headers["Last-Event-ID"] = String(options.since_mvcc_seq);
  }
  if (options.token) {
    headers["Authorization"] = `Bearer ${options.token}`;
  }

  const { token: _tok, signal, since_mvcc_seq: _since, ...payload } = options;
  const response = await fetch(url, {
    method: "POST",
    headers,
    body: JSON.stringify(payload),
    signal,
  });

  if (!response.ok) {
    const errText = await response.text();
    throw new Error(`HTTP ${response.status} from /api/subscribe: ${errText}`);
  }
  if (!response.body) {
    return;
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  let dataLines: string[] = [];

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) {
        break;
      }
      buffer += decoder.decode(value, { stream: true });
      let nlIdx: number;
      while ((nlIdx = buffer.indexOf("\n")) !== -1) {
        const line = buffer.slice(0, nlIdx).replace(/\r$/, "");
        buffer = buffer.slice(nlIdx + 1);
        if (line === "") {
          if (dataLines.length > 0) {
            const rawJson = dataLines.join("\n");
            dataLines = [];
            yield JSON.parse(rawJson) as GraphDeltaFrame;
          }
          continue;
        }
        if (line.startsWith(":")) {
          continue;
        }
        const colon = line.indexOf(":");
        const field = colon === -1 ? line : line.slice(0, colon);
        let fieldVal = colon === -1 ? "" : line.slice(colon + 1);
        if (fieldVal.startsWith(" ")) {
          fieldVal = fieldVal.slice(1);
        }
        if (field === "data") {
          dataLines.push(fieldVal);
        }
      }
    }
    if (dataLines.length > 0) {
      yield JSON.parse(dataLines.join("\n")) as GraphDeltaFrame;
    }
  } finally {
    reader.releaseLock();
  }
}

// Unused type re-reference kept out of runtime output while documenting SDK compatibility.
export type _SdkCompat = SdkNode | SdkEdge;
