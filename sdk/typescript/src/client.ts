import type {
  QueryResult,
  ServerStatus,
  ClientOptions,
  GraphSchema,
  SampleRequest,
  SampleResult,
  CsvImportResult,
  JsonImportResult,
  SignalIngestRequest,
  SignalIngestResult,
  SignalDeltaFrame,
  CatalogImportResult,
  CatalogListResult,
  CatalogEntryDetail,
  CatalogRunResult,
  IconStyle,
  IconStyleResponse,
  PutIconsResult,
} from "./types.js";
import { HttpTransport } from "./http-client.js";

const DEFAULT_URL = "http://localhost:8080";

/**
 * Client for the Samyama Graph Database.
 *
 * @example
 * ```ts
 * const client = new SamyamaClient({ url: "http://localhost:8080" });
 *
 * // Create data
 * await client.query('CREATE (n:Person {name: "Alice"})');
 *
 * // Query data
 * const result = await client.queryReadonly("MATCH (n:Person) RETURN n.name");
 * console.log(result.records);
 *
 * // Schema introspection
 * const schema = await client.schema();
 * console.log(schema.node_types);
 *
 * // EXPLAIN / PROFILE
 * const plan = await client.explain("MATCH (n:Person) RETURN n");
 * const profile = await client.profile("MATCH (n:Person) RETURN n");
 * ```
 */
export class SamyamaClient {
  private http: HttpTransport;

  constructor(options?: ClientOptions) {
    const url = options?.url ?? DEFAULT_URL;
    this.http = new HttpTransport(url, {
      timeoutMs: options?.timeoutMs,
      maxRetries: options?.maxRetries,
      retryBaseDelayMs: options?.retryBaseDelayMs,
      maxConnections: options?.maxConnections,
      idempotencyKeys: options?.idempotencyKeys,
    });
  }

  /**
   * Connect to a Samyama server via HTTP.
   * Factory method for a more readable API.
   *
   * `options` takes the same connection settings as the constructor
   * (`timeoutMs`, `maxRetries`, `retryBaseDelayMs`, `maxConnections`,
   * `idempotencyKeys`). Leaving them out keeps
   * the defaults, which include a 30 s request deadline (#1326).
   */
  static connectHttp(
    url: string = DEFAULT_URL,
    options?: Omit<ClientOptions, "url">,
  ): SamyamaClient {
    return new SamyamaClient({ ...options, url });
  }

  /** Execute a read-write Cypher query */
  async query(cypher: string, graph: string = "default"): Promise<QueryResult> {
    return this.http.query(cypher, graph);
  }

  /**
   * Execute a query under an idempotency key the caller chose (#2176).
   *
   * Every call that may write is already sent with a key of its own, so the
   * client's own retries cannot apply it twice. That key is new per call,
   * though: if this call fails, a second call is a second write. A caller that
   * wants to try again after an error that does not say whether the write
   * landed (a timeout, a dropped connection) picks the key itself and sends it
   * again: a write that committed under it answers with its first reply and
   * does not run again, for as long as the server keeps the key
   * (`SAMYAMA_IDEMPOTENCY_TTL_SECS`, 24 h by default). The same key with a
   * different statement is refused.
   *
   * Visible ASCII, no spaces, at most 255 bytes.
   */
  async queryWithIdempotencyKey(
    cypher: string,
    key: string,
    graph: string = "default",
  ): Promise<QueryResult> {
    return this.http.query(cypher, graph, { idempotencyKey: key });
  }

  /**
   * Execute a read-only Cypher query. The server refuses it, before it runs,
   * if it writes (#1628).
   */
  async queryReadonly(cypher: string, graph: string = "default"): Promise<QueryResult> {
    return this.http.query(cypher, graph, { readOnly: true });
  }

  /**
   * Stream a read query's rows as they are produced, each an object keyed by
   * column (#1632). Stop early with `break`; the server stops with you.
   *
   * ```ts
   * for await (const row of client.queryStream("MATCH (n) RETURN n.name AS name")) {
   *   console.log(row.name);
   * }
   * ```
   */
  queryStream(
    cypher: string,
    graph: string = "default",
    opts?: { signal?: AbortSignal },
  ): AsyncGenerator<Record<string, unknown>, void, undefined> {
    return this.http.queryStream(cypher, graph, opts);
  }

  /**
   * Translate a natural-language question into read-only Cypher on the server.
   * Returns the query without running it; pass it to `queryReadonly`.
   */
  async nlq(question: string): Promise<string> {
    return this.http.nlq(question);
  }

  /**
   * Return the EXPLAIN plan for a Cypher query without executing it.
   * Returns the plan as text rows in the QueryResult records.
   */
  async explain(cypher: string, graph: string = "default"): Promise<QueryResult> {
    const prefixed = cypher.trimStart().toUpperCase().startsWith("EXPLAIN")
      ? cypher
      : `EXPLAIN ${cypher}`;
    return this.http.query(prefixed, graph);
  }

  /**
   * Execute a Cypher query with PROFILE instrumentation.
   * Returns plan text with actual row counts and timing per operator.
   */
  async profile(cypher: string, graph: string = "default"): Promise<QueryResult> {
    const prefixed = cypher.trimStart().toUpperCase().startsWith("PROFILE")
      ? cypher
      : `PROFILE ${cypher}`;
    return this.http.query(prefixed, graph);
  }

  /** Delete a graph (executes MATCH (n) DELETE n) */
  async deleteGraph(graph: string = "default"): Promise<void> {
    await this.http.query("MATCH (n) DELETE n", graph);
  }

  /** List graphs (OSS: always returns ["default"]) */
  async listGraphs(): Promise<string[]> {
    return ["default"];
  }

  /** Get server status */
  async status(): Promise<ServerStatus> {
    return this.http.status();
  }

  /** Get graph schema (node types, edge types, indexes, constraints, statistics) */
  async schema(): Promise<GraphSchema> {
    return this.http.schema();
  }

  /** The graph's node style: icon, colour and caption per label (#2029) */
  async getIcons(graph: string = "default"): Promise<IconStyleResponse> {
    return this.http.getIcons(graph);
  }

  /** Replace the graph's node style; the next snapshot export carries it (#2029) */
  async putIcons(style: IconStyle, graph: string = "default"): Promise<PutIconsResult> {
    return this.http.putIcons(style, graph);
  }

  /**
   * Sample a subgraph for visualization.
   * Returns a proportionally sampled set of nodes and edges.
   * @param options - max_nodes (default 200), labels filter, graph/tenant name
   */
  async sample(options: SampleRequest = {}): Promise<SampleResult> {
    return this.http.post<SampleResult>("/api/sample", options);
  }

  /**
   * Ingest batch scalar telemetry ticks and 1D barycentric kinematic updates
   * without mutating CSR topology segments (NDS-03b, #2646).
   */
  async ingestSignals(payload: SignalIngestRequest): Promise<SignalIngestResult> {
    return this.http.ingestSignals(payload);
  }

  /**
   * Poll coalesced dirty-entity telemetry and kinematic delta frame since
   * `sinceSeq` (VIS-14, #2646).
   */
  async signalDelta(
    sinceSeq: number = 0,
    graph: string = "default",
  ): Promise<SignalDeltaFrame> {
    return this.http.signalDelta(sinceSeq, graph);
  }

  /**
   * Import nodes from CSV content.
   * @param csvContent - Raw CSV string (first row = headers)
   * @param label - Node label to assign
   * @param options - Optional: idColumn, delimiter
   */
  async importCsv(
    csvContent: string,
    label: string,
    options?: { idColumn?: string; delimiter?: string },
  ): Promise<CsvImportResult> {
    return this.http.importCsv(csvContent, label, options);
  }

  /**
   * Import nodes from JSON objects.
   * @param label - Node label to assign
   * @param nodes - Array of objects, each becoming a node
   */
  async importJson(
    label: string,
    nodes: Record<string, unknown>[],
  ): Promise<JsonImportResult> {
    return this.http.importJson(label, nodes);
  }

  /** Load a `.sgqueries` catalog for a graph (#2026). Needs write permission. */
  async importQueries(
    catalog: string | Blob,
    graph: string = "default",
  ): Promise<CatalogImportResult> {
    return this.http.importQueries(catalog, graph);
  }

  /** List catalog entries; `q` keeps those matching every word. */
  async listQueries(
    filter: { q?: string; difficulty?: string; graph?: string } = {},
  ): Promise<CatalogListResult> {
    return this.http.listQueries(filter);
  }

  /** One catalog entry, with its Cypher and work ceiling. */
  async getQuery(id: string, graph: string = "default"): Promise<CatalogEntryDetail> {
    return this.http.getQuery(id, graph);
  }

  /**
   * Run a catalog entry. Every declared parameter needs a value; they are
   * bound, never substituted into the query.
   */
  async runQuery(
    id: string,
    params: Record<string, unknown>,
    graph: string = "default",
  ): Promise<CatalogRunResult> {
    return this.http.runQuery(id, params, graph);
  }

  /**
   * Does the server answer, and does it call itself healthy?
   *
   * Returns false rather than throwing: "is it up" is a question whose negative
   * answer is not exceptional, and `ping()` below throws, which makes it
   * awkward inside a readiness loop.
   */
  async healthy(): Promise<boolean> {
    return this.http.healthy();
  }

  /** Ping the server */
  async ping(): Promise<string> {
    const s = await this.status();
    if (s.status === "healthy") {
      return "PONG";
    }
    throw new Error(`Server unhealthy: ${s.status}`);
  }
}
