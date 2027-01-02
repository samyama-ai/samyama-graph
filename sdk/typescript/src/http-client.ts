import type {
  QueryResult,
  ServerStatus,
  ErrorResponse,
  GraphSchema,
  NlqRequest,
  NlqResponse,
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

/**
 * How the transport treats the network (API-06).
 *
 * Every field has a default, and the defaults are the point. Every call used to
 * be a bare `fetch` with no `signal`, and `fetch` has **no timeout**: a server
 * that accepts the connection and then stops talking leaves the promise pending
 * for as long as the process lives (samyama-graph#1326).
 */
export interface ConnectionOptions {
  /** Deadline for a whole request, in milliseconds. */
  timeoutMs?: number;
  /** How many times a retryable failure is retried. 0 disables retry. */
  maxRetries?: number;
  /**
   * Delay before the first retry, doubled each attempt.
   *
   * Constant-delay retry is deliberately not what this does: it is what turns
   * one slow server into a thundering herd of clients waking together.
   */
  retryBaseDelayMs?: number;
  /**
   * Most requests this client has open at once (API-06, #1741).
   *
   * The pool is the SDK's, not the HTTP library's: `fetch` reuses connections
   * but sets no limit on how many it opens, so a loop that fires a thousand
   * queries opens up to a thousand sockets and the server's connection quota
   * refuses the rest. With a limit, the extra calls wait for a slot instead.
   * A slot is held until the response body has been read -- or, for
   * `queryStream`, until the stream ends -- because the connection is busy
   * until then. A caller's `signal` also cancels a call still waiting.
   */
  maxConnections?: number;
  /**
   * Send every write with an `Idempotency-Key` of its own (#2176), made once
   * per call and reused on each retry of it, so a write whose reply timed out
   * can be sent again and still be applied once.
   *
   * On by default. Turn it off for a server older than #2176: such a server
   * ignores the header, so a retried write would run twice. With it off,
   * writes carry no key and a write that times out is sent once (#2175). A
   * key passed as `idempotencyKey` is sent either way.
   */
  idempotencyKeys?: boolean;
}

const DEFAULTS: Required<ConnectionOptions> = {
  timeoutMs: 30_000,
  maxRetries: 2,
  retryBaseDelayMs: 100,
  maxConnections: 10,
  idempotencyKeys: true,
};

/**
 * A counting semaphore: at most `size` holders, the rest queued in order.
 *
 * `acquire` resolves to the release function, which is idempotent, so a
 * `finally` that runs twice cannot hand out a slot that was never returned.
 */
class ConnectionPool {
  private active = 0;
  private waiting: Array<() => void> = [];

  constructor(private readonly size: number) {}

  /** Requests holding a slot now. */
  get inUse(): number {
    return this.active;
  }

  /** Requests waiting for one. */
  get queued(): number {
    return this.waiting.length;
  }

  async acquire(signal?: AbortSignal): Promise<() => void> {
    signal?.throwIfAborted();
    if (this.active >= this.size) {
      await new Promise<void>((resolve, reject) => {
        const wake = () => {
          signal?.removeEventListener("abort", onAbort);
          resolve();
        };
        const onAbort = () => {
          this.waiting = this.waiting.filter((w) => w !== wake);
          reject(signal!.reason);
        };
        signal?.addEventListener("abort", onAbort, { once: true });
        this.waiting.push(wake);
      });
    }
    this.active++;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.active--;
      this.waiting.shift()?.();
    };
  }
}

/** Per-call overrides. `signal` lets a caller cancel. */
export interface RequestOptions {
  /** Caller's cancellation signal, combined with the timeout. */
  signal?: AbortSignal;
  /** Override the transport's timeout for this call. */
  timeoutMs?: number;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** The header that makes a write safe to send again (#2176). */
const IDEMPOTENCY_KEY = "Idempotency-Key";

/** A key no other write will have. */
export function newIdempotencyKey(): string {
  const c = (globalThis as { crypto?: { randomUUID?: () => string } }).crypto;
  if (c?.randomUUID) return c.randomUUID();
  // Older runtimes: unique enough to tell one write from another, which is
  // all a key has to do.
  const hex = (n: number) => Math.floor(Math.random() * 16 ** n).toString(16).padStart(n, "0");
  return `${Date.now().toString(16)}-${hex(8)}-${hex(8)}-${hex(8)}`;
}

/**
 * May a request be sent again after it was sent and failed (#2175)?
 *
 * `"safe"` for a request that cannot change anything: a `readOnly` query, NLQ
 * translation, status, schema; and for a write that carries an idempotency
 * key, which the server applies once however often it is sent (#2176).
 * `"unsafe"` for anything else that may write: a timed-out write may already
 * have been applied, and sending it again without a key is how one `CREATE`
 * became three nodes with the default settings.
 */
type Replay = "safe" | "unsafe";

/**
 * Error codes Node reports when the connection was never established, so the
 * request never reached the server and may be sent again whatever it was.
 */
const NOT_CONNECTED = new Set([
  "ECONNREFUSED",
  "ENOTFOUND",
  "EAI_AGAIN",
  "EHOSTUNREACH",
  "ENETUNREACH",
  "UND_ERR_CONNECT_TIMEOUT",
]);

/** Did this `fetch` failure happen before the request was sent? */
function neverConnected(err: unknown): boolean {
  const cause = (err as { cause?: unknown } | null)?.cause as
    | { code?: string; errors?: { code?: string }[] }
    | undefined;
  if (!cause) return false; // a browser says nothing; assume it was sent
  if (cause.code && NOT_CONNECTED.has(cause.code)) return true;
  // Happy-eyeballs tries several addresses and reports an AggregateError.
  return (
    Array.isArray(cause.errors) &&
    cause.errors.length > 0 &&
    cause.errors.every((e) => !!e.code && NOT_CONNECTED.has(e.code))
  );
}

/**
 * HTTP transport for the Samyama SDK.
 * Uses the native `fetch` API (works in Node.js 18+ and browsers).
 */
export class HttpTransport {
  private baseUrl: string;
  private options: Required<ConnectionOptions>;

  constructor(baseUrl: string, options: ConnectionOptions = {}) {
    // Trailing slashes are stripped by walking an index, not by `/\/+$/`.
    // `baseUrl` is caller-supplied and reaches this line unvalidated, which is
    // what CodeQL's js/polynomial-redos flagged here. The blowup needs a run of
    // slashes that does NOT end the string -- `"http://h/" + "/".repeat(n) +
    // "x"` -- because then `\/+` matches and the `$` fails at every one of the
    // n start positions. A base URL that merely ends in slashes matches at once
    // and costs nothing, which is why this reads as harmless. Measured on
    // node 22: n=10,000 takes 119ms, n=40,000 1.8s, n=160,000 39.5s, against
    // 0.008ms for the walk. See tests/base-url-trim.test.ts.
    //
    // `while (endsWith("/")) slice(0, -1)`, as subscribe.ts does it, is not the
    // fix: each slice copies the string, so it is quadratic in the number of
    // trailing slashes for a different reason. One pass over the tail is linear
    // and allocates once.
    let end = baseUrl.length;
    while (end > 0 && baseUrl.charCodeAt(end - 1) === 47 /* "/" */) {
      end -= 1;
    }
    this.baseUrl = baseUrl.slice(0, end);
    // An option passed as `undefined` means "not set", but a spread copies it
    // over the default all the same. `SamyamaClient` forwards every option it
    // was not given as `undefined`, so every client built without a
    // `timeoutMs` had no deadline at all and every call threw (#1595).
    const given = Object.fromEntries(
      Object.entries(options).filter(([, v]) => v !== undefined),
    ) as ConnectionOptions;
    this.options = { ...DEFAULTS, ...given };
    const max = this.options.maxConnections;
    if (!(max === Infinity || (Number.isInteger(max) && max >= 1))) {
      throw new RangeError(
        `maxConnections must be a whole number of at least 1, or Infinity; got ${max}`,
      );
    }
    this.pool = new ConnectionPool(max);
  }

  private pool: ConnectionPool;

  /** Requests holding a connection slot, and requests waiting for one. */
  get connections(): { inUse: number; queued: number } {
    return { inUse: this.pool.inUse, queued: this.pool.queued };
  }

  /** The settings this transport was built with. */
  get connectionOptions(): Required<ConnectionOptions> {
    return { ...this.options };
  }

  /**
   * Is this failure worth retrying?
   *
   * A connection that was never established, for any request: it never
   * reached the server. A timeout or a dropped connection only when `replay`
   * is `"safe"` (a read, or a write with an idempotency key, #2176): the
   * server may already have run the request, and repeating a write it has
   * applied and cannot recognise is how one `CREATE` became three (#2175). An HTTP
   * error is the server answering and is never retried. A caller's own
   * `AbortSignal` firing is never retried — the caller asked to stop.
   */
  private static retryable(
    err: unknown,
    replay: Replay,
    callerSignal?: AbortSignal,
  ): boolean {
    if (callerSignal?.aborted) return false;
    if (err instanceof TypeError && neverConnected(err)) return true;
    if (replay !== "safe") return false;
    if (err instanceof DOMException && err.name === "TimeoutError") return true;
    if (err instanceof DOMException && err.name === "AbortError") return true;
    return err instanceof TypeError; // fetch's network-failure shape
  }

  /**
   * Every request goes through here.
   *
   * One place, not fifteen: the missing timeout was missing at six separate
   * `fetch` call sites, so fixing one of them fixed one of them.
   */
  private async request(
    path: string,
    init: RequestInit,
    opts: RequestOptions = {},
    replay: Replay = "unsafe",
  ): Promise<Response> {
    const timeoutMs = opts.timeoutMs ?? this.options.timeoutMs;
    let delay = this.options.retryBaseDelayMs;

    for (let attempt = 0; ; attempt++) {
      // A fresh timeout per attempt, and the caller's signal combined with it,
      // so cancellation wins over a retry that is still waiting.
      const signals: AbortSignal[] = [AbortSignal.timeout(timeoutMs)];
      if (opts.signal) signals.push(opts.signal);
      const signal =
        signals.length === 1 ? signals[0] : AbortSignal.any(signals);

      try {
        return await fetch(`${this.baseUrl}${path}`, { ...init, signal });
      } catch (err) {
        if (
          attempt >= this.options.maxRetries ||
          !HttpTransport.retryable(err, replay, opts.signal)
        ) {
          throw err;
        }
        await sleep(delay);
        delay *= 2;
      }
    }
  }

  /** Throw the server's error message, or the status if it sent none. */
  private static async fail(response: Response): Promise<never> {
    const body = (await response.json().catch(() => ({
      error: `HTTP ${response.status}`,
    }))) as ErrorResponse;
    throw new Error(body.error || `HTTP ${response.status}`);
  }

  private async json<T>(
    path: string,
    init: RequestInit,
    opts?: RequestOptions,
    replay: Replay = "unsafe",
  ): Promise<T> {
    // The slot is held until the body has been read, error bodies included:
    // the connection is busy until then.
    const release = await this.pool.acquire(opts?.signal);
    try {
      const response = await this.request(path, init, opts, replay);
      if (!response.ok) return await HttpTransport.fail(response);
      return (await response.json()) as T;
    } finally {
      release();
    }
  }

  /** Execute a Cypher query via POST /api/query */
  async query(
    cypher: string,
    graph: string = "default",
    opts?: RequestOptions & { readOnly?: boolean; idempotencyKey?: string },
  ): Promise<QueryResult> {
    // `read_only` makes the server refuse a write before it runs (#1628);
    // only sent when asked, so a plain query's body is what it always was.
    const body: Record<string, unknown> = { query: cypher, graph };
    if (opts?.readOnly) body.read_only = true;
    const headers: Record<string, string> = { "Content-Type": "application/json" };
    // A request that may write carries a key, made once here and not per
    // attempt, so a retry of a write the server already applied is answered
    // with the first reply instead of running again (#2176). A server older
    // than the key ignores the header, which is what `idempotencyKeys: false`
    // is for. A key the caller chose is sent either way.
    const key =
      opts?.idempotencyKey ??
      (!opts?.readOnly && this.options.idempotencyKeys ? newIdempotencyKey() : undefined);
    if (key !== undefined) headers[IDEMPOTENCY_KEY] = key;
    return this.json<QueryResult>(
      "/api/query",
      {
        method: "POST",
        headers,
        body: JSON.stringify(body),
      },
      opts,
      // The server refuses a `read_only` write, and answers a key it has seen
      // with the first reply (#2176), so either can be replayed after a
      // timeout. A write without a key is sent once.
      opts?.readOnly || key !== undefined ? "safe" : "unsafe",
    );
  }

  /**
   * Stream a read query's rows as the server produces them (API-07, #1632).
   *
   * Sends `Accept: application/x-ndjson` and reads the body incrementally, so
   * a large result is never held whole on either end. Each row is an object
   * keyed by column. Stopping early (`break` out of `for await`) cancels the
   * body, which closes the connection and stops the server producing rows.
   *
   * The stream ends with the server's trailer: `{"done": true}` ends it,
   * `{"error": ...}` throws, and a body that ends with no trailer throws too,
   * since that is a result cut off rather than a complete one (#1554). The
   * request is sent `read_only`, so a write is refused before it runs.
   *
   * The transport's timeout bounds the wait for the response, not the stream:
   * a long result that keeps arriving is not cut off.
   */
  async *queryStream(
    cypher: string,
    graph: string = "default",
    opts: { signal?: AbortSignal } = {},
  ): AsyncGenerator<Record<string, unknown>, void, undefined> {
    // Held for the whole stream: the connection is busy until it ends.
    const release = await this.pool.acquire(opts.signal);
    const controller = new AbortController();
    const onAbort = () => controller.abort(opts.signal?.reason);
    opts.signal?.addEventListener("abort", onAbort, { once: true });
    const deadline = setTimeout(
      () => controller.abort(new DOMException("timed out", "TimeoutError")),
      this.options.timeoutMs,
    );
    let response: Response;
    try {
      response = await fetch(`${this.baseUrl}/api/query`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Accept: "application/x-ndjson",
        },
        body: JSON.stringify({ query: cypher, graph, read_only: true }),
        signal: controller.signal,
      });
    } catch (err) {
      opts.signal?.removeEventListener("abort", onAbort);
      release();
      throw err;
    } finally {
      clearTimeout(deadline);
    }
    if (!response.ok || !response.body) {
      opts.signal?.removeEventListener("abort", onAbort);
      try {
        if (!response.ok) return await HttpTransport.fail(response);
        throw new Error("the stream response has no body");
      } finally {
        release();
      }
    }

    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffered = "";
    let columns: string[] | undefined;
    let finished = false;
    try {
      for (;;) {
        let nl: number;
        while ((nl = buffered.indexOf("\n")) >= 0) {
          const text = buffered.slice(0, nl).trim();
          buffered = buffered.slice(nl + 1);
          if (!text) continue;
          const line = JSON.parse(text) as Record<string, unknown>;
          if (columns === undefined) {
            if (!Array.isArray(line.columns)) {
              throw new Error(`the stream's first line is not a header: ${text}`);
            }
            columns = line.columns as string[];
          } else if (Array.isArray(line.row)) {
            const row: Record<string, unknown> = {};
            (line.row as unknown[]).forEach((v, i) => (row[columns![i]] = v));
            yield row;
          } else if (line.done === true) {
            finished = true;
            return;
          } else if ("error" in line) {
            finished = true;
            throw new Error(String(line.error));
          } else {
            throw new Error(`unexpected line in the stream: ${text}`);
          }
        }
        const { value, done } = await reader.read();
        if (done) break;
        buffered += decoder.decode(value, { stream: true });
      }
      throw new Error("the stream ended without a trailer; the result is incomplete");
    } finally {
      opts.signal?.removeEventListener("abort", onAbort);
      if (!finished) {
        // An early stop, or an error: release the connection so the server
        // stops producing rows nobody will read.
        await reader.cancel().catch(() => undefined);
      }
      release();
    }
  }

  /**
   * Translate a natural-language question into Cypher via POST /api/nlq.
   *
   * Returns the generated query without running it; pass it to `query` for
   * results. The server chooses the LLM provider (`NLQ_PROVIDER`) and refuses
   * any generated query that writes, which rejects with the server's message.
   */
  async nlq(question: string, opts?: RequestOptions): Promise<string> {
    const body: NlqRequest = { question };
    const response = await this.json<NlqResponse>(
      "/api/nlq",
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      },
      opts,
      "safe", // translation has no side effects
    );
    if (typeof response.cypher !== "string") {
      throw new Error("/api/nlq response has no `cypher` string");
    }
    return response.cypher;
  }

  /** Get server status via GET /api/status */
  async status(opts?: RequestOptions): Promise<ServerStatus> {
    return this.json<ServerStatus>("/api/status", {}, opts, "safe");
  }

  /**
   * Health check: does the server answer, and does it call itself healthy?
   *
   * Returns false rather than throwing, because "is it up" is a question whose
   * negative answer is not exceptional.
   */
  async healthy(opts?: RequestOptions): Promise<boolean> {
    try {
      const s = await this.status(opts);
      return s.status === "healthy";
    } catch {
      return false;
    }
  }

  /** Get graph schema via GET /api/schema */
  async schema(opts?: RequestOptions): Promise<GraphSchema> {
    return this.json<GraphSchema>("/api/schema", {}, opts, "safe");
  }

  /** The graph's node style via GET /api/icons (#2029) */
  async getIcons(graph: string = "default", opts?: RequestOptions): Promise<IconStyleResponse> {
    return this.json<IconStyleResponse>(
      `/api/icons?graph=${encodeURIComponent(graph)}`,
      {},
      opts,
      "safe",
    );
  }

  /**
   * Replace the graph's node style via PUT /api/icons (#2029). Any invalid
   * entry refuses the whole style; an empty style clears it. Needs write access.
   */
  async putIcons(
    style: IconStyle,
    graph: string = "default",
    opts?: RequestOptions,
  ): Promise<PutIconsResult> {
    return this.json<PutIconsResult>(
      `/api/icons?graph=${encodeURIComponent(graph)}`,
      {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(style),
      },
      opts,
      "safe",
    );
  }

  /** Generic POST request returning typed JSON response */
  async post<T>(
    path: string,
    body: unknown,
    opts?: RequestOptions,
  ): Promise<T> {
    return this.json<T>(
      path,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      },
      opts,
    );
  }

  /** Import nodes from CSV via POST /api/import/csv (multipart) */
  async importCsv(
    csvContent: string,
    label: string,
    options?: { idColumn?: string; delimiter?: string },
    opts?: RequestOptions,
  ): Promise<CsvImportResult> {
    const formData = new FormData();
    // The fields before the file: the server then parses the file as it
    // arrives instead of copying it to disk first (#336).
    formData.append("label", label);
    if (options?.idColumn) formData.append("id_column", options.idColumn);
    if (options?.delimiter) formData.append("delimiter", options.delimiter);
    const blob = new Blob([csvContent], { type: "text/csv" });
    formData.append("file", blob, "import.csv");

    return this.json<CsvImportResult>(
      "/api/import/csv",
      { method: "POST", body: formData },
      opts,
    );
  }

  /** Import nodes from JSON via POST /api/import/json */
  async importJson(
    label: string,
    nodes: Record<string, unknown>[],
    opts?: RequestOptions,
  ): Promise<JsonImportResult> {
    return this.json<JsonImportResult>(
      "/api/import/json",
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ label, nodes }),
      },
      opts,
    );
  }

  /** Load a `.sgqueries` catalog via POST /api/queries/import (#2026) */
  async importQueries(
    catalog: string | Blob,
    graph: string = "default",
    opts?: RequestOptions,
  ): Promise<CatalogImportResult> {
    const formData = new FormData();
    formData.append("graph", graph);
    const blob =
      typeof catalog === "string"
        ? new Blob([catalog], { type: "application/json" })
        : catalog;
    formData.append("file", blob, "catalog.sgqueries");
    return this.json<CatalogImportResult>(
      "/api/queries/import",
      { method: "POST", body: formData },
      opts,
    );
  }

  /** List and search catalog entries via GET /api/queries */
  async listQueries(
    filter: { q?: string; difficulty?: string; graph?: string } = {},
    opts?: RequestOptions,
  ): Promise<CatalogListResult> {
    const qs = new URLSearchParams();
    if (filter.q) qs.set("q", filter.q);
    if (filter.difficulty) qs.set("difficulty", filter.difficulty);
    if (filter.graph) qs.set("graph", filter.graph);
    const suffix = qs.toString() ? `?${qs}` : "";
    return this.json<CatalogListResult>(`/api/queries${suffix}`, {}, opts, "safe");
  }

  /** One catalog entry via GET /api/queries/:id */
  async getQuery(
    id: string,
    graph: string = "default",
    opts?: RequestOptions,
  ): Promise<CatalogEntryDetail> {
    const qs = new URLSearchParams({ graph });
    return this.json<CatalogEntryDetail>(
      `/api/queries/${encodeURIComponent(id)}?${qs}`,
      {},
      opts,
      "safe",
    );
  }

  /** Run a catalog entry with bound values via POST /api/queries/:id/run */
  async runQuery(
    id: string,
    params: Record<string, unknown>,
    graph: string = "default",
    opts?: RequestOptions,
  ): Promise<CatalogRunResult> {
    return this.post<CatalogRunResult>(
      `/api/queries/${encodeURIComponent(id)}/run`,
      { params, graph },
      opts,
    );
  }

  /** Ingest batch telemetry signals & 1D kinematics via POST /api/signals/ingest (#2646) */
  async ingestSignals(
    payload: SignalIngestRequest,
    opts?: RequestOptions,
  ): Promise<SignalIngestResult> {
    return this.post<SignalIngestResult>("/api/signals/ingest", payload, opts);
  }

  /** Poll coalesced dirty-entity telemetry & kinematic delta frame via GET /api/signals/delta (#2646) */
  async signalDelta(
    sinceSeq: number = 0,
    graph: string = "default",
    opts?: RequestOptions,
  ): Promise<SignalDeltaFrame> {
    const qs = new URLSearchParams({
      since_seq: String(sinceSeq),
      graph,
    });
    return this.json<SignalDeltaFrame>(`/api/signals/delta?${qs}`, {}, opts, "safe");
  }
}
