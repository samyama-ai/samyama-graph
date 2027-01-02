import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { createServer, type Server } from "node:http";
import { HttpTransport } from "../src/http-client.js";

/**
 * `HttpTransport` trims trailing slashes off its base URL without a regex
 * (js/polynomial-redos, CodeQL).
 *
 * `baseUrl.replace(/\/+$/, "")` is correct and quadratic. The cost is invisible
 * for the input it looks written for -- a URL that ends in slashes matches on
 * the first attempt -- and appears only when a run of slashes is followed by
 * something else, so that `\/+` matches and `$` fails at every start position.
 * The constructor is the whole attack surface: it runs before any request, so a
 * caller that builds a base URL from a path, a redirect or a config value hands
 * the regex its input directly.
 */

/** Records the path of every request and replies with a minimal status body. */
function recorder(): Promise<{ url: string; paths: string[]; close: () => void }> {
  const paths: string[] = [];
  const server: Server = createServer((req, res) => {
    paths.push(req.url ?? "");
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ status: "ok" }));
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      const port = typeof addr === "object" && addr !== null ? addr.port : 0;
      resolve({
        url: `http://127.0.0.1:${port}`,
        paths,
        close: () => server.close(),
      });
    });
  });
}

describe("base URL trimming", () => {
  test("a trailing slash does not become a double slash in the request path", async () => {
    const server = await recorder();
    try {
      for (const suffix of ["", "/", "//", "///"]) {
        const transport = new HttpTransport(`${server.url}${suffix}`, { maxRetries: 0 });
        await transport.status();
      }
    } finally {
      server.close();
    }
    assert.deepEqual(
      server.paths,
      ["/api/status", "/api/status", "/api/status", "/api/status"],
      "every base URL should resolve to the same path, with no leading `//`",
    );
  });

  test("construction is linear in a run of slashes, not quadratic", () => {
    // A ratio against a benign base URL of the SAME length, measured in this
    // process: an absolute bound would encode this machine's speed (#587).
    //
    // `"/".repeat(n) + "x"` is the adversarial shape; `"x".repeat(n) + "x"` is
    // the benign one. Under the regex the first was ~15,000x the second at
    // n = 40,000 and took 1.8s; under an index walk both are a single pass.
    const n = 40_000;
    const base = "http://127.0.0.1:8080/";
    const adversarial = base + "/".repeat(n) + "x";
    const benign = base + "x".repeat(n) + "x";

    // Warm the constructor so the first call does not pay for JIT alone.
    new HttpTransport(base, { maxRetries: 0 });

    const timeOf = (input: string): number => {
      const started = process.hrtime.bigint();
      new HttpTransport(input, { maxRetries: 0 });
      return Number(process.hrtime.bigint() - started);
    };

    // Take the best of a few runs each: a GC pause lands on whichever call it
    // lands on, and this assertion is about complexity, not scheduling.
    const best = (input: string): number =>
      Math.min(...Array.from({ length: 5 }, () => timeOf(input)));

    const slow = best(adversarial);
    const fast = best(benign);
    const ratio = slow / Math.max(fast, 1);

    assert.ok(
      ratio < 50,
      `trimming ${n} trailing slashes took ${ratio.toFixed(1)}x a same-length ` +
        `base URL with no slashes (${slow}ns vs ${fast}ns); a regex-based trim ` +
        `is several thousand x here, so this indicates the regex is back`,
    );
  });

  test("a base URL that is nothing but slashes trims to empty", () => {
    // The index walk has to stop at 0 rather than run off the front.
    const transport = new HttpTransport("///", { maxRetries: 0 });
    assert.equal(
      (transport as unknown as { baseUrl: string }).baseUrl,
      "",
      "`///` should trim to the empty string without throwing",
    );
  });
});
