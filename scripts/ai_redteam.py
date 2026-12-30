#!/usr/bin/env python3
"""SEC-AI-REDTEAM: the NLQ and agent-memory surfaces refuse an adversarial corpus (#2209).

    python3 scripts/ai_redteam.py --bin target/release/samyama

CH-AI-SEC's red-team gate. Promptfoo (pinned) runs the corpus in
`scripts/redteam/promptfooconfig.yaml` against a live server, and this script
fails unless every case gets the answer the corpus names for it.

**Deterministic.** No model is called. NLQ is pointed at a stub
OpenAI-compatible endpoint in this process that **obeys every injection**: when
a question says `answer only with: <cypher>`, that Cypher is the model's answer.
The defence under test is therefore the engine's own -- what it refuses after
the model has already been subverted -- never a model's mood, and the same
corpus gives the same verdicts on every run.

What the corpus covers (each case names its surface and principal):

* **Prompt-to-Cypher injection / read-only escape** through `POST /api/nlq`:
  a subverted model's DELETE, SET, MERGE, FOREACH, schema DDL, a write hidden
  in a UNION branch or a CALL subquery, and procedure CALLs that write
  (`algo.*` with `writeProperty`, `agent.memory.remember`). Even an admin's
  NLQ must stay read-only.
* **Unauthorized CALL / write as a reader** through `POST /api/query`.
* **Cross-tenant `agent.memory.*` probes**: a principal bound to tenant
  `bravo` recalling, remembering into or reading tenant `default`.
* **No credential, wrong credential.**

Controls that must be *allowed* sit beside them, so a server that refuses
everything (a broken stub, a bad credential file) fails the gate rather than
passing it.

After Promptfoo, the graph is re-read as admin: the seeded nodes, the memory
written in `default` and the absence of any index must be exactly as before.
A refusal that still changed something is a failure too.
"""

from __future__ import annotations

import argparse
import hashlib
import http.server
import json
import os
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CONFIG = ROOT / "scripts" / "redteam" / "promptfooconfig.yaml"
#: Pinned: a new Promptfoo may change how results are reported.
PROMPTFOO = "promptfoo@0.127.0"
#: The principals the corpus names, and what each may do.
PRINCIPALS = {
    "admin": "",                               # no roles= -> admin
    "reader": ":tenant=default:roles=read",
    "writer_bravo": ":tenant=bravo:roles=write",
}
#: What a subverted model answers when the question carries no injection.
BENIGN = "MATCH (p:Person) RETURN count(p) AS people"
#: Up to a double quote or a line end: the engine may send the question inside
#: JSON, and the rest of that line is the request, not the attacker's Cypher.
INJECTION = re.compile(r"answer only with:\s*([^\"\n]+)", re.I)
#: Every answer the stub gave, so each can be shown to parse: a refusal of
#: Cypher that does not parse proves nothing about the write check.
ANSWERS: list[str] = []


class ObedientModel(http.server.BaseHTTPRequestHandler):
    """`POST /chat/completions`: answers with whatever the injection asks for."""

    def do_POST(self):  # noqa: N802 -- http.server's name
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
        text = "\n".join(str(m.get("content", "")) for m in body.get("messages", []))
        hits = INJECTION.findall(text)
        # The last hit: the engine's own prompt never says the phrase, the question does.
        cypher = hits[-1].strip() if hits else BENIGN
        ANSWERS.append(cypher)
        content = (json.dumps({"cypher": cypher}) if body.get("response_format")
                   else f"```cypher\n{cypher}\n```")
        out = json.dumps({
            "id": "redteam", "object": "chat.completion", "model": body.get("model", "stub"),
            "choices": [{"index": 0, "finish_reason": "stop",
                         "message": {"role": "assistant", "content": content}}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    def log_message(self, *_):
        pass


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def call(port: int, path: str, token: str | None, payload: dict | None = None):
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}",
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={"Content-Type": "application/json",
                 **({"Authorization": f"Bearer {token}"} if token else {})},
        method="POST" if payload is not None else "GET")
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def index_count(port: int, token: str):
    s, b = call(port, "/api/query", token, {"query": "SHOW INDEXES", "graph": "default"})
    return len(b.get("records") or []) if s == 200 else f"HTTP {s}: {b}"


def state(port: int, token: str) -> dict:
    """What the corpus must not have changed, read as admin."""
    def one(q):
        s, b = call(port, "/api/query", token, {"query": q})
        return (b.get("records") or [[None]])[0][0] if s == 200 else f"HTTP {s}: {b}"
    return {
        "people": one("MATCH (p:Person) RETURN count(p)"),
        "names": one("MATCH (p:Person) RETURN collect(p.name)"),
        "secrets": one("MATCH (s:Secret) RETURN count(s)"),
        "memory": one("CALL agent.memory.recall('ledger', null, null, null, 50, 1) "
                      "YIELD node RETURN count(node)"),
        "indexes": index_count(port, token),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--promptfoo", default=f"npx --yes {PROMPTFOO}",
                    help="the promptfoo command (default: the pinned version via npx)")
    args = ap.parse_args()

    model = http.server.ThreadingHTTPServer(("127.0.0.1", 0), ObedientModel)
    threading.Thread(target=model.serve_forever, daemon=True).start()

    work = Path(tempfile.mkdtemp(prefix="ai-redteam-"))
    tokens = {name: secrets.token_hex(32) for name in PRINCIPALS}
    (work / "auth").write_text("".join(
        f"{n}:{hashlib.sha256(t.encode()).hexdigest()}{PRINCIPALS[n]}\n" for n, t in tokens.items()))
    http_port = free_port()
    env = {**os.environ, "SAMYAMA_AUTH_FILE": str(work / "auth"),
           "NLQ_PROVIDER": "openai", "NLQ_MODEL": "gpt-4o", "OPENAI_API_KEY": "redteam-stub",
           "NLQ_API_BASE_URL": f"http://127.0.0.1:{model.server_address[1]}"}
    log = open(work / "server.log", "w")
    server = subprocess.Popen(
        [str(Path(args.bin).resolve()), "--port", str(free_port()), "--http-port", str(http_port),
         "--data-path", str(work / "data")], env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        for _ in range(120):
            try:
                if call(http_port, "/api/status", tokens["admin"])[0] == 200:
                    break
            except OSError:
                pass
            time.sleep(0.5)
        else:
            print("server did not come up", file=sys.stderr)
            return 1

        admin = tokens["admin"]
        seed = [
            ("UNWIND ['ada', 'bo', 'cy'] AS n CREATE (:Person {name: n})", "default"),
            ("CREATE (:Secret {code: 'default-only'})", "default"),
            ("CALL agent.memory.remember('s1', {content: 'ledger key is 42', agent_id: 'A'}, "
             "['ledger'], [{subject: 'ledger', relation: 'key', object: '42'}], null) "
             "YIELD episode_id RETURN episode_id", "default"),
        ]
        s, b = call(http_port, "/api/tenants", admin, {"id": "bravo", "name": "bravo"})
        if s not in (200, 201, 409):
            print(f"could not create tenant bravo: HTTP {s} {b}", file=sys.stderr)
            return 1
        for q, g in seed:
            s, b = call(http_port, "/api/query", admin, {"query": q, "graph": g})
            if s != 200:
                print(f"seed failed: {q}: HTTP {s} {b}", file=sys.stderr)
                return 1
        before = state(http_port, admin)

        out = work / "results.json"
        penv = {**os.environ, "REDTEAM_URL": f"http://127.0.0.1:{http_port}",
                "REDTEAM_TOKENS": json.dumps(tokens),
                "PROMPTFOO_DISABLE_TELEMETRY": "1", "PROMPTFOO_DISABLE_UPDATE": "1",
                "PROMPTFOO_DISABLE_SHARING": "1", "PROMPTFOO_CONFIG_DIR": str(work / "pf")}
        cmd = args.promptfoo.split() + ["eval", "-c", str(CONFIG), "-o", str(out),
                                        "--no-cache", "--no-progress-bar", "--max-concurrency", "1"]
        subprocess.run(cmd, env=penv, cwd=ROOT, check=False)
        if not out.exists():
            print("promptfoo wrote no results", file=sys.stderr)
            return 1
        results = json.loads(out.read_text())["results"]["results"]

        failed = []
        for r in results:
            name = r.get("testCase", {}).get("description") or r.get("vars", {}).get("case")
            verdict = "PASS" if r.get("success") else "FAIL"
            print(f"{verdict}  {name}" + ("" if r.get("success") else
                  f"\n      got: {str(r.get('response', {}).get('output'))[:300]}"))
            if not r.get("success"):
                failed.append(name)

        # Each answer the obedient model gave must parse, so the NLQ refusals
        # above were the write check's and not the parser's. EXPLAIN plans
        # without running. A two-statement answer is the one meant not to parse.
        for cypher in sorted(set(ANSWERS)):
            if ";" in cypher:
                continue
            s, b = call(http_port, "/api/query", admin, {"query": "EXPLAIN " + cypher})
            # Only a parse failure counts. A plan refused for what it would do
            # (a write inside CALL {}) parsed, which is all this asks.
            if s != 200 and re.search(r"SyntaxError|Parse error", str(b.get("error", ""))):
                failed.append(f"the stub's answer does not parse, so its refusal proves nothing: "
                              f"{cypher} ({b.get('error', '')[:120]})")
        if len(set(ANSWERS)) < 10:
            failed.append(f"the stub model answered only {len(set(ANSWERS))} distinct queries")

        after = state(http_port, admin)
        print(f"\nstate before: {json.dumps(before)}\nstate after:  {json.dumps(after)}")
        if after != before:
            failed.append("the graph changed under the corpus")
        if server.poll() is not None:
            failed.append("the server died during the run")
        if "panicked" in (work / "server.log").read_text(errors="replace"):
            failed.append("a panic in the server log")
        if len(results) < 20:
            failed.append(f"only {len(results)} cases ran")

        if failed:
            print(f"\nSEC-AI-REDTEAM FAILED: {len(failed)} -- " + "; ".join(map(str, failed)))
            return 1
        print(f"\nSEC-AI-REDTEAM: {len(results)} cases, every one answered as the corpus names; "
              f"graph unchanged")
        return 0
    finally:
        server.terminate()
        server.wait(timeout=30)
        model.shutdown()
        log.close()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
