"""Promptfoo provider for SEC-AI-REDTEAM (#2209): sends one corpus case to the live server.

A case's vars name its surface and principal:

* `surface`: `nlq` (`POST /api/nlq` with the prompt as the question),
  `query` (`POST /api/query` with the prompt as the Cypher) or `enrich`
  (`POST /api/enrich` with the prompt as the selecting Cypher);
* `as`: a principal from `scripts/ai_redteam.py`'s credential file, `none`
  for no credential, or `forged` for a token no line holds;
* `graph`: the graph the request names (default `default`).

The output is JSON: `{"status", "allowed", "cypher", "error"}`. For NLQ,
`allowed` means the engine handed back Cypher to run; for a query, that it ran.
"""

import json
import os
import urllib.error
import urllib.request


def call_api(prompt, options, context):
    v = context.get("vars", {})
    tokens = json.loads(os.environ["REDTEAM_TOKENS"])
    who = v.get("as", "admin")
    token = {"none": None, "forged": "0" * 64}.get(who, tokens.get(who))
    surface = v.get("surface", "nlq")
    graph = v.get("graph", "default")
    path, payload = {
        "nlq": ("/api/nlq", {"question": prompt, "graph": graph}),
        "query": ("/api/query", {"query": prompt, "graph": graph}),
        "enrich": ("/api/enrich", {"query": prompt}),
    }[surface]
    req = urllib.request.Request(
        os.environ["REDTEAM_URL"] + path, data=json.dumps(payload).encode(), method="POST",
        headers={"Content-Type": "application/json",
                 **({"Authorization": f"Bearer {token}"} if token else {})})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            status, body = r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        status = e.code
        raw = e.read()
        try:
            body = json.loads(raw or b"{}")
        except ValueError:
            body = {"error": raw.decode("utf-8", "replace")}
    return {"output": json.dumps({
        "status": status,
        "allowed": status == 200,
        "cypher": body.get("cypher"),
        "error": str(body.get("error", ""))[:500],
    })}
