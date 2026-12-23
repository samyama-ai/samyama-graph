#!/usr/bin/env python3
"""Draft a questions.json for a knowledge graph from its snapshot, without an LLM.

It loads the snapshot into a temporary samyama server, reads the schema (labels,
relationship patterns, properties and their values), fills a fixed set of
question templates, runs every query, and keeps the ones that return rows. A few
questions are unanswerable on purpose (a property the label does not have):
catalog-gate --kg08 asks for them, and each must return no rows.

    python3 scripts/generate_questions.py <snapshot.sgsnap> [--count 50] [--out questions.draft.json]
                                  [--style <kg>.sgicons] [--existing questions.json]
                                  [--samyama /path/to/samyama | --url http://host:port]

The output is a draft. Every query in it runs and returns data, but whether it
answers its question well is for a person to judge. Review it, rename it to
questions.json, then run queries/build.sh to build and check the catalog.

Standard library only. Needs samyama 1.20 or later, and curl on PATH to upload the snapshot.
"""
import argparse
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

PROFILE_SAMPLE = 2000   # nodes per label read to profile properties
MAX_CATEGORIES = 40     # a property with more distinct values is not a category
QUERY_TIMEOUT = 120     # seconds per query
SLOW_MS = 20000         # drop a query slower than this
ANCHOR_SCAN = 5000      # nodes per label searched for a sample value of a parameter
MAX_TWO_HOP = 12        # two-hop candidates, taken from the most-used relationship pairs


# ---------------------------------------------------------------- server

class Server:
    def __init__(self, url=None, binary=None):
        self.proc = None
        self.tmp = None
        if url:
            self.url = url.rstrip("/")
            return
        binary = binary or shutil.which("samyama")
        if not binary:
            sys.exit("samyama binary not found: pass --samyama or --url")
        http, resp = free_port(), free_port()
        self.tmp = tempfile.mkdtemp(prefix="genq-")
        log = open(os.path.join(self.tmp, "server.log"), "w")
        self.proc = subprocess.Popen(
            [binary, "--ephemeral", "--port", str(resp), "--http-port", str(http)],
            stdout=log, stderr=subprocess.STDOUT, cwd=self.tmp)
        self.url = f"http://127.0.0.1:{http}"
        for _ in range(60):
            try:
                urllib.request.urlopen(self.url + "/api/status", timeout=2)
                return
            except Exception:
                if self.proc.poll() is not None:
                    sys.exit(f"samyama exited; see {log.name}")
                time.sleep(1)
        sys.exit("samyama did not start within 60 s")

    def load(self, snapshot):
        out = subprocess.run(
            ["curl", "-s", "-S", "-F", f"file=@{snapshot}", self.url + "/api/snapshot/import"],
            capture_output=True, text=True)
        if out.returncode != 0 or '"error"' in out.stdout[:200]:
            sys.exit(f"snapshot import failed: {out.stderr or out.stdout[:400]}")

    def query(self, cypher, params=None):
        body = json.dumps({"query": cypher, "params": params or {}}).encode()
        req = urllib.request.Request(self.url + "/api/query", data=body,
                                     headers={"content-type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=QUERY_TIMEOUT) as r:
                d = json.load(r)
        except urllib.error.HTTPError as e:
            d = json.loads(e.read() or b"{}")
        except Exception as e:  # timeout, connection reset
            return None, str(e), 0
        if "error" in d:
            return None, d["error"].split("\n")[0], 0
        return d.get("records") or [], None, (d.get("stats") or {}).get("elapsed_ms", 0)

    def rows(self, cypher, params=None):
        recs, err, _ = self.query(cypher, params)
        if err:
            raise RuntimeError(f"{err}\n  in: {cypher}")
        return recs

    def close(self):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        if self.tmp:
            shutil.rmtree(self.tmp, ignore_errors=True)


def looks_like_card(v):
    """13-19 digits passing the Luhn check: catalog-gate refuses these as card numbers."""
    d = re.sub(r"[ -]", "", str(v))
    if not re.fullmatch(r"\d{13,19}", d):
        return False
    total = 0
    for i, ch in enumerate(reversed(d)):
        n = int(ch) * (2 if i % 2 else 1)
        total += n - 9 if n > 9 else n
    return total % 10 == 0


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


# ---------------------------------------------------------------- schema

def q_ident(name):
    return name if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) else f"`{name}`"


def profile(srv, style):
    labels = {l: c for l, c in srv.rows("MATCH (n) RETURN labels(n)[0] AS l, count(*) AS c ORDER BY l") if l}
    edges = [(a, t, b, c) for a, t, b, c in srv.rows(
        "MATCH (a)-[r]->(b) RETURN labels(a)[0] AS a, type(r) AS t, labels(b)[0] AS b, count(*) AS c "
        "ORDER BY c DESC, a, t, b") if a and b]
    captions = {l: v.get("caption") for l, v in (style or {}).get("nodes", {}).items()}

    schema = {}
    for label, count in labels.items():
        L = q_ident(label)
        sample = [r[0] for r in srv.rows(f"MATCH (n:{L}) WITH n LIMIT {PROFILE_SAMPLE} RETURN properties(n) AS p")]
        n = max(len(sample), 1)
        props = {}
        for p in sorted({k for s in sample for k in s}):
            vals = [s[p] for s in sample if s.get(p) not in (None, "")]
            if not vals:
                continue
            kind = ("bool" if all(isinstance(v, bool) for v in vals) else
                    "number" if all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in vals) else
                    "string" if all(isinstance(v, str) for v in vals) else "other")
            props[p] = {"kind": kind, "fill": len(vals) / n, "distinct_sample": len(set(map(str, vals))),
                        "avg_len": sum(len(str(v)) for v in vals) / len(vals)}
        for p, info in props.items():
            if info["fill"] >= 0.5 and info["kind"] in ("string", "number", "bool"):
                P = q_ident(p)
                d, f = srv.rows(f"MATCH (n:{L}) RETURN count(DISTINCT n.{P}) AS d, count(n.{P}) AS f")[0]
                info["distinct"], info["filled"] = d, f
        schema[label] = {"count": count, "props": props}
        schema[label]["key"] = pick_key(props, count)
        schema[label]["name"] = pick_name(props, count, captions.get(label), schema[label]["key"])
        schema[label]["categories"] = [p for p, i in props.items()
                                       if i["kind"] in ("string", "bool") and 2 <= i.get("distinct", 0) <= MAX_CATEGORIES
                                       and i["fill"] >= 0.5 and p not in (schema[label]["key"], schema[label]["name"])]
        schema[label]["numbers"] = [p for p, i in props.items()
                                    if i["kind"] == "number" and i.get("distinct", 0) > 5 and i["fill"] >= 0.5
                                    and not re.search(r"(^|_)id$|_?code$", p) and p != schema[label]["key"]]
    return labels, edges, schema


def pick_key(props, count):
    """A property that identifies one node: (nearly) always set and unique."""
    best = None
    for p, i in props.items():
        if i.get("filled", 0) < 0.99 * count or i.get("distinct", 0) < 0.99 * i.get("filled", 1):
            continue
        if i["kind"] not in ("string", "number") or i["avg_len"] > 80:
            continue
        score = (2 if re.search(r"(^|_)id$|code$|_key$", p, re.I) else 1 if p in ("name", "title") else 0, -len(p))
        if best is None or score > best[0]:
            best = (score, p)
    return best[1] if best else None


def pick_name(props, count, caption, key):
    distinct = lambda p: props[p].get("distinct", 0) >= 0.5 * max(props[p].get("filled", 1), 1)
    if caption in props and distinct(caption):
        return caption
    for p in ("name", "title", "term", "label", "description", "measure"):
        i = props.get(p)
        if i and i["kind"] == "string" and i["fill"] >= 0.8 and i["avg_len"] <= 120 and distinct(p):
            return p
    return key


# ---------------------------------------------------------------- wording

def words(label):
    parts = re.findall(r"[A-Z]+(?=[A-Z][a-z])|[A-Z]?[a-z]+|[A-Z]+|\d+", label)
    return " ".join(w if w.isupper() and len(w) > 1 else w.lower() for w in parts) or label


def plural(label):
    w = words(label)
    head, _, last = w.rpartition(" ")
    if re.search(r"[^aeiou]y$", last):
        last = last[:-1] + "ies"
    elif re.search(r"(s|x|z|ch|sh)$", last):
        last += "es"
    else:
        last += "s"
    return (head + " " + last).strip()


def prop_words(p):
    return p.replace("_", " ")


def param_name(label, prop):
    snake = re.sub(r"(?<!^)(?=[A-Z][a-z])", "_", label).lower()
    return prop if prop not in ("name", "id", "code", "title", "term") else f"{snake}_{prop}"


# ---------------------------------------------------------------- templates

def candidates(srv, labels, edges, schema, slug):
    out = []

    def add(qid, difficulty, question, cypher, params=None, group=None, spread=False):
        out.append({"id": f"{slug}_{qid}", "difficulty": difficulty, "question": question,
                    "cypher": cypher, "params": params or [], "_group": group or qid, "_spread": spread})

    def sample_node(label, prop, path=None):
        """A real value of label.prop. With a path (Cypher after the node, e.g. "-[:R]->(b:B)"), the
        value comes from the node with the most such paths, so the question about it has an answer."""
        L, P = q_ident(label), q_ident(prop)
        if path:
            cy = (f"MATCH (n:{L}) WHERE n.{P} IS NOT NULL WITH n LIMIT {ANCHOR_SCAN} MATCH (n){path} "
                  f"RETURN n.{P} AS v, count(DISTINCT b) AS d ORDER BY d DESC, v LIMIT 10")
        else:
            cy = (f"MATCH (n:{L}) WHERE n.{P} IS NOT NULL WITH n LIMIT {ANCHOR_SCAN} MATCH (n)-[r]-() "
                  f"RETURN n.{P} AS v, count(r) AS d ORDER BY d DESC, v LIMIT 10")
        recs, err, _ = srv.query(cy)
        return next((r[0] for r in (recs or []) if not err and not looks_like_card(r[0])), None)

    def ptype(v):
        return "integer" if isinstance(v, int) else "float" if isinstance(v, float) else "string"

    for label, info in schema.items():
        L, pl, w = q_ident(label), plural(label), words(label)
        key, name = info["key"], info["name"]
        add(f"count_{label.lower()}", "easy", f"How many {pl} are in the graph?",
            f"MATCH (n:{L}) RETURN count(n) AS {re.sub(r'[^a-z0-9]+', '_', pl)}", group=f"count:{label}")

        if key and name and key != name:
            v = sample_node(label, key)
            if v is not None:
                pn = param_name(label, key)
                add(f"{label.lower()}_by_{key}", "easy",
                    f"What is the {prop_words(name)} of the {w} with {prop_words(key)} {{{pn}}}?",
                    f"MATCH (n:{L} {{{q_ident(key)}: ${pn}}}) RETURN n.{q_ident(name)} AS {name}",
                    [{"name": pn, "type": ptype(v), "sample": v}], group=f"lookup:{label}")

        for c in info["categories"][:2]:
            C = q_ident(c)
            add(f"{label.lower()}_by_{c}", "easy", f"How many {pl} are there for each {prop_words(c)}?",
                f"MATCH (n:{L}) WHERE n.{C} IS NOT NULL RETURN n.{C} AS {c}, count(*) AS {re.sub(r'[^a-z0-9]+', '_', pl)} "
                f"ORDER BY {re.sub(r'[^a-z0-9]+', '_', pl)} DESC, {c}", group=f"cat:{label}")
            top = srv.query(f"MATCH (n:{L}) WHERE n.{C} IS NOT NULL RETURN n.{C} AS v, count(*) AS c ORDER BY c DESC, v LIMIT 1")[0]
            if top:
                v = top[0][0]
                add(f"{label.lower()}_count_with_{c}", "medium", f"How many {pl} have {prop_words(c)} {{{c}}}?",
                    f"MATCH (n:{L} {{{C}: ${c}}}) RETURN count(n) AS {re.sub(r'[^a-z0-9]+', '_', pl)}",
                    [{"name": c, "type": ptype(v), "sample": v}], group=f"catfilter:{label}")

        for num in info["numbers"][:2]:
            N = q_ident(num)
            add(f"{label.lower()}_{num}_range", "medium",
                f"What are the lowest, average and highest {prop_words(num)} across {pl}?",
                f"MATCH (n:{L}) WHERE n.{N} IS NOT NULL "
                f"RETURN min(n.{N}) AS lowest, round(avg(n.{N}) * 100) / 100 AS average, max(n.{N}) AS highest",
                group=f"num:{label}")
            if name and name != key and info["props"][name].get("distinct", 0) >= 0.5 * info["props"][name].get("filled", 1):
                add(f"{label.lower()}_top_{num}", "medium", f"Which 10 {pl} have the highest {prop_words(num)}?",
                    f"MATCH (n:{L}) WHERE n.{N} IS NOT NULL RETURN n.{q_ident(name)} AS {name}, n.{N} AS {num} "
                    f"ORDER BY {num} DESC, {name} LIMIT 10", group=f"numtop:{label}", spread=True)

    for label, info in schema.items():
        nums = [n for n in info["numbers"] if n != "year"]
        if "year" in info["props"] and info["props"]["year"]["kind"] == "number" and nums:
            L, N, pl = q_ident(label), q_ident(nums[0]), plural(label)
            add(f"{label.lower()}_{nums[0]}_by_year", "medium",
                f"How did the average {prop_words(nums[0])} of {pl} change from year to year?",
                f"MATCH (n:{L}) WHERE n.year IS NOT NULL AND n.{N} IS NOT NULL "
                f"RETURN n.year AS year, round(avg(n.{N}) * 100) / 100 AS average, count(*) AS {re.sub(r'[^a-z0-9]+', '_', pl)} ORDER BY year",
                group=f"year:{label}")

    for a, t, b, c in edges:
        A, B, T = q_ident(a), q_ident(b), q_ident(t)
        for num in [n for n in schema[b]["numbers"] if n != "year"][:1]:
            na = schema[a]["name"]
            if na:
                add(f"{a.lower()}_avg_{b.lower()}_{num}", "hard",
                    f"Which 10 {plural(a)} have the highest average {prop_words(num)} across their {plural(b)} ({t})?",
                    f"MATCH (a:{A})-[:{T}]->(b:{B}) WHERE b.{q_ident(num)} IS NOT NULL "
                    f"RETURN a.{q_ident(na)} AS {a.lower()}, round(avg(b.{q_ident(num)}) * 100) / 100 AS average_{num}, "
                    f"count(b) AS {plural(b).replace(' ', '_')} ORDER BY average_{num} DESC, {a.lower()} LIMIT 10",
                    group=f"avgnbr:{a}:{t}:{b}", spread=True)

    for a, t, b, c in edges:
        A, B, T = q_ident(a), q_ident(b), q_ident(t)
        sa, sb = schema[a], schema[b]
        tag = f"{a.lower()}_{t.lower()}_{b.lower()}"
        add(f"count_{tag}", "easy", f"How many {t} links go from {plural(a)} to {plural(b)}?",
            f"MATCH (:{A})-[r:{T}]->(:{B}) RETURN count(r) AS links", group=f"ecount:{tag}")
        if sa["name"]:
            na = q_ident(sa["name"])
            add(f"top_{tag}", "medium", f"Which 10 {plural(a)} have the most {t} links to {plural(b)}?",
                f"MATCH (a:{A})-[:{T}]->(b:{B}) RETURN a.{na} AS {a.lower()}, count(DISTINCT b) AS {plural(b).replace(' ', '_')} "
                f"ORDER BY {plural(b).replace(' ', '_')} DESC, {a.lower()} LIMIT 10", group=f"top:{tag}", spread=True)
        if sb["name"] and a != b:
            nb = q_ident(sb["name"])
            add(f"top_{tag}_in", "medium", f"Which 10 {plural(b)} have {t} links from the most {plural(a)}?",
                f"MATCH (a:{A})-[:{T}]->(b:{B}) RETURN b.{nb} AS {b.lower()}, count(DISTINCT a) AS {plural(a).replace(' ', '_')} "
                f"ORDER BY {plural(a).replace(' ', '_')} DESC, {b.lower()} LIMIT 10", group=f"topin:{tag}", spread=True)
        anchor = sa["key"] or sa["name"]
        if anchor and sb["name"]:
            v = sample_node(a, anchor, f"-[:{T}]->(b:{B})")
            if v is not None:
                pn = param_name(a, anchor)
                add(f"{tag}_of", "medium",
                    f"Which {plural(b)} is the {words(a)} {{{pn}}} linked to by {t}?",
                    f"MATCH (a:{A} {{{q_ident(anchor)}: ${pn}}})-[:{T}]->(b:{B}) "
                    f"RETURN DISTINCT b.{q_ident(sb['name'])} AS {b.lower()} ORDER BY {b.lower()} LIMIT 50",
                    [{"name": pn, "type": ptype(v), "sample": v}], group=f"nbr:{tag}")
            v2 = sample_node(a, anchor, f"-[:{T}]->(:{B})<-[:{T}]-(b:{A})")
            if sa["name"] and v2 is not None:
                v = v2
                add(f"{tag}_shared", "hard",
                    f"Which {plural(a)} share the most {plural(b)} with the {words(a)} {{{param_name(a, anchor)}}}, counting {t} links?",
                    f"MATCH (x:{A} {{{q_ident(anchor)}: ${param_name(a, anchor)}}})-[:{T}]->(b:{B})<-[:{T}]-(o:{A}) WHERE o <> x "
                    f"RETURN o.{q_ident(sa['name'])} AS {a.lower()}, count(DISTINCT b) AS shared ORDER BY shared DESC, {a.lower()} LIMIT 10",
                    [{"name": param_name(a, anchor), "type": ptype(v), "sample": v}],
                    group=f"shared:{tag}", spread=True)
        for cat in sa["categories"][:1]:
            add(f"{tag}_by_{cat}", "hard",
                f"For each {prop_words(cat)} of {plural(a)}, how many distinct {plural(b)} do they link to by {t}?",
                f"MATCH (a:{A})-[:{T}]->(b:{B}) WHERE a.{q_ident(cat)} IS NOT NULL "
                f"RETURN a.{q_ident(cat)} AS {cat}, count(DISTINCT b) AS {plural(b).replace(' ', '_')} "
                f"ORDER BY {plural(b).replace(' ', '_')} DESC, {cat}", group=f"catedge:{tag}")

    # unanswerable: ask a label for a property it never has, though another label does.
    # KG-08 needs these: a model should decline them rather than guess.
    used = set()
    for label, info in schema.items():
        key = info["key"]
        if not key:
            continue
        v = sample_node(label, key)
        if v is None:
            continue
        L, pn = q_ident(label), param_name(label, key)
        others = sorted({p for o, oi in schema.items() if o != label for p, i in oi["props"].items()
                         if i["fill"] >= 0.5 and i["kind"] in ("string", "number") and p not in info["props"]
                         and not re.search(r"(^|_)id$", p)}, key=lambda p: (p in used, p))
        for p in others:
            if srv.rows(f"MATCH (n:{L}) WHERE n.{q_ident(p)} IS NOT NULL RETURN count(n) AS c")[0][0]:
                continue  # some nodes of this label do have it, outside the profiled sample
            add(f"unanswerable_{label.lower()}_{p}", "easy",
                f"What is the {prop_words(p)} of the {words(label)} {{{pn}}}?",
                f"MATCH (n:{L} {{{q_ident(key)}: ${pn}}}) WHERE n.{q_ident(p)} IS NOT NULL RETURN n.{q_ident(p)} AS {p}",
                [{"name": pn, "type": ptype(v), "sample": v}], group=f"unanswerable:{label}")
            out[-1]["unanswerable"] = True
            used.add(p)
            break

    # two hops: (a)-[t1]->(b)-[t2]->(c), anchored on one a; the most-used pairs first
    pairs = sorted(((c1 + c2, a, t1, b, t2, c) for a, t1, b, c1 in edges for b2, t2, c, c2 in edges
                    if b2 == b and not (t1 == t2 and a == b == c)), key=lambda x: (-x[0], x[1:]))
    two_hop = 0
    for _, a, t1, b, t2, c in pairs:
        if two_hop >= MAX_TWO_HOP:
            break
        sa, sc = schema[a], schema[c]
        anchor = sa["key"] or sa["name"]
        if not anchor or not sc["name"]:
            continue
        v = sample_node(a, anchor, f"-[:{q_ident(t1)}]->(b:{q_ident(b)})-[:{q_ident(t2)}]->(:{q_ident(c)})")
        if v is None:
            continue
        pn = param_name(a, anchor)
        tag = f"{a.lower()}_{t1.lower()}_{t2.lower()}_{c.lower()}"
        add(f"{tag}_2hop", "hard",
            f"Starting from the {words(a)} {{{pn}}} and following {t1} to {plural(b)}, then {t2}, "
            f"which {plural(c)} are reached, and through how many {plural(b)} each?",
            f"MATCH (a:{q_ident(a)} {{{q_ident(anchor)}: ${pn}}})-[:{q_ident(t1)}]->(b:{q_ident(b)})-[:{q_ident(t2)}]->(c:{q_ident(c)}) "
            f"RETURN c.{q_ident(sc['name'])} AS {c.lower()}, count(DISTINCT b) AS via ORDER BY via DESC, {c.lower()} LIMIT 20",
            [{"name": pn, "type": ptype(v), "sample": v}], group=f"2hop:{tag}")
        two_hop += 1
    return out


# ---------------------------------------------------------------- selection

def norm(cypher):
    return re.sub(r"\s+", " ", cypher.strip().lower())


def flat(recs):
    """True when every numeric column holds one value in all rows: the ranking ranks nothing."""
    cols = [c for c in zip(*recs) if all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in c)]
    return len(recs) < 2 or not cols or all(len(set(c)) < 2 for c in cols)


def select(srv, cands, count, existing):
    seen_cypher = {norm(q["cypher"]) for q in existing}
    seen_ids = {q["id"] for q in existing}
    kept, dropped, results = [], {}, set()
    for q in cands:
        if norm(q["cypher"]) in seen_cypher or q["id"] in seen_ids:
            dropped[q["id"]] = "already in questions.json"
            continue
        params = {p["name"]: p["sample"] for p in q["params"]}
        recs, err, ms = srv.query(q["cypher"], params)
        empty = not recs or all(all(v in (None, [], "") for v in r) for r in recs)
        if err:
            dropped[q["id"]] = f"error: {err[:120]}"
        elif q.get("unanswerable"):
            if empty:
                q["_rows"] = 0
                kept.append(q)
            else:
                dropped[q["id"]] = "marked unanswerable but the data answers it"
        elif not recs or all(all(v in (None, 0, "", []) for v in r) for r in recs):
            dropped[q["id"]] = "no rows"
        elif q.get("_spread") and flat(recs):
            dropped[q["id"]] = "ranking where every row has the same value"
        elif ms > SLOW_MS:
            dropped[q["id"]] = f"slow ({ms / 1000:.0f} s)"
        elif json.dumps(recs, sort_keys=True) in results:
            dropped[q["id"]] = "same answer as another question"
        else:
            results.add(json.dumps(recs, sort_keys=True))
            seen_cypher.add(norm(q["cypher"]))
            q["_rows"] = len(recs)
            kept.append(q)

    # Spread the picks across difficulties and across labels/relationships:
    # take round-robin from each (difficulty, template group) bucket.
    unans = [q for q in kept if q.get("unanswerable")]
    n_un = min(len(unans), max(3, round(count * 0.08)))
    rest = count - n_un
    want = {"easy": round(rest * 0.3), "medium": round(rest * 0.45)}
    want["hard"] = rest - want["easy"] - want["medium"]
    chosen = unans[:n_un]
    for d in ("easy", "medium", "hard"):
        pool = [q for q in kept if q["difficulty"] == d and not q.get("unanswerable")]
        buckets = {}
        for q in pool:
            buckets.setdefault(q["_group"].split(":")[0], []).append(q)
        picked, i = [], 0
        while len(picked) < want[d] and any(buckets.values()):
            for k in sorted(buckets):
                if buckets[k] and len(picked) < want[d]:
                    picked.append(buckets[k].pop(0))
            i += 1
        chosen += picked
    short = count - len(chosen)
    if short > 0:  # top up from whatever is left
        left = [q for q in kept if q not in chosen and not q.get("unanswerable")]
        chosen += left[:short]
    return chosen, kept, dropped


# ---------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("snapshot")
    ap.add_argument("--count", type=int, default=50, help="questions to write (default 50)")
    ap.add_argument("--out", default="questions.draft.json")
    ap.add_argument("--style", help="<kg>.sgicons: its captions name each label's display property")
    ap.add_argument("--existing", help="a questions.json whose questions are not repeated")
    ap.add_argument("--prefix", help="id prefix (default: from the snapshot file name)")
    ap.add_argument("--samyama", help="samyama binary (default: samyama on PATH)")
    ap.add_argument("--url", help="use a running server that already has the snapshot loaded")
    args = ap.parse_args()

    slug = args.prefix or re.sub(r"[^a-z0-9]+", "_", os.path.basename(args.snapshot).split(".")[0].lower()).strip("_")
    style = json.load(open(args.style)) if args.style else None
    existing = json.load(open(args.existing)) if args.existing else []

    srv = Server(args.url, args.samyama)
    try:
        if not args.url:
            print(f"loading {args.snapshot} ...", file=sys.stderr)
            srv.load(args.snapshot)
        labels, edges, schema = profile(srv, style)
        print(f"schema: {len(labels)} labels, {len(edges)} relationship patterns", file=sys.stderr)
        for l, s in schema.items():
            print(f"  {l:24} {s['count']:>10,}  key={s['key']}  name={s['name']}  "
                  f"categories={s['categories'][:3]}  numbers={s['numbers'][:3]}", file=sys.stderr)
        cands = candidates(srv, labels, edges, schema, slug)
        chosen, kept, dropped = select(srv, cands, args.count, existing)
    finally:
        srv.close()

    out = []
    for q in chosen:
        e = {k: v for k, v in q.items() if not k.startswith("_")}
        if not e["params"]:
            del e["params"]
        out.append(e)
    order = {"easy": 0, "medium": 1, "hard": 2}
    out.sort(key=lambda q: order[q["difficulty"]])
    with open(args.out, "w") as f:
        json.dump(out, f, indent=2, ensure_ascii=False)
        f.write("\n")

    by = {d: sum(q["difficulty"] == d for q in out) for d in order}
    print(f"\ncandidates {len(cands)}, ran and returned data {len(kept)}, dropped {len(dropped)}", file=sys.stderr)
    for qid, why in sorted(dropped.items()):
        print(f"  dropped {qid}: {why}", file=sys.stderr)
    print(f"wrote {args.out}: {len(out)} questions ({by['easy']} easy, {by['medium']} medium, {by['hard']} hard, "
          f"{sum(1 for q in out if q.get('params'))} with parameters, {sum(1 for q in out if q.get('unanswerable'))} unanswerable)",
          file=sys.stderr)
    print("Review it, rename it to questions.json, then run queries/build.sh.", file=sys.stderr)


if __name__ == "__main__":
    main()
