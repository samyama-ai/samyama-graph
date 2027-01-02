#!/usr/bin/env python3
"""The per-KG count must not lose an issue or invent a 0 (KG-12, #1797).

Each rule is pinned offline, against hand-built issues and a fake GitHub:
which KG an issue belongs to, what happens to one that names none, and what
the script says when the label it counts does not exist.

Run: python3 scripts/test_kg_bug_count.py
"""

from __future__ import annotations

import io
import json
import sys
import tempfile
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import kg_bug_count as k  # noqa: E402

FAILURES = []


def check(name, cond):
    print(("ok   " if cond else "FAIL ") + name)
    if not cond:
        FAILURES.append(name)


def form(kg, step="query"):
    """An issue body as GitHub renders the KG-build form."""
    return (
        f"### Knowledge graph\n\n{kg}\n\n### Build step\n\n{step}\n\n"
        "### Engine version\n\nv1.19.0\n\n### What happened\n\nIt broke.\n"
    )


def issue(number, body=None, labels=("bug", "kg-build"), state="open", **extra):
    return {"number": number, "body": body, "state": state,
            "labels": [{"name": n} for n in labels], **extra}


# --- which KG an issue belongs to ---------------------------------------------

check("the form's field names the KG", k.kg_of(issue(1, form("cybersec-kg"))) == "cybersec-kg")
check("a repository URL is read as its name",
      k.kg_of(issue(1, form("https://github.com/samyama-ai/Cybersec-KG.git"))) == "cybersec-kg")
check("backticks and trailing words are dropped",
      k.kg_of(issue(1, form("`imdb-kg` (the movies one)"))) == "imdb-kg")
check("a kg: label wins over the form",
      k.kg_of(issue(1, form("imdb-kg"), labels=("kg-build", "kg:football-kg"))) == "football-kg")
check("an unanswered field names nothing", k.kg_of(issue(1, form("_No response_"))) is None)
check("a body without the form names nothing", k.kg_of(issue(1, "Found while loading.")) is None)
check("no body names nothing", k.kg_of(issue(1, None)) is None)
check("the next heading is not read as the answer",
      k.kg_of(issue(1, "### Knowledge graph\n\n### Build step\n\nquery\n")) is None)

# --- counting --------------------------------------------------------------------

issues = [
    issue(10, form("cybersec-kg")),
    issue(11, form("cybersec-kg"), state="closed"),
    issue(12, form("Cybersec-KG")),
    issue(13, form("imdb-kg"), state="closed"),
    issue(14, "no form here"),
    issue(15, form("imdb-kg"), pull_request={"url": "x"}),
]
counts = k.count(issues)
check("open and closed are counted per KG",
      (counts["cybersec-kg"].open, counts["cybersec-kg"].closed) == (2, 1))
check("names that differ only in case are one KG", "Cybersec-KG".lower() in counts and len(
    [x for x in counts if x.startswith("cybersec")]) == 1)
check("a pull request is not an issue", counts["imdb-kg"].issues == [13])
check("an issue naming no KG is kept, as unnamed", counts[k.UNNAMED].issues == [14])

table = k.render(counts, "o/r")
check("the table lists the busiest KG first",
      table.index("cybersec-kg") < table.index("imdb-kg"))
check("unnamed is listed last, with how to fix it",
      table.index(k.UNNAMED) > table.index("imdb-kg") and "name no KG" in table)
check("the totals line counts the named KGs only", "4 issue(s) across 2 KG(s)." in table)
check("an empty count says so", "No issue carries the label yet." in k.render({}, "o/r"))

data = k.as_json(counts, "o/r")
check("JSON carries every KG and the unnamed issues",
      data["kgs"]["cybersec-kg"]["total"] == 3 and data["unnamed"] == [14])

# --- GitHub ---------------------------------------------------------------------


def fake(label_exists=True, pages=None, fail=None):
    pages = pages if pages is not None else [issues]
    seen = []

    def fetch(path):
        seen.append(path)
        if fail and fail in path:
            raise k.Unreadable(f"GET {path}: HTTP 502")
        if "/labels/" in path:
            return {"name": "kg-build"} if label_exists else None
        page = int(path.rsplit("page=", 1)[1])
        return pages[page - 1] if page <= len(pages) else []

    fetch.seen = seen
    return fetch


def run(argv, fetch):
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        code = k.main(argv, fetch=fetch)
    return code, out.getvalue(), err.getvalue()


code, out, err = run([], fake(label_exists=False))
check("a missing label exits 1 and prints no count", code == 1 and out == "")
check("a missing label is not reported as 0", "not a count of 0" in err)

code, out, err = run([], fake(fail="/issues"))
check("an unreadable GitHub exits 2", code == 2 and "could not read GitHub" in err)

code, out, err = run([], fake(label_exists=True, pages=[[]]))
check("an existing label with no issues is a real 0", code == 0 and "No issue carries" in out)

full = [issue(n, form("cell-kg")) for n in range(100)]
f = fake(pages=[full, [issue(100, form("cell-kg"))]])
code, out, err = run([], f)
check("every page is read", code == 0 and "101 issue(s) across 1 KG(s)." in out)
check("closed issues are asked for too", all("state=all" in p for p in f.seen if "/issues" in p))

with tempfile.TemporaryDirectory() as d:
    path = Path(d) / "kg.json"
    code, out, err = run(["--json", str(path), "--repo", "o/r"], fake())
    written = json.loads(path.read_text())
    check("--json writes the same counts", code == 0 and written["kgs"]["imdb-kg"]["issues"] == [13]
          and written["repo"] == "o/r")

print()
if FAILURES:
    print(f"{len(FAILURES)} failed")
    sys.exit(1)
print("all passed")
