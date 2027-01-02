"""Tests for the zero-tool-logic ``samyama mcp`` CLI launcher, HTTP bridge,
YAML -> ``.sgqueries`` migration tool, MCP Registry ``server.json``, and
``samyama_mcp`` deprecation policy (#2523).
"""

from __future__ import annotations

import io
import json
import os
import signal
import sys
import threading
import types
import warnings
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

import samyama_cli

SDK_PYTHON_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = SDK_PYTHON_DIR.parent.parent


class _MockMcpHttpHandler(BaseHTTPRequestHandler):
    """Records headers/bodies and simulates Rust ``POST /mcp`` Streamable-HTTP."""

    recorded: list[dict] = []

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        return

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        raw_body = self.rfile.read(length).decode("utf-8")
        msg = json.loads(raw_body)
        self.__class__.recorded.append(
            {
                "path": self.path,
                "auth": self.headers.get("Authorization"),
                "session_id": self.headers.get("Mcp-Session-Id"),
                "body": msg,
            }
        )

        method = msg.get("method")
        if method == "initialize":
            reply = {
                "jsonrpc": "2.0",
                "id": msg["id"],
                "result": {
                    "protocolVersion": "2025-11-25",
                    "serverInfo": {"name": "samyama", "version": "1.17.0"},
                    "capabilities": {"tools": {"listChanged": True}},
                },
            }
            payload = json.dumps(reply).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Mcp-Session-Id", "sess-rust-001")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        elif method == "notifications/initialized":
            self.send_response(202)
            self.send_header("Content-Length", "0")
            self.end_headers()
        elif method == "tools/list":
            reply = {
                "jsonrpc": "2.0",
                "id": msg["id"],
                "result": {"tools": [{"name": "graph_discover_schema"}]},
            }
            payload = json.dumps(reply).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        else:
            reply = {
                "jsonrpc": "2.0",
                "id": msg.get("id"),
                "result": {"content": [{"type": "text", "text": "ok"}]},
            }
            payload = json.dumps(reply).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)


def test_http_bridge_forwards_auth_and_session_id_with_protocol_clean_stdout():
    _MockMcpHttpHandler.recorded = []
    server = HTTPServer(("127.0.0.1", 0), _MockMcpHttpHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        requests = "\n".join(
            [
                json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
                json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
                json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "tools/call",
                        "params": {"name": "graph_discover_schema", "arguments": {}},
                    }
                ),
            ]
        )
        stdin = io.StringIO(requests + "\n")
        stdout = io.StringIO()
        stderr = io.StringIO()

        rc = samyama_cli.run_cli(
            ["mcp", "--url", f"http://127.0.0.1:{port}", "--token", "secret-tok-42"],
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
        )
        assert rc == 0
        assert stderr.getvalue() == ""

        out_lines = [json.loads(line) for line in stdout.getvalue().splitlines() if line.strip()]
        # 3 requests -> 3 responses (the 202 notification emits zero stdout lines).
        assert [m["id"] for m in out_lines] == [1, 2, 3]
        assert out_lines[1]["result"]["tools"] == [{"name": "graph_discover_schema"}]

        rec = _MockMcpHttpHandler.recorded
        assert len(rec) == 4
        assert all(r["path"] == "/mcp" for r in rec)
        assert all(r["auth"] == "Bearer secret-tok-42" for r in rec)
        # First call had no session id; calls 2, 3, 4 echoed `Mcp-Session-Id: sess-rust-001`.
        assert rec[0]["session_id"] is None
        assert rec[1]["session_id"] == "sess-rust-001"
        assert rec[2]["session_id"] == "sess-rust-001"
        assert rec[3]["session_id"] == "sess-rust-001"
    finally:
        server.shutdown()
        server.server_close()


def test_snapshot_mode_dispatches_to_inproc_pyo3_hook(monkeypatch, tmp_path):
    snap = tmp_path / "demo.sgsnap"
    snap.write_bytes(b"sgsnap-stub")
    captured: dict = {}

    fake_mod = types.ModuleType("samyama")

    def _fake_serve_stdio(args):
        captured["args"] = args
        return 0

    fake_mod._mcp_serve_stdio = _fake_serve_stdio  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "samyama", fake_mod)

    out = io.StringIO()
    err = io.StringIO()
    rc = samyama_cli.run_cli(
        [
            "mcp",
            "--snapshot",
            str(snap),
            "--tool-mode",
            "progressive",
            "--max-rows",
            "15",
            "--inline-budget-bytes",
            "2048",
            "--graph",
            "clinical",
            "--injection-guard",
            "flag",
        ],
        stdin=io.StringIO(""),
        stdout=out,
        stderr=err,
    )
    assert rc == 0
    assert captured["args"] == [
        "--snapshot", str(snap), "--graph", "clinical", "--max-rows", "15",
        "--inline-budget-bytes", "2048", "--injection-guard", "flag", "--tool-mode", "progressive",
    ]


def test_several_snapshots_and_catalogs_are_passed_on_and_defaults_are_left_to_the_engine(monkeypatch):
    calls = []
    fake_mod = types.ModuleType("samyama")
    fake_mod._mcp_serve_stdio = lambda args: calls.append(args) or 65  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "samyama", fake_mod)
    before = signal.getsignal(signal.SIGINT)
    argv = ["--snapshot", "a=a.sgsnap", "--snapshot", "b=b.sgsnap", "--catalog", "b=b.json"]
    rc = samyama_cli.run_cli(["mcp", *argv], stdin=io.StringIO(""), stdout=io.StringIO(), stderr=io.StringIO())
    assert (rc, calls) == (65, [argv]), "the engine's status is the exit status"
    assert signal.getsignal(signal.SIGINT) is before


def test_without_the_extension_the_native_binary_gets_the_same_arguments(monkeypatch):
    calls = []
    monkeypatch.setattr(samyama_cli, "_resolve_inproc_pyo3_fn", lambda: None)
    monkeypatch.setattr(samyama_cli, "_find_native_samyama_binary", lambda: "/bin/samyama")
    monkeypatch.setattr(
        samyama_cli.subprocess, "run", lambda cmd: calls.append(cmd) or types.SimpleNamespace(returncode=0)
    )
    samyama_cli.run_cli(["mcp", "--snapshot", "a.sgsnap", "--timeout-ms", "5"])
    assert calls == [["/bin/samyama", "mcp", "--snapshot", "a.sgsnap", "--timeout-ms", "5"]]


def test_convert_config_rewrites_yaml_custom_tools_to_bound_sgqueries(tmp_path):
    pytest.importorskip("yaml")  # the `mcp-legacy` extra
    yaml_cfg = tmp_path / "config.yaml"
    yaml_cfg.write_text(
        """
include_node_tools: false
custom_tools:
  - name: find_trials_for_drug
    description: Find clinical trials testing a named drug
    cypher_template: "MATCH (t:Trial)-[:TESTS_DRUG]->(d:Drug {name: '{drug_name}'}) WHERE t.phase >= {min_phase} RETURN t.nct_id LIMIT {max_results}"
    parameters:
      - name: drug_name
        type: string
        sample: Cardiostat
      - name: min_phase
        type: integer
        default: 2
      - name: max_results
        type: int
        default: 10
""",
        encoding="utf-8",
    )
    out_file = tmp_path / "clinical.sgqueries"
    out = io.StringIO()
    err = io.StringIO()
    rc = samyama_cli.run_cli(
        ["mcp", "convert-config", str(yaml_cfg), "-o", str(out_file), "--tenant", "clinical"],
        stdin=io.StringIO(""),
        stdout=out,
        stderr=err,
    )
    assert rc == 0
    catalog = json.loads(out_file.read_text(encoding="utf-8"))
    assert catalog["format"] == "samyama.queries/1"
    assert catalog["tenant"] == "clinical"
    assert catalog["publishable"] is False
    assert len(catalog["entries"]) == 1

    entry = catalog["entries"][0]
    assert entry["id"] == "find_trials_for_drug"
    # Quotes around '{drug_name}' stripped -> bound $drug_name, and LIMIT {max_results} -> static LIMIT 10!
    assert entry["cypher"] == (
        "MATCH (t:Trial)-[:TESTS_DRUG]->(d:Drug {name: $drug_name}) "
        "WHERE t.phase >= $min_phase RETURN t.nct_id LIMIT 10"
    )
    for bad_marker in ("{{", "}}", "${", "%s", "%d", "#{", "<<"):
        assert bad_marker not in entry["cypher"]
    assert entry["params"] == [
        {"name": "drug_name", "type": "string", "sample": "Cardiostat"},
        {"name": "min_phase", "type": "int", "sample": 2},
    ]


def test_samyama_mcp_emits_deprecation_warning():
    # SamyamaMCPServer imports FastMCP, which is the `mcp-legacy` extra: the
    # PyPI wheel test installs only the wheel, and must skip rather than fail.
    pytest.importorskip("fastmcp")
    import importlib
    import samyama_mcp

    importlib.reload(samyama_mcp)
    with pytest.warns(DeprecationWarning, match="samyama_mcp is deprecated"):
        _ = samyama_mcp.SamyamaMCPServer


def test_samyama_mcp_serve_warns_even_without_the_legacy_extra():
    from samyama_mcp import cli as legacy_cli

    with pytest.warns(DeprecationWarning, match="samyama-mcp-serve is deprecated"):
        with pytest.raises(SystemExit):
            legacy_cli.main(["--help"])


def test_pyproject_decouples_fastmcp_and_server_json_matches_registry_contract():
    pyproject_txt = (SDK_PYTHON_DIR / "pyproject.toml").read_text(encoding="utf-8")
    assert "dependencies = []" in pyproject_txt
    assert 'samyama = "samyama_cli:main"' in pyproject_txt
    assert "mcp-legacy" in pyproject_txt

    server_manifest_path = REPO_ROOT / "server.json"
    assert server_manifest_path.is_file()
    manifest = json.loads(server_manifest_path.read_text(encoding="utf-8"))
    assert "modelcontextprotocol.io/schemas" in manifest["$schema"]
    assert manifest["name"] == "ai.samyama/samyama-graph"
    assert manifest["packages"][0]["registryType"] == "pypi"
    assert manifest["packages"][0]["identifier"] == "samyama"
    assert manifest["packages"][0]["runtimeHint"] == "uvx"
    assert manifest["packages"][0]["transport"]["type"] == "stdio"
    assert manifest["remotes"][0]["type"] == "streamable-http"


# ── Review fixes (#2531) ──────────────────────────────────────────────


def _run(argv, stdin_text=""):
    out, err = io.StringIO(), io.StringIO()
    rc = samyama_cli.run_cli(argv, stdin=io.StringIO(stdin_text), stdout=out, stderr=err)
    return rc, out.getvalue(), err.getvalue()


def test_server_json_passes_the_registry_limits_and_the_pypi_readme_proves_ownership():
    doc = json.loads((REPO_ROOT / "server.json").read_text())
    # The MCP Registry schema (2025-10-17 and 2025-12-11) caps both at 100.
    assert 1 <= len(doc["description"]) <= 100, len(doc["description"])
    assert 1 <= len(doc["title"]) <= 100
    # The registry accepts a PyPI package only if its README names the server.
    readme = (SDK_PYTHON_DIR / "README.md").read_text()
    assert f"mcp-name: {doc['name']}" in readme


def test_demo_snapshot_is_written_to_the_path_for_the_default_graph(monkeypatch):
    calls = []

    class FakeClient:
        def query(self, cypher, graph="default"):
            pass

        def export_snapshot(self, path, graph="default"):
            calls.append((path, graph))
            Path(path).write_bytes(b"x")

    fake = types.ModuleType("samyama")
    fake.SamyamaClient = types.SimpleNamespace(embedded=FakeClient)
    monkeypatch.setitem(sys.modules, "samyama", fake)
    path = samyama_cli._build_demo_snapshot("social")
    try:
        assert calls == [(path, "default")], "export_snapshot takes (path, graph)"
        assert path.endswith(".sgsnap") and Path(path).exists()
    finally:
        os.remove(path)


def test_demo_snapshot_with_the_real_engine_holds_the_social_graph():
    samyama = pytest.importorskip("samyama")
    if not hasattr(getattr(samyama, "SamyamaClient", None), "embedded"):
        pytest.skip("the compiled extension is not installed")
    path = samyama_cli._build_demo_snapshot("social")
    try:
        client = samyama.SamyamaClient.embedded()
        client.import_snapshot(path)
        nodes = client.query("MATCH (n) RETURN count(n) AS c").records[0][0]
        edges = client.query("MATCH ()-[r]->() RETURN count(r) AS c").records[0][0]
        assert (nodes, edges) == (18, 33)
    finally:
        os.remove(path)


class _ExpiringSessionHandler(BaseHTTPRequestHandler):
    """Like the engine's POST /mcp: a request naming an unknown session is 404,
    even an `initialize`; `initialize` without one starts a new session."""

    live: set = set()
    issued = 0
    seen: list = []

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        return

    def do_POST(self) -> None:  # noqa: N802
        msg = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        sid = self.headers.get("Mcp-Session-Id")
        cls = self.__class__
        cls.seen.append((msg.get("method"), sid))
        if sid is not None and sid not in cls.live:
            body = json.dumps({"error": "unknown or ended MCP session; initialize again"}).encode()
            self.send_response(404)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        headers = {}
        if msg.get("method") == "initialize":
            cls.issued += 1
            sid = f"sess-{cls.issued}"
            cls.live.add(sid)
            headers["Mcp-Session-Id"] = sid
        if msg.get("method") == "expire":
            cls.live.clear()  # the server forgets every session (idle timeout, restart)
        body = json.dumps({"jsonrpc": "2.0", "id": msg.get("id"), "result": {}}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        for k, v in headers.items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def test_the_bridge_recovers_when_the_server_forgets_the_session():
    _ExpiringSessionHandler.live, _ExpiringSessionHandler.issued, _ExpiringSessionHandler.seen = set(), 0, []
    server = HTTPServer(("127.0.0.1", 0), _ExpiringSessionHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        lines = [
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
            {"jsonrpc": "2.0", "id": 2, "method": "expire"},
            {"jsonrpc": "2.0", "id": 3, "method": "tools/list"},  # 404: session gone
            {"jsonrpc": "2.0", "id": 4, "method": "initialize", "params": {}},  # must start a new one
            {"jsonrpc": "2.0", "id": 5, "method": "tools/list"},
        ]
        rc, out, _ = _run(
            ["mcp", "--url", f"http://127.0.0.1:{server.server_address[1]}"],
            "".join(json.dumps(m) + "\n" for m in lines),
        )
        assert rc == 0
        replies = [json.loads(l) for l in out.splitlines()]
        assert [r["id"] for r in replies] == [1, 2, 3, 4, 5]
        assert "error" in replies[2] and "404" in replies[2]["error"]["message"]
        assert "error" not in replies[3] and "error" not in replies[4], replies
        assert _ExpiringSessionHandler.seen[3:] == [("initialize", None), ("tools/list", "sess-2")]
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize(
    "url, token, says",
    [
        ("http://graph.example.org", "t0k", "only over https"),
        ("graph.example.org:8080", "t0k", "only over https"),  # a bare host defaults to http
        ("http://10.1.2.3:8080", "t0k", "only over https"),
        ("https://user:pw@graph.example.org", None, "user name or password"),
        ("ftp://graph.example.org", None, "http or https"),
    ],
)
def test_the_bridge_refuses_a_url_that_would_leak_the_credential(url, token, says, monkeypatch):
    monkeypatch.delenv("SAMYAMA_MCP_TOKEN", raising=False)
    argv = ["mcp", "--url", url] + (["--token", token] if token else [])
    rc, out, err = _run(argv, json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping"}) + "\n")
    assert rc == samyama_cli.EX_USAGE
    assert out == "" and says in err and (token is None or token not in err)


def test_a_token_from_the_environment_is_held_to_the_same_rule(monkeypatch):
    monkeypatch.setenv("SAMYAMA_MCP_TOKEN", "from-env")
    rc, _, err = _run(["mcp", "--url", "http://graph.example.org"])
    assert rc == samyama_cli.EX_USAGE and "only over https" in err


def test_a_token_over_http_to_this_machine_and_no_token_over_http_are_fine():
    assert samyama_cli.check_bridge_url("http://localhost:8080/mcp", True) is None
    assert samyama_cli.check_bridge_url("http://127.0.0.1:8080/mcp", True) is None
    assert samyama_cli.check_bridge_url("http://[::1]:8080/mcp", True) is None
    assert samyama_cli.check_bridge_url("http://graph.example.org/mcp", False) is None
    assert samyama_cli.check_bridge_url("https://graph.example.org/mcp", True) is None


def _convert(template, params):
    return samyama_cli.convert_custom_tools_dict_to_sgqueries(
        {"custom_tools": [{"name": "t", "cypher_template": template, "parameters": params}]}
    )["entries"][0]


@pytest.mark.parametrize(
    "template, says",
    [
        ("MATCH (p:Person) WHERE p.title = 'Dr. {name}' RETURN p", "inside a longer string"),
        ('MATCH (p:Person) WHERE p.title = "{name} Jr" RETURN p', "inside a longer string"),
        ("MATCH (n:`{name}`) RETURN count(n) AS c", "where a label or property name goes"),
    ],
)
def test_a_placeholder_that_cannot_be_bound_is_refused_with_the_reason(template, says):
    with pytest.raises(ValueError, match=says):
        _convert(template, [{"name": "name", "type": "string", "default": "x"}])


def test_whole_value_placeholders_still_convert():
    e = _convert(
        "MATCH (p:Person {name: '{name}'}) WHERE p.x = \"{name}\" OR p.y = {name} RETURN p",
        [{"name": "name", "type": "string", "default": "Ann"}],
    )
    assert e["cypher"] == "MATCH (p:Person {name: $name}) WHERE p.x = $name OR p.y = $name RETURN p"
    # A literal string that merely contains braces, not a parameter, is left alone.
    e = _convert("RETURN '{not_a_param}' AS s", [])
    assert e["cypher"] == "RETURN '{not_a_param}' AS s"


@pytest.mark.parametrize("given, want", [("false", False), ("No", False), ("0", False), ("true", True), (True, True), (0, False)])
def test_a_boolean_sample_is_read_as_the_word_says(given, want):
    e = _convert("MATCH (p) WHERE p.active = {a} RETURN p", [{"name": "a", "type": "bool", "default": given}])
    assert e["params"] == [{"name": "a", "type": "bool", "sample": want}]


def test_convert_config_reports_an_unconvertible_tool_instead_of_writing_it(tmp_path):
    pytest.importorskip("yaml")
    cfg = tmp_path / "c.yaml"
    cfg.write_text(
        "custom_tools:\n  - name: bad\n    cypher_template: \"MATCH (n:`{l}`) RETURN n\"\n"
        "    parameters:\n      - name: l\n        type: string\n"
    )
    out_file = tmp_path / "c.sgqueries"
    rc, out, err = _run(["mcp", "convert-config", str(cfg), "-o", str(out_file)])
    assert rc == samyama_cli.EX_DATAERR
    assert "custom tool 'bad'" in err and not out_file.exists() and out == ""

