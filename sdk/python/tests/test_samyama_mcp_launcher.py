"""Tests for the zero-tool-logic ``samyama mcp`` CLI launcher, HTTP bridge,
YAML -> ``.sgqueries`` migration tool, MCP Registry ``server.json``, and
``samyama_mcp`` deprecation policy (#2523).
"""

from __future__ import annotations

import io
import json
import os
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

    def _fake_serve_stdio(**kwargs):
        captured.update(kwargs)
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
        ],
        stdin=io.StringIO(""),
        stdout=out,
        stderr=err,
    )
    assert rc == 0
    assert captured == {
        "snapshot": str(snap),
        "catalog": None,
        "tool_mode": "progressive",
        "max_rows": 15,
        "inline_budget_bytes": 2048,
        "timeout_ms": None,
        "graph": "clinical",
    }


def test_convert_config_rewrites_yaml_custom_tools_to_bound_sgqueries(tmp_path):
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
    import importlib
    import samyama_mcp
    from samyama_mcp import cli as legacy_cli

    importlib.reload(samyama_mcp)
    with pytest.warns(DeprecationWarning, match="samyama_mcp is deprecated"):
        _ = samyama_mcp.SamyamaMCPServer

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
