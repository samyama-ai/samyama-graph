"""Thin zero-dependency Python CLI launcher for ``samyama`` (``uvx samyama mcp``, #2523).

Holds **no MCP tool logic of its own**:
1. ``samyama mcp --url <http(s)://host[:port][/mcp]> [--token <t>]``:
   Pure message-passing bridge between stdio (newline-delimited JSON-RPC) and
   the Rust engine's ``POST /mcp`` Streamable-HTTP endpoint, forwarding
   ``Authorization: Bearer <token>`` and round-tripping ``Mcp-Session-Id``.
2. ``samyama mcp --snapshot <g.sgsnap>`` (or ``--demo social``):
   Dispatches in-process to the PyO3 Rust MCP entrypoint
   (``samyama._mcp_serve_stdio``) in the wheel, or, without it, delegates to
   a native ``samyama`` engine binary (``SAMYAMA_BIN`` / non-self ``PATH``).
3. ``samyama mcp convert-config <config.yaml> [-o <catalog.sgqueries>]``:
   Migrates legacy ``samyama_mcp`` YAML ``custom_tools`` templates into a bound-
   parameter ``samyama.queries/1`` ``.sgqueries`` JSON catalog for ``--catalog``.
"""

from __future__ import annotations

import argparse
import hashlib
import ipaddress
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import urllib.error
import urllib.request
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO, TextIO
from urllib.parse import urlsplit

EX_USAGE = 64
EX_DATAERR = 65
EX_UNAVAILABLE = 69
EX_IOERR = 74

TOOL_MODES = ("auto", "lazy", "progressive", "eager")
INJECTION_GUARDS = ("off", "flag", "wrap", "wrap-all")


def normalize_mcp_url(raw_url: str) -> str:
    """Ensure a remote base URL points at the engine's ``/mcp`` route."""
    u = raw_url.strip()
    if not u:
        raise ValueError("--url must not be empty")
    if "://" not in u:
        u = f"http://{u}"
    # Preserve explicit path if caller already supplied `/mcp` or a custom gateway path.
    scheme_sep = u.find("://") + 3
    slash_idx = u.find("/", scheme_sep)
    if slash_idx == -1:
        return f"{u}/mcp"
    path = u[slash_idx:]
    if path in ("", "/"):
        return f"{u.rstrip('/')}/mcp"
    return u


def check_bridge_url(endpoint: str, has_token: bool) -> str | None:
    """Why ``endpoint`` must not be used, or ``None`` when it is fine.

    A user name or password in the URL would be sent to every hop and end up in
    logs. A bearer token is sent only over ``https``, or over plain ``http`` to
    this machine, where nothing else can read it on the way.
    """
    parts = urlsplit(endpoint)
    if parts.scheme not in ("http", "https"):
        return f"--url must be http or https, not {parts.scheme or 'nothing'}"
    if parts.username or parts.password:
        return "--url must not contain a user name or password; pass the token with --token or SAMYAMA_MCP_TOKEN"
    if has_token and parts.scheme == "http" and not _is_loopback(parts.hostname):
        return (
            f"a token is sent only over https, or over http to this machine; "
            f"{parts.hostname or 'the host'} is neither"
        )
    return None


def _is_loopback(host: str | None) -> bool:
    if host is None:
        return False
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def serve_http_bridge(
    url: str,
    token: str | None = None,
    timeout_ms: int | None = None,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    """Pass newline-delimited JSON-RPC messages between stdio and ``POST /mcp``.

    Contains zero MCP tool logic: every schema, security gate, answer budget,
    and session state decision lives inside the Rust ``POST /mcp`` handler.
    """
    in_stream = stdin if stdin is not None else sys.stdin
    out_stream = stdout if stdout is not None else sys.stdout
    err_stream = stderr if stderr is not None else sys.stderr

    endpoint = normalize_mcp_url(url)
    effective_token = token if token is not None else os.environ.get("SAMYAMA_MCP_TOKEN")
    refusal = check_bridge_url(endpoint, bool(effective_token))
    if refusal:
        print(f"samyama mcp: {refusal}", file=err_stream)
        return EX_USAGE
    timeout_sec = (timeout_ms / 1000.0) if timeout_ms and timeout_ms > 0 else 60.0
    session_id: str | None = None

    for raw_line in in_stream:
        line = raw_line.strip()
        if not line:
            continue

        req_id = None
        is_notification = False
        try:
            parsed = json.loads(line)
            if isinstance(parsed, dict):
                req_id = parsed.get("id")
                is_notification = "id" not in parsed and "method" in parsed
        except json.JSONDecodeError:
            # Forward raw payload to engine so the Rust JSON-RPC parser returns its canonical -32700 error.
            pass

        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if effective_token:
            auth_val = (
                effective_token
                if effective_token.lower().startswith("bearer ")
                else f"Bearer {effective_token}"
            )
            headers["Authorization"] = auth_val
        if session_id:
            headers["Mcp-Session-Id"] = session_id

        req = urllib.request.Request(
            endpoint,
            data=line.encode("utf-8"),
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
                returned_sid = resp.headers.get("Mcp-Session-Id")
                if returned_sid:
                    session_id = returned_sid
                status = getattr(resp, "status", 200)
                body = resp.read().decode("utf-8").strip()
                if status in (202, 204) or not body:
                    continue
                for out_line in _extract_jsonrpc_lines(body):
                    out_stream.write(out_line + "\n")
                    out_stream.flush()
        except urllib.error.HTTPError as exc:
            returned_sid = exc.headers.get("Mcp-Session-Id") if exc.headers else None
            if returned_sid:
                session_id = returned_sid
            elif exc.code == 404 and session_id:
                # The server no longer knows this session (idle timeout, restart,
                # eviction) and answers 404 to anything that names it, even a new
                # `initialize`. Forget it, so the client's next `initialize` can
                # start a new one instead of failing for ever.
                session_id = None
            err_body = ""
            try:
                err_body = exc.read().decode("utf-8", errors="replace").strip()
            except Exception:
                pass
            if err_body and _looks_like_jsonrpc(err_body):
                out_stream.write(err_body.splitlines()[0].strip() + "\n")
                out_stream.flush()
            elif not is_notification:
                err_msg = f"HTTP {exc.code} from {endpoint}"
                if err_body:
                    err_msg = f"{err_msg}: {err_body[:240]}"
                print(f"samyama mcp bridge: {err_msg}", file=err_stream)
                out_stream.write(
                    json.dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": {"code": -32000, "message": err_msg},
                        }
                    )
                    + "\n"
                )
                out_stream.flush()
        except Exception as exc:
            err_msg = f"transport error contacting {endpoint}: {exc}"
            print(f"samyama mcp bridge: {err_msg}", file=err_stream)
            if not is_notification:
                out_stream.write(
                    json.dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": {"code": -32000, "message": err_msg},
                        }
                    )
                    + "\n"
                )
                out_stream.flush()

    return 0


def _looks_like_jsonrpc(text: str) -> bool:
    try:
        obj = json.loads(text)
    except json.JSONDecodeError:
        return False
    return isinstance(obj, dict) and obj.get("jsonrpc") == "2.0"


def _extract_jsonrpc_lines(body: str) -> list[str]:
    """Handle either direct JSON responses or ``text/event-stream`` ``data:`` frames."""
    stripped = body.strip()
    if stripped.startswith("{") or stripped.startswith("["):
        return [json.dumps(json.loads(stripped), separators=(",", ":"))]
    out: list[str] = []
    for line in stripped.splitlines():
        line = line.strip()
        if line.startswith("data:"):
            payload = line[5:].strip()
            if payload:
                out.append(payload)
    return out if out else [stripped]


def _find_native_samyama_binary() -> str | None:
    """Locate a compiled Rust ``samyama`` binary without recursively matching this Python script."""
    env_bin = os.environ.get("SAMYAMA_BIN")
    if env_bin and os.path.isfile(env_bin) and os.access(env_bin, os.X_OK):
        return env_bin

    self_paths = {Path(sys.argv[0]).resolve()} if sys.argv and sys.argv[0] else set()
    py_scripts_dir = Path(sys.executable).resolve().parent
    for entry in os.environ.get("PATH", "").split(os.pathsep):
        if not entry:
            continue
        candidate = Path(entry) / ("samyama.exe" if os.name == "nt" else "samyama")
        if not (candidate.is_file() and os.access(candidate, os.X_OK)):
            continue
        resolved = candidate.resolve()
        if resolved in self_paths or resolved.parent == py_scripts_dir:
            continue
        # Ensure candidate is an ELF/Mach-O/PE binary rather than a Python console script.
        try:
            with open(resolved, "rb") as fh:
                head = fh.read(4)
            if head.startswith(b"#!"):
                continue
        except OSError:
            continue
        return str(resolved)
    return None


def _build_demo_snapshot(demo_name: str, graph: str = "default") -> str:
    """Materialize a built-in demo dataset into a temporary ``.sgsnap`` file."""
    if demo_name != "social":
        raise ValueError(f"unsupported demo dataset: {demo_name!r}")
    import samyama
    from samyama_mcp.cli import _build_social_demo

    client = samyama.SamyamaClient.embedded()
    _build_social_demo(client, graph=graph)
    fd, tmp_path = tempfile.mkstemp(prefix="samyama_demo_social_", suffix=".sgsnap")
    os.close(fd)
    client.export_snapshot(tmp_path, graph)
    return tmp_path


def _resolve_inproc_pyo3_fn():
    """Return the in-process PyO3 ``serve_stdio`` function if compiled into ``samyama``."""
    try:
        import samyama  # type: ignore
    except ImportError:
        return None
    fn = getattr(samyama, "_mcp_serve_stdio", None)
    if callable(fn):
        return fn
    submod = getattr(samyama, "_mcp", None)
    if submod is not None:
        fn = getattr(submod, "serve_stdio", None)
        if callable(fn):
            return fn
    return None


def _serve_args(args: argparse.Namespace, snapshots: list[str]) -> list[str]:
    """The engine's own ``samyama mcp`` arguments, for either way of running it.

    Only what was asked for: the engine has the defaults, and an older native
    binary does not know every option.
    """
    out: list[str] = []
    for snapshot in snapshots:
        out += ["--snapshot", snapshot]
    for catalog in args.catalog or []:
        out += ["--catalog", catalog]
    for name in ("graph", "max_rows", "inline_budget_bytes", "max_row_bytes", "timeout_ms", "injection_guard"):
        value = getattr(args, name)
        if value is not None:
            out += ["--" + name.replace("_", "-"), str(value)]
    if args.tool_mode != "auto":
        out += ["--tool-mode", args.tool_mode]
    return out


@contextmanager
def _interruptible():
    """Let Ctrl-C end the process while the engine reads stdin.

    Python's own handler only sets a flag for the interpreter to see, and the
    interpreter does not run again until the engine returns.
    """
    if threading.current_thread() is not threading.main_thread():
        yield  # Only the main thread may set a handler.
        return
    previous = signal.signal(signal.SIGINT, signal.SIG_DFL)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, previous)


def convert_custom_tools_dict_to_sgqueries(
    data: dict,
    tenant: str | None = None,
) -> dict:
    """Convert a parsed legacy ``samyama_mcp`` YAML config dict into a ``samyama.queries/1`` catalog.

    Rewrites legacy ``'{param}'`` / ``"{param}"`` / ``{param}`` placeholders into
    bound ``$param`` Cypher parameters (preventing interpolation markers refused
    by ``samyama::snapshot::verify::validate_entry_shape``), and substitutes
    static integer defaults on ``LIMIT {limit}`` / ``SKIP {skip}`` where deferred
    row-count parameters are forbidden (#1156).
    """
    entries: list[dict] = []
    for raw_tool in data.get("custom_tools", []) or []:
        tool_id = str(raw_tool["name"]).strip()
        description = str(raw_tool.get("description", "")).strip() or tool_id
        cypher = str(raw_tool["cypher_template"]).strip()
        raw_params = raw_tool.get("parameters", []) or []

        param_meta: dict[str, tuple[str, object]] = {}
        for p in raw_params:
            pname = str(p["name"]).strip()
            ptype = _normalize_param_type(str(p.get("type", "string")))
            sample = p.get("sample", p.get("default", _default_sample_for_type(ptype)))
            sample = _coerce_sample(ptype, sample)
            param_meta[pname] = (ptype, sample)

        _refuse_unbindable_placeholders(tool_id, cypher, param_meta)

        # 1. Inline static integer bounds on LIMIT/SKIP `{param}` or `$param` (#1156).
        def _replace_limit_skip(match: re.Match[str]) -> str:
            kw = match.group(1)
            pname = match.group(2)
            _, sample_val = param_meta.get(pname, ("int", 25))
            bound_int = int(sample_val) if isinstance(sample_val, (int, float)) else 25
            return f"{kw} {max(1, bound_int)}"

        cypher = re.sub(
            r"\b(LIMIT|SKIP)\s+(?:\{(\w+)\}|\$(\w+))",
            lambda m: _replace_limit_skip(
                re.match(r"(LIMIT|SKIP)\s+(\w+)", f"{m.group(1)} {m.group(2) or m.group(3)}")  # type: ignore[arg-type]
            ),
            cypher,
            flags=re.IGNORECASE,
        )

        # 2. Rewrite `'{{name}}'`, `'{name}'`, `"{name}"`, `{{name}}`, `${name}`, `{name}` -> `$name`,
        #    for declared parameters only: a literal such as `'{other}'` is text and stays text.
        for pname in param_meta:
            n = re.escape(pname)
            cypher = re.sub(rf"""['"]\{{\{{\s*{n}\s*\}}\}}['"]""", f"${pname}", cypher)
            cypher = re.sub(rf"""['"]\{{\s*{n}\s*\}}['"]""", f"${pname}", cypher)
            cypher = re.sub(rf"\{{\{{\s*{n}\s*\}}\}}", f"${pname}", cypher)
            cypher = re.sub(rf"\$\{{\s*{n}\s*\}}", f"${pname}", cypher)
            # Single braces: Cypher `{prop: $val}` maps stay intact, since `prop:` is no bare name.
            cypher = re.sub(rf"\{{\s*{n}\s*\}}", f"${pname}", cypher)

        referenced = _referenced_cypher_params(cypher)
        params_out: list[dict] = []
        for pname in referenced:
            ptype, sample_val = param_meta.get(pname, ("string", "sample"))
            spec: dict = {"name": pname, "type": ptype, "sample": sample_val}
            params_out.append(spec)

        placeholder_hash = hashlib.sha256(f"{tool_id}:{cypher}".encode("utf-8")).hexdigest()[:16]
        entry: dict = {
            "id": tool_id,
            "question": description,
            "paraphrases": [],
            "difficulty": "medium",
            "cypher": cypher,
            "rows": 1,
            "hash": placeholder_hash,
            "unanswerable": False,
            "params": params_out,
            "work": 100,
        }
        entries.append(entry)

    catalog: dict = {
        "format": "samyama.queries/1",
        "generated_by": "samyama mcp convert-config",
        "provenance": "authored",
        "publishable": False,
        "entries": entries,
    }
    if tenant:
        catalog["tenant"] = tenant
    return catalog


_QUOTED = re.compile(r"""'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|`[^`]*`""")


def _refuse_unbindable_placeholders(tool_id: str, cypher: str, params: dict) -> None:
    """Raise ``ValueError`` for a placeholder that cannot become a bound ``$param``.

    Only a whole value can be a parameter. A placeholder inside a longer string
    (``'Dr. {name}'``) would become the literal text ``$name``, and one in
    backticks (`` `{label}` ``) would name a label or property called ``$name``:
    both silently wrong queries. Refused with the reason instead, as #2469's
    ``bind_template`` refuses them in the legacy server.
    """
    for m in _QUOTED.finditer(cypher):
        quote, body = m.group(0)[0], m.group(0)[1:-1]
        for name in params:
            if not re.search(rf"\{{\{{?\s*{re.escape(name)}\s*\}}\}}?", body):
                continue
            if quote == "`":
                raise ValueError(
                    f"custom tool {tool_id!r}: `{body}` puts parameter {name!r} where a label or "
                    f"property name goes; only a value can be a parameter"
                )
            if not re.fullmatch(rf"\s*\{{\{{?\s*{re.escape(name)}\s*\}}\}}?\s*", body):
                raise ValueError(
                    f"custom tool {tool_id!r}: {quote}{body}{quote} puts parameter {name!r} inside a "
                    f"longer string, which cannot be bound; build the string in Cypher instead "
                    f"(e.g. 'Dr. ' + ${name})"
                )


_TRUE_WORDS = ("true", "yes", "1")
_FALSE_WORDS = ("false", "no", "0")


def _normalize_param_type(raw_type: str) -> str:
    t = raw_type.strip().lower()
    if t in ("int", "integer", "i64"):
        return "int"
    if t in ("float", "number", "double", "f64"):
        return "float"
    if t in ("bool", "boolean"):
        return "bool"
    return "string"


def _default_sample_for_type(ptype: str) -> object:
    return {"int": 1, "float": 1.0, "bool": True}.get(ptype, "sample")


def _coerce_sample(ptype: str, val: object) -> object:
    if ptype == "int":
        return int(val) if isinstance(val, (int, float, str)) and str(val).lstrip("-").isdigit() else 1
    if ptype == "float":
        try:
            return float(val)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            return 1.0
    if ptype == "bool":
        # bool("false") is True: read the words YAML users write instead.
        if isinstance(val, str):
            word = val.strip().lower()
            if word in _TRUE_WORDS:
                return True
            if word in _FALSE_WORDS:
                return False
            raise ValueError(f"{val!r} is not a boolean sample; use true or false")
        return bool(val)
    return str(val)


def _referenced_cypher_params(cypher: str) -> list[str]:
    seen: list[str] = []
    for m in re.finditer(r"\$([A-Za-z0-9_]+)", cypher):
        name = m.group(1)
        if name not in seen:
            seen.append(name)
    return seen


def _run_convert_config(argv: list[str], stdout: TextIO, stderr: TextIO) -> int:
    parser = argparse.ArgumentParser(
        prog="samyama mcp convert-config",
        description="Convert legacy samyama_mcp YAML custom_tools to a .sgqueries catalog (#2523).",
    )
    parser.add_argument("yaml_path", help="Path to legacy samyama_mcp config.yaml.")
    parser.add_argument(
        "-o",
        "--output",
        default=None,
        help="Output .sgqueries file path (writes to stdout when omitted).",
    )
    parser.add_argument(
        "--tenant",
        default=None,
        help="Optional tenant name recorded in the catalog header.",
    )
    args = parser.parse_args(argv)

    try:
        import yaml  # type: ignore
    except ImportError:
        print(
            "samyama mcp convert-config requires PyYAML (`pip install 'samyama[mcp-legacy]'` or `pip install pyyaml`).",
            file=stderr,
        )
        return EX_UNAVAILABLE

    try:
        with open(args.yaml_path, encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}
    except OSError as exc:
        print(f"could not read {args.yaml_path}: {exc}", file=stderr)
        return EX_DATAERR

    try:
        catalog = convert_custom_tools_dict_to_sgqueries(raw, tenant=args.tenant)
    except (KeyError, ValueError) as exc:
        print(f"could not convert {args.yaml_path}: {exc}", file=stderr)
        return EX_DATAERR
    rendered = json.dumps(catalog, indent=2) + "\n"
    if args.output:
        Path(args.output).write_text(rendered, encoding="utf-8")
        print(
            f"Converted {len(catalog['entries'])} custom tool(s) -> {args.output}",
            file=stderr,
        )
    else:
        stdout.write(rendered)
        stdout.flush()
    return 0


def _run_mcp(argv: list[str], stdin: TextIO, stdout: TextIO, stderr: TextIO) -> int:
    if argv and argv[0] == "convert-config":
        return _run_convert_config(argv[1:], stdout=stdout, stderr=stderr)

    parser = argparse.ArgumentParser(
        prog="samyama mcp",
        description="Serve the Samyama Rust MCP server over stdio or bridge stdio to POST /mcp.",
    )
    parser.add_argument(
        "--snapshot",
        action="append",
        help="A local .sgsnap snapshot file. Repeat as name=file to serve several graphs.",
    )
    parser.add_argument(
        "--catalog",
        action="append",
        help="An optional .sgqueries catalog; name=file with several graphs.",
    )
    parser.add_argument(
        "--tool-mode",
        choices=TOOL_MODES,
        default="auto",
        help="Tool exposure mode (default: auto).",
    )
    parser.add_argument("--max-rows", type=int, default=None, help="Maximum rows returned inline (default: 20).")
    parser.add_argument(
        "--inline-budget-bytes",
        type=int,
        default=None,
        help="Maximum inline JSON byte budget per tool response (default: 4096).",
    )
    parser.add_argument(
        "--max-row-bytes",
        type=int,
        default=None,
        help="Maximum JSON bytes of any one row (default: 4194304).",
    )
    parser.add_argument(
        "--injection-guard",
        choices=INJECTION_GUARDS,
        default=None,
        help="What to do with text in answers that reads like instructions (default: wrap).",
    )
    parser.add_argument(
        "--timeout-ms",
        type=int,
        default=None,
        help="Per-query timeout in milliseconds.",
    )
    parser.add_argument("--graph", default=None, help="The graph's name, when there is one snapshot (default: default).")
    parser.add_argument(
        "--demo",
        choices=["social"],
        default=None,
        help="Materialize a built-in demo dataset snapshot (e.g. 'social') and serve it.",
    )
    parser.add_argument(
        "--url",
        default=None,
        help="Bridge stdio JSON-RPC messages to a remote Samyama server's POST /mcp endpoint.",
    )
    parser.add_argument(
        "--token",
        default=None,
        help="Bearer token for --url (defaults to $SAMYAMA_MCP_TOKEN if set).",
    )
    args = parser.parse_args(argv)

    if args.url:
        if args.snapshot or args.demo:
            print("samyama mcp: --url cannot be combined with --snapshot or --demo", file=stderr)
            return EX_USAGE
        return serve_http_bridge(
            url=args.url,
            token=args.token,
            timeout_ms=args.timeout_ms,
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
        )

    temp_snapshot: str | None = None
    snapshots = list(args.snapshot or [])
    try:
        if args.demo:
            if snapshots:
                print("samyama mcp: --demo cannot be combined with --snapshot", file=stderr)
                return EX_USAGE
            try:
                temp_snapshot = _build_demo_snapshot(args.demo, graph=args.graph or "default")
                snapshots = [temp_snapshot]
            except Exception as exc:
                print(f"samyama mcp: could not build --demo {args.demo} snapshot: {exc}", file=stderr)
                return EX_UNAVAILABLE

        if not snapshots:
            print(
                "samyama mcp: specify --snapshot <file.sgsnap>, --demo social, or --url <http(s)://host>",
                file=stderr,
            )
            return EX_USAGE

        serve_args = _serve_args(args, snapshots)
        inproc_fn = _resolve_inproc_pyo3_fn()
        if inproc_fn is not None:
            with _interruptible():
                return int(inproc_fn(serve_args) or 0)

        native_bin = _find_native_samyama_binary()
        if native_bin is not None:
            return subprocess.run([native_bin, "mcp", *serve_args]).returncode

        print(
            "samyama mcp: local --snapshot serving requires the compiled Rust MCP entrypoint "
            "(samyama._mcp_serve_stdio or native `samyama` binary via $SAMYAMA_BIN); "
            "use `--url <http(s)://host>` to bridge to a running Samyama server (#2523).",
            file=stderr,
        )
        return EX_UNAVAILABLE
    finally:
        if temp_snapshot and os.path.exists(temp_snapshot):
            try:
                os.remove(temp_snapshot)
            except OSError:
                pass


def run_cli(
    argv: list[str] | None = None,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    in_s = stdin if stdin is not None else sys.stdin
    out_s = stdout if stdout is not None else sys.stdout
    err_s = stderr if stderr is not None else sys.stderr

    if not args or args[0] in ("-h", "--help"):
        print(
            "usage: samyama <subcommand> [options]\n\n"
            "subcommands:\n"
            "  mcp                  Run the Samyama MCP server (stdio snapshot or --url POST /mcp bridge)\n"
            "  mcp convert-config   Convert legacy samyama_mcp YAML custom_tools to .sgqueries\n",
            file=out_s if args else err_s,
        )
        return 0 if args else EX_USAGE

    if args[0] in ("-V", "--version"):
        from importlib.metadata import PackageNotFoundError, version

        try:
            ver = version("samyama")
        except PackageNotFoundError:
            ver = "1.17.0"
        print(f"samyama {ver}", file=out_s)
        return 0

    if args[0] == "mcp":
        return _run_mcp(args[1:], stdin=in_s, stdout=out_s, stderr=err_s)

    print(f"samyama: unknown subcommand {args[0]!r} (expected 'mcp')", file=err_s)
    return EX_USAGE


def main(argv: list[str] | None = None) -> None:
    raise SystemExit(run_cli(argv))
